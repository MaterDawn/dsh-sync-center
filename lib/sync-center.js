import WebSocket, { WebSocketServer } from '../vendor/ws/wrapper.mjs';
import { execFile, spawn } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import {
  appendFileSync, existsSync, readFileSync, readdirSync, rmSync, rmdirSync, statSync, unlinkSync, utimesSync,
} from 'node:fs';
import { basename, dirname, isAbsolute, join, relative } from 'node:path';
import { homedir, hostname } from 'node:os';
import { gunzipSync, gzipSync } from 'node:zlib';
import { fileURLToPath } from 'node:url';
import {
  applyStreamFrame, buildAdaptation, buildHostProfile, buildWsLinkUrl, classifyPluginAdaptation, compactEvent,
  detectPlatforms, detectMemoryAdaptation, detectScheduleAdaptation, detectSkillAdaptation, emptyStream, ensureDir,
  extractAttachmentIds, extractFileAttachments, extractMarkdownFilePaths, extractText, frameBytes,
  generateSyncToken, isAbsoluteRemotePath, isPathInside, isProtectedPlugin, isTextPath, listFilesRecursive,
  mtimeMs, normalizeFsPath, normalizeTitle, now, parseFrontmatter, platformLabel, platformMatches,
  previewFromEvent, readJsonFile, readTextIfExists, resolveNodeBadgeLabels, rewriteMarkdownFilePaths, safeEqual,
  safeFileBasename, safeName, sanitizeNodeId, sanitizeRelPath, sha256, skillDescription, sleep,
  streamSnapshot, timingLabel, toPosix, truncate, truncateCodePoints, writeFileAtomic, writeJsonAtomic,
} from './util.js';

const PROTOCOL = 1;
const LINK_PATH = '/dsh-sync/link';
const API_PREFIXES = ['/dsh-sync/api', '/dsh/dsh-sync/api'];
const DEFAULT_TOKEN_REF = 'DSH_SYNC_TOKEN';
const MAX_FRAME_BYTES = 16 * 1024 * 1024;
const MAX_SYNC_FILE_BYTES = 5 * 1024 * 1024;
const HISTORY_CHUNK_TARGET_BYTES = 260 * 1024;
const HISTORY_CHUNK_EVENTS = 120;
const UI_RING_LIMIT = 4000;
const UI_POLL_LIMIT = 500;

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function deepMerge(base, extra) {
  if (!isObject(base) || !isObject(extra)) return extra === undefined ? base : extra;
  const out = { ...base };
  for (const [key, value] of Object.entries(extra)) {
    out[key] = isObject(value) && isObject(base[key]) ? deepMerge(base[key], value) : value;
  }
  return out;
}

function timestampOf(value) {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return 0;
}

function sanitizeSessionFile(id) {
  return `${String(id).replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 160)}.jsonl`;
}

function safeJson(value) {
  try { return JSON.stringify(value); } catch { return null; }
}

function statusOfError(error) {
  return error instanceof Error ? error.message : String(error);
}

function extractTurnErrorText(reason) {
  if (!isObject(reason) || reason.kind !== 'error') return '';
  return String(reason.error?.message || reason.message || reason.error?.code || '本轮运行失败');
}

let cachedYamlLib = undefined;
function loadYamlLib() {
  if (cachedYamlLib !== undefined) return cachedYamlLib;
  const candidates = [];
  if (process.argv && process.argv[1]) candidates.push(process.argv[1]);
  candidates.push(import.meta.url);
  for (const base of candidates) {
    try {
      const req = createRequire(base);
      const mod = req('yaml');
      if (mod && typeof mod.parseDocument === 'function') {
        cachedYamlLib = mod;
        return cachedYamlLib;
      }
    } catch { /* try next */ }
  }
  cachedYamlLib = null;
  return null;
}

function stableStringify(value) {
  if (value === null || value === undefined) return JSON.stringify(value ?? null);
  if (typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map((item) => stableStringify(item)).join(',')}]`;
  const keys = Object.keys(value).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${stableStringify(value[k])}`).join(',')}}`;
}

function isLoopbackHost(host) {
  const h = String(host || '').toLowerCase().replace(/^\[|\]$/g, '');
  return h === '127.0.0.1' || h === 'localhost' || h === '::1';
}

function isLoopbackEquivalentUrl(localUrl, remoteUrl) {
  try {
    const a = new URL(String(localUrl || ''));
    const b = new URL(String(remoteUrl || ''));
    if (a.protocol !== b.protocol) return false;
    const portA = a.port || (a.protocol === 'https:' ? '443' : '80');
    const portB = b.port || (b.protocol === 'https:' ? '443' : '80');
    if (portA !== portB) return false;
    const pathA = a.pathname.replace(/\/+$/, '');
    const pathB = b.pathname.replace(/\/+$/, '');
    if (pathA !== pathB) return false;
    return isLoopbackHost(a.hostname) !== isLoopbackHost(b.hostname);
  } catch {
    return false;
  }
}

export class SyncCenter {
  constructor(ctx, rawConfig = {}) {
    this.ctx = ctx;
    this.logger = ctx.logger;
    this.dshHome = normalizeFsPath(process.env.DSH_HOME || join(homedir(), '.dsh'));
    this.defaultStateRoot = join(this.dshHome, 'dsh-sync');
    ensureDir(this.defaultStateRoot);
    this.configFile = join(this.defaultStateRoot, 'config.json');
    const isWindows = process.platform === 'win32';
    const hostBase = hostname() || (isWindows ? 'windows-node' : 'linux-node');
    const defaults = {
      role: 'node',
      instanceId: sanitizeNodeId(hostBase, isWindows ? 'pc' : 'node'),
      displayName: hostBase,
      badgeLabel: isWindows ? 'PC' : hostBase.slice(0, 10),
      badgeColor: isWindows ? 'teal' : 'blue',
      connectionMode: 'direct',
      hubOrigin: '',
      publicHubUrl: '',
      lockWorkspaceFolders: false,
      peer: {
        instanceId: '',
        origin: '',
      },
      tokenRef: DEFAULT_TOKEN_REF,
      timeZone: 'Asia/Shanghai',
      stateDir: this.defaultStateRoot,
      skillRoots: [],
      memoryRoots: [],
      maxMemoryFileBytes: 512 * 1024,
      maxMemoryTotalBytes: 8 * 1024 * 1024,
      memoryPromptMaxChars: 12000,
      maxSkillBytes: 2 * 1024 * 1024,
      maxSkillFiles: 160,
      maxSkills: 100,
      skillSyncTotalBytes: 9 * 1024 * 1024,
      maxPluginBytes: 2 * 1024 * 1024,
      maxPluginFiles: 120,
      pluginScanMs: 60000,
      pluginOverrides: {},
      peerOfflineGraceMs: 5000,
      platformOverrides: {},
      syncGlobalInstructions: true,
      syncGlobalModelPrefs: true,
      requestTimeoutMs: 30000,
      historyRequestTimeoutMs: 25000,
      reconnectMinMs: 1200,
      reconnectMaxMs: 10000,
      heartbeatMs: 15000,
      sessionRefreshMs: 30000,
      memoryScanMs: 30000,
      skillScanMs: 60000,
      scheduleRefreshMs: 60000,
      uiPollTimeoutMs: 20000,
      tunnel: {
        enabled: false,
        sshBinary: isWindows && existsSync('C:\\Windows\\System32\\OpenSSH\\ssh.exe') ? 'C:\\Windows\\System32\\OpenSSH\\ssh.exe' : 'ssh',
        sshConfig: isWindows ? join(homedir(), '.ssh', 'config') : '',
        host: '',
        localForwardPort: 13080,
        remoteTargetPort: 3080,
        remoteReversePort: 13081,
        reconnectMinMs: 1500,
        reconnectMaxMs: 10000,
      },
    };
    let fileConfig = {};
    if (existsSync(this.configFile)) {
      const raw = readJsonFile(this.configFile, {});
      if (isObject(raw)) {
        fileConfig = raw;
        const legacyTimers = [
          ['sessionRefreshMs', 12000, 30000],
          ['memoryScanMs', 3500, 30000],
          ['skillScanMs', 12000, 60000],
          ['scheduleRefreshMs', 15000, 60000],
        ];
        let migrated = false;
        for (const [k, oldVal, newVal] of legacyTimers) {
          if (fileConfig[k] === oldVal) {
            fileConfig[k] = newVal;
            migrated = true;
          }
        }
        if (migrated) {
          try { writeJsonAtomic(this.configFile, fileConfig); } catch { /* ignore */ }
        }
      }
    } else {
      writeJsonAtomic(this.configFile, defaults);
    }
    this.config = deepMerge(deepMerge(defaults, fileConfig), isObject(rawConfig) ? rawConfig : {});
    this.root = normalizeFsPath(this.config.stateDir || this.defaultStateRoot);
    ensureDir(this.root);
    this.sessionsDir = ensureDir(join(this.root, 'sessions'));
    this.memoryDir = ensureDir(join(this.root, 'memory'));
    this.sharedMemoryDir = ensureDir(join(this.memoryDir, 'shared'));
    this.hostsMemoryDir = ensureDir(join(this.memoryDir, 'hosts'));
    this.skillsDir = ensureDir(join(this.root, 'skills'));
    this.skillTargetDir = ensureDir(join(this.dshHome, 'skills'));
    this.pluginsDir = ensureDir(join(this.root, 'plugins'));
    this.remoteWorkspacesDir = ensureDir(join(this.root, 'remote-workspaces'));
    this.attachmentsObjectsDir = join(this.dshHome, 'attachments', 'v1', 'objects');
    this.attachmentsFileObjectsDir = join(this.dshHome, 'attachments', 'v1', 'file-objects');
    this.attachmentsFilesDir = join(this.dshHome, 'attachments', 'v1', 'files');
    this.pendingAttachments = new Map();
    this.attachmentResolvers = new Map();
    this.attachmentSyncRunning = false;
    this.attachmentSyncQueue = [];
    this.nativeRouteRestore = null;
    this.localPrompts = new Map();
    this.remotePrompts = new Map();
    this.promptHookRestore = null;
    this.userQuestionsHooked = false;
    this.approvalHooked = false;
    this.sessionReadStates = new Map();
    this.applyingReadStatus = new Set();
    this.sessionStatusHookRestore = null;
    this.sessionStatusHooked = false;
    this.applyingOrderSync = false;
    this.folderOrder = [];
    this.folderOrderUpdatedAt = 0;
    this.pinnedOrderByHost = new Map();
    this.pinnedOrderUpdatedAt = new Map();
    this.remoteRunningSubagentIds = new Set();
    this.globalInstructionsPath = join(this.dshHome, 'AGENTS.md');
    this.globalInstructions = { exists: false, hash: '', mtimeMs: 0, size: 0, updatedBy: '' };
    this.globalModelPrefs = { defaultModel: null, auxiliaryModel: null, updatedAt: 0, updatedBy: '', hash: '' };
    this.applyingGlobalModelPrefs = false;
    this.defaultModelHookRestore = null;
    this.defaultModelHooked = false;
    this.pluginVersion = '2.1.0';
    try {
      const pkg = readJsonFile(join(dirname(fileURLToPath(import.meta.url)), '..', 'package.json'), null);
      if (pkg && typeof pkg.version === 'string' && pkg.version) this.pluginVersion = pkg.version;
    } catch { /* ignore */ }
    this.streamCoalesceBuffers = new Map();
    this.streamCoalesceMs = 50;
    this.sseClients = new Set();
    this.peerDigests = new Map();
    this.dirtyState = true;
    this.dirtySessions = true;
    this.lastBroadcastFolderHash = new Map();
    this.instanceId = String(this.config.instanceId || defaults.instanceId);
    this.displayName = String(this.config.displayName || defaults.displayName);
    this.platformName = String(this.config.platformLabel || platformLabel(process.platform));
    // Infer Hub-and-Spoke role cleanly for both fresh installs and legacy 2-host configs
    const explicitRole = (isObject(rawConfig) && rawConfig.role) || fileConfig.role || '';
    const inferredHub = explicitRole === 'hub'
      || (!explicitRole && (this.instanceId === 'server' || (!this.config.tunnel?.enabled && String(this.config.peer?.origin || '').includes('13081'))));
    this.role = explicitRole === 'node' ? 'node' : (inferredHub ? 'hub' : 'node');
    const explicitBadge = (isObject(rawConfig) && rawConfig.badgeLabel) || fileConfig.badgeLabel || '';
    this.badgeLabel = String(explicitBadge || (this.instanceId === 'server' ? '云端' : this.instanceId === 'pc' ? 'PC' : this.displayName.slice(0, 8)));
    this.badgeColor = String(((isObject(rawConfig) && rawConfig.badgeColor) || fileConfig.badgeColor) || (this.role === 'hub' ? 'blue' : 'teal'));
    const explicitMode = (isObject(rawConfig) && rawConfig.connectionMode) || fileConfig.connectionMode || '';
    this.connectionMode = explicitMode === 'ssh-tunnel'
      ? 'ssh-tunnel'
      : (explicitMode === 'direct' ? 'direct' : (this.config.tunnel?.enabled ? 'ssh-tunnel' : 'direct'));
    this.hubOrigin = String(this.config.hubOrigin || this.config.peer?.origin || '').replace(/\/+$/, '');
    this.publicHubUrl = String(this.config.publicHubUrl || '').replace(/\/+$/, '');
    this.lockWorkspaceFolders = Boolean(this.config.lockWorkspaceFolders);
    this.peerInstanceId = String(this.config.peer?.instanceId || (this.role === 'hub' ? '' : 'hub'));
    this.peerOrigin = String(this.hubOrigin || this.config.peer?.origin || '').replace(/\/+$/, '');
    this.tokenRef = String(this.config.tokenRef || DEFAULT_TOKEN_REF);
    this.timeZone = String(this.config.timeZone || 'Asia/Shanghai');
    this.hostProfile = buildHostProfile(process.platform);
    this.hostInfo = {
      instanceId: this.instanceId,
      displayName: this.displayName,
      badgeLabel: this.badgeLabel,
      badgeColor: this.badgeColor,
      role: this.role,
      platform: process.platform,
      platformLabel: this.platformName,
      hostname: hostname(),
      homeDir: homedir(),
      dshHome: this.dshHome,
      version: '2.0.0',
      hostProfile: this.hostProfile,
    };
    this.nodes = new Map();
    this.relayedRpc = new Map();
    this.relayedHistory = new Map();
    this.nodeOfflineTimers = new Map();
    this.sessions = new Map();
    this.folders = new Map();
    this.schedules = new Map();
    this.modelProviders = new Map();
    this.plugins = new Map();
    this.pluginSent = new Map();
    this.builtinPlugins = [];
    this.pluginSyncBusy = false;
    this.applyingPluginsFromPeer = false;
    this.pluginInstallQueue = Promise.resolve();
    this.pluginLastFailAt = new Map();
    this.lastProfilePkgMtime = 0;
    this.lastPluginsFullScanAt = 0;
    this.peerOfflineTimer = undefined;
    this.selectedModelBySession = new Map();
    this.materializingSessions = new Set();
    this.applyingPinSessions = new Set();
    this.remoteFileInFlight = new Map();
    this.remoteFileResolvers = new Map();
    this.applyingModelsFromPeer = false;
    this.modelsRefreshTimer = null;
    this.lastPatchMtime = 0;
    this.lastModelsFullScanAt = 0;
    this.yamlLib = loadYamlLib();
    this.patchFilePath = this.resolvePatchFilePath();
    this.memoryIndex = new Map();
    this.skills = new Map();
    this.eventsCache = new Map();
    this.activeStreams = new Map();
    this.historySynced = new Map();
    this.historyRequests = new Map();
    this.historyBySession = new Map();
    this.historyState = new Map();
    this.localReads = new Map();
    this.proxyWorkspacesByFolderKey = new Map();
    this.proxyFolderByWorkspaceId = new Map();
    this.proxyFolderByPath = new Map();
    this.mirrorSessionIds = new Set();
    this.takenOverLocalIds = new Set();
    this.wsStorageEnvCache = { mtimeMs: 0, map: new Map() };
    this.mirroredRemoteSeq = new Map();
    this.materializeQueues = new Map();
    this.materializeTimers = new Map();
    this.materializeRunning = new Set();
    this.materializeDirty = new Set();
    this.bulkMaterializeRunning = false;
    this.mirrorCursorState = new Map();
    this.emittedMirrorRunning = new Map();
    this.applyingArchiveSessions = new Set();
    this.applyingPermissionSessions = new Set();
    this.healingCorruptMirrors = new Set();
    this.skillDirSigCache = new Map();
    this.memoryStatCache = new Map();
    this.orphanPruneTimer = undefined;
    this.bootstrapTimer = undefined;
    this._exitHandler = () => { try { this.stopTunnel(); } catch { /* ignore */ } };
    try { process.on('exit', this._exitHandler); } catch { /* ignore */ }
    this.proxyEnsurePromise = null;
    this.sockets = new Set();
    this.outbound = null;
    this.wsServer = new WebSocketServer({ noServer: true, maxPayload: MAX_FRAME_BYTES });
    this.rpcPending = new Map();
    this.uiWaiters = new Set();
    this.uiRing = [];
    this.uiSeq = 0;
    this.memorySent = new Map();
    this.skillSent = new Map();
    this.memoryPromptText = '';
    this.pendingMemoryPromptText = null;
    this.lastMemoryPromptUpdateAt = 0;
    this.credentialCache = new Map();
    this.stateHttpCache = { lite: null, full: null };
    this.skillControl = undefined;
    this.tokenConfigured = false;
    this.tokenMissing = true;
    this.disposed = false;
    this.startedAt = now();
    this.lastSyncAt = 0;
    this.timers = [];
    this.tunnelProc = null;
    this.tunnelTimer = undefined;
    this.tunnelState = {
      enabled: Boolean(this.config.tunnel?.enabled),
      status: this.config.tunnel?.enabled ? 'starting' : 'disabled',
      active: false,
      pid: 0,
      localPort: 0,
      restarts: 0,
      lastError: '',
      startedAt: 0,
    };
    this.persistTimer = undefined;
    this.snapshotTimer = undefined;
    this.historyQueueRunning = false;
    this.memoryScanBusy = false;
    this.skillScanBusy = false;
    this.scheduleRefreshBusy = false;
    this.sessionRefreshBusy = false;
    this.link = {
      status: 'starting',
      online: false,
      lastConnectedAt: 0,
      lastDisconnectedAt: 0,
      lastSeenAt: 0,
      lastError: '',
      reconnectAttempt: 0,
      rttMs: 0,
      framesSent: 0,
      framesReceived: 0,
      bytesSent: 0,
      bytesReceived: 0,
      bytesSaved: 0,
      eventsSent: 0,
      eventsReceived: 0,
      streamsSent: 0,
      streamsReceived: 0,
      connectedSince: 0,
    };
    this.stats = {
      eventsSent: 0,
      eventsReceived: 0,
      streamsSent: 0,
      streamsReceived: 0,
      framesSent: 0,
      framesReceived: 0,
      bytesSent: 0,
      bytesReceived: 0,
      bytesSaved: 0,
      historyRequests: 0,
    };
  }

  log(level, message, ...args) {
    try {
      const fn = this.logger?.[level] || this.logger?.info;
      if (typeof fn === 'function') fn.call(this.logger, `[dsh-sync] ${message}`, ...args);
    } catch { /* logging must never break sync */ }
  }

  async start() {
    this.loadPersisted();
    this.registerHooks();
    this.installNativeRouteHooks();
    this.installPromptSyncHooks();
    this.installSessionStatusHooks();
    this.installGlobalModelPrefsHooks();
    this.registerHttp();
    this.registerPrompt();
    this.startTimers();
    this.emitUi({ type: 'snapshot' });
    this.bootstrapTimer = setTimeout(() => {
      this.bootstrapTimer = undefined;
      void this.bootstrapBackground().catch((error) => this.log('warn', `bootstrapBackground: ${statusOfError(error)}`));
    }, 80);
    try { this.bootstrapTimer.unref?.(); } catch { /* ignore */ }
    this.log('info', `started (fast-boot) instance=${this.instanceId} peer=${this.peerInstanceId} origin=${this.peerOrigin} state=${this.root}`);
  }

  async bootstrapBackground() {
    if (this.disposed) return;
    try { this.loadMemoryIndexFromDisk(); } catch (error) { this.log('warn', `loadMemoryIndexFromDisk: ${statusOfError(error)}`); }
    await sleep(10);
    if (this.disposed) return;
    try { this.loadSkillsFromDisk(); } catch (error) { this.log('warn', `loadSkillsFromDisk: ${statusOfError(error)}`); }
    await sleep(10);
    if (this.disposed) return;
    await this.ensureProxyWorkspaces().catch((error) => this.log('warn', `ensureProxyWorkspaces: ${statusOfError(error)}`));
    if (this.disposed) return;
    this.buildMemoryPrompt();
    this.emitUi({ type: 'snapshot' });
    this.startTunnelLoop();
    this.startDialLoop();
    await sleep(500);
    if (this.disposed) return;
    await Promise.allSettled([
      this.refreshLocalSnapshot({ broadcast: false }),
      this.refreshSchedules({ broadcast: false }),
      this.refreshResources({ broadcast: false, writeTarget: true }),
      this.scanGlobalInstructions({ broadcast: false }),
      this.refreshGlobalModelPrefs({ broadcast: false }),
    ]);
    if (this.disposed) return;
    this.buildMemoryPrompt();
    this.pruneMirrorAutoResumeMarkers();
    this.emitUi({ type: 'snapshot' });
    void this.scheduleMaterializeAllRemoteSessions();
    this.orphanPruneTimer = setTimeout(() => {
      this.orphanPruneTimer = undefined;
      if (!this.disposed) this.pruneOrphanSessionFiles();
    }, 15000);
    try { this.orphanPruneTimer.unref?.(); } catch { /* ignore */ }
  }

  dispose() {
    if (this.disposed) return;
    this.disposed = true;
    for (const timer of this.timers) {
      try { clearInterval(timer); } catch { /* ignore */ }
      try { clearTimeout(timer); } catch { /* ignore */ }
    }
    this.timers = [];
    if (this.bootstrapTimer) { clearTimeout(this.bootstrapTimer); this.bootstrapTimer = undefined; }
    if (this.orphanPruneTimer) { clearTimeout(this.orphanPruneTimer); this.orphanPruneTimer = undefined; }
    if (this.peerOfflineTimer) { clearTimeout(this.peerOfflineTimer); this.peerOfflineTimer = undefined; }
    for (const t of this.nodeOfflineTimers.values()) { try { clearTimeout(t); } catch { /* ignore */ } }
    this.nodeOfflineTimers.clear();
    for (const entry of this.relayedRpc.values()) { try { clearTimeout(entry.timer); } catch { /* ignore */ } }
    this.relayedRpc.clear();
    for (const entry of this.relayedHistory.values()) { try { clearTimeout(entry.timer); } catch { /* ignore */ } }
    this.relayedHistory.clear();
    if (this._exitHandler) {
      try { process.off('exit', this._exitHandler); } catch { /* ignore */ }
      this._exitHandler = null;
    }
    for (const t of this.materializeTimers.values()) {
      try { clearTimeout(t); } catch { /* ignore */ }
    }
    this.materializeTimers.clear();
    this.materializeDirty.clear();
    this.materializeRunning.clear();
    this.mirrorCursorState.clear();
    this.emittedMirrorRunning.clear();
    this.applyingArchiveSessions.clear();
    this.applyingPermissionSessions.clear();
    this.healingCorruptMirrors.clear();
    this.pruneMirrorAutoResumeMarkers();
    this.skillDirSigCache.clear();
    this.memoryStatCache.clear();
    this.pendingAttachments.clear();
    for (const list of this.attachmentResolvers.values()) {
      for (const fn of list) { try { fn(); } catch { /* ignore */ } }
    }
    this.attachmentResolvers.clear();
    this.attachmentSyncQueue = [];
    this.stopTunnel();
    if (this.nativeRouteRestore) {
      try { this.nativeRouteRestore(); } catch { /* ignore */ }
      this.nativeRouteRestore = null;
    }
    if (this.promptHookRestore) {
      try { this.promptHookRestore(); } catch { /* ignore */ }
      this.promptHookRestore = null;
    }
    if (this.sessionStatusHookRestore) {
      try { this.sessionStatusHookRestore(); } catch { /* ignore */ }
      this.sessionStatusHookRestore = null;
    }
    if (this.defaultModelHookRestore) {
      try { this.defaultModelHookRestore(); } catch { /* ignore */ }
      this.defaultModelHookRestore = null;
    }
    for (const entry of this.localPrompts.values()) {
      try { entry.abortLocal(); } catch { /* ignore */ }
    }
    this.localPrompts.clear();
    this.remotePrompts.clear();
    if (this.persistTimer) clearTimeout(this.persistTimer);
    if (this.snapshotTimer) clearTimeout(this.snapshotTimer);
    if (this.modelsRefreshTimer) clearTimeout(this.modelsRefreshTimer);
    for (const buf of this.streamCoalesceBuffers.values()) {
      try { clearTimeout(buf.timer); } catch { /* ignore */ }
    }
    this.streamCoalesceBuffers.clear();
    for (const client of [...this.sseClients]) {
      try { clearInterval(client.keepaliveTimer); } catch { /* ignore */ }
      try { client.res.end(); } catch { /* ignore */ }
    }
    this.sseClients.clear();
    for (const waiter of this.uiWaiters) waiter.finish({ reset: true, cursor: this.uiSeq, events: [] });
    this.uiWaiters.clear();
    for (const socket of this.sockets) {
      try { socket.terminate(); } catch { /* ignore */ }
    }
    this.sockets.clear();
    this.outbound = null;
    try { this.wsServer.close(); } catch { /* ignore */ }
    for (const pending of this.rpcPending.values()) {
      clearTimeout(pending.timer);
      pending.reject(new Error('sync center disposed'));
    }
    this.rpcPending.clear();
    for (const pending of this.historyRequests.values()) {
      clearTimeout(pending.timer);
      pending.reject(new Error('sync center disposed'));
    }
    this.historyRequests.clear();
    this.historyBySession.clear();
    this.persistNow();
  }

  loadPersisted() {
    const state = readJsonFile(join(this.root, 'state.json'), {});
    const savedFolders = Array.isArray(state.folders) ? state.folders : [];
    for (const folder of savedFolders) {
      if (folder && typeof folder.key === 'string') this.folders.set(folder.key, folder);
    }
    const savedSchedules = Array.isArray(state.schedules) ? state.schedules : [];
    for (const item of savedSchedules) {
      if (item && typeof item.key === 'string') this.schedules.set(item.key, item);
    }
    const savedSessions = readJsonFile(join(this.root, 'sessions.json'), {});
    if (isObject(savedSessions)) {
      for (const [id, summary] of Object.entries(savedSessions)) {
        if (summary && typeof summary === 'object' && typeof summary.id === 'string') {
          this.sessions.set(id, summary);
        }
      }
    }
    for (const summary of this.sessions.values()) {
      if (typeof summary.lastSeq === 'number' && summary.lastSeq >= 0) {
        this.historySynced.set(summary.id, Math.max(this.historySynced.get(summary.id) ?? -1, summary.lastSeq));
      }
      if (summary.hostId && summary.hostId !== this.instanceId) {
        summary.running = false;
        summary.offlineInterrupted = false;
        this.mirrorSessionIds.add(summary.id);
      } else if (summary.hostId === this.instanceId && (summary.takenOverFrom || Number(summary.ownerEpoch || 0) > 0)) {
        this.takenOverLocalIds.add(summary.id);
      }
    }
    if (isObject(state.plugins)) {
      for (const [name, meta] of Object.entries(state.plugins)) {
        if (meta && typeof meta === 'object' && typeof name === 'string' && name.length > 0 && !isProtectedPlugin(name)) {
          this.plugins.set(name, {
            ...meta,
            name,
            localInstalled: false,
            localEnabled: false,
            peerInstalled: Boolean(meta.peerInstalled),
            peerEnabled: Boolean(meta.peerEnabled),
          });
        }
      }
    }
    if (isObject(state.models)) {
      for (const [id, meta] of Object.entries(state.models)) {
        if (meta && typeof meta === 'object' && typeof id === 'string' && id.length > 0) {
          this.modelProviders.set(id, {
            id,
            config: null,
            apiKeyEnv: '',
            hasApiKey: false,
            credHash: '',
            hash: typeof meta.hash === 'string' ? meta.hash : '',
            remoteHash: typeof meta.remoteHash === 'string' ? meta.remoteHash : '',
            updatedAt: Number(meta.updatedAt) || 0,
            deleted: Boolean(meta.deleted),
            deletedAt: Number(meta.deletedAt) || 0,
            originHost: typeof meta.originHost === 'string' ? meta.originHost : '',
          });
        }
      }
    }
    if (Array.isArray(state.nodes)) {
      for (const n of state.nodes) {
        if (n && typeof n.instanceId === 'string' && n.instanceId && n.instanceId !== this.instanceId) {
          this.nodes.set(n.instanceId, { ...n, online: false, status: 'offline', ws: null });
        }
      }
    }
    if (isObject(state.mirroredRemoteSeq)) {
      for (const [id, seq] of Object.entries(state.mirroredRemoteSeq)) {
        if (typeof seq === 'number' && Number.isFinite(seq) && seq >= 0) {
          this.mirroredRemoteSeq.set(id, seq);
        }
      }
    }
    if (isObject(state.sessionReadStates)) {
      for (const [id, rec] of Object.entries(state.sessionReadStates)) {
        if (id && isObject(rec)) {
          this.sessionReadStates.set(id, {
            completedTurn: Math.max(0, Number(rec.completedTurn) || 0),
            failed: Boolean(rec.failed),
            readTurn: Math.max(0, Number(rec.readTurn) || 0),
            manualUnread: Boolean(rec.manualUnread),
            updatedAt: Math.max(0, Number(rec.updatedAt) || 0),
          });
        }
      }
    }
    if (Array.isArray(state.folderOrder)) {
      this.folderOrder = state.folderOrder.filter((k) => typeof k === 'string' && k);
      this.folderOrderUpdatedAt = Math.max(0, Number(state.folderOrderUpdatedAt) || 0);
    }
    if (isObject(state.globalInstructions)) {
      this.globalInstructions = {
        exists: Boolean(state.globalInstructions.exists),
        hash: typeof state.globalInstructions.hash === 'string' ? state.globalInstructions.hash : '',
        mtimeMs: Math.max(0, Number(state.globalInstructions.mtimeMs) || 0),
        size: Math.max(0, Number(state.globalInstructions.size) || 0),
        updatedBy: typeof state.globalInstructions.updatedBy === 'string' ? state.globalInstructions.updatedBy : '',
      };
    }
    if (isObject(state.globalModelPrefs)) {
      this.globalModelPrefs = {
        defaultModel: isObject(state.globalModelPrefs.defaultModel) ? state.globalModelPrefs.defaultModel : null,
        auxiliaryModel: isObject(state.globalModelPrefs.auxiliaryModel) ? state.globalModelPrefs.auxiliaryModel : null,
        updatedAt: Math.max(0, Number(state.globalModelPrefs.updatedAt) || 0),
        updatedBy: typeof state.globalModelPrefs.updatedBy === 'string' ? state.globalModelPrefs.updatedBy : '',
        hash: typeof state.globalModelPrefs.hash === 'string' ? state.globalModelPrefs.hash : '',
      };
    }
    this.rebuildRemoteRunningSubagentIds();
  }

  schedulePersist(opts = {}) {
    if (opts && typeof opts === 'object') {
      if (opts.state !== undefined) {
        if (opts.state) this.dirtyState = true;
      } else if (opts.sessions === undefined) {
        this.dirtyState = true;
      }
      if (opts.sessions !== undefined) {
        if (opts.sessions) this.dirtySessions = true;
      } else if (opts.state === undefined) {
        this.dirtySessions = true;
      }
    } else {
      this.dirtyState = true;
      this.dirtySessions = true;
    }
    if (this.disposed || this.persistTimer) return;
    this.persistTimer = setTimeout(() => {
      this.persistTimer = undefined;
      this.persistNow();
    }, 1500);
    try { this.persistTimer.unref?.(); } catch { /* ignore */ }
  }

  persistNow({ force = false } = {}) {
    try {
      const writeState = force || this.dirtyState;
      const writeSessions = force || this.dirtySessions;
      if (writeState) {
        this.dirtyState = false;
        writeJsonAtomic(join(this.root, 'state.json'), {
          version: 1,
          instanceId: this.instanceId,
          savedAt: now(),
          folders: [...this.folders.values()],
          schedules: [...this.schedules.values()],
          models: Object.fromEntries([...this.modelProviders.entries()].map(([id, m]) => [id, {
            hash: m.hash || '',
            remoteHash: m.remoteHash || '',
            updatedAt: Number(m.updatedAt) || 0,
            deleted: Boolean(m.deleted),
            deletedAt: Number(m.deletedAt) || 0,
            originHost: m.originHost || '',
          }])),
          plugins: Object.fromEntries([...this.plugins.entries()].map(([name, p]) => [name, {
            name,
            version: p.version || '',
            description: p.description || '',
            sourceType: p.sourceType || 'local',
            spec: p.spec || '',
            pkgMeta: p.pkgMeta || null,
            hash: p.hash || '',
            enabled: Boolean(p.enabled),
            updatedAt: Number(p.updatedAt) || 0,
            deleted: Boolean(p.deleted),
            deletedAt: Number(p.deletedAt) || 0,
            originHost: p.originHost || '',
            filesCount: Number(p.filesCount) || 0,
            size: Number(p.size) || 0,
            peerInstalled: Boolean(p.peerInstalled),
            peerEnabled: Boolean(p.peerEnabled),
          }])),
          nodes: this.publicNodesList().filter((n) => n.instanceId !== this.instanceId),
          mirroredRemoteSeq: Object.fromEntries(this.mirroredRemoteSeq),
          sessionReadStates: Object.fromEntries(this.sessionReadStates),
          folderOrder: this.folderOrder,
          folderOrderUpdatedAt: this.folderOrderUpdatedAt,
          globalInstructions: this.globalInstructions,
          globalModelPrefs: this.globalModelPrefs,
        });
      }
      if (writeSessions) {
        this.dirtySessions = false;
        writeJsonAtomic(join(this.root, 'sessions.json'), Object.fromEntries(this.sessions));
      }
    } catch (error) {
      this.log('warn', `persist failed: ${statusOfError(error)}`);
    }
  }

  startTimers() {
    const addInterval = (ms, fn) => {
      const timer = setInterval(() => {
        if (this.disposed) return;
        void Promise.resolve().then(fn).catch((error) => this.log('warn', `timer: ${statusOfError(error)}`));
      }, ms);
      try { timer.unref?.(); } catch { /* ignore */ }
      this.timers.push(timer);
    };
    addInterval(this.config.sessionRefreshMs, () => this.refreshLocalSnapshot({ broadcast: true }));
    addInterval(this.config.memoryScanMs, () => this.refreshMemorySources());
    addInterval(this.config.skillScanMs, () => this.refreshResources({ broadcast: true, writeTarget: false }));
    addInterval(this.config.scheduleRefreshMs, () => this.refreshSchedules({ broadcast: true }));
    addInterval(30000, () => {
      this.flushPendingMemoryPrompt();
      return this.refreshModels({ broadcast: true, force: false });
    });
    addInterval(Math.max(3000, Math.floor(this.config.heartbeatMs / 2)), () => this.checkHeartbeats());
    addInterval(60000, () => this.pruneRuntimeCaches());
  }

  // ---------------------------------------------------------------------------
  // UI event bus
  // ---------------------------------------------------------------------------

  emitUi(event) {
    if (this.disposed) return;
    this.uiSeq += 1;
    this.stateHttpCache.lite = null;
    this.stateHttpCache.full = null;
    const entry = { seq: this.uiSeq, ...event };
    this.uiRing.push(entry);
    if (this.uiRing.length > UI_RING_LIMIT) this.uiRing.splice(0, this.uiRing.length - UI_RING_LIMIT);
    for (const waiter of [...this.uiWaiters]) waiter.notify();
    if (this.sseClients.size > 0) {
      const payload = `data: ${JSON.stringify(entry)}\n\n`;
      for (const client of [...this.sseClients]) {
        try {
          if (client.res.writableEnded || client.res.destroyed) {
            this.removeSseClient(client);
          } else {
            client.res.write(payload);
          }
        } catch {
          this.removeSseClient(client);
        }
      }
    }
  }

  emitSnapshotDebounced() {
    if (this.disposed || this.snapshotTimer) return;
    this.snapshotTimer = setTimeout(() => {
      this.snapshotTimer = undefined;
      this.emitUi({ type: 'snapshot' });
    }, 180);
    try { this.snapshotTimer.unref?.(); } catch { /* ignore */ }
  }

  waitForUi(cursor, timeoutMs) {
    return new Promise((resolvePromise) => {
      const started = now();
      let finished = false;
      let timer;
      const finish = (value) => {
        if (finished) return;
        finished = true;
        if (timer) clearTimeout(timer);
        this.uiWaiters.delete(waiter);
        resolvePromise(value);
      };
      const collect = () => {
        const first = this.uiRing[0]?.seq ?? this.uiSeq + 1;
        if (cursor > this.uiSeq) return { reset: true, cursor: this.uiSeq, events: [] };
        if (cursor < first - 1) return { reset: true, cursor: this.uiSeq, events: [] };
        const events = [];
        for (const entry of this.uiRing) {
          if (entry.seq > cursor) events.push(entry);
          if (events.length >= UI_POLL_LIMIT) break;
        }
        return { cursor: events.length ? events[events.length - 1].seq : cursor, events };
      };
      const waiter = {
        notify: () => {
          const result = collect();
          if (result.events.length > 0 || result.reset) finish(result);
        },
        finish,
      };
      const initial = collect();
      if (initial.events.length > 0 || initial.reset) {
        finish(initial);
        return;
      }
      this.uiWaiters.add(waiter);
      timer = setTimeout(() => finish(collect()), Math.max(0, Math.min(30000, timeoutMs || this.config.uiPollTimeoutMs)));
      try { timer.unref?.(); } catch { /* ignore */ }
      if (now() - started > 30000) finish(collect());
    });
  }

  // ---------------------------------------------------------------------------
  // Link lifecycle
  // ---------------------------------------------------------------------------

  async resolveToken() {
    try {
      // A CredentialRef is a branded POSIX env-var name at runtime; using the
      // bare string keeps this linked local bundle free of DSH-package imports.
      const resolved = await this.ctx.credentials.resolve(this.tokenRef);
      const value = resolved?.value;
      const configured = typeof value === 'string' && value.length > 0;
      this.tokenConfigured = configured;
      this.tokenMissing = !configured;
      return configured ? value : undefined;
    } catch (error) {
      this.log('warn', `resolve token failed: ${statusOfError(error)}`);
      this.tokenConfigured = false;
      this.tokenMissing = true;
      return undefined;
    }
  }

  publicNodesList() {
    const selfNode = {
      ...this.hostInfo,
      online: true,
      status: 'connected',
      isSelf: true,
      lastSeenAt: now(),
      connectedSince: this.startedAt,
      pluginVersion: this.pluginVersion,
      rttMs: 0,
      sessionCount: this.localSessions().length,
    };
    const remotes = [...this.nodes.values()]
      .filter((n) => n && n.instanceId && n.instanceId !== this.instanceId)
      .map((n) => ({
        instanceId: n.instanceId,
        displayName: n.displayName || n.instanceId,
        badgeLabel: n.badgeLabel || String(n.displayName || n.instanceId).slice(0, 8),
        badgeColor: n.badgeColor || (n.role === 'hub' ? 'blue' : 'teal'),
        role: n.role || 'node',
        platform: n.platform || '',
        platformLabel: n.platformLabel || platformLabel(n.platform || ''),
        hostname: n.hostname || '',
        homeDir: n.homeDir || '',
        dshHome: n.dshHome || '',
        version: n.version || '',
        timeZone: n.timeZone || '',
        hostProfile: n.hostProfile || buildHostProfile(n.platform || ''),
        online: Boolean(n.online),
        status: n.online ? 'connected' : 'offline',
        isSelf: false,
        lastConnectedAt: Number(n.lastConnectedAt || 0),
        lastDisconnectedAt: Number(n.lastDisconnectedAt || 0),
        lastSeenAt: Number(n.lastSeenAt || 0),
        connectedSince: Number(n.connectedSince || 0),
        pluginVersion: typeof n.pluginVersion === 'string' ? n.pluginVersion : '',
        rttMs: Number(n.rttMs || 0),
        sessionCount: [...this.sessions.values()].filter((s) => s && s.hostId === n.instanceId).length,
      }))
      .sort((a, b) => a.instanceId.localeCompare(b.instanceId));
    const combined = [selfNode, ...remotes];
    const badgeMap = resolveNodeBadgeLabels(combined);
    return combined.map((n) => ({
      ...n,
      badgeLabel: badgeMap.get(n.instanceId) || n.badgeLabel,
    }));
  }

  isNodeOnline(nodeId) {
    if (!nodeId) return this.link.online;
    if (nodeId === this.instanceId) return true;
    const n = this.nodes.get(nodeId);
    if (n) return Boolean(n.online);
    return this.link.online;
  }

  refreshLinkStatus() {
    const open = [...this.sockets].filter((socket) => socket.readyState === WebSocket.OPEN);
    const hello = open.filter((socket) => socket.peerHello);
    const wasOnline = this.link.online;
    const anyNodeOnline = [...this.nodes.values()].some((n) => n && n.online);
    this.link.online = hello.length > 0 || anyNodeOnline;
    if (this.link.online) {
      this.cancelPeerOfflineCleanup();
      if (!wasOnline) {
        this.link.lastConnectedAt = now();
        this.link.connectedSince = this.link.lastConnectedAt;
        this.link.reconnectAttempt = 0;
      }
      this.link.status = 'connected';
      this.link.lastSeenAt = now();
    } else if (open.length > 0) {
      this.link.status = 'connecting';
      if (wasOnline) this.schedulePeerOfflineCleanup();
    } else if (this.tokenMissing) {
      this.link.status = 'token-missing';
      this.schedulePeerOfflineCleanup();
    } else {
      this.link.status = this.role === 'hub' ? 'waiting-nodes' : 'reconnecting';
      if (wasOnline || this.hasActiveRemoteRunningState()) {
        this.schedulePeerOfflineCleanup();
      }
    }
    this.emitStatus();
  }

  hasActiveRemoteRunningState(nodeId = null) {
    for (const [id, s] of this.sessions) {
      if (!s || !s.hostId || s.hostId === this.instanceId) continue;
      if (nodeId && s.hostId !== nodeId) continue;
      if (s.running || this.activeStreams.get(id)?.active || this.emittedMirrorRunning.get(id)) return true;
    }
    return false;
  }

  cancelPeerOfflineCleanup(nodeId = null) {
    if (nodeId) {
      const t = this.nodeOfflineTimers.get(nodeId);
      if (t) { clearTimeout(t); this.nodeOfflineTimers.delete(nodeId); }
      return;
    }
    if (this.peerOfflineTimer) {
      clearTimeout(this.peerOfflineTimer);
      this.peerOfflineTimer = undefined;
    }
  }

  schedulePeerOfflineCleanup(nodeId = null) {
    if (this.disposed) return;
    const graceMs = Math.max(0, Number(this.config.peerOfflineGraceMs ?? 5000));
    if (nodeId) {
      if (this.nodeOfflineTimers.has(nodeId)) return;
      const timer = setTimeout(() => {
        this.nodeOfflineTimers.delete(nodeId);
        if (!this.disposed && !this.nodes.get(nodeId)?.online) {
          this.handlePeerOffline(nodeId);
        }
      }, graceMs);
      try { timer.unref?.(); } catch { /* ignore */ }
      this.nodeOfflineTimers.set(nodeId, timer);
      return;
    }
    if (this.peerOfflineTimer) return;
    this.peerOfflineTimer = setTimeout(() => {
      this.peerOfflineTimer = undefined;
      if (!this.disposed && !this.link.online) {
        this.handlePeerOffline(null);
      }
    }, graceMs);
    try { this.peerOfflineTimer.unref?.(); } catch { /* ignore */ }
  }

  handlePeerOffline(nodeId = null) {
    let anyChanged = false;
    for (const [id, summary] of this.sessions) {
      if (!summary || !summary.hostId || summary.hostId === this.instanceId) continue;
      if (nodeId && summary.hostId !== nodeId) continue;
      if (!nodeId && this.isNodeOnline(summary.hostId)) continue;
      const hadStream = this.activeStreams.has(id);
      const wasRunning = Boolean(summary.running || this.activeStreams.get(id)?.active || this.emittedMirrorRunning.get(id));
      if (hadStream) this.activeStreams.delete(id);
      if (wasRunning) {
        summary.running = false;
        summary.offlineInterrupted = true;
        this.syncMirrorHostRunningStatus(id, true);
        this.emitUi({ type: 'session.upsert', session: summary });
        anyChanged = true;
      } else if (hadStream) {
        anyChanged = true;
      }
    }
    if (anyChanged) {
      this.emitSnapshotDebounced();
      this.schedulePersist();
      this.log('info', `node offline grace elapsed (${nodeId || 'all'}); cleared stale remote running states`);
    }
    let promptsChanged = false;
    for (const [promptId, prompt] of [...this.remotePrompts.entries()]) {
      if (!prompt || !prompt.hostId) continue;
      if (nodeId && prompt.hostId !== nodeId) continue;
      if (!nodeId && this.isNodeOnline(prompt.hostId)) continue;
      this.remotePrompts.delete(promptId);
      this.emitUi({ type: 'prompt.close', promptId, sessionId: prompt.sessionId || '' });
      promptsChanged = true;
    }
    if (promptsChanged) this.emitSnapshotDebounced();
    this.rebuildRemoteRunningSubagentIds();
  }

  emitStatus() {
    this.emitUi({ type: 'status', status: this.getStatusForUi() });
  }

  getStatusForUi() {
    const nodes = this.publicNodesList();
    return {
      instanceId: this.instanceId,
      displayName: this.displayName,
      badgeLabel: this.badgeLabel,
      badgeColor: this.badgeColor,
      role: this.role,
      connectionMode: this.connectionMode,
      hubOrigin: this.hubOrigin,
      publicHubUrl: this.publicHubUrl,
      lockWorkspaceFolders: this.lockWorkspaceFolders,
      platform: process.platform,
      platformLabel: this.platformName,
      peerInstanceId: this.peerInstanceId,
      peerOrigin: this.peerOrigin,
      peer: this.peerInfo ? { ...this.peerInfo } : null,
      nodes,
      onlineNodes: nodes.filter((n) => !n.isSelf && n.online).length,
      totalRemoteNodes: nodes.filter((n) => !n.isSelf).length,
      online: this.link.online,
      status: this.link.status,
      tokenConfigured: this.tokenConfigured,
      tokenRef: this.tokenRef,
      lastError: this.link.lastError || '',
      lastConnectedAt: this.link.lastConnectedAt || 0,
      lastSeenAt: this.link.lastSeenAt || 0,
      tunnel: { ...this.tunnelState },
      connectedSince: this.link.connectedSince || 0,
      reconnectAttempt: this.link.reconnectAttempt || 0,
      lastSyncAt: this.lastSyncAt || 0,
      rttMs: this.link.rttMs || 0,
      pluginVersion: this.pluginVersion,
      framesSent: this.stats.framesSent,
      framesReceived: this.stats.framesReceived,
      bytesSent: this.stats.bytesSent,
      bytesReceived: this.stats.bytesReceived,
      bytesSaved: this.stats.bytesSaved || 0,
      eventsSent: this.stats.eventsSent,
      eventsReceived: this.stats.eventsReceived,
      historyRequests: this.stats.historyRequests,
      startedAt: this.startedAt,
      stateDir: this.root,
      configFile: this.configFile,
      tokenHint: this.tokenMissing
        ? `在 ${join(this.dshHome, '.credentials.yaml')} 的 refs 下配置 ${this.tokenRef}（两端必须相同）后自动重连。`
        : '',
    };
  }

  primarySocket() {
    if (this.outbound && this.outbound.readyState === WebSocket.OPEN) return this.outbound;
    for (const socket of this.sockets) {
      if (socket.readyState === WebSocket.OPEN && socket.isOutbound) return socket;
    }
    for (const socket of this.sockets) {
      if (socket.readyState === WebSocket.OPEN) return socket;
    }
    return undefined;
  }

  sendTo(socket, frame) {
    if (!socket || socket.readyState !== WebSocket.OPEN) return false;
    let text;
    try { text = JSON.stringify(frame); } catch (error) {
      this.log('warn', `serialize frame failed: ${statusOfError(error)}`);
      return false;
    }
    const bytes = Buffer.byteLength(text, 'utf8');
    if (bytes > MAX_FRAME_BYTES - 1024) {
      this.log('warn', `dropping oversized frame type=${frame?.type} bytes=${bytes}`);
      return false;
    }
    let payload = text;
    let wireBytes = bytes;
    if (bytes > 4096 && socket.remoteCaps?.gz === true && frame?.type !== 'hello') {
      try {
        const gz = gzipSync(Buffer.from(text, 'utf8'), { level: 1 });
        const wrapped = JSON.stringify({ __gz: gz.toString('base64') });
        const wrappedBytes = Buffer.byteLength(wrapped, 'utf8');
        if (wrappedBytes < bytes) {
          payload = wrapped;
          wireBytes = wrappedBytes;
          this.stats.bytesSaved += (bytes - wrappedBytes);
          this.link.bytesSaved = this.stats.bytesSaved;
        }
      } catch { /* fallback to plain */ }
    }
    try {
      socket.send(payload);
      this.stats.framesSent += 1;
      this.stats.bytesSent += wireBytes;
      this.link.framesSent = this.stats.framesSent;
      this.link.bytesSent = this.stats.bytesSent;
      return true;
    } catch (error) {
      this.log('warn', `send failed: ${statusOfError(error)}`);
      return false;
    }
  }

  socketForNode(targetNodeId) {
    if (this.role === 'hub' && targetNodeId && targetNodeId !== this.instanceId) {
      const node = this.nodes.get(targetNodeId);
      if (node?.ws && node.ws.readyState === WebSocket.OPEN) return node.ws;
      for (const socket of this.sockets) {
        if (socket.readyState === WebSocket.OPEN && socket.remoteNodeId === targetNodeId) return socket;
      }
      return undefined;
    }
    return this.primarySocket();
  }

  broadcastFrame(frame, { excludeWs = null, targetNodeId = null } = {}) {
    if (targetNodeId) {
      const outFrame = frame?.targetNodeId ? frame : { ...frame, targetNodeId };
      const dst = this.socketForNode(targetNodeId);
      return dst ? this.sendTo(dst, outFrame) : false;
    }
    let sent = false;
    for (const socket of this.sockets) {
      if (socket === excludeWs || socket.readyState !== WebSocket.OPEN) continue;
      if (this.sendTo(socket, frame)) sent = true;
    }
    return sent;
  }

  sendFrame(frame) {
    return this.broadcastFrame(frame);
  }

  helloFrame() {
    return {
      type: 'hello',
      protocol: PROTOCOL,
      ...this.hostInfo,
      pluginVersion: this.pluginVersion,
      caps: { gz: true, digestManifest: true },
      digests: this.computeSectionDigests(),
      timeZone: this.timeZone,
      time: now(),
    };
  }

  attachSocket(ws, isOutbound) {
    ws.isOutbound = isOutbound;
    ws.peerHello = false;
    ws.manifestSent = false;
    ws.manifestReceived = false;
    ws.isAlive = true;
    ws.lastPongAt = now();
    ws.lastPingSentAt = 0;
    ws.rttMs = 0;
    this.sockets.add(ws);
    if (!isOutbound) this.sendTo(ws, this.helloFrame());
    ws.on('pong', (buf) => {
      const tsNow = now();
      ws.isAlive = true;
      ws.lastPongAt = tsNow;
      this.link.lastSeenAt = tsNow;
      const sentAt = Number(buf && buf.length ? buf.toString('utf8') : '') || ws.lastPingSentAt || 0;
      if (sentAt > 0 && tsNow >= sentAt) {
        const rtt = Math.min(60000, Math.max(1, tsNow - sentAt));
        ws.rttMs = rtt;
        this.link.rttMs = rtt;
        if (ws.remoteNodeId) {
          const n = this.nodes.get(ws.remoteNodeId);
          if (n) { n.rttMs = rtt; n.lastSeenAt = tsNow; }
        }
      }
    });
    ws.on('message', (data, isBinary) => {
      if (isBinary) return;
      void this.handleIncoming(ws, data).catch((error) => this.log('warn', `frame handler failed: ${statusOfError(error)}`));
    });
    ws.on('close', () => {
      this.sockets.delete(ws);
      if (this.outbound === ws) this.outbound = null;
      const closedNodeId = ws.remoteNodeId || '';
      if (closedNodeId) {
        const stillOpen = [...this.sockets].some((s) => s.readyState === WebSocket.OPEN && s.remoteNodeId === closedNodeId);
        if (!stillOpen) {
          const n = this.nodes.get(closedNodeId);
          if (n) {
            n.online = false;
            n.status = 'offline';
            n.lastDisconnectedAt = now();
            n.ws = null;
            if (this.role === 'hub') {
              this.broadcastFrame({ type: 'node.status', node: this.publicNodesList().find((x) => x.instanceId === closedNodeId) }, { excludeWs: ws });
            }
          }
          this.schedulePeerOfflineCleanup(closedNodeId);
        }
      }
      this.link.lastDisconnectedAt = now();
      this.failPendingForSocket(ws);
      this.refreshLinkStatus();
      this.log('info', `socket closed (${isOutbound ? 'outbound' : 'inbound'} node=${closedNodeId || '?'}); online=${this.link.online}`);
    });
    ws.on('error', (error) => {
      this.link.lastError = statusOfError(error);
      this.log('warn', `socket error: ${this.link.lastError}`);
      try { ws.terminate(); } catch { /* ignore */ }
    });
    if (isOutbound) this.sendTo(ws, this.helloFrame());
    this.refreshLinkStatus();
  }

  failPendingForSocket(ws) {
    for (const [id, pending] of this.rpcPending) {
      if (pending.socket === ws || !pending.socket) {
        clearTimeout(pending.timer);
        this.rpcPending.delete(id);
        pending.reject(new Error('对端连接已断开'));
      }
    }
    for (const [reqId, pending] of this.historyRequests) {
      if (pending.socket === ws || !pending.socket) {
        clearTimeout(pending.timer);
        this.historyRequests.delete(reqId);
        this.historyBySession.delete(pending.sessionId);
        pending.reject(new Error('对端连接已断开，稍后会自动补同步'));
      }
    }
  }

  checkHeartbeats() {
    const timeout = Math.max(10000, this.config.heartbeatMs * 2.5);
    for (const ws of [...this.sockets]) {
      if (ws.readyState !== WebSocket.OPEN) continue;
      if (now() - (ws.lastPongAt || now()) > timeout) {
        this.log('warn', 'heartbeat timeout; terminating socket');
        try { ws.terminate(); } catch { /* ignore */ }
        continue;
      }
      try {
        const tsNow = now();
        ws.lastPingSentAt = tsNow;
        ws.ping(Buffer.from(String(tsNow)));
      } catch { /* ignore */ }
    }
  }

  async handleUpgrade(req, socket, head) {
    let token;
    try { token = await this.resolveToken(); } catch { token = undefined; }
    if (!token) {
      this.refuseUpgrade(socket, 403, 'forbidden');
      return;
    }
    const header = req.headers.authorization;
    if (typeof header !== 'string' || !safeEqual(header, `Bearer ${token}`)) {
      this.refuseUpgrade(socket, 401, 'unauthorized');
      return;
    }
    try {
      this.wsServer.handleUpgrade(req, socket, head, (ws) => this.attachSocket(ws, false));
    } catch (error) {
      this.log('warn', `upgrade failed: ${statusOfError(error)}`);
      try { socket.destroy(); } catch { /* ignore */ }
    }
  }

  refuseUpgrade(socket, status, body) {
    try {
      socket.end(`HTTP/1.1 ${status} ${status === 401 ? 'Unauthorized' : status === 403 ? 'Forbidden' : 'Service Unavailable'}\r\nConnection: close\r\nCache-Control: no-store\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
    } catch { /* ignore */ }
    try { socket.destroy(); } catch { /* ignore */ }
  }

  startDialLoop() {
    void (async () => {
      let backoff = Math.max(500, Number(this.config.reconnectMinMs) || 1200);
      while (!this.disposed) {
        if (this.role === 'hub' && !this.hubOrigin) {
          await sleep(1500);
          continue;
        }
        if (this.outbound && (this.outbound.readyState === WebSocket.OPEN || this.outbound.readyState === WebSocket.CONNECTING)) {
          await sleep(800);
          continue;
        }
        const token = await this.resolveToken();
        if (!token) {
          this.refreshLinkStatus();
          await sleep(2500);
          continue;
        }
        this.refreshLinkStatus();
        try {
          await this.dialOnce(token);
        } catch (error) {
          this.link.lastError = statusOfError(error);
          this.log('warn', `dial failed: ${this.link.lastError}`);
        }
        if (this.disposed) break;
        this.refreshLinkStatus();
        this.link.reconnectAttempt = (this.link.reconnectAttempt || 0) + 1;
        this.emitStatus();
        await sleep(backoff);
        backoff = Math.min(Math.max(backoff * 1.6, 1000), Number(this.config.reconnectMaxMs) || 10000);
        if (this.link.online) backoff = Math.max(500, Number(this.config.reconnectMinMs) || 1200);
      }
    })();
  }

  async dialOnce(token) {
    const linkUrl = buildWsLinkUrl(this.peerOrigin || this.hubOrigin);
    if (!linkUrl) {
      throw new Error(`无效的 Hub 地址: ${this.peerOrigin || this.hubOrigin || '未配置'}`);
    }
    await new Promise((resolvePromise, rejectPromise) => {
      let settled = false;
      const ws = new WebSocket(linkUrl, {
        headers: { Authorization: `Bearer ${token}` },
        handshakeTimeout: 10000,
        maxPayload: MAX_FRAME_BYTES,
        perMessageDeflate: false,
      });
      this.outbound = ws;
      const done = (error) => {
        if (settled) return;
        settled = true;
        if (this.outbound === ws) this.outbound = null;
        if (error) rejectPromise(error); else resolvePromise();
      };
      ws.once('open', () => {
        this.link.lastError = '';
        this.link.reconnectAttempt = 0;
        this.attachSocket(ws, true);
      });
      ws.once('close', () => done());
      ws.once('error', (error) => {
        this.link.lastError = statusOfError(error);
        done(error);
      });
    });
  }

  // ---------------------------------------------------------------------------
  // Protocol
  // ---------------------------------------------------------------------------

  rawToText(data) {
    if (typeof data === 'string') return data;
    if (Buffer.isBuffer(data)) return data.toString('utf8');
    if (Array.isArray(data)) return Buffer.concat(data).toString('utf8');
    if (data instanceof ArrayBuffer) return Buffer.from(data).toString('utf8');
    return String(data ?? '');
  }

  async handleIncoming(ws, data) {
    const text = this.rawToText(data);
    const bytes = Buffer.byteLength(text, 'utf8');
    this.stats.framesReceived += 1;
    this.stats.bytesReceived += bytes;
    this.link.framesReceived = this.stats.framesReceived;
    this.link.bytesReceived = this.stats.bytesReceived;
    this.link.lastSeenAt = now();
    if (bytes > MAX_FRAME_BYTES) {
      this.log('warn', `dropping oversized inbound frame bytes=${bytes}`);
      return;
    }
    let frame;
    try { frame = JSON.parse(text); } catch { return; }
    if (isObject(frame) && typeof frame.__gz === 'string') {
      try {
        const rawBuf = gunzipSync(Buffer.from(frame.__gz, 'base64'));
        if (rawBuf.length > MAX_FRAME_BYTES) {
          this.log('warn', `dropping oversized inflated frame bytes=${rawBuf.length}`);
          return;
        }
        frame = JSON.parse(rawBuf.toString('utf8'));
      } catch (err) {
        this.log('warn', `gunzip frame failed: ${statusOfError(err)}`);
        return;
      }
    }
    if (!isObject(frame) || typeof frame.type !== 'string') return;

    // Hub relay: route targeted RPC/history/requests between child nodes seamlessly
    if (this.role === 'hub') {
      if (frame.type === 'rpc.result' && this.relayedRpc.has(frame.id)) {
        const entry = this.relayedRpc.get(frame.id);
        clearTimeout(entry.timer);
        this.relayedRpc.delete(frame.id);
        if (entry.originWs && entry.originWs.readyState === WebSocket.OPEN) {
          this.sendTo(entry.originWs, frame);
        }
        return;
      }
      if ((frame.type === 'history.chunk' || frame.type === 'history.error') && this.relayedHistory.has(frame.reqId)) {
        const entry = this.relayedHistory.get(frame.reqId);
        if (entry.originWs && entry.originWs.readyState === WebSocket.OPEN) {
          this.sendTo(entry.originWs, frame);
        }
        if (frame.type === 'history.error' || frame.done) {
          clearTimeout(entry.timer);
          this.relayedHistory.delete(frame.reqId);
        }
        return;
      }
      if (frame.targetNodeId && frame.targetNodeId !== this.instanceId) {
        const dst = this.socketForNode(frame.targetNodeId);
        const relayed = { ...frame, fromNodeId: frame.fromNodeId || ws.remoteNodeId || '' };
        if (frame.type === 'rpc') {
          if (!dst) {
            this.sendTo(ws, { type: 'rpc.result', id: frame.id, ok: false, error: `目标节点 ${frame.targetNodeId} 当前离线` });
            return;
          }
          const timer = setTimeout(() => { this.relayedRpc.delete(frame.id); }, 60000);
          try { timer.unref?.(); } catch { /* ignore */ }
          this.relayedRpc.set(frame.id, { originWs: ws, timer });
          this.sendTo(dst, relayed);
          return;
        }
        if (frame.type === 'history.request') {
          if (!dst) {
            this.sendTo(ws, { type: 'history.error', reqId: frame.reqId, error: `目标节点 ${frame.targetNodeId} 当前离线` });
            return;
          }
          const timer = setTimeout(() => { this.relayedHistory.delete(frame.reqId); }, 60000);
          try { timer.unref?.(); } catch { /* ignore */ }
          this.relayedHistory.set(frame.reqId, { originWs: ws, timer });
          this.sendTo(dst, relayed);
          return;
        }
        if (dst) this.sendTo(dst, relayed);
        return;
      }
      // Fan out live state frames from one child node to all other connected child nodes
      const fanoutTypes = new Set([
        'session.upsert', 'session.event', 'session.stream', 'session.remove',
        'session.readStatus', 'session.unarchive',
        'workspace.upsert', 'workspace.remove', 'memory.put', 'memory.remove', 'memory.override',
        'skill.put', 'skill.remove', 'schedules.snapshot', 'models.meta', 'plugins.meta',
        'prompt.open', 'prompt.close',
        'layout.order', 'folder.sessionOrder', 'layout.pinOrder',
        'instructions.put', 'modelPrefs.put',
      ]);
      if (fanoutTypes.has(frame.type) && this.sockets.size > 1) {
        this.broadcastFrame(frame, { excludeWs: ws });
      }
    }

    switch (frame.type) {
      case 'hello':
        this.handleHello(ws, frame);
        break;
      case 'node.status':
        if (isObject(frame.node) && typeof frame.node.instanceId === 'string' && frame.node.instanceId !== this.instanceId) {
          const nid = frame.node.instanceId;
          const prev = this.nodes.get(nid) || {};
          this.nodes.set(nid, { ...prev, ...frame.node, ws: prev.ws || null });
          if (frame.node.online) this.cancelPeerOfflineCleanup(nid);
          else this.schedulePeerOfflineCleanup(nid);
          this.emitStatus();
          this.emitSnapshotDebounced();
        }
        break;
      case 'manifest':
        this.handleManifest(ws, frame);
        break;
      case 'session.upsert':
        this.handleRemoteSessionUpsert(frame.session);
        break;
      case 'session.event':
        this.handleRemoteSessionEvent(frame);
        break;
      case 'session.stream':
        this.handleRemoteStream(frame);
        break;
      case 'session.remove':
        if (typeof frame.sessionId === 'string') {
          const existing = this.sessions.get(frame.sessionId);
          if (existing && existing.hostId === this.peerInstanceId) {
            this.sessions.delete(frame.sessionId);
            this.historySynced.delete(frame.sessionId);
            this.historyState.delete(frame.sessionId);
            this.archiveMirrorSession(frame.sessionId);
            this.removeSessionCacheFile(frame.sessionId);
            this.emitUi({ type: 'session.remove', sessionId: frame.sessionId });
            this.emitUi({ type: 'snapshot' });
            this.schedulePersist();
          }
        }
        break;
      case 'workspace.upsert':
        if (isObject(frame.folder) && typeof frame.folder.key === 'string') {
          const folder = { ...frame.folder, hostId: frame.folder.hostId || this.peerInstanceId, hostLabel: frame.folder.hostLabel || this.peerLabel(), isLocal: false };
          if (!folder.isProxy) {
            this.folders.set(folder.key, folder);
            this.dirtyState = true;
            this.schedulePersist();
            void this.ensureProxyWorkspaces().catch((error) => this.log('warn', `ensureProxyWorkspaces: ${statusOfError(error)}`));
            this.emitUi({ type: 'snapshot' });
          }
        }
        break;
      case 'workspace.remove':
        if (typeof frame.key === 'string') {
          const folder = this.folders.get(frame.key);
          if (folder && folder.hostId === this.peerInstanceId) {
            this.folders.delete(frame.key);
            void this.deleteProxyWorkspace(frame.key).catch((error) => this.log('warn', `deleteProxyWorkspace: ${statusOfError(error)}`));
            for (const [id, summary] of [...this.sessions]) {
              if (summary.folderKey === frame.key) summary.folderKey = `${this.peerInstanceId}:unfiled`;
            }
            this.emitUi({ type: 'snapshot' });
          }
        }
        break;
      case 'history.request':
        void this.handleHistoryRequest(frame, ws);
        break;
      case 'history.chunk':
        this.handleHistoryChunk(frame);
        break;
      case 'history.error':
        this.failHistoryRequest(frame.reqId, frame.error || '对端读取会话历史失败');
        break;
      case 'attachment.request':
        void this.handleAttachmentRequest(frame, ws);
        break;
      case 'attachment.put':
        this.handleAttachmentPut(frame);
        break;
      case 'file.request':
        void this.handleFileRequest(frame, ws);
        break;
      case 'file.put':
        this.handleFilePut(frame);
        break;
      case 'memory.request':
        void this.handleMemoryRequest(frame, ws);
        break;
      case 'memory.put':
        void this.handleMemoryPut(frame, ws);
        break;
      case 'memory.remove':
        if (typeof frame.path === 'string' && frame.path.startsWith('shared/')) {
          this.removeMemoryFile(frame.path);
          this.emitSnapshotDebounced();
        }
        break;
      case 'memory.override':
        if (typeof frame.path === 'string') {
          this.applyMemoryOverrideLocal(frame.path, frame.mode, { broadcast: false });
        }
        break;
      case 'skill.request':
        void this.handleSkillRequest(frame, ws);
        break;
      case 'skill.put':
        void this.handleSkillPut(frame, ws);
        break;
      case 'skill.remove':
        if (typeof frame.name === 'string' && this.skills.has(frame.name)) {
          this.skills.delete(frame.name);
          try { rmSync(join(this.skillsDir, frame.name), { recursive: true, force: true }); } catch { /* ignore */ }
          try { rmSync(join(this.skillTargetDir, frame.name), { recursive: true, force: true }); } catch { /* ignore */ }
          this.emitSnapshotDebounced();
        }
        break;
      case 'schedules.snapshot':
        this.mergeSchedulesSnapshot(frame);
        break;
      case 'prompt.open':
        this.handleRemotePromptOpen(frame, ws);
        break;
      case 'prompt.close':
        this.handleRemotePromptClose(frame, ws);
        break;
      case 'session.readStatus':
        this.applyRemoteReadStatus(frame.sessionId, frame.state, { broadcastFrom: ws });
        break;
      case 'session.unarchive':
        void this.handleRemoteSessionUnarchive(frame.sessionId);
        break;
      case 'layout.order':
        void this.applyRemoteFolderOrder(frame.folderOrder, frame.updatedAt);
        break;
      case 'folder.sessionOrder':
        void this.applyRemoteSessionOrder(frame.folderKey, frame.sessionIds, frame.updatedAt);
        break;
      case 'layout.pinOrder':
        void this.applyRemotePinOrder(frame.hostId, frame.pinnedSessionIds, frame.updatedAt);
        break;
      case 'instructions.request':
        this.handleInstructionsRequest(ws);
        break;
      case 'instructions.put':
        this.handleInstructionsPut(frame);
        break;
      case 'modelPrefs.put':
        void this.handleModelPrefsPut(frame.prefs);
        break;
      case 'models.meta':
        this.reconcileRemoteModelsMeta(ws, frame.providers);
        break;
      case 'models.request':
        void this.handleModelsRequest(frame, ws);
        break;
      case 'models.put':
        void this.handleModelsPut(frame, ws);
        break;
      case 'plugins.meta':
        this.reconcileRemotePluginsMeta(ws, frame.plugins);
        break;
      case 'plugins.request':
        void this.handlePluginsRequest(frame, ws);
        break;
      case 'plugins.put':
        void this.handlePluginsPut(frame);
        break;
      case 'plugins.remove':
        void this.handlePluginsRemove(frame);
        break;
      case 'rpc':
        void this.handleRpc(frame, ws);
        break;
      case 'rpc.result':
        this.handleRpcResult(frame);
        break;
      default:
        break;
    }
  }

  peerLabel() {
    return this.peerInfo?.displayName || this.peerInfo?.platformLabel || this.peerInstanceId;
  }

  handleHello(ws, frame) {
    if (frame.protocol !== PROTOCOL) {
      this.log('warn', `protocol mismatch peer=${frame.instanceId} protocol=${frame.protocol}`);
      return;
    }
    if (typeof frame.instanceId !== 'string' || frame.instanceId.length === 0) return;
    if (frame.instanceId === this.instanceId) {
      this.log('warn', 'peer reports the same instanceId; check config.json on both hosts');
    }
    if (frame.instanceId !== this.peerInstanceId) {
      this.log('warn', `peer announces ${frame.instanceId}, configured ${this.peerInstanceId}`);
      this.peerInstanceId = frame.instanceId;
    }
    const prevNode = this.nodes.get(frame.instanceId);
    const isMetaRefresh = Boolean(prevNode && prevNode.ws === ws && prevNode.online);
    const tsNow = now();
    ws.peerHello = true;
    ws.remoteNodeId = frame.instanceId;
    ws.remoteCaps = isObject(frame.caps) ? frame.caps : (ws.remoteCaps || {});
    ws.remotePluginVersion = typeof frame.pluginVersion === 'string' ? frame.pluginVersion : (ws.remotePluginVersion || '');
    if (!isMetaRefresh) {
      try {
        ws.lastPingSentAt = tsNow;
        ws.ping(Buffer.from(String(tsNow)));
      } catch { /* ignore */ }
    }
    const nodeEntry = {
      instanceId: frame.instanceId,
      displayName: frame.displayName || frame.platformLabel || frame.instanceId,
      badgeLabel: frame.badgeLabel || (frame.instanceId === 'server' ? '云端' : frame.instanceId === 'pc' ? 'PC' : String(frame.displayName || frame.instanceId).slice(0, 8)),
      badgeColor: frame.badgeColor || (frame.role === 'hub' ? 'blue' : 'teal'),
      role: frame.role || (frame.instanceId === 'server' ? 'hub' : 'node'),
      platform: frame.platform || '',
      platformLabel: frame.platformLabel || platformLabel(frame.platform || ''),
      hostname: frame.hostname || '',
      homeDir: frame.homeDir || '',
      dshHome: frame.dshHome || '',
      version: frame.version || '',
      pluginVersion: ws.remotePluginVersion,
      rttMs: Number(ws.rttMs || 0),
      timeZone: frame.timeZone || '',
      hostProfile: isObject(frame.hostProfile) ? frame.hostProfile : buildHostProfile(frame.platform || ''),
      online: true,
      status: 'connected',
      lastConnectedAt: isMetaRefresh ? Number(prevNode.lastConnectedAt || tsNow) : tsNow,
      connectedSince: isMetaRefresh ? Number(prevNode.connectedSince || tsNow) : tsNow,
      lastSeenAt: tsNow,
      ws,
    };
    this.nodes.set(frame.instanceId, nodeEntry);
    this.cancelPeerOfflineCleanup(frame.instanceId);
    this.peerInfo = {
      instanceId: nodeEntry.instanceId,
      displayName: nodeEntry.displayName,
      badgeLabel: nodeEntry.badgeLabel,
      badgeColor: nodeEntry.badgeColor,
      role: nodeEntry.role,
      platform: nodeEntry.platform,
      platformLabel: nodeEntry.platformLabel,
      hostname: nodeEntry.hostname,
      version: nodeEntry.version,
      timeZone: nodeEntry.timeZone,
      hostProfile: nodeEntry.hostProfile,
      lastSeenAt: nodeEntry.lastSeenAt,
    };
    this.link.lastSeenAt = tsNow;
    this.link.lastError = '';
    if (isMetaRefresh) {
      let metaChanged = false;
      for (const [fKey, f] of this.folders.entries()) {
        if (!f || f.hostId !== frame.instanceId) continue;
        if (f.hostLabel !== nodeEntry.displayName || f.badgeLabel !== nodeEntry.badgeLabel || f.badgeColor !== nodeEntry.badgeColor) {
          this.folders.set(fKey, {
            ...f,
            hostLabel: nodeEntry.displayName,
            badgeLabel: nodeEntry.badgeLabel,
            badgeColor: nodeEntry.badgeColor,
            updatedAt: tsNow,
          });
          metaChanged = true;
        }
      }
      for (const s of this.sessions.values()) {
        if (!s || s.hostId !== frame.instanceId) continue;
        if (s.hostLabel !== nodeEntry.displayName) {
          s.hostLabel = nodeEntry.displayName;
          this.dirtySessions = true;
        }
      }
      if (metaChanged) {
        this.dirtyState = true;
        this.schedulePersist();
      }
    } else {
      this.pendingAttachments.clear();
    }
    if (this.role === 'hub') {
      const pubNode = this.publicNodesList().find((x) => x.instanceId === frame.instanceId);
      if (pubNode) this.broadcastFrame({ type: 'node.status', node: pubNode }, { excludeWs: ws });
    }
    this.refreshLinkStatus();
    if (isMetaRefresh) {
      this.emitUi({ type: 'snapshot' });
    } else if (!ws.manifestSent) {
      this.sendManifest(ws);
    }
  }

  localFolders() {
    return [...this.folders.values()].filter((folder) => folder.hostId === this.instanceId);
  }

  localSessions() {
    return [...this.sessions.values()].filter((summary) => summary.hostId === this.instanceId);
  }

  localScheduleEntries() {
    return [...this.schedules.values()].filter((item) => item.hostId === this.instanceId);
  }

  sendManifest(ws) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    ws.manifestSent = true;
    const isHub = this.role === 'hub';
    const recipient = ws.remoteNodeId || '';
    const allFolders = isHub
      ? [...this.folders.values()].filter((f) => f && !f.isProxy && f.hostId !== recipient)
      : this.localFolders();
    const allSessions = isHub
      ? [...this.sessions.values()].filter((s) => s && s.hostId !== recipient).map((summary) => ({ ...summary }))
      : this.localSessions().map((summary) => ({ ...summary }));
    const allSchedules = isHub
      ? [...this.schedules.values()].filter((s) => s && s.hostId !== recipient)
      : this.localScheduleEntries();
    const frame = {
      type: 'manifest',
      protocol: PROTOCOL,
      instanceId: this.instanceId,
      generatedAt: now(),
      nodes: isHub ? this.publicNodesList().filter((n) => n.instanceId !== recipient) : undefined,
      folders: allFolders,
      sessions: allSessions,
      memory: [...this.memoryIndex.values()].map((item) => ({
        path: item.path, hash: item.hash, size: item.size, updatedAt: item.updatedAt, hostId: item.hostId, shared: Boolean(item.shared),
      })),
      memoryOverrides: isObject(this.config.memoryOverrides) ? this.config.memoryOverrides : {},
      skills: [...this.skills.values()].map((skill) => ({
        name: skill.name, description: skill.description, platforms: skill.platforms, hash: skill.hash,
        updatedAt: skill.updatedAt, sourceHost: skill.sourceHost, fileCount: skill.files?.length ?? 0,
      })),
      schedules: allSchedules,
      prompts: isHub ? this.collectPromptsForManifest(recipient) : this.collectLocalActivePrompts(),
      readStates: [...this.sessionReadStates.entries()].map(([sessionId, state]) => ({ sessionId, ...state })),
      folderOrder: this.folderOrder,
      folderOrderUpdatedAt: this.folderOrderUpdatedAt,
      pinnedOrder: this.localPinnedSessionIds(),
      pinnedOrderUpdatedAt: this.pinnedOrderUpdatedAt.get(this.instanceId) || 0,
      globalInstructions: this.config.syncGlobalInstructions !== false ? this.globalInstructions : null,
      globalModelPrefs: this.config.syncGlobalModelPrefs !== false ? this.globalModelPrefs : null,
      digests: this.computeSectionDigests(),
      models: this.modelManifestEntries(),
      plugins: this.pluginManifestEntries(),
      attachments: this.listLocalAttachmentManifest(),
    };
    this.sendTo(ws, frame);
  }

  handleManifest(ws, frame) {
    if (frame.protocol !== PROTOCOL) return;
    if (typeof frame.instanceId !== 'string' || frame.instanceId.length === 0) return;
    if (frame.instanceId === this.instanceId) return;
    if (frame.instanceId !== this.peerInstanceId) {
      this.peerInstanceId = frame.instanceId;
    }
    ws.manifestReceived = true;
    const peer = frame.instanceId;
    const peerLabel = this.peerLabel();
    if (Array.isArray(frame.nodes)) {
      for (const rn of frame.nodes) {
        if (!rn || typeof rn.instanceId !== 'string' || !rn.instanceId || rn.instanceId === this.instanceId) continue;
        const prev = this.nodes.get(rn.instanceId) || {};
        this.nodes.set(rn.instanceId, { ...prev, ...rn, ws: prev.ws || null });
      }
    }
    const incomingFolders = Array.isArray(frame.folders) ? frame.folders : [];
    const incomingFolderKeys = new Set();
    for (const raw of incomingFolders) {
      if (!raw || typeof raw.key !== 'string') continue;
      if (raw.isProxy) continue;
      const ownerId = raw.hostId && raw.hostId !== this.instanceId ? raw.hostId : peer;
      const ownerNode = this.nodes.get(ownerId);
      const folder = {
        ...raw,
        hostId: ownerId,
        hostLabel: raw.hostLabel || ownerNode?.displayName || peerLabel,
        badgeLabel: raw.badgeLabel || ownerNode?.badgeLabel || '',
        badgeColor: raw.badgeColor || ownerNode?.badgeColor || '',
        isLocal: false,
      };
      incomingFolderKeys.add(folder.key);
      this.folders.set(folder.key, folder);
    }
    if (incomingFolderKeys.size > 0) {
      for (const [key, folder] of [...this.folders]) {
        if (folder.hostId === peer && !incomingFolderKeys.has(key)) {
          this.folders.delete(key);
          void this.deleteProxyWorkspace(key).catch((error) => this.log('warn', `deleteProxyWorkspace: ${statusOfError(error)}`));
        }
      }
    }

    const incomingSessions = Array.isArray(frame.sessions) ? frame.sessions : [];
    const incomingIds = new Set();
    for (const raw of incomingSessions) {
      if (!raw || typeof raw.id !== 'string') continue;
      incomingIds.add(raw.id);
      const existing = this.sessions.get(raw.id);
      const ownerId = raw.hostId && raw.hostId !== this.instanceId ? raw.hostId : peer;
      const ownerNode = this.nodes.get(ownerId);
      let yieldedOwnership = false;
      if (existing && existing.hostId === this.instanceId) {
        if (!this.isNewerOwnership(raw, existing)) continue;
        yieldedOwnership = true;
        this.takenOverLocalIds.delete(raw.id);
        this.mirrorSessionIds.add(raw.id);
        this.removeSessionCacheFile(raw.id);
        this.mirrorCursorState.delete(raw.id);
        this.activeStreams.delete(raw.id);
        const base = Number.isFinite(Number(raw.takeoverBaseSeq)) ? Number(raw.takeoverBaseSeq) : -1;
        this.historySynced.set(raw.id, base);
        this.mirroredRemoteSeq.set(raw.id, base);
        this.log('info', `yielded ownership of ${raw.id} to ${ownerId} (epoch=${raw.ownerEpoch ?? 0} baseSeq=${base})`);
      }
      const localLast = yieldedOwnership ? -1 : this.eventsLastSeq(raw.id);
      const lastSeq = yieldedOwnership
        ? Math.max(Number(raw.lastSeq ?? -1), Number(raw.takeoverBaseSeq ?? -1))
        : Math.max(Number(raw.lastSeq ?? -1), localLast, existing?.lastSeq ?? -1);
      const summary = {
        ...(existing || {}),
        ...raw,
        id: raw.id,
        hostId: ownerId,
        hostLabel: raw.hostLabel || ownerNode?.displayName || peerLabel,
        isLocal: false,
        folderKey: raw.folderKey || existing?.folderKey || `${ownerId}:unfiled`,
        title: raw.title || existing?.title || '',
        running: Boolean(raw.running),
        offlineInterrupted: false,
        lastSeq,
        updatedAt: Math.max(Number(raw.updatedAt ?? 0), Number(existing?.updatedAt ?? 0)),
        ...(raw.ownerEpoch !== undefined ? { ownerEpoch: Number(raw.ownerEpoch) || 0 } : {}),
        ...(raw.ownerChangedAt !== undefined ? { ownerChangedAt: Number(raw.ownerChangedAt) || 0 } : {}),
        ...(raw.takenOverFrom !== undefined ? { takenOverFrom: raw.takenOverFrom } : {}),
        ...(raw.takenOverFromLabel !== undefined ? { takenOverFromLabel: raw.takenOverFromLabel } : {}),
        ...(raw.takeoverBaseSeq !== undefined ? { takeoverBaseSeq: Number(raw.takeoverBaseSeq) } : {}),
      };
      this.sessions.set(raw.id, summary);
      this.mirrorSessionIds.add(raw.id);
      if (this.isArchivedSession(raw.id) && !raw.archived) {
        void this.unarchiveLocalMirror(raw.id).catch(() => { /* ignore */ });
      }
      if (typeof raw.pinned === 'boolean') {
        void this.syncRemotePinState(raw.id, raw.pinned).catch(() => { /* ignore */ });
      }
      if (lastSeq < 0 && !this.historySynced.has(raw.id)) {
        this.historyState.set(raw.id, { status: 'idle', error: '' });
      }
    }
    if (incomingIds.size > 0) {
      for (const [id, summary] of [...this.sessions]) {
        if (summary.hostId === peer && !incomingIds.has(id)) {
          this.sessions.delete(id);
          this.historySynced.delete(id);
          this.historyState.delete(id);
          this.archiveMirrorSession(id);
          this.removeSessionCacheFile(id);
        }
      }
    }
    for (const id of incomingIds) {
      this.syncMirrorHostRunningStatus(id, true);
    }

    // Memory: host-scoped files are owned by their host; shared files converge
    // on (updatedAt, hash). Push our newer files and request missing peer files.
    const peerMemory = new Map((Array.isArray(frame.memory) ? frame.memory : []).map((item) => [item.path, item]));
    for (const item of this.memoryIndex.values()) {
      const other = peerMemory.get(item.path);
      if (other && other.hash === item.hash) continue;
      if (item.shared) {
        if (other && this.compareVersion(other, item) > 0) continue;
      } else if (item.hostId !== this.instanceId) {
        continue;
      }
      this.sendMemoryPut(item.path, ws);
    }
    const requestedMemory = [];
    for (const [path, other] of peerMemory) {
      const local = this.memoryIndex.get(path);
      if (local && local.hash === other.hash) continue;
      if (local && local.hostId === this.instanceId) continue;
      if (local && this.compareVersion(local, other) > 0) continue;
      requestedMemory.push(path);
    }
    if (requestedMemory.length > 0) this.sendTo(ws, { type: 'memory.request', paths: requestedMemory });

    // Skills: same deterministic winner rule, using (updatedAt, hash).
    const peerSkills = new Map((Array.isArray(frame.skills) ? frame.skills : []).map((item) => [item.name, item]));
    for (const skill of this.skills.values()) {
      const other = peerSkills.get(skill.name);
      if (other && other.hash === skill.hash) continue;
      if (other && this.compareVersion(other, skill) > 0) continue;
      this.sendSkillPut(skill.name, ws);
    }
    const requestedSkills = [];
    for (const [name, other] of peerSkills) {
      const local = this.skills.get(name);
      if (local && local.hash === other.hash) continue;
      if (local && this.compareVersion(local, other) > 0) continue;
      requestedSkills.push(name);
    }
    if (requestedSkills.length > 0) {
      for (const name of requestedSkills) this.sendTo(ws, { type: 'skill.request', name });
    }

    this.mergeSchedulesSnapshot({ hostId: peer, hostLabel: peerLabel, schedules: Array.isArray(frame.schedules) ? frame.schedules : [] });
    if (Array.isArray(frame.prompts)) {
      const incomingPromptIds = new Set();
      for (const p of frame.prompts) {
        if (!p || typeof p.promptId !== 'string' || !p.promptId || p.hostId === this.instanceId) continue;
        const rec = { ...p, hostId: p.hostId || peer, hostLabel: p.hostLabel || this.nodes.get(p.hostId || peer)?.displayName || peerLabel };
        this.remotePrompts.set(rec.promptId, rec);
        incomingPromptIds.add(rec.promptId);
      }
      for (const [id, existing] of [...this.remotePrompts.entries()]) {
        if (existing?.hostId === peer && !incomingPromptIds.has(id)) {
          this.remotePrompts.delete(id);
          this.emitUi({ type: 'prompt.close', promptId: id, sessionId: existing.sessionId || '' });
        }
      }
    }
    if (Array.isArray(frame.models)) this.reconcileRemoteModelsMeta(ws, frame.models);
    if (Array.isArray(frame.plugins)) this.reconcileRemotePluginsMeta(ws, frame.plugins);
    if (Array.isArray(frame.readStates)) {
      for (const rs of frame.readStates) {
        if (rs && typeof rs.sessionId === 'string') {
          this.applyRemoteReadStatus(rs.sessionId, rs, { silentUi: true });
        }
      }
    }
    if (Array.isArray(frame.folderOrder) && frame.folderOrder.length > 0) {
      void this.applyRemoteFolderOrder(frame.folderOrder, frame.folderOrderUpdatedAt).catch(() => {});
    }
    if (Array.isArray(frame.pinnedOrder)) {
      void this.applyRemotePinOrder(peer, frame.pinnedOrder, frame.pinnedOrderUpdatedAt).catch(() => {});
    }
    if (this.config.syncGlobalInstructions !== false && isObject(frame.globalInstructions)) {
      this.reconcileGlobalInstructionsMeta(ws, frame.globalInstructions);
    }
    if (isObject(frame.memoryOverrides)) {
      if (!isObject(this.config.memoryOverrides)) this.config.memoryOverrides = {};
      let ovChanged = false;
      for (const [mPath, mMode] of Object.entries(frame.memoryOverrides)) {
        const clean = sanitizeRelPath(mPath);
        if (!clean || !['auto', 'all', 'local-only', 'off'].includes(mMode)) continue;
        if (mMode === 'auto') {
          if (clean in this.config.memoryOverrides) { delete this.config.memoryOverrides[clean]; ovChanged = true; }
        } else if (this.config.memoryOverrides[clean] !== mMode) {
          this.config.memoryOverrides[clean] = mMode;
          ovChanged = true;
        }
      }
      if (ovChanged) {
        const diskCfg = readJsonFile(this.configFile, {});
        diskCfg.memoryOverrides = { ...this.config.memoryOverrides };
        writeJsonAtomic(this.configFile, diskCfg);
        this.buildMemoryPrompt({ force: true });
      }
    }
    if (this.config.syncGlobalModelPrefs !== false && isObject(frame.globalModelPrefs)) {
      void this.handleModelPrefsPut(frame.globalModelPrefs).catch(() => {});
    }
    this.rebuildRemoteRunningSubagentIds();
    this.pendingAttachments.clear();
    if (isObject(frame.attachments)) this.reconcileRemoteAttachments(ws, frame.attachments);

    if (isObject(frame.digests)) {
      this.peerDigests.set(peer, { ...frame.digests });
    }
    this.lastSyncAt = now();
    this.link.lastError = '';
    this.refreshLinkStatus();
    void this.ensureProxyWorkspaces()
      .then(() => this.scheduleMaterializeAllRemoteSessions())
      .catch((error) => this.log('warn', `manifest proxy materialize: ${statusOfError(error)}`));
    this.requestMissingHistories();
    this.emitUi({ type: 'snapshot' });
    this.schedulePersist();
    this.log('info', `manifest merged peer=${peer} folders=${incomingFolders.length} sessions=${incomingSessions.length}`);
  }

  compareVersion(a, b) {
    const ta = Number(a?.updatedAt ?? 0);
    const tb = Number(b?.updatedAt ?? 0);
    if (ta !== tb) return ta - tb;
    return String(a?.hash ?? '').localeCompare(String(b?.hash ?? ''));
  }

  handleRemoteSessionUpsert(raw) {
    if (!raw || typeof raw.id !== 'string') return;
    const existing = this.sessions.get(raw.id);
    const ownerId = raw.hostId || this.peerInstanceId;
    let yieldedOwnership = false;
    if (existing && existing.hostId === this.instanceId) {
      if (!this.isNewerOwnership(raw, existing)) return;
      yieldedOwnership = true;
      this.takenOverLocalIds.delete(raw.id);
      this.mirrorSessionIds.add(raw.id);
      this.removeSessionCacheFile(raw.id);
      this.mirrorCursorState.delete(raw.id);
      this.activeStreams.delete(raw.id);
      const base = Number.isFinite(Number(raw.takeoverBaseSeq)) ? Number(raw.takeoverBaseSeq) : -1;
      this.historySynced.set(raw.id, base);
      this.mirroredRemoteSeq.set(raw.id, base);
      this.log('info', `yielded ownership of ${raw.id} to ${ownerId} (epoch=${raw.ownerEpoch ?? 0} baseSeq=${base})`);
    }
    const lastSeq = yieldedOwnership
      ? Math.max(Number(raw.lastSeq ?? -1), Number(raw.takeoverBaseSeq ?? -1))
      : Math.max(Number(raw.lastSeq ?? -1), existing?.lastSeq ?? -1);
    const summary = {
      ...(existing || {}),
      ...raw,
      id: raw.id,
      hostId: ownerId,
      hostLabel: raw.hostLabel || this.nodes.get(ownerId)?.displayName || this.peerLabel(),
      isLocal: false,
      offlineInterrupted: raw.running !== undefined ? false : Boolean(existing?.offlineInterrupted),
      lastSeq,
      updatedAt: Math.max(Number(raw.updatedAt ?? 0), Number(existing?.updatedAt ?? 0)),
      ...(raw.ownerEpoch !== undefined ? { ownerEpoch: Number(raw.ownerEpoch) || 0 } : {}),
      ...(raw.ownerChangedAt !== undefined ? { ownerChangedAt: Number(raw.ownerChangedAt) || 0 } : {}),
      ...(raw.takenOverFrom !== undefined ? { takenOverFrom: raw.takenOverFrom } : {}),
      ...(raw.takenOverFromLabel !== undefined ? { takenOverFromLabel: raw.takenOverFromLabel } : {}),
      ...(raw.takeoverBaseSeq !== undefined ? { takeoverBaseSeq: Number(raw.takeoverBaseSeq) } : {}),
      ...(raw.failed !== undefined ? { failed: Boolean(raw.failed) } : {}),
      ...(raw.lastError !== undefined ? { lastError: typeof raw.lastError === 'string' ? raw.lastError : '' } : {}),
      ...(typeof raw.permissionPreset === 'string' && raw.permissionPreset.trim() && raw.permissionPreset.trim() !== 'custom'
        ? { permissionPreset: raw.permissionPreset.trim() }
        : {}),
      ...(isObject(raw.requestContext) && Number.isSafeInteger(raw.requestContext.contextWindow) && raw.requestContext.contextWindow > 0
        && typeof raw.requestContext.provider === 'string' && raw.requestContext.provider
        && typeof raw.requestContext.model === 'string' && raw.requestContext.model
        ? { requestContext: { provider: raw.requestContext.provider, model: raw.requestContext.model, contextWindow: raw.requestContext.contextWindow } }
        : {}),
    };
    this.sessions.set(raw.id, summary);
    this.mirrorSessionIds.add(raw.id);
    this.rebuildRemoteRunningSubagentIds();
    if (this.isArchivedSession(raw.id) && !raw.archived) {
      void this.unarchiveLocalMirror(raw.id).catch(() => { /* ignore */ });
    }
    this.syncMirrorHostRunningStatus(raw.id, true);
    if (typeof raw.pinned === 'boolean') {
      void this.syncRemotePinState(raw.id, raw.pinned).catch(() => { /* ignore */ });
    }
    this.emitUi({ type: 'session.upsert', session: summary });
    this.emitUi({ type: 'snapshot' });
    this.scheduleMaterializeRemoteSession(raw.id);
    this.requestMissingHistories();
    this.schedulePersist();
  }

  handleRemoteSessionEvent(frame) {
    const sessionId = frame?.sessionId;
    const rawEvent = frame?.event;
    if (typeof sessionId !== 'string' || !rawEvent || typeof rawEvent !== 'object') return;
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId === this.instanceId) return;
    const seq = Number(rawEvent.seq);
    if (!Number.isFinite(seq)) return;
    summary.lastSeq = Math.max(Number(summary.lastSeq ?? -1), seq);
    summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), Number(rawEvent.time ?? 0), now());
    this.historySynced.set(sessionId, Math.max(this.historySynced.get(sessionId) ?? -1, seq));
    if (rawEvent.type === 'session/title' && typeof rawEvent.data?.title === 'string') {
      summary.title = rawEvent.data.title;
    }
    const isHumanUserMsg = rawEvent.type === 'user/message' && (!rawEvent.data?.source || rawEvent.data.source.kind === 'user');
    if (isHumanUserMsg) {
      summary.blank = false;
      summary.running = true;
      summary.failed = false;
      summary.lastError = '';
      summary.offlineInterrupted = false;
    }
    if (rawEvent.type === 'turn/start') {
      summary.running = true;
      summary.failed = false;
      summary.lastError = '';
      summary.offlineInterrupted = false;
    }
    if (rawEvent.type === 'turn/end') {
      summary.running = false;
      summary.offlineInterrupted = false;
      if (rawEvent.data?.reason?.kind === 'error') {
        summary.failed = true;
        summary.lastError = truncate(extractTurnErrorText(rawEvent.data.reason), 240);
      } else {
        summary.failed = false;
        summary.lastError = '';
      }
    }
    if (rawEvent.type === 'permission/preset' && typeof rawEvent.data?.preset === 'string') {
      const perm = rawEvent.data.preset.trim();
      if (perm && perm !== 'custom') summary.permissionPreset = perm;
    }
    if (rawEvent.type === 'request/context') {
      const rc = this.sanitizeMirrorEventData('request/context', rawEvent.data);
      if (rc) summary.requestContext = rc;
    }
    this.syncMirrorHostRunningStatus(sessionId);
    if (rawEvent.type !== 'developer/message' && (rawEvent.type !== 'user/message' || isHumanUserMsg)) {
      const preview = previewFromEvent(rawEvent);
      if (preview) summary.preview = preview;
    }
    const compact = compactEvent(rawEvent);
    if (compact) {
      this.appendEvents(sessionId, [compact], { persist: true, updateSummary: false });
      this.requestMissingAttachments([compact]);
      this.stats.eventsReceived += 1;
      this.link.eventsReceived = this.stats.eventsReceived;
      this.emitUi({ type: 'session.event', sessionId, event: compact });
    }
    this.scheduleMaterializeRemoteSession(sessionId);
    this.emitUi({ type: 'session.upsert', session: summary });
    this.schedulePersist();
  }

  handleRemoteStream(frame) {
    const sessionId = frame?.sessionId;
    const streamFrame = frame?.frame;
    if (typeof sessionId !== 'string' || !streamFrame || typeof streamFrame !== 'object') return;
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId === this.instanceId) return;
    this.applyStream(sessionId, streamFrame);
    this.syncMirrorHostRunningStatus(sessionId);
    this.stats.streamsReceived += 1;
    this.link.streamsReceived = this.stats.streamsReceived;
    this.emitUi({ type: 'session.stream', sessionId, frame: streamFrame });
  }

  applyStream(sessionId, frame) {
    let state = this.activeStreams.get(sessionId);
    if (frame.type === 'start') {
      state = emptyStream(frame.attemptId, frame.revision, frame.turn, frame.step);
      this.activeStreams.set(sessionId, state);
      return state;
    }
    if (!state) {
      state = emptyStream(frame.attemptId, frame.revision, frame.turn, frame.step);
      this.activeStreams.set(sessionId, state);
    }
    applyStreamFrame(state, frame);
    if (frame.type === 'end') {
      if (state.abandoned) {
        this.activeStreams.delete(sessionId);
      } else {
        state.active = false;
      }
    }
    return state;
  }

  // ---------------------------------------------------------------------------
  // Local session hooks and snapshots
  // ---------------------------------------------------------------------------

  registerHooks() {
    this.ctx.on('session/created', (session) => {
      try { this.onSessionCreated(session); } catch (error) { this.log('warn', `session/created: ${statusOfError(error)}`); }
    });
    this.ctx.on('session/event', (session, event) => {
      try { this.onSessionEvent(session, event); } catch (error) { this.log('warn', `session/event: ${statusOfError(error)}`); }
    });
    this.ctx.on('agent/status', ({ agent, status }) => {
      try { this.onAgentStatus(agent, status); } catch (error) { this.log('warn', `agent/status: ${statusOfError(error)}`); }
    });
    this.ctx.on('agent/assistant-stream', ({ agent, frame }) => {
      try { this.onAssistantStream(agent, frame); } catch (error) { this.log('warn', `agent/assistant-stream: ${statusOfError(error)}`); }
    });
    this.ctx.on('schedule/changed', () => {
      void this.refreshSchedules({ broadcast: true }).catch((error) => this.log('warn', `schedule refresh: ${statusOfError(error)}`));
    });
    this.ctx.on('settings/document-updated', (ns) => {
      if (ns === 'llm-pi-ai' && !this.applyingModelsFromPeer) this.scheduleModelsRefresh();
    });
    this.ctx.on('agent-preset/selected', (sessionId, agentPreset) => {
      try {
        if (!sessionId || typeof agentPreset !== 'string' || !agentPreset) return;
        const summary = this.sessions.get(sessionId);
        if (!summary || summary.hostId !== this.instanceId) return;
        if (summary.agentPreset === agentPreset) return;
        summary.agentPreset = agentPreset;
        summary.updatedAt = Math.max(Number(summary.updatedAt || 0), now());
        this.emitUi({ type: 'session.upsert', session: summary });
        if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
        this.schedulePersist();
      } catch (error) { this.log('warn', `agent-preset/selected: ${statusOfError(error)}`); }
    });
  }

  isSubagentOrSide(session) {
    const origin = session?.header?.origin;
    return origin === 'subagent' || origin === 'side';
  }

  isArchivedSession(sessionId) {
    try {
      return Boolean(this.ctx.workspaceRegistry.archivedSessionIds?.includes(sessionId));
    } catch { return false; }
  }

  normFs(value) {
    if (!value) return '';
    const p = normalizeFsPath(value);
    return process.platform === 'win32' ? p.toLowerCase() : p;
  }

  workspacePathOf(workspace) {
    if (!workspace || typeof workspace !== 'object') return '';
    if (typeof workspace.path === 'string' && workspace.path.trim()) return workspace.path.trim();
    if (typeof workspace.rootPath === 'string' && workspace.rootPath.trim()) return workspace.rootPath.trim();
    if (typeof workspace.dir === 'string' && workspace.dir.trim()) return workspace.dir.trim();
    const pickDir = (resources) => {
      if (!Array.isArray(resources)) return '';
      const dir = resources.find((r) => r && r.kind === 'dir' && typeof r.path === 'string' && r.path.trim());
      return dir ? dir.path.trim() : '';
    };
    const fromDirectEnv = pickDir(workspace.defaultEnvironment?.resources);
    if (fromDirectEnv) return fromDirectEnv;
    const envId = workspace.defaultEnvironmentId;
    if (typeof envId === 'string' && envId) {
      try {
        const regEnv = this.ctx.workspaceRegistry?.getEnvironment?.(envId);
        const fromReg = pickDir(regEnv?.resources);
        if (fromReg) return fromReg;
      } catch { /* ignore */ }
      try {
        const wsFile = join(this.dshHome, 'storages', 'workspace.json');
        if (existsSync(wsFile)) {
          const mtimeMs = statSync(wsFile).mtimeMs;
          if (this.wsStorageEnvCache.mtimeMs !== mtimeMs) {
            const parsed = readJsonFile(wsFile, {});
            const envs = parsed?.tables?.environments;
            const map = new Map();
            if (envs && typeof envs === 'object') {
              for (const [id, env] of Object.entries(envs)) {
                const p = pickDir(env?.resources);
                if (p) map.set(id, p);
              }
            }
            this.wsStorageEnvCache = { mtimeMs, map };
          }
          const hit = this.wsStorageEnvCache.map.get(envId);
          if (hit) return hit;
        }
      } catch { /* ignore */ }
    }
    return '';
  }

  isRemoteProxyPath(fsPath) {
    if (!fsPath) return false;
    const norm = this.normFs(fsPath);
    if (this.proxyFolderByPath?.has(norm)) return true;
    return this.pathWithin(this.remoteWorkspacesDir, fsPath);
  }

  isMirrorSession(sessionId, cwd) {
    if (!sessionId) return false;
    if (this.takenOverLocalIds.has(sessionId)) return false;
    const existing = this.sessions.get(sessionId);
    if (existing && existing.hostId === this.instanceId) return false;
    if (this.mirrorSessionIds.has(sessionId)) return true;
    if (cwd && this.isRemoteProxyPath(cwd)) {
      this.mirrorSessionIds.add(sessionId);
      return true;
    }
    if (existing && existing.hostId && existing.hostId !== this.instanceId) {
      this.mirrorSessionIds.add(sessionId);
      return true;
    }
    return false;
  }

  proxyDirForFolder(folder, byNormPath = null) {
    const boundPath = this.proxyWorkspacesByFolderKey?.get(folder.key)?.localProxyPath;
    if (boundPath && (!byNormPath || byNormPath.has(this.normFs(boundPath)))) {
      return boundPath;
    }
    const hostSlug = safeName(folder.hostId);
    const legacyDir = join(this.remoteWorkspacesDir, hostSlug);
    const multiDir = join(this.remoteWorkspacesDir, `${hostSlug}-${safeName(folder.workspaceId || folder.title || 'folder')}`);
    if (existsSync(legacyDir) && !folder._forceMultiDir) {
      const realFolders = [...this.folders.values()]
        .filter((f) => f && f.hostId === folder.hostId && f.workspaceId && f.path && !f.isProxy)
        .sort((a, b) => (a.order ?? 999) - (b.order ?? 999) || String(a.key).localeCompare(String(b.key)));
      if (realFolders.length <= 1 || folder.isLegacyPrimary) return legacyDir;
      if (realFolders[0]?.key === folder.key
        && (!byNormPath || byNormPath.has(this.normFs(legacyDir)) || !byNormPath.has(this.normFs(multiDir)))) {
        return legacyDir;
      }
    }
    return multiDir;
  }

  async ensureProxyWorkspaces() {
    if (this.disposed) return;
    if (this.proxyEnsurePromise) return this.proxyEnsurePromise;
    this.proxyEnsurePromise = (async () => {
      try {
        const registry = this.ctx.workspaceRegistry;
        if (!registry) {
          console.error('[dsh-sync] ensureProxyWorkspaces: workspaceRegistry missing');
          return;
        }
        const remoteFolders = [...this.folders.values()].filter((f) =>
          f && f.hostId && f.hostId !== this.instanceId && f.workspaceId && f.path && !f.isProxy
        );
        const existingWorkspaces = registry.list();
        const byNormPath = new Map(existingWorkspaces.map((ws) => [this.normFs(this.workspacePathOf(ws)), ws]).filter(([k]) => Boolean(k)));
        const nextByKey = new Map();
        const nextByWsId = new Map();
        const nextByPath = new Map();
        const prunedWsIds = new Set();
        let changed = false;

        for (const folder of remoteFolders) {
          const proxyDir = normalizeFsPath(this.proxyDirForFolder(folder, byNormPath));
          ensureDir(proxyDir);
          const normDir = this.normFs(proxyDir);
          let ws = byNormPath.get(normDir);
          if (!ws) {
            try {
              ws = await registry.create(proxyDir, folder.title || folder.hostLabel || folder.hostId);
              if (typeof registry.insertBefore === 'function') {
                await registry.insertBefore(ws.id).catch(() => {});
              }
              changed = true;
              console.log(`[dsh-sync] created proxy workspace "${folder.title}" id=${ws.id} path=${ws.path}`);
            } catch (error) {
              console.error(`[dsh-sync] create proxy workspace "${folder.title}" at ${proxyDir} FAILED:`, statusOfError(error));
              this.log('warn', `create proxy workspace "${folder.title}" at ${proxyDir}: ${statusOfError(error)}`);
              continue;
            }
          }
          if (folder.title && ws.title !== folder.title && typeof ws.setTitle === 'function') {
            try {
              await ws.setTitle(folder.title);
              changed = true;
            } catch (error) {
              console.error(`[dsh-sync] rename proxy workspace "${folder.title}" FAILED:`, statusOfError(error));
              this.log('warn', `rename proxy workspace "${folder.title}": ${statusOfError(error)}`);
            }
          }
          const entry = {
            localWorkspaceId: ws.id,
            localProxyPath: ws.path,
            folderKey: folder.key,
            remoteWorkspaceId: folder.workspaceId,
            hostId: folder.hostId,
            hostLabel: folder.hostLabel || this.peerLabel(),
            remotePath: folder.path,
            title: folder.title || ws.title,
          };
          nextByKey.set(folder.key, entry);
          nextByWsId.set(ws.id, folder.key);
          nextByPath.set(this.normFs(ws.path), folder.key);
        }

        // Auto-prune empty duplicate proxy workspaces belonging to active remote hosts.
        const activeHosts = new Set([...nextByKey.values()].map((e) => e.hostId));
        for (const ws of existingWorkspaces) {
          const wsPath = this.workspacePathOf(ws);
          if (!wsPath || !this.pathWithin(this.remoteWorkspacesDir, wsPath)) continue;
          const normWs = this.normFs(wsPath);
          if (nextByPath.has(normWs)) continue;
          const sessIds = Array.isArray(ws.sessionIds) ? ws.sessionIds : [];
          if (sessIds.length > 0) continue;
          const base = basename(wsPath).toLowerCase();
          const belongsToActiveHost = [...activeHosts].some((hostId) => {
            const slug = safeName(hostId).toLowerCase();
            return base === slug || base.startsWith(`${slug}-`);
          });
          if (!belongsToActiveHost) continue;
          try {
            if (typeof registry.delete === 'function') {
              await registry.delete(ws.id);
            }
            try { rmdirSync(wsPath); } catch { /* ignore non-empty or missing */ }
            this.proxyFolderByWorkspaceId.delete(ws.id);
            prunedWsIds.add(ws.id);
            changed = true;
            console.log(`[dsh-sync] removed empty duplicate proxy workspace "${ws.title}" id=${ws.id} path=${wsPath}`);
          } catch (error) {
            this.log('warn', `prune duplicate proxy workspace ${ws.id}: ${statusOfError(error)}`);
          }
        }

        // Preserve any previously known proxy mappings for already-registered dirs inside remoteWorkspacesDir
        for (const ws of existingWorkspaces) {
          if (prunedWsIds.has(ws.id)) continue;
          const normWs = this.normFs(ws.path);
          if (nextByPath.has(normWs)) continue;
          if (this.pathWithin(this.remoteWorkspacesDir, ws.path)) {
            const oldKey = this.proxyFolderByWorkspaceId.get(ws.id);
            if (oldKey) {
              nextByWsId.set(ws.id, oldKey);
              nextByPath.set(normWs, oldKey);
            }
          }
        }

        this.proxyWorkspacesByFolderKey = nextByKey;
        this.proxyFolderByWorkspaceId = nextByWsId;
        this.proxyFolderByPath = nextByPath;
        if (changed) this.emitUi({ type: 'snapshot' });
      } catch (err) {
        console.error('[dsh-sync] ensureProxyWorkspaces crashed:', statusOfError(err));
      } finally {
        this.proxyEnsurePromise = null;
      }
    })();
    return this.proxyEnsurePromise;
  }

  async deleteProxyWorkspace(folderKey) {
    const entry = this.proxyWorkspacesByFolderKey.get(folderKey);
    if (!entry) return;
    this.proxyWorkspacesByFolderKey.delete(folderKey);
    this.proxyFolderByWorkspaceId.delete(entry.localWorkspaceId);
    this.proxyFolderByPath.delete(this.normFs(entry.localProxyPath));
    try {
      await this.ctx.workspaceRegistry.delete(entry.localWorkspaceId);
    } catch (error) {
      this.log('warn', `delete proxy workspace ${entry.localWorkspaceId}: ${statusOfError(error)}`);
    }
  }

  archiveMirrorSession(sessionId) {
    if (!sessionId || this.applyingArchiveSessions.has(sessionId)) return;
    try {
      const registry = this.ctx.workspaceRegistry;
      if (!registry || registry.archivedSessionIds?.includes(sessionId)) return;
      this.applyingArchiveSessions.add(sessionId);
      void Promise.resolve(registry.archiveSession(sessionId))
        .catch(() => {})
        .finally(() => { this.applyingArchiveSessions.delete(sessionId); });
    } catch {
      this.applyingArchiveSessions.delete(sessionId);
    }
  }

  removeSessionCacheFile(sessionId) {
    if (!sessionId) return;
    this.eventsCache.delete(sessionId);
    this.mirrorCursorState.delete(sessionId);
    if (this.emittedMirrorRunning.get(sessionId)) {
      try { this.ctx.emit?.('api-session/status', sessionId, false); } catch { /* ignore */ }
    }
    this.emittedMirrorRunning.delete(sessionId);
    try {
      const file = this.sessionEventFile(sessionId);
      if (existsSync(file)) unlinkSync(file);
    } catch { /* ignore */ }
  }

  pruneRuntimeCaches() {
    if (this.disposed) return;
    const t = now();
    const idleCutoff = 180000;
    for (const [id, rec] of [...this.eventsCache.entries()]) {
      if (this.sessions.get(id)?.running) continue;
      if (t - Number(rec?.lastAccessAt || 0) > idleCutoff) {
        this.eventsCache.delete(id);
      }
    }
    if (this.eventsCache.size > 8) {
      const candidates = [...this.eventsCache.entries()]
        .filter(([id]) => !this.sessions.get(id)?.running)
        .sort((a, b) => Number(a[1]?.lastAccessAt || 0) - Number(b[1]?.lastAccessAt || 0));
      while (this.eventsCache.size > 6 && candidates.length > 0) {
        const [id] = candidates.shift();
        this.eventsCache.delete(id);
      }
    }
    const sessionsSvc = this.ctx.get?.('sessions');
    if (sessionsSvc && typeof sessionsSvc.get === 'function') {
      for (const id of [...this.mirrorCursorState.keys()]) {
        try {
          if (!sessionsSvc.get(id)) this.mirrorCursorState.delete(id);
        } catch {
          this.mirrorCursorState.delete(id);
        }
      }
    }
    for (const [id, st] of [...this.activeStreams.entries()]) {
      if (st && !st.active && t - Number(st.endedAt || st.updatedAt || 0) > 120000) {
        this.activeStreams.delete(id);
      }
    }
  }

  pruneOrphanSessionFiles() {
    if (this.disposed || !this.sessionsDir || !existsSync(this.sessionsDir)) return;
    const t = now();
    let files = [];
    try { files = readdirSync(this.sessionsDir); } catch { return; }
    let removed = 0;
    for (const name of files) {
      if (!name.endsWith('.jsonl')) continue;
      const sessionId = name.slice(0, -6);
      if (this.sessions.has(sessionId)) continue;
      const full = join(this.sessionsDir, name);
      try {
        const st = statSync(full);
        if (!st.isFile()) continue;
        if (t - Number(st.mtimeMs || 0) > 600000) {
          unlinkSync(full);
          this.eventsCache.delete(sessionId);
          removed += 1;
          this.log('info', `removed orphan session cache ${name}`);
        }
      } catch { /* ignore */ }
    }
    if (removed > 0) this.log('info', `pruned ${removed} orphan session cache file(s)`);
  }

  attachmentPath(id, bucket = 'objects') {
    if (typeof id !== 'string') return null;
    const m = /^(?:sha256:)?([0-9a-f]{64})$/i.exec(id.trim());
    if (!m) return null;
    const norm = m[1].toLowerCase();
    const base = bucket === 'file-objects' ? this.attachmentsFileObjectsDir : this.attachmentsObjectsDir;
    return join(base, norm.slice(0, 2), norm);
  }

  attachmentFileAliasPath(id, name) {
    if (typeof id !== 'string' || typeof name !== 'string' || !name.trim()) return null;
    const m = /^(?:sha256:)?([0-9a-f]{64})$/i.exec(id.trim());
    if (!m) return null;
    const norm = m[1].toLowerCase();
    const leaf = basename(name.trim()).replace(/[\\/\0]/g, '_');
    if (!leaf || leaf === '.' || leaf === '..') return null;
    return join(this.attachmentsFilesDir, norm.slice(0, 2), norm, leaf);
  }

  isAttachmentPending(key) {
    const ts = this.pendingAttachments.get(key);
    if (!ts) return false;
    if (now() - ts > 30000) {
      this.pendingAttachments.delete(key);
      return false;
    }
    return true;
  }

  markAttachmentPending(key) {
    this.pendingAttachments.set(key, now());
  }

  listLocalAttachmentManifest() {
    const hashRe = /^[0-9a-f]{64}$/i;
    const scanHashBucket = (baseDir) => {
      const out = [];
      if (!baseDir || !existsSync(baseDir)) return out;
      let prefixes = [];
      try { prefixes = readdirSync(baseDir, { withFileTypes: true }); } catch { return out; }
      for (const p of prefixes) {
        if (!p.isDirectory() || p.name.length !== 2) continue;
        const sub = join(baseDir, p.name);
        let items = [];
        try { items = readdirSync(sub, { withFileTypes: true }); } catch { continue; }
        for (const item of items) {
          if (item.isFile() && hashRe.test(item.name)) out.push(item.name.toLowerCase());
        }
      }
      return out;
    };
    const objects = scanHashBucket(this.attachmentsObjectsDir);
    const fileObjects = scanHashBucket(this.attachmentsFileObjectsDir);
    const files = [];
    if (this.attachmentsFilesDir && existsSync(this.attachmentsFilesDir)) {
      let prefixes = [];
      try { prefixes = readdirSync(this.attachmentsFilesDir, { withFileTypes: true }); } catch { prefixes = []; }
      for (const p of prefixes) {
        if (!p.isDirectory() || p.name.length !== 2) continue;
        const sub = join(this.attachmentsFilesDir, p.name);
        let hashDirs = [];
        try { hashDirs = readdirSync(sub, { withFileTypes: true }); } catch { continue; }
        for (const hd of hashDirs) {
          if (!hd.isDirectory() || !hashRe.test(hd.name)) continue;
          const id = hd.name.toLowerCase();
          let leaves = [];
          try { leaves = readdirSync(join(sub, hd.name), { withFileTypes: true }); } catch { continue; }
          for (const leaf of leaves) {
            if (leaf.isFile() && leaf.name) files.push({ id, name: leaf.name });
          }
        }
      }
    }
    return { objects, fileObjects, files };
  }

  reconcileRemoteAttachments(ws, remoteManifest) {
    if (!isObject(remoteManifest) || this.disposed) return;
    const hashRe = /^[0-9a-f]{64}$/i;
    const seen = new Set(this.attachmentSyncQueue.map((item) => item.key));
    const enqueue = (item) => {
      if (seen.has(item.key)) return;
      seen.add(item.key);
      this.attachmentSyncQueue.push(item);
    };
    const objects = Array.isArray(remoteManifest.objects) ? remoteManifest.objects : [];
    for (const raw of objects) {
      if (typeof raw !== 'string' || !hashRe.test(raw)) continue;
      const id = raw.toLowerCase();
      const target = this.attachmentPath(id, 'objects');
      if (target && existsSync(target)) continue;
      enqueue({ kind: 'id', id, key: `id:${id}` });
    }
    const fileObjects = Array.isArray(remoteManifest.fileObjects) ? remoteManifest.fileObjects : [];
    for (const raw of fileObjects) {
      if (typeof raw !== 'string' || !hashRe.test(raw)) continue;
      const id = raw.toLowerCase();
      const target = this.attachmentPath(id, 'file-objects');
      if (target && existsSync(target)) continue;
      enqueue({ kind: 'id', id, key: `id:${id}` });
    }
    const files = Array.isArray(remoteManifest.files) ? remoteManifest.files : [];
    for (const ref of files) {
      if (!ref || typeof ref.id !== 'string' || typeof ref.name !== 'string' || !hashRe.test(ref.id)) continue;
      const id = ref.id.toLowerCase();
      const alias = this.attachmentFileAliasPath(id, ref.name);
      if (alias && existsSync(alias)) continue;
      enqueue({ kind: 'file', id, name: ref.name, key: `file:${id}:${ref.name}` });
    }
    if (this.attachmentSyncQueue.length === 0 || this.attachmentSyncRunning) return;
    this.attachmentSyncRunning = true;
    const totalQueued = this.attachmentSyncQueue.length;
    this.log('info', `attachment reconcile queued=${totalQueued}`);
    void (async () => {
      try {
        while (!this.disposed && this.link.online && this.attachmentSyncQueue.length > 0) {
          const batch = this.attachmentSyncQueue.splice(0, 8);
          const ids = [];
          const fileRefs = [];
          for (const item of batch) {
            if (item.kind === 'file') {
              const pKey = `file:${item.id}:${item.name}`;
              if (this.isAttachmentPending(pKey)) continue;
              const alias = this.attachmentFileAliasPath(item.id, item.name);
              if (alias && existsSync(alias)) continue;
              this.markAttachmentPending(pKey);
              fileRefs.push({ id: item.id, name: item.name });
            } else {
              if (this.isAttachmentPending(item.id)) continue;
              const p1 = this.attachmentPath(item.id, 'objects');
              const p2 = this.attachmentPath(item.id, 'file-objects');
              if ((p1 && existsSync(p1)) || (p2 && existsSync(p2))) continue;
              this.markAttachmentPending(item.id);
              ids.push(item.id);
            }
          }
          if (ids.length > 0 || fileRefs.length > 0) {
            const sent = (ws && ws.readyState === WebSocket.OPEN)
              ? this.sendTo(ws, { type: 'attachment.request', ids, files: fileRefs })
              : this.sendFrame({ type: 'attachment.request', ids, files: fileRefs });
            if (!sent) {
              for (const id of ids) this.pendingAttachments.delete(id);
              for (const ref of fileRefs) this.pendingAttachments.delete(`file:${ref.id}:${ref.name}`);
              this.attachmentSyncQueue.unshift(...batch);
              break;
            }
          }
          if (this.attachmentSyncQueue.length > 0) await sleep(250);
        }
      } finally {
        this.attachmentSyncRunning = false;
      }
    })();
  }

  requestMissingAttachments(events) {
    if (!this.link.online || !Array.isArray(events) || events.length === 0) return;
    const fileRefs = extractFileAttachments(events);
    const fileHashSet = new Set(fileRefs.map((f) => f.hash));
    const missingFiles = [];
    for (const ref of fileRefs) {
      const key = `file:${ref.hash}:${ref.name}`;
      if (this.isAttachmentPending(key)) continue;
      const objPath = this.attachmentPath(ref.hash, 'file-objects');
      const aliasPath = this.attachmentFileAliasPath(ref.hash, ref.name);
      if (objPath && existsSync(objPath) && aliasPath && existsSync(aliasPath)) continue;
      missingFiles.push({ id: ref.hash, name: ref.name });
      this.markAttachmentPending(key);
      if (missingFiles.length >= 24) break;
    }

    const ids = extractAttachmentIds(events);
    const missingIds = [];
    for (const id of ids) {
      if (fileHashSet.has(id)) continue;
      if (this.isAttachmentPending(id)) continue;
      const imgFile = this.attachmentPath(id, 'objects');
      const fObjFile = this.attachmentPath(id, 'file-objects');
      if ((imgFile && existsSync(imgFile)) || (fObjFile && existsSync(fObjFile))) continue;
      missingIds.push(id);
      this.markAttachmentPending(id);
      if (missingIds.length >= 32) break;
    }

    if (missingIds.length > 0 || missingFiles.length > 0) {
      const sent = this.sendFrame({ type: 'attachment.request', ids: missingIds, files: missingFiles });
      if (!sent) {
        for (const id of missingIds) this.pendingAttachments.delete(id);
        for (const ref of missingFiles) this.pendingAttachments.delete(`file:${ref.id}:${ref.name}`);
      }
    }
  }

  pushEventAttachments(event) {
    if (!this.link.online || !event) return;
    const maxBytes = 4 * 1024 * 1024;
    const fileRefs = extractFileAttachments(event);
    const fileHashes = new Set(fileRefs.map((r) => r.hash));
    for (const ref of fileRefs.slice(0, 12)) {
      try {
        const objPath = this.attachmentPath(ref.hash, 'file-objects');
        const aliasPath = this.attachmentFileAliasPath(ref.hash, ref.name);
        const src = (objPath && existsSync(objPath)) ? objPath : ((aliasPath && existsSync(aliasPath)) ? aliasPath : null);
        if (!src) continue;
        const st = statSync(src);
        if (!st.isFile() || st.size <= 0 || st.size > maxBytes) continue;
        const buf = readFileSync(src);
        this.sendFrame({ type: 'attachment.put', bucket: 'file-objects', id: ref.hash, name: ref.name, dataBase64: buf.toString('base64') });
      } catch (error) {
        this.log('warn', `push file attachment ${ref.hash}/${ref.name}: ${statusOfError(error)}`);
      }
    }
    const ids = extractAttachmentIds(event);
    for (const id of ids.slice(0, 16)) {
      if (fileHashes.has(id)) continue;
      try {
        let bucket = 'objects';
        let src = this.attachmentPath(id, 'objects');
        if (!src || !existsSync(src)) {
          bucket = 'file-objects';
          src = this.attachmentPath(id, 'file-objects');
        }
        if (!src || !existsSync(src)) continue;
        const st = statSync(src);
        if (!st.isFile() || st.size <= 0 || st.size > maxBytes) continue;
        const buf = readFileSync(src);
        this.sendFrame({ type: 'attachment.put', bucket, id, dataBase64: buf.toString('base64') });
      } catch (error) {
        this.log('warn', `push attachment ${id}: ${statusOfError(error)}`);
      }
    }
  }

  async ensureRemoteAttachments(events, waitMs = 2000) {
    if (!this.link.online || !Array.isArray(events) || events.length === 0) return;
    const fileRefs = extractFileAttachments(events);
    const ids = extractAttachmentIds(events);
    const neededKeys = new Set();
    for (const ref of fileRefs) {
      const objPath = this.attachmentPath(ref.hash, 'file-objects');
      const aliasPath = this.attachmentFileAliasPath(ref.hash, ref.name);
      if (objPath && existsSync(objPath) && aliasPath && existsSync(aliasPath)) continue;
      neededKeys.add(`file:${ref.hash}:${ref.name}`);
    }
    const fileHashSet = new Set(fileRefs.map((r) => r.hash));
    for (const id of ids) {
      if (fileHashSet.has(id)) continue;
      const p1 = this.attachmentPath(id, 'objects');
      const p2 = this.attachmentPath(id, 'file-objects');
      if ((p1 && existsSync(p1)) || (p2 && existsSync(p2))) continue;
      neededKeys.add(id);
    }
    if (neededKeys.size === 0) return;
    const waiters = [];
    for (const key of neededKeys) {
      waiters.push(new Promise((resolvePromise) => {
        let timer;
        const finish = () => {
          if (timer) clearTimeout(timer);
          resolvePromise();
        };
        const list = this.attachmentResolvers.get(key) || [];
        list.push(finish);
        this.attachmentResolvers.set(key, list);
        timer = setTimeout(() => {
          const cur = this.attachmentResolvers.get(key);
          if (cur) {
            const rest = cur.filter((fn) => fn !== finish);
            if (rest.length > 0) this.attachmentResolvers.set(key, rest);
            else this.attachmentResolvers.delete(key);
          }
          resolvePromise();
        }, waitMs);
        try { timer.unref?.(); } catch { /* ignore */ }
      }));
    }
    this.requestMissingAttachments(events);
    await Promise.allSettled(waiters);
  }

  async handleAttachmentRequest(frame, ws) {
    const ids = Array.isArray(frame?.ids) ? frame.ids : [];
    const files = Array.isArray(frame?.files) ? frame.files : [];
    const maxBytes = 10 * 1024 * 1024;
    for (const rawId of ids.slice(0, 32)) {
      if (this.disposed || !ws || ws.readyState !== WebSocket.OPEN) break;
      let bucket = 'objects';
      let file = this.attachmentPath(rawId, 'objects');
      if (!file || !existsSync(file)) {
        bucket = 'file-objects';
        file = this.attachmentPath(rawId, 'file-objects');
      }
      if (!file || !existsSync(file)) continue;
      try {
        const st = statSync(file);
        if (!st.isFile() || st.size <= 0 || st.size > maxBytes) {
          if (st.size > maxBytes) this.log('warn', `attachment skipped (>10MB): ${rawId} (${st.size} bytes)`);
          continue;
        }
        const buf = readFileSync(file);
        const norm = String(rawId).replace(/^sha256:/i, '').toLowerCase();
        this.sendTo(ws, { type: 'attachment.put', bucket, id: norm, dataBase64: buf.toString('base64') });
        await sleep(15);
      } catch (error) {
        this.log('warn', `attachment.request ${rawId}: ${statusOfError(error)}`);
      }
    }
    for (const ref of files.slice(0, 24)) {
      if (this.disposed || !ws || ws.readyState !== WebSocket.OPEN) break;
      if (!ref || typeof ref.id !== 'string' || typeof ref.name !== 'string') continue;
      let bucket = 'file-objects';
      const objPath = this.attachmentPath(ref.id, 'file-objects');
      const aliasPath = this.attachmentFileAliasPath(ref.id, ref.name);
      let src = (objPath && existsSync(objPath)) ? objPath : ((aliasPath && existsSync(aliasPath)) ? aliasPath : null);
      if (!src) {
        const imgFallback = this.attachmentPath(ref.id, 'objects');
        if (imgFallback && existsSync(imgFallback)) {
          bucket = 'objects';
          src = imgFallback;
        }
      }
      if (!src) continue;
      try {
        const st = statSync(src);
        if (!st.isFile() || st.size <= 0 || st.size > maxBytes) {
          if (st.size > maxBytes) this.log('warn', `attachment file skipped (>10MB): ${ref.id}/${ref.name} (${st.size} bytes)`);
          continue;
        }
        const buf = readFileSync(src);
        const norm = ref.id.replace(/^sha256:/i, '').toLowerCase();
        this.sendTo(ws, {
          type: 'attachment.put',
          bucket,
          id: norm,
          ...(bucket === 'file-objects' ? { name: ref.name } : {}),
          dataBase64: buf.toString('base64'),
        });
        await sleep(15);
      } catch (error) {
        this.log('warn', `attachment.request file ${ref.id}/${ref.name}: ${statusOfError(error)}`);
      }
    }
  }

  handleAttachmentPut(frame) {
    const rawId = frame?.id;
    const dataBase64 = frame?.dataBase64;
    if (typeof rawId !== 'string' || typeof dataBase64 !== 'string') return;
    const bucket = frame?.bucket === 'file-objects' ? 'file-objects' : 'objects';
    const norm = rawId.replace(/^sha256:/i, '').toLowerCase();
    this.pendingAttachments.delete(norm);
    if (typeof frame?.name === 'string') this.pendingAttachments.delete(`file:${norm}:${frame.name}`);
    const target = this.attachmentPath(norm, bucket);
    if (!target) return;
    try {
      const buf = Buffer.from(dataBase64, 'base64');
      const digest = createHash('sha256').update(buf).digest('hex');
      if (digest !== norm) {
        this.log('warn', `attachment hash mismatch expected=${norm} got=${digest}`);
        return;
      }
      if (!existsSync(target)) {
        ensureDir(dirname(target));
        writeFileAtomic(target, buf);
      }
      if (bucket === 'file-objects' && typeof frame?.name === 'string' && frame.name.trim()) {
        const alias = this.attachmentFileAliasPath(norm, frame.name);
        if (alias && !existsSync(alias)) {
          ensureDir(dirname(alias));
          writeFileAtomic(alias, buf);
        }
      }
      this.log('info', `synced ${bucket} attachment ${norm.slice(0, 12)} (${buf.length} bytes)${frame?.name ? ' ' + frame.name : ''}`);
      const resolveWaiters = (key) => {
        const list = this.attachmentResolvers.get(key);
        if (list) {
          this.attachmentResolvers.delete(key);
          for (const fn of list) { try { fn(); } catch { /* ignore */ } }
        }
      };
      resolveWaiters(norm);
      if (typeof frame?.name === 'string') resolveWaiters(`file:${norm}:${frame.name}`);
    } catch (error) {
      this.log('warn', `attachment.put ${norm}: ${statusOfError(error)}`);
    }
  }

  mapRemoteFilePath(sessionId, remotePath) {
    if (!sessionId || !isAbsoluteRemotePath(remotePath)) return null;
    const summary = this.sessions.get(sessionId);
    if (!summary || !summary.hostId || summary.hostId === this.instanceId) return null;
    let proxy = this.proxyWorkspacesByFolderKey.get(summary.folderKey);
    if (!proxy) {
      for (const candidate of this.proxyWorkspacesByFolderKey.values()) {
        if (candidate.hostId === summary.hostId) { proxy = candidate; break; }
      }
    }
    if (!proxy || !proxy.localProxyPath) return null;
    const folderPath = String(summary.cwd || this.folders.get(summary.folderKey)?.path || proxy.remotePath || '');
    const normPosix = (p) => String(p || '').replace(/\\/g, '/').replace(/\/+$/, '');
    const rPosix = normPosix(remotePath);
    const fPosix = normPosix(folderPath);
    const isWinRemote = /^[A-Za-z]:\//.test(rPosix);
    const cmpR = isWinRemote ? rPosix.toLowerCase() : rPosix;
    const cmpF = isWinRemote ? fPosix.toLowerCase() : fPosix;

    let target;
    if (fPosix && (cmpR.startsWith(`${cmpF}/`))) {
      const relStr = rPosix.slice(fPosix.length + 1);
      const segs = relStr.split('/').filter((seg) => seg.length > 0 && seg !== '.');
      if (segs.length === 0 || segs.some((seg) => seg === '..')) return null;
      target = join(proxy.localProxyPath, ...segs);
    } else {
      const base = basename(rPosix) || 'file';
      const dirHash = sha256(remotePath).slice(0, 12);
      target = join(proxy.localProxyPath, '.synced-files', dirHash, safeFileBasename(base));
    }
    return isPathInside(proxy.localProxyPath, target) ? target : null;
  }

  async handleFileRequest(frame, ws) {
    const sessionId = frame?.sessionId;
    const remotePath = frame?.remotePath;
    if (typeof sessionId !== 'string' || !isAbsoluteRemotePath(remotePath)) return;
    const reply = (payload) => this.sendTo(ws, { type: 'file.put', sessionId, remotePath, ...payload });
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) {
      reply({ ok: false, error: 'session not owned by this host' });
      return;
    }
    try {
      const fsPath = normalizeFsPath(remotePath);
      if (!existsSync(fsPath)) {
        reply({ ok: false, error: 'file not found' });
        return;
      }
      const st = statSync(fsPath);
      if (!st.isFile() || st.size < 0 || st.size > MAX_SYNC_FILE_BYTES) {
        reply({ ok: false, error: st.size > MAX_SYNC_FILE_BYTES ? 'file too large' : 'not a regular file' });
        return;
      }
      const buf = readFileSync(fsPath);
      const digest = createHash('sha256').update(buf).digest('hex');
      reply({
        ok: true,
        size: buf.length,
        mtimeMs: Math.round(st.mtimeMs || 0),
        sha256: digest,
        dataBase64: buf.toString('base64'),
      });
    } catch (error) {
      reply({ ok: false, error: statusOfError(error) });
    }
  }

  handleFilePut(frame) {
    const sessionId = frame?.sessionId;
    const remotePath = frame?.remotePath;
    if (typeof sessionId !== 'string' || typeof remotePath !== 'string') return;
    const key = `${sessionId}\0${remotePath}`;
    try {
      if (frame.ok && typeof frame.dataBase64 === 'string') {
        const localTarget = this.mapRemoteFilePath(sessionId, remotePath);
        if (localTarget) {
          const buf = Buffer.from(frame.dataBase64, 'base64');
          if (buf.length <= MAX_SYNC_FILE_BYTES) {
            if (typeof frame.sha256 === 'string' && frame.sha256.length === 64) {
              const digest = createHash('sha256').update(buf).digest('hex');
              if (digest !== frame.sha256.toLowerCase()) {
                this.log('warn', `file.put sha256 mismatch ${remotePath}`);
                return;
              }
            }
            ensureDir(dirname(localTarget));
            writeFileAtomic(localTarget, buf);
            this.log('info', `synced deliverable file ${localTarget} (${buf.length} bytes)`);
          }
        }
      }
    } catch (error) {
      this.log('warn', `file.put ${remotePath}: ${statusOfError(error)}`);
    } finally {
      const resolvers = this.remoteFileResolvers.get(key);
      if (resolvers) {
        this.remoteFileResolvers.delete(key);
        for (const fn of resolvers) { try { fn(); } catch { /* ignore */ } }
      }
      this.remoteFileInFlight.delete(key);
    }
  }

  async ensureRemoteFiles(sessionId, remotePaths, waitMs = 2500) {
    if (!Array.isArray(remotePaths) || remotePaths.length === 0 || !this.link.online) return;
    const unique = [...new Set(remotePaths.filter((p) => isAbsoluteRemotePath(p)))];
    const waiters = [];
    for (const remotePath of unique) {
      const localTarget = this.mapRemoteFilePath(sessionId, remotePath);
      if (!localTarget || existsSync(localTarget)) continue;
      const key = `${sessionId}\0${remotePath}`;
      let p = this.remoteFileInFlight.get(key);
      if (!p) {
        p = new Promise((resolvePromise) => {
          let timer;
          const finish = () => {
            if (timer) clearTimeout(timer);
            resolvePromise();
          };
          const list = this.remoteFileResolvers.get(key) || [];
          list.push(finish);
          this.remoteFileResolvers.set(key, list);
          timer = setTimeout(() => {
            const cur = this.remoteFileResolvers.get(key);
            if (cur) {
              const rest = cur.filter((fn) => fn !== finish);
              if (rest.length > 0) this.remoteFileResolvers.set(key, rest);
              else this.remoteFileResolvers.delete(key);
            }
            this.remoteFileInFlight.delete(key);
            resolvePromise();
          }, waitMs);
          try { timer.unref?.(); } catch { /* ignore */ }
        });
        this.remoteFileInFlight.set(key, p);
        this.sendFrame({ type: 'file.request', sessionId, remotePath });
      }
      waiters.push(p);
    }
    if (waiters.length > 0) await Promise.allSettled(waiters);
  }

  isRemoteSessionRunning(sessionId) {
    if (this.remoteRunningSubagentIds.has(sessionId)) return true;
    const summary = this.sessions.get(sessionId);
    if (!summary || !summary.hostId || summary.hostId === this.instanceId) return undefined;
    if (!this.isNodeOnline(summary.hostId)) return false;
    return Boolean(summary.running || this.activeStreams.get(sessionId)?.active);
  }

  syncMirrorHostRunningStatus(sessionId, force = false) {
    const running = this.isRemoteSessionRunning(sessionId);
    if (running === undefined) return;
    const prev = this.emittedMirrorRunning.get(sessionId);
    if (!force && prev === running) return;
    this.emittedMirrorRunning.set(sessionId, running);
    try { this.ctx.emit?.('api-session/status', sessionId, running); } catch { /* ignore */ }
  }

  scheduleMaterializeAllRemoteSessions() {
    if (this.disposed || this.bulkMaterializeRunning) return;
    this.bulkMaterializeRunning = true;
    void (async () => {
      try {
        const list = [...this.sessions.values()].filter((s) => s && s.hostId && s.hostId !== this.instanceId);
        list.sort((a, b) => {
          const ar = a.running ? 1 : 0;
          const br = b.running ? 1 : 0;
          if (ar !== br) return br - ar;
          const ap = Math.max(Number(a.lastSeq ?? -1), this.historySynced.get(a.id) ?? -1) > (this.mirroredRemoteSeq.get(a.id) ?? -1) ? 1 : 0;
          const bp = Math.max(Number(b.lastSeq ?? -1), this.historySynced.get(b.id) ?? -1) > (this.mirroredRemoteSeq.get(b.id) ?? -1) ? 1 : 0;
          return bp - ap;
        });
        for (const summary of list) {
          if (this.disposed) break;
          const lastMirrored = this.mirroredRemoteSeq.get(summary.id) ?? -1;
          const knownSeq = Math.max(Number(summary.lastSeq ?? -1), this.historySynced.get(summary.id) ?? -1);
          const proxy = this.proxyWorkspacesByFolderKey.get(summary.folderKey);
          const wsObj = proxy ? this.ctx.workspaceRegistry?.get?.(proxy.localWorkspaceId) : null;
          const alreadyAttached = Boolean(wsObj?.sessionIds?.includes?.(summary.id));
          if (!summary.running && alreadyAttached && lastMirrored >= knownSeq && knownSeq >= 0) {
            await sleep(15);
            continue;
          }
          try {
            await this.materializeRemoteSession(summary.id);
          } catch (error) {
            this.log('warn', `materialize ${summary.id}: ${statusOfError(error)}`);
          }
          await sleep(20);
        }
      } finally {
        this.bulkMaterializeRunning = false;
      }
    })();
  }

  scheduleMaterializeRemoteSession(sessionId, opts = {}) {
    if (this.disposed || !sessionId) return;
    if (this.materializeRunning.has(sessionId)) {
      this.materializeDirty.add(sessionId);
      return;
    }
    const existingTimer = this.materializeTimers.get(sessionId);
    if (existingTimer) {
      if (!opts.immediate) return;
      clearTimeout(existingTimer);
      this.materializeTimers.delete(sessionId);
    }
    const run = () => {
      this.materializeTimers.delete(sessionId);
      if (this.disposed) return;
      this.materializeRunning.add(sessionId);
      const next = Promise.resolve()
        .then(() => this.materializeRemoteSession(sessionId))
        .catch((error) => this.log('warn', `materialize ${sessionId}: ${statusOfError(error)}`))
        .finally(() => {
          this.materializeRunning.delete(sessionId);
          if (this.materializeQueues.get(sessionId) === next) {
            this.materializeQueues.delete(sessionId);
          }
          if (!this.disposed && this.materializeDirty.delete(sessionId)) {
            this.scheduleMaterializeRemoteSession(sessionId);
          }
        });
      this.materializeQueues.set(sessionId, next);
      return next;
    };
    if (opts.immediate) return run();
    const delayMs = this.sessions.get(sessionId)?.running ? 200 : 60;
    const timer = setTimeout(run, delayMs);
    try { timer.unref?.(); } catch { /* ignore */ }
    this.materializeTimers.set(sessionId, timer);
  }

  detectLocalWebPort() {
    try {
      const ws = this.webServerRef || this.ctx.get?.('webServer');
      if (ws && typeof ws.port === 'number' && ws.port > 0) return ws.port;
      if (ws?.server?.address) {
        const addr = ws.server.address();
        if (addr && typeof addr === 'object' && typeof addr.port === 'number' && addr.port > 0) return addr.port;
      }
    } catch { /* ignore */ }
    return 0;
  }

  stopTunnel() {
    if (this.tunnelTimer) {
      clearTimeout(this.tunnelTimer);
      this.tunnelTimer = undefined;
    }
    const proc = this.tunnelProc;
    this.tunnelProc = null;
    if (proc) {
      try { proc.kill(); } catch { /* ignore */ }
    }
    this.tunnelState.active = false;
    this.tunnelState.pid = 0;
    if (this.tunnelState.enabled) this.tunnelState.status = 'stopped';
  }

  startTunnelLoop(attempt = 0) {
    if (this.disposed) return;
    const cfg = this.config.tunnel;
    if (!cfg || !cfg.enabled || !cfg.host) return;
    if (this.tunnelProc) return;

    const localPort = this.detectLocalWebPort();
    if (!localPort) {
      this.tunnelState.status = 'waiting-port';
      this.tunnelTimer = setTimeout(() => {
        this.tunnelTimer = undefined;
        this.startTunnelLoop(attempt);
      }, 1000);
      try { this.tunnelTimer.unref?.(); } catch { /* ignore */ }
      return;
    }

    const args = ['-N'];
    if (cfg.sshConfig && existsSync(cfg.sshConfig)) {
      args.push('-F', cfg.sshConfig);
    }
    args.push(
      '-o', 'BatchMode=yes',
      '-o', 'TCPKeepAlive=yes',
      '-o', 'ExitOnForwardFailure=yes',
      '-o', 'ServerAliveInterval=10',
      '-o', 'ServerAliveCountMax=3',
      '-o', 'ConnectTimeout=10',
    );
    if (cfg.localForwardPort && cfg.remoteTargetPort) {
      args.push('-L', `127.0.0.1:${cfg.localForwardPort}:127.0.0.1:${cfg.remoteTargetPort}`);
    }
    if (cfg.remoteReversePort) {
      args.push('-R', `127.0.0.1:${cfg.remoteReversePort}:127.0.0.1:${localPort}`);
    }
    args.push(String(cfg.host));

    const bin = cfg.sshBinary || 'ssh';
    this.tunnelState.localPort = localPort;
    this.tunnelState.status = 'connecting';
    this.tunnelState.startedAt = now();
    let stderrBuf = '';

    let proc;
    try {
      proc = spawn(bin, args, {
        windowsHide: true,
        stdio: ['ignore', 'ignore', 'pipe'],
      });
    } catch (error) {
      this.tunnelState.status = 'error';
      this.tunnelState.lastError = statusOfError(error);
      this.scheduleTunnelRetry(attempt + 1);
      return;
    }

    this.tunnelProc = proc;
    this.tunnelState.pid = proc.pid || 0;
    this.tunnelState.active = true;
    this.tunnelState.status = 'running';
    this.tunnelState.lastError = '';
    this.log('info', `tunnel started pid=${proc.pid} L=${cfg.localForwardPort}->${cfg.remoteTargetPort} R=${cfg.remoteReversePort}->${localPort} host=${cfg.host}`);

    // Consider tunnel healthy after staying up 3s and immediately trigger sync reconnect
    const healthyTimer = setTimeout(() => {
      if (this.tunnelProc === proc && !this.disposed) {
        this.tunnelState.status = 'connected';
        if (!this.link.online && this.outbound) {
          try { this.outbound.terminate(); } catch { /* ignore */ }
        }
      }
    }, 3000);
    try { healthyTimer.unref?.(); } catch { /* ignore */ }

    proc.stderr?.on('data', (chunk) => {
      stderrBuf = `${stderrBuf}${chunk.toString('utf8')}`.slice(-800);
    });

    proc.on('error', (error) => {
      clearTimeout(healthyTimer);
      if (this.tunnelProc !== proc) return;
      this.tunnelProc = null;
      this.tunnelState.active = false;
      this.tunnelState.pid = 0;
      this.tunnelState.status = 'error';
      this.tunnelState.lastError = statusOfError(error);
      this.scheduleTunnelRetry(attempt + 1);
    });

    proc.on('exit', (code, signal) => {
      clearTimeout(healthyTimer);
      if (this.tunnelProc !== proc) return;
      this.tunnelProc = null;
      this.tunnelState.active = false;
      this.tunnelState.pid = 0;
      if (this.disposed) return;
      this.tunnelState.status = 'reconnecting';
      this.tunnelState.restarts += 1;
      const errText = stderrBuf.trim().split(/\r?\n/).slice(-2).join(' | ');
      this.tunnelState.lastError = errText || `exit code=${code} signal=${signal || ''}`;
      this.log('warn', `tunnel exited (${this.tunnelState.lastError}); restarting`);
      if (process.platform === 'win32' && attempt === 1 && /bind:|forwarding failed|already in use|port/i.test(this.tunnelState.lastError)) {
        this.reclaimOrphanTunnel(cfg);
      }
      this.scheduleTunnelRetry(attempt + 1);
    });
  }

  reclaimOrphanTunnel(cfg) {
    if (process.platform !== 'win32' || !cfg?.localForwardPort || !cfg?.remoteTargetPort) return;
    const marker = `127.0.0.1:${cfg.localForwardPort}:127.0.0.1:${cfg.remoteTargetPort}`;
    const psCmd = `Get-CimInstance Win32_Process -Filter "Name='ssh.exe'" | Where-Object { $_.CommandLine -like '*${marker}*' -and $_.CommandLine -like '*-N*' } | ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }`;
    try {
      execFile('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', psCmd], { windowsHide: true, timeout: 6000 }, () => {});
      this.log('warn', `reclaiming orphan ssh.exe tunnel for ${marker}`);
    } catch { /* ignore */ }
  }

  scheduleTunnelRetry(attempt) {
    if (this.disposed || this.tunnelTimer) return;
    const minMs = Math.max(800, Number(this.config.tunnel?.reconnectMinMs) || 1500);
    const maxMs = Math.max(minMs, Number(this.config.tunnel?.reconnectMaxMs) || 10000);
    const delay = Math.min(maxMs, Math.floor(minMs * Math.pow(1.6, Math.min(attempt, 6))));
    this.tunnelTimer = setTimeout(() => {
      this.tunnelTimer = undefined;
      this.startTunnelLoop(attempt);
    }, delay);
    try { this.tunnelTimer.unref?.(); } catch { /* ignore */ }
  }

  sanitizeMirrorEventData(type, rawData) {
    if (!isObject(rawData)) return null;
    if (type === 'user/message') {
      const source = isObject(rawData.source) ? rawData.source : { kind: 'user' };
      const content = Array.isArray(rawData.content) ? rawData.content : [];
      if (content.length === 0 && source.kind !== 'retry') return null;
      return {
        ...rawData,
        role: 'user',
        content,
        source,
      };
    }
    if (type === 'developer/message') {
      const msg = isObject(rawData.message) ? rawData.message : null;
      if (!msg || !Array.isArray(msg.content)) return null;
      return {
        ...rawData,
        message: { ...msg },
      };
    }
    if (type === 'assistant/message') {
      const msg = isObject(rawData.message) ? rawData.message : null;
      if (!msg || !Array.isArray(msg.content)) return null;
      return {
        ...rawData,
        stream: Array.isArray(rawData.stream) ? rawData.stream : [],
        message: { ...msg, role: 'assistant' },
      };
    }
    if (type === 'tool/result') {
      const msg = isObject(rawData.message) ? rawData.message : null;
      if (!msg || !Array.isArray(msg.content)) return null;
      const copy = { ...rawData, message: { ...msg } };
      if (copy.error !== undefined) {
        const first = copy.message.content[0];
        if (!isObject(first) || first.isError !== true) delete copy.error;
      }
      return copy;
    }
    if (type === 'tool/call') {
      if (typeof rawData.name !== 'string') return null;
      return { ...rawData };
    }
    if (type === 'turn/start' || type === 'turn/end') {
      return { ...rawData };
    }
    if (type === 'model/selection') {
      return this.normalizeModelSelection(rawData);
    }
    if (type === 'team/mode') {
      return { enabled: Boolean(rawData.enabled) };
    }
    if (type === 'permission/preset') {
      return typeof rawData.preset === 'string' && rawData.preset.trim() ? { preset: rawData.preset.trim() } : null;
    }
    if (type === 'agent-preset/selected') {
      return typeof rawData.agentPreset === 'string' && rawData.agentPreset.trim()
        ? { agentPreset: rawData.agentPreset.trim() }
        : null;
    }
    if (type === 'deliverables/presented') {
      const turn = Number(rawData.turn);
      const callId = rawData.callId;
      const files = Array.isArray(rawData.files)
        ? rawData.files.filter((f) => isObject(f) && typeof f.path === 'string' && f.path.trim().length > 0).map((f) => ({ ...f }))
        : [];
      if (!Number.isSafeInteger(turn) || turn < 1 || typeof callId !== 'string' || !callId || files.length === 0) return null;
      return { ...rawData, turn, callId, files };
    }
    if (type === 'todo/write') {
      if (!Array.isArray(rawData.todos)) return null;
      const todos = rawData.todos
        .filter((t) => isObject(t) && typeof t.content === 'string')
        .map((t) => ({ ...t }));
      return { ...rawData, todos };
    }
    if (type === 'command/run') {
      const commandId = typeof rawData.commandId === 'string' ? rawData.commandId.trim() : '';
      const name = typeof rawData.name === 'string' ? rawData.name.trim() : '';
      if (!commandId || !name) return null;
      return {
        commandId,
        name,
        ...(typeof rawData.args === 'string' ? { args: rawData.args } : {}),
        source: { kind: 'user' },
      };
    }
    if (type === 'command/done') {
      const commandId = typeof rawData.commandId === 'string' ? rawData.commandId.trim() : '';
      const kind = rawData.kind;
      if (!commandId || (kind !== 'success' && kind !== 'error')) return null;
      return {
        commandId,
        kind,
        ...(typeof rawData.text === 'string' ? { text: rawData.text } : {}),
      };
    }
    if (type === 'request/context') {
      const provider = typeof rawData.provider === 'string' ? rawData.provider.trim() : '';
      const model = typeof rawData.model === 'string' ? rawData.model.trim() : '';
      const contextWindow = rawData.contextWindow;
      if (!provider || !model || !Number.isSafeInteger(contextWindow) || contextWindow <= 0) return null;
      return { provider, model, contextWindow };
    }
    return null;
  }

  removeMirrorSessionDirs(sessionId) {
    const sessionsRoot = join(this.dshHome, 'sessions');
    if (!existsSync(sessionsRoot)) return 0;
    let removed = 0;
    let wsDirs = [];
    try { wsDirs = readdirSync(sessionsRoot, { withFileTypes: true }); } catch { return 0; }
    for (const entry of wsDirs) {
      if (!entry.isDirectory()) continue;
      if (!entry.name.includes('dsh-sync') || !entry.name.includes('remote-workspaces')) continue;
      const candidate = join(sessionsRoot, entry.name, sessionId);
      if (!existsSync(candidate)) continue;
      try {
        rmSync(candidate, { recursive: true, force: true });
        removed += 1;
        this.log('warn', `removed corrupt mirror dir: ${candidate}`);
      } catch (err) {
        this.log('warn', `failed to remove corrupt mirror dir ${candidate}: ${statusOfError(err)}`);
      }
    }
    const projCacheFile = join(this.dshHome, 'storages', 'session_projcache', 'sessions', `${sessionId}.json`);
    if (existsSync(projCacheFile)) {
      try {
        rmSync(projCacheFile, { force: true });
        this.log('warn', `removed mirror projcache: ${projCacheFile}`);
      } catch (err) {
        this.log('warn', `failed to remove mirror projcache ${projCacheFile}: ${statusOfError(err)}`);
      }
    }
    return removed;
  }

  pruneMirrorAutoResumeMarkers() {
    const isMirrorId = (sid) => {
      if (!sid) return false;
      if (this.mirrorSessionIds.has(sid)) return true;
      const s = this.sessions.get(sid);
      return Boolean(s && s.hostId && s.hostId !== this.instanceId);
    };
    let removedCount = 0;
    const arFile = join(this.dshHome, 'storages', 'session_auto_resume.json');
    if (existsSync(arFile)) {
      try {
        const data = readJsonFile(arFile, null);
        const running = data?.tables?.running;
        if (isObject(running)) {
          let changed = false;
          for (const sid of Object.keys(running)) {
            if (isMirrorId(sid)) {
              delete running[sid];
              changed = true;
              removedCount += 1;
            }
          }
          if (changed) {
            writeJsonAtomic(arFile, data);
            this.log('info', `pruned ${removedCount} mirror session marker(s) from session_auto_resume.json`);
          }
        }
      } catch (err) {
        this.log('warn', `pruneMirrorAutoResumeMarkers file: ${statusOfError(err)}`);
      }
    }
    try {
      const arSvc = this.ctx.get?.('sessionAutoResume');
      if (arSvc && typeof arSvc.getView === 'function' && typeof arSvc.decide === 'function') {
        const view = arSvc.getView();
        const dismiss = (Array.isArray(view?.items) ? view.items : [])
          .filter((it) => it && isMirrorId(it.sessionId) && (it.status === 'awaiting-decision' || it.status === 'queued'))
          .map((it) => it.sessionId);
        if (dismiss.length > 0) {
          void Promise.resolve(arSvc.decide({ resume: [], dismiss })).catch(() => {});
        }
      }
    } catch { /* ignore */ }
    return removedCount;
  }

  async materializeRemoteSession(sessionId) {
    if (this.disposed) return;
    this.materializingSessions.add(sessionId);
    try {
      await this._materializeRemoteSessionInner(sessionId);
    } finally {
      this.materializingSessions.delete(sessionId);
    }
  }

  async _materializeRemoteSessionInner(sessionId) {
    if (this.disposed) return;
    const summary = this.sessions.get(sessionId);
    if (!summary || !summary.hostId || summary.hostId === this.instanceId) return;

    this.mirrorSessionIds.add(sessionId);

    if (summary.archived) {
      this.archiveMirrorSession(sessionId);
      return;
    }

    let proxy = this.proxyWorkspacesByFolderKey.get(summary.folderKey);
    if (!proxy) {
      await this.ensureProxyWorkspaces();
      proxy = this.proxyWorkspacesByFolderKey.get(summary.folderKey);
    }
    if (!proxy) {
      // Fall back to any proxy workspace belonging to the same remote host
      for (const candidate of this.proxyWorkspacesByFolderKey.values()) {
        if (candidate.hostId === summary.hostId) {
          proxy = candidate;
          break;
        }
      }
    }
    if (!proxy) return;

    let lastMirrored = this.mirroredRemoteSeq.get(sessionId) ?? -1;
    const events = this.loadEvents(sessionId).list || [];
    let newEvents = events.filter((ev) => ev && Number.isFinite(Number(ev.seq)) && Number(ev.seq) > lastMirrored);
    let hasNewEvents = newEvents.length > 0;
    if (lastMirrored < 0) this.requestMissingAttachments(events);
    else if (hasNewEvents) this.requestMissingAttachments(newEvents);

    const lookupSession = () => {
      try {
        const s = this.ctx.get?.('sessions')?.get?.(sessionId);
        if (s) return s;
      } catch { /* ignore */ }
      try {
        const a = this.ctx.get?.('agents')?.get?.(sessionId);
        if (a?.session) return a.session;
      } catch { /* ignore */ }
      return undefined;
    };

    const wsObj = this.ctx.workspaceRegistry?.get?.(proxy.localWorkspaceId);
    const alreadyAttached = Boolean(wsObj?.sessionIds?.includes?.(sessionId));

    // Check live memory first so we NEVER decompress multi-MB .v4.jsonl.zstd
    // logs from disk when the session handle is already attached in memory.
    let session = lookupSession();
    let existsOnDisk = Boolean(session && typeof session.append === 'function');
    if (!existsOnDisk) {
      // Check if the session log already exists on disk (so we NEVER call
      // sessionController.create() on an existing session with turn/start,
      // which DSH would answer by minting an unrelated blank session!).
      try {
        const sq = this.ctx.get?.('sessionQuery');
        if (sq && typeof sq.observeSession === 'function') {
          const obs = await sq.observeSession(sessionId);
          existsOnDisk = true;
          try { obs?.[Symbol.dispose]?.(); } catch { /* ignore */ }
        }
      } catch (err) {
        const msg = statusOfError(err);
        if (/corrupt|SessionFormatError/i.test(msg)) {
          this.log('warn', `mirror corrupt on disk for ${sessionId}; auto-healing: ${msg}`);
          this.removeMirrorSessionDirs(sessionId);
          this.mirroredRemoteSeq.delete(sessionId);
          this.mirrorCursorState.delete(sessionId);
          this.schedulePersist();
          lastMirrored = -1;
          newEvents = events.filter((ev) => ev && Number.isFinite(Number(ev.seq)));
          hasNewEvents = newEvents.length > 0;
        }
        existsOnDisk = false;
      }
      session = lookupSession();
    }
    const syncedSeq = this.historySynced.get(sessionId);
    const summaryLast = Number(summary.lastSeq ?? -1);
    const canCatchUpSummary = syncedSeq !== undefined && syncedSeq >= summaryLast && !this.historyBySession.has(sessionId);
    const desiredPreset = (typeof summary.agentPreset === 'string' && summary.agentPreset.trim())
      ? summary.agentPreset.trim()
      : this.findPresetInEvents(events);
    const desiredPermPreset = (typeof summary.permissionPreset === 'string' && summary.permissionPreset.trim() && summary.permissionPreset.trim() !== 'custom')
      ? summary.permissionPreset.trim()
      : this.findPermissionPresetInEvents(events);
    const desiredReqContext = (isObject(summary.requestContext) && Number.isSafeInteger(summary.requestContext.contextWindow) && summary.requestContext.contextWindow > 0)
      ? summary.requestContext
      : this.findRequestContextInEvents(events);
    if (existsOnDisk) {
      if (alreadyAttached && !hasNewEvents && !summary.running) {
        if (canCatchUpSummary && summaryLast > lastMirrored) {
          this.mirroredRemoteSeq.set(sessionId, summaryLast);
          this.schedulePersist();
        }
        if (desiredPreset) {
          await this.ensureMirrorAgentPreset(sessionId, desiredPreset, session);
        }
        if (desiredPermPreset) {
          await this.ensureMirrorPermissionPreset(sessionId, desiredPermPreset, session);
        }
        if (typeof summary.pinned === 'boolean') {
          await this.syncRemotePinState(sessionId, summary.pinned);
        }
        return;
      }
      if (!alreadyAttached && wsObj && typeof wsObj.attachSession === 'function') {
        try { await wsObj.attachSession(sessionId); } catch { /* ignore */ }
      }
      if (!hasNewEvents) {
        if (canCatchUpSummary && summaryLast > lastMirrored) {
          this.mirroredRemoteSeq.set(sessionId, summaryLast);
          this.schedulePersist();
        }
        if (desiredPreset) {
          await this.ensureMirrorAgentPreset(sessionId, desiredPreset, session);
        }
        if (desiredPermPreset) {
          await this.ensureMirrorPermissionPreset(sessionId, desiredPermPreset, session);
        }
        if (typeof summary.pinned === 'boolean') {
          await this.syncRemotePinState(sessionId, summary.pinned);
        }
        return;
      }
      if (!session) {
        try {
          const agents = this.ctx.sessionController?.agents;
          if (agents && typeof agents.resume === 'function') {
            const res = await agents.resume(sessionId);
            session = res?.session || res?.agent?.session || lookupSession();
          }
        } catch (err) {
          this.log('warn', `mirror resume ${sessionId}: ${statusOfError(err)}`);
        }
      }
    } else if (!session) {
      try {
        const createReq = {
          sessionId,
          workspaceId: proxy.localWorkspaceId,
          ...(desiredPreset ? { agentPreset: desiredPreset } : {}),
        };
        let created;
        try {
          created = await this.ctx.sessionController.create(createReq);
        } catch (presetErr) {
          const pMsg = statusOfError(presetErr);
          if (desiredPreset && /agent-preset|preset|not-found|invalid/i.test(pMsg)) {
            created = await this.ctx.sessionController.create({
              sessionId,
              workspaceId: proxy.localWorkspaceId,
            });
          } else {
            throw presetErr;
          }
        }
        if (created?.sessionId && created.sessionId !== sessionId) {
          this.log('warn', `mirror create minted unexpected id=${created.sessionId} for ${sessionId}; skipping`);
          return;
        }
      } catch (error) {
        const msg = statusOfError(error);
        if (!/already|conflict|exists/i.test(msg)) {
          this.log('warn', `mirror create ${sessionId}: ${msg}`);
          return;
        }
      }
      session = lookupSession();
    } else if (!alreadyAttached && wsObj && typeof wsObj.attachSession === 'function') {
      try { await wsObj.attachSession(sessionId); } catch { /* ignore */ }
    }

    if (!session || typeof session.append !== 'function') {
      this.log('warn', `mirror session handle missing for ${sessionId}`);
      return;
    }

    // Reuse cached incremental cursor state when the live session's seq has not changed
    // externally; otherwise reconstruct from the existing local mirror log so incremental
    // appends ALWAYS satisfy DSH's strict validator:
    //   assistant/message (advertised) -> tool/call (called) -> tool/result (resolved)
    let openTurn = null;
    let openStep = null;
    let openTurnHasUser = false;
    let openTurnHasAssistant = false;
    let nextTurn = 1;
    let nextStep = 1;
    let lastSourceTurn = null;
    let lastSourceStep = null;
    let toolLifecycles = new Map();
    let seenCommandRuns = new Set();
    let compactionState = new Map();
    let lastMirroredRequestContext = null;
    let hasSurface = false;
    let hasSystemHead = false;
    const SURFACE_TYPES = new Set(['system/message', 'user/message', 'developer/message', 'assistant/message', 'tool/result']);
    const cachedCursor = this.mirrorCursorState.get(sessionId);
    if (cachedCursor && cachedCursor.sessionRef === session && cachedCursor.seq === session.seq) {
      openTurn = cachedCursor.openTurn;
      openStep = cachedCursor.openStep;
      openTurnHasUser = Boolean(cachedCursor.openTurnHasUser);
      openTurnHasAssistant = Boolean(cachedCursor.openTurnHasAssistant);
      nextTurn = cachedCursor.nextTurn;
      nextStep = cachedCursor.nextStep;
      lastSourceTurn = cachedCursor.lastSourceTurn;
      lastSourceStep = cachedCursor.lastSourceStep;
      toolLifecycles = cachedCursor.toolLifecycles;
      seenCommandRuns = cachedCursor.seenCommandRuns instanceof Set ? cachedCursor.seenCommandRuns : new Set();
      compactionState = cachedCursor.compactionState instanceof Map ? cachedCursor.compactionState : new Map();
      lastMirroredRequestContext = cachedCursor.lastMirroredRequestContext || null;
      hasSurface = Boolean(cachedCursor.hasSurface);
      hasSystemHead = Boolean(cachedCursor.hasSystemHead);
    } else {
      const existingLog = typeof session.snapshotEvents === 'function'
        ? (session.snapshotEvents() || [])
        : (Array.isArray(session.log) ? session.log : []);
      for (const ex of existingLog) {
        if (!ex || typeof ex.type !== 'string') continue;
        if (SURFACE_TYPES.has(ex.type)) {
          if (ex.type === 'system/message' && !hasSurface) hasSystemHead = true;
          hasSurface = true;
        }
        const d = ex.data || {};
        if (ex.type === 'turn/start' && Number.isSafeInteger(d.turn)) {
          openTurn = d.turn;
          openTurnHasUser = false;
          openTurnHasAssistant = false;
          nextTurn = Math.max(nextTurn, d.turn + 1);
          nextStep = 1;
          toolLifecycles.clear();
        } else if (ex.type === 'turn/end') {
          openTurn = null;
          openStep = null;
          openTurnHasUser = false;
          openTurnHasAssistant = false;
          nextStep = 1;
          toolLifecycles.clear();
        } else if (ex.type === 'user/message') {
          if (openTurn !== null && (!d.source || d.source.kind === 'user')) openTurnHasUser = true;
        } else if (ex.type === 'step/start' && Number.isSafeInteger(d.step)) {
          openStep = d.step;
          nextStep = Math.max(nextStep, d.step + 1);
          toolLifecycles.clear();
        } else if (ex.type === 'step/end') {
          openStep = null;
          toolLifecycles.clear();
        } else if (ex.type === 'assistant/message') {
          if (openTurn !== null) openTurnHasAssistant = true;
          const blocks = Array.isArray(d.message?.content) ? d.message.content : [];
          for (const b of blocks) {
            if (b && b.type === 'tool-call' && typeof b.id === 'string' && !toolLifecycles.has(b.id)) {
              toolLifecycles.set(b.id, { state: 'advertised', name: b.name, arguments: b.arguments, turn: openTurn, step: openStep });
            }
          }
        } else if (ex.type === 'tool/call' && typeof d.callId === 'string') {
          if (openTurn !== null) openTurnHasAssistant = true;
          const lc = toolLifecycles.get(d.callId);
          if (lc) { lc.state = 'called'; lc.turn = openTurn; lc.step = openStep; }
        } else if (ex.type === 'tool/result') {
          if (openTurn !== null) openTurnHasAssistant = true;
          const cid = d.message?.toolCallId || d.message?.source?.callId;
          const lc = typeof cid === 'string' ? toolLifecycles.get(cid) : undefined;
          if (lc) lc.state = 'resolved';
        } else if (ex.type === 'command/run' && typeof d.commandId === 'string' && d.commandId) {
          seenCommandRuns.add(d.commandId);
        } else if (ex.type === 'request/context' && d.provider && d.model && Number.isSafeInteger(d.contextWindow) && d.contextWindow > 0) {
          lastMirroredRequestContext = `${d.provider}:${d.model}:${d.contextWindow}`;
        }
      }
    }

    const safeAppend = (type, data, opts, eventTime) => {
      const realNow = Date.now;
      const useTime = typeof eventTime === 'number' && Number.isFinite(eventTime)
        && eventTime > 1600000000000 && eventTime <= realNow() + 60000;
      try {
        if (useTime) Date.now = () => eventTime;
        if (opts) session.append(type, data, opts);
        else session.append(type, data);
        return true;
      } catch (err) {
        this.log('warn', `mirror append rejected ${sessionId} type=${type}: ${statusOfError(err)}`);
        return false;
      } finally {
        if (useTime) Date.now = realNow;
      }
    };

    const closeOpenTools = () => {
      for (const [callId, lc] of [...toolLifecycles.entries()]) {
        if (lc.state === 'resolved') continue;
        const t = lc.turn ?? openTurn ?? 1;
        const s = lc.step ?? openStep ?? 1;
        if (lc.state === 'advertised') {
          safeAppend('tool/call', {
            turn: t,
            step: s,
            callId,
            name: typeof lc.name === 'string' ? lc.name : 'tool',
            arguments: lc.arguments !== undefined ? lc.arguments : '{}',
          });
          lc.state = 'called';
        }
        if (lc.state === 'called') {
          safeAppend('tool/result', {
            turn: t,
            step: s,
            message: {
              role: 'tool',
              source: { kind: 'tool', callId },
              toolCallId: callId,
              content: [{ type: 'text', text: '[同步截断：工具结果未记录]' }],
              isError: false,
              id: `sync-close-${callId}-${Date.now()}`,
            },
          }, { surfaceOp: 'append' });
          lc.state = 'resolved';
        }
      }
      toolLifecycles.clear();
    };

    const closeStep = (eventTime) => {
      if (openStep === null || openTurn === null) {
        openStep = null;
        lastSourceStep = null;
        toolLifecycles.clear();
        return;
      }
      closeOpenTools();
      safeAppend('step/end', { turn: openTurn, step: openStep }, undefined, eventTime);
      openStep = null;
      lastSourceStep = null;
    };

    const closeTurn = (reason, eventTime) => {
      if (openTurn === null) return;
      closeStep(eventTime);
      const safeReason = (isObject(reason) && typeof reason.kind === 'string') ? reason : { kind: 'completed' };
      safeAppend('turn/end', { turn: openTurn, reason: safeReason }, undefined, eventTime);
      openTurn = null;
      openTurnHasUser = false;
      openTurnHasAssistant = false;
      nextStep = 1;
      lastSourceTurn = null;
      lastSourceStep = null;
    };

    const ensureTurnStep = (rawTurn, rawStep, eventTime) => {
      if (openTurn !== null && Number.isSafeInteger(rawTurn) && lastSourceTurn !== null && rawTurn !== lastSourceTurn) {
        closeTurn({ kind: 'completed' }, eventTime);
      }
      if (openTurn === null) {
        const t = nextTurn;
        if (safeAppend('turn/start', { turn: t }, undefined, eventTime)) {
          openTurn = t;
          openTurnHasUser = false;
          openTurnHasAssistant = false;
          nextTurn = t + 1;
          nextStep = 1;
          lastSourceTurn = Number.isSafeInteger(rawTurn) ? rawTurn : null;
          lastSourceStep = null;
          toolLifecycles.clear();
        }
      } else if (lastSourceTurn === null && Number.isSafeInteger(rawTurn)) {
        lastSourceTurn = rawTurn;
      }
      if (openStep !== null && Number.isSafeInteger(rawStep) && lastSourceStep !== null && rawStep !== lastSourceStep) {
        closeStep(eventTime);
      }
      if (openStep === null && openTurn !== null) {
        const s = nextStep;
        if (safeAppend('step/start', { turn: openTurn, step: s }, undefined, eventTime)) {
          openStep = s;
          nextStep = s + 1;
          lastSourceStep = Number.isSafeInteger(rawStep) ? rawStep : null;
          toolLifecycles.clear();
        }
      } else if (lastSourceStep === null && Number.isSafeInteger(rawStep)) {
        lastSourceStep = rawStep;
      }
      return { turn: openTurn ?? 1, step: openStep ?? 1 };
    };

    const maybeAppendDesiredRequestContext = (eventTime) => {
      if (openTurn === null || !desiredReqContext || lastMirroredRequestContext) return;
      const sanitizedRc = this.sanitizeMirrorEventData('request/context', desiredReqContext);
      if (sanitizedRc && safeAppend('request/context', sanitizedRc, undefined, eventTime)) {
        lastMirroredRequestContext = `${sanitizedRc.provider}:${sanitizedRc.model}:${sanitizedRc.contextWindow}`;
        appendedAny = true;
      }
    };

    const ensureProtectedSystemHead = (eventTime) => {
      if (hasSurface || hasSystemHead) return;
      const pos = ensureTurnStep(null, null, eventTime);
      if (safeAppend('system/message', {
        turn: pos.turn,
        step: pos.step,
        message: {
          role: 'system',
          id: `sync-sys-head-${sessionId}`,
          source: { kind: 'system-prompt', sections: [] },
          content: [{ type: 'text', text: 'DeepSeek Harness synced mirror session.' }],
        },
      }, { surfaceOp: 'append' }, eventTime)) {
        hasSystemHead = true;
        hasSurface = true;
        appendedAny = true;
      }
    };

    let maxSeq = lastMirrored;
    let appendedAny = false;

    // Pre-fetch referenced workspace files & images from owning host so they exist locally before DSH renders them.
    const referencedFiles = [];
    for (const ev of newEvents) {
      if (!ev || typeof ev.type !== 'string') continue;
      if (ev.type === 'deliverables/presented' && Array.isArray(ev.data?.files)) {
        for (const f of ev.data.files) {
          if (f && typeof f.path === 'string') referencedFiles.push(f.path);
        }
      } else if (ev.type === 'assistant/message' && Array.isArray(ev.data?.message?.content)) {
        for (const b of ev.data.message.content) {
          if (b && b.type === 'text' && typeof b.text === 'string') {
            for (const p of extractMarkdownFilePaths(b.text)) referencedFiles.push(p);
          }
        }
      }
    }
    if (referencedFiles.length > 0) {
      await this.ensureRemoteFiles(sessionId, referencedFiles, 2500);
    }
    if (newEvents.some((ev) => ev && ev.type === 'user/message')) {
      await this.ensureRemoteAttachments(newEvents, 2000);
    }

    for (const ev of newEvents) {
      if (!ev || typeof ev.type !== 'string') continue;
      const evSeq = Number(ev.seq);
      if (!Number.isFinite(evSeq) || evSeq <= lastMirrored) continue;
      if (evSeq > maxSeq) maxSeq = evSeq;

      const d = isObject(ev.data) ? ev.data : {};
      if (ev.type === 'user/message') {
        const sanitized = this.sanitizeMirrorEventData('user/message', d);
        if (!sanitized) continue;
        const isHumanUser = !sanitized.source || sanitized.source.kind === 'user';
        // In DSH 0.4, turn/start + step/start arrive BEFORE the human user/message.
        // Only close the previous turn if it already contains user or assistant activity.
        if (isHumanUser && openTurn !== null && (openTurnHasAssistant || openTurnHasUser)) {
          closeTurn({ kind: 'completed' }, ev.time);
        }
        ensureProtectedSystemHead(ev.time);
        if (safeAppend('user/message', sanitized, { surfaceOp: 'append' }, ev.time)) {
          hasSurface = true;
          if (isHumanUser && openTurn !== null) openTurnHasUser = true;
          appendedAny = true;
        }
      } else if (ev.type === 'developer/message') {
        const sanitized = this.sanitizeMirrorEventData('developer/message', d);
        if (sanitized) {
          ensureProtectedSystemHead(ev.time);
          if (safeAppend('developer/message', sanitized, undefined, ev.time)) {
            hasSurface = true;
            appendedAny = true;
          }
        }
      } else if (ev.type === 'turn/start') {
        if (openTurn !== null) closeTurn({ kind: 'completed' }, ev.time);
        const t = nextTurn;
        if (safeAppend('turn/start', { turn: t }, undefined, ev.time)) {
          openTurn = t;
          openTurnHasUser = false;
          openTurnHasAssistant = false;
          nextTurn = t + 1;
          nextStep = 1;
          lastSourceTurn = Number.isSafeInteger(d.turn) ? d.turn : null;
          lastSourceStep = null;
          toolLifecycles.clear();
          appendedAny = true;
        }
      } else if (ev.type === 'step/start') {
        ensureTurnStep(d.turn, d.step, ev.time);
      } else if (ev.type === 'assistant/message') {
        const sanitized = this.sanitizeMirrorEventData('assistant/message', d);
        if (!sanitized) continue;
        const pos = ensureTurnStep(sanitized.turn, sanitized.step, ev.time);
        sanitized.turn = pos.turn;
        sanitized.step = pos.step;
        // Deduplicate any repeated advertised tool-call id inside the same step
        const filteredBlocks = sanitized.message.content.filter((b) => {
          if (b && b.type === 'tool-call') {
            if (typeof b.id !== 'string' || !b.id) return false;
            if (toolLifecycles.has(b.id)) return false;
          }
          return true;
        });
        if (filteredBlocks.length === 0) continue;
        const rewrittenBlocks = filteredBlocks.map((b) => {
          if (b && b.type === 'text' && typeof b.text === 'string') {
            return { ...b, text: rewriteMarkdownFilePaths(b.text, (rp) => this.mapRemoteFilePath(sessionId, rp)) };
          }
          return b;
        });
        sanitized.message = { ...sanitized.message, content: rewrittenBlocks };
        ensureProtectedSystemHead(ev.time);
        maybeAppendDesiredRequestContext(ev.time);
        if (safeAppend('assistant/message', sanitized, { surfaceOp: 'append' }, ev.time)) {
          hasSurface = true;
          openTurnHasAssistant = true;
          for (const b of rewrittenBlocks) {
            if (b && b.type === 'tool-call' && typeof b.id === 'string') {
              toolLifecycles.set(b.id, { state: 'advertised', name: b.name, arguments: b.arguments, turn: pos.turn, step: pos.step });
            }
          }
          appendedAny = true;
        }
      } else if (ev.type === 'tool/call') {
        const sanitized = this.sanitizeMirrorEventData('tool/call', d);
        if (!sanitized || typeof sanitized.callId !== 'string') continue;
        const lc = toolLifecycles.get(sanitized.callId);
        if (!lc || lc.state !== 'advertised' || lc.turn !== openTurn || lc.step !== openStep) continue;
        sanitized.turn = openTurn;
        sanitized.step = openStep;
        if (typeof lc.name === 'string') sanitized.name = lc.name;
        if (lc.arguments !== undefined) sanitized.arguments = lc.arguments;
        if (safeAppend('tool/call', sanitized, undefined, ev.time)) {
          openTurnHasAssistant = true;
          lc.state = 'called';
          appendedAny = true;
        }
      } else if (ev.type === 'tool/result') {
        const sanitized = this.sanitizeMirrorEventData('tool/result', d);
        if (!sanitized) continue;
        const callId = sanitized.message?.toolCallId || sanitized.message?.source?.callId;
        const lc = typeof callId === 'string' ? toolLifecycles.get(callId) : undefined;
        if (!lc || lc.state !== 'called' || lc.turn !== openTurn || lc.step !== openStep) continue;
        sanitized.turn = openTurn;
        sanitized.step = openStep;
        ensureProtectedSystemHead(ev.time);
        if (safeAppend('tool/result', sanitized, { surfaceOp: 'append' }, ev.time)) {
          hasSurface = true;
          openTurnHasAssistant = true;
          lc.state = 'resolved';
          appendedAny = true;
        }
      } else if (ev.type === 'step/end') {
        if (openStep !== null) closeStep(ev.time);
      } else if (ev.type === 'turn/end') {
        if (openTurn !== null) {
          closeTurn(d.reason, ev.time);
          appendedAny = true;
        } else if (d.reason?.kind === 'error') {
          const t = nextTurn;
          if (safeAppend('turn/start', { turn: t }, undefined, ev.time)) {
            openTurn = t;
            nextTurn = t + 1;
            nextStep = 1;
            closeTurn(d.reason, ev.time);
            appendedAny = true;
          }
        }
      } else if (ev.type === 'request/context') {
        const sanitized = this.sanitizeMirrorEventData('request/context', d);
        if (sanitized && openTurn !== null) {
          if (safeAppend('request/context', sanitized, undefined, ev.time)) {
            lastMirroredRequestContext = `${sanitized.provider}:${sanitized.model}:${sanitized.contextWindow}`;
            appendedAny = true;
          }
        }
      } else if (ev.type === 'command/run') {
        const sanitized = this.sanitizeMirrorEventData('command/run', d);
        if (sanitized && !seenCommandRuns.has(sanitized.commandId)) {
          if (safeAppend('command/run', sanitized, undefined, ev.time)) {
            seenCommandRuns.add(sanitized.commandId);
            appendedAny = true;
          }
        }
      } else if (ev.type === 'command/done') {
        const sanitized = this.sanitizeMirrorEventData('command/done', d);
        if (sanitized && seenCommandRuns.has(sanitized.commandId)) {
          if (safeAppend('command/done', sanitized, undefined, ev.time)) {
            appendedAny = true;
          }
        }
      } else if (ev.type === 'compaction/start') {
        const cid = typeof d.compactionId === 'string' ? d.compactionId.trim() : '';
        if (cid) {
          const srcCmd = typeof d.sourceCommandId === 'string' ? d.sourceCommandId.trim() : '';
          if (srcCmd) {
            compactionState.set(cid, { commandId: srcCmd, summaryText: '', synthetic: false });
          } else {
            const cmdId = `sync-compact-${cid}`;
            if (!seenCommandRuns.has(cmdId)) {
              if (safeAppend('command/run', { commandId: cmdId, name: 'compact', source: { kind: 'user' } }, undefined, ev.time)) {
                seenCommandRuns.add(cmdId);
                compactionState.set(cid, { commandId: cmdId, summaryText: '', synthetic: true });
                appendedAny = true;
              }
            } else {
              compactionState.set(cid, { commandId: cmdId, summaryText: '', synthetic: true });
            }
          }
        }
      } else if (ev.type === 'compaction/summary') {
        const cid = typeof d.compactionId === 'string' ? d.compactionId.trim() : '';
        const cnt = Math.max(0, Number(d.shadowedCount) || (Array.isArray(d.shadowedSeqs) ? d.shadowedSeqs.length : 0));
        const tok = Math.max(0, Number(d.shadowedTokenCount) || 0);
        const text = cnt > 0 ? `上下文已压缩 · 已压缩 ${cnt} 条历史记录（约 ${tok} tokens）` : '上下文已压缩';
        if (cid) {
          const st = compactionState.get(cid);
          if (st) {
            st.summaryText = text;
          } else if (!(typeof d.sourceCommandId === 'string' && d.sourceCommandId.trim())) {
            compactionState.set(cid, { commandId: `sync-compact-${cid}`, summaryText: text, synthetic: true, needsRun: true });
          }
        }
      } else if (ev.type === 'compaction/end') {
        const cid = typeof d.compactionId === 'string' ? d.compactionId.trim() : '';
        const st = cid ? compactionState.get(cid) : null;
        if (st && st.synthetic) {
          if (st.needsRun && !seenCommandRuns.has(st.commandId)) {
            if (safeAppend('command/run', { commandId: st.commandId, name: 'compact', source: { kind: 'user' } }, undefined, ev.time)) {
              seenCommandRuns.add(st.commandId);
            }
          }
          if (seenCommandRuns.has(st.commandId)) {
            if (typeof d.error === 'string' && d.error.trim()) {
              safeAppend('command/done', { commandId: st.commandId, kind: 'error', text: d.error.trim() }, undefined, ev.time);
            } else {
              safeAppend('command/done', { commandId: st.commandId, kind: 'success', text: st.summaryText || '上下文已压缩' }, undefined, ev.time);
            }
            appendedAny = true;
          }
          compactionState.delete(cid);
        } else if (cid) {
          compactionState.delete(cid);
        }
      } else if (ev.type === 'model/selection') {
        const sanitized = this.sanitizeMirrorEventData('model/selection', d);
        if (sanitized && safeAppend('model/selection', sanitized, undefined, ev.time)) {
          this.selectedModelBySession.set(sessionId, sanitized);
          appendedAny = true;
        }
      } else if (ev.type === 'team/mode') {
        const sanitized = this.sanitizeMirrorEventData('team/mode', d);
        if (sanitized && safeAppend('team/mode', sanitized, undefined, ev.time)) {
          appendedAny = true;
        }
      } else if (ev.type === 'agent-preset/selected') {
        const sanitized = this.sanitizeMirrorEventData('agent-preset/selected', d);
        if (sanitized && safeAppend('agent-preset/selected', sanitized, undefined, ev.time)) {
          appendedAny = true;
        }
      } else if (ev.type === 'permission/preset') {
        const sanitized = this.sanitizeMirrorEventData('permission/preset', d);
        if (sanitized) {
          let applied = false;
          const pp = this.ctx.get?.('permissionPresets');
          if (pp && typeof pp.setPreset === 'function' && !this.applyingPermissionSessions.has(sessionId)) {
            this.applyingPermissionSessions.add(sessionId);
            try {
              await pp.setPreset({ sessionId, preset: sanitized.preset, _dshSyncBypass: true });
              applied = true;
              appendedAny = true;
            } catch { /* fallback to append */ } finally {
              this.applyingPermissionSessions.delete(sessionId);
            }
          }
          if (!applied && safeAppend('permission/preset', sanitized, undefined, ev.time)) {
            appendedAny = true;
          }
        }
      } else if (ev.type === 'deliverables/presented') {
        const sanitized = this.sanitizeMirrorEventData('deliverables/presented', d);
        if (sanitized) {
          const rewrittenFiles = sanitized.files.map((f) => ({
            ...f,
            path: this.mapRemoteFilePath(sessionId, f.path) || f.path,
          }));
          const turnNum = Number.isSafeInteger(openTurn) ? openTurn : (Number.isSafeInteger(sanitized.turn) && sanitized.turn >= 1 ? sanitized.turn : Math.max(1, nextTurn - 1));
          if (safeAppend('deliverables/presented', { ...sanitized, turn: turnNum, files: rewrittenFiles }, undefined, ev.time)) {
            appendedAny = true;
          }
        }
      } else if (ev.type === 'todo/write') {
        const sanitized = this.sanitizeMirrorEventData('todo/write', d);
        if (sanitized && safeAppend('todo/write', sanitized, undefined, ev.time)) {
          appendedAny = true;
        }
      }
    }

    if (!summary.running && (openTurn !== null || openStep !== null)) {
      closeTurn(summary.failed ? { kind: 'error', error: { message: summary.lastError || '本轮运行失败' } } : { kind: 'completed' });
    }

    if (canCatchUpSummary && summaryLast > maxSeq) {
      maxSeq = summaryLast;
    }
    if (maxSeq > lastMirrored) {
      this.mirroredRemoteSeq.set(sessionId, maxSeq);
      this.schedulePersist();
      this.log('info', `mirror synced ${sessionId} up to seq=${maxSeq} appended=${appendedAny}`);
    }

    // Ensure non-blank display in sidebar even if event history is still catching up
    const localLogLen = typeof session.log?.length === 'number' ? session.log.length : (typeof session.seq === 'number' ? session.seq : 0);
    if (!appendedAny && localLogLen === 0 && summary.blank === false && (summary.preview || summary.title)) {
      ensureProtectedSystemHead(summary.updatedAt || now());
      if (safeAppend('user/message', {
        role: 'user',
        content: [{ type: 'text', text: String(summary.preview || summary.title) }],
        source: { kind: 'user' },
      }, { surfaceOp: 'append' })) {
        hasSurface = true;
      }
    }

    if (summary.title) {
      try {
        const titles = this.ctx.get('sessionTitle');
        const currentTitle = session.projections?.values?.title;
        if (titles && typeof titles.rename === 'function' && currentTitle !== summary.title) {
          titles.rename(session, summary.title);
        }
      } catch { /* ignore title collision or already-set */ }
    }
    if (desiredPreset) {
      await this.ensureMirrorAgentPreset(sessionId, desiredPreset, session);
    }
    if (desiredPermPreset) {
      await this.ensureMirrorPermissionPreset(sessionId, desiredPermPreset, session);
    }
    if (typeof summary.pinned === 'boolean') {
      await this.syncRemotePinState(sessionId, summary.pinned);
    }
    this.reconcileMirrorReadStatusAfterReplay(sessionId, summary);
    this.mirrorCursorState.set(sessionId, {
      sessionRef: session,
      seq: session.seq,
      openTurn,
      openStep,
      openTurnHasUser,
      openTurnHasAssistant,
      nextTurn,
      nextStep,
      lastSourceTurn,
      lastSourceStep,
      toolLifecycles,
      seenCommandRuns,
      compactionState,
      lastMirroredRequestContext,
      hasSurface,
      hasSystemHead,
    });
    this.syncMirrorHostRunningStatus(sessionId);
  }

  pathWithin(rootPath, candidatePath) {
    if (!rootPath || !candidatePath) return false;
    const norm = (value) => {
      const p = normalizeFsPath(value);
      return process.platform === 'win32' ? p.toLowerCase() : p;
    };
    try {
      return isPathInside(norm(rootPath), norm(candidatePath));
    } catch { return false; }
  }

  rebuildWorkspaceMap() {
    const workspaceMap = new Map();
    const archived = new Set();
    let list = [];
    try { list = this.ctx.workspaceRegistry.list(); } catch (error) { this.log('warn', `workspaceRegistry.list: ${statusOfError(error)}`); }
    try {
      for (const id of this.ctx.workspaceRegistry.archivedSessionIds ?? []) archived.add(id);
    } catch { /* ignore */ }
    const localFolders = [];
    list.forEach((workspace, index) => {
      const wsPath = this.workspacePathOf(workspace);
      if (this.proxyFolderByWorkspaceId.has(workspace.id) || this.isRemoteProxyPath(wsPath)) return;
      const key = `${this.instanceId}:${workspace.id}`;
      const folder = {
        key,
        workspaceId: workspace.id,
        hostId: this.instanceId,
        hostLabel: this.displayName,
        badgeLabel: this.badgeLabel,
        badgeColor: this.badgeColor,
        title: workspace.title || (wsPath ? basename(wsPath) : '') || '工作区',
        path: wsPath,
        order: index,
        isLocal: true,
        sessionIds: Array.isArray(workspace.sessionIds) ? [...workspace.sessionIds] : [],
      };
      localFolders.push(folder);
      for (const sessionId of folder.sessionIds) workspaceMap.set(sessionId, folder);
    });
    for (const [key, folder] of [...this.folders]) {
      if (folder.hostId === this.instanceId) this.folders.delete(key);
    }
    for (const folder of localFolders) this.folders.set(folder.key, folder);
    this.workspaceMap = workspaceMap;
    this.archivedSet = archived;
    return { workspaceMap, localFolders, archived };
  }

  unfiledFolder() {
    const key = `${this.instanceId}:unfiled`;
    let folder = this.folders.get(key);
    if (!folder) {
      folder = {
        key,
        workspaceId: null,
        hostId: this.instanceId,
        hostLabel: this.displayName,
        title: '未归类',
        path: '',
        order: 9999,
        isLocal: true,
        sessionIds: [],
      };
      this.folders.set(key, folder);
    }
    return folder;
  }

  folderForLocalSession(sessionId, cwd) {
    if (this.workspaceMap?.has(sessionId)) return this.workspaceMap.get(sessionId);
    const localFolders = [...this.folders.values()].filter((folder) => folder.hostId === this.instanceId && folder.path);
    const match = localFolders.find((folder) => this.pathWithin(folder.path, cwd));
    return match || this.unfiledFolder();
  }

  localSummaryBase(session) {
    const id = String(session?.id ?? session?.header?.id ?? '');
    const cwd = session?.header?.cwd;
    if (!id || !cwd) return undefined;
    if (this.isSubagentOrSide(session)) return undefined;
    if (this.isArchivedSession(id)) return undefined;
    if (this.isMirrorSession(id, cwd)) return undefined;
    const folder = this.folderForLocalSession(id, cwd);
    const existing = this.sessions.get(id);
    const createdAt = Number(session?.header?.createdAt ?? existing?.createdAt ?? now());
    return {
      ...(existing || {}),
      id,
      title: existing?.title || '',
      hostId: this.instanceId,
      hostLabel: this.displayName,
      isLocal: true,
      folderKey: folder.key,
      folderTitle: folder.title,
      cwd,
      createdAt,
      updatedAt: Math.max(Number(existing?.updatedAt ?? 0), createdAt),
      running: Boolean(existing?.running),
      blank: existing?.blank ?? true,
      lastSeq: Number(existing?.lastSeq ?? -1),
      preview: existing?.preview || '',
      pinned: this.isPinnedSession(id),
      ...(this.readSessionAgentPreset(id) ? { agentPreset: this.readSessionAgentPreset(id) } : {}),
      ...(this.readSessionPermissionPreset(id) ? { permissionPreset: this.readSessionPermissionPreset(id) } : {}),
      ...(existing?.requestContext ? { requestContext: existing.requestContext } : {}),
      origin: existing?.origin || 'native',
    };
  }

  ensureLocalSummary(session) {
    const base = this.localSummaryBase(session);
    if (!base) return undefined;
    const existing = this.sessions.get(base.id);
    if (existing && existing.hostId === this.instanceId) return existing;
    this.sessions.set(base.id, base);
    this.emitUi({ type: 'session.upsert', session: base });
    this.emitUi({ type: 'snapshot' });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: base });
    this.schedulePersist();
    return base;
  }

  onSessionCreated(session) {
    if (!session?.id || !session?.header?.cwd) return;
    if (this.isSubagentOrSide(session)) return;
    if (this.isArchivedSession(session.id)) return;
    if (this.isMirrorSession(session.id, session.header.cwd)) return;
    if (!this.workspaceMap) this.rebuildWorkspaceMap();
    const base = this.localSummaryBase(session);
    if (!base) return;
    const existing = this.sessions.get(base.id);
    if (existing && existing.hostId === this.instanceId) {
      // A new blank Session may reuse a known id; refresh its location and timestamp.
      existing.folderKey = base.folderKey;
      existing.folderTitle = base.folderTitle;
      existing.cwd = base.cwd;
      existing.blank = base.blank;
      this.emitUi({ type: 'session.upsert', session: existing });
      if (this.link.online) this.sendFrame({ type: 'session.upsert', session: existing });
      return;
    }
    this.sessions.set(base.id, base);
    if (!this.historySynced.has(base.id)) this.historySynced.set(base.id, -1);
    this.emitUi({ type: 'session.upsert', session: base });
    this.emitUi({ type: 'snapshot' });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: base });
    this.schedulePersist();
  }

  onSessionEvent(session, event) {
    if (!session?.id || !session?.header?.cwd || !event || typeof event.type !== 'string') return;
    if (this.isSubagentOrSide(session)) return;
    if (this.isArchivedSession(session.id)) return;
    if (this.isMirrorSession(session.id, session.header.cwd)) {
      // Forward user-initiated model/reasoning/team changes from a mirror session
      // to the owning host immediately (even when the session is idle).
      if (!this.materializingSessions.has(session.id) && this.link.online) {
        if (event.type === 'model/selection') {
          const model = this.normalizeModelSelection(event.data);
          if (model) {
            this.selectedModelBySession.set(session.id, model);
            void this.rpc('task.selectModel', { sessionId: session.id, ...model }, 15000)
              .catch((err) => this.log('warn', `forward mirror model/selection (${session.id}): ${statusOfError(err)}`));
          }
        } else if (event.type === 'team/mode') {
          void this.rpc('task.setTeamMode', { sessionId: session.id, enabled: Boolean(event.data?.enabled) }, 15000)
            .catch((err) => this.log('warn', `forward mirror team/mode (${session.id}): ${statusOfError(err)}`));
        } else if (event.type === 'permission/preset' && !this.applyingPermissionSessions.has(session.id)) {
          const preset = typeof event.data?.preset === 'string' ? event.data.preset.trim() : '';
          if (preset && preset !== 'custom') {
            const summary = this.sessions.get(session.id);
            const targetHostId = summary?.hostId && summary.hostId !== this.instanceId ? summary.hostId : undefined;
            if (summary) summary.permissionPreset = preset;
            void this.rpc('task.setPermission', { sessionId: session.id, preset }, 15000, targetHostId)
              .catch((err) => this.log('warn', `forward mirror permission/preset (${session.id}): ${statusOfError(err)}`));
          }
        }
      }
      return;
    }
    if (!this.workspaceMap) this.rebuildWorkspaceMap();
    let summary = this.sessions.get(session.id);
    if (!summary || summary.hostId !== this.instanceId) {
      summary = this.ensureLocalSummary(session);
    }
    if (!summary) return;
    const seq = Number(event.seq);
    summary.lastSeq = Math.max(Number(summary.lastSeq ?? -1), Number.isFinite(seq) ? seq : -1);
    summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), Number(event.time ?? 0), now());
    if (event.type === 'session/title' && typeof event.data?.title === 'string') {
      summary.title = event.data.title;
    }
    const isHumanUserMsg = event.type === 'user/message' && (!event.data?.source || event.data.source.kind === 'user');
    if (isHumanUserMsg) {
      summary.blank = false;
      summary.running = true;
      summary.failed = false;
      summary.lastError = '';
    }
    if (event.type === 'turn/start') {
      summary.running = true;
      summary.failed = false;
      summary.lastError = '';
    }
    if (event.type === 'turn/end') {
      summary.running = false;
      if (event.data?.reason?.kind === 'error') {
        summary.failed = true;
        summary.lastError = truncate(extractTurnErrorText(event.data.reason), 240);
      } else {
        summary.failed = false;
        summary.lastError = '';
      }
      this.flushStreamCoalesce(session.id);
      const state = this.activeStreams.get(session.id);
      if (state && !state.active) this.activeStreams.delete(session.id);
      this.recordLocalTurnEndReadStatus(session.id, event.data);
      this.flushPendingMemoryPrompt();
    }
    if (event.type === 'agent-preset/selected' && typeof event.data?.agentPreset === 'string' && event.data.agentPreset.trim()) {
      summary.agentPreset = event.data.agentPreset.trim();
    }
    if (event.type === 'permission/preset' && typeof event.data?.preset === 'string') {
      const perm = event.data.preset.trim();
      if (perm && perm !== 'custom') summary.permissionPreset = perm;
    }
    if (event.type === 'request/context') {
      const rc = this.sanitizeMirrorEventData('request/context', event.data);
      if (rc) summary.requestContext = rc;
    }
    if (event.type === 'assistant/message' || event.type === 'assistant/attempt') {
      this.flushStreamCoalesce(session.id);
      const state = this.activeStreams.get(session.id);
      if (state && !state.active) this.activeStreams.delete(session.id);
    }
    if (event.type !== 'developer/message' && (event.type !== 'user/message' || isHumanUserMsg)) {
      const preview = previewFromEvent(event);
      if (preview) summary.preview = preview;
    }
    this.historySynced.set(session.id, Math.max(this.historySynced.get(session.id) ?? -1, Number.isFinite(seq) ? seq : -1));
    const compact = compactEvent(event);
    if (compact) {
      this.appendEvents(session.id, [compact], { persist: true, updateSummary: false });
      this.emitUi({ type: 'session.event', sessionId: session.id, event: compact });
      if (this.link.online) {
        if (isHumanUserMsg) {
          this.pushEventAttachments(compact);
        }
        this.sendFrame({ type: 'session.event', sessionId: session.id, event: compact });
        this.stats.eventsSent += 1;
        this.link.eventsSent = this.stats.eventsSent;
      }
    }
    this.emitUi({ type: 'session.upsert', session: summary });
    if (compact && (event.type === 'session/title' || event.type === 'turn/start' || event.type === 'turn/end' || event.type === 'permission/preset')) {
      if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
    }
    this.schedulePersist({ state: false, sessions: true });
  }

  onAgentStatus(agent, status) {
    const session = agent?.session;
    if (!session?.id || !session?.header?.cwd) return;
    if (this.isSubagentOrSide(session)) return;
    if (this.isArchivedSession(session.id)) return;
    if (this.isMirrorSession(session.id, session.header.cwd)) return;
    if (!this.workspaceMap) this.rebuildWorkspaceMap();
    let summary = this.sessions.get(session.id);
    if (!summary || summary.hostId !== this.instanceId) summary = this.ensureLocalSummary(session);
    if (!summary) return;
    const sub = this.readRunningSubagents(session.id);
    summary.runningSubagentCount = sub.count;
    summary.runningSubagentIds = sub.ids;
    summary.running = status === 'running';
    summary.updatedAt = now();
    if (status === 'idle') {
      const state = this.activeStreams.get(session.id);
      if (state) {
        state.active = false;
        const timer = setTimeout(() => {
          const current = this.activeStreams.get(session.id);
          if (current === state && !current.active) this.activeStreams.delete(session.id);
        }, 2500);
        try { timer.unref?.(); } catch { /* ignore */ }
      }
      this.flushPendingMemoryPrompt();
    }
    this.emitUi({ type: 'session.upsert', session: summary });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
    this.schedulePersist();
  }

  onAssistantStream(agent, frame) {
    const session = agent?.session;
    if (!session?.id || !session?.header?.cwd) return;
    if (this.isSubagentOrSide(session)) return;
    if (this.isArchivedSession(session.id)) return;
    if (this.isMirrorSession(session.id, session.header.cwd)) return;
    if (!this.workspaceMap) this.rebuildWorkspaceMap();
    let summary = this.sessions.get(session.id);
    if (!summary || summary.hostId !== this.instanceId) summary = this.ensureLocalSummary(session);
    if (!summary) return;
    summary.running = true;
    summary.updatedAt = now();
    this.applyStream(session.id, frame);
    this.queueStreamCoalesce(session.id, frame);
  }

  async refreshLocalSnapshot({ broadcast = true } = {}) {
    if (this.disposed || this.sessionRefreshBusy) return;
    this.sessionRefreshBusy = true;
    try {
      const { workspaceMap, localFolders, archived } = this.rebuildWorkspaceMap();
      let list;
      try {
        list = await this.ctx.sessionController.list({}, AbortSignal.timeout(15000));
      } catch (error) {
        this.log('warn', `sessionController.list failed: ${statusOfError(error)}`);
        return;
      }
      const items = Array.isArray(list?.items) ? list.items : Array.isArray(list) ? list : [];
      const seen = new Set();
      const changed = [];
      for (const item of items) {
        if (!item || typeof item.sessionId !== 'string' || !item.cwd) continue;
        if (item.origin === 'subagent' || item.origin === 'side') continue;
        if (archived.has(item.sessionId)) continue;
        if (this.isMirrorSession(item.sessionId, item.cwd)) continue;
        seen.add(item.sessionId);
        const existing = this.sessions.get(item.sessionId);
        if (existing && existing.hostId !== this.instanceId) continue;
        let folder = workspaceMap.get(item.sessionId);
        if (!folder) folder = this.folderForLocalSession(item.sessionId, item.cwd);
        const projectionTitle = item.projections?.values?.title;
        const title = typeof projectionTitle === 'string' && projectionTitle.trim().length > 0
          ? projectionTitle
          : (existing?.title || '');
        const isTakenOver = this.takenOverLocalIds.has(item.sessionId) || Boolean(existing?.takenOverFrom);
        const subInfo = this.readRunningSubagents(item.sessionId);
        const itemPreset = item.projections?.values?.agentPreset || this.readSessionAgentPreset(item.sessionId) || existing?.agentPreset || '';
        const itemPerm = this.readSessionPermissionPreset(item.sessionId) || existing?.permissionPreset || '';
        const next = {
          ...(existing || {}),
          id: item.sessionId,
          title,
          hostId: this.instanceId,
          hostLabel: this.displayName,
          isLocal: true,
          folderKey: (isTakenOver && existing?.folderKey) ? existing.folderKey : folder.key,
          folderTitle: (isTakenOver && existing?.folderTitle) ? existing.folderTitle : folder.title,
          cwd: item.cwd,
          createdAt: Number(existing?.createdAt ?? item.updatedAt ?? now()),
          updatedAt: Math.max(Number(item.updatedAt ?? 0), Number(existing?.updatedAt ?? 0)),
          running: Boolean(item.running),
          runningSubagentCount: subInfo.count,
          runningSubagentIds: subInfo.ids,
          blank: item.blank ?? existing?.blank ?? false,
          lastSeq: Number(existing?.lastSeq ?? -1),
          preview: existing?.preview || '',
          pinned: this.isPinnedSession(item.sessionId),
          ...(itemPreset ? { agentPreset: itemPreset } : {}),
          ...(itemPerm ? { permissionPreset: itemPerm } : {}),
          ...(existing?.requestContext ? { requestContext: existing.requestContext } : {}),
          origin: existing?.origin || 'native',
          ...(existing?.ownerEpoch !== undefined ? { ownerEpoch: Number(existing.ownerEpoch) || 0 } : {}),
          ...(existing?.ownerChangedAt !== undefined ? { ownerChangedAt: Number(existing.ownerChangedAt) || 0 } : {}),
          ...(existing?.takenOverFrom ? { takenOverFrom: existing.takenOverFrom } : {}),
          ...(existing?.takenOverFromLabel ? { takenOverFromLabel: existing.takenOverFromLabel } : {}),
          ...(existing?.takeoverBaseSeq !== undefined ? { takeoverBaseSeq: Number(existing.takeoverBaseSeq) } : {}),
        };
        const serializedOld = existing ? JSON.stringify(existing) : '';
        if (!existing || serializedOld !== JSON.stringify(next)) {
          this.sessions.set(item.sessionId, next);
          changed.push(next);
        }
      }
      for (const [id, summary] of [...this.sessions]) {
        if (summary.hostId === this.instanceId && !seen.has(id)) {
          this.sessions.delete(id);
          this.historySynced.delete(id);
          this.historyState.delete(id);
          this.removeSessionCacheFile(id);
          if (this.link.online) this.sendFrame({ type: 'session.remove', sessionId: id });
          this.emitUi({ type: 'session.remove', sessionId: id });
        }
      }
      for (const folder of localFolders) {
        if (broadcast && this.link.online) {
          const fHash = sha256(stableStringify({ key: folder.key, title: folder.title, path: folder.path, order: folder.order ?? 0 }));
          if (this.lastBroadcastFolderHash.get(folder.key) !== fHash) {
            this.lastBroadcastFolderHash.set(folder.key, fHash);
            this.sendFrame({ type: 'workspace.upsert', folder });
          }
        }
      }
      if (!this.knownLocalFolderKeys) this.knownLocalFolderKeys = new Set(localFolders.map((folder) => folder.key));
      const currentKeys = new Set(localFolders.map((folder) => folder.key));
      for (const key of [...this.knownLocalFolderKeys]) {
        if (currentKeys.has(key)) continue;
        this.knownLocalFolderKeys.delete(key);
        for (const [id, summary] of [...this.sessions]) {
          if (summary.folderKey === key) summary.folderKey = `${this.instanceId}:unfiled`;
        }
        this.emitUi({ type: 'snapshot' });
        if (broadcast && this.link.online) this.sendFrame({ type: 'workspace.remove', key });
      }
      for (const key of currentKeys) this.knownLocalFolderKeys.add(key);
      for (const summary of changed) {
        this.emitUi({ type: 'session.upsert', session: summary });
        if (broadcast && this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
      }
      if (changed.length > 0 || localFolders.length > 0) this.emitUi({ type: 'snapshot' });
      if (changed.length > 0) this.schedulePersist();
    } finally {
      this.sessionRefreshBusy = false;
    }
  }

  // ---------------------------------------------------------------------------
  // Event store and history replication
  // ---------------------------------------------------------------------------

  sessionEventFile(sessionId) {
    return join(this.sessionsDir, sanitizeSessionFile(sessionId));
  }

  loadEvents(sessionId) {
    let rec = this.eventsCache.get(sessionId);
    if (rec) {
      rec.lastAccessAt = now();
      return rec;
    }
    rec = { list: [], set: new Set(), lastSeq: -1, lastAccessAt: now() };
    try {
      const file = this.sessionEventFile(sessionId);
      if (existsSync(file)) {
        const raw = readFileSync(file, 'utf8');
        for (const line of raw.split(/\r?\n/)) {
          if (!line.trim()) continue;
          let event;
          try { event = JSON.parse(line); } catch { continue; }
          if (!event || typeof event.seq !== 'number' || rec.set.has(event.seq)) continue;
          rec.set.add(event.seq);
          rec.list.push(event);
          rec.lastSeq = Math.max(rec.lastSeq, event.seq);
        }
        rec.list.sort((a, b) => a.seq - b.seq);
      }
    } catch (error) {
      this.log('warn', `load events ${sessionId}: ${statusOfError(error)}`);
    }
    this.eventsCache.set(sessionId, rec);
    return rec;
  }

  eventsLastSeq(sessionId) {
    const cached = this.eventsCache.get(sessionId);
    if (cached) return cached.lastSeq;
    if (this.historySynced.has(sessionId)) return this.historySynced.get(sessionId);
    if (this.mirroredRemoteSeq.has(sessionId)) return this.mirroredRemoteSeq.get(sessionId);
    return this.loadEvents(sessionId).lastSeq;
  }

  appendEvents(sessionId, events, { persist = true, updateSummary = false } = {}) {
    if (!Array.isArray(events) || events.length === 0) return [];
    const rec = this.loadEvents(sessionId);
    rec.lastAccessAt = now();
    const fresh = [];
    for (const event of events) {
      if (!event || typeof event.seq !== 'number' || rec.set.has(event.seq)) continue;
      rec.set.add(event.seq);
      rec.list.push(event);
      fresh.push(event);
    }
    if (fresh.length === 0) return [];
    const sortedFresh = [...fresh].sort((a, b) => a.seq - b.seq);
    const lastBefore = rec.list.length - fresh.length > 0 ? rec.list[rec.list.length - fresh.length - 1]?.seq : undefined;
    if (lastBefore === undefined || sortedFresh[0].seq > lastBefore) {
      // Already in increasing seq order.
    } else {
      rec.list.sort((a, b) => a.seq - b.seq);
    }
    rec.lastSeq = Math.max(rec.lastSeq, sortedFresh[sortedFresh.length - 1].seq);
    if (persist) {
      try {
        const file = this.sessionEventFile(sessionId);
        appendFileSync(file, `${sortedFresh.map((event) => JSON.stringify(event)).join('\n')}\n`);
      } catch (error) {
        this.log('warn', `persist events ${sessionId}: ${statusOfError(error)}`);
      }
    }
    if (updateSummary) {
      const summary = this.sessions.get(sessionId);
      if (summary) {
        summary.lastSeq = Math.max(Number(summary.lastSeq ?? -1), rec.lastSeq);
        for (const event of sortedFresh) {
          summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), Number(event.time ?? 0));
          if (event.type === 'session/title' && typeof event.data?.title === 'string') summary.title = event.data.title;
          const preview = previewFromEvent(event);
          if (preview) summary.preview = preview;
        }
        this.schedulePersist();
      }
    }
    return fresh;
  }

  async readAllEvents(sessionId) {
    if (this.localReads.has(sessionId)) return this.localReads.get(sessionId);
    const promise = (async () => {
      const sc = this.ctx.sessionController;
      const address = { kind: 'session', sessionId };
      const signal = AbortSignal.timeout(30000);
      const first = await sc.events({ address, maxMessages: 100000 }, signal);
      let records = Array.isArray(first.records) ? first.records : [];
      let hasMore = Boolean(first.hasMore);
      let cursor = first.cursor;
      let guard = 0;
      while (hasMore && guard++ < 100) {
        const firstSeq = records[0]?.event?.seq;
        if (!Number.isFinite(firstSeq)) break;
        const page = await sc.events({ address, throughSeq: cursor, beforeSeq: firstSeq, maxMessages: 100000 }, signal);
        const pageRecords = Array.isArray(page.records) ? page.records : [];
        if (pageRecords.length === 0) break;
        records = [...pageRecords, ...records];
        hasMore = Boolean(page.hasMore);
      }
      const raw = records.map((record) => record.event).filter((event) => event && typeof event.seq === 'number');
      raw.sort((a, b) => a.seq - b.seq);
      const rawLast = raw.reduce((max, event) => Math.max(max, event.seq), -1);
      const compacted = raw.map(compactEvent).filter(Boolean);
      this.appendEvents(sessionId, compacted, { persist: true, updateSummary: false });
      const summary = this.sessions.get(sessionId);
      if (summary) {
        summary.lastSeq = Math.max(Number(summary.lastSeq ?? -1), rawLast);
        for (const event of compacted) {
          summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), Number(event.time ?? 0));
          if (event.type === 'session/title' && typeof event.data?.title === 'string') summary.title = event.data.title;
          const preview = previewFromEvent(event);
          if (preview) summary.preview = preview;
        }
        this.historySynced.set(sessionId, Math.max(this.historySynced.get(sessionId) ?? -1, rawLast));
        this.historyState.set(sessionId, { status: 'ready', error: '', lastSeq: rawLast, updatedAt: now() });
        this.emitUi({ type: 'session.upsert', session: summary });
        this.schedulePersist();
      }
      return { raw, compacted, lastSeq: rawLast };
    })();
    this.localReads.set(sessionId, promise);
    try {
      return await promise;
    } finally {
      const timer = setTimeout(() => {
        if (this.localReads.get(sessionId) === promise) this.localReads.delete(sessionId);
      }, 2500);
      try { timer.unref?.(); } catch { /* ignore */ }
    }
  }

  async ensureLocalHistory(sessionId) {
    const summary = this.sessions.get(sessionId);
    if (!summary) return;
    if (summary.hostId !== this.instanceId) return;
    const rec = this.loadEvents(sessionId);
    const synced = this.historySynced.get(sessionId);
    if (rec.list.length === 0 || synced === undefined || synced < Number(summary.lastSeq ?? -1)) {
      try { await this.readAllEvents(sessionId); } catch (error) {
        this.log('warn', `read history ${sessionId}: ${statusOfError(error)}`);
      }
    }
  }

  requestHistory(sessionId, haveSeq, timeoutMs = undefined) {
    const existingReqId = this.historyBySession.get(sessionId);
    if (existingReqId) {
      const pending = this.historyRequests.get(existingReqId);
      if (pending) return pending.promise;
      this.historyBySession.delete(sessionId);
    }
    const reqId = randomUUID();
    const socket = this.primarySocket();
    const timeout = Math.max(3000, Number(timeoutMs || this.config.historyRequestTimeoutMs) || 25000);
    let resolvePromise;
    let rejectPromise;
    const promise = new Promise((resolve, reject) => {
      resolvePromise = resolve;
      rejectPromise = reject;
    });
    const pending = {
      reqId,
      sessionId,
      haveSeq: Number(haveSeq ?? -1),
      socket,
      promise,
      resolve: resolvePromise,
      reject: rejectPromise,
      timer: undefined,
    };
    pending.timer = setTimeout(() => {
      this.failHistoryRequest(reqId, '读取对端会话历史超时，稍后自动重试');
    }, timeout);
    try { pending.timer.unref?.(); } catch { /* ignore */ }
    this.historyRequests.set(reqId, pending);
    this.historyBySession.set(sessionId, reqId);
    this.historyState.set(sessionId, { status: 'loading', error: '', haveSeq: pending.haveSeq, updatedAt: now() });
    this.emitUi({ type: 'history', history: this.getHistoryCounts(), sessionId, status: 'loading' });
    this.stats.historyRequests += 1;
    if (!socket || !this.sendTo(socket, { type: 'history.request', reqId, sessionId, haveSeq: pending.haveSeq })) {
      this.failHistoryRequest(reqId, '对端未连接，无法读取会话历史');
    }
    return promise;
  }

  cleanupHistoryRequest(reqId) {
    const pending = this.historyRequests.get(reqId);
    if (!pending) return undefined;
    clearTimeout(pending.timer);
    this.historyRequests.delete(reqId);
    if (this.historyBySession.get(pending.sessionId) === reqId) this.historyBySession.delete(pending.sessionId);
    return pending;
  }

  failHistoryRequest(reqId, error) {
    const pending = this.cleanupHistoryRequest(reqId);
    if (!pending) return;
    this.historyState.set(pending.sessionId, { status: 'error', error: String(error || '历史同步失败'), updatedAt: now() });
    this.emitUi({ type: 'history', history: this.getHistoryCounts(), sessionId: pending.sessionId, status: 'error', error: String(error || '') });
    pending.reject(new Error(String(error || 'history request failed')));
  }

  handleHistoryChunk(frame) {
    const reqId = frame?.reqId;
    if (typeof reqId !== 'string') return;
    const pending = this.historyRequests.get(reqId);
    if (!pending) return;
    const sessionId = pending.sessionId;
    const incoming = Array.isArray(frame.events) ? frame.events : [];
    const compacted = incoming.map(compactEvent).filter(Boolean);
    const fresh = this.appendEvents(sessionId, compacted, { persist: true, updateSummary: false });
    if (fresh.length > 0) this.requestMissingAttachments(fresh);
    const summary = this.sessions.get(sessionId);
    const lastSeq = Math.max(Number(frame.lastSeq ?? -1), ...compacted.map((event) => Number(event.seq) || -1), Number(summary?.lastSeq ?? -1));
    if (summary) {
      summary.lastSeq = Math.max(Number(summary.lastSeq ?? -1), lastSeq);
      for (const event of fresh) {
        summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), Number(event.time ?? 0));
        if (event.type === 'session/title' && typeof event.data?.title === 'string') summary.title = event.data.title;
        const preview = previewFromEvent(event);
        if (preview) summary.preview = preview;
      }
      if (frame.done) {
        this.historySynced.set(sessionId, Math.max(this.historySynced.get(sessionId) ?? -1, lastSeq));
        summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), now());
      }
      this.emitUi({ type: 'session.upsert', session: summary });
    }
    this.schedulePersist();
    if (frame.done) {
      this.cleanupHistoryRequest(reqId);
      this.historyState.set(sessionId, { status: 'ready', error: '', lastSeq, updatedAt: now() });
      this.emitUi({ type: 'history', history: this.getHistoryCounts(), sessionId, status: 'ready' });
      if (fresh.length > 0) this.emitUi({ type: 'session.history', sessionId, count: fresh.length });
      this.scheduleMaterializeRemoteSession(sessionId);
      pending.resolve({ lastSeq });
    } else {
      this.historyState.set(sessionId, { status: 'loading', error: '', haveSeq: this.eventsLastSeq(sessionId), lastSeq, updatedAt: now() });
      this.emitUi({ type: 'history', history: this.getHistoryCounts(), sessionId, status: 'loading' });
      if (fresh.length > 0) {
        this.emitUi({ type: 'session.history', sessionId, count: fresh.length });
        if (summary?.running) this.scheduleMaterializeRemoteSession(sessionId);
      }
    }
  }

  async handleHistoryRequest(frame, ws) {
    const reqId = frame?.reqId;
    const sessionId = frame?.sessionId;
    if (typeof reqId !== 'string' || typeof sessionId !== 'string') return;
    const reply = (payload) => {
      if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, payload);
      else this.sendFrame(payload);
    };
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) {
      reply({ type: 'history.error', reqId, sessionId, error: '该会话不属于本机' });
      return;
    }
    try {
      const { compacted, lastSeq } = await this.readAllEvents(sessionId);
      const haveSeq = Number(frame.haveSeq ?? -1);
      const events = compacted.filter((event) => event.seq > haveSeq);
      let chunk = [];
      let bytes = 0;
      const flush = (done) => {
        reply({ type: 'history.chunk', reqId, sessionId, events: chunk, lastSeq, done, total: events.length });
        chunk = [];
        bytes = 0;
      };
      for (const event of events) {
        const size = frameBytes(event);
        if (chunk.length > 0 && (bytes + size > HISTORY_CHUNK_TARGET_BYTES || chunk.length >= HISTORY_CHUNK_EVENTS)) flush(false);
        chunk.push(event);
        bytes += size;
      }
      flush(true);
    } catch (error) {
      reply({ type: 'history.error', reqId, sessionId, error: statusOfError(error) });
    }
  }

  requestMissingHistories() {
    if (this.disposed || !this.link.online) return;
    const candidates = [];
    for (const summary of this.sessions.values()) {
      if (summary.hostId === this.instanceId) continue;
      if (this.historyBySession.has(summary.id)) continue;
      const synced = this.historySynced.get(summary.id);
      const lastSeq = Number(summary.lastSeq ?? -1);
      if (synced === undefined || synced < lastSeq || (lastSeq < 0 && synced === undefined)) candidates.push(summary.id);
    }
    if (candidates.length === 0) return;
    if (!Array.isArray(this.historyQueue)) this.historyQueue = [];
    for (const id of candidates) {
      if (!this.historyQueue.includes(id)) this.historyQueue.push(id);
    }
    if (this.historyQueueRunning) return;
    this.historyQueueRunning = true;
    void (async () => {
      try {
        while (!this.disposed && this.historyQueue.length > 0) {
          if (!this.link.online) break;
          const id = this.historyQueue.shift();
          const summary = this.sessions.get(id);
          if (!summary) continue;
          if (this.historyBySession.has(id)) continue;
          try {
            await this.requestHistory(id, this.eventsLastSeq(id), this.config.historyRequestTimeoutMs);
          } catch (error) {
            this.log('warn', `history ${id}: ${statusOfError(error)}`);
          }
        }
      } finally {
        this.historyQueueRunning = false;
      }
    })();
  }

  getHistoryCounts() {
    const remote = [...this.sessions.values()].filter((summary) => summary.hostId !== this.instanceId);
    let pending = 0;
    let error = 0;
    for (const summary of remote) {
      const synced = this.historySynced.get(summary.id);
      if (synced === undefined || synced < Number(summary.lastSeq ?? -1)) pending += 1;
      if (this.historyState.get(summary.id)?.status === 'error') error += 1;
    }
    const local = [...this.sessions.values()].filter((summary) => summary.hostId === this.instanceId);
    return {
      pending,
      ready: remote.length - pending,
      remoteTotal: remote.length,
      localTotal: local.length,
      localCached: local.filter((summary) => this.historySynced.has(summary.id)).length,
      error,
    };
  }

  // ---------------------------------------------------------------------------
  // Memory sync
  // ---------------------------------------------------------------------------

  loadMemoryIndexFromDisk() {
    const walk = (dir, prefix = '') => {
      let entries;
      try { entries = readdirSync(dir, { withFileTypes: true }); } catch { return; }
      for (const entry of entries) {
        if (entry.name.startsWith('.')) continue;
        const full = join(dir, entry.name);
        const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
        let isDir = entry.isDirectory();
        let isFile = entry.isFile();
        if (entry.isSymbolicLink()) {
          try { const st = statSync(full); isDir = st.isDirectory(); isFile = st.isFile(); } catch { continue; }
        }
        if (isDir) walk(full, rel);
        else if (isFile) {
          try {
            const content = readFileSync(full, 'utf8');
            const hostId = rel.startsWith('hosts/') ? rel.split('/')[1] || 'unknown' : 'shared';
            this.memoryIndex.set(rel, {
              path: rel,
              hostId,
              shared: rel.startsWith('shared/'),
              size: Buffer.byteLength(content, 'utf8'),
              updatedAt: Math.round(statSync(full).mtimeMs),
              hash: sha256(content),
            });
          } catch { /* skip unreadable */ }
        }
      }
    };
    walk(this.memoryDir);
    const starter = join(this.sharedMemoryDir, 'README.md');
    if (!existsSync(starter)) {
      const content = '# 双端共享记忆\n\n这里的内容会在 Windows 本机与 Linux 服务器之间实时同步，并注入两端会话的运行时上下文。\n\n- 通过「同步中心 → 记忆」新增共享记忆。\n- 主机专属记忆自动保存在 `hosts/<主机>/` 下，不会覆盖对方原生记忆。\n- 路径与命令请按当前主机平台调整。\n';
      try {
        writeFileAtomic(starter, content);
        this.memoryIndex.set('shared/README.md', {
          path: 'shared/README.md', hostId: 'shared', shared: true, size: Buffer.byteLength(content), updatedAt: now(), hash: sha256(content),
        });
      } catch { /* ignore */ }
    }
  }

  memorySources() {
    const configured = Array.isArray(this.config.memoryRoots) ? this.config.memoryRoots : [];
    if (configured.length > 0) {
      return configured.map((item) => {
        if (typeof item === 'string') {
          return { path: item, prefix: `hosts/${this.instanceId}/`, single: !existsSync(item) || statSync(item).isFile() };
        }
        if (isObject(item) && typeof item.path === 'string') {
          let single = Boolean(item.single);
          try { single = statSync(item.path).isFile(); } catch { /* keep */ }
          return { path: item.path, prefix: item.prefix || `hosts/${this.instanceId}/${safeName(item.label || basename(item.path))}/`, single };
        }
        return null;
      }).filter(Boolean);
    }
    const sources = [];
    const dshMemory = join(this.dshHome, 'memory');
    if (existsSync(dshMemory)) sources.push({ path: dshMemory, prefix: `hosts/${this.instanceId}/`, single: false });
    const wbRoot = join(homedir(), '.workbuddy');
    const wbMemory = join(wbRoot, 'memory');
    if (existsSync(wbMemory)) sources.push({ path: wbMemory, prefix: `hosts/${this.instanceId}/workbuddy/`, single: false });
    for (const name of ['MEMORY.md', 'USER.md', 'IDENTITY.md', 'SOUL.md']) {
      const file = join(wbRoot, name);
      if (existsSync(file)) sources.push({ path: file, prefix: `hosts/${this.instanceId}/workbuddy-${name}`, single: true });
    }
    return sources;
  }

  async refreshMemorySources() {
    if (this.disposed || this.memoryScanBusy) return;
    this.memoryScanBusy = true;
    let changed = false;
    try {
      const maxFile = Number(this.config.maxMemoryFileBytes) || 512 * 1024;
      const maxTotal = Number(this.config.maxMemoryTotalBytes) || 8 * 1024 * 1024;
      let total = 0;
      for (const source of this.memorySources()) {
        if (!existsSync(source.path)) continue;
        const files = source.single ? [source.path] : listFilesRecursive(source.path, { maxFiles: 400 });
        for (const file of files) {
          if (!isTextPath(file, { memory: true })) continue;
          if (/\.bak|\.backup/i.test(file)) continue;
          let st;
          try { st = statSync(file); } catch { continue; }
          if (!st.isFile() || st.size > maxFile || total + st.size > maxTotal) continue;
          const rel = source.single
            ? source.prefix
            : `${source.prefix.replace(/\/+$/, '')}/${toPosix(relative(source.path, file))}`;
          const safeRel = sanitizeRelPath(rel);
          if (!safeRel) continue;
          const statSig = `${st.size}:${Math.round(st.mtimeMs)}`;
          const cachedMem = this.memoryStatCache.get(file);
          const existing = this.memoryIndex.get(safeRel);
          if (cachedMem && cachedMem.sig === statSig && existing && existing.hash === cachedMem.hash && existsSync(join(this.memoryDir, safeRel))) {
            total += st.size;
            continue;
          }
          let content;
          try { content = readFileSync(file, 'utf8'); } catch { continue; }
          const hash = sha256(content);
          this.memoryStatCache.set(file, { sig: statSig, hash });
          total += st.size;
          if (existing && existing.hash === hash && existsSync(join(this.memoryDir, safeRel))) continue;
          const full = join(this.memoryDir, safeRel);
          if (!isPathInside(this.memoryDir, full)) continue;
          writeFileAtomic(full, content);
          const entry = {
            path: safeRel,
            hostId: this.instanceId,
            shared: false,
            size: Buffer.byteLength(content, 'utf8'),
            updatedAt: Math.round(st.mtimeMs),
            hash,
          };
          this.memoryIndex.set(safeRel, entry);
          changed = true;
          if (this.link.online) {
            this.sendFrame({ type: 'memory.put', ...entry, content });
            this.memorySent.set(safeRel, hash);
          }
        }
      }
      // Shared memory is edited in our store; watch it and broadcast local edits.
      const sharedFiles = listFilesRecursive(this.sharedMemoryDir, { maxFiles: 200 });
      const seenShared = new Set();
      for (const file of sharedFiles) {
        if (!isTextPath(file, { memory: true })) continue;
        const rel = `shared/${toPosix(relative(this.sharedMemoryDir, file))}`;
        const safeRel = sanitizeRelPath(rel);
        if (!safeRel) continue;
        seenShared.add(safeRel);
        let st;
        try { st = statSync(file); } catch { continue; }
        const statSig = `${st.size}:${Math.round(st.mtimeMs)}`;
        const cachedShared = this.memoryStatCache.get(file);
        const existing = this.memoryIndex.get(safeRel);
        if (cachedShared && cachedShared.sig === statSig && existing && existing.hash === cachedShared.hash) continue;
        let content;
        try { content = readFileSync(file, 'utf8'); } catch { continue; }
        const hash = sha256(content);
        this.memoryStatCache.set(file, { sig: statSig, hash });
        if (existing && existing.hash === hash) continue;
        const entry = {
          path: safeRel, hostId: 'shared', shared: true, size: Buffer.byteLength(content, 'utf8'),
          updatedAt: Math.round(st.mtimeMs), hash,
        };
        this.memoryIndex.set(safeRel, entry);
        changed = true;
        if (this.link.online && this.memorySent.get(safeRel) !== hash) {
          this.sendFrame({ type: 'memory.put', ...entry, content });
          this.memorySent.set(safeRel, hash);
        }
      }
      for (const [rel, entry] of [...this.memoryIndex]) {
        if (entry.shared && !seenShared.has(rel)) {
          this.memoryIndex.delete(rel);
          changed = true;
          if (this.link.online) this.sendFrame({ type: 'memory.remove', path: rel });
        }
      }
    } finally {
      this.memoryScanBusy = false;
      void this.scanGlobalInstructions({ broadcast: true }).catch(() => {});
      if (changed) {
        this.buildMemoryPrompt();
        this.emitSnapshotDebounced();
        this.schedulePersist();
      }
    }
  }

  stablePeerIdentity() {
    const remotes = this.publicNodesList().filter((n) => !n.isSelf);
    if (remotes.length === 1) {
      const r = remotes[0];
      return { label: r.displayName || r.instanceId, platform: r.platformLabel || r.instanceId, profileLabel: r.hostProfile?.profileLabel || r.platformLabel || r.instanceId };
    }
    if (remotes.length > 1) {
      return {
        label: `${remotes.length} 个远程节点（${remotes.map((r) => r.displayName || r.instanceId).join('、')}）`,
        platform: '多端',
        profileLabel: '多端混合环境',
      };
    }
    return { label: '尚未接入其他节点', platform: '未知', profileLabel: '未接入' };
  }

  hasRunningLocalSession() {
    for (const s of this.sessions.values()) {
      if (s && s.hostId === this.instanceId && s.running) return true;
    }
    return false;
  }

  flushPendingMemoryPrompt() {
    if (this.pendingMemoryPromptText === null) return;
    if (this.hasRunningLocalSession() && now() - (this.lastMemoryPromptUpdateAt || 0) < 300000) return;
    this.memoryPromptText = this.pendingMemoryPromptText;
    this.pendingMemoryPromptText = null;
    this.lastMemoryPromptUpdateAt = now();
  }

  buildMemoryPrompt({ force = false } = {}) {
    const max = Math.max(1000, Number(this.config.memoryPromptMaxChars) || 12000);
    const read = (rel) => readTextIfExists(join(this.memoryDir, rel));
    const overrides = isObject(this.config.memoryOverrides) ? this.config.memoryOverrides : {};
    const allItems = [...this.memoryIndex.values()].map((item) => {
      const content = read(item.path);
      const adaptation = detectMemoryAdaptation(item, content, overrides, this.hostProfile, this.instanceId);
      return { item, content: content.trim(), adaptation };
    });
    const shared = allItems
      .filter((x) => x.item.shared && x.adaptation.injectOnThisHost)
      .sort((a, b) => a.item.path.localeCompare(b.item.path));

    // Prioritize IDENTITY/SOUL/USER/MEMORY/DOMAIN-NOTES and deduplicate identical hashes (prefer local copy)
    const priorityRank = (rel) => {
      const base = rel.split('/').pop() || rel;
      if (/IDENTITY/i.test(base)) return 1;
      if (/SOUL/i.test(base)) return 2;
      if (/USER/i.test(base)) return 3;
      if (/MEMORY\.md$/i.test(base)) return 4;
      if (/DOMAIN-NOTES/i.test(base)) return 5;
      if (/_memory\.md$/i.test(base)) return 6;
      return 7;
    };
    const seenHashes = new Set();
    const adaptableCandidates = allItems
      .filter((x) => !x.item.shared && x.adaptation.crossPlatform && x.adaptation.injectOnThisHost && x.content)
      .sort((a, b) => {
        const aLocal = a.item.hostId === this.instanceId ? 0 : 1;
        const bLocal = b.item.hostId === this.instanceId ? 0 : 1;
        const pr = priorityRank(a.item.path) - priorityRank(b.item.path);
        if (pr !== 0) return pr;
        if (aLocal !== bLocal) return aLocal - bLocal;
        return a.item.path.localeCompare(b.item.path);
      });
    const adaptable = [];
    for (const entry of adaptableCandidates) {
      if (entry.item.hash && seenHashes.has(entry.item.hash)) continue;
      if (entry.item.hash) seenHashes.add(entry.item.hash);
      adaptable.push(entry);
    }

    const localOnly = allItems
      .filter((x) => !x.item.shared && !x.adaptation.crossPlatform && x.adaptation.injectOnThisHost && x.content)
      .sort((a, b) => a.item.path.localeCompare(b.item.path));

    const peerMeta = this.stablePeerIdentity();
    const parts = [];
    parts.push('## DSH 双端同步记忆');
    parts.push(`当前主机：${this.displayName}（${this.hostProfile.profileLabel}）；对端：${peerMeta.label}（${peerMeta.profileLabel}）。`);
    parts.push('以下内容在两端同步。全平台自适应记忆已按当前主机生效；涉及路径、服务名和命令时，必须以当前主机为准，不要直接执行对端平台的命令。');
    if (shared.length > 0) {
      parts.push('\n### 共享记忆');
      for (const entry of shared) {
        if (entry.content) parts.push(`\n<!-- ${entry.item.path} -->\n${truncateCodePoints(entry.content, 3500)}`);
      }
    }
    if (adaptable.length > 0) {
      parts.push('\n### 全平台自适应记忆');
      for (const entry of adaptable) {
        parts.push(`\n<!-- ${entry.item.path} -->\n${truncateCodePoints(entry.content, 2200)}`);
      }
    }
    if (localOnly.length > 0) {
      parts.push('\n### 本机参考记忆');
      for (const entry of localOnly) {
        parts.push(`\n<!-- ${entry.item.path} -->\n${truncateCodePoints(entry.content, 1400)}`);
      }
    }
    const sortedIndex = [...this.memoryIndex.values()]
      .sort((a, b) => (a.shared === b.shared ? a.path.localeCompare(b.path) : a.shared ? -1 : 1));
    const index = sortedIndex.map((item) => `${item.shared ? '共享' : item.hostId} ${item.path}`).join('；');
    parts.push(`\n完整文件目录：${this.memoryDir}；索引：${truncateCodePoints(index, 1400)}`);
    const nextText = truncateCodePoints(parts.join('\n'), max);
    const ts = now();
    if (!this.memoryPromptText || (force && !this.hasRunningLocalSession())) {
      this.memoryPromptText = nextText;
      this.pendingMemoryPromptText = null;
      this.lastMemoryPromptUpdateAt = ts;
      return;
    }
    if (nextText === this.memoryPromptText) {
      this.pendingMemoryPromptText = null;
      return;
    }
    const elapsed = ts - (this.lastMemoryPromptUpdateAt || 0);
    if (this.hasRunningLocalSession() && elapsed < 300000) {
      // Freeze system prompt prefix during active AI turns to preserve KV cache.
      this.pendingMemoryPromptText = nextText;
      return;
    }
    if (!force && elapsed < 60000) {
      this.pendingMemoryPromptText = nextText;
      return;
    }
    this.memoryPromptText = nextText;
    this.pendingMemoryPromptText = null;
    this.lastMemoryPromptUpdateAt = ts;
  }

  applyMemoryOverrideLocal(rawPath, rawMode, { broadcast = true } = {}) {
    const clean = sanitizeRelPath(rawPath);
    if (!clean) throw new Error('无效的记忆路径');
    const mode = ['auto', 'all', 'local-only', 'off'].includes(rawMode) ? rawMode : 'auto';
    if (!isObject(this.config.memoryOverrides)) this.config.memoryOverrides = {};
    if (mode === 'auto') delete this.config.memoryOverrides[clean];
    else this.config.memoryOverrides[clean] = mode;
    const diskCfg = readJsonFile(this.configFile, {});
    diskCfg.memoryOverrides = { ...this.config.memoryOverrides };
    writeJsonAtomic(this.configFile, diskCfg);
    this.buildMemoryPrompt({ force: true });
    this.schedulePersist();
    this.emitSnapshotDebounced();
    if (broadcast && this.link.online) {
      this.sendFrame({ type: 'memory.override', path: clean, mode, updatedAt: now() });
    }
    return { path: clean, mode };
  }

  sendMemoryPut(path, ws) {
    const item = this.memoryIndex.get(path);
    if (!item) return;
    let content;
    try { content = readFileSync(join(this.memoryDir, item.path), 'utf8'); } catch { return; }
    const frame = { type: 'memory.put', path: item.path, hostId: item.hostId, shared: item.shared, size: item.size, updatedAt: item.updatedAt, hash: item.hash, content };
    this.memorySent.set(item.path, item.hash);
    if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, frame);
    else this.sendFrame(frame);
  }

  async handleMemoryRequest(frame, ws) {
    const paths = Array.isArray(frame?.paths) ? frame.paths : [];
    for (const path of paths) {
      const item = this.memoryIndex.get(path);
      if (!item) continue;
      if (!item.shared && item.hostId !== this.instanceId) continue;
      this.sendMemoryPut(path, ws);
    }
  }

  async handleMemoryPut(frame, ws) {
    const rel = sanitizeRelPath(frame?.path);
    if (!rel || typeof frame?.content !== 'string') return;
    const hostId = rel.startsWith('hosts/') ? rel.split('/')[1] || '' : 'shared';
    const shared = rel.startsWith('shared/');
    if (!shared && hostId !== this.peerInstanceId) return;
    const content = frame.content;
    const hash = sha256(content);
    const existing = this.memoryIndex.get(rel);
    if (existing && existing.hash === hash) return;
    const incoming = {
      path: rel,
      hostId: shared ? 'shared' : hostId,
      shared,
      size: Buffer.byteLength(content, 'utf8'),
      updatedAt: Number(frame.updatedAt ?? now()),
      hash,
    };
    if (shared && existing && this.compareVersion(existing, incoming) > 0) {
      if (this.memorySent.get(rel) !== existing.hash) this.sendMemoryPut(rel, ws);
      return;
    }
    if (shared && existing && existing.hash !== hash) {
      const conflictName = `shared/.conflicts/${safeName(rel.replace(/^shared\//, '').replace(/\.[^.]+$/, ''))}-${existing.hash.slice(0, 8)}-${now()}.md`;
      try { writeFileAtomic(join(this.memoryDir, conflictName), readTextIfExists(join(this.memoryDir, rel))); } catch { /* ignore */ }
    }
    const full = join(this.memoryDir, rel);
    if (!isPathInside(this.memoryDir, full)) return;
    writeFileAtomic(full, content);
    this.memoryIndex.set(rel, incoming);
    this.memorySent.set(rel, hash);
    this.buildMemoryPrompt();
    this.emitSnapshotDebounced();
    this.schedulePersist();
  }

  removeMemoryFile(rel) {
    if (!rel || !rel.startsWith('shared/')) return false;
    try { unlinkSync(join(this.memoryDir, rel)); } catch { /* ignore */ }
    this.memoryIndex.delete(rel);
    this.memorySent.delete(rel);
    this.buildMemoryPrompt({ force: true });
    return true;
  }

  async addSharedMemory(title, content) {
    const cleanTitle = String(title || '').trim() || '共享记忆';
    const cleanContent = String(content || '').trim();
    if (!cleanContent) throw new Error('共享记忆内容不能为空');
    const stamp = new Date().toISOString().slice(0, 10);
    let rel = `shared/${stamp}-${safeName(cleanTitle, 'memory')}.md`;
    if (existsSync(join(this.memoryDir, rel))) rel = `shared/${stamp}-${safeName(cleanTitle, 'memory')}-${Math.random().toString(36).slice(2, 6)}.md`;
    const text = `# ${cleanTitle}\n\n${cleanContent}\n`;
    const full = join(this.memoryDir, rel);
    writeFileAtomic(full, text);
    const entry = {
      path: rel, hostId: 'shared', shared: true, size: Buffer.byteLength(text, 'utf8'), updatedAt: now(), hash: sha256(text),
    };
    this.memoryIndex.set(rel, entry);
    this.memorySent.set(rel, entry.hash);
    this.buildMemoryPrompt({ force: true });
    if (this.link.online) this.sendFrame({ type: 'memory.put', ...entry, content: text });
    this.emitSnapshotDebounced();
    this.schedulePersist();
    return rel;
  }

  // ---------------------------------------------------------------------------
  // Skill sync
  // ---------------------------------------------------------------------------

  resolveSkillRoots() {
    const configured = Array.isArray(this.config.skillRoots) ? this.config.skillRoots : [];
    if (configured.length > 0) {
      return configured.map((item) => typeof item === 'string' ? item : item?.path).filter((p) => typeof p === 'string' && p.length > 0 && existsSync(p));
    }
    const candidates = [
      join(homedir(), '.agents', 'skills'),
      join(this.dshHome, 'skills'),
      join(homedir(), '.workbuddy', 'skills'),
    ];
    for (const candidate of candidates) {
      if (existsSync(candidate)) return [candidate];
    }
    return [];
  }

  loadSkillsFromDisk() {
    let entries = [];
    try { entries = readdirSync(this.skillsDir, { withFileTypes: true }); } catch { return; }
    for (const entry of entries) {
      if (!entry.isDirectory()) continue;
      const metaFile = join(this.skillsDir, entry.name, '.dsh-sync.json');
      const meta = readJsonFile(metaFile, undefined);
      if (isObject(meta) && typeof meta.name === 'string' && Array.isArray(meta.files)) {
        this.skills.set(meta.name, meta);
      }
    }
  }

  /**
   * Skill names that already load from a root other than $DSH_HOME/skills.
   * Writing a copy of these into $DSH_HOME/skills would shadow the user's
   * native skill (rank 400 beats the .agents rank 500) and rewrite its text,
   * so local-native names are never materialized into the target directory.
   */
  distinctNativeSkillNames() {
    if (this.nativeSkillCache && now() - this.nativeSkillCache.at < 60000) return this.nativeSkillCache.names;
    const names = new Set();
    const target = normalizeFsPath(this.skillTargetDir);
    for (const root of this.resolveSkillRoots()) {
      if (normalizeFsPath(root) === target) continue;
      let entries = [];
      try { entries = readdirSync(root, { withFileTypes: true }); } catch { continue; }
      for (const entry of entries) {
        if (entry.name.startsWith('.')) continue;
        const full = join(root, entry.name);
        let st;
        try { st = statSync(full); } catch { continue; }
        if (!st.isDirectory()) continue;
        const skillFile = join(full, 'SKILL.md');
        if (!existsSync(skillFile)) continue;
        try {
          const raw = readFileSync(skillFile, 'utf8');
          const fm = parseFrontmatter(raw);
          names.add(safeName(fm.data.name || entry.name, entry.name));
        } catch { /* skip */ }
      }
      if (existsSync(join(root, '.shared'))) names.add('.shared');
    }
    this.nativeSkillCache = { at: now(), names };
    return names;
  }

  hasDistinctNativeSkill(name) {
    return this.distinctNativeSkillNames().has(name);
  }

  /**
   * Re-apply the operator's platform override list to every known skill,
   * independent of the content hash. Classification is metadata, not file
   * content, so it must converge even when the skill body never changes.
   */
  refreshSkillPlatforms() {
    const overrides = this.config.platformOverrides || {};
    let changed = 0;
    for (const skill of this.skills.values()) {
      if (skill.name === '.shared') continue;
      const override = overrides[skill.name];
      if (!Array.isArray(override) || override.length === 0) continue;
      if ((skill.platforms || []).join(',') === override.join(',')) continue;
      skill.platforms = [...override];
      try { writeJsonAtomic(join(this.skillsDir, skill.name, '.dsh-sync.json'), skill); } catch { /* ignore */ }
      if (skill.sourceHost !== this.instanceId && !platformMatches(skill.platforms, process.platform)) {
        const targetDir = join(this.skillTargetDir, skill.name);
        if (isPathInside(this.skillTargetDir, targetDir) && existsSync(targetDir)) {
          try { rmSync(targetDir, { recursive: true, force: true }); } catch { /* ignore */ }
        }
      }
      changed += 1;
      if (this.link.online && this.skillSent.get(skill.name) !== skill.hash) this.sendSkillMeta(skill.name);
    }
    return changed;
  }

  rewriteSkillPaths(text, targetRoot) {
    let out = String(text);
    const posixTarget = toPosix(targetRoot);
    const winTarget = targetRoot.replace(/\//g, '\\');
    const localHome = homedir();
    const pairs = [
      [join(localHome, '.workbuddy', 'skills'), winTarget],
      [toPosix(join(localHome, '.workbuddy', 'skills')), posixTarget],
      [join(localHome, '.agents', 'skills'), winTarget],
      [toPosix(join(localHome, '.agents', 'skills')), posixTarget],
      [join(localHome, '.dsh', 'skills'), winTarget],
      [toPosix(join(localHome, '.dsh', 'skills')), posixTarget],
      ['/root/.dsh/skills', posixTarget],
      ['~/.workbuddy/skills', posixTarget],
      ['~/.agents/skills', posixTarget],
      ['~/.dsh/skills', posixTarget],
    ];
    for (const node of this.nodes.values()) {
      if (node?.dshHome) {
        pairs.push([`${toPosix(node.dshHome).replace(/\/+$/, '')}/skills`, posixTarget]);
        pairs.push([`${node.dshHome.replace(/[\\/]+$/, '')}\\skills`, winTarget]);
      }
      if (node?.homeDir) {
        pairs.push([`${toPosix(node.homeDir).replace(/\/+$/, '')}/.workbuddy/skills`, posixTarget]);
        pairs.push([`${toPosix(node.homeDir).replace(/\/+$/, '')}/.agents/skills`, posixTarget]);
        pairs.push([`${toPosix(node.homeDir).replace(/\/+$/, '')}/.dsh/skills`, posixTarget]);
      }
    }
    for (const [from, to] of pairs) {
      if (!from || from === to) continue;
      out = out.split(from).join(to);
    }
    return out;
  }

  collectSkillFiles(dir, { shared = false } = {}) {
    const maxFile = Number(this.config.maxSkillBytes) || 2 * 1024 * 1024;
    const maxFiles = Number(this.config.maxSkillFiles) || 160;
    const files = [];
    let total = 0;
    for (const file of listFilesRecursive(dir, { maxFiles, skipHidden: false })) {
      if (!isTextPath(file)) continue;
      let st;
      try { st = statSync(file); } catch { continue; }
      if (!st.isFile() || st.size > maxFile) continue;
      if (total + st.size > maxFile) continue;
      let content;
      try { content = readFileSync(file, 'utf8'); } catch { continue; }
      const rel = toPosix(relative(dir, file));
      if (!rel || rel.includes('..')) continue;
      files.push({ path: rel, content });
      total += st.size;
    }
    files.sort((a, b) => a.path.localeCompare(b.path));
    return files;
  }

  hashSkillFiles(files) {
    const hash = createHash('sha256');
    for (const file of files) {
      hash.update(file.path);
      hash.update('\0');
      hash.update(file.content);
      hash.update('\0');
    }
    return hash.digest('hex');
  }

  quickDirSig(dir, { maxDepth = 4 } = {}) {
    let count = 0;
    let totalSize = 0;
    let maxMtime = 0;
    const walk = (cur, depth) => {
      if (depth > maxDepth) return;
      let entries;
      try { entries = readdirSync(cur, { withFileTypes: true }); } catch { return; }
      for (const e of entries) {
        if (e.name.startsWith('.') && depth > 0) continue;
        if (e.name === 'node_modules' || e.name === '__pycache__') continue;
        const p = join(cur, e.name);
        if (e.isDirectory()) walk(p, depth + 1);
        else if (e.isFile()) {
          try {
            const st = statSync(p);
            count += 1;
            totalSize += st.size;
            const mt = Math.round(st.mtimeMs || 0);
            if (mt > maxMtime) maxMtime = mt;
          } catch { /* ignore */ }
        }
      }
    };
    walk(dir, 0);
    return `${count}:${totalSize}:${maxMtime}`;
  }

  async refreshSkills({ broadcast = true, writeTarget = true } = {}) {
    if (this.disposed || this.skillScanBusy) return;
    this.skillScanBusy = true;
    let changed = false;
    try {
      const roots = this.resolveSkillRoots();
      const mixedRoot = roots.some((root) => normalizeFsPath(root) === normalizeFsPath(this.skillTargetDir));
      const maxSkills = Number(this.config.maxSkills) || 100;
      let totalBytes = 0;
      const maxTotal = Number(this.config.skillSyncTotalBytes) || 9 * 1024 * 1024;
      const seenNames = new Set();
      for (const root of roots) {
        let entries = [];
        try { entries = readdirSync(root, { withFileTypes: true }); } catch { continue; }
        for (const entry of entries) {
          if (entry.name.startsWith('.') || entry.name === 'node_modules') continue;
          const full = join(root, entry.name);
          let st;
          try { st = statSync(full); } catch { continue; }
          if (!st.isDirectory()) continue;
          const skillFile = join(full, 'SKILL.md');
          if (!existsSync(skillFile)) continue;
          const dirSig = this.quickDirSig(full);
          const cachedSig = this.skillDirSigCache.get(full);
          if (!writeTarget && cachedSig && cachedSig.sig === dirSig && this.skills.has(cachedSig.name)) {
            const ex = this.skills.get(cachedSig.name);
            seenNames.add(cachedSig.name);
            totalBytes += Number(ex?.size || 0);
            continue;
          }
          let raw;
          try { raw = readFileSync(skillFile, 'utf8'); } catch { continue; }
          const fm = parseFrontmatter(raw);
          const name = safeName(fm.data.name || entry.name, entry.name);
          if (!name || name === '.shared' || seenNames.has(name)) continue;
          seenNames.add(name);
          const files = this.collectSkillFiles(full);
          if (files.length === 0 || !files.some((file) => file.path === 'SKILL.md')) continue;
          const size = files.reduce((sum, file) => sum + Buffer.byteLength(file.content, 'utf8'), 0);
          if (size > (Number(this.config.maxSkillBytes) || 2 * 1024 * 1024) || totalBytes + size > maxTotal || this.skills.size > maxSkills) continue;
          totalBytes += size;
          this.skillDirSigCache.set(full, { sig: dirSig, name });
          const hash = this.hashSkillFiles(files);
          const updatedAt = Math.max(mtimeMs(skillFile), ...files.map((file) => mtimeMs(join(full, file.path))));
          const description = skillDescription(raw, name);
          const platforms = detectPlatforms(raw, name, this.config.platformOverrides || {});
          const existing = this.skills.get(name);
          if (existing && existing.hash === hash) {
            const desired = platforms.join(',');
            if ((existing.platforms || []).join(',') !== desired) {
              // Platform classification may come from the operator's override list;
              // refresh it even when the file content is unchanged.
              existing.platforms = platforms;
              writeJsonAtomic(join(this.skillsDir, name, '.dsh-sync.json'), existing);
              changed = true;
              if (broadcast && this.link.online) this.sendSkillMeta(name);
            }
            if (!mixedRoot && existing.sourceHost !== this.instanceId) {
              existing.sourceHost = this.instanceId;
              existing.nativePath = full;
              existing.updatedAt = Math.round(updatedAt);
              writeJsonAtomic(join(this.skillsDir, name, '.dsh-sync.json'), existing);
              changed = true;
            }
            if (writeTarget && existing.sourceHost !== this.instanceId) await this.writeSkillTarget(name, existing, files);
            continue;
          }
          if (mixedRoot && existing && existing.sourceHost !== this.instanceId) {
            // The mixed native root also holds our rewritten peer copy; never
            // re-import it as a local skill.
            continue;
          }
          if (existing && existing.sourceHost !== this.instanceId && this.compareVersion(existing, { updatedAt, hash }) > 0) {
            continue;
          }
          const meta = {
            name, description, platforms, hash, updatedAt: Math.round(updatedAt), sourceHost: this.instanceId,
            kind: 'skill', files: files.map((file) => file.path), size, nativePath: full,
          };
          this.writeSkillStore(name, files, meta);
          this.skills.set(name, meta);
          // A host's own active skills already load from its native root. Only
          // peer-origin skills are materialized into $DSH_HOME/skills, which
          // avoids shadowing local native skills and rewriting their paths.
          if (writeTarget && meta.sourceHost !== this.instanceId) await this.writeSkillTarget(name, meta, files);
          changed = true;
          if (broadcast && this.link.online) this.sendSkillPut(name);
        }
        // The shared asset directory is not a skill; sync it to <DSH_HOME>/skills/.shared.
        const sharedDir = join(root, '.shared');
        if (existsSync(sharedDir)) {
          const sharedSig = this.quickDirSig(sharedDir);
          const cachedSharedSig = this.skillDirSigCache.get(sharedDir);
          if (!writeTarget && cachedSharedSig && cachedSharedSig.sig === sharedSig && this.skills.has('.shared')) {
            continue;
          }
          const files = this.collectSkillFiles(sharedDir, { shared: true });
          this.skillDirSigCache.set(sharedDir, { sig: sharedSig, name: '.shared' });
          if (files.length > 0) {
            const hash = this.hashSkillFiles(files);
            const existing = this.skills.get('.shared');
            if (!existing || existing.hash !== hash) {
              if (mixedRoot && existing && existing.sourceHost !== this.instanceId) {
                // The target .shared is our rewritten peer copy, not a native edit.
                continue;
              }
              const updatedAt = Math.round(Math.max(...files.map((file) => mtimeMs(join(sharedDir, file.path))), mtimeMs(sharedDir)));
              const meta = {
                name: '.shared', description: 'Shared skill assets', platforms: ['*'], hash, updatedAt,
                sourceHost: this.instanceId, kind: 'assets', files: files.map((file) => file.path), size: files.reduce((sum, file) => sum + Buffer.byteLength(file.content, 'utf8'), 0), nativePath: sharedDir,
              };
              this.writeSkillStore('.shared', files, meta);
              this.skills.set('.shared', meta);
              if (writeTarget && meta.sourceHost !== this.instanceId) await this.writeSkillTarget('.shared', meta, files);
              changed = true;
              if (broadcast && this.link.online) this.sendSkillPut('.shared');
            } else {
              if (!mixedRoot && existing.sourceHost !== this.instanceId) {
                existing.sourceHost = this.instanceId;
                existing.nativePath = sharedDir;
                existing.updatedAt = Math.round(Math.max(...files.map((file) => mtimeMs(join(sharedDir, file.path))), mtimeMs(sharedDir)));
                writeJsonAtomic(join(this.skillsDir, '.shared', '.dsh-sync.json'), existing);
                changed = true;
              }
              if (writeTarget && existing.sourceHost !== this.instanceId) {
                await this.writeSkillTarget('.shared', existing, files);
              }
            }
          }
        }
      }
      if (writeTarget) this.cleanupTargetDuplicates();
      if (this.refreshSkillPlatforms() > 0) changed = true;
    } finally {
      this.skillScanBusy = false;
      if (changed) {
        this.emitSnapshotDebounced();
        this.schedulePersist();
      }
    }
  }

  writeSkillStore(name, files, meta) {
    const dir = join(this.skillsDir, name);
    if (!isPathInside(this.skillsDir, dir)) return;
    try { rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
    ensureDir(dir);
    for (const file of files) {
      const rel = sanitizeRelPath(file.path);
      if (!rel) continue;
      const full = join(dir, rel);
      if (!isPathInside(dir, full)) continue;
      writeFileAtomic(full, file.content);
    }
    writeJsonAtomic(join(dir, '.dsh-sync.json'), meta);
  }

  cleanupTargetDuplicates() {
    const roots = this.resolveSkillRoots();
    if (roots.some((root) => normalizeFsPath(root) === normalizeFsPath(this.skillTargetDir))) return;
    const nativeNames = this.distinctNativeSkillNames();
    const names = new Set(nativeNames);
    for (const skill of this.skills.values()) {
      if (skill.sourceHost === this.instanceId && !nativeNames.has(skill.name)) names.add(skill.name);
    }
    for (const name of names) {
      if (!name || name.includes('/') || name.includes('\\') || name === '..') continue;
      const targetDir = join(this.skillTargetDir, name);
      if (!isPathInside(this.skillTargetDir, targetDir)) continue;
      if (existsSync(targetDir)) {
        try { rmSync(targetDir, { recursive: true, force: true }); } catch { /* ignore */ }
      }
    }
  }

  async writeSkillTarget(name, meta, files) {
    if (!name || name.includes('/') || name.includes('\\') || name === '..') return;
    if (this.hasDistinctNativeSkill(name)) return;
    const targetDir = join(this.skillTargetDir, name);
    if (!isPathInside(this.skillTargetDir, targetDir)) return;
    // Remove peer-materialized target copies for skills incompatible with this host OS
    if (name !== '.shared' && meta && Array.isArray(meta.platforms) && !platformMatches(meta.platforms, process.platform)) {
      if (existsSync(targetDir)) {
        try { rmSync(targetDir, { recursive: true, force: true }); } catch { /* ignore */ }
      }
      return;
    }
    // Skip rewriting when the target already carries the rewritten content.
    try {
      let allMatch = name === '.shared' ? existsSync(targetDir) : existsSync(join(targetDir, 'SKILL.md'));
      if (allMatch) {
        for (const file of files) {
          const rel = sanitizeRelPath(file.path);
          if (!rel) { allMatch = false; break; }
          const expected = this.rewriteSkillPaths(file.content, this.skillTargetDir);
          const actual = readTextIfExists(join(targetDir, rel));
          if (actual !== expected) { allMatch = false; break; }
        }
      }
      if (allMatch) return;
    } catch { /* rewrite below */ }
    try { rmSync(targetDir, { recursive: true, force: true }); } catch { /* ignore */ }
    ensureDir(targetDir);
    for (const file of files) {
      const rel = sanitizeRelPath(file.path);
      if (!rel) continue;
      const full = join(targetDir, rel);
      if (!isPathInside(targetDir, full)) continue;
      writeFileAtomic(full, this.rewriteSkillPaths(file.content, this.skillTargetDir));
    }
  }

  readSkillFilesFromStore(name) {
    const meta = this.skills.get(name);
    if (!meta) return [];
    const dir = join(this.skillsDir, name);
    const out = [];
    for (const rel of meta.files || []) {
      const safe = sanitizeRelPath(rel);
      if (!safe) continue;
      out.push({ path: safe, content: readTextIfExists(join(dir, safe)) });
    }
    return out;
  }

  sendSkillPut(name, ws) {
    const meta = this.skills.get(name);
    if (!meta) return;
    const files = this.readSkillFilesFromStore(name);
    const frame = { type: 'skill.put', name, meta, files };
    this.skillSent.set(name, meta.hash);
    if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, frame);
    else this.sendFrame(frame);
  }

  /** Push refreshed metadata for an unchanged skill (platform reclassification). */
  sendSkillMeta(name) {
    const meta = this.skills.get(name);
    if (!meta) return;
    const frame = { type: 'skill.put', name, meta, files: this.readSkillFilesFromStore(name) };
    this.skillSent.set(name, meta.hash);
    this.sendFrame(frame);
  }

  async handleSkillRequest(frame, ws) {
    const name = typeof frame?.name === 'string' ? frame.name : '';
    if (!name || !this.skills.has(name)) return;
    this.sendSkillPut(name, ws);
  }

  async handleSkillPut(frame, ws) {
    const name = typeof frame?.name === 'string' ? frame.name : '';
    const meta = frame?.meta;
    const files = Array.isArray(frame?.files) ? frame.files : [];
    if (!name || !isObject(meta) || files.length === 0) return;
    if (!/^[A-Za-z0-9._-]+$/.test(name) || name === '..' || name === '.') return;
    const cleanFiles = [];
    for (const file of files) {
      const rel = sanitizeRelPath(file?.path);
      if (!rel || typeof file.content !== 'string') continue;
      cleanFiles.push({ path: rel, content: file.content });
    }
    if (cleanFiles.length === 0) return;
    const hash = this.hashSkillFiles(cleanFiles);
    const incoming = {
      name,
      description: String(meta.description || `Synced skill: ${name}`),
      platforms: Array.isArray(meta.platforms) ? meta.platforms : ['win32', 'linux'],
      hash,
      updatedAt: Number(meta.updatedAt ?? now()),
      sourceHost: String(meta.sourceHost || this.peerInstanceId),
      kind: meta.kind === 'assets' ? 'assets' : 'skill',
      files: cleanFiles.map((file) => file.path),
      size: cleanFiles.reduce((sum, file) => sum + Buffer.byteLength(file.content, 'utf8'), 0),
    };
    const existing = this.skills.get(name);
    if (existing && existing.hash === hash) {
      if ((existing.platforms || []).join(',') !== (incoming.platforms || []).join(',')) {
        existing.platforms = incoming.platforms;
        writeJsonAtomic(join(this.skillsDir, name, '.dsh-sync.json'), existing);
        this.emitSnapshotDebounced();
      }
      return;
    }
    if (existing && this.compareVersion(existing, incoming) > 0) {
      if (this.skillSent.get(name) !== existing.hash) this.sendSkillPut(name, ws);
      return;
    }
    this.writeSkillStore(name, cleanFiles, incoming);
    this.skills.set(name, incoming);
    await this.writeSkillTarget(name, incoming, cleanFiles);
    this.skillSent.set(name, hash);
    this.emitSnapshotDebounced();
    this.schedulePersist();
  }

  // ---------------------------------------------------------------------------
  // Schedule mirror (owner executes, peer only displays)
  // ---------------------------------------------------------------------------

  scheduleFromEntry(entry) {
    return {
      key: `${this.instanceId}:${entry.id}`,
      hostId: this.instanceId,
      hostLabel: this.displayName,
      nativeId: entry.id,
      title: entry.title,
      prompt: entry.prompt,
      kind: entry.kind,
      status: entry.status,
      scheduledAt: entry.scheduledAt,
      createdAt: entry.createdAt || '',
      updatedAt: entry.updatedAt || entry.createdAt || '',
      timingLabel: timingLabel(entry),
      target: entry.target,
      lastDelivery: entry.lastDelivery,
      executionActive: Boolean(entry.executionActive),
      entry,
    };
  }

  async refreshSchedules({ broadcast = true } = {}) {
    if (this.disposed || this.scheduleRefreshBusy) return;
    const svc = this.ctx.get('schedule');
    if (!svc) return;
    this.scheduleRefreshBusy = true;
    try {
      const entries = await svc.catalog();
      const local = new Map();
      for (const entry of entries || []) {
        if (!entry || typeof entry.id !== 'string') continue;
        const item = this.scheduleFromEntry(entry);
        local.set(item.key, item);
      }
      const before = JSON.stringify([...this.schedules.values()]);
      for (const [key, item] of [...this.schedules]) {
        if (item.hostId === this.instanceId) this.schedules.delete(key);
      }
      for (const [key, item] of local) this.schedules.set(key, item);
      const after = JSON.stringify([...this.schedules.values()]);
      if (before !== after) {
        this.emitUi({ type: 'snapshot' });
        if (broadcast && this.link.online) this.sendFrame({ type: 'schedules.snapshot', hostId: this.instanceId, hostLabel: this.displayName, schedules: [...local.values()] });
        this.schedulePersist();
      }
    } catch (error) {
      this.log('warn', `schedule catalog failed: ${statusOfError(error)}`);
    } finally {
      this.scheduleRefreshBusy = false;
    }
  }

  mergeSchedulesSnapshot(frame) {
    const hostId = typeof frame?.hostId === 'string' ? frame.hostId : this.peerInstanceId;
    if (hostId === this.instanceId) return;
    const incoming = Array.isArray(frame?.schedules) ? frame.schedules : [];
    const seen = new Set();
    for (const raw of incoming) {
      if (!raw || typeof raw.key !== 'string') continue;
      const item = { ...raw, hostId, hostLabel: raw.hostLabel || this.peerLabel() };
      seen.add(item.key);
      this.schedules.set(item.key, item);
    }
    for (const [key, item] of [...this.schedules]) {
      if (item.hostId === hostId && !seen.has(key)) this.schedules.delete(key);
    }
    this.emitUi({ type: 'snapshot' });
    this.schedulePersist();
  }

  normalizeTiming(timing) {
    if (!isObject(timing)) throw new Error('缺少定时规则');
    if (timing.kind === 'daily') {
      const time = timing.daily?.time || timing.time;
      if (!/^\d{2}:\d{2}$/.test(String(time || ''))) throw new Error('每日执行时间格式应为 HH:MM');
      return { kind: 'daily', daily: { time: String(time), time_zone: timing.daily?.time_zone || this.timeZone } };
    }
    if (timing.kind === 'every') {
      const seconds = Number(timing.every_seconds ?? timing.everySeconds);
      if (!Number.isFinite(seconds) || seconds < 10) throw new Error('间隔秒数必须不小于 10');
      return { kind: 'every', every_seconds: Math.floor(seconds) };
    }
    if (timing.kind === 'after') {
      const seconds = Number(timing.after_seconds ?? timing.afterSeconds);
      if (!Number.isFinite(seconds) || seconds < 1) throw new Error('延迟秒数必须大于 0');
      return { kind: 'after', after_seconds: Math.floor(seconds) };
    }
    if (timing.kind === 'cron') {
      const expression = timing.cron?.expression || timing.expression;
      if (!expression) throw new Error('缺少 Cron 表达式');
      return { kind: 'cron', cron: { expression: String(expression), time_zone: timing.cron?.time_zone || this.timeZone } };
    }
    throw new Error('不支持的定时规则类型（支持 daily / every / after / cron）');
  }

  async createScheduleOnLocal(folder, payload) {
    const svc = this.ctx.get('schedule');
    if (!svc) throw new Error('当前 DSH 未挂载 schedule 服务');
    if (!folder || folder.hostId !== this.instanceId || !folder.path) throw new Error('目标文件夹不属于当前主机');
    const title = String(payload?.title || '').trim();
    const prompt = String(payload?.prompt || '').trim();
    if (!title) throw new Error('请填写定时任务标题');
    if (!prompt) throw new Error('请填写定时任务内容');
    const timing = this.normalizeTiming(payload?.timing);
    const target = { kind: 'new', create: { cwd: folder.path } };
    const entry = await svc.create({ title: title.slice(0, 120), prompt, timing, target });
    await this.refreshSchedules({ broadcast: true });
    return { key: `${this.instanceId}:${entry.id}`, nativeId: entry.id, entry, hostId: this.instanceId };
  }

  async scheduleOpOnLocal(scheduleKey, op) {
    const svc = this.ctx.get('schedule');
    if (!svc) throw new Error('当前 DSH 未挂载 schedule 服务');
    const item = this.schedules.get(scheduleKey);
    if (!item || item.hostId !== this.instanceId) throw new Error('定时任务不属于当前主机');
    const id = item.nativeId;
    let result;
    if (op === 'pause') result = await svc.edit({ id, action: 'update', patch: { active: false } });
    else if (op === 'resume') result = await svc.edit({ id, action: 'update', patch: { active: true } });
    else if (op === 'delete') result = await svc.edit({ id, action: 'delete' });
    else if (op === 'run') result = await svc.run({ id });
    else throw new Error(`不支持的定时任务操作: ${op}`);
    await this.refreshSchedules({ broadcast: true });
    return result;
  }

  async refreshResources({ broadcast = true, writeTarget = true } = {}) {
    await this.refreshMemorySources();
    await this.refreshSkills({ broadcast, writeTarget });
    await this.refreshModels({ broadcast, force: false });
    await this.refreshPlugins({ broadcast, applyLocal: writeTarget });
  }

  // ---------------------------------------------------------------------------
  // Installed plugins bidirectional sync & cross-endpoint adaptability
  // ---------------------------------------------------------------------------

  resolveProfileDir() {
    if (this.patchFilePath) return dirname(this.patchFilePath);
    return join(this.dshHome, 'profiles', process.platform === 'win32' ? 'desktop' : 'web');
  }

  safePluginDirName(name) {
    return String(name || '').replace(/^@/, 'at_').replace(/[^A-Za-z0-9._-]/g, '_').slice(0, 120);
  }

  collectPluginFiles(dir) {
    const allowedText = new Set(['.js', '.mjs', '.cjs', '.json', '.yml', '.yaml', '.css', '.svg', '.md', '.txt', '.ts']);
    const allowedBin = new Set(['.png', '.webp', '.jpg', '.jpeg', '.ico']);
    const maxFile = Number(this.config.maxPluginBytes) || 2 * 1024 * 1024;
    const maxFiles = Number(this.config.maxPluginFiles) || 120;
    const files = [];
    let total = 0;
    const walk = (cur) => {
      let entries;
      try { entries = readdirSync(cur, { withFileTypes: true }); } catch { return; }
      for (const e of entries) {
        if (files.length >= maxFiles) return;
        const name = e.name;
        if (name === 'node_modules' || name === '.git' || name === '.plugin-manager' || /\.bak|\.sync-bak|\.sync-tmp|\.log$|\.tmp$/i.test(name)) continue;
        const full = join(cur, name);
        if (e.isDirectory()) {
          walk(full);
          continue;
        }
        if (!e.isFile()) continue;
        const lower = name.toLowerCase();
        const dotIdx = lower.lastIndexOf('.');
        const ext = dotIdx >= 0 ? lower.slice(dotIdx) : '';
        const isText = allowedText.has(ext);
        const isBin = allowedBin.has(ext);
        if (!isText && !isBin) continue;
        let st;
        try { st = statSync(full); } catch { continue; }
        if (st.size > maxFile || total + st.size > maxFile) continue;
        const rel = toPosix(relative(dir, full));
        if (!rel || rel.includes('..')) continue;
        try {
          if (isText) {
            files.push({ path: rel, encoding: 'utf8', content: readFileSync(full, 'utf8') });
          } else {
            files.push({ path: rel, encoding: 'base64', content: readFileSync(full).toString('base64') });
          }
          total += st.size;
        } catch { /* skip unreadable */ }
      }
    };
    walk(dir);
    files.sort((a, b) => a.path.localeCompare(b.path));
    return { files, size: total };
  }

  hashPluginFiles(files) {
    const h = createHash('sha256');
    for (const f of files) {
      h.update(f.path);
      h.update('\0');
      h.update(f.encoding || 'utf8');
      h.update('\0');
      h.update(f.content);
      h.update('\0');
    }
    return h.digest('hex');
  }

  pluginPkgMeta(rawPkg) {
    if (!isObject(rawPkg)) return {};
    return {
      name: typeof rawPkg.name === 'string' ? rawPkg.name : '',
      version: typeof rawPkg.version === 'string' ? rawPkg.version : '',
      description: typeof rawPkg.description === 'string' ? truncate(rawPkg.description, 400) : '',
      keywords: Array.isArray(rawPkg.keywords) ? rawPkg.keywords.filter((k) => typeof k === 'string').slice(0, 12) : [],
      os: Array.isArray(rawPkg.os) ? rawPkg.os.filter((k) => typeof k === 'string').slice(0, 8) : undefined,
      engines: isObject(rawPkg.engines) ? { dsh: typeof rawPkg.engines.dsh === 'string' ? rawPkg.engines.dsh : undefined } : undefined,
      dsh: isObject(rawPkg.dsh) ? {
        bundle: isObject(rawPkg.dsh.bundle) ? {
          patch: rawPkg.dsh.bundle.patch,
          platforms: Array.isArray(rawPkg.dsh.bundle.platforms) ? rawPkg.dsh.bundle.platforms : undefined,
        } : undefined,
        client: isObject(rawPkg.dsh.client) ? {
          platform: rawPkg.dsh.client.platform,
        } : undefined,
      } : undefined,
    };
  }

  writePluginStore(name, files, meta) {
    const safeDir = this.safePluginDirName(name);
    const dir = join(this.pluginsDir, safeDir);
    if (!isPathInside(this.pluginsDir, dir)) return '';
    try { rmSync(dir, { recursive: true, force: true }); } catch { /* ignore */ }
    ensureDir(dir);
    for (const f of files) {
      const rel = sanitizeRelPath(f.path);
      if (!rel) continue;
      const full = join(dir, rel);
      if (!isPathInside(dir, full)) continue;
      if (f.encoding === 'base64') {
        ensureDir(dirname(full));
        writeFileAtomic(full, Buffer.from(f.content, 'base64'));
      } else {
        writeFileAtomic(full, String(f.content ?? ''));
      }
    }
    writeJsonAtomic(join(this.pluginsDir, `${safeDir}.meta.json`), meta);
    return dir;
  }

  readPluginFilesFromStore(name) {
    const safeDir = this.safePluginDirName(name);
    const dir = join(this.pluginsDir, safeDir);
    if (!existsSync(dir)) return [];
    return this.collectPluginFiles(dir).files;
  }

  pluginManifestEntries() {
    return [...this.plugins.values()]
      .filter((p) => p && !isProtectedPlugin(p.name) && (p.localInstalled || p.deleted))
      .map((p) => ({
        name: p.name,
        version: p.version || '',
        description: p.description || '',
        sourceType: p.sourceType || 'local',
        spec: p.spec || '',
        pkgMeta: p.pkgMeta || null,
        hash: p.hash || '',
        enabled: Boolean(p.enabled),
        updatedAt: Number(p.updatedAt) || 0,
        deleted: Boolean(p.deleted),
        deletedAt: Number(p.deletedAt) || 0,
        originHost: p.originHost || this.instanceId,
        filesCount: Number(p.filesCount) || 0,
        size: Number(p.size) || 0,
      }));
  }

  enqueuePluginOp(fn) {
    const next = this.pluginInstallQueue.then(() => fn()).catch((err) => {
      this.log('warn', `plugin op failed: ${statusOfError(err)}`);
    });
    this.pluginInstallQueue = next;
    return next;
  }

  readLocalProfileManifest() {
    const profileDir = this.resolveProfileDir();
    const pkgPath = join(profileDir, 'package.json');
    const pkg = readJsonFile(pkgPath, null);
    if (!isObject(pkg)) return { profileDir, pkgPath, pkg: null, deps: {}, bundles: [] };
    const deps = isObject(pkg.dependencies) ? pkg.dependencies : {};
    const bundles = Array.isArray(pkg.dsh?.profile?.bundles) ? pkg.dsh.profile.bundles : [];
    return { profileDir, pkgPath, pkg, deps, bundles };
  }

  async refreshPlugins({ broadcast = true, applyLocal = true, force = false } = {}) {
    if (this.disposed || this.pluginSyncBusy || this.applyingPluginsFromPeer) return;
    const { profileDir, pkgPath, pkg, deps, bundles } = this.readLocalProfileManifest();
    if (!pkg) return;
    const pkgMtime = mtimeMs(pkgPath);
    const ts = now();
    if (!force && pkgMtime === this.lastProfilePkgMtime && ts - this.lastPluginsFullScanAt < 60000) return;
    this.lastProfilePkgMtime = pkgMtime;
    this.lastPluginsFullScanAt = ts;
    this.pluginSyncBusy = true;
    let changed = false;
    try {
      const bundleSet = new Set(bundles);
      const seen = new Set();
      const builtins = [];
      for (const bName of bundles) {
        if (typeof bName !== 'string') continue;
        if (bName.startsWith('@deepseek-ai/') || bName === 'dsh-sync-center') {
          builtins.push({
            name: bName,
            protected: true,
            enabled: true,
            sourceType: bName === 'dsh-sync-center' ? 'sync' : 'builtin',
            adaptation: classifyPluginAdaptation({ name: bName }, bName, 'auto', this.hostProfile),
          });
        }
      }
      this.builtinPlugins = builtins;

      const allLocalNames = new Set([...Object.keys(deps), ...bundles.filter((n) => !isProtectedPlugin(n))]);
      for (const name of allLocalNames) {
        if (!name || isProtectedPlugin(name)) continue;
        seen.add(name);
        const rawSpec = typeof deps[name] === 'string' ? deps[name] : '';
        const isLocalSpec = /^(link|file):/i.test(rawSpec);
        let installDir = '';
        if (isLocalSpec) {
          const stripped = rawSpec.replace(/^(link|file):/i, '');
          installDir = isAbsolute(stripped) ? stripped : normalizeFsPath(join(profileDir, stripped));
        } else {
          installDir = join(profileDir, 'node_modules', ...name.split('/'));
        }
        const pkgJsonPath = join(installDir, 'package.json');
        const rawPkg = readJsonFile(pkgJsonPath, null);
        if (!rawPkg) continue;
        const pkgMeta = this.pluginPkgMeta(rawPkg);
        const version = pkgMeta.version || '';
        const description = pkgMeta.description || '';
        const enabled = bundleSet.has(name);
        const sourceType = isLocalSpec ? 'local' : 'npm';
        const spec = isLocalSpec ? rawSpec : `${name}@${version || rawSpec || 'latest'}`;
        let hash = '';
        let filesCount = 0;
        let size = 0;
        if (sourceType === 'local' && existsSync(installDir)) {
          const collected = this.collectPluginFiles(installDir);
          filesCount = collected.files.length;
          size = collected.size;
          hash = this.hashPluginFiles(collected.files);
          const prev = this.plugins.get(name);
          const insideOurStore = isPathInside(this.pluginsDir, installDir);
          if (!insideOurStore && (!prev || prev.hash !== hash)) {
            this.writePluginStore(name, collected.files, { name, version, description, sourceType, spec, pkgMeta, hash, enabled, updatedAt: ts, originHost: this.instanceId, filesCount, size });
          }
        } else {
          hash = sha256(`${name}@${version}|dsh=${pkgMeta?.engines?.dsh || ''}`);
        }
        const prev = this.plugins.get(name);
        const localOverride = this.config.pluginOverrides?.[name] || 'auto';
        const adaptation = classifyPluginAdaptation(pkgMeta, name, localOverride, this.hostProfile);
        const insideOurStore = isPathInside(this.pluginsDir, installDir);
        // Only treat this host as the authoritative enabled-intent owner when it's not a pure adaptive copy.
        const isFreshLocal = !prev || prev.hash !== hash || prev.version !== version || (!insideOurStore && prev.localInstalled && prev.localEnabled !== enabled && localOverride === 'auto');
        const nextEntry = {
          ...(prev || {}),
          name,
          version,
          description,
          sourceType,
          spec,
          pkgMeta,
          hash,
          enabled: isFreshLocal && !insideOurStore ? enabled : (prev?.enabled ?? enabled),
          localInstalled: true,
          localEnabled: enabled,
          localSpec: rawSpec,
          installDir,
          filesCount,
          size,
          deleted: false,
          deletedAt: 0,
          updatedAt: isFreshLocal ? (prev ? ts : Math.round(pkgMtime || ts)) : (prev?.updatedAt || ts),
          originHost: isFreshLocal && !insideOurStore ? this.instanceId : (prev?.originHost || this.instanceId),
          adaptation,
        };
        if (!prev || prev.hash !== nextEntry.hash || prev.localEnabled !== nextEntry.localEnabled || prev.localInstalled !== nextEntry.localInstalled || prev.version !== nextEntry.version) {
          this.plugins.set(name, nextEntry);
          changed = true;
        } else {
          prev.adaptation = adaptation;
        }
      }

      for (const [name, prev] of this.plugins.entries()) {
        if (prev.deleted || seen.has(name)) continue;
        if (prev.localInstalled) {
          prev.localInstalled = false;
          prev.localEnabled = false;
          changed = true;
        }
      }

      if (changed) {
        this.schedulePersist();
        this.emitSnapshotDebounced();
        if (broadcast && this.link.online) {
          this.sendFrame({ type: 'plugins.meta', plugins: this.pluginManifestEntries() });
        }
      }
      if (applyLocal && this.plugins.size > 0) {
        const pm = this.ctx.get?.('pluginManager');
        if (pm) {
          for (const entry of this.plugins.values()) {
            if (!entry.deleted && !entry.localInstalled && entry.peerInstalled) {
              void this.enqueuePluginOp(() => this.applySyncedPlugin(entry));
            }
          }
        }
      }
    } finally {
      this.pluginSyncBusy = false;
    }
  }

  reconcileRemotePluginsMeta(ws, remoteList) {
    if (!Array.isArray(remoteList)) return;
    const seen = new Set();
    const toRequest = [];
    for (const r of remoteList) {
      if (!r || typeof r.name !== 'string' || !r.name || isProtectedPlugin(r.name)) continue;
      seen.add(r.name);
      const local = this.plugins.get(r.name);
      if (local) {
        local.peerInstalled = !r.deleted;
        local.peerEnabled = Boolean(!r.deleted && r.enabled);
      }
      if (r.deleted) {
        if (local && !local.deleted && Number(r.updatedAt || 0) > Number(local.updatedAt || 0)) {
          local.deleted = true;
          local.deletedAt = Number(r.deletedAt || r.updatedAt || now());
          local.updatedAt = Number(r.updatedAt || now());
          local.peerInstalled = false;
          local.peerEnabled = false;
          this.schedulePersist();
          this.emitSnapshotDebounced();
        }
        continue;
      }
      const needPull = !local
        || !local.localInstalled
        || local.deleted
        || (r.hash && r.hash !== local.hash && Number(r.updatedAt || 0) >= Number(local.updatedAt || 0))
        || (local.enabled !== Boolean(r.enabled) && Number(r.updatedAt || 0) > Number(local.updatedAt || 0));
      if (needPull) {
        toRequest.push(r.name);
      }
    }
    for (const [name, local] of this.plugins.entries()) {
      if (!seen.has(name) && local.peerInstalled) {
        local.peerInstalled = false;
        local.peerEnabled = false;
        this.emitSnapshotDebounced();
      }
    }
    if (toRequest.length > 0) {
      for (const name of toRequest) {
        if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, { type: 'plugins.request', name });
        else this.sendFrame({ type: 'plugins.request', name });
      }
    }
  }

  async handlePluginsRequest(frame, ws) {
    const name = typeof frame?.name === 'string' ? frame.name : '';
    if (!name || isProtectedPlugin(name)) return;
    const entry = this.plugins.get(name);
    if (!entry || entry.deleted) return;
    const files = entry.sourceType === 'local' ? this.readPluginFilesFromStore(name) : [];
    const payload = {
      type: 'plugins.put',
      plugin: {
        name: entry.name,
        version: entry.version || '',
        description: entry.description || '',
        sourceType: entry.sourceType || 'local',
        spec: entry.spec || '',
        pkgMeta: entry.pkgMeta || null,
        hash: entry.hash || '',
        enabled: Boolean(entry.enabled),
        updatedAt: Number(entry.updatedAt) || now(),
        originHost: entry.originHost || this.instanceId,
        filesCount: files.length || Number(entry.filesCount) || 0,
        size: Number(entry.size) || 0,
      },
      files,
    };
    if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, payload);
    else this.sendFrame(payload);
  }

  async handlePluginsPut(frame) {
    const raw = frame?.plugin;
    if (!isObject(raw) || typeof raw.name !== 'string' || !raw.name || isProtectedPlugin(raw.name)) return;
    const files = Array.isArray(frame?.files) ? frame.files : [];
    const name = raw.name;
    let storeDir = '';
    if (raw.sourceType === 'local' && files.length > 0) {
      storeDir = this.writePluginStore(name, files, raw);
    }
    const prev = this.plugins.get(name);
    const localOverride = this.config.pluginOverrides?.[name] || 'auto';
    const adaptation = classifyPluginAdaptation(raw.pkgMeta || { name, description: raw.description }, name, localOverride, this.hostProfile);
    const entry = {
      ...(prev || {}),
      name,
      version: String(raw.version || prev?.version || ''),
      description: String(raw.description || prev?.description || ''),
      sourceType: raw.sourceType === 'npm' ? 'npm' : 'local',
      spec: String(raw.spec || prev?.spec || ''),
      pkgMeta: isObject(raw.pkgMeta) ? raw.pkgMeta : (prev?.pkgMeta || null),
      hash: String(raw.hash || prev?.hash || ''),
      enabled: Boolean(raw.enabled),
      updatedAt: Math.max(Number(raw.updatedAt || 0), Number(prev?.updatedAt || 0)),
      originHost: String(raw.originHost || this.peerInstanceId),
      deleted: false,
      deletedAt: 0,
      filesCount: files.length || Number(raw.filesCount) || Number(prev?.filesCount) || 0,
      size: Number(raw.size) || Number(prev?.size) || 0,
      peerInstalled: true,
      peerEnabled: Boolean(raw.enabled),
      localInstalled: Boolean(prev?.localInstalled),
      localEnabled: Boolean(prev?.localEnabled),
      storeDir: storeDir || prev?.storeDir || join(this.pluginsDir, this.safePluginDirName(name)),
      adaptation,
    };
    this.plugins.set(name, entry);
    this.schedulePersist();
    this.emitSnapshotDebounced();
    await this.enqueuePluginOp(() => this.applySyncedPlugin(entry));
  }

  async handlePluginsRemove(frame) {
    const name = typeof frame?.name === 'string' ? frame.name : '';
    if (!name || isProtectedPlugin(name)) return;
    const prev = this.plugins.get(name);
    if (!prev) return;
    if (Number(frame?.updatedAt || 0) < Number(prev.updatedAt || 0)) return;
    prev.peerInstalled = false;
    prev.peerEnabled = false;
    prev.deleted = true;
    prev.deletedAt = Number(frame?.updatedAt || now());
    prev.updatedAt = Number(frame?.updatedAt || now());
    this.schedulePersist();
    this.emitSnapshotDebounced();
  }

  async applySyncedPlugin(entry, { forceInstall = false } = {}) {
    if (this.disposed || !entry || isProtectedPlugin(entry.name)) return;
    const pm = this.ctx.get?.('pluginManager');
    if (!pm) {
      this.log('warn', `pluginManager unavailable; deferred ${entry.name}`);
      return;
    }
    const localOverride = this.config.pluginOverrides?.[entry.name] || 'auto';
    const adaptation = classifyPluginAdaptation(entry.pkgMeta || { name: entry.name, description: entry.description }, entry.name, localOverride, this.hostProfile);
    entry.adaptation = adaptation;

    const { profileDir, deps, bundles } = this.readLocalProfileManifest();
    const isInstalledNow = Boolean(Object.prototype.hasOwnProperty.call(deps, entry.name) || bundles.includes(entry.name));
    const isEnabledNow = bundles.includes(entry.name);
    entry.localInstalled = isInstalledNow;
    entry.localEnabled = isEnabledNow;

    const wantEnable = localOverride === 'force-on'
      ? true
      : localOverride === 'force-off'
        ? false
        : Boolean(entry.enabled && adaptation.applicableOnLocal);

    if (!isInstalledNow) {
      if (!forceInstall && adaptation.dshVersionOk === false && localOverride !== 'force-on') {
        entry.lastInstallError = '';
        this.emitSnapshotDebounced();
        return;
      }
      if (!forceInstall && !adaptation.platformOk && localOverride !== 'force-on') {
        entry.lastInstallError = '';
        this.emitSnapshotDebounced();
        return;
      }
      const lastFail = this.pluginLastFailAt.get(entry.name) || 0;
      if (!forceInstall && lastFail > 0 && now() - lastFail < 600000) return;

      let installSpec = '';
      if (entry.sourceType === 'npm') {
        installSpec = entry.spec || (entry.version ? `${entry.name}@${entry.version}` : entry.name);
      } else {
        const localDir = entry.storeDir || join(this.pluginsDir, this.safePluginDirName(entry.name));
        if (!existsSync(join(localDir, 'package.json'))) {
          entry.lastInstallError = '尚未收到本地插件源码文件';
          this.emitSnapshotDebounced();
          return;
        }
        installSpec = `file:${toPosix(localDir)}`;
      }

      this.applyingPluginsFromPeer = true;
      try {
        this.log('info', `installing synced plugin ${entry.name} (${installSpec}) enabled=${wantEnable}`);
        const res = await pm.installBundle(installSpec, { enabled: wantEnable });
        const ok = Boolean(!res || res.ok !== false);
        if (!ok) {
          const msg = res?.error || res?.failedAt || '安装失败';
          this.pluginLastFailAt.set(entry.name, now());
          entry.lastInstallError = String(msg);
          this.log('warn', `install synced plugin ${entry.name} failed: ${msg}`);
        } else {
          this.pluginLastFailAt.delete(entry.name);
          entry.lastInstallError = '';
          entry.localInstalled = true;
          entry.localEnabled = wantEnable;
          entry.installDir = join(profileDir, 'node_modules', ...entry.name.split('/'));
          this.lastProfilePkgMtime = 0;
          this.log('info', `installed synced plugin ${entry.name} (enabled=${wantEnable})`);
        }
      } catch (err) {
        const msg = statusOfError(err);
        this.pluginLastFailAt.set(entry.name, now());
        entry.lastInstallError = msg;
        this.log('warn', `install synced plugin ${entry.name} threw: ${msg}`);
      } finally {
        this.applyingPluginsFromPeer = false;
        this.schedulePersist();
        this.emitSnapshotDebounced();
      }
      return;
    }

    // Already installed locally: reconcile enabled state when override is set, OR
    // when this is a synced adaptive copy whose default surface/viewport disagrees.
    const shouldReconcile = localOverride !== 'auto'
      || (isPathInside(this.pluginsDir, entry.installDir || '') && isEnabledNow !== wantEnable);
    if (shouldReconcile && isEnabledNow !== wantEnable) {
      this.applyingPluginsFromPeer = true;
      try {
        await pm.setBundleEnabled(entry.name, wantEnable);
        entry.localEnabled = wantEnable;
        entry.lastInstallError = '';
        this.lastProfilePkgMtime = 0;
        this.log('info', `setBundleEnabled ${entry.name} -> ${wantEnable} (override=${localOverride})`);
      } catch (err) {
        entry.lastInstallError = statusOfError(err);
      } finally {
        this.applyingPluginsFromPeer = false;
        this.schedulePersist();
        this.emitSnapshotDebounced();
      }
    }
  }

  safePluginsForUi() {
    const synced = [...this.plugins.values()]
      .filter((p) => p && !p.deleted && !isProtectedPlugin(p.name))
      .map((p) => {
        const overrideMode = this.config.pluginOverrides?.[p.name] || 'auto';
        const adaptation = classifyPluginAdaptation(p.pkgMeta || { name: p.name, description: p.description }, p.name, overrideMode, this.hostProfile);
        return {
          name: p.name,
          version: p.version || '',
          description: p.description || '',
          sourceType: p.sourceType || 'local',
          spec: p.spec || '',
          hash: p.hash || '',
          enabled: Boolean(p.enabled),
          localInstalled: Boolean(p.localInstalled),
          localEnabled: Boolean(p.localEnabled),
          peerInstalled: Boolean(p.peerInstalled),
          peerEnabled: Boolean(p.peerEnabled),
          originHost: p.originHost || '',
          updatedAt: Number(p.updatedAt) || 0,
          filesCount: Number(p.filesCount) || 0,
          size: Number(p.size) || 0,
          lastInstallError: p.lastInstallError || '',
          protected: false,
          overrideMode,
          adaptation,
        };
      })
      .sort((a, b) => a.name.localeCompare(b.name));
    return synced;
  }

  // ---------------------------------------------------------------------------
  // Third-party API models sync (llm-pi-ai in cordis.patch.yml + credentials)
  // ---------------------------------------------------------------------------

  resolvePatchFilePath() {
    const preferred = process.platform === 'win32' ? 'desktop' : 'web';
    const order = [preferred, preferred === 'desktop' ? 'web' : 'desktop'];
    for (const profile of order) {
      const candidate = join(this.dshHome, 'profiles', profile, 'cordis.patch.yml');
      if (existsSync(candidate)) return candidate;
    }
    return join(this.dshHome, 'profiles', preferred, 'cordis.patch.yml');
  }

  readLocalModelProviders() {
    const result = {};
    if (!this.yamlLib) this.yamlLib = loadYamlLib();
    if (this.yamlLib && this.patchFilePath && existsSync(this.patchFilePath)) {
      try {
        const text = readFileSync(this.patchFilePath, 'utf8');
        const doc = this.yamlLib.parseDocument(text);
        const contents = doc && doc.contents;
        if (contents && Array.isArray(contents.items)) {
          for (const item of contents.items) {
            if (!item || typeof item.get !== 'function') continue;
            const id = item.get('id');
            const name = item.get('name');
            if (id === 'llm-pi-ai' || name === '@deepseek-ai/dsh-llm-pi-ai') {
              const node = item.getIn(['config', 'providers'], true);
              const json = node && typeof node.toJSON === 'function' ? node.toJSON() : node;
              if (isObject(json)) Object.assign(result, json);
              break;
            }
          }
        }
      } catch (error) {
        this.log('warn', `read cordis.patch.yml llm-pi-ai failed: ${statusOfError(error)}`);
      }
    }
    try {
      const st = this.ctx.get?.('settings');
      const sec = typeof st?.section === 'function' ? st.section('llm-pi-ai') : null;
      if (isObject(sec?.providers)) {
        for (const [k, v] of Object.entries(sec.providers)) {
          if (isObject(v)) result[k] = v;
        }
      }
    } catch { /* ignore */ }
    return result;
  }

  async writeLocalModelProviders(nextProviders) {
    if (!this.yamlLib) this.yamlLib = loadYamlLib();
    if (!this.yamlLib) throw new Error('yaml 解析器不可用，无法写入 cordis.patch.yml');
    if (!this.patchFilePath || !existsSync(this.patchFilePath)) {
      throw new Error(`未找到 profile 配置文件: ${this.patchFilePath}`);
    }
    const text = readFileSync(this.patchFilePath, 'utf8');
    const doc = this.yamlLib.parseDocument(text);
    const contents = doc && doc.contents;
    if (!contents || !Array.isArray(contents.items)) {
      throw new Error('cordis.patch.yml 顶层不是 YAML 数组');
    }
    let target = null;
    for (const item of contents.items) {
      if (!item || typeof item.get !== 'function') continue;
      if (item.get('id') === 'llm-pi-ai' || item.get('name') === '@deepseek-ai/dsh-llm-pi-ai') {
        target = item;
        break;
      }
    }
    if (target) {
      target.setIn(['config', 'providers'], doc.createNode(nextProviders));
    } else {
      contents.items.push(doc.createNode({
        id: 'llm-pi-ai',
        name: '@deepseek-ai/dsh-llm-pi-ai',
        config: { providers: nextProviders },
      }));
    }
    writeFileAtomic(this.patchFilePath, doc.toString({ lineWidth: 0 }));
    this.lastPatchMtime = mtimeMs(this.patchFilePath);

    // If settings.yaml already overrides llm-pi-ai.providers, keep it aligned so it never shadows cordis.patch.yml.
    try {
      const st = this.ctx.get?.('settings');
      const sec = typeof st?.section === 'function' ? st.section('llm-pi-ai') : null;
      if (isObject(sec?.providers) && typeof st.replace === 'function') {
        await st.replace('llm-pi-ai', { ...sec, providers: nextProviders });
      }
    } catch (error) {
      this.log('warn', `sync settings.yaml llm-pi-ai failed: ${statusOfError(error)}`);
    }
  }

  hashModelProvider(config, credHash) {
    return sha256(stableStringify({ config: config || null, credHash: credHash || '' }));
  }

  modelManifestEntries() {
    return [...this.modelProviders.values()].map((m) => ({
      id: m.id,
      hash: m.hash || '',
      updatedAt: Number(m.updatedAt) || 0,
      deleted: Boolean(m.deleted),
      deletedAt: Number(m.deletedAt) || 0,
      originHost: m.originHost || '',
    }));
  }

  safeModelProvidersForUi() {
    return [...this.modelProviders.values()]
      .filter((m) => !m.deleted && isObject(m.config))
      .map((m) => {
        const models = Array.isArray(m.config.models)
          ? m.config.models.filter((it) => it && typeof it.id === 'string').map((it) => ({
            id: it.id,
            name: typeof it.name === 'string' ? it.name : it.id,
          }))
          : [];
        return {
          id: m.id,
          displayName: typeof m.config.displayName === 'string' && m.config.displayName ? m.config.displayName : m.id,
          api: typeof m.config.api === 'string' ? m.config.api : '',
          baseURL: typeof m.config.baseURL === 'string' ? m.config.baseURL : '',
          apiKeyEnv: m.apiKeyEnv || '',
          hasApiKey: Boolean(m.hasApiKey),
          modelCount: models.length,
          models,
          updatedAt: Number(m.updatedAt) || 0,
          originHost: m.originHost || '',
        };
      })
      .sort((a, b) => a.id.localeCompare(b.id));
  }

  scheduleModelsRefresh() {
    if (this.disposed || this.modelsRefreshTimer) return;
    this.modelsRefreshTimer = setTimeout(() => {
      this.modelsRefreshTimer = null;
      void this.refreshModels({ broadcast: true, force: true }).catch((error) => this.log('warn', `models refresh: ${statusOfError(error)}`));
    }, 350);
    try { this.modelsRefreshTimer.unref?.(); } catch { /* ignore */ }
  }

  async resolveCredentialCached(envName, { force = false } = {}) {
    if (!envName) return '';
    const ts = now();
    if (!force) {
      const cached = this.credentialCache.get(envName);
      if (cached && ts - cached.at < 120000) return cached.value;
    }
    let val = '';
    try {
      const resolved = await this.ctx.credentials.resolve(envName);
      if (typeof resolved?.value === 'string') val = resolved.value;
    } catch { /* ignore */ }
    this.credentialCache.set(envName, { at: ts, value: val });
    return val;
  }

  normalizeProviderForCompare(cfg) {
    if (!isObject(cfg)) return null;
    const models = Array.isArray(cfg.models)
      ? cfg.models
        .filter((it) => it && typeof it.id === 'string')
        .map((it) => {
          const eff = isObject(it.reasoningEfforts)
            ? Object.keys(it.reasoningEfforts).sort().reduce((acc, k) => { acc[k] = it.reasoningEfforts[k]; return acc; }, {})
            : undefined;
          const input = Array.isArray(it.input) ? [...it.input].sort() : undefined;
          return {
            id: it.id,
            name: typeof it.name === 'string' ? it.name : it.id,
            contextWindow: it.contextWindow,
            maxTokens: it.maxTokens,
            input,
            reasoningEfforts: eff,
          };
        })
        .sort((a, b) => a.id.localeCompare(b.id))
      : [];
    return {
      ...cfg,
      displayName: typeof cfg.displayName === 'string' ? cfg.displayName : undefined,
      api: typeof cfg.api === 'string' ? cfg.api : undefined,
      apiKeyEnv: typeof cfg.apiKeyEnv === 'string' ? cfg.apiKeyEnv : undefined,
      reasoning: typeof cfg.reasoning === 'string' ? cfg.reasoning : undefined,
      models,
    };
  }

  async refreshModels({ broadcast = true, force = false } = {}) {
    if (this.disposed || this.applyingModelsFromPeer) return;
    const patchMtime = this.patchFilePath ? mtimeMs(this.patchFilePath) : 0;
    const ts = now();
    if (!force && patchMtime === this.lastPatchMtime && ts - this.lastModelsFullScanAt < 120000) return;
    this.lastPatchMtime = patchMtime;
    this.lastModelsFullScanAt = ts;

    const providers = this.readLocalModelProviders();
    let changed = false;
    const changedIds = [];
    const seen = new Set();

    for (const [id, cfg] of Object.entries(providers)) {
      if (!isObject(cfg)) continue;
      seen.add(id);
      const apiKeyEnv = typeof cfg.apiKeyEnv === 'string' ? cfg.apiKeyEnv.trim() : '';
      const keyVal = apiKeyEnv ? await this.resolveCredentialCached(apiKeyEnv, { force }) : '';
      const credHash = keyVal ? sha256(keyVal) : '';
      const hash = this.hashModelProvider(cfg, credHash);
      const prev = this.modelProviders.get(id);
      if (!prev) {
        const initialUpdatedAt = Math.round(patchMtime || ts);
        this.modelProviders.set(id, {
          id,
          config: structuredClone(cfg),
          apiKeyEnv,
          hasApiKey: Boolean(keyVal),
          credHash,
          hash,
          remoteHash: '',
          updatedAt: initialUpdatedAt,
          deleted: false,
          deletedAt: 0,
          originHost: this.instanceId,
        });
        changed = true;
        changedIds.push(id);
      } else if (!prev.deleted && prev.hash === hash) {
        prev.config = structuredClone(cfg);
        prev.apiKeyEnv = apiKeyEnv;
        prev.hasApiKey = Boolean(keyVal);
        prev.credHash = credHash;
      } else if (prev.deleted) {
        // Tombstone exists: only resurrect if local file was genuinely edited after tombstone.
        if (patchMtime > (prev.deletedAt || 0) + 1000) {
          this.modelProviders.set(id, {
            id,
            config: structuredClone(cfg),
            apiKeyEnv,
            hasApiKey: Boolean(keyVal),
            credHash,
            hash,
            remoteHash: '',
            updatedAt: ts,
            deleted: false,
            deletedAt: 0,
            originHost: this.instanceId,
          });
          changed = true;
          changedIds.push(id);
        }
      } else {
        // Local provider config or credential changed.
        this.modelProviders.set(id, {
          id,
          config: structuredClone(cfg),
          apiKeyEnv,
          hasApiKey: Boolean(keyVal),
          credHash,
          hash,
          remoteHash: '',
          updatedAt: ts,
          deleted: false,
          deletedAt: 0,
          originHost: this.instanceId,
        });
        changed = true;
        changedIds.push(id);
      }
    }

    for (const [id, prev] of this.modelProviders.entries()) {
      if (prev.deleted || seen.has(id)) continue;
      // Only treat as a local deletion if we previously observed its local config.
      if (!prev.config) continue;
      this.modelProviders.set(id, {
        id,
        config: null,
        apiKeyEnv: '',
        hasApiKey: false,
        credHash: '',
        hash: '',
        remoteHash: '',
        updatedAt: ts,
        deleted: true,
        deletedAt: ts,
        originHost: this.instanceId,
      });
      changed = true;
      changedIds.push(id);
    }

    if (changed) {
      this.schedulePersist();
      this.emitSnapshotDebounced();
      if (broadcast && this.link.online) {
        this.sendFrame({ type: 'models.meta', providers: this.modelManifestEntries() });
      }
    }
    void this.refreshGlobalModelPrefs({ broadcast }).catch(() => {});
  }

  reconcileRemoteModelsMeta(ws, remoteList) {
    if (!Array.isArray(remoteList) || remoteList.length === 0) return;
    const toRequest = [];
    const deletions = [];
    for (const r of remoteList) {
      if (!r || typeof r.id !== 'string' || !r.id) continue;
      const local = this.modelProviders.get(r.id);
      const rUpdated = Number(r.updatedAt) || 0;
      const lUpdated = Number(local?.updatedAt) || 0;
      const rOrigin = String(r.originHost || '');
      const lOrigin = String(local?.originHost || '');
      const remoteWins = !local || rUpdated > lUpdated || (rUpdated === lUpdated && rOrigin > lOrigin);
      if (!remoteWins) continue;
      if (r.deleted) {
        if (local && !local.deleted) deletions.push({ ...r, deleted: true });
        else if (!local) {
          this.modelProviders.set(r.id, {
            id: r.id, config: null, apiKeyEnv: '', hasApiKey: false, credHash: '', hash: '', remoteHash: '',
            updatedAt: rUpdated, deleted: true, deletedAt: Number(r.deletedAt) || rUpdated, originHost: rOrigin,
          });
          this.schedulePersist();
        }
      } else if (!local || local.deleted || (r.hash !== local.hash && r.hash !== local.remoteHash)) {
        toRequest.push(r.id);
      }
    }
    if (deletions.length > 0) {
      void this.applyRemoteModels(deletions).catch((error) => this.log('warn', `apply model deletions: ${statusOfError(error)}`));
    }
    if (toRequest.length > 0) {
      if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, { type: 'models.request', providerIds: toRequest });
      else this.sendFrame({ type: 'models.request', providerIds: toRequest });
    }
  }

  async handleModelsRequest(frame, ws) {
    const ids = Array.isArray(frame.providerIds) ? frame.providerIds.filter((id) => typeof id === 'string' && id) : [];
    if (ids.length === 0) return;
    await this.sendModelsPut(ids, ws);
  }

  async sendModelsPut(providerIds, ws = null) {
    const items = [];
    for (const id of providerIds) {
      const entry = this.modelProviders.get(id);
      if (!entry) continue;
      if (entry.deleted) {
        items.push({
          id, deleted: true, deletedAt: Number(entry.deletedAt) || Number(entry.updatedAt) || now(),
          updatedAt: Number(entry.updatedAt) || now(), originHost: entry.originHost || this.instanceId,
        });
        continue;
      }
      if (!isObject(entry.config)) continue;
      const apiKeyValue = entry.apiKeyEnv ? await this.resolveCredentialCached(entry.apiKeyEnv) : '';
      items.push({
        id,
        config: structuredClone(entry.config),
        apiKeyEnv: entry.apiKeyEnv || '',
        apiKeyValue,
        hash: entry.hash || '',
        updatedAt: Number(entry.updatedAt) || now(),
        deleted: false,
        deletedAt: 0,
        originHost: entry.originHost || this.instanceId,
      });
    }
    if (items.length === 0) return;
    const payload = { type: 'models.put', providers: items };
    if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, payload);
    else this.sendFrame(payload);
  }

  async handleModelsPut(frame) {
    const items = Array.isArray(frame.providers) ? frame.providers : [];
    if (items.length === 0) return;
    await this.applyRemoteModels(items);
  }

  async applyRemoteModels(items) {
    if (this.disposed || !Array.isArray(items) || items.length === 0) return;
    this.applyingModelsFromPeer = true;
    try {
      const current = this.readLocalModelProviders();
      const nextProviders = { ...current };
      let providersChanged = false;
      let metaChanged = false;

      for (const item of items) {
        if (!item || typeof item.id !== 'string' || !item.id) continue;
        const local = this.modelProviders.get(item.id);
        const rUpdated = Number(item.updatedAt) || 0;
        const lUpdated = Number(local?.updatedAt) || 0;
        const rOrigin = String(item.originHost || '');
        const lOrigin = String(local?.originHost || '');
        const remoteWins = !local || rUpdated > lUpdated || (rUpdated === lUpdated && rOrigin >= lOrigin);
        if (!remoteWins) continue;

        if (item.deleted) {
          if (Object.prototype.hasOwnProperty.call(nextProviders, item.id)) {
            delete nextProviders[item.id];
            providersChanged = true;
          }
          this.modelProviders.set(item.id, {
            id: item.id, config: null, apiKeyEnv: '', hasApiKey: false, credHash: '', hash: '', remoteHash: '',
            updatedAt: rUpdated, deleted: true, deletedAt: Number(item.deletedAt) || rUpdated, originHost: rOrigin,
          });
          metaChanged = true;
          continue;
        }

        if (!isObject(item.config)) continue;
        const merged = structuredClone(item.config);
        const existingLocal = nextProviders[item.id];
        if (isObject(existingLocal) && existingLocal.baseURL && merged.baseURL && isLoopbackEquivalentUrl(existingLocal.baseURL, merged.baseURL)) {
          merged.baseURL = existingLocal.baseURL;
        }

        const apiKeyEnv = typeof item.apiKeyEnv === 'string' && item.apiKeyEnv.trim()
          ? item.apiKeyEnv.trim()
          : (typeof merged.apiKeyEnv === 'string' ? merged.apiKeyEnv.trim() : '');
        let hasApiKey = false;
        let credHash = '';
        if (apiKeyEnv) {
          let localVal = await this.resolveCredentialCached(apiKeyEnv);
          if (typeof item.apiKeyValue === 'string' && item.apiKeyValue.length > 0 && item.apiKeyValue !== localVal) {
            try {
              if (typeof this.ctx.credentials.set === 'function') {
                await this.ctx.credentials.set(apiKeyEnv, item.apiKeyValue);
              } else {
                await this.ctx.get?.('credentialsController')?.set?.(apiKeyEnv, item.apiKeyValue);
              }
              localVal = item.apiKeyValue;
              this.credentialCache.delete(apiKeyEnv);
            } catch (error) {
              this.log('warn', `sync credential ${apiKeyEnv} failed: ${statusOfError(error)}`);
            }
          }
          hasApiKey = Boolean(localVal);
          credHash = localVal ? sha256(localVal) : '';
        }

        if (stableStringify(this.normalizeProviderForCompare(existingLocal)) !== stableStringify(this.normalizeProviderForCompare(merged))) {
          nextProviders[item.id] = merged;
          providersChanged = true;
        }
        const localHash = this.hashModelProvider(merged, credHash);
        this.modelProviders.set(item.id, {
          id: item.id,
          config: merged,
          apiKeyEnv,
          hasApiKey,
          credHash,
          hash: localHash,
          remoteHash: typeof item.hash === 'string' ? item.hash : '',
          updatedAt: rUpdated,
          deleted: false,
          deletedAt: 0,
          originHost: rOrigin,
        });
        metaChanged = true;
      }

      if (providersChanged) {
        await this.writeLocalModelProviders(nextProviders);
        this.log('info', `applied remote model providers count=${items.length}`);
      }
      if (metaChanged) {
        this.schedulePersist();
        this.emitSnapshotDebounced();
      }
    } finally {
      this.applyingModelsFromPeer = false;
    }
  }

  registerPrompt() {
    const sp = this.ctx.get('systemPrompt');
    if (!sp) return;
    const definition = {
      name: 'dsh-sync:memory',
      order: 150,
      required: false,
      interpolate: false,
      text: () => this.memoryPromptText || '',
    };
    try {
      if (typeof sp.context === 'function') {
        this.ctx.effect(() => sp.context(definition), 'dsh-sync: memory context');
      } else if (typeof sp.section === 'function') {
        this.ctx.effect(() => sp.section({ ...definition, order: 8500 }), 'dsh-sync: memory section');
      }
    } catch (error) {
      this.log('warn', `register memory prompt failed: ${statusOfError(error)}`);
    }
  }

  // ---------------------------------------------------------------------------
  // HTTP UI API and WebSocket upgrade registration
  // ---------------------------------------------------------------------------

  registerHttp() {
    this.ctx.inject(['webServer'], (webCtx) => {
      if (this.disposed) return;
      this.webServerRef = webCtx.webServer;
      if (this.tunnelState?.enabled && !this.tunnelProc) {
        this.startTunnelLoop(0);
      }
      webCtx.effect(() => webCtx.webServer.registerUpgrade({
        path: LINK_PATH,
        auth: 'anonymous',
        handler: (req, socket, head) => {
          void this.handleUpgrade(req, socket, head).catch((error) => {
            this.log('warn', `upgrade: ${statusOfError(error)}`);
            try { socket.destroy(); } catch { /* ignore */ }
          });
        },
      }), 'dsh-sync: websocket link');
      for (const prefix of API_PREFIXES) {
        webCtx.effect(() => webCtx.webServer.register({
          kind: 'prefix',
          path: prefix,
          auth: 'required',
          handler: (req, res, peer) => {
            void this.handleHttp(req, res, peer, prefix).catch((error) => {
              this.log('warn', `http ${req.url}: ${statusOfError(error)}`);
              try {
                if (!res.headersSent) this.sendJson(res, 500, { ok: false, error: statusOfError(error) });
                else res.end();
              } catch { /* ignore */ }
            });
          },
        }), `dsh-sync: API ${prefix}`);
      }
      webCtx.effect(() => webCtx.webServer.register({
        kind: 'exact',
        path: '/dsh-sync/metrics',
        auth: 'anonymous',
        handler: (req, res) => {
          void this.handleMetrics(req, res).catch((error) => {
            try { this.sendJson(res, 500, { ok: false, error: statusOfError(error) }); } catch { /* ignore */ }
          });
        },
      }), 'dsh-sync: token-protected metrics');
    });
  }

  sendJson(res, status, value, req = null) {
    const raw = Buffer.from(JSON.stringify(value), 'utf8');
    const acceptEnc = String(req?.headers?.['accept-encoding'] || '');
    if (acceptEnc.includes('gzip') && raw.length >= 2048) {
      const gz = gzipSync(raw, { level: 5 });
      res.writeHead(status, {
        'content-type': 'application/json; charset=utf-8',
        'content-encoding': 'gzip',
        'vary': 'Accept-Encoding',
        'cache-control': 'no-store',
        'content-length': gz.length,
      });
      res.end(gz);
      return;
    }
    res.writeHead(status, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'content-length': raw.length,
    });
    res.end(raw);
  }

  async readBody(req, limit = 2 * 1024 * 1024) {
    return await new Promise((resolvePromise, rejectPromise) => {
      let size = 0;
      const chunks = [];
      req.on('data', (chunk) => {
        size += chunk.length;
        if (size > limit) {
          rejectPromise(new Error('请求体过大'));
          try { req.destroy(); } catch { /* ignore */ }
          return;
        }
        chunks.push(chunk);
      });
      req.on('end', () => resolvePromise(Buffer.concat(chunks).toString('utf8')));
      req.on('error', rejectPromise);
    });
  }

  sendStateJson(res, lite, req) {
    const key = lite ? 'lite' : 'full';
    const maxTtl = this.activeStreams.size > 0 ? 2000 : 15000;
    const ts = now();
    let cached = this.stateHttpCache[key];
    if (!cached || cached.uiSeq !== this.uiSeq || ts - cached.at >= maxTtl) {
      const raw = Buffer.from(JSON.stringify(this.getStateForUi({ lite })), 'utf8');
      const gz = raw.length >= 2048 ? gzipSync(raw, { level: 5 }) : null;
      cached = { uiSeq: this.uiSeq, at: ts, raw, gz };
      this.stateHttpCache[key] = cached;
    }
    const acceptEnc = String(req?.headers?.['accept-encoding'] || '');
    if (acceptEnc.includes('gzip') && cached.gz) {
      res.writeHead(200, {
        'content-type': 'application/json; charset=utf-8',
        'content-encoding': 'gzip',
        'vary': 'Accept-Encoding',
        'cache-control': 'no-store',
        'x-dsh-state-cache': cached.at === ts ? 'MISS' : 'HIT',
        'content-length': cached.gz.length,
      });
      res.end(cached.gz);
      return;
    }
    res.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'x-dsh-state-cache': cached.at === ts ? 'MISS' : 'HIT',
      'content-length': cached.raw.length,
    });
    res.end(cached.raw);
  }

  async handleHttp(req, res, peer, prefix) {
    if (peer && peer.principal?.kind !== 'owner') {
      this.sendJson(res, 403, { ok: false, error: '仅 DSH 所有者可访问同步中心 API' });
      return;
    }
    const url = new URL(req.url || '/', 'http://dsh-sync.local');
    const sub = (url.pathname.slice(prefix.length) || '/').replace(/\/+$/, '') || '/';
    const method = String(req.method || 'GET').toUpperCase();
    try {
      if (method === 'GET' && sub === '/state') {
        const lite = url.searchParams.get('lite') === '1';
        this.sendStateJson(res, lite, req);
        return;
      }
      if (method === 'GET' && sub === '/stream') {
        const rawCursor = url.searchParams.get('cursor');
        const cursor = rawCursor === null || rawCursor === '' ? this.uiSeq : Number(rawCursor);
        this.handleSseStream(req, res, Number.isFinite(cursor) && cursor >= 0 ? cursor : this.uiSeq);
        return;
      }
      if (method === 'GET' && sub === '/events') {
        const rawCursor = url.searchParams.get('cursor');
        const cursor = rawCursor === null || rawCursor === '' ? this.uiSeq : Number(rawCursor);
        if (!Number.isFinite(cursor) || cursor < 0) {
          this.sendJson(res, 400, { ok: false, error: '无效的 cursor' });
          return;
        }
        const timeoutRaw = Number(url.searchParams.get('timeout') || this.config.uiPollTimeoutMs);
        const timeout = Math.max(0, Math.min(30000, Number.isFinite(timeoutRaw) ? timeoutRaw : this.config.uiPollTimeoutMs));
        const result = await this.waitForUi(cursor, timeout);
        this.sendJson(res, 200, { ...result, serverTime: now(), cursor: result.cursor ?? this.uiSeq });
        return;
      }
      if (method === 'GET' && sub === '/session') {
        const id = url.searchParams.get('id');
        if (!id) { this.sendJson(res, 400, { ok: false, error: '缺少会话 id' }); return; }
        const payload = await this.getSessionPayload(id);
        this.sendJson(res, 200, payload);
        return;
      }
      if (method === 'GET' && sub === '/resource') {
        const kind = url.searchParams.get('kind');
        const payload = this.getResourcePayload(kind, url.searchParams);
        this.sendJson(res, 200, payload);
        return;
      }
      if (method === 'GET' && sub === '/health') {
        this.sendJson(res, 200, { ok: true, instanceId: this.instanceId, peer: this.peerInstanceId, online: this.link.online, tokenConfigured: this.tokenConfigured, time: now() });
        return;
      }
      if (method === 'POST' && sub === '/action') {
        const raw = await this.readBody(req);
        let body;
        try { body = raw ? JSON.parse(raw) : {}; } catch { this.sendJson(res, 400, { ok: false, error: 'JSON 格式错误' }); return; }
        const result = await this.executeUiAction(body);
        this.sendJson(res, 200, { ok: true, ...result });
        return;
      }
      this.sendJson(res, 404, { ok: false, error: '未找到同步中心接口' });
    } catch (error) {
      this.sendJson(res, 400, { ok: false, error: statusOfError(error) });
    }
  }

  async handleMetrics(req, res) {
    const token = await this.resolveToken();
    const header = req.headers.authorization;
    if (!token) { this.sendJson(res, 403, { ok: false, error: 'DSH_SYNC_TOKEN not configured' }); return; }
    if (typeof header !== 'string' || !safeEqual(header, `Bearer ${token}`)) {
      this.sendJson(res, 401, { ok: false, error: 'unauthorized' });
      return;
    }
    const history = this.getHistoryCounts();
    this.sendJson(res, 200, {
      ok: true,
      role: this.role,
      instanceId: this.instanceId,
      peerInstanceId: this.peerInstanceId,
      peer: this.peerInfo || null,
      nodes: this.publicNodesList(),
      online: this.link.online,
      status: this.link.status,
      tokenConfigured: this.tokenConfigured,
      lastError: this.link.lastError || '',
      lastSyncAt: this.lastSyncAt || 0,
      connectedSince: this.link.connectedSince || 0,
      tunnel: { ...this.tunnelState },
      stats: { ...this.stats, link: { ...this.link } },
      counts: {
        sessions: this.sessions.size,
        localSessions: this.localSessions().length,
        remoteSessions: this.sessions.size - this.localSessions().length,
        folders: this.folders.size,
        memory: this.memoryIndex.size,
        skills: [...this.skills.values()].filter((s) => s.name !== '.shared').length,
        schedules: this.schedules.size,
        models: [...this.modelProviders.values()].filter((m) => !m.deleted && isObject(m.config)).length,
        plugins: [...this.plugins.values()].filter((p) => !p.deleted && !isProtectedPlugin(p.name)).length,
        history,
      },
      events: {
        localEventFiles: this.eventsCache.size,
        historyPending: history.pending,
        historyErrors: history.error,
      },
      process: { pid: process.pid, uptime: Math.round(process.uptime()), memory: process.memoryUsage().rss },
      time: now(),
    });
  }

  uiSession(summary) {
    if (!summary) return null;
    const folder = this.folders.get(summary.folderKey);
    return {
      ...summary,
      folderTitle: folder?.title || summary.folderTitle || '未归类',
      hostLabel: summary.hostLabel || (summary.hostId === this.instanceId ? this.displayName : this.peerLabel()),
      isLocal: summary.hostId === this.instanceId,
      historyState: this.historyState.get(summary.id)?.status || (this.historySynced.has(summary.id) ? 'ready' : 'idle'),
    };
  }

  getStateForUi({ lite = false } = {}) {
    const nodes = this.publicNodesList();
    const nodeById = new Map(nodes.map((n) => [n.instanceId, n]));
    const folders = [...this.folders.values()]
      .map((f) => {
        const owner = nodeById.get(f.hostId);
        const rawBadge = String(f.badgeLabel || '').trim();
        const isGenericPc = !rawBadge || /^pc$/i.test(rawBadge);
        const resolvedBadge = (owner && isGenericPc) ? owner.badgeLabel : (rawBadge || owner?.badgeLabel || '');
        return resolvedBadge !== f.badgeLabel ? { ...f, badgeLabel: resolvedBadge } : f;
      })
      .sort((a, b) => {
        if (a.hostId === this.instanceId && b.hostId !== this.instanceId) return -1;
        if (a.hostId !== this.instanceId && b.hostId === this.instanceId) return 1;
        return Number(a.order ?? 0) - Number(b.order ?? 0) || String(a.title || '').localeCompare(String(b.title || ''));
      });
    const sessions = [...this.sessions.values()]
      .map((summary) => this.uiSession(summary))
      .sort((a, b) => Number(b.updatedAt ?? 0) - Number(a.updatedAt ?? 0));
    const memOverrides = isObject(this.config.memoryOverrides) ? this.config.memoryOverrides : {};
    const memory = lite ? [] : [...this.memoryIndex.values()].map((item) => {
      let fullText = '';
      try { fullText = readFileSync(join(this.memoryDir, item.path), 'utf8'); } catch { /* ignore */ }
      const preview = truncate(fullText.replace(/^#.*$/m, ''), 180);
      const adaptation = detectMemoryAdaptation(item, fullText, memOverrides, this.hostProfile, this.instanceId);
      return {
        ...item,
        preview,
        adaptation,
        overrideMode: adaptation.overrideMode,
        crossPlatform: adaptation.crossPlatform,
        injectOnThisHost: adaptation.injectOnThisHost,
      };
    }).sort((a, b) => Number(b.shared) - Number(a.shared) || Number(b.crossPlatform) - Number(a.crossPlatform) || a.path.localeCompare(b.path));
    const skills = lite ? [] : [...this.skills.values()]
      .filter((skill) => skill.name !== '.shared')
      .map((skill) => {
        const overridePlats = this.config.platformOverrides?.[skill.name];
        const adaptation = buildAdaptation({
          platforms: Array.isArray(skill.platforms) && skill.platforms.length > 0 ? skill.platforms : ['win32', 'linux'],
          surfaces: Array.isArray(skill.platforms) && skill.platforms.includes('win32') && !skill.platforms.includes('linux') ? ['desktop'] : ['desktop', 'web'],
          viewports: ['all'],
          autoEnable: true,
          reason: Array.isArray(overridePlats) && overridePlats.length > 0
            ? '已手动指定适用平台'
            : (platformMatches(skill.platforms) ? '兼容当前主机系统，已启用' : '仅适用对端系统，本机已跳过物化'),
        }, this.hostProfile);
        return {
          name: skill.name,
          description: skill.description,
          platforms: skill.platforms,
          sourceHost: skill.sourceHost,
          updatedAt: skill.updatedAt,
          hash: skill.hash,
          fileCount: skill.files?.length ?? 0,
          size: skill.size ?? 0,
          activeOnThisHost: platformMatches(skill.platforms),
          targetPath: join(this.skillTargetDir, skill.name),
          overridePlatforms: Array.isArray(overridePlats) ? overridePlats : null,
          adaptation,
        };
      })
      .sort((a, b) => a.name.localeCompare(b.name));
    const schedules = [...this.schedules.values()]
      .map((item) => {
        const hostLabel = item.hostLabel || (item.hostId === this.instanceId ? this.displayName : this.peerLabel());
        if (lite) {
          return {
            key: item.key,
            hostId: item.hostId,
            hostLabel,
            nativeId: item.nativeId,
            title: item.title,
            kind: item.kind,
            status: item.status,
            scheduledAt: item.scheduledAt,
            timingLabel: item.timingLabel,
            target: item.target,
            executionActive: Boolean(item.executionActive),
            canManage: item.hostId === this.instanceId,
          };
        }
        return {
          ...item,
          hostLabel,
          canManage: item.hostId === this.instanceId,
          adaptation: detectScheduleAdaptation(item, this.hostProfile),
        };
      })
      .sort((a, b) => String(a.hostId).localeCompare(String(b.hostId)) || String(a.title || '').localeCompare(String(b.title || '')));
    const plugins = lite ? [] : this.safePluginsForUi();
    const memValues = [...this.memoryIndex.values()];
    const activeSkillsCount = [...this.skills.values()].filter((s) => s.name !== '.shared').length;
    const activePluginsCount = [...this.plugins.values()].filter((p) => !p.deleted && !isProtectedPlugin(p.name)).length;
    return {
      now: now(),
      role: this.role,
      status: this.getStatusForUi(),
      local: { ...this.hostInfo, timeZone: this.timeZone },
      nodes,
      folders,
      proxyWorkspaces: [...this.proxyWorkspacesByFolderKey.values()],
      sessions,
      activeStreams: Object.fromEntries(
        [...this.activeStreams.entries()]
          .filter(([, state]) => state && state.active)
          .map(([id, state]) => [id, streamSnapshot(state)])
      ),
      prompts: this.getPromptsForUi(),
      globalInstructions: this.globalInstructions,
      globalModelPrefs: this.globalModelPrefs,
      folderOrder: this.folderOrder,
      memory,
      skills,
      schedules,
      plugins,
      builtinPlugins: lite ? [] : this.builtinPlugins,
      models: lite ? [] : this.safeModelProvidersForUi(),
      history: this.getHistoryCounts(),
      counts: {
        sessions: sessions.length,
        localSessions: sessions.filter((item) => item.isLocal).length,
        remoteSessions: sessions.filter((item) => !item.isLocal).length,
        running: sessions.filter((item) => item.running).length,
        memory: lite ? memValues.length : memory.length,
        sharedMemory: lite ? memValues.filter((item) => item.shared).length : memory.filter((item) => item.shared).length,
        adaptableMemory: lite ? 0 : memory.filter((item) => !item.shared && item.crossPlatform).length,
        skills: lite ? activeSkillsCount : skills.length,
        schedules: lite ? this.schedules.size : schedules.length,
        plugins: lite ? activePluginsCount : plugins.length,
        models: [...this.modelProviders.values()].filter((m) => !m.deleted && isObject(m.config)).length,
        folders: folders.length,
      },
      uiCursor: this.uiSeq,
      config: lite ? {} : {
        stateDir: this.root,
        configFile: this.configFile,
        tokenRef: this.tokenRef,
        peerOrigin: this.peerOrigin,
        peerInstanceId: this.peerInstanceId,
        memoryDir: this.memoryDir,
        skillTargetDir: this.skillTargetDir,
        timeZone: this.timeZone,
        syncGlobalInstructions: this.config.syncGlobalInstructions !== false,
        syncGlobalModelPrefs: this.config.syncGlobalModelPrefs !== false,
      },
    };
  }

  async getSessionPayload(sessionId) {
    const summary = this.sessions.get(sessionId);
    if (!summary) throw new Error('会话不存在或尚未同步');
    if (summary.hostId === this.instanceId) {
      await this.ensureLocalHistory(sessionId);
    } else {
      const synced = this.historySynced.get(sessionId);
      const need = synced === undefined || synced < Number(summary.lastSeq ?? -1);
      if (need && this.link.online) {
        try { await this.requestHistory(sessionId, this.eventsLastSeq(sessionId), 12000); } catch { /* return cached */ }
      }
    }
    return {
      session: this.uiSession(summary),
      events: this.loadEvents(sessionId).list,
      activeStream: streamSnapshot(this.activeStreams.get(sessionId)),
      history: this.historyState.get(sessionId) || null,
      serverTime: now(),
    };
  }

  getResourcePayload(kind, params) {
    if (kind === 'instructions') {
      const content = readTextIfExists(this.globalInstructionsPath);
      return {
        kind: 'instructions',
        path: '~/.dsh/AGENTS.md',
        content,
        entry: this.globalInstructions,
        editable: true,
      };
    }
    if (kind === 'memory') {
      const rel = sanitizeRelPath(params.get('path') || '');
      if (!rel || !this.memoryIndex.has(rel)) throw new Error('记忆文件不存在');
      const entry = this.memoryIndex.get(rel);
      const content = readTextIfExists(join(this.memoryDir, rel));
      const adaptation = detectMemoryAdaptation(entry, content, this.config.memoryOverrides, this.hostProfile, this.instanceId);
      return { kind, path: rel, content, entry, editable: Boolean(entry.shared), adaptation };
    }
    if (kind === 'skill') {
      const name = params.get('name') || '';
      const meta = this.skills.get(name);
      if (!meta) throw new Error('技能不存在');
      return { kind, name, meta, files: this.readSkillFilesFromStore(name) };
    }
    throw new Error('不支持的资源类型');
  }

  async executeUiAction(body) {
    if (!isObject(body) || typeof body.action !== 'string') throw new Error('缺少 action');
    const action = body.action;
    if (action === 'create_task') {
      const folder = this.folders.get(body.folderKey);
      if (!folder) throw new Error('目标文件夹不存在');
      const prompt = String(body.prompt || '').trim();
      if (!prompt) throw new Error('请输入任务内容');
      const title = String(body.title || '').trim();
      if (folder.hostId === this.instanceId) return await this.createTaskOnLocal(folder, { prompt, title });
      const created = await this.rpc('task.create', { folderKey: body.folderKey, prompt, title });
      if (created && typeof created.sessionId === 'string') {
        const sid = created.sessionId;
        this.mirrorSessionIds.add(sid);
        const existing = this.sessions.get(sid);
        const stub = {
          ...(existing || {}),
          id: sid,
          title: created.title || title || truncate(prompt, 40),
          hostId: folder.hostId,
          hostLabel: folder.hostLabel || this.peerLabel(),
          isLocal: false,
          folderKey: folder.key,
          folderTitle: folder.title,
          cwd: folder.path,
          createdAt: existing?.createdAt || now(),
          updatedAt: now(),
          running: true,
          blank: false,
          lastSeq: Math.max(Number(existing?.lastSeq ?? -1), 0),
          preview: truncate(prompt, 140),
          origin: 'cross-host',
        };
        this.sessions.set(sid, stub);
        await this.materializeRemoteSession(sid).catch((error) => this.log('warn', `immediate materialize ${sid}: ${statusOfError(error)}`));
        this.emitUi({ type: 'session.upsert', session: stub });
        this.emitUi({ type: 'snapshot' });
        this.schedulePersist();
      }
      return created;
    }
    if (action === 'prompt') {
      const summary = this.sessions.get(body.sessionId);
      if (!summary) throw new Error('会话不存在');
      const prompt = String(body.prompt || '').trim();
      if (!prompt) throw new Error('请输入消息内容');
      if (summary.hostId === this.instanceId) return await this.promptOnLocal(summary.id, prompt);
      return await this.rpc('task.prompt', { sessionId: summary.id, prompt });
    }
    if (action === 'cancel') {
      const summary = this.sessions.get(body.sessionId);
      if (!summary) throw new Error('会话不存在');
      if (summary.hostId === this.instanceId) return await this.cancelOnLocal(summary.id);
      return await this.rpc('task.cancel', { sessionId: summary.id });
    }
    if (action === 'archive') {
      const summary = this.sessions.get(body.sessionId);
      if (!summary) throw new Error('会话不存在');
      if (summary.hostId === this.instanceId) return await this.archiveOnLocal(summary.id);
      return await this.rpc('task.archive', { sessionId: summary.id });
    }
    if (action === 'sync_now') {
      this.lastBroadcastFolderHash.clear();
      this.peerDigests.clear();
      await Promise.allSettled([
        this.refreshLocalSnapshot({ broadcast: true }),
        this.refreshSchedules({ broadcast: true }),
        this.refreshResources({ broadcast: true, writeTarget: true }),
        this.scanGlobalInstructions({ broadcast: true }),
        this.refreshGlobalModelPrefs({ broadcast: true }),
      ]);
      await this.ensureProxyWorkspaces().catch((err) => console.error('[dsh-sync] sync_now ensureProxyWorkspaces:', statusOfError(err)));
      this.scheduleMaterializeAllRemoteSessions();
      const ws = this.primarySocket();
      if (ws) this.sendManifest(ws);
      this.requestMissingHistories();
      this.emitUi({ type: 'snapshot' });
      return { synced: true, at: now() };
    }
    if (action === 'create_schedule') {
      const folder = this.folders.get(body.folderKey);
      if (!folder) throw new Error('目标文件夹不存在');
      const payload = { title: body.title, prompt: body.prompt, timing: body.timing };
      if (folder.hostId === this.instanceId) return await this.createScheduleOnLocal(folder, payload);
      return await this.rpc('schedule.create', { folderKey: body.folderKey, ...payload });
    }
    if (action === 'schedule_op') {
      const item = this.schedules.get(body.scheduleKey);
      if (!item) throw new Error('定时任务不存在');
      if (item.hostId === this.instanceId) return { result: await this.scheduleOpOnLocal(body.scheduleKey, body.op) };
      return await this.rpc('schedule.op', { scheduleKey: body.scheduleKey, op: body.op });
    }
    if (action === 'add_memory') {
      const path = await this.addSharedMemory(body.title, body.content);
      return { path };
    }
    if (action === 'save_memory') {
      const rel = sanitizeRelPath(typeof body.path === 'string' ? body.path : '');
      if (!rel || !rel.startsWith('shared/')) throw new Error('只能编辑共享记忆文件');
      const content = typeof body.content === 'string' ? body.content : '';
      if (!content.trim()) throw new Error('共享记忆内容不能为空');
      const full = join(this.memoryDir, rel);
      if (!isPathInside(this.memoryDir, full)) throw new Error('非法记忆路径');
      writeFileAtomic(full, content);
      const hash = sha256(content);
      const entry = {
        path: rel,
        hostId: 'shared',
        shared: true,
        size: Buffer.byteLength(content, 'utf8'),
        updatedAt: now(),
        hash,
      };
      this.memoryIndex.set(rel, entry);
      this.memorySent.set(rel, hash);
      this.buildMemoryPrompt({ force: true });
      if (this.link.online) this.sendFrame({ type: 'memory.put', ...entry, content });
      this.schedulePersist();
      this.emitUi({ type: 'snapshot' });
      return { saved: true, path: rel, entry };
    }
    if (action === 'save_global_instructions') {
      const content = typeof body.content === 'string' ? body.content : '';
      if (!content.trim()) throw new Error('全局工作指令内容不能为空');
      if (existsSync(this.globalInstructionsPath)) {
        try {
          const curContent = readFileSync(this.globalInstructionsPath, 'utf8');
          if (curContent !== content) {
            const backupDir = ensureDir(join(this.root, 'backups'));
            writeFileAtomic(join(backupDir, `AGENTS.md.bak-${now()}`), curContent);
            const backups = readdirSync(backupDir).filter((f) => f.startsWith('AGENTS.md.bak-')).sort();
            while (backups.length > 3) {
              const drop = backups.shift();
              try { unlinkSync(join(backupDir, drop)); } catch { /* ignore */ }
            }
          }
        } catch { /* ignore backup error */ }
      }
      writeFileAtomic(this.globalInstructionsPath, content);
      const ts = now();
      const meta = {
        exists: true,
        hash: sha256(content),
        mtimeMs: ts,
        size: Buffer.byteLength(content, 'utf8'),
        updatedBy: this.instanceId,
      };
      this.globalInstructions = meta;
      this.dirtyState = true;
      this.schedulePersist();
      if (this.config.syncGlobalInstructions !== false && this.link.online) {
        this.sendFrame({ type: 'instructions.put', ...meta, content });
      }
      this.emitUi({ type: 'snapshot' });
      return { saved: true, globalInstructions: meta };
    }
    if (action === 'memory_override') {
      const rel = sanitizeRelPath(typeof body.path === 'string' ? body.path : '');
      if (!rel || !this.memoryIndex.has(rel)) throw new Error('记忆文件不存在');
      return this.applyMemoryOverrideLocal(rel, body.mode, { broadcast: true });
    }
    if (action === 'memory_sync_adaptable') {
      await this.refreshMemorySources();
      if (this.link.online) {
        for (const item of this.memoryIndex.values()) {
          if (item.shared || item.hostId === this.instanceId) {
            this.sendMemoryPut(item.path);
          }
        }
        if (isObject(this.config.memoryOverrides)) {
          for (const [mPath, mMode] of Object.entries(this.config.memoryOverrides)) {
            this.sendFrame({ type: 'memory.override', path: mPath, mode: mMode, updatedAt: now() });
          }
        }
      }
      this.buildMemoryPrompt({ force: true });
      this.schedulePersist();
      this.emitUi({ type: 'snapshot' });
      return { synced: true, count: this.memoryIndex.size };
    }
    if (action === 'delete_memory') {
      if (typeof body.path !== 'string' || !body.path.startsWith('shared/')) throw new Error('只能删除共享记忆');
      const removed = this.removeMemoryFile(body.path);
      if (removed && this.link.online) this.sendFrame({ type: 'memory.remove', path: body.path });
      this.emitSnapshotDebounced();
      return { removed };
    }
    if (action === 'sync-models') {
      await this.refreshModels({ broadcast: true, force: true });
      if (this.link.online) this.sendFrame({ type: 'models.meta', providers: this.modelManifestEntries() });
      return { models: this.safeModelProvidersForUi().length };
    }
    if (action === 'sync_plugins') {
      await this.refreshPlugins({ broadcast: true, applyLocal: true, force: true });
      if (this.link.online) this.sendFrame({ type: 'plugins.meta', plugins: this.pluginManifestEntries() });
      return { plugins: this.safePluginsForUi().length };
    }
    if (action === 'plugin_override') {
      const name = typeof body.name === 'string' ? body.name.trim() : '';
      const mode = body.mode === 'force-on' || body.mode === 'force-off' ? body.mode : 'auto';
      if (!name || isProtectedPlugin(name)) throw new Error('无效或受保护的插件名');
      if (!isObject(this.config.pluginOverrides)) this.config.pluginOverrides = {};
      if (mode === 'auto') delete this.config.pluginOverrides[name];
      else this.config.pluginOverrides[name] = mode;
      const diskCfg = readJsonFile(this.configFile, {});
      diskCfg.pluginOverrides = { ...this.config.pluginOverrides };
      writeJsonAtomic(this.configFile, diskCfg);
      const entry = this.plugins.get(name);
      if (entry) {
        await this.enqueuePluginOp(() => this.applySyncedPlugin(entry, { forceInstall: mode === 'force-on' }));
      }
      this.emitUi({ type: 'snapshot' });
      return { name, mode };
    }
    if (action === 'plugin_toggle') {
      const name = typeof body.name === 'string' ? body.name.trim() : '';
      const enabled = Boolean(body.enabled);
      if (!name || isProtectedPlugin(name)) throw new Error('无效或受保护的插件名');
      const pm = this.ctx.get?.('pluginManager');
      if (!pm) throw new Error('当前 DSH 未挂载 pluginManager 服务');
      const entry = this.plugins.get(name);
      if (entry && !entry.localInstalled) {
        await this.enqueuePluginOp(() => this.applySyncedPlugin(entry, { forceInstall: true }));
      }
      await pm.setBundleEnabled(name, enabled);
      if (entry) {
        entry.localEnabled = enabled;
        entry.enabled = enabled;
        entry.updatedAt = now();
        entry.originHost = this.instanceId;
      }
      this.lastProfilePkgMtime = 0;
      await this.refreshPlugins({ broadcast: true, applyLocal: false, force: true });
      this.emitUi({ type: 'snapshot' });
      return { name, enabled };
    }
    if (action === 'skill_override') {
      const name = typeof body.name === 'string' ? body.name.trim() : '';
      if (!name || name === '.shared') throw new Error('无效的技能名');
      if (!isObject(this.config.platformOverrides)) this.config.platformOverrides = {};
      if (Array.isArray(body.platforms) && body.platforms.length > 0) {
        this.config.platformOverrides[name] = body.platforms.filter((p) => ['win32', 'linux', 'darwin', '*'].includes(p));
      } else {
        delete this.config.platformOverrides[name];
      }
      const diskCfg = readJsonFile(this.configFile, {});
      diskCfg.platformOverrides = { ...this.config.platformOverrides };
      writeJsonAtomic(this.configFile, diskCfg);
      const skill = this.skills.get(name);
      if (skill) {
        const nextPlats = Array.isArray(this.config.platformOverrides[name]) && this.config.platformOverrides[name].length > 0
          ? [...this.config.platformOverrides[name]]
          : detectPlatforms(readTextIfExists(join(this.skillsDir, name, 'SKILL.md')), name, {});
        skill.platforms = nextPlats;
        try { writeJsonAtomic(join(this.skillsDir, name, '.dsh-sync.json'), skill); } catch { /* ignore */ }
        if (skill.sourceHost !== this.instanceId) {
          if (!platformMatches(nextPlats, process.platform)) {
            const targetDir = join(this.skillTargetDir, name);
            if (isPathInside(this.skillTargetDir, targetDir) && existsSync(targetDir)) {
              try { rmSync(targetDir, { recursive: true, force: true }); } catch { /* ignore */ }
            }
          } else {
            await this.writeSkillTarget(name, skill, this.readSkillFilesFromStore(name));
          }
        }
        if (this.link.online) this.sendSkillMeta(name);
      }
      this.schedulePersist();
      this.emitUi({ type: 'snapshot' });
      return { name, platforms: this.config.platformOverrides[name] || null };
    }
    if (action === 'get_config') {
      return {
        role: this.role,
        instanceId: this.instanceId,
        displayName: this.displayName,
        badgeLabel: this.badgeLabel,
        badgeColor: this.badgeColor,
        connectionMode: this.connectionMode,
        hubOrigin: this.hubOrigin,
        publicHubUrl: this.publicHubUrl,
        lockWorkspaceFolders: this.lockWorkspaceFolders,
        syncGlobalInstructions: this.config.syncGlobalInstructions !== false,
        syncGlobalModelPrefs: this.config.syncGlobalModelPrefs !== false,
        tokenRef: this.tokenRef,
        tokenConfigured: Boolean(this.tokenConfigured),
        tunnel: {
          enabled: Boolean(this.config.tunnel?.enabled),
          host: String(this.config.tunnel?.host || ''),
          localForwardPort: Number(this.config.tunnel?.localForwardPort || 13080),
          remoteTargetPort: Number(this.config.tunnel?.remoteTargetPort || 3080),
          remoteReversePort: Number(this.config.tunnel?.remoteReversePort || 13081),
        },
        nodes: this.publicNodesList(),
      };
    }
    if (action === 'reveal_token') {
      const token = await this.resolveToken();
      return { configured: Boolean(token), token: token || '' };
    }
    if (action === 'save_config') {
      const prevRole = this.role;
      const prevId = this.instanceId;
      const prevMode = this.connectionMode;
      const prevHubOrigin = this.hubOrigin;
      const prevTunnelKey = JSON.stringify({
        enabled: Boolean(this.config.tunnel?.enabled),
        host: String(this.config.tunnel?.host || ''),
        localForwardPort: Number(this.config.tunnel?.localForwardPort || 13080),
        remoteTargetPort: Number(this.config.tunnel?.remoteTargetPort || 3080),
        remoteReversePort: Number(this.config.tunnel?.remoteReversePort || 13081),
      });
      const diskCfg = readJsonFile(this.configFile, {});
      const nextRole = body.role === 'hub' ? 'hub' : (body.role === 'node' ? 'node' : this.role);
      const nextId = body.instanceId !== undefined ? sanitizeNodeId(body.instanceId, this.instanceId) : this.instanceId;
      const nextDisplay = body.displayName !== undefined ? (String(body.displayName).trim() || nextId) : this.displayName;
      const nextBadge = body.badgeLabel !== undefined ? (String(body.badgeLabel).trim().slice(0, 12) || nextDisplay.slice(0, 8)) : this.badgeLabel;
      const allowedColors = new Set(['blue', 'teal', 'purple', 'amber', 'rose']);
      const nextColor = allowedColors.has(body.badgeColor) ? body.badgeColor : this.badgeColor;
      const nextMode = body.connectionMode === 'ssh-tunnel' ? 'ssh-tunnel' : (body.connectionMode === 'direct' ? 'direct' : this.connectionMode);
      const nextHubOrigin = nextRole === 'hub'
        ? ''
        : (body.hubOrigin !== undefined ? String(body.hubOrigin).trim().replace(/\/+$/, '') : this.hubOrigin);
      const nextPublicHubUrl = body.publicHubUrl !== undefined ? String(body.publicHubUrl).trim().replace(/\/+$/, '') : this.publicHubUrl;
      const nextLock = body.lockWorkspaceFolders !== undefined ? Boolean(body.lockWorkspaceFolders) : this.lockWorkspaceFolders;
      const nextSyncInstr = body.syncGlobalInstructions !== undefined ? Boolean(body.syncGlobalInstructions) : (this.config.syncGlobalInstructions !== false);
      const nextSyncModelPrefs = body.syncGlobalModelPrefs !== undefined ? Boolean(body.syncGlobalModelPrefs) : (this.config.syncGlobalModelPrefs !== false);
      const nextTunnel = {
        ...(isObject(diskCfg.tunnel) ? diskCfg.tunnel : (isObject(this.config.tunnel) ? this.config.tunnel : {})),
        ...(isObject(body.tunnel) ? {
          enabled: nextMode === 'ssh-tunnel' && Boolean(body.tunnel.enabled ?? true),
          host: String(body.tunnel.host ?? '').trim(),
          localForwardPort: Number(body.tunnel.localForwardPort || 13080),
          remoteTargetPort: Number(body.tunnel.remoteTargetPort || 3080),
          remoteReversePort: Number(body.tunnel.remoteReversePort || 13081),
        } : {}),
      };
      if (nextMode === 'direct') nextTunnel.enabled = false;

      let generatedToken = '';
      let tokenToSave = typeof body.token === 'string' && body.token.trim() ? body.token.trim() : '';
      if (body.generateToken) {
        generatedToken = generateSyncToken();
        tokenToSave = generatedToken;
      }
      if (tokenToSave) {
        if (typeof this.ctx.credentials?.set === 'function') {
          await this.ctx.credentials.set(this.tokenRef, tokenToSave);
        } else {
          await this.ctx.get?.('credentialsController')?.set?.(this.tokenRef, tokenToSave);
        }
        this.credentialCache?.delete?.(this.tokenRef);
        this.tokenConfigured = true;
        this.tokenMissing = false;
      }

      const nextCfg = {
        ...diskCfg,
        role: nextRole,
        instanceId: nextId,
        displayName: nextDisplay,
        badgeLabel: nextBadge,
        badgeColor: nextColor,
        connectionMode: nextMode,
        hubOrigin: nextHubOrigin,
        publicHubUrl: nextPublicHubUrl,
        lockWorkspaceFolders: nextLock,
        syncGlobalInstructions: nextSyncInstr,
        syncGlobalModelPrefs: nextSyncModelPrefs,
        tunnel: nextTunnel,
        peer: {
          ...(isObject(diskCfg.peer) ? diskCfg.peer : {}),
          origin: nextHubOrigin || String(diskCfg.peer?.origin || ''),
        },
      };
      writeJsonAtomic(this.configFile, nextCfg);
      this.config = deepMerge(this.config, nextCfg);
      this.role = nextRole;
      this.instanceId = nextId;
      this.displayName = nextDisplay;
      this.badgeLabel = nextBadge;
      this.badgeColor = nextColor;
      this.connectionMode = nextMode;
      this.hubOrigin = nextHubOrigin;
      this.peerOrigin = nextHubOrigin;
      this.publicHubUrl = nextPublicHubUrl;
      this.lockWorkspaceFolders = nextLock;
      this.hostInfo = {
        ...this.hostInfo,
        instanceId: this.instanceId,
        displayName: this.displayName,
        badgeLabel: this.badgeLabel,
        badgeColor: this.badgeColor,
        role: this.role,
      };
      // Update local folders metadata & migrate keys if instanceId changed
      const updatedFolders = [];
      for (const [fKey, f] of [...this.folders.entries()]) {
        if (!f || f.hostId !== prevId) continue;
        const nextKey = (prevId !== nextId && f.workspaceId) ? `${nextId}:${f.workspaceId}` : fKey;
        const updated = {
          ...f,
          key: nextKey,
          hostId: nextId,
          hostLabel: nextDisplay,
          badgeLabel: nextBadge,
          badgeColor: nextColor,
          updatedAt: now(),
        };
        if (nextKey !== fKey) {
          this.folders.delete(fKey);
          this.lastBroadcastFolderHash?.delete?.(fKey);
        }
        this.folders.set(nextKey, updated);
        updatedFolders.push(updated);
      }
      const nextTunnelKey = JSON.stringify({
        enabled: Boolean(nextTunnel.enabled),
        host: String(nextTunnel.host || ''),
        localForwardPort: Number(nextTunnel.localForwardPort || 13080),
        remoteTargetPort: Number(nextTunnel.remoteTargetPort || 3080),
        remoteReversePort: Number(nextTunnel.remoteReversePort || 13081),
      });
      const needReconnect = (nextRole !== prevRole)
        || (nextId !== prevId)
        || (nextMode !== prevMode)
        || (nextHubOrigin !== prevHubOrigin)
        || Boolean(tokenToSave)
        || (nextTunnelKey !== prevTunnelKey);

      if (prevId !== nextId) {
        this.nodes.delete(prevId);
      }
      for (const s of this.sessions.values()) {
        if (!s || (s.hostId !== prevId && s.hostId !== nextId)) continue;
        const wsPart = String(s.folderKey || '').startsWith(`${prevId}:`)
          ? String(s.folderKey).slice(prevId.length + 1)
          : '';
        if (prevId !== nextId) {
          s.hostId = nextId;
          if (wsPart) s.folderKey = `${nextId}:${wsPart}`;
        }
        if (s.hostLabel !== nextDisplay) {
          s.hostLabel = nextDisplay;
          this.dirtySessions = true;
        }
      }
      this.dirtyState = true;
      this.schedulePersist();
      // Only tear down / re-dial sockets when connection parameters actually changed
      if (needReconnect) {
        if (nextRole !== 'hub' && this.connectionMode === 'ssh-tunnel' && nextTunnel.enabled && nextTunnel.host) {
          this.tunnelState.enabled = true;
          this.stopTunnel();
          this.startTunnelLoop(0);
        } else {
          this.tunnelState.enabled = false;
          this.stopTunnel();
        }
        if (this.outbound) {
          try { this.outbound.terminate(); } catch { /* ignore */ }
        }
      }
      // Notify currently connected peers of updated identity and local folders immediately
      if (this.sockets && this.sockets.size > 0) {
        const hello = this.helloFrame();
        for (const sock of this.sockets) {
          if (sock && sock.readyState === WebSocket.OPEN) {
            this.sendTo(sock, hello);
          }
        }
        for (const folder of updatedFolders) {
          this.sendFrame({ type: 'workspace.upsert', folder });
        }
      }
      this.refreshLinkStatus();
      this.emitUi({ type: 'snapshot' });
      return {
        saved: true,
        reconnected: needReconnect,
        role: this.role,
        instanceId: this.instanceId,
        displayName: this.displayName,
        tokenConfigured: Boolean(this.tokenConfigured),
        ...(generatedToken ? { generatedToken } : {}),
      };
    }
    if (action === 'remove_node') {
      const targetId = typeof body.instanceId === 'string' ? body.instanceId.trim() : '';
      if (!targetId) throw new Error('缺少节点 ID');
      if (targetId === this.instanceId) throw new Error('不能移除本机节点');
      const existing = this.nodes.get(targetId);
      if (existing && existing.online) throw new Error('该节点当前在线，不能移除');
      this.nodes.delete(targetId);
      this.cancelPeerOfflineCleanup(targetId);
      const removedFolderKeys = [];
      for (const [fKey, f] of [...this.folders.entries()]) {
        if (f && f.hostId === targetId) {
          this.folders.delete(fKey);
          this.lastBroadcastFolderHash?.delete?.(fKey);
          removedFolderKeys.push(fKey);
          await this.deleteProxyWorkspace(fKey).catch(() => {});
        }
      }
      let memRemoved = false;
      for (const [mKey, m] of [...this.memoryIndex.entries()]) {
        if (m && !m.shared && m.hostId === targetId) {
          this.memoryIndex.delete(mKey);
          this.memorySent.delete(mKey);
          memRemoved = true;
        }
      }
      try {
        const ghostMemDir = join(this.memoryDir, 'hosts', safeName(targetId, 'node'));
        if (existsSync(ghostMemDir) && isPathInside(this.memoryDir, ghostMemDir)) {
          rmSync(ghostMemDir, { recursive: true, force: true });
        }
      } catch { /* ignore */ }
      if (memRemoved) this.buildMemoryPrompt({ force: true });
      this.dirtyState = true;
      this.schedulePersist();
      this.emitUi({ type: 'snapshot' });
      return { removed: true, instanceId: targetId, removedFolders: removedFolderKeys };
    }
    if (action === 'reconnect') {
      if (this.tunnelState?.enabled && !this.link.online) {
        this.stopTunnel();
        this.startTunnelLoop(0);
      }
      const ws = this.outbound;
      if (ws) { try { ws.terminate(); } catch { /* ignore */ } }
      return { reconnecting: true };
    }
    if (action === 'create_folder') {
      const path = String(body.path || '').trim();
      const title = String(body.title || '').trim();
      if (!path) throw new Error('请填写文件夹路径');
      if (body.hostId && body.hostId !== this.instanceId) {
        return await this.rpc('folder.create', { path, title });
      }
      return await this.createFolderOnLocal({ path, title });
    }
    if (action === 'rename_folder') {
      const folder = this.folders.get(body.folderKey);
      if (!folder) throw new Error('文件夹不存在');
      if (folder.hostId !== this.instanceId) {
        return await this.rpc('folder.rename', { folderKey: body.folderKey, title: body.title });
      }
      return await this.renameFolderOnLocal(folder, String(body.title || '').trim());
    }
    if (action === 'respond_prompt') {
      const promptId = String(body.promptId || '').trim();
      const sessionId = String(body.sessionId || '').trim();
      const callId = String(body.callId || '').trim();
      const kind = body.kind === 'approval' ? 'approval' : 'question';
      if (!promptId && !(sessionId && callId)) throw new Error('缺少弹窗标识');
      const remote = promptId ? this.remotePrompts.get(promptId) : [...this.remotePrompts.values()].find((p) => p.sessionId === sessionId && (!callId || p.callId === callId));
      if (remote && remote.hostId && remote.hostId !== this.instanceId) {
        const res = await this.rpc('prompt.respond', {
          promptId: remote.promptId,
          sessionId: remote.sessionId || sessionId,
          callId: remote.callId || callId,
          kind: remote.kind || kind,
          answer: body.answer,
          outcome: body.outcome,
        }, 20000, remote.hostId);
        this.remotePrompts.delete(remote.promptId);
        this.emitUi({ type: 'prompt.close', promptId: remote.promptId, sessionId: remote.sessionId || sessionId });
        this.emitSnapshotDebounced();
        return res;
      }
      return await this.respondToLocalPrompt({
        promptId,
        sessionId,
        callId,
        kind,
        answer: body.answer,
        outcome: body.outcome,
      });
    }
    if (action === 'test_connection') {
      return await this.testConnectionDiagnostic({
        hubOrigin: body.hubOrigin !== undefined ? String(body.hubOrigin).trim() : (this.hubOrigin || this.peerOrigin),
        token: typeof body.token === 'string' && body.token.trim() ? body.token.trim() : '',
      });
    }
    if (action === 'sync_global_instructions') {
      if (body.enabled !== undefined) {
        const diskCfg = readJsonFile(this.configFile, {});
        const nextVal = Boolean(body.enabled);
        writeJsonAtomic(this.configFile, { ...diskCfg, syncGlobalInstructions: nextVal });
        this.config.syncGlobalInstructions = nextVal;
      }
      await this.scanGlobalInstructions({ broadcast: true, force: true });
      const ws = this.primarySocket();
      if (ws && this.config.syncGlobalInstructions !== false) {
        this.sendTo(ws, { type: 'instructions.request' });
      }
      this.emitUi({ type: 'snapshot' });
      return { ok: true, globalInstructions: this.globalInstructions, enabled: this.config.syncGlobalInstructions !== false };
    }
    if (action === 'sync_global_model_prefs') {
      if (body.enabled !== undefined) {
        const diskCfg = readJsonFile(this.configFile, {});
        const nextVal = Boolean(body.enabled);
        writeJsonAtomic(this.configFile, { ...diskCfg, syncGlobalModelPrefs: nextVal });
        this.config.syncGlobalModelPrefs = nextVal;
      }
      await this.refreshGlobalModelPrefs({ broadcast: true, force: true });
      this.emitUi({ type: 'snapshot' });
      return { ok: true, globalModelPrefs: this.globalModelPrefs, enabled: this.config.syncGlobalModelPrefs !== false };
    }
    throw new Error(`不支持的 action: ${action}`);
  }

  async createFolderOnLocal({ path, title }) {
    const controller = this.ctx.get('workspaceController');
    if (!controller) throw new Error('当前 DSH 未挂载工作区服务');
    const absolute = normalizeFsPath(path);
    if (!isAbsolute(absolute)) throw new Error('文件夹路径必须是绝对路径');
    ensureDir(absolute);
    const result = await controller.create({ path: absolute });
    const workspaceId = result?.workspace?.workspaceId;
    if (workspaceId && title) {
      try { await controller.rename({ workspaceId, title: normalizeTitle(title, 60) }); } catch (error) {
        this.log('warn', `rename new folder: ${statusOfError(error)}`);
      }
    }
    await this.refreshLocalSnapshot({ broadcast: true });
    const key = `${this.instanceId}:${workspaceId}`;
    return { folderKey: key, workspaceId, hostId: this.instanceId, path: absolute, title: title || basename(absolute) };
  }

  async renameFolderOnLocal(folder, title) {
    if (!title) throw new Error('请填写文件夹名称');
    const controller = this.ctx.get('workspaceController');
    if (!controller || !folder.workspaceId) throw new Error('当前 DSH 未挂载工作区服务');
    await controller.rename({ workspaceId: folder.workspaceId, title: normalizeTitle(title, 60) });
    await this.refreshLocalSnapshot({ broadcast: true });
    return { folderKey: folder.key, title };
  }

  // ---------------------------------------------------------------------------
  // Local task operations and peer RPC
  // ---------------------------------------------------------------------------

  isNewerOwnership(incoming, existing) {
    if (!existing) return true;
    const inEpoch = Number(incoming?.ownerEpoch || 0);
    const exEpoch = Number(existing?.ownerEpoch || 0);
    if (inEpoch !== exEpoch) return inEpoch > exEpoch;
    return Number(incoming?.ownerChangedAt || 0) > Number(existing?.ownerChangedAt || 0);
  }

  closeUnfinishedTurnOnLocalSession(session) {
    if (!session || typeof session.append !== 'function') return;
    let existingLog = [];
    try {
      existingLog = typeof session.snapshotEvents === 'function'
        ? (session.snapshotEvents() || [])
        : (Array.isArray(session.log) ? session.log : []);
    } catch { return; }
    let openTurn = null;
    let openStep = null;
    const toolLifecycles = new Map();
    for (const ex of existingLog) {
      if (!ex || typeof ex.type !== 'string') continue;
      const d = ex.data || {};
      if (ex.type === 'turn/start' && Number.isSafeInteger(d.turn)) {
        openTurn = d.turn;
        openStep = null;
        toolLifecycles.clear();
      } else if (ex.type === 'turn/end') {
        openTurn = null;
        openStep = null;
        toolLifecycles.clear();
      } else if (ex.type === 'step/start' && Number.isSafeInteger(d.step)) {
        openStep = d.step;
        toolLifecycles.clear();
      } else if (ex.type === 'step/end') {
        openStep = null;
        toolLifecycles.clear();
      } else if (ex.type === 'assistant/message') {
        const blocks = Array.isArray(d.message?.content) ? d.message.content : [];
        for (const b of blocks) {
          if (b && b.type === 'tool-call' && typeof b.id === 'string' && !toolLifecycles.has(b.id)) {
            toolLifecycles.set(b.id, { state: 'advertised', name: b.name, arguments: b.arguments, turn: openTurn, step: openStep });
          }
        }
      } else if (ex.type === 'tool/call' && typeof d.callId === 'string') {
        const lc = toolLifecycles.get(d.callId);
        if (lc) { lc.state = 'called'; lc.turn = openTurn; lc.step = openStep; }
      } else if (ex.type === 'tool/result') {
        const cid = d.message?.toolCallId || d.message?.source?.callId;
        const lc = typeof cid === 'string' ? toolLifecycles.get(cid) : undefined;
        if (lc) lc.state = 'resolved';
      }
    }
    if (openTurn === null) return;
    const safeAppend = (type, data, opts) => {
      try {
        if (opts) session.append(type, data, opts);
        else session.append(type, data);
        return true;
      } catch (err) {
        this.log('warn', `failover close append rejected ${session.id || ''} type=${type}: ${statusOfError(err)}`);
        return false;
      }
    };
    for (const [callId, lc] of toolLifecycles.entries()) {
      if (lc.state === 'resolved') continue;
      const t = lc.turn ?? openTurn ?? 1;
      const s = lc.step ?? openStep ?? 1;
      if (lc.state === 'advertised') {
        safeAppend('tool/call', {
          turn: t,
          step: s,
          callId,
          name: typeof lc.name === 'string' ? lc.name : 'tool',
          arguments: lc.arguments !== undefined ? lc.arguments : '{}',
        });
        lc.state = 'called';
      }
      if (lc.state === 'called') {
        safeAppend('tool/result', {
          turn: t,
          step: s,
          message: {
            role: 'tool',
            source: { kind: 'tool', callId },
            toolCallId: callId,
            content: [{ type: 'text', text: '[原主机离线，已切换至本机继续执行]' }],
            isError: false,
            id: `sync-failover-${callId}-${Date.now()}`,
          },
        }, { surfaceOp: 'append' });
        lc.state = 'resolved';
      }
    }
    if (openStep !== null) safeAppend('step/end', { turn: openTurn, step: openStep });
    safeAppend('turn/end', { turn: openTurn, reason: { kind: 'abandoned' } });
  }

  async takeOverSessionLocally(sessionId, route, promptText = '') {
    let session = null;
    try {
      session = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session || null;
      if (!session && typeof this.ctx.get?.('agents')?.resume === 'function') {
        const res = await this.ctx.get('agents').resume(sessionId);
        session = res?.session || res?.agent?.session || this.ctx.get?.('sessions')?.get?.(sessionId) || null;
      }
    } catch { /* ignore */ }
    if (session) this.closeUnfinishedTurnOnLocalSession(session);
    const existing = this.sessions.get(sessionId) || route?.remoteSession || null;
    const baseSeq = Number.isFinite(Number(session?.seq)) ? Number(session.seq) : -1;
    const prevOwner = existing?.hostId || route?.proxy?.hostId || '';
    const prevOwnerLabel = existing?.hostLabel || route?.proxy?.hostLabel || this.nodes.get(prevOwner)?.displayName || prevOwner;
    this.mirrorSessionIds.delete(sessionId);
    this.takenOverLocalIds.add(sessionId);
    this.mirroredRemoteSeq.delete(sessionId);
    this.mirrorCursorState.delete(sessionId);
    this.activeStreams.delete(sessionId);
    this.emittedMirrorRunning.delete(sessionId);
    this.removeSessionCacheFile(sessionId);
    const summary = {
      ...(existing || {}),
      id: sessionId,
      title: existing?.title || truncate(promptText || '附件任务', 40),
      hostId: this.instanceId,
      hostLabel: this.displayName,
      isLocal: true,
      folderKey: existing?.folderKey || route?.proxy?.folderKey || `${this.instanceId}:unfiled`,
      folderTitle: existing?.folderTitle || route?.proxy?.title || '',
      cwd: session?.header?.cwd || route?.proxy?.localProxyPath || existing?.cwd || '',
      createdAt: Number(existing?.createdAt ?? now()),
      updatedAt: now(),
      running: true,
      blank: false,
      offlineInterrupted: false,
      lastSeq: baseSeq,
      ownerEpoch: Number(existing?.ownerEpoch || 0) + 1,
      ownerChangedAt: now(),
      takenOverFrom: prevOwner,
      takenOverFromLabel: prevOwnerLabel,
      takeoverBaseSeq: baseSeq,
      pinned: existing?.pinned ?? this.isPinnedSession(sessionId),
      origin: existing?.origin || 'failover',
    };
    this.sessions.set(sessionId, summary);
    this.historySynced.set(sessionId, baseSeq);
    this.emitUi({ type: 'session.upsert', session: summary });
    this.emitUi({ type: 'snapshot' });
    this.schedulePersist();
    this.log('info', `took over offline session ${sessionId} from ${prevOwner || '?'} (epoch=${summary.ownerEpoch} baseSeq=${baseSeq})`);
    return baseSeq;
  }

  rollbackLocalTakeover(sessionId, snapshotBefore, wasMirror) {
    if (snapshotBefore) this.sessions.set(sessionId, snapshotBefore);
    else this.sessions.delete(sessionId);
    if (wasMirror) this.mirrorSessionIds.add(sessionId);
    else this.mirrorSessionIds.delete(sessionId);
    if (snapshotBefore && snapshotBefore.hostId === this.instanceId && (snapshotBefore.takenOverFrom || Number(snapshotBefore.ownerEpoch || 0) > 0)) {
      this.takenOverLocalIds.add(sessionId);
    } else {
      this.takenOverLocalIds.delete(sessionId);
    }
    this.emitUi({ type: 'snapshot' });
    this.schedulePersist();
  }

  resolveRemoteRouteForSessionId(sessionId) {
    if (!sessionId) return null;
    if (this.takenOverLocalIds.has(sessionId)) return null;
    const rs = this.sessions.get(sessionId);
    if (rs && rs.hostId && rs.hostId === this.instanceId) return null;
    if (rs && rs.hostId && rs.hostId !== this.instanceId) {
      const proxy = this.proxyWorkspacesByFolderKey.get(rs.folderKey)
        || [...this.proxyWorkspacesByFolderKey.values()].find((p) => p.hostId === rs.hostId)
        || null;
      return { kind: 'remote-session', remoteSession: rs, proxy };
    }
    try {
      const registry = this.ctx.workspaceRegistry;
      if (registry) {
        for (const [wsId, folderKey] of this.proxyFolderByWorkspaceId.entries()) {
          const ws = registry.get(wsId);
          if (ws?.sessionIds?.includes?.(sessionId)) {
            const proxy = this.proxyWorkspacesByFolderKey.get(folderKey);
            if (proxy) return { kind: 'proxy-workspace', remoteSession: null, proxy };
          }
        }
      }
    } catch { /* ignore */ }
    try {
      const s = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      const cwd = s?.header?.cwd;
      if (cwd && this.isRemoteProxyPath(cwd)) {
        const key = this.proxyFolderByPath.get(this.normFs(cwd));
        const proxy = key ? this.proxyWorkspacesByFolderKey.get(key) : [...this.proxyWorkspacesByFolderKey.values()][0];
        if (proxy) return { kind: 'proxy-workspace', remoteSession: null, proxy };
      }
    } catch { /* ignore */ }
    return null;
  }

  async serializePromptContentForPeer(sessionId, content) {
    if (!Array.isArray(content)) return [];
    const out = [];
    const maxBytes = MAX_SYNC_FILE_BYTES;
    const fileUploads = this.ctx.get?.('fileUploads');
    const attachments = this.ctx.get?.('attachments');
    const agents = this.ctx.get?.('agents');
    let agent = agents?.get?.(sessionId);
    if (!agent && typeof agents?.resume === 'function' && content.some((p) => p && typeof p === 'object' && p.receiptId)) {
      try { agent = await agents.resume(sessionId); } catch { /* ignore */ }
    }
    const readAttachmentBytes = (ref, preferBucket) => {
      const otherBucket = preferBucket === 'objects' ? 'file-objects' : 'objects';
      if (ref?.attachmentId) {
        if (attachments && typeof attachments.fileHostPath === 'function' && ref.name) {
          try {
            const hp = attachments.fileHostPath(ref);
            if (hp && existsSync(hp)) {
              const st = statSync(hp);
              if (st.isFile() && st.size >= 0 && st.size <= maxBytes) return { buf: readFileSync(hp), srcPath: hp };
            }
          } catch { /* ignore */ }
        }
        for (const b of [preferBucket, otherBucket]) {
          const obj = this.attachmentPath(ref.attachmentId, b);
          if (obj && existsSync(obj)) {
            const st = statSync(obj);
            if (st.isFile() && st.size >= 0 && st.size <= maxBytes) return { buf: readFileSync(obj), srcPath: obj };
          }
        }
      }
      if (typeof ref?.path === 'string' && existsSync(ref.path)) {
        const st = statSync(ref.path);
        if (st.isFile() && st.size >= 0 && st.size <= maxBytes) return { buf: readFileSync(ref.path), srcPath: ref.path };
      }
      return null;
    };

    for (const part of content) {
      if (!part || typeof part !== 'object') continue;
      if (part.type === 'text') {
        const t = String(part.text ?? '');
        if (t.length > 0) out.push({ type: 'text', text: t });
      } else if (part.type === 'image' || part.type === 'file') {
        try {
          if (part.type === 'image' && typeof part.data === 'string' && part.data.length > 0) {
            out.push({
              type: 'image-inline',
              mediaType: part.mediaType || 'image/png',
              name: part.name || 'image.png',
              dataBase64: part.data,
            });
            continue;
          }
          let staged = null;
          if (part.receiptId && fileUploads && agent && typeof fileUploads.resolve === 'function') {
            staged = fileUploads.resolve(agent, part.receiptId) || null;
          }
          const ref = staged?.attachment || staged?.file || part.attachment || (part.attachmentId ? part : (staged && typeof staged === 'object' ? staged : null));
          const mediaType = String(ref?.mediaType || part.mediaType || '');
          const isImg = staged?.type === 'image' || part.type === 'image' || /^image\//i.test(mediaType);
          const loaded = ref ? readAttachmentBytes(ref, isImg ? 'objects' : 'file-objects') : null;
          if (loaded) {
            if (isImg) {
              out.push({
                type: 'image-inline',
                mediaType: mediaType || 'image/png',
                name: ref?.name || part.name || basename(loaded.srcPath) || 'image.png',
                dataBase64: loaded.buf.toString('base64'),
              });
            } else {
              out.push({
                type: 'file-inline',
                name: ref?.name || part.name || basename(loaded.srcPath) || 'attachment.bin',
                mediaType: mediaType || 'application/octet-stream',
                bytes: loaded.buf.length,
                dataBase64: loaded.buf.toString('base64'),
              });
            }
          } else {
            this.log('warn', `serializePromptContentForPeer unresolved ${part.type} part (receiptId=${part.receiptId || ''} attachmentId=${ref?.attachmentId || ''})`);
          }
        } catch (err) {
          this.log('warn', `serialize ${part.type} attachment failed: ${statusOfError(err)}`);
        }
      }
    }
    return out;
  }

  async restorePromptContentFromPeer(sessionId, wireContent, fallbackText = '') {
    const attachments = this.ctx.get?.('attachments');
    const fileUploads = this.ctx.get?.('fileUploads');
    const agents = this.ctx.get?.('agents');
    let agent = sessionId ? agents?.get?.(sessionId) : null;
    if (!agent && sessionId && typeof agents?.resume === 'function' && Array.isArray(wireContent) && wireContent.some((p) => p?.type === 'file-inline')) {
      try { agent = await agents.resume(sessionId); } catch { /* ignore */ }
    }
    const out = [];
    if (Array.isArray(wireContent) && wireContent.length > 0) {
      for (const part of wireContent) {
        if (!part || typeof part !== 'object') continue;
        if (part.type === 'text') {
          out.push({ type: 'text', text: String(part.text ?? '') });
        } else if (part.type === 'image-inline' && typeof part.dataBase64 === 'string' && part.dataBase64.length > 0) {
          out.push({
            type: 'image',
            mediaType: part.mediaType || 'image/png',
            data: part.dataBase64,
          });
        } else if (part.type === 'image') {
          if (typeof part.data === 'string' && part.data.length > 0) {
            out.push({ type: 'image', mediaType: part.mediaType || 'image/png', data: part.data });
          } else {
            out.push(part);
          }
        } else if (part.type === 'file-inline' && typeof part.dataBase64 === 'string') {
          const name = String(part.name || 'attachment.bin');
          if (fileUploads && agent && typeof fileUploads.upload === 'function') {
            try {
              const uploaded = await fileUploads.upload(agent, { data: part.dataBase64, name }, AbortSignal.timeout(30000));
              if (uploaded && uploaded.receiptId) {
                out.push({ type: 'file', receiptId: uploaded.receiptId });
                continue;
              }
            } catch (err) {
              this.log('warn', `fileUploads.upload failed for ${name}: ${statusOfError(err)}`);
            }
          }
          // Fallback: save directly into DSH's file-objects + files alias and reference via text
          const buf = Buffer.from(part.dataBase64, 'base64');
          const digest = createHash('sha256').update(buf).digest('hex');
          const objPath = this.attachmentPath(digest, 'file-objects');
          const aliasPath = this.attachmentFileAliasPath(digest, name);
          if (objPath) { ensureDir(dirname(objPath)); writeFileAtomic(objPath, buf); }
          if (aliasPath) { ensureDir(dirname(aliasPath)); writeFileAtomic(aliasPath, buf); }
          if (attachments && typeof attachments.saveFile === 'function') {
            try { await attachments.saveFile({ data: new Uint8Array(buf), name }); } catch { /* ignore */ }
          }
          out.push({ type: 'text', text: `[已同步附件文件：${name} (${buf.length} bytes)，路径：${aliasPath || objPath}]` });
        }
      }
    }
    if (out.length === 0 && typeof fallbackText === 'string' && fallbackText.trim().length > 0) {
      out.push({ type: 'text', text: fallbackText.trim() });
    }
    return out;
  }

  normalizeModelSelection(raw) {
    if (!isObject(raw)) return null;
    const provider = typeof raw.provider === 'string' ? raw.provider.trim() : '';
    const model = typeof raw.model === 'string' ? raw.model.trim() : '';
    if (!provider || !model) return null;
    const out = { provider, model };
    if (typeof raw.reasoningEffort === 'string' && raw.reasoningEffort.trim()) {
      out.reasoningEffort = raw.reasoningEffort.trim();
    }
    return out;
  }

  readSessionModelSelection(sessionId) {
    if (!sessionId) return null;
    const cached = this.selectedModelBySession.get(sessionId);
    if (cached) return cached;
    try {
      const session = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      if (session) {
        const projSvc = this.ctx.get?.('sessionProjections');
        const ms = typeof projSvc?.stateOf === 'function' ? projSvc.stateOf(session, 'modelSelection') : null;
        const picked = this.normalizeModelSelection(ms?.pending) || this.normalizeModelSelection(ms?.lastUsed);
        if (picked) return picked;
      }
    } catch { /* ignore */ }
    return null;
  }

  readSessionPermissionPreset(sessionId) {
    if (!sessionId) return null;
    try {
      const session = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      if (!session) return null;
      const pp = this.ctx.get?.('permissionPresets');
      if (pp && typeof pp.current === 'function') {
        const cur = pp.current(session);
        if (typeof cur === 'string' && cur.trim() && cur !== 'custom') return cur.trim();
      }
      const projSvc = this.ctx.get?.('sessionProjections');
      const view = typeof projSvc?.viewOf === 'function' ? projSvc.viewOf(session, 'permissions') : null;
      if (typeof view?.currentValue === 'string' && view.currentValue.trim() && view.currentValue !== 'custom') {
        return view.currentValue.trim();
      }
      const st = typeof projSvc?.stateOf === 'function' ? projSvc.stateOf(session, 'permissions') : null;
      if (typeof st?.preset === 'string' && st.preset.trim() && st.preset !== 'custom') return st.preset.trim();
    } catch { /* ignore */ }
    return null;
  }

  installNativeRouteHooks() {
    const sc = this.ctx.sessionController;
    if (!sc || typeof sc.prompt !== 'function' || this.nativeRouteRestore) return;
    const origPrompt = sc.prompt.bind(sc);
    const origCancel = typeof sc.cancel === 'function' ? sc.cancel.bind(sc) : null;
    const origRename = typeof sc.rename === 'function' ? sc.rename.bind(sc) : null;
    const origSelectModel = typeof sc.selectModel === 'function' ? sc.selectModel.bind(sc) : null;
    const origList = typeof sc.list === 'function' ? sc.list.bind(sc) : null;
    const origState = typeof sc.state === 'function' ? sc.state.bind(sc) : null;
    const listStateObj = sc.listState && typeof sc.listState.summaryFor === 'function' ? sc.listState : null;
    const origSummaryFor = listStateObj ? listStateObj.summaryFor.bind(listStateObj) : null;
    const wc = this.ctx.get?.('workspaceController');
    const origPinSession = wc && typeof wc.pinSession === 'function' ? wc.pinSession.bind(wc) : null;
    const origUnpinSession = wc && typeof wc.unpinSession === 'function' ? wc.unpinSession.bind(wc) : null;
    const origArchiveSession = wc && typeof wc.archiveSession === 'function' ? wc.archiveSession.bind(wc) : null;
    const origUnarchiveSession = wc && typeof wc.unarchiveSession === 'function' ? wc.unarchiveSession.bind(wc) : null;
    const origArchiveAllSessions = wc && typeof wc.archiveAllSessions === 'function' ? wc.archiveAllSessions.bind(wc) : null;
    const origInsertBefore = wc && typeof wc.insertBefore === 'function' ? wc.insertBefore.bind(wc) : null;
    const origInsertSessionBefore = wc && typeof wc.insertSessionBefore === 'function' ? wc.insertSessionBefore.bind(wc) : null;
    const pp = this.ctx.get?.('permissionPresets');
    const origSetPreset = pp && typeof pp.setPreset === 'function' ? pp.setPreset.bind(pp) : null;
    const sq = this.ctx.get?.('sessionQuery');
    const origObserveSession = sq && typeof sq.observeSession === 'function' ? sq.observeSession.bind(sq) : null;
    const self = this;

    if (origObserveSession) {
      sq.observeSession = async function patchedObserveSession(sessionId, ...rest) {
        try {
          return await origObserveSession(sessionId, ...rest);
        } catch (err) {
          const msg = statusOfError(err);
          const summary = typeof sessionId === 'string' ? self.sessions.get(sessionId) : null;
          const isRemote = Boolean(summary && summary.hostId && summary.hostId !== self.instanceId);
          if (isRemote && /corrupt|SessionFormatError/i.test(msg)
            && !self.materializingSessions.has(sessionId)
            && !self.healingCorruptMirrors.has(sessionId)) {
            self.healingCorruptMirrors.add(sessionId);
            try {
              self.log('warn', `auto-healing corrupt mirror ${sessionId} on observeSession: ${msg}`);
              self.removeMirrorSessionDirs(sessionId);
              self.mirroredRemoteSeq.delete(sessionId);
              self.mirrorCursorState.delete(sessionId);
              self.schedulePersist();
              await self.materializeRemoteSession(sessionId);
              return await origObserveSession(sessionId, ...rest);
            } finally {
              self.healingCorruptMirrors.delete(sessionId);
            }
          }
          throw err;
        }
      };
    }

    if (origList) {
      sc.list = async function patchedList(request, signal) {
        const res = await origList(request, signal);
        const patchItem = (item) => {
          if (!item || typeof item.sessionId !== 'string') return item;
          const r = self.isRemoteSessionRunning(item.sessionId);
          return (r !== undefined && item.running !== r) ? { ...item, running: r } : item;
        };
        if (Array.isArray(res)) return res.map(patchItem);
        if (res && Array.isArray(res.items)) return { ...res, items: res.items.map(patchItem) };
        return res;
      };
    }
    if (origSummaryFor) {
      listStateObj.summaryFor = function patchedSummaryFor(session) {
        const s = origSummaryFor(session);
        if (s && typeof s.sessionId === 'string') {
          const r = self.isRemoteSessionRunning(s.sessionId);
          if (r !== undefined && s.running !== r) return { ...s, running: r };
        }
        return s;
      };
    }
    if (origState) {
      sc.state = async function patchedState(request, signal) {
        const st = await origState(request, signal);
        if (st && typeof request?.sessionId === 'string') {
          const r = self.isRemoteSessionRunning(request.sessionId);
          if (r !== undefined && st.running !== r) return { ...st, running: r };
        }
        return st;
      };
    }

    if (origPinSession) {
      wc.pinSession = async function patchedPinSession(request) {
        const res = await origPinSession(request);
        const sessionId = request?.sessionId;
        if (sessionId && !self.applyingPinSessions.has(sessionId)) {
          const route = self.resolveRemoteRouteForSessionId(sessionId);
          if (route && route.remoteSession && self.link.online) {
            void self.rpc('task.pin', { sessionId, pinned: true }, 15000)
              .catch((err) => self.log('warn', `forward pinSession (${sessionId}): ${statusOfError(err)}`));
          } else {
            void self.refreshLocalSnapshot({ broadcast: true });
          }
          self.broadcastPinOrder();
        }
        return res;
      };
    }
    if (origUnpinSession) {
      wc.unpinSession = async function patchedUnpinSession(request) {
        const res = await origUnpinSession(request);
        const sessionId = request?.sessionId;
        if (sessionId && !self.applyingPinSessions.has(sessionId)) {
          const route = self.resolveRemoteRouteForSessionId(sessionId);
          if (route && route.remoteSession && self.link.online) {
            void self.rpc('task.pin', { sessionId, pinned: false }, 15000)
              .catch((err) => self.log('warn', `forward unpinSession (${sessionId}): ${statusOfError(err)}`));
          } else {
            void self.refreshLocalSnapshot({ broadcast: true });
          }
          self.broadcastPinOrder();
        }
        return res;
      };
    }

    if (origArchiveSession) {
      wc.archiveSession = async function patchedArchiveSession(request) {
        const sessionId = typeof request === 'string' ? request : request?.sessionId;
        const route = sessionId ? self.resolveRemoteRouteForSessionId(sessionId) : null;
        const res = await origArchiveSession(request);
        if (sessionId && !self.applyingArchiveSessions.has(sessionId)) {
          if (route && route.remoteSession) {
            self.sessions.delete(sessionId);
            self.historySynced.delete(sessionId);
            self.historyState.delete(sessionId);
            self.removeSessionCacheFile(sessionId);
            self.emitUi({ type: 'session.remove', sessionId });
            self.schedulePersist();
            if (self.link.online) {
              void self.rpc('task.archive', { sessionId }, 15000)
                .catch((err) => self.log('warn', `forward archiveSession (${sessionId}): ${statusOfError(err)}`));
            }
          } else {
            void self.refreshLocalSnapshot({ broadcast: true });
          }
        }
        return res;
      };
    }

    if (origUnarchiveSession) {
      wc.unarchiveSession = async function patchedUnarchiveSession(request) {
        const sessionId = typeof request === 'string' ? request : request?.sessionId;
        const route = sessionId ? self.resolveRemoteRouteForSessionId(sessionId) : null;
        const res = await origUnarchiveSession(request);
        if (sessionId && !self.applyingArchiveSessions.has(sessionId)) {
          if (route && route.remoteSession && self.isNodeOnline(route.remoteSession.hostId)) {
            void self.rpc('task.unarchive', { sessionId }, 15000, route.remoteSession.hostId)
              .catch((err) => self.log('warn', `forward unarchiveSession (${sessionId}): ${statusOfError(err)}`));
          } else {
            if (self.link.online) self.sendFrame({ type: 'session.unarchive', sessionId });
            void self.refreshLocalSnapshot({ broadcast: true });
          }
        }
        return res;
      };
    }

    if (origArchiveAllSessions) {
      wc.archiveAllSessions = async function patchedArchiveAllSessions(request) {
        const workspaceId = typeof request === 'string' ? request : request?.workspaceId;
        const res = await origArchiveAllSessions(request);
        if (workspaceId && !self.applyingArchiveSessions.has(`ws:${workspaceId}`)) {
          const proxyKey = self.proxyFolderByWorkspaceId.get(workspaceId);
          const remoteFolder = proxyKey ? self.folders.get(proxyKey) : null;
          if (remoteFolder && remoteFolder.hostId !== self.instanceId && self.isNodeOnline(remoteFolder.hostId)) {
            void self.rpc('folder.archiveAll', { folderKey: remoteFolder.key }, 20000, remoteFolder.hostId)
              .catch((err) => self.log('warn', `forward archiveAllSessions (${remoteFolder.key}): ${statusOfError(err)}`));
          } else {
            const archivedIds = Array.isArray(res?.archived) ? res.archived : [];
            for (const sid of archivedIds) {
              if (typeof sid !== 'string') continue;
              self.sessions.delete(sid);
              self.historySynced.delete(sid);
              self.historyState.delete(sid);
              self.removeSessionCacheFile(sid);
              if (self.link.online) self.sendFrame({ type: 'session.remove', sessionId: sid });
              self.emitUi({ type: 'session.remove', sessionId: sid });
            }
            void self.refreshLocalSnapshot({ broadcast: true });
          }
        }
        return res;
      };
    }

    if (origInsertBefore) {
      wc.insertBefore = async function patchedInsertBefore(request) {
        const res = await origInsertBefore(request);
        if (!self.applyingOrderSync) {
          self.captureAndBroadcastFolderOrder();
        }
        return res;
      };
    }

    if (origInsertSessionBefore) {
      wc.insertSessionBefore = async function patchedInsertSessionBefore(request) {
        const res = await origInsertSessionBefore(request);
        if (!self.applyingOrderSync && request?.workspaceId) {
          self.captureAndBroadcastSessionOrder(request.workspaceId, request.sessionId, request.beforeSessionId);
        }
        return res;
      };
    }

    if (wc && typeof wc.rename === 'function') {
      const origWcRename = wc.rename.bind(wc);
      wc.rename = async function patchedWcRename(request) {
        const wsId = request?.workspaceId;
        const title = typeof request?.title === 'string' ? request.title.trim() : '';
        const folderKey = wsId ? self.proxyFolderByWorkspaceId.get(wsId) : null;
        const remoteFolder = folderKey ? self.folders.get(folderKey) : null;
        const res = await origWcRename(request);
        if (remoteFolder && remoteFolder.hostId !== self.instanceId && title) {
          remoteFolder.title = title;
          self.emitUi({ type: 'snapshot' });
          if (self.isNodeOnline(remoteFolder.hostId)) {
            void self.rpc('folder.rename', { folderKey: remoteFolder.key, title }, 15000, remoteFolder.hostId)
              .catch((err) => self.log('warn', `forward folder.rename (${remoteFolder.key}): ${statusOfError(err)}`));
          }
        } else {
          void self.refreshLocalSnapshot({ broadcast: true });
        }
        return res;
      };
    }

    if (origRename) {
      sc.rename = async function patchedRename(request, signal) {
        if (request && request._dshSyncBypass) {
          const clean = { ...request };
          delete clean._dshSyncBypass;
          return origRename(clean, signal);
        }
        const sessionId = request?.sessionId;
        const title = request?.title;
        const res = await origRename(request, signal);
        if (sessionId && typeof title === 'string') {
          const route = self.resolveRemoteRouteForSessionId(sessionId);
          if (route && route.remoteSession && self.link.online) {
            const s = self.sessions.get(sessionId);
            if (s) { s.title = title; self.emitUi({ type: 'session.upsert', session: s }); self.schedulePersist(); }
            void self.rpc('task.rename', { sessionId, title }, 15000)
              .catch((err) => self.log('warn', `forward rename (${sessionId}): ${statusOfError(err)}`));
          } else {
            void self.refreshLocalSnapshot({ broadcast: true });
          }
        }
        return res;
      };
    }

    if (origSetPreset) {
      pp.setPreset = async function patchedSetPreset(request) {
        if (request && request._dshSyncBypass) {
          const clean = { ...request };
          delete clean._dshSyncBypass;
          return origSetPreset(clean);
        }
        const sessionId = request?.sessionId;
        const preset = request?.preset;
        if (sessionId && !self.ctx.get?.('sessions')?.get?.(sessionId)) {
          try {
            const agents = self.ctx.sessionController?.agents;
            if (agents && typeof agents.resume === 'function') await agents.resume(sessionId);
          } catch { /* ignore */ }
        }
        const res = await origSetPreset(request);
        if (sessionId && typeof preset === 'string' && !self.applyingPermissionSessions.has(sessionId)) {
          const route = self.resolveRemoteRouteForSessionId(sessionId);
          if (route && route.remoteSession && self.link.online) {
            void self.rpc('task.setPermission', { sessionId, preset }, 15000)
              .catch((err) => self.log('warn', `forward setPermission (${sessionId}): ${statusOfError(err)}`));
          }
        }
        return res;
      };
    }

    if (origSelectModel) {
      sc.selectModel = async function patchedSelectModel(request, signal) {
        if (request && request._dshSyncBypass) {
          const clean = { ...request };
          delete clean._dshSyncBypass;
          return origSelectModel(clean, signal);
        }
        const sessionId = request?.sessionId;
        const normalized = self.normalizeModelSelection(request);
        const res = await origSelectModel(request, signal);
        if (sessionId && normalized) {
          self.selectedModelBySession.set(sessionId, normalized);
          const route = self.resolveRemoteRouteForSessionId(sessionId);
          if (route && route.remoteSession && self.link.online) {
            void self.rpc('task.selectModel', { sessionId, ...normalized }, 15000)
              .catch((err) => self.log('warn', `forward selectModel failed (${sessionId}): ${statusOfError(err)}`));
          }
        }
        return res;
      };
    }

    sc.prompt = async function patchedPrompt(request, signal) {
      if (request && request._dshSyncBypass) {
        const clean = { ...request };
        delete clean._dshSyncBypass;
        return origPrompt(clean, signal);
      }
      const sessionId = request?.sessionId;
      const route = self.resolveRemoteRouteForSessionId(sessionId);
      if (!route || !route.proxy) {
        return origPrompt(request, signal);
      }

      const targetHostId = route.remoteSession?.hostId || route.proxy?.hostId || '';
      const targetOnline = Boolean(targetHostId && self.isNodeOnline(targetHostId));

      // Extract user-selected model, permission preset, requestId, and full attachments (images + files)
      const model = self.readSessionModelSelection(sessionId);
      const permissionPreset = self.readSessionPermissionPreset(sessionId);
      const clientRequestId = typeof request?.requestId === 'string' && request.requestId ? request.requestId : undefined;
      const wireContent = await self.serializePromptContentForPeer(sessionId, request.content);
      const promptText = wireContent.filter((p) => p.type === 'text').map((p) => p.text).join('\n').trim();
      const hasMeaningful = wireContent.some((p) => p.type !== 'text' || String(p.text || '').trim().length > 0);
      if (!hasMeaningful) {
        throw new Error('消息内容为空');
      }
      if (!targetOnline) {
        const snapshotBefore = self.sessions.get(sessionId) ? { ...self.sessions.get(sessionId) } : null;
        const wasMirror = self.mirrorSessionIds.has(sessionId);
        const baseSeq = await self.takeOverSessionLocally(sessionId, route, promptText);
        try {
          return await origPrompt(request, signal);
        } catch (err) {
          let curSeq = baseSeq;
          try {
            const liveSess = self.ctx.get?.('sessions')?.get?.(sessionId) || self.ctx.get?.('agents')?.get?.(sessionId)?.session;
            if (liveSess && Number.isFinite(Number(liveSess.seq))) curSeq = Number(liveSess.seq);
          } catch { /* ignore */ }
          if (curSeq <= baseSeq) {
            self.rollbackLocalTakeover(sessionId, snapshotBefore, wasMirror);
          } else {
            const s = self.sessions.get(sessionId);
            if (s) {
              s.running = false;
              self.emitUi({ type: 'session.upsert', session: s });
              self.schedulePersist();
            }
          }
          throw err;
        }
      }

      if (route.kind === 'proxy-workspace' && !route.remoteSession) {
        const created = await self.rpc('task.create', {
          sessionId,
          requestId: clientRequestId,
          folderKey: route.proxy.folderKey,
          prompt: promptText,
          content: wireContent,
          model,
          permissionPreset,
          mode: request.mode || 'queue',
          clientTimeZone: request.clientTimeZone || self.timeZone,
        }, 45000, targetHostId);
        const sid = created?.sessionId || sessionId;
        self.mirrorSessionIds.add(sid);
        const stub = {
          id: sid,
          title: created?.title || truncate(promptText || '附件任务', 40),
          hostId: route.proxy.hostId,
          hostLabel: route.proxy.hostLabel,
          isLocal: false,
          folderKey: route.proxy.folderKey,
          folderTitle: route.proxy.title,
          cwd: route.proxy.remotePath,
          createdAt: now(),
          updatedAt: now(),
          running: true,
          blank: false,
          lastSeq: -1,
          preview: truncate(promptText || '已发送附件任务', 140),
          origin: 'cross-host',
        };
        self.sessions.set(sid, stub);
        self.syncMirrorHostRunningStatus(sid);
        self.emitUi({ type: 'session.upsert', session: stub });
        self.emitUi({ type: 'snapshot' });
        self.schedulePersist();
        return { accepted: true };
      }

      await self.rpc('task.prompt', {
        sessionId,
        requestId: clientRequestId,
        prompt: promptText,
        content: wireContent,
        model,
        permissionPreset,
        mode: request.mode || 'queue',
        clientTimeZone: request.clientTimeZone || self.timeZone,
      }, 45000, targetHostId);
      const existing = self.sessions.get(sessionId);
      if (existing) {
        existing.running = true;
        self.emitUi({ type: 'session.upsert', session: existing });
      }
      self.syncMirrorHostRunningStatus(sessionId);
      return { accepted: true };
    };

    if (origCancel) {
      sc.cancel = async function patchedCancel(request) {
        const sessionId = request?.sessionId;
        const route = self.resolveRemoteRouteForSessionId(sessionId);
        if (route && route.remoteSession && self.isNodeOnline(route.remoteSession.hostId)) {
          return await self.rpc('task.cancel', { sessionId }, 15000, route.remoteSession.hostId);
        }
        return origCancel(request);
      };
    }

    this.nativeRouteRestore = () => {
      sc.prompt = origPrompt;
      if (origCancel) sc.cancel = origCancel;
      if (origRename) sc.rename = origRename;
      if (origSelectModel) sc.selectModel = origSelectModel;
      if (origList) sc.list = origList;
      if (origState) sc.state = origState;
      if (listStateObj && origSummaryFor) listStateObj.summaryFor = origSummaryFor;
      if (wc && origPinSession) wc.pinSession = origPinSession;
      if (wc && origUnpinSession) wc.unpinSession = origUnpinSession;
      if (wc && origArchiveSession) wc.archiveSession = origArchiveSession;
      if (wc && origUnarchiveSession) wc.unarchiveSession = origUnarchiveSession;
      if (wc && origArchiveAllSessions) wc.archiveAllSessions = origArchiveAllSessions;
      if (wc && origInsertBefore) wc.insertBefore = origInsertBefore;
      if (wc && origInsertSessionBefore) wc.insertSessionBefore = origInsertSessionBefore;
      if (pp && origSetPreset) pp.setPreset = origSetPreset;
      if (sq && origObserveSession) sq.observeSession = origObserveSession;
    };
  }

  async createTaskOnLocal(folder, payload) {
    const sc = this.ctx.sessionController;
    if (!folder || folder.hostId !== this.instanceId || !folder.workspaceId) throw new Error('目标文件夹不属于当前主机');
    const promptText = String(payload?.prompt || '').trim();
    const createReq = { workspaceId: folder.workspaceId };
    if (typeof payload?.sessionId === 'string' && payload.sessionId.startsWith('session-')) {
      createReq.sessionId = payload.sessionId;
    }
    if (typeof payload?.agentPreset === 'string' && payload.agentPreset.trim()) {
      createReq.agentPreset = payload.agentPreset.trim();
    }
    const created = await sc.create(createReq);
    const sessionId = created.sessionId;
    const content = await this.restorePromptContentFromPeer(sessionId, payload?.content, promptText);
    if (content.length === 0) throw new Error('任务内容不能为空');
    const title = normalizeTitle(payload.title || promptText || '附件任务', 60);
    if (title) {
      try { await sc.rename({ sessionId, title }); } catch (error) { this.log('warn', `rename new task: ${statusOfError(error)}`); }
    }
    const normalizedModel = this.normalizeModelSelection(payload?.model);
    if (normalizedModel && typeof sc.selectModel === 'function') {
      try { await sc.selectModel({ _dshSyncBypass: true, sessionId, ...normalizedModel }); } catch (error) { this.log('warn', `selectModel on new task: ${statusOfError(error)}`); }
    }
    if (typeof payload?.permissionPreset === 'string' && payload.permissionPreset.trim()) {
      await this.setPermissionOnLocal(sessionId, payload.permissionPreset.trim()).catch(() => {});
    }
    const reqId = typeof payload?.requestId === 'string' && payload.requestId ? payload.requestId : randomUUID();
    try {
      await sc.prompt({
        _dshSyncBypass: true,
        sessionId,
        requestId: reqId,
        mode: payload?.mode || 'queue',
        content,
        clientTimeZone: payload?.clientTimeZone || this.timeZone,
      }, AbortSignal.timeout(30000));
    } catch (error) {
      throw new Error(`任务已创建（${sessionId}），但提交执行失败：${statusOfError(error)}`);
    }
    await this.refreshLocalSnapshot({ broadcast: true });
    return { sessionId, hostId: this.instanceId, folderKey: folder.key, title };
  }

  async promptOnLocal(sessionId, prompt, extra = {}) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const sc = this.ctx.sessionController;
    const normalizedModel = this.normalizeModelSelection(extra?.model);
    if (normalizedModel && typeof sc.selectModel === 'function') {
      try { await sc.selectModel({ _dshSyncBypass: true, sessionId, ...normalizedModel }); } catch (error) { this.log('warn', `selectModel on prompt (${sessionId}): ${statusOfError(error)}`); }
    }
    if (typeof extra?.permissionPreset === 'string' && extra.permissionPreset.trim()) {
      await this.setPermissionOnLocal(sessionId, extra.permissionPreset.trim()).catch(() => {});
    }
    const content = await this.restorePromptContentFromPeer(sessionId, extra?.content, prompt);
    if (content.length === 0) throw new Error('消息内容为空');
    const reqId = typeof extra?.requestId === 'string' && extra.requestId ? extra.requestId : randomUUID();
    await sc.prompt({
      _dshSyncBypass: true,
      sessionId,
      requestId: reqId,
      mode: extra?.mode || 'queue',
      content,
      clientTimeZone: extra?.clientTimeZone || this.timeZone,
    }, AbortSignal.timeout(30000));
    return { accepted: true, sessionId };
  }

  isPinnedSession(sessionId) {
    try {
      return Boolean(this.ctx.workspaceRegistry?.pinnedSessionIds?.includes?.(sessionId));
    } catch { return false; }
  }

  async syncRemotePinState(sessionId, pinned) {
    if (!sessionId || this.applyingPinSessions.has(sessionId)) return;
    const reg = this.ctx.workspaceRegistry;
    if (!reg) return;
    const want = Boolean(pinned);
    const cur = Boolean(reg.pinnedSessionIds?.includes?.(sessionId));
    if (cur === want) return;
    this.applyingPinSessions.add(sessionId);
    try {
      if (want && typeof reg.pinSession === 'function') {
        await reg.pinSession(sessionId);
      } else if (!want && typeof reg.unpinSession === 'function') {
        await reg.unpinSession(sessionId);
      }
    } catch (error) {
      const msg = statusOfError(error);
      if (!/not.?found|unknown/i.test(msg)) {
        this.log('warn', `syncRemotePinState(${sessionId}, ${want}): ${msg}`);
      }
    } finally {
      this.applyingPinSessions.delete(sessionId);
    }
  }

  async setPinOnLocal(sessionId, pinned) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const want = Boolean(pinned);
    await this.syncRemotePinState(sessionId, want);
    summary.pinned = want;
    summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), now());
    this.emitUi({ type: 'session.upsert', session: summary });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
    this.schedulePersist();
    return { accepted: true, sessionId, pinned: want };
  }

  async setTeamModeOnLocal(sessionId, enabled) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const want = Boolean(enabled);
    const agents = this.ctx.get?.('agents');
    if (!agents) throw new Error('当前主机不支持 agents');
    const agent = agents.get?.(sessionId) || await agents.resume?.(sessionId);
    if (!agent || !agent.session) throw new Error('无法加载会话 agent');
    try {
      const projSvc = this.ctx.get?.('sessionProjections');
      const cur = typeof projSvc?.stateOf === 'function' ? projSvc.stateOf(agent.session, 'agentTeam') : null;
      if (cur && typeof cur.enabled === 'boolean' && cur.enabled === want) {
        return { accepted: true, sessionId, enabled: want, unchanged: true };
      }
    } catch { /* ignore */ }
    const teamsSvc = this.ctx.get?.('agentTeams');
    if (teamsSvc && typeof teamsSvc.setEnabled === 'function') {
      await teamsSvc.setEnabled(agent, want);
    } else {
      agent.session.append('team/mode', { enabled: want });
      await this.ctx.get?.('sessions')?.flush?.(agent.session);
    }
    return { accepted: true, sessionId, enabled: want };
  }

  async renameOnLocal(sessionId, rawTitle) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const title = normalizeTitle(rawTitle, 80);
    if (!title) throw new Error('标题不能为空');
    const sc = this.ctx.sessionController;
    if (!sc || typeof sc.rename !== 'function') throw new Error('当前主机不支持 rename');
    await sc.rename({ _dshSyncBypass: true, sessionId, title });
    summary.title = title;
    summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), now());
    this.emitUi({ type: 'session.upsert', session: summary });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
    this.schedulePersist();
    return { accepted: true, sessionId, title };
  }

  async setPermissionOnLocal(sessionId, rawPreset) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const preset = String(rawPreset || '').trim();
    if (!preset || preset === 'custom') return { accepted: false, unchanged: true };
    const pp = this.ctx.get?.('permissionPresets');
    if (!pp || typeof pp.setPreset !== 'function') throw new Error('当前主机不支持 permissionPresets');
    if (!this.ctx.get?.('sessions')?.get?.(sessionId)) {
      const agents = this.ctx.sessionController?.agents;
      if (agents && typeof agents.resume === 'function') await agents.resume(sessionId);
    }
    const cur = this.readSessionPermissionPreset(sessionId);
    if (cur === preset) return { accepted: true, sessionId, preset, unchanged: true };
    this.applyingPermissionSessions.add(sessionId);
    try {
      await pp.setPreset({ _dshSyncBypass: true, sessionId, preset });
      const sess = this.ctx.get?.('sessions')?.get?.(sessionId);
      if (sess) await this.ctx.get?.('sessions')?.flush?.(sess)?.catch?.(() => {});
    } finally {
      this.applyingPermissionSessions.delete(sessionId);
    }
    summary.permissionPreset = preset;
    summary.updatedAt = Math.max(Number(summary.updatedAt ?? 0), now());
    this.emitUi({ type: 'session.upsert', session: summary });
    if (this.link.online) this.sendFrame({ type: 'session.upsert', session: summary });
    this.schedulePersist();
    return { accepted: true, sessionId, preset };
  }

  async selectModelOnLocal(sessionId, rawModel) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const model = this.normalizeModelSelection(rawModel);
    if (!model) throw new Error('模型参数无效');
    const cur = this.readSessionModelSelection(sessionId);
    if (cur && cur.provider === model.provider && cur.model === model.model && (cur.reasoningEffort || '') === (model.reasoningEffort || '')) {
      return { accepted: true, sessionId, model, unchanged: true };
    }
    const sc = this.ctx.sessionController;
    if (!sc || typeof sc.selectModel !== 'function') throw new Error('当前主机不支持 selectModel');
    await sc.selectModel({ _dshSyncBypass: true, sessionId, ...model });
    this.selectedModelBySession.set(sessionId, model);
    return { accepted: true, sessionId, model };
  }

  async cancelOnLocal(sessionId) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const result = await this.ctx.sessionController.cancel({ sessionId });
    return { accepted: true, result };
  }

  /**
   * Hide one Session from the workspace list on its owner. DSH has no delete
   * API, so archiving is the only cleanup an agent may perform.
   */
  async archiveOnLocal(sessionId) {
    const summary = this.sessions.get(sessionId);
    if (!summary || summary.hostId !== this.instanceId) throw new Error('该会话不属于当前主机');
    const controller = this.ctx.get('workspaceController');
    if (!controller || typeof controller.archiveSession !== 'function') throw new Error('当前 DSH 未挂载归档能力');
    this.applyingArchiveSessions.add(sessionId);
    try {
      await controller.archiveSession({ sessionId, stopActivity: true });
    } finally {
      this.applyingArchiveSessions.delete(sessionId);
    }
    this.sessions.delete(sessionId);
    this.historySynced.delete(sessionId);
    this.historyState.delete(sessionId);
    this.removeSessionCacheFile(sessionId);
    if (this.link.online) this.sendFrame({ type: 'session.remove', sessionId });
    this.emitUi({ type: 'session.remove', sessionId });
    this.emitUi({ type: 'snapshot' });
    this.schedulePersist();
    return { archived: true, sessionId };
  }

  rpc(method, params, timeoutMs = undefined, targetNodeId = null) {
    return new Promise((resolvePromise, rejectPromise) => {
      const resolvedTarget = targetNodeId
        || (params?.folderKey ? this.folders.get(params.folderKey)?.hostId : '')
        || (params?.sessionId ? this.sessions.get(params.sessionId)?.hostId : '')
        || (params?.scheduleKey ? this.schedules.get(params.scheduleKey)?.hostId : '')
        || '';
      const dst = resolvedTarget && resolvedTarget !== this.instanceId
        ? this.socketForNode(resolvedTarget)
        : this.primarySocket();
      if (!dst) {
        rejectPromise(new Error(`目标节点 ${resolvedTarget || '对端'} 未连接，请检查网络地址与 token`));
        return;
      }
      const id = randomUUID();
      const timeout = Math.max(1000, Number(timeoutMs || this.config.requestTimeoutMs) || 30000);
      const timer = setTimeout(() => {
        this.rpcPending.delete(id);
        rejectPromise(new Error('目标节点请求超时'));
      }, timeout);
      try { timer.unref?.(); } catch { /* ignore */ }
      this.rpcPending.set(id, { resolve: resolvePromise, reject: rejectPromise, timer, socket: dst });
      const payload = { type: 'rpc', id, method, params };
      if (resolvedTarget && resolvedTarget !== this.instanceId) payload.targetNodeId = resolvedTarget;
      if (!this.sendTo(dst, payload)) {
        clearTimeout(timer);
        this.rpcPending.delete(id);
        rejectPromise(new Error('无法发送请求到目标节点'));
      }
    });
  }

  handleRpcResult(frame) {
    const id = frame?.id;
    if (typeof id !== 'string') return;
    const pending = this.rpcPending.get(id);
    if (!pending) return;
    clearTimeout(pending.timer);
    this.rpcPending.delete(id);
    if (frame.ok) pending.resolve(frame.result);
    else pending.reject(new Error(String(frame.error || '对端操作失败')));
  }

  async handleRpc(frame, ws) {
    const id = frame?.id;
    if (typeof id !== 'string') return;
    const reply = (payload) => {
      if (ws && ws.readyState === WebSocket.OPEN) this.sendTo(ws, payload);
      else this.sendFrame(payload);
    };
    try {
      const result = await this.executeRpc(String(frame.method || ''), isObject(frame.params) ? frame.params : {});
      reply({ type: 'rpc.result', id, ok: true, result });
    } catch (error) {
      reply({ type: 'rpc.result', id, ok: false, error: statusOfError(error) });
    }
  }

  async executeRpc(method, params) {
    if (method === 'task.create') {
      const folder = this.folders.get(params.folderKey);
      if (!folder || folder.hostId !== this.instanceId) throw new Error('目标文件夹不属于当前主机');
      return await this.createTaskOnLocal(folder, {
        sessionId: params.sessionId,
        requestId: params.requestId,
        prompt: params.prompt,
        content: params.content,
        model: params.model,
        permissionPreset: params.permissionPreset,
        mode: params.mode,
        clientTimeZone: params.clientTimeZone,
        title: params.title,
      });
    }
    if (method === 'task.prompt') {
      return await this.promptOnLocal(params.sessionId, String(params.prompt || '').trim(), {
        requestId: params.requestId,
        content: params.content,
        model: params.model,
        permissionPreset: params.permissionPreset,
        mode: params.mode,
        clientTimeZone: params.clientTimeZone,
      });
    }
    if (method === 'task.selectModel') {
      return await this.selectModelOnLocal(params.sessionId, params);
    }
    if (method === 'task.rename') {
      return await this.renameOnLocal(params.sessionId, params.title);
    }
    if (method === 'task.setPermission') {
      return await this.setPermissionOnLocal(params.sessionId, params.preset);
    }
    if (method === 'task.setTeamMode') {
      return await this.setTeamModeOnLocal(params.sessionId, Boolean(params.enabled));
    }
    if (method === 'task.pin') {
      return await this.setPinOnLocal(params.sessionId, Boolean(params.pinned));
    }
    if (method === 'task.cancel') {
      return await this.cancelOnLocal(params.sessionId);
    }
    if (method === 'task.archive') {
      return await this.archiveOnLocal(params.sessionId);
    }
    if (method === 'task.unarchive') {
      return await this.unarchiveOnLocal(params.sessionId);
    }
    if (method === 'folder.archiveAll') {
      return await this.archiveAllOnLocal(params.folderKey);
    }
    if (method === 'folder.reorderSession') {
      return await this.reorderSessionOnLocal(params);
    }
    if (method === 'schedule.create') {
      const folder = this.folders.get(params.folderKey);
      if (!folder || folder.hostId !== this.instanceId) throw new Error('目标文件夹不属于当前主机');
      return await this.createScheduleOnLocal(folder, { title: params.title, prompt: params.prompt, timing: params.timing });
    }
    if (method === 'schedule.op') {
      return { result: await this.scheduleOpOnLocal(params.scheduleKey, params.op) };
    }
    if (method === 'folder.create') {
      return await this.createFolderOnLocal({ path: params.path, title: params.title });
    }
    if (method === 'folder.rename') {
      const folder = this.folders.get(params.folderKey);
      if (!folder || folder.hostId !== this.instanceId) throw new Error('文件夹不属于当前主机');
      return await this.renameFolderOnLocal(folder, String(params.title || '').trim());
    }
    if (method === 'prompt.respond') {
      return await this.respondToLocalPrompt(params);
    }
    throw new Error(`未知的同步 RPC 方法: ${method}`);
  }

  // ---------------------------------------------------------------------------
  // Interactive user-question & approval popup sync
  // ---------------------------------------------------------------------------

  serializeQuestionItems(questions) {
    if (!Array.isArray(questions)) return [];
    return questions.filter((q) => q && typeof q === 'object').map((q) => ({
      id: String(q.id || ''),
      question: String(q.question || ''),
      ...(q.header ? { header: String(q.header) } : {}),
      ...(q.detail ? { detail: String(q.detail) } : {}),
      ...(Array.isArray(q.options) ? {
        options: q.options.filter((o) => o && typeof o === 'object').map((o) => ({
          label: String(o.label || ''),
          ...(o.description ? { description: String(o.description) } : {}),
        })),
      } : {}),
      ...(q.multiSelect ? { multiSelect: true } : {}),
      ...(isObject(q.intent) ? { intent: q.intent } : {}),
    }));
  }

  collectLocalActivePrompts() {
    const out = [];
    const seenCallKeys = new Set();
    for (const entry of this.localPrompts.values()) {
      if (!entry?.record) continue;
      out.push(entry.record);
      if (entry.record.sessionId && entry.record.callId) {
        seenCallKeys.add(`${entry.record.sessionId}:${entry.record.callId}`);
      }
    }
    try {
      const projSvc = this.ctx.get?.('sessionProjections');
      const agentsSvc = this.ctx.get?.('agents');
      const sessionsSvc = this.ctx.get?.('sessions');
      if (projSvc && typeof projSvc.viewOf === 'function') {
        for (const summary of this.sessions.values()) {
          if (!summary || summary.hostId !== this.instanceId) continue;
          const session = sessionsSvc?.get?.(summary.id) || agentsSvc?.get?.(summary.id)?.session;
          if (!session) continue;
          let view = null;
          try { view = projSvc.viewOf(session, 'userQuestions'); } catch { continue; }
          if (!Array.isArray(view?.active)) continue;
          for (const item of view.active) {
            if (!item || item.state !== 'continued' || !item.callId) continue;
            const ck = `${summary.id}:${item.callId}`;
            if (seenCallKeys.has(ck)) continue;
            seenCallKeys.add(ck);
            out.push({
              promptId: `continued:${summary.id}:${item.callId}`,
              kind: 'question',
              sessionId: summary.id,
              hostId: this.instanceId,
              hostLabel: this.displayName,
              callId: String(item.callId),
              timed: true,
              state: 'continued',
              questions: this.serializeQuestionItems(item.questions),
              createdAt: summary.updatedAt || now(),
            });
          }
        }
      }
    } catch { /* ignore */ }
    return out;
  }

  collectPromptsForManifest(excludeNodeId = '') {
    const out = this.collectLocalActivePrompts();
    for (const p of this.remotePrompts.values()) {
      if (!p || !p.hostId || p.hostId === excludeNodeId) continue;
      out.push(p);
    }
    return out;
  }

  getPromptsForUi() {
    const all = [...this.collectLocalActivePrompts(), ...this.remotePrompts.values()];
    const byId = new Map();
    for (const p of all) {
      if (p && p.promptId) byId.set(p.promptId, p);
    }
    return [...byId.values()].sort((a, b) => Number(a.createdAt || 0) - Number(b.createdAt || 0));
  }

  handleRemotePromptOpen(frame, ws) {
    const raw = frame?.prompt;
    if (!isObject(raw) || typeof raw.promptId !== 'string' || !raw.promptId) return;
    if (raw.hostId === this.instanceId) return;
    const ownerId = String(raw.hostId || ws?.remoteNodeId || this.peerInstanceId || '');
    const record = {
      ...raw,
      hostId: ownerId,
      hostLabel: raw.hostLabel || this.nodes.get(ownerId)?.displayName || ownerId,
    };
    this.remotePrompts.set(record.promptId, record);
    this.emitUi({ type: 'prompt.open', prompt: record });
    this.emitSnapshotDebounced();
    if (this.role === 'hub') {
      this.broadcastFrame({ type: 'prompt.open', prompt: record }, { excludeWs: ws });
    }
  }

  handleRemotePromptClose(frame, ws) {
    const promptId = typeof frame?.promptId === 'string' ? frame.promptId : '';
    if (!promptId) return;
    const existing = this.remotePrompts.get(promptId);
    this.remotePrompts.delete(promptId);
    this.emitUi({ type: 'prompt.close', promptId, sessionId: frame?.sessionId || existing?.sessionId || '' });
    this.emitSnapshotDebounced();
    if (this.role === 'hub') {
      this.broadcastFrame({ type: 'prompt.close', promptId, sessionId: frame?.sessionId || existing?.sessionId || '' }, { excludeWs: ws });
    }
  }

  raceLocalAndRemotePrompt({ localPromise, remotePromise, parentSignal, childAbort, ignoreLocalResult }) {
    return new Promise((resolve, reject) => {
      let settled = false;
      const done = (fn, val) => {
        if (settled) return;
        settled = true;
        if (parentSignal) parentSignal.removeEventListener('abort', onParentAbort);
        fn(val);
      };
      const onParentAbort = () => {
        try { childAbort.abort(parentSignal.reason); } catch { /* ignore */ }
        done(reject, parentSignal.reason || new Error('prompt aborted'));
      };
      if (parentSignal) {
        if (parentSignal.aborted) {
          onParentAbort();
          return;
        }
        parentSignal.addEventListener('abort', onParentAbort, { once: true });
      }
      Promise.resolve(remotePromise).then((val) => {
        try { childAbort.abort(new Error('answered-remotely')); } catch { /* ignore */ }
        done(resolve, val);
      }, (err) => {
        done(reject, err);
      });
      Promise.resolve(localPromise).then((val) => {
        if (typeof ignoreLocalResult === 'function' && ignoreLocalResult(val) && this.link.online) {
          return;
        }
        done(resolve, val);
      }, (err) => {
        const isNoProvider = err && (err.code === 'NO_PROVIDER' || /no user-questions answerer/i.test(String(err.message || '')));
        if (isNoProvider && this.link.online) {
          return;
        }
        if (settled) return;
        done(reject, err);
      });
    });
  }

  async respondToLocalPrompt({ promptId, sessionId, callId, kind, answer, outcome }) {
    let entry = promptId ? this.localPrompts.get(promptId) : undefined;
    if (!entry && sessionId && callId) {
      for (const candidate of this.localPrompts.values()) {
        if (candidate?.record?.sessionId === sessionId && candidate?.record?.callId === callId) {
          entry = candidate;
          break;
        }
      }
    }
    if (entry) {
      const effectiveKind = entry.record?.kind || kind;
      if (effectiveKind === 'approval') {
        if (outcome !== 'allowed-once' && outcome !== 'rejected') {
          throw new Error('无效的审批结果');
        }
        try { entry.abortLocal(); } catch { /* ignore */ }
        entry.resolve(outcome);
        return { ok: true, resolved: 'live', outcome };
      }
      if (!Array.isArray(answer?.answers)) {
        throw new Error('回答格式无效');
      }
      try { entry.abortLocal(); } catch { /* ignore */ }
      entry.resolve({ answers: answer.answers });
      return { ok: true, resolved: 'live' };
    }
    // Fallback for timed continued questions (after foreground wait timed out)
    if (kind === 'question' && sessionId && callId && Array.isArray(answer?.answers)) {
      const agentsSvc = this.ctx.get?.('agents');
      let agent = agentsSvc?.get?.(sessionId);
      if (!agent && typeof agentsSvc?.resume === 'function') {
        try {
          const res = await agentsSvc.resume(sessionId);
          agent = res?.agent || agentsSvc.get?.(sessionId);
        } catch { /* ignore */ }
      }
      const uq = this.ctx.get?.('userQuestions');
      if (agent && uq && typeof uq.answer === 'function') {
        const accepted = uq.answer(agent, callId, { answers: answer.answers });
        if (accepted) {
          const closeId = promptId || `continued:${sessionId}:${callId}`;
          if (this.link.online) this.sendFrame({ type: 'prompt.close', promptId: closeId, sessionId });
          this.emitUi({ type: 'prompt.close', promptId: closeId, sessionId });
          this.emitSnapshotDebounced();
          return { ok: true, resolved: 'continued' };
        }
      }
    }
    throw new Error('该弹窗已关闭或已被另一端回答');
  }

  installPromptSyncHooks() {
    const self = this;
    const restores = [];
    const hookUserQuestions = (uq) => {
      if (!uq || self.userQuestionsHooked || typeof uq.dispatch !== 'function') return;
      self.userQuestionsHooked = true;
      const origDispatch = uq.dispatch.bind(uq);
      uq.dispatch = async function patchedDispatch(request) {
        const session = request?.agent?.session;
        const sessionId = session?.id || '';
        const cwd = session?.header?.cwd || '';
        if (!sessionId || self.isMirrorSession(sessionId, cwd)) {
          return await origDispatch(request);
        }
        const promptId = randomUUID();
        const record = {
          promptId,
          kind: 'question',
          sessionId,
          hostId: self.instanceId,
          hostLabel: self.displayName,
          callId: String(request?.wait?.callId || ''),
          timed: Boolean(request?.wait?.timed),
          state: 'open',
          questions: self.serializeQuestionItems(request?.questions),
          createdAt: now(),
        };
        const childAbort = new AbortController();
        const mergedSignal = request?.signal
          ? AbortSignal.any([request.signal, childAbort.signal])
          : childAbort.signal;
        let resolveRemote;
        let rejectRemote;
        const remotePromise = new Promise((resolve, reject) => {
          resolveRemote = resolve;
          rejectRemote = reject;
        });
        remotePromise.catch(() => {});
        const entry = {
          record,
          resolve: resolveRemote,
          reject: rejectRemote,
          abortLocal: () => childAbort.abort(new Error('answered-remotely')),
        };
        self.localPrompts.set(promptId, entry);
        if (self.link.online) self.sendFrame({ type: 'prompt.open', prompt: record });
        self.emitUi({ type: 'prompt.open', prompt: record });
        self.emitSnapshotDebounced();
        try {
          const localPromise = origDispatch({ ...request, signal: mergedSignal });
          localPromise.catch(() => {});
          return await self.raceLocalAndRemotePrompt({
            localPromise,
            remotePromise,
            parentSignal: request?.signal,
            childAbort,
          });
        } finally {
          self.localPrompts.delete(promptId);
          if (self.link.online) self.sendFrame({ type: 'prompt.close', promptId, sessionId });
          self.emitUi({ type: 'prompt.close', promptId, sessionId });
          self.emitSnapshotDebounced();
        }
      };
      restores.push(() => {
        uq.dispatch = origDispatch;
        self.userQuestionsHooked = false;
      });
    };

    const hookApproval = (ap) => {
      if (!ap || self.approvalHooked || typeof ap.decide !== 'function') return;
      self.approvalHooked = true;
      const origDecide = ap.decide.bind(ap);
      ap.decide = async function patchedDecide(req, sessionArg) {
        const session = sessionArg || req?.agent?.session;
        const sessionId = session?.id || '';
        const cwd = session?.header?.cwd || '';
        if (!sessionId || self.isMirrorSession(sessionId, cwd)) {
          return await origDecide(req, sessionArg);
        }
        const promptId = randomUUID();
        const record = {
          promptId,
          kind: 'approval',
          sessionId,
          hostId: self.instanceId,
          hostLabel: self.displayName,
          callId: String(req?.callId || ''),
          toolName: String(req?.toolName || ''),
          reason: String(req?.reason || ''),
          state: 'open',
          createdAt: now(),
        };
        const childAbort = new AbortController();
        const mergedSignal = req?.signal
          ? AbortSignal.any([req.signal, childAbort.signal])
          : childAbort.signal;
        let resolveRemote;
        let rejectRemote;
        const remotePromise = new Promise((resolve, reject) => {
          resolveRemote = resolve;
          rejectRemote = reject;
        });
        remotePromise.catch(() => {});
        const entry = {
          record,
          resolve: resolveRemote,
          reject: rejectRemote,
          abortLocal: () => childAbort.abort(new Error('answered-remotely')),
        };
        self.localPrompts.set(promptId, entry);
        if (self.link.online) self.sendFrame({ type: 'prompt.open', prompt: record });
        self.emitUi({ type: 'prompt.open', prompt: record });
        self.emitSnapshotDebounced();
        try {
          const localPromise = origDecide({ ...req, signal: mergedSignal }, sessionArg);
          localPromise.catch(() => {});
          return await self.raceLocalAndRemotePrompt({
            localPromise,
            remotePromise,
            parentSignal: req?.signal,
            childAbort,
            ignoreLocalResult: (outcome) => outcome === 'unavailable',
          });
        } finally {
          self.localPrompts.delete(promptId);
          if (self.link.online) self.sendFrame({ type: 'prompt.close', promptId, sessionId });
          self.emitUi({ type: 'prompt.close', promptId, sessionId });
          self.emitSnapshotDebounced();
        }
      };
      restores.push(() => {
        ap.decide = origDecide;
        self.approvalHooked = false;
      });
    };

    try { hookUserQuestions(this.ctx.get?.('userQuestions')); } catch { /* ignore */ }
    try { hookApproval(this.ctx.get?.('approval')); } catch { /* ignore */ }
    try {
      this.ctx.inject?.(['userQuestions'], (scope) => {
        hookUserQuestions(scope?.userQuestions || this.ctx.get?.('userQuestions'));
      });
    } catch { /* ignore */ }
    try {
      this.ctx.inject?.(['approval'], (scope) => {
        hookApproval(scope?.approval || this.ctx.get?.('approval'));
      });
    } catch { /* ignore */ }
    this.promptHookRestore = () => {
      for (const fn of restores) {
        try { fn(); } catch { /* ignore */ }
      }
      restores.length = 0;
    };
  }

  // ---------------------------------------------------------------------------
  // P0-3: Session agentPreset sync
  // ---------------------------------------------------------------------------

  findPresetInEvents(events) {
    if (!Array.isArray(events)) return '';
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const ev = events[i];
      if (ev && ev.type === 'agent-preset/selected' && typeof ev.data?.agentPreset === 'string' && ev.data.agentPreset.trim()) {
        return ev.data.agentPreset.trim();
      }
    }
    return '';
  }

  readSessionAgentPreset(sessionId) {
    if (!sessionId) return '';
    try {
      const session = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      const presets = this.ctx.get?.('agentPresets');
      if (session && presets && typeof presets.presetForSession === 'function') {
        const p = presets.presetForSession(session);
        if (typeof p === 'string' && p.trim()) return p.trim();
      }
      if (session?.projections?.values?.agentPreset) {
        return String(session.projections.values.agentPreset).trim();
      }
      if (session?.header?.agentPreset) {
        return String(session.header.agentPreset).trim();
      }
    } catch { /* ignore */ }
    const mem = this.historyBySession.get(sessionId);
    if (mem?.events?.length) {
      const found = this.findPresetInEvents(mem.events);
      if (found) return found;
    }
    return '';
  }

  async ensureMirrorAgentPreset(sessionId, desiredPreset, session = null) {
    if (!sessionId || !desiredPreset) return false;
    const current = this.readSessionAgentPreset(sessionId);
    if (current === desiredPreset) return false;
    let target = session;
    if (!target) {
      try {
        target = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      } catch { /* ignore */ }
    }
    if (!target) {
      try {
        const agents = this.ctx.sessionController?.agents;
        if (agents && typeof agents.resume === 'function') {
          const res = await agents.resume(sessionId);
          target = res?.session || res?.agent?.session;
        }
      } catch { /* ignore */ }
    }
    if (!target || typeof target.append !== 'function') return false;
    try {
      target.append('agent-preset/selected', { agentPreset: desiredPreset });
      return true;
    } catch (err) {
      this.log('warn', `ensureMirrorAgentPreset(${sessionId}, ${desiredPreset}): ${statusOfError(err)}`);
      return false;
    }
  }

  findPermissionPresetInEvents(events) {
    if (!Array.isArray(events)) return '';
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const ev = events[i];
      if (ev && ev.type === 'permission/preset' && typeof ev.data?.preset === 'string') {
        const perm = ev.data.preset.trim();
        if (perm && perm !== 'custom') return perm;
      }
    }
    return '';
  }

  findRequestContextInEvents(events) {
    if (!Array.isArray(events)) return null;
    for (let i = events.length - 1; i >= 0; i -= 1) {
      const ev = events[i];
      if (ev && ev.type === 'request/context') {
        const rc = this.sanitizeMirrorEventData('request/context', ev.data);
        if (rc) return rc;
      }
    }
    return null;
  }

  async ensureMirrorPermissionPreset(sessionId, desiredPreset, session = null) {
    if (!sessionId || !desiredPreset || desiredPreset === 'custom') return false;
    const current = this.readSessionPermissionPreset(sessionId);
    if (current === desiredPreset) return false;
    let target = session;
    if (!target) {
      try {
        target = this.ctx.get?.('sessions')?.get?.(sessionId) || this.ctx.get?.('agents')?.get?.(sessionId)?.session;
      } catch { /* ignore */ }
    }
    if (!target) {
      try {
        const agents = this.ctx.sessionController?.agents;
        if (agents && typeof agents.resume === 'function') {
          const res = await agents.resume(sessionId);
          target = res?.session || res?.agent?.session;
        }
      } catch { /* ignore */ }
    }
    const pp = this.ctx.get?.('permissionPresets');
    if (pp && typeof pp.setPreset === 'function' && !this.applyingPermissionSessions.has(sessionId)) {
      this.applyingPermissionSessions.add(sessionId);
      try {
        await pp.setPreset({ _dshSyncBypass: true, sessionId, preset: desiredPreset });
        return true;
      } catch (err) {
        this.log('warn', `ensureMirrorPermissionPreset setPreset(${sessionId}, ${desiredPreset}): ${statusOfError(err)}`);
      } finally {
        this.applyingPermissionSessions.delete(sessionId);
      }
    }
    if (!target || typeof target.append !== 'function') return false;
    try {
      target.append('permission/preset', { preset: desiredPreset });
      return true;
    } catch (err) {
      this.log('warn', `ensureMirrorPermissionPreset(${sessionId}, ${desiredPreset}): ${statusOfError(err)}`);
      return false;
    }
  }

  // ---------------------------------------------------------------------------
  // P0-4: Session read / unread / failed status sync
  // ---------------------------------------------------------------------------

  mergeReadStatusRecord(cur, incoming) {
    const c = isObject(cur) ? cur : { completedTurn: 0, failed: false, readTurn: 0, manualUnread: false, updatedAt: 0 };
    const inc = isObject(incoming) ? incoming : {};
    const cTurn = Math.max(0, Number(c.completedTurn) || 0);
    const iTurn = Math.max(0, Number(inc.completedTurn) || 0);
    const cUpd = Math.max(0, Number(c.updatedAt) || 0);
    const iUpd = Math.max(0, Number(inc.updatedAt) || 0);
    return {
      completedTurn: Math.max(cTurn, iTurn),
      failed: iTurn >= cTurn && inc.failed !== undefined ? Boolean(inc.failed) : Boolean(c.failed),
      readTurn: Math.max(0, Number(c.readTurn) || 0, Number(inc.readTurn) || 0),
      manualUnread: iUpd >= cUpd && inc.manualUnread !== undefined ? Boolean(inc.manualUnread) : Boolean(c.manualUnread),
      updatedAt: Math.max(cUpd, iUpd),
    };
  }

  writeLocalSessionReadStatus(sessionId, state) {
    const svc = this.ctx.get?.('sessionStatus');
    if (!svc || !sessionId || !isObject(state)) return;
    this.applyingReadStatus.add(sessionId);
    try {
      const next = {
        completedTurn: Math.max(0, Number(state.completedTurn) || 0),
        failed: Boolean(state.failed),
        readTurn: Math.max(0, Number(state.readTurn) || 0),
        manualUnread: Boolean(state.manualUnread),
      };
      if (svc.records instanceof Map) {
        svc.records.set(sessionId, next);
        if (typeof svc.publish === 'function') svc.publish(sessionId, next);
      } else if (typeof svc.mark === 'function') {
        const action = next.manualUnread ? { type: 'unread' } : { type: 'read', throughTurn: next.readTurn };
        void Promise.resolve(svc.mark(sessionId, action)).catch(() => {});
      }
    } finally {
      this.applyingReadStatus.delete(sessionId);
    }
  }

  recordLocalTurnEndReadStatus(sessionId, data) {
    if (!sessionId) return;
    const svc = this.ctx.get?.('sessionStatus');
    const svcRec = svc?.records instanceof Map ? svc.records.get(sessionId) : null;
    const turn = Math.max(0, Number(data?.turn) || Number(svcRec?.completedTurn) || 0);
    const failed = data?.reason?.kind === 'error' ? true : Boolean(svcRec?.failed && turn <= Number(svcRec?.completedTurn || 0));
    const cur = this.sessionReadStates.get(sessionId);
    const next = this.mergeReadStatusRecord(cur, {
      completedTurn: turn,
      failed,
      readTurn: Math.max(Number(svcRec?.readTurn) || 0, Number(cur?.readTurn) || 0),
      manualUnread: Boolean(svcRec?.manualUnread ?? cur?.manualUnread),
      updatedAt: now(),
    });
    this.sessionReadStates.set(sessionId, next);
    if (this.link.online) this.sendFrame({ type: 'session.readStatus', sessionId, state: next });
    this.schedulePersist();
  }

  applyRemoteReadStatus(sessionId, incoming, { silentUi = false } = {}) {
    if (!sessionId || typeof sessionId !== 'string' || !isObject(incoming)) return;
    const cur = this.sessionReadStates.get(sessionId);
    const merged = this.mergeReadStatusRecord(cur, incoming);
    const changed = !cur || JSON.stringify(cur) !== JSON.stringify(merged);
    if (!changed) return;
    this.sessionReadStates.set(sessionId, merged);
    this.writeLocalSessionReadStatus(sessionId, merged);
    if (!silentUi) this.emitSnapshotDebounced();
    this.schedulePersist();
  }

  reconcileMirrorReadStatusAfterReplay(sessionId, summary) {
    const known = this.sessionReadStates.get(sessionId);
    if (known) {
      this.writeLocalSessionReadStatus(sessionId, known);
      return;
    }
    if (summary?.running) return;
    const svc = this.ctx.get?.('sessionStatus');
    if (svc?.records instanceof Map) {
      const rec = svc.records.get(sessionId);
      if (rec && rec.completedTurn > rec.readTurn && !rec.manualUnread) {
        const next = { ...rec, readTurn: rec.completedTurn };
        this.writeLocalSessionReadStatus(sessionId, next);
      }
    }
  }

  installSessionStatusHooks() {
    const self = this;
    const hookSvc = (svc) => {
      if (!svc || self.sessionStatusHooked || typeof svc.mark !== 'function') return;
      self.sessionStatusHooked = true;
      const origMark = svc.mark.bind(svc);
      svc.mark = async function patchedMark(sessionId, action) {
        const res = await origMark(sessionId, action);
        if (sessionId && !self.applyingReadStatus.has(sessionId)) {
          const svcRec = svc.records instanceof Map ? svc.records.get(sessionId) : null;
          const prev = self.sessionReadStates.get(sessionId) || { completedTurn: 0, failed: false, readTurn: 0, manualUnread: false, updatedAt: 0 };
          const next = svcRec
            ? {
                completedTurn: Math.max(0, Number(svcRec.completedTurn) || 0),
                failed: Boolean(svcRec.failed),
                readTurn: Math.max(0, Number(svcRec.readTurn) || 0),
                manualUnread: Boolean(svcRec.manualUnread),
                updatedAt: now(),
              }
            : {
                ...prev,
                manualUnread: action?.type === 'acknowledge' ? prev.manualUnread : action?.type === 'unread',
                readTurn: action?.type === 'unread' ? prev.readTurn : Math.max(prev.readTurn, Number(action?.throughTurn) || prev.completedTurn),
                updatedAt: now(),
              };
          self.sessionReadStates.set(sessionId, next);
          if (self.link.online) self.sendFrame({ type: 'session.readStatus', sessionId, state: next });
          self.schedulePersist();
        }
        return res;
      };
      self.sessionStatusHookRestore = () => {
        try { svc.mark = origMark; } catch { /* ignore */ }
        self.sessionStatusHooked = false;
      };
    };
    try { hookSvc(this.ctx.get?.('sessionStatus')); } catch { /* ignore */ }
    try {
      this.ctx.inject?.(['sessionStatus'], (scope) => {
        hookSvc(scope?.sessionStatus || this.ctx.get?.('sessionStatus'));
      });
    } catch { /* ignore */ }
  }

  // ---------------------------------------------------------------------------
  // P1-5: Unarchive & archiveAll sync
  // ---------------------------------------------------------------------------

  async unarchiveLocalMirror(sessionId) {
    const wc = this.ctx.get?.('workspaceController');
    if (!wc || typeof wc.unarchiveSession !== 'function') return;
    if (!this.isArchivedSession(sessionId)) return;
    this.applyingArchiveSessions.add(sessionId);
    try {
      await wc.unarchiveSession({ sessionId });
    } finally {
      this.applyingArchiveSessions.delete(sessionId);
    }
  }

  async handleRemoteSessionUnarchive(sessionId) {
    if (!sessionId || typeof sessionId !== 'string') return;
    await this.unarchiveLocalMirror(sessionId).catch(() => {});
    const existing = this.sessions.get(sessionId);
    if (existing) {
      existing.archived = false;
      this.emitUi({ type: 'session.upsert', session: existing });
    }
    this.scheduleMaterializeRemoteSession(sessionId);
    this.emitSnapshotDebounced();
  }

  async unarchiveOnLocal(sessionId) {
    const wc = this.ctx.get?.('workspaceController');
    if (!wc || typeof wc.unarchiveSession !== 'function') throw new Error('当前 DSH 未挂载取消归档能力');
    this.applyingArchiveSessions.add(sessionId);
    try {
      await wc.unarchiveSession({ sessionId });
    } finally {
      this.applyingArchiveSessions.delete(sessionId);
    }
    if (this.link.online) this.sendFrame({ type: 'session.unarchive', sessionId });
    await this.refreshLocalSnapshot({ broadcast: true });
    return { unarchived: true, sessionId };
  }

  async archiveAllOnLocal(folderKey) {
    const folder = this.folders.get(folderKey);
    if (!folder || folder.hostId !== this.instanceId || !folder.workspaceId) throw new Error('目标文件夹不属于当前主机');
    const wc = this.ctx.get?.('workspaceController');
    if (!wc || typeof wc.archiveAllSessions !== 'function') throw new Error('当前 DSH 未挂载批量归档能力');
    const guard = `ws:${folder.workspaceId}`;
    this.applyingArchiveSessions.add(guard);
    let res;
    try {
      res = await wc.archiveAllSessions({ workspaceId: folder.workspaceId });
    } finally {
      this.applyingArchiveSessions.delete(guard);
    }
    const archivedIds = Array.isArray(res?.archived) ? res.archived : [];
    for (const sid of archivedIds) {
      if (typeof sid !== 'string') continue;
      this.sessions.delete(sid);
      this.historySynced.delete(sid);
      this.historyState.delete(sid);
      this.removeSessionCacheFile(sid);
      if (this.link.online) this.sendFrame({ type: 'session.remove', sessionId: sid });
      this.emitUi({ type: 'session.remove', sessionId: sid });
    }
    await this.refreshLocalSnapshot({ broadcast: true });
    return { archived: archivedIds };
  }

  // ---------------------------------------------------------------------------
  // P1-6: Folder order, session drag order & pin order sync
  // ---------------------------------------------------------------------------

  folderKeyForWorkspaceId(wsId) {
    if (!wsId) return '';
    const proxyKey = this.proxyFolderByWorkspaceId.get(wsId);
    if (proxyKey) return proxyKey;
    for (const f of this.folders.values()) {
      if (f && f.hostId === this.instanceId && f.workspaceId === wsId) return f.key;
    }
    return '';
  }

  workspaceIdForFolderKey(folderKey) {
    if (!folderKey) return '';
    const f = this.folders.get(folderKey);
    if (f && f.hostId === this.instanceId && f.workspaceId) return f.workspaceId;
    const proxy = this.proxyWorkspacesByFolderKey.get(folderKey);
    return proxy?.localWorkspaceId || '';
  }

  localPinnedSessionIds() {
    try {
      const ids = this.ctx.workspaceRegistry?.pinnedSessionIds;
      return Array.isArray(ids) ? [...ids] : [];
    } catch {
      return [];
    }
  }

  captureAndBroadcastFolderOrder() {
    const reg = this.ctx.workspaceRegistry;
    if (!reg || !Array.isArray(reg.workspaceIds)) return;
    const order = [];
    for (const wsId of reg.workspaceIds) {
      const key = this.folderKeyForWorkspaceId(wsId);
      if (key && !order.includes(key)) order.push(key);
    }
    if (order.length === 0) return;
    this.folderOrder = order;
    this.folderOrderUpdatedAt = now();
    if (this.link.online) {
      this.sendFrame({ type: 'layout.order', folderOrder: order, updatedAt: this.folderOrderUpdatedAt });
    }
    this.schedulePersist();
  }

  async applyRemoteFolderOrder(folderOrder, updatedAt) {
    if (!Array.isArray(folderOrder) || folderOrder.length === 0) return;
    const ts = Number(updatedAt) || 0;
    if (ts > 0 && ts <= this.folderOrderUpdatedAt) return;
    const wc = this.ctx.get?.('workspaceController');
    const reg = this.ctx.workspaceRegistry;
    if (!wc || typeof wc.insertBefore !== 'function' || !reg || !Array.isArray(reg.workspaceIds)) return;
    const desiredWsIds = [];
    for (const key of folderOrder) {
      const wsId = this.workspaceIdForFolderKey(key);
      if (wsId && reg.workspaceIds.includes(wsId) && !desiredWsIds.includes(wsId)) {
        desiredWsIds.push(wsId);
      }
    }
    if (desiredWsIds.length < 2) return;
    const currentSubset = reg.workspaceIds.filter((id) => desiredWsIds.includes(id));
    if (JSON.stringify(currentSubset) === JSON.stringify(desiredWsIds)) {
      this.folderOrder = [...folderOrder];
      this.folderOrderUpdatedAt = Math.max(this.folderOrderUpdatedAt, ts);
      return;
    }
    this.applyingOrderSync = true;
    try {
      for (let i = desiredWsIds.length - 1; i > 0; i -= 1) {
        const beforeId = desiredWsIds[i];
        const moveId = desiredWsIds[i - 1];
        try {
          await wc.insertBefore({ workspaceId: moveId, beforeWorkspaceId: beforeId });
        } catch { /* ignore individual move error */ }
      }
      this.folderOrder = [...folderOrder];
      this.folderOrderUpdatedAt = Math.max(this.folderOrderUpdatedAt, ts);
      this.schedulePersist();
    } finally {
      this.applyingOrderSync = false;
    }
  }

  captureAndBroadcastSessionOrder(wsId, movedSessionId, beforeSessionId) {
    const folderKey = this.folderKeyForWorkspaceId(wsId);
    if (!folderKey) return;
    const folder = this.folders.get(folderKey);
    const wsObj = this.ctx.workspaceRegistry?.get?.(wsId);
    const sessionIds = Array.isArray(wsObj?.sessionIds) ? [...wsObj.sessionIds] : [];
    const ts = now();
    if (folder) {
      folder.sessionOrder = sessionIds;
      folder.sessionOrderUpdatedAt = ts;
    }
    if (folder && folder.hostId !== this.instanceId && this.isNodeOnline(folder.hostId) && movedSessionId) {
      void this.rpc('folder.reorderSession', {
        folderKey,
        sessionId: movedSessionId,
        beforeSessionId: beforeSessionId ?? undefined,
      }, 15000, folder.hostId).catch((err) => this.log('warn', `forward reorderSession (${folderKey}): ${statusOfError(err)}`));
    }
    if (this.link.online && sessionIds.length > 0) {
      this.sendFrame({ type: 'folder.sessionOrder', folderKey, sessionIds, updatedAt: ts });
    }
    this.schedulePersist();
  }

  async reorderSessionOnLocal({ folderKey, sessionId, beforeSessionId }) {
    const folder = this.folders.get(folderKey);
    if (!folder || folder.hostId !== this.instanceId || !folder.workspaceId) throw new Error('目标文件夹不属于当前主机');
    const wc = this.ctx.get?.('workspaceController');
    if (!wc || typeof wc.insertSessionBefore !== 'function') throw new Error('当前 DSH 未挂载会话排序能力');
    this.applyingOrderSync = true;
    try {
      await wc.insertSessionBefore({
        workspaceId: folder.workspaceId,
        sessionId,
        ...(beforeSessionId ? { beforeSessionId } : {}),
      });
    } finally {
      this.applyingOrderSync = false;
    }
    const wsObj = this.ctx.workspaceRegistry?.get?.(folder.workspaceId);
    const sessionIds = Array.isArray(wsObj?.sessionIds) ? [...wsObj.sessionIds] : [];
    const ts = now();
    folder.sessionOrder = sessionIds;
    folder.sessionOrderUpdatedAt = ts;
    if (this.link.online && sessionIds.length > 0) {
      this.sendFrame({ type: 'folder.sessionOrder', folderKey, sessionIds, updatedAt: ts });
    }
    return { ok: true, sessionIds };
  }

  async applyRemoteSessionOrder(folderKey, sessionIds, updatedAt) {
    if (!folderKey || !Array.isArray(sessionIds) || sessionIds.length < 2) return;
    const folder = this.folders.get(folderKey);
    const ts = Number(updatedAt) || 0;
    if (folder && ts > 0 && ts <= Number(folder.sessionOrderUpdatedAt || 0)) return;
    const wsId = this.workspaceIdForFolderKey(folderKey);
    const wc = this.ctx.get?.('workspaceController');
    const wsObj = wsId ? this.ctx.workspaceRegistry?.get?.(wsId) : null;
    if (!wsId || !wc || typeof wc.insertSessionBefore !== 'function' || !wsObj || !Array.isArray(wsObj.sessionIds)) return;
    const desired = sessionIds.filter((id) => wsObj.sessionIds.includes(id));
    if (desired.length < 2) return;
    const currentSubset = wsObj.sessionIds.filter((id) => desired.includes(id));
    if (JSON.stringify(currentSubset) === JSON.stringify(desired)) return;
    this.applyingOrderSync = true;
    try {
      for (let i = desired.length - 1; i > 0; i -= 1) {
        try {
          await wc.insertSessionBefore({
            workspaceId: wsId,
            sessionId: desired[i - 1],
            beforeSessionId: desired[i],
          });
        } catch { /* ignore */ }
      }
      if (folder) {
        folder.sessionOrder = [...sessionIds];
        folder.sessionOrderUpdatedAt = Math.max(Number(folder.sessionOrderUpdatedAt || 0), ts);
      }
      this.schedulePersist();
    } finally {
      this.applyingOrderSync = false;
    }
  }

  broadcastPinOrder() {
    const pinnedSessionIds = this.localPinnedSessionIds();
    const ts = now();
    this.pinnedOrderUpdatedAt.set(this.instanceId, ts);
    if (this.link.online) {
      this.sendFrame({ type: 'layout.pinOrder', hostId: this.instanceId, pinnedSessionIds, updatedAt: ts });
    }
  }

  async applyRemotePinOrder(hostId, pinnedSessionIds, updatedAt) {
    if (!Array.isArray(pinnedSessionIds)) return;
    const ts = Number(updatedAt) || 0;
    const prevTs = this.pinnedOrderUpdatedAt.get(hostId) || 0;
    if (ts > 0 && ts <= prevTs) return;
    this.pinnedOrderUpdatedAt.set(hostId, Math.max(prevTs, ts));
    this.pinnedOrderByHost.set(hostId, [...pinnedSessionIds]);
    const reg = this.ctx.workspaceRegistry;
    if (!reg || !Array.isArray(reg.pinnedSessionIds)) return;
    const currentPinned = [...reg.pinnedSessionIds];
    const desired = pinnedSessionIds.filter((id) => currentPinned.includes(id));
    if (desired.length < 2) return;
    const currentSubset = currentPinned.filter((id) => desired.includes(id));
    if (JSON.stringify(currentSubset) === JSON.stringify(desired)) return;
    for (const id of desired) this.applyingPinSessions.add(id);
    try {
      // pinSession prepends to pinnedSessionIds, so unpin then re-pin in reverse order.
      for (const id of desired) {
        try { await reg.unpinSession(id); } catch { /* ignore */ }
      }
      for (let i = desired.length - 1; i >= 0; i -= 1) {
        try { await reg.pinSession(desired[i]); } catch { /* ignore */ }
      }
    } finally {
      for (const id of desired) this.applyingPinSessions.delete(id);
    }
  }

  // ---------------------------------------------------------------------------
  // P1-7: Running subagent count & IDs sync
  // ---------------------------------------------------------------------------

  readRunningSubagents(sessionId) {
    const ids = [];
    if (!sessionId) return { count: 0, ids };
    try {
      const sessionsSvc = this.ctx.get?.('sessions');
      const session = sessionsSvc?.get?.(sessionId);
      const catalog = session?.projections?.values?.subagentCatalog;
      const agentsSvc = this.ctx.get?.('agents');
      if (Array.isArray(catalog)) {
        for (const child of catalog) {
          if (!child || typeof child.id !== 'string') continue;
          const ag = agentsSvc?.get?.(child.id);
          const cs = sessionsSvc?.get?.(child.id);
          const running = Boolean(ag?.status === 'running' || cs?.running || child.running);
          if (running && !ids.includes(child.id)) ids.push(child.id);
        }
      }
      if (agentsSvc && typeof agentsSvc.values === 'function') {
        for (const ag of agentsSvc.values()) {
          const parentId = ag?.session?.header?.parentSessionId || ag?.parentSessionId;
          const childId = ag?.session?.id;
          if (parentId === sessionId && childId && ag.status === 'running' && !ids.includes(childId)) {
            ids.push(childId);
          }
        }
      }
    } catch { /* ignore */ }
    return { count: ids.length, ids };
  }

  rebuildRemoteRunningSubagentIds() {
    const next = new Set();
    for (const summary of this.sessions.values()) {
      if (!summary || !summary.hostId || summary.hostId === this.instanceId) continue;
      if (!this.isNodeOnline(summary.hostId)) continue;
      if (Array.isArray(summary.runningSubagentIds)) {
        for (const id of summary.runningSubagentIds) {
          if (typeof id === 'string' && id) next.add(id);
        }
      }
    }
    this.remoteRunningSubagentIds = next;
  }

  // ---------------------------------------------------------------------------
  // P2-8: Global AGENTS.md sync (toggleable & backed up before overwrite)
  // ---------------------------------------------------------------------------

  async scanGlobalInstructions({ broadcast = false, force = false } = {}) {
    if (this.disposed) return this.globalInstructions;
    if (!existsSync(this.globalInstructionsPath)) {
      if (this.globalInstructions.exists || force) {
        this.globalInstructions = { exists: false, hash: '', mtimeMs: 0, size: 0, updatedBy: this.globalInstructions.updatedBy || '' };
      }
      return this.globalInstructions;
    }
    let st;
    let content;
    try {
      st = statSync(this.globalInstructionsPath);
      content = readFileSync(this.globalInstructionsPath, 'utf8');
    } catch {
      return this.globalInstructions;
    }
    const hash = sha256(content);
    const meta = {
      exists: true,
      hash,
      mtimeMs: Math.round(st.mtimeMs),
      size: Buffer.byteLength(content, 'utf8'),
      updatedBy: this.globalInstructions.hash === hash && this.globalInstructions.updatedBy
        ? this.globalInstructions.updatedBy
        : this.instanceId,
    };
    const changed = force || this.globalInstructions.hash !== hash || !this.globalInstructions.exists;
    this.globalInstructions = meta;
    if (changed) {
      this.schedulePersist();
      if (broadcast && this.config.syncGlobalInstructions !== false && this.link.online) {
        this.sendFrame({ type: 'instructions.put', ...meta, content });
      }
    }
    return this.globalInstructions;
  }

  reconcileGlobalInstructionsMeta(ws, remote) {
    if (!ws || !isObject(remote)) return;
    const local = this.globalInstructions;
    if (remote.exists && !local.exists) {
      this.sendTo(ws, { type: 'instructions.request' });
      return;
    }
    if (!remote.exists && local.exists) {
      this.handleInstructionsRequest(ws);
      return;
    }
    if (remote.exists && local.exists && remote.hash && local.hash && remote.hash !== local.hash) {
      if (Number(remote.mtimeMs || 0) > Number(local.mtimeMs || 0)) {
        this.sendTo(ws, { type: 'instructions.request' });
      } else {
        this.handleInstructionsRequest(ws);
      }
    }
  }

  handleInstructionsRequest(ws) {
    if (this.config.syncGlobalInstructions === false) return;
    if (!existsSync(this.globalInstructionsPath)) return;
    let st;
    let content;
    try {
      st = statSync(this.globalInstructionsPath);
      content = readFileSync(this.globalInstructionsPath, 'utf8');
    } catch {
      return;
    }
    if (!content) return;
    const meta = {
      exists: true,
      hash: sha256(content),
      mtimeMs: Math.round(st.mtimeMs),
      size: Buffer.byteLength(content, 'utf8'),
      updatedBy: this.globalInstructions.updatedBy || this.instanceId,
    };
    this.globalInstructions = meta;
    this.sendTo(ws, { type: 'instructions.put', ...meta, content });
  }

  handleInstructionsPut(frame) {
    if (this.config.syncGlobalInstructions === false) return;
    const content = typeof frame?.content === 'string' ? frame.content : '';
    if (!content) return; // Never overwrite AGENTS.md with empty content
    const hash = sha256(content);
    if (this.globalInstructions.exists && this.globalInstructions.hash === hash && existsSync(this.globalInstructionsPath)) {
      return;
    }
    try {
      if (existsSync(this.globalInstructionsPath)) {
        const curContent = readFileSync(this.globalInstructionsPath, 'utf8');
        const curHash = sha256(curContent);
        if (curHash === hash) {
          this.globalInstructions = {
            exists: true,
            hash,
            mtimeMs: Math.round(Number(frame.mtimeMs) || mtimeMs(this.globalInstructionsPath) || now()),
            size: Buffer.byteLength(content, 'utf8'),
            updatedBy: String(frame.updatedBy || ''),
          };
          return;
        }
        const backupDir = ensureDir(join(this.root, 'backups'));
        writeFileAtomic(join(backupDir, `AGENTS.md.bak-${now()}`), curContent);
        const backups = readdirSync(backupDir).filter((f) => f.startsWith('AGENTS.md.bak-')).sort();
        while (backups.length > 3) {
          const drop = backups.shift();
          try { unlinkSync(join(backupDir, drop)); } catch { /* ignore */ }
        }
      }
      writeFileAtomic(this.globalInstructionsPath, content);
      const ts = Number(frame.mtimeMs) > 1600000000000 ? Number(frame.mtimeMs) : now();
      try { utimesSync(this.globalInstructionsPath, new Date(ts), new Date(ts)); } catch { /* ignore */ }
      this.globalInstructions = {
        exists: true,
        hash,
        mtimeMs: Math.round(ts),
        size: Buffer.byteLength(content, 'utf8'),
        updatedBy: String(frame.updatedBy || ''),
      };
      this.emitSnapshotDebounced();
      this.schedulePersist();
      this.log('info', `synced global AGENTS.md (${this.globalInstructions.size}B from ${this.globalInstructions.updatedBy || 'peer'})`);
    } catch (err) {
      this.log('warn', `handleInstructionsPut failed: ${statusOfError(err)}`);
    }
  }

  // ---------------------------------------------------------------------------
  // P2-9: Global defaultModel & auxiliaryModel sync (toggleable)
  // ---------------------------------------------------------------------------

  readLocalGlobalModelPrefs() {
    let defaultModel = null;
    try {
      const adm = this.ctx.get?.('agentDefaultModel');
      const sel = adm?.currentSelection?.();
      if (sel && typeof sel.provider === 'string' && typeof sel.model === 'string' && sel.provider && sel.model) {
        defaultModel = {
          provider: sel.provider,
          model: sel.model,
          ...(sel.reasoningEffort ? { reasoningEffort: String(sel.reasoningEffort) } : {}),
        };
      }
    } catch { /* ignore */ }

    let auxiliaryModel = null;
    try {
      const aux = this.ctx.get?.('auxiliaryModel');
      if (aux && aux.config) {
        const model = typeof aux.config.model?.get === 'function' ? aux.config.model.get() : aux.config.model;
        const reasoningEffort = typeof aux.config.reasoningEffort?.get === 'function' ? aux.config.reasoningEffort.get() : aux.config.reasoningEffort;
        if (model !== undefined) {
          auxiliaryModel = {
            model,
            ...(reasoningEffort !== undefined ? { reasoningEffort } : {}),
          };
        }
      }
    } catch { /* ignore */ }

    const hash = sha256(stableStringify({ defaultModel, auxiliaryModel }));
    return { defaultModel, auxiliaryModel, hash };
  }

  async refreshGlobalModelPrefs({ broadcast = true, force = false } = {}) {
    if (this.disposed) return this.globalModelPrefs;
    const local = this.readLocalGlobalModelPrefs();
    if (!local.defaultModel && !local.auxiliaryModel) return this.globalModelPrefs;
    const changed = force || this.globalModelPrefs.hash !== local.hash;
    if (!changed) return this.globalModelPrefs;
    this.globalModelPrefs = {
      defaultModel: local.defaultModel,
      auxiliaryModel: local.auxiliaryModel,
      hash: local.hash,
      updatedAt: now(),
      updatedBy: this.instanceId,
    };
    this.schedulePersist();
    if (broadcast && this.config.syncGlobalModelPrefs !== false && this.link.online) {
      this.sendFrame({ type: 'modelPrefs.put', prefs: this.globalModelPrefs });
    }
    return this.globalModelPrefs;
  }

  findAuxiliaryModelEntry() {
    const aux = this.ctx.get?.('auxiliaryModel');
    if (aux?.ctx?.fiber?.entry) return aux.ctx.fiber.entry;
    if (aux?.ownerContext?.fiber?.entry) return aux.ownerContext.fiber.entry;
    try {
      const entries = this.ctx.loader?.entries?.() || [];
      for (const entry of entries) {
        const name = entry?.options?.name || entry?.name || '';
        if (String(name).includes('dsh-auxiliary-model')) return entry;
      }
    } catch { /* ignore */ }
    return null;
  }

  async handleModelPrefsPut(incoming) {
    if (this.config.syncGlobalModelPrefs === false) return;
    if (!isObject(incoming)) return;
    const incomingHash = incoming.hash || sha256(stableStringify({
      defaultModel: incoming.defaultModel || null,
      auxiliaryModel: incoming.auxiliaryModel || null,
    }));
    const local = this.readLocalGlobalModelPrefs();
    const incTs = Number(incoming.updatedAt) || 0;
    const curTs = Number(this.globalModelPrefs.updatedAt) || 0;
    if (incomingHash === local.hash && this.globalModelPrefs.hash === incomingHash) return;
    if (curTs > 0 && incTs > 0 && incTs <= curTs) return;
    this.applyingGlobalModelPrefs = true;
    try {
      if (isObject(incoming.defaultModel) && incoming.defaultModel.provider && incoming.defaultModel.model) {
        const adm = this.ctx.get?.('agentDefaultModel');
        if (adm && typeof adm.saveSelection === 'function') {
          try {
            await adm.saveSelection(incoming.defaultModel);
          } catch (err) {
            this.log('warn', `apply remote defaultModel failed: ${statusOfError(err)}`);
          }
        }
      }
      if (isObject(incoming.auxiliaryModel) && incoming.auxiliaryModel.model !== undefined) {
        const editor = this.ctx.get?.('configEditor');
        const entry = this.findAuxiliaryModelEntry();
        if (editor && entry && typeof editor.edit === 'function') {
          try {
            await editor.edit(entry, (cur) => {
              const next = { ...(isObject(cur) ? cur : {}), model: incoming.auxiliaryModel.model };
              if (incoming.auxiliaryModel.reasoningEffort !== undefined) {
                next.reasoningEffort = incoming.auxiliaryModel.reasoningEffort;
              } else {
                delete next.reasoningEffort;
              }
              return next;
            });
          } catch (err) {
            this.log('warn', `apply remote auxiliaryModel failed: ${statusOfError(err)}`);
          }
        }
      }
      this.globalModelPrefs = {
        defaultModel: incoming.defaultModel || local.defaultModel,
        auxiliaryModel: incoming.auxiliaryModel || local.auxiliaryModel,
        hash: incomingHash,
        updatedAt: incTs || now(),
        updatedBy: String(incoming.updatedBy || ''),
      };
      this.emitSnapshotDebounced();
      this.schedulePersist();
    } finally {
      this.applyingGlobalModelPrefs = false;
    }
  }

  installGlobalModelPrefsHooks() {
    const self = this;
    const hookAdm = (adm) => {
      if (!adm || self.defaultModelHooked || typeof adm.saveSelection !== 'function') return;
      self.defaultModelHooked = true;
      const origSave = adm.saveSelection.bind(adm);
      adm.saveSelection = async function patchedSaveSelection(next) {
        const res = await origSave(next);
        if (!self.applyingGlobalModelPrefs && self.config.syncGlobalModelPrefs !== false) {
          void self.refreshGlobalModelPrefs({ broadcast: true, force: true }).catch(() => {});
        }
        return res;
      };
      self.defaultModelHookRestore = () => {
        try { adm.saveSelection = origSave; } catch { /* ignore */ }
        self.defaultModelHooked = false;
      };
    };
    try { hookAdm(this.ctx.get?.('agentDefaultModel')); } catch { /* ignore */ }
    try {
      this.ctx.inject?.(['agentDefaultModel'], (scope) => {
        hookAdm(scope?.agentDefaultModel || this.ctx.get?.('agentDefaultModel'));
      });
    } catch { /* ignore */ }
  }

  // ---------------------------------------------------------------------------
  // v2.1.0: Stream coalescing, SSE push, section digests & diagnostics
  // ---------------------------------------------------------------------------

  emitStreamFrameNow(sessionId, frame) {
    if (!sessionId || !frame) return;
    this.emitUi({ type: 'session.stream', sessionId, frame });
    if (this.link.online) {
      if (this.sendFrame({ type: 'session.stream', sessionId, frame })) {
        this.stats.streamsSent += 1;
        this.link.streamsSent = this.stats.streamsSent;
      }
    }
  }

  flushStreamCoalesce(sessionId) {
    const entry = this.streamCoalesceBuffers.get(sessionId);
    if (!entry) return;
    this.streamCoalesceBuffers.delete(sessionId);
    try { clearTimeout(entry.timer); } catch { /* ignore */ }
    this.emitStreamFrameNow(sessionId, entry.frame);
  }

  queueStreamCoalesce(sessionId, frame) {
    const chunk = frame?.type === 'chunk' ? frame.chunk : null;
    const isDelta = chunk && (chunk.type === 'text-delta' || chunk.type === 'reasoning-delta') && typeof chunk.text === 'string';
    if (!isDelta) {
      this.flushStreamCoalesce(sessionId);
      this.emitStreamFrameNow(sessionId, frame);
      return;
    }
    const existing = this.streamCoalesceBuffers.get(sessionId);
    if (existing) {
      const ec = existing.frame?.chunk;
      const sameTarget = ec
        && ec.type === chunk.type
        && ec.index === chunk.index
        && existing.frame.step === frame.step
        && existing.frame.turn === frame.turn;
      if (sameTarget) {
        existing.frame = {
          ...existing.frame,
          chunk: { ...ec, text: ec.text + chunk.text },
        };
        return;
      }
      this.flushStreamCoalesce(sessionId);
    }
    const copy = { ...frame, chunk: { ...chunk } };
    const timer = setTimeout(() => {
      this.flushStreamCoalesce(sessionId);
    }, this.streamCoalesceMs);
    try { timer.unref?.(); } catch { /* ignore */ }
    this.streamCoalesceBuffers.set(sessionId, { frame: copy, timer });
  }

  removeSseClient(client) {
    if (!client) return;
    this.sseClients.delete(client);
    try { clearInterval(client.keepaliveTimer); } catch { /* ignore */ }
    try { if (!client.res.writableEnded) client.res.end(); } catch { /* ignore */ }
  }

  handleSseStream(req, res, cursor) {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no',
    });
    res.write(': connected\n\n');
    const oldest = this.uiRing.length > 0 ? this.uiRing[0].seq : this.uiSeq + 1;
    if (cursor > this.uiSeq || cursor < oldest - 1) {
      res.write(`data: ${JSON.stringify({ reset: true, cursor: this.uiSeq })}\n\n`);
    } else if (cursor < this.uiSeq) {
      for (const item of this.uiRing) {
        if (item.seq > cursor) {
          res.write(`data: ${JSON.stringify(item)}\n\n`);
        }
      }
    }
    const keepaliveTimer = setInterval(() => {
      try {
        if (res.writableEnded || res.destroyed) this.removeSseClient(client);
        else res.write(': ping\n\n');
      } catch {
        this.removeSseClient(client);
      }
    }, 15000);
    try { keepaliveTimer.unref?.(); } catch { /* ignore */ }
    const client = { res, keepaliveTimer };
    this.sseClients.add(client);
    req.on('close', () => this.removeSseClient(client));
    res.on('error', () => this.removeSseClient(client));
  }

  computeSectionDigests() {
    const mem = [...this.memoryIndex.values()].map((m) => `${m.path}:${m.hash || ''}`).sort().join('|');
    const skl = [...this.skills.values()].map((s) => `${s.name}:${s.hash || ''}`).sort().join('|');
    const mod = [...this.modelProviders.values()].map((m) => `${m.id}:${m.hash || ''}:${m.deleted ? 1 : 0}`).sort().join('|');
    const plg = [...this.plugins.values()].map((p) => `${p.name}:${p.hash || ''}:${p.enabled ? 1 : 0}:${p.deleted ? 1 : 0}`).sort().join('|');
    const sch = [...this.schedules.values()].map((s) => `${s.key}:${s.status || ''}:${s.updatedAt || ''}`).sort().join('|');
    return {
      memory: sha256(mem).slice(0, 16),
      skills: sha256(skl).slice(0, 16),
      models: sha256(mod).slice(0, 16),
      plugins: sha256(plg).slice(0, 16),
      schedules: sha256(sch).slice(0, 16),
    };
  }

  async testConnectionDiagnostic({ hubOrigin, token }) {
    const origin = String(hubOrigin || '').trim().replace(/\/+$/, '');
    if (!origin) return { ok: false, error: '请先填写 Hub 公网地址' };
    let parsed;
    try { parsed = new URL(origin); } catch { return { ok: false, error: `地址格式无效: ${origin}` }; }
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
      return { ok: false, error: '地址必须以 http:// 或 https:// 开头' };
    }
    const isHttps = parsed.protocol === 'https:';
    const wsUrl = buildWsLinkUrl(origin);
    const resolvedToken = token || (await this.resolveToken().catch(() => ''));
    const result = {
      ok: false,
      origin,
      wsUrl,
      isHttps,
      httpOk: false,
      wsOk: false,
      authOk: false,
      rttMs: 0,
      remoteNodeId: '',
      remoteVersion: '',
      error: '',
    };
    const started = now();
    try {
      const resp = await fetch(`${origin}/dsh-sync/api/health`, {
        signal: AbortSignal.timeout(6000),
        headers: resolvedToken ? { Authorization: `Bearer ${resolvedToken}` } : {},
      });
      result.httpOk = resp.status < 500;
      if (resp.status === 401 || resp.status === 403) {
        result.error = `HTTP 鉴权被拒绝 (${resp.status})，请检查 Token 是否一致`;
      } else if (resp.ok) {
        const body = await resp.json().catch(() => null);
        if (body && body.instanceId) result.remoteNodeId = String(body.instanceId);
        result.rttMs = Math.max(1, now() - started);
      }
    } catch {
      // Gateway may not expose /dsh-sync/api/health publicly; continue to WS probe.
    }
    if (!resolvedToken) {
      result.error = result.error || '尚未配置共享 Token';
      return result;
    }
    const wsStarted = now();
    await new Promise((resolveProbe) => {
      let settled = false;
      const done = () => { if (!settled) { settled = true; resolveProbe(); } };
      let ws;
      const timer = setTimeout(() => {
        result.error = result.error || 'WebSocket 握手超时 (6s)';
        try { ws?.terminate(); } catch { /* ignore */ }
        done();
      }, 6000);
      try {
        ws = new WebSocket(wsUrl, {
          headers: { Authorization: `Bearer ${resolvedToken}` },
          handshakeTimeout: 5500,
          perMessageDeflate: false,
        });
      } catch (err) {
        clearTimeout(timer);
        result.error = statusOfError(err);
        done();
        return;
      }
      ws.once('open', () => {
        clearTimeout(timer);
        result.wsOk = true;
        result.authOk = true;
        result.rttMs = Math.max(1, now() - wsStarted);
        result.ok = true;
        result.error = '';
        try { ws.close(1000, 'probe'); } catch { /* ignore */ }
        done();
      });
      ws.once('unexpected-response', (_req, resp) => {
        clearTimeout(timer);
        result.httpOk = true;
        result.error = resp.statusCode === 401 || resp.statusCode === 403
          ? `Token 鉴权失败 (HTTP ${resp.statusCode})`
          : `服务端拒绝 WebSocket 升级 (HTTP ${resp.statusCode})`;
        try { ws.terminate(); } catch { /* ignore */ }
        done();
      });
      ws.once('error', (err) => {
        clearTimeout(timer);
        if (!result.error) result.error = statusOfError(err);
        done();
      });
    });
    return result;
  }

  // __MORE_METHODS__
}
