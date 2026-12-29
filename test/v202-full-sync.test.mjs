import assert from 'node:assert/strict';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SyncCenter } from '../lib/sync-center.js';
import { compactEvent } from '../lib/util.js';

function makeTmpHome(prefix) {
  return mkdtempSync(join(tmpdir(), `dsh-sync-v202-${prefix}-`));
}

function makeFakeCenter(home, opts = {}) {
  const prevHome = process.env.DSH_HOME;
  process.env.DSH_HOME = home;
  const events = new Map();
  const records = new Map();
  const workspaceState = {
    workspaceIds: opts.workspaceIds || ['ws-1', 'ws-2'],
    pinnedSessionIds: opts.pinnedSessionIds || [],
    archivedSessionIds: opts.archivedSessionIds || [],
    workspaces: new Map(Object.entries(opts.workspaces || {
      'ws-1': { id: 'ws-1', title: 'W1', sessionIds: ['s1', 's2', 's3'] },
      'ws-2': { id: 'ws-2', title: 'W2', sessionIds: ['s4'] },
    })),
  };
  let defaultSel = opts.defaultModel || { provider: 'demo', model: 'm1' };
  let auxModelVal = opts.auxModel ?? 'automatic';
  let auxEffortVal = opts.auxEffort;
  const appended = [];

  const sessionStatusSvc = {
    records,
    published: [],
    async mark(sessionId, action) {
      const cur = records.get(sessionId) || { completedTurn: 0, failed: false, readTurn: 0, manualUnread: false };
      const next = {
        ...cur,
        manualUnread: action.type === 'acknowledge' ? cur.manualUnread : action.type === 'unread',
        readTurn: action.type === 'unread' ? cur.readTurn : Math.max(cur.readTurn, Math.min(action.throughTurn ?? cur.completedTurn, cur.completedTurn)),
      };
      records.set(sessionId, next);
    },
    publish(sessionId, rec) {
      this.published.push({ sessionId, ...rec });
    },
  };

  const agentDefaultModelSvc = {
    currentSelection: () => ({ ...defaultSel }),
    async saveSelection(next) { defaultSel = { ...next }; },
  };

  const auxiliaryModelSvc = {
    config: {
      model: { get: () => auxModelVal },
      reasoningEffort: { get: () => auxEffortVal },
    },
    ctx: { fiber: { entry: { id: 'aux-entry' } } },
  };

  const configEditorSvc = {
    edits: [],
    async edit(entry, updater) {
      const cur = { model: auxModelVal, ...(auxEffortVal !== undefined ? { reasoningEffort: auxEffortVal } : {}) };
      const next = updater(cur);
      auxModelVal = next.model;
      auxEffortVal = next.reasoningEffort;
      this.edits.push({ entry, next });
    },
  };

  const wsRegistry = {
    get workspaceIds() { return workspaceState.workspaceIds; },
    get pinnedSessionIds() { return workspaceState.pinnedSessionIds; },
    get archivedSessionIds() { return workspaceState.archivedSessionIds; },
    get(id) { return workspaceState.workspaces.get(id); },
    list() { return [...workspaceState.workspaces.values()].map((w) => ({ ...w, path: join(home, w.id) })); },
    async pinSession(id) {
      if (!workspaceState.pinnedSessionIds.includes(id)) workspaceState.pinnedSessionIds = [id, ...workspaceState.pinnedSessionIds];
    },
    async unpinSession(id) {
      workspaceState.pinnedSessionIds = workspaceState.pinnedSessionIds.filter((x) => x !== id);
    },
  };

  const wsController = {
    async archiveSession({ sessionId }) {
      if (!workspaceState.archivedSessionIds.includes(sessionId)) workspaceState.archivedSessionIds.push(sessionId);
      return { archived: [...workspaceState.archivedSessionIds] };
    },
    async unarchiveSession({ sessionId }) {
      workspaceState.archivedSessionIds = workspaceState.archivedSessionIds.filter((x) => x !== sessionId);
      return { archived: [...workspaceState.archivedSessionIds] };
    },
    async archiveAllSessions({ workspaceId }) {
      const ws = workspaceState.workspaces.get(workspaceId);
      const ids = ws ? ws.sessionIds.filter((id) => !workspaceState.archivedSessionIds.includes(id)) : [];
      workspaceState.archivedSessionIds.push(...ids);
      return { archived: ids };
    },
    async insertBefore({ workspaceId, beforeWorkspaceId }) {
      const rest = workspaceState.workspaceIds.filter((x) => x !== workspaceId);
      const idx = beforeWorkspaceId ? rest.indexOf(beforeWorkspaceId) : -1;
      if (idx >= 0) rest.splice(idx, 0, workspaceId);
      else rest.push(workspaceId);
      workspaceState.workspaceIds = rest;
      return { workspaceIds: [...rest] };
    },
    async insertSessionBefore({ workspaceId, sessionId, beforeSessionId }) {
      const ws = workspaceState.workspaces.get(workspaceId);
      if (!ws) return {};
      const rest = ws.sessionIds.filter((x) => x !== sessionId);
      const idx = beforeSessionId ? rest.indexOf(beforeSessionId) : -1;
      if (idx >= 0) rest.splice(idx, 0, sessionId);
      else rest.push(sessionId);
      ws.sessionIds = rest;
      return ws;
    },
  };

  const sessionsMap = new Map();
  const agentsMap = new Map();
  const sessionsSvc = {
    get: (id) => sessionsMap.get(id),
    set: (id, s) => sessionsMap.set(id, s),
  };
  const agentsSvc = {
    get: (id) => agentsMap.get(id),
    set: (id, a) => agentsMap.set(id, a),
    values: () => agentsMap.values(),
  };

  const ctx = {
    logger: { info() {}, warn() {}, error() {}, debug() {} },
    workspaceRegistry: wsRegistry,
    workspaceController: wsController,
    sessionController: {
      async list() { return { items: [] }; },
      async create() { return { sessionId: 'session-created' }; },
      agents: { async resume(id) { return { session: sessionsMap.get(id) }; } },
    },
    on(name, fn) {
      if (!events.has(name)) events.set(name, []);
      events.get(name).push(fn);
    },
    emit(name, ...args) {
      for (const fn of events.get(name) || []) fn(...args);
    },
    get(name) {
      if (name === 'sessionStatus') return sessionStatusSvc;
      if (name === 'workspaceController') return wsController;
      if (name === 'workspaceRegistry') return wsRegistry;
      if (name === 'agentDefaultModel') return agentDefaultModelSvc;
      if (name === 'auxiliaryModel') return auxiliaryModelSvc;
      if (name === 'configEditor') return configEditorSvc;
      if (name === 'sessions') return sessionsSvc;
      if (name === 'agents') return agentsSvc;
      if (name === 'agentPresets') {
        return { presetForSession: (s) => s?.projections?.values?.agentPreset ?? null };
      }
      return undefined;
    },
    inject() {},
  };

  const center = new SyncCenter(ctx, {
    instanceId: opts.instanceId || 'pc',
    role: opts.role || 'node',
    displayName: opts.displayName || 'PC',
    stateDir: join(home, 'dsh-sync'),
  });
  process.env.DSH_HOME = prevHome;
  const sent = [];
  center.link.online = true;
  center.sendFrame = (frame) => { sent.push(frame); };
  center.sent = sent;
  center._test = { workspaceState, records, sessionStatusSvc, sessionsMap, agentsMap, configEditorSvc, agentDefaultModelSvc, auxiliaryModelSvc, appended };
  return center;
}

const homeA = makeTmpHome('a');
const homeB = makeTmpHome('b');
try {
  // 1. P0-3: compactEvent keeps agent-preset/selected & ensureMirrorAgentPreset appends when differing
  const presetEv = compactEvent({ type: 'agent-preset/selected', seq: 2, data: { agentPreset: 'standard' } });
  assert.ok(presetEv && presetEv.type === 'agent-preset/selected' && presetEv.data.agentPreset === 'standard', 'compactEvent should keep agent-preset/selected');

  const center = makeFakeCenter(homeA, { instanceId: 'server', role: 'hub' });
  const appended = [];
  center._test.sessionsMap.set('session-m1', {
    id: 'session-m1',
    projections: { values: { agentPreset: 'ptc' } },
    append(type, data) {
      appended.push({ type, data });
      this.projections.values.agentPreset = data.agentPreset;
    },
  });
  assert.equal(center.readSessionAgentPreset('session-m1'), 'ptc');
  assert.equal(await center.ensureMirrorAgentPreset('session-m1', 'standard'), true);
  assert.deepEqual(appended, [{ type: 'agent-preset/selected', data: { agentPreset: 'standard' } }]);
  assert.equal(await center.ensureMirrorAgentPreset('session-m1', 'standard'), false, 'second call should be idempotent');

  // 2. P0-4: SessionStatus monotonic merge + hook echo guard
  center.installSessionStatusHooks();
  center._test.records.set('session-r1', { completedTurn: 3, failed: false, readTurn: 1, manualUnread: false });
  await center.ctx.get('sessionStatus').mark('session-r1', { type: 'read', throughTurn: 3 });
  assert.ok(center.sent.some((f) => f.type === 'session.readStatus' && f.sessionId === 'session-r1' && f.state.readTurn === 3));
  center.sent.length = 0;

  center.applyRemoteReadStatus('session-r1', { completedTurn: 4, failed: true, readTurn: 2, manualUnread: true, updatedAt: Date.now() + 5000 });
  const merged = center._test.records.get('session-r1');
  assert.equal(merged.completedTurn, 4);
  assert.equal(merged.failed, true);
  assert.equal(merged.readTurn, 3, 'readTurn must merge monotonically');
  assert.equal(merged.manualUnread, true);
  assert.equal(center.sent.length, 0, 'applying remote readStatus must not echo back');

  // 3. P1-5: unarchiveSession & archiveAllSessions
  center.folders.set('server:ws-1', { key: 'server:ws-1', hostId: 'server', workspaceId: 'ws-1', title: 'W1' });
  center._test.workspaceState.archivedSessionIds = ['s1'];
  await center.unarchiveOnLocal('s1');
  assert.equal(center._test.workspaceState.archivedSessionIds.includes('s1'), false);
  assert.ok(center.sent.some((f) => f.type === 'session.unarchive' && f.sessionId === 's1'));

  const archRes = await center.archiveAllOnLocal('server:ws-1');
  assert.deepEqual(archRes.archived.sort(), ['s1', 's2', 's3']);
  assert.ok(center.sent.some((f) => f.type === 'session.remove' && f.sessionId === 's2'));

  // 4. P1-6: folder order, session drag order, and pin order
  center.folders.set('server:ws-2', { key: 'server:ws-2', hostId: 'server', workspaceId: 'ws-2', title: 'W2' });
  await center.applyRemoteFolderOrder(['server:ws-2', 'server:ws-1'], Date.now() + 1000);
  assert.deepEqual(center._test.workspaceState.workspaceIds, ['ws-2', 'ws-1']);

  center._test.workspaceState.workspaces.get('ws-1').sessionIds = ['s1', 's2', 's3'];
  await center.applyRemoteSessionOrder('server:ws-1', ['s3', 's1', 's2'], Date.now() + 1000);
  assert.deepEqual(center._test.workspaceState.workspaces.get('ws-1').sessionIds, ['s3', 's1', 's2']);

  center._test.workspaceState.pinnedSessionIds = ['s1', 's2', 's3'];
  await center.applyRemotePinOrder('pc', ['s3', 's1', 's2'], Date.now() + 1000);
  assert.deepEqual(center._test.workspaceState.pinnedSessionIds, ['s3', 's1', 's2']);

  // 5. P1-7: runningSubagentCount & runningSubagentIds propagation
  center._test.sessionsMap.set('parent-1', {
    id: 'parent-1',
    projections: { values: { subagentCatalog: [{ id: 'child-1' }, { id: 'child-2' }] } },
  });
  center._test.agentsMap.set('child-1', { status: 'running', session: { id: 'child-1', header: { parentSessionId: 'parent-1' } } });
  center._test.agentsMap.set('child-2', { status: 'idle', session: { id: 'child-2', header: { parentSessionId: 'parent-1' } } });
  const sub = center.readRunningSubagents('parent-1');
  assert.equal(sub.count, 1);
  assert.deepEqual(sub.ids, ['child-1']);

  center.nodes.set('pc', { instanceId: 'pc', online: true });
  center.sessions.set('remote-p', { id: 'remote-p', hostId: 'pc', running: false, runningSubagentCount: 1, runningSubagentIds: ['remote-c1'] });
  center.rebuildRemoteRunningSubagentIds();
  assert.equal(center.isRemoteSessionRunning('remote-c1'), true);

  // 6. P2-8: global AGENTS.md sync with empty-guard & backup before overwrite
  const instrPath = center.globalInstructionsPath;
  writeFileSync(instrPath, '# Original\n', 'utf8');
  await center.scanGlobalInstructions({ broadcast: false });
  center.handleInstructionsPut({ content: '', mtimeMs: Date.now() + 1000, updatedBy: 'pc' });
  assert.equal(readFileSync(instrPath, 'utf8'), '# Original\n', 'empty content must never overwrite AGENTS.md');
  center.handleInstructionsPut({ content: '# Updated from PC\n', mtimeMs: Date.now() + 2000, updatedBy: 'pc' });
  assert.equal(readFileSync(instrPath, 'utf8'), '# Updated from PC\n');
  const backupDir = join(center.root, 'backups');
  assert.ok(existsSync(backupDir) && readdirSync(backupDir).some((f) => f.startsWith('AGENTS.md.bak-')), 'must create backup before overwriting AGENTS.md');

  center.config.syncGlobalInstructions = false;
  center.handleInstructionsPut({ content: '# Should be ignored\n', mtimeMs: Date.now() + 3000, updatedBy: 'pc' });
  assert.equal(readFileSync(instrPath, 'utf8'), '# Updated from PC\n', 'toggle off must ignore AGENTS.md updates');

  // 7. P2-9: global defaultModel & auxiliaryModel sync + toggle
  center.config.syncGlobalModelPrefs = true;
  await center.handleModelPrefsPut({
    defaultModel: { provider: 'openai', model: 'gpt-5' },
    auxiliaryModel: { model: { provider: 'openai', model: 'gpt-5-mini' }, reasoningEffort: 'low' },
    updatedAt: Date.now() + 5000,
    updatedBy: 'pc',
  });
  assert.deepEqual(center._test.agentDefaultModelSvc.currentSelection(), { provider: 'openai', model: 'gpt-5' });
  assert.deepEqual(center._test.auxiliaryModelSvc.config.model.get(), { provider: 'openai', model: 'gpt-5-mini' });
  assert.equal(center._test.auxiliaryModelSvc.config.reasoningEffort.get(), 'low');

  center.config.syncGlobalModelPrefs = false;
  await center.handleModelPrefsPut({
    defaultModel: { provider: 'other', model: 'ignored' },
    updatedAt: Date.now() + 9000,
    updatedBy: 'pc',
  });
  assert.deepEqual(center._test.agentDefaultModelSvc.currentSelection(), { provider: 'openai', model: 'gpt-5' });

  // 8. Lite state includes compact schedules for sidebar clock icon
  center.schedules.set('pc:sch-1', {
    key: 'pc:sch-1',
    hostId: 'pc',
    hostLabel: 'PC',
    nativeId: 'sch-1',
    title: 'Daily Job',
    prompt: 'huge prompt omitted in lite mode',
    kind: 'rrule',
    status: 'active',
    scheduledAt: '2026-12-30T00:00:00.000Z',
    timingLabel: 'FREQ=DAILY',
    target: { kind: 'session', sessionId: 's1' },
    entry: { huge: true },
  });
  const liteState = center.getStateForUi({ lite: true });
  assert.equal(liteState.schedules.length, 1);
  assert.equal(liteState.schedules[0].target.sessionId, 's1');
  assert.equal(liteState.schedules[0].prompt, undefined, 'lite schedules must omit prompt');
  assert.equal(liteState.schedules[0].entry, undefined, 'lite schedules must omit raw entry');

  center.dispose();
  console.log('v202-full-sync.test.mjs: PASS');
} finally {
  rmSync(homeA, { recursive: true, force: true });
  rmSync(homeB, { recursive: true, force: true });
}
