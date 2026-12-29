import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';
import { createRequire } from 'node:module';
import { existsSync, mkdirSync, readFileSync, readdirSync, realpathSync, renameSync, statSync, unlinkSync, writeFileSync } from 'node:fs';
import { dirname, extname, isAbsolute, join, relative, resolve, sep } from 'node:path';

export const KEEP_EVENT_TYPES = new Set([
  'user/message',
  'developer/message',
  'assistant/message',
  'tool/call',
  'tool/result',
  'turn/start',
  'turn/end',
  'step/start',
  'step/end',
  'session/title',
  'model/selection',
  'team/mode',
  'permission/preset',
  'agent-preset/selected',
  'deliverables/presented',
  'todo/write',
  'command/run',
  'command/done',
  'compaction/start',
  'compaction/summary',
  'compaction/end',
  'request/context',
]);

export function now() {
  return Date.now();
}

export function sleep(ms) {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
}

export function sha256(value) {
  return createHash('sha256').update(value).digest('hex');
}

export function shortHash(value, length = 8) {
  return sha256(String(value)).slice(0, length);
}

export function safeEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const left = Buffer.from(a, 'utf8');
  const right = Buffer.from(b, 'utf8');
  if (left.length !== right.length) return false;
  return timingSafeEqual(left, right);
}

export function toPosix(value) {
  return String(value).replace(/\\/g, '/');
}

export function normalizeFsPath(value) {
  return resolve(String(value)).replace(/[\\/]+$/, '') || resolve(String(value));
}

export function isPathInside(root, candidate) {
  const rel = relative(resolve(root), resolve(candidate));
  return rel === '' || (!isAbsolute(rel) && rel !== '..' && !rel.startsWith(`..${sep}`) && !rel.includes(`${sep}..${sep}`));
}

export function sanitizeRelPath(value) {
  if (typeof value !== 'string' || value.length === 0) return null;
  const posix = toPosix(value).replace(/^\/+/, '');
  if (posix.includes('\0') || posix.includes('../') || posix === '..') return null;
  const parts = posix.split('/').filter((part) => part.length > 0 && part !== '.');
  if (parts.some((part) => part === '..' || /^[A-Za-z]:$/.test(part))) return null;
  return parts.join('/');
}

export function safeName(value, fallback = 'item') {
  const cleaned = String(value ?? '')
    .trim()
    .replace(/[^A-Za-z0-9._-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 80);
  return cleaned || fallback;
}

export function truncate(value, max = 120) {
  const text = String(value ?? '').replace(/\s+/g, ' ').trim();
  if (text.length <= max) return text;
  return `${text.slice(0, Math.max(0, max - 1))}…`;
}

export function truncateCodePoints(value, max) {
  const text = String(value ?? '');
  if (text.length <= max) return text;
  return `${text.slice(0, Math.max(0, max - 1))}…`;
}

export function normalizeTitle(value, max = 80) {
  return truncate(String(value ?? '').replace(/[\r\n]+/g, ' '), max);
}

export function readJsonFile(file, fallback) {
  try {
    if (!existsSync(file)) return fallback;
    return JSON.parse(readFileSync(file, 'utf8'));
  } catch {
    return fallback;
  }
}

export function writeFileAtomic(file, content) {
  mkdirSync(dirname(file), { recursive: true });
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(16).slice(2)}`;
  writeFileSync(tmp, content);
  try {
    renameSync(tmp, file);
  } catch {
    try { unlinkSync(file); } catch { /* ignore */ }
    renameSync(tmp, file);
  }
}

export function writeJsonAtomic(file, value) {
  writeFileAtomic(file, `${JSON.stringify(value, null, 2)}\n`);
}

export function ensureDir(dir) {
  mkdirSync(dir, { recursive: true });
  return dir;
}

export function readTextIfExists(file) {
  try {
    if (!existsSync(file)) return '';
    return readFileSync(file, 'utf8');
  } catch {
    return '';
  }
}

export function mtimeMs(file) {
  try { return statSync(file).mtimeMs; } catch { return 0; }
}

export function listFilesRecursive(root, { maxFiles = 500, skipHidden = true } = {}) {
  const out = [];
  const stack = [root];
  const visited = new Set();
  while (stack.length > 0 && out.length < maxFiles) {
    const dir = stack.pop();
    let real;
    try { real = realpathSync(dir); } catch { continue; }
    if (visited.has(real)) continue;
    visited.add(real);
    let entries;
    try { entries = readdirSync(dir, { withFileTypes: true }); } catch { continue; }
    entries.sort((a, b) => a.name.localeCompare(b.name));
    for (const entry of entries) {
      if (skipHidden && entry.name.startsWith('.')) continue;
      if (entry.name === 'node_modules' || entry.name === '__pycache__' || entry.name === '.git') continue;
      const full = join(dir, entry.name);
      let isDir = entry.isDirectory();
      let isFile = entry.isFile();
      if (entry.isSymbolicLink()) {
        try {
          const st = statSync(full);
          isDir = st.isDirectory();
          isFile = st.isFile();
        } catch { continue; }
      }
      if (isDir) stack.push(full);
      else if (isFile) out.push(full);
      if (out.length >= maxFiles) break;
    }
  }
  return out;
}

const BINARY_EXTENSIONS = new Set([
  '.png', '.jpg', '.jpeg', '.gif', '.webp', '.ico', '.bmp', '.tiff', '.pdf',
  '.zip', '.gz', '.tar', '.tgz', '.7z', '.rar', '.xz', '.bz2', '.zst',
  '.apk', '.aab', '.ipa', '.exe', '.dll', '.so', '.dylib', '.bin', '.dat', '.class', '.jar',
  '.db', '.sqlite', '.sqlite3', '.wal', '.shm', '.db-wal', '.db-shm',
  '.woff', '.woff2', '.ttf', '.otf', '.eot', '.mp3', '.mp4', '.wav', '.mov', '.avi', '.mkv',
  '.pyc', '.pyo', '.o', '.a', '.lib', '.pdb', '.node', '.wasm',
]);

const TEXT_EXTENSIONS = new Set([
  '.md', '.markdown', '.txt', '.json', '.jsonl', '.yaml', '.yml', '.toml', '.ini', '.cfg', '.conf',
  '.csv', '.tsv', '.log', '.xml', '.html', '.htm', '.css', '.scss', '.less',
  '.js', '.mjs', '.cjs', '.jsx', '.ts', '.tsx', '.py', '.rb', '.go', '.rs', '.java', '.kt', '.c', '.h', '.cc', '.cpp', '.hpp',
  '.sh', '.bash', '.zsh', '.ps1', '.psm1', '.bat', '.cmd', '.sql', '.graphql', '.gql', '.svg', '.vue', '.svelte',
  '.env', '.example', '.lock', '.editorconfig', '.gitignore', '.dockerignore', '.agents', '.mdc',
]);

export function isTextPath(path, { memory = false } = {}) {
  const ext = extname(path).toLowerCase();
  if (BINARY_EXTENSIONS.has(ext)) return false;
  if (memory) return ['.md', '.markdown', '.txt', '.json', '.yaml', '.yml', '.toml', '.csv', '.log'].includes(ext);
  return TEXT_EXTENSIONS.has(ext) || ext === '';
}

export function extractText(content) {
  if (!Array.isArray(content)) return '';
  return content
    .filter((block) => block && block.type === 'text' && typeof block.text === 'string')
    .map((block) => block.text)
    .join('\n');
}

export function truncateBlockText(blocks, maxChars) {
  if (!Array.isArray(blocks)) return blocks;
  return blocks.map((block) => {
    if (!block || typeof block !== 'object') return block;
    if ((block.type === 'text' || block.type === 'reasoning') && typeof block.text === 'string' && block.text.length > maxChars) {
      return { ...block, text: `${block.text.slice(0, maxChars)}\n…[内容过长，同步镜像已截断；完整内容保留在源主机]` };
    }
    return block;
  });
}

/**
 * Extract the timestamp of the first output token from a compact DSH
 * assistant stream record list (mirrors @deepseek-ai/dsh-llm
 * assistantStreamFirstTokenTime).
 */
export function extractFirstTokenTime(stream) {
  if (!Array.isArray(stream)) return undefined;
  for (const r of stream) {
    if (!r || typeof r !== 'object') continue;
    if (r.type === 'chunk' && r.chunk && typeof r.chunk === 'object' && Number.isSafeInteger(r.time)) {
      const c = r.chunk;
      if (((c.type === 'text-delta' || c.type === 'reasoning-delta') && typeof c.text === 'string' && c.text !== '')
        || (c.type === 'tool-call-delta' && ((typeof c.argumentsDelta === 'string' && c.argumentsDelta !== '') || c.name !== undefined))) {
        return r.time;
      }
    } else if (r.type === 'tool-call-chunks' && Number.isSafeInteger(r.time0)) {
      if (r.name !== undefined) return r.time0;
      const args = Array.isArray(r.args) ? r.args : [];
      const dt = Array.isArray(r.dt) ? r.dt : [];
      let t = r.time0;
      for (let i = 0; i < args.length; i += 1) {
        if (i > 0) t += Number(dt[i - 1]) || 0;
        if (typeof args[i] === 'string' && args[i] !== '') return Number.isSafeInteger(t) ? t : undefined;
      }
    } else if ((r.type === 'text-chunks' || r.type === 'reasoning-chunks') && Number.isSafeInteger(r.time0)) {
      const texts = Array.isArray(r.texts) ? r.texts : [];
      const dt = Array.isArray(r.dt) ? r.dt : [];
      let t = r.time0;
      for (let i = 0; i < texts.length; i += 1) {
        if (i > 0) t += Number(dt[i - 1]) || 0;
        if (typeof texts[i] === 'string' && texts[i] !== '') return Number.isSafeInteger(t) ? t : undefined;
      }
    }
  }
  return undefined;
}

/**
 * Reduce a durable session event to the display-relevant, JSON-safe subset used
 * for mirroring. Full system prompts, tool schemas, internal injects and timed
 * stream records stay on the origin host (except a minimal first-token timing
 * marker for tok/s calculation).
 */
export function compactEvent(event) {
  if (!event || typeof event !== 'object' || typeof event.type !== 'string') return null;
  if (!KEEP_EVENT_TYPES.has(event.type)) return null;
  if (event.type === 'user/message') {
    if (event.surfaceOp && event.surfaceOp !== 'append') return null;
    const kind = event.data?.source?.kind;
    if (kind === 'compact-checkpoint') return null;
    const content = Array.isArray(event.data?.content) ? event.data.content : [];
    const hasNonText = content.some((b) => b && typeof b === 'object' && b.type && b.type !== 'text');
    if (kind !== 'retry' && !extractText(content).trim() && !hasNonText) return null;
  }
  if (event.type === 'developer/message') {
    if (event.surfaceOp && event.surfaceOp !== 'append') return null;
    if (!event.data?.message || !Array.isArray(event.data.message.content)) return null;
  }
  if (event.type === 'command/run') {
    if (typeof event.data?.commandId !== 'string' || !event.data.commandId || typeof event.data?.name !== 'string' || !event.data.name) return null;
  }
  if (event.type === 'command/done') {
    if (typeof event.data?.commandId !== 'string' || !event.data.commandId || (event.data?.kind !== 'success' && event.data?.kind !== 'error')) return null;
  }
  if (event.type === 'compaction/start' || event.type === 'compaction/summary' || event.type === 'compaction/end') {
    if (typeof event.data?.compactionId !== 'string' || !event.data.compactionId) return null;
  }
  if (event.type === 'request/context') {
    if (typeof event.data?.provider !== 'string' || !event.data.provider
      || typeof event.data?.model !== 'string' || !event.data.model
      || !Number.isSafeInteger(event.data?.contextWindow) || event.data.contextWindow <= 0) {
      return null;
    }
  }
  let copy;
  try {
    copy = JSON.parse(JSON.stringify(event));
  } catch {
    return null;
  }
  if (copy.type === 'user/message') {
    if (!copy.surfaceOp) copy.surfaceOp = 'append';
    const kind = copy.data?.source?.kind;
    if (kind !== 'user' && Array.isArray(copy.data?.content)) {
      copy.data.content = truncateBlockText(copy.data.content, 12000);
    }
  }
  if (copy.type === 'developer/message' && copy.data?.message?.content) {
    copy.data.message.content = truncateBlockText(copy.data.message.content, 12000);
  }
  if (copy.type === 'assistant/message') {
    if (copy.data) {
      const firstTok = extractFirstTokenTime(event.data?.stream);
      copy.data.stream = Number.isSafeInteger(firstTok)
        ? [{ type: 'text-chunks', time0: firstTok, index: 0, dt: [], texts: [' '] }]
        : [];
    }
    if (copy.data?.message?.content) copy.data.message.content = truncateBlockText(copy.data.message.content, 60000);
  }
  if (copy.type === 'tool/result') {
    if (copy.data?.message?.content) copy.data.message.content = truncateBlockText(copy.data.message.content, 12000);
  }
  if (copy.type === 'tool/call' && typeof copy.data?.arguments === 'string' && copy.data.arguments.length > 20000) {
    copy.data.arguments = `${copy.data.arguments.slice(0, 20000)}\n…[truncated]`;
  }
  if (copy.type === 'command/run') {
    copy.data = {
      commandId: copy.data.commandId,
      name: copy.data.name,
      ...(typeof copy.data.args === 'string' ? { args: truncateCodePoints(copy.data.args, 1000) } : {}),
      source: { kind: 'user' },
    };
  }
  if (copy.type === 'command/done') {
    copy.data = {
      commandId: copy.data.commandId,
      kind: copy.data.kind,
      ...(typeof copy.data.text === 'string' ? { text: truncateCodePoints(copy.data.text, 1200) } : {}),
    };
  }
  if (copy.type === 'compaction/start') {
    copy.data = {
      compactionId: copy.data.compactionId,
      ...(Number.isSafeInteger(copy.data.turn) ? { turn: copy.data.turn } : {}),
      ...(typeof copy.data.sourceCommandId === 'string' && copy.data.sourceCommandId ? { sourceCommandId: copy.data.sourceCommandId } : {}),
    };
  }
  if (copy.type === 'compaction/summary') {
    copy.data = {
      compactionId: copy.data.compactionId,
      ...(typeof copy.data.sourceCommandId === 'string' && copy.data.sourceCommandId ? { sourceCommandId: copy.data.sourceCommandId } : {}),
      shadowedCount: Array.isArray(event.data?.shadowedSeqs)
        ? event.data.shadowedSeqs.length
        : Math.max(0, Number(event.data?.shadowedCount) || 0),
      shadowedTokenCount: Math.max(0, Number(event.data?.shadowedTokenCount) || 0),
    };
  }
  if (copy.type === 'compaction/end') {
    copy.data = {
      compactionId: copy.data.compactionId,
      ...(Number.isSafeInteger(copy.data.turn) ? { turn: copy.data.turn } : {}),
      ...(typeof copy.data.sourceCommandId === 'string' && copy.data.sourceCommandId ? { sourceCommandId: copy.data.sourceCommandId } : {}),
      ...(typeof copy.data.error === 'string' && copy.data.error ? { error: truncateCodePoints(copy.data.error, 600) } : {}),
    };
  }
  if (copy.type === 'request/context') {
    copy.data = {
      provider: copy.data.provider,
      model: copy.data.model,
      contextWindow: copy.data.contextWindow,
    };
  }
  return copy;
}

const SHA256_HEX_RE = /^(?:sha256:)?([0-9a-f]{64})$/i;
const ATTACHMENT_KEYS = new Set(['id', 'attachmentId', 'sha256', 'variantId', 'normalizedId', 'objectId']);

export function normalizeAttachmentHash(value) {
  if (typeof value !== 'string') return null;
  const m = SHA256_HEX_RE.exec(value.trim());
  return m ? m[1].toLowerCase() : null;
}

export function extractAttachmentIds(value) {
  const found = new Set();
  const stack = [value];
  const visited = new Set();
  while (stack.length > 0) {
    const cur = stack.pop();
    if (!cur || typeof cur !== 'object') continue;
    if (visited.has(cur)) continue;
    visited.add(cur);
    if (Array.isArray(cur)) {
      for (const item of cur) stack.push(item);
      continue;
    }
    for (const [k, v] of Object.entries(cur)) {
      if (typeof v === 'string' && ATTACHMENT_KEYS.has(k)) {
        const hash = normalizeAttachmentHash(v);
        if (hash) found.add(hash);
      } else if (v && typeof v === 'object') {
        stack.push(v);
      }
    }
  }
  return [...found];
}

export function extractFileAttachments(value) {
  const found = new Map();
  const stack = [value];
  const visited = new Set();
  while (stack.length > 0) {
    const cur = stack.pop();
    if (!cur || typeof cur !== 'object') continue;
    if (visited.has(cur)) continue;
    visited.add(cur);
    if (Array.isArray(cur)) {
      for (const item of cur) stack.push(item);
      continue;
    }
    if (cur.type === 'image') continue;
    const isImageObj = (typeof cur.mediaType === 'string' && cur.mediaType.toLowerCase().startsWith('image/'))
      || (typeof cur.width === 'number' && typeof cur.height === 'number');
    if (!isImageObj) {
      const rawId = cur.attachmentId || cur.sha256 || cur.id;
      const hash = normalizeAttachmentHash(rawId);
      if (hash && typeof cur.name === 'string' && cur.name.trim()) {
        found.set(`${hash}:${cur.name}`, { hash, name: cur.name.trim() });
      }
    }
    for (const v of Object.values(cur)) {
      if (v && typeof v === 'object') stack.push(v);
    }
  }
  return [...found.values()];
}

export function previewFromEvent(event) {
  if (!event || typeof event !== 'object') return null;
  if (event.type === 'user/message') {
    const kind = event.data?.source?.kind;
    if (kind && kind !== 'user') return null;
    const text = extractText(event.data?.content);
    return text ? truncate(text, 140) : null;
  }
  if (event.type === 'assistant/message') {
    const text = extractText(event.data?.message?.content);
    return text ? truncate(text, 140) : null;
  }
  if (event.type === 'session/title') return null;
  return null;
}

export function emptyStream(attemptId = '', revision = 0, turn = 0, step = 0) {
  return {
    attemptId: String(attemptId ?? ''),
    revision: Number(revision ?? 0),
    turn: Number(turn ?? 0),
    step: Number(step ?? 0),
    blocks: {},
    active: true,
    startedAt: now(),
    updatedAt: now(),
    finished: false,
    abandoned: false,
  };
}

export function applyStreamFrame(state, frame) {
  if (!state || !frame || typeof frame !== 'object') return state;
  if (frame.type === 'start') {
    state.attemptId = String(frame.attemptId ?? '');
    state.revision = Number(frame.revision ?? 0);
    state.turn = Number(frame.turn ?? 0);
    state.step = Number(frame.step ?? 0);
    state.blocks = {};
    state.active = true;
    state.finished = false;
    state.abandoned = false;
    state.endedAt = undefined;
    state.updatedAt = now();
    return state;
  }
  if (frame.attemptId !== undefined && state.attemptId && String(frame.attemptId) !== state.attemptId) {
    state.attemptId = String(frame.attemptId);
    state.blocks = {};
  }
  if (frame.revision !== undefined) state.revision = Number(frame.revision);
  state.updatedAt = now();
  if (frame.type === 'chunk' && frame.chunk && typeof frame.chunk === 'object') {
    const chunk = frame.chunk;
    const index = Number(chunk.index ?? 0);
    const key = String(index);
    let block = state.blocks[key];
    if (chunk.type === 'block-start') {
      if (!block) {
        block = chunk.blockType === 'tool-call'
          ? { type: 'tool-call', index, id: '', name: '', arguments: '' }
          : { type: chunk.blockType ?? 'text', index, text: '' };
        state.blocks[key] = block;
      }
    } else if (chunk.type === 'text-delta') {
      if (!block) block = state.blocks[key] = { type: 'text', index, text: '' };
      block.type = 'text';
      block.text = `${block.text ?? ''}${chunk.text ?? ''}`;
    } else if (chunk.type === 'reasoning-delta') {
      if (!block) block = state.blocks[key] = { type: 'reasoning', index, text: '' };
      block.type = 'reasoning';
      block.text = `${block.text ?? ''}${chunk.text ?? ''}`;
    } else if (chunk.type === 'tool-call-delta') {
      if (!block) block = state.blocks[key] = { type: 'tool-call', index, id: '', name: '', arguments: '' };
      block.type = 'tool-call';
      if (chunk.id !== undefined) block.id = String(chunk.id);
      if (chunk.name !== undefined) block.name = String(chunk.name);
      block.arguments = `${block.arguments ?? ''}${chunk.argumentsDelta ?? ''}`;
    } else if (chunk.type === 'block-end') {
      if (chunk.block && typeof chunk.block === 'object') {
        state.blocks[key] = { ...chunk.block, index };
      }
    } else if (chunk.type === 'usage') {
      state.usage = chunk.usage;
    } else if (chunk.type === 'finish') {
      state.finished = true;
      state.finishReason = chunk.reason?.kind;
    }
  } else if (frame.type === 'end') {
    state.active = false;
    state.endedAt = now();
    state.finished = true;
    if (frame.outcome?.kind === 'abandoned') state.abandoned = true;
  }
  return state;
}

export function streamSnapshot(state) {
  if (!state) return null;
  return {
    attemptId: state.attemptId,
    revision: state.revision,
    turn: state.turn,
    step: state.step,
    blocks: Object.values(state.blocks || {}).sort((a, b) => Number(a.index ?? 0) - Number(b.index ?? 0)),
    active: Boolean(state.active),
    startedAt: state.startedAt,
    updatedAt: state.updatedAt,
    usage: state.usage,
    finished: Boolean(state.finished),
    abandoned: Boolean(state.abandoned),
  };
}

export function parseFrontmatter(content) {
  const text = String(content ?? '');
  if (!text.startsWith('---')) return { data: {}, body: text };
  const end = text.indexOf('\n---', 3);
  if (end < 0) return { data: {}, body: text };
  const raw = text.slice(3, end).replace(/^\r?\n/, '');
  const body = text.slice(end + 4).replace(/^\r?\n/, '');
  const data = {};
  const lines = raw.split(/\r?\n/);
  let currentKey = null;
  let blockMode = null;
  for (const line of lines) {
    if (blockMode) {
      if (/^\s+/.test(line) || line.trim() === '') {
        data[currentKey] = `${data[currentKey] ?? ''}${data[currentKey] ? '\n' : ''}${line.replace(/^\s+/, '')}`;
        continue;
      }
      blockMode = null;
    }
    const match = /^([A-Za-z0-9_.-]+):\s*(.*)$/.exec(line);
    if (!match) continue;
    currentKey = match[1];
    const value = match[2].trim();
    if (value === '>' || value === '|') {
      data[currentKey] = '';
      blockMode = value;
    } else if (value.startsWith('[') && value.endsWith(']')) {
      data[currentKey] = value.slice(1, -1).split(',').map((item) => item.trim().replace(/^['"]|['"]$/g, '')).filter(Boolean);
    } else {
      data[currentKey] = value.replace(/^['"]|['"]$/g, '');
    }
  }
  return { data, body };
}

export function skillDescription(content, name) {
  const { data, body } = parseFrontmatter(content);
  if (typeof data.description === 'string' && data.description.trim()) return truncate(data.description, 700);
  const paragraph = body.split(/\r?\n\s*\r?\n/).map((part) => part.trim()).find((part) => part && !part.startsWith('#'));
  return truncate(paragraph || `Synced skill: ${name}`, 700);
}

let cachedDshVersion = undefined;
export function readDshRuntimeVersion() {
  if (cachedDshVersion !== undefined) return cachedDshVersion;
  const candidates = [];
  try {
    const argv1 = process.argv[1];
    if (typeof argv1 === 'string' && argv1.length > 0) {
      candidates.push(join(dirname(argv1), '..', 'package.json'));
      candidates.push(join(dirname(argv1), '..', '..', 'package.json'));
    }
  } catch { /* ignore */ }
  try {
    candidates.push(createRequire(import.meta.url).resolve('@deepseek-ai/dsh/package.json'));
  } catch { /* ignore */ }
  try {
    if (process.resourcesPath) {
      candidates.push(join(process.resourcesPath, 'app.asar', 'node_modules', '@deepseek-ai', 'dsh', 'package.json'));
      candidates.push(join(process.resourcesPath, 'app', 'node_modules', '@deepseek-ai', 'dsh', 'package.json'));
    }
  } catch { /* ignore */ }
  for (const file of candidates) {
    try {
      const pkg = JSON.parse(readFileSync(file, 'utf8'));
      if (pkg && (pkg.name === '@deepseek-ai/dsh' || pkg.name === 'deepseek-harness') && typeof pkg.version === 'string' && pkg.version.trim()) {
        cachedDshVersion = pkg.version.trim();
        return cachedDshVersion;
      }
    } catch { /* try next */ }
  }
  cachedDshVersion = '';
  return cachedDshVersion;
}

function parseSemver(value) {
  const m = /^v?(\d+)(?:\.(\d+))?(?:\.(\d+))?(?:-([0-9A-Za-z.-]+))?(?:\+.*)?$/.exec(String(value ?? '').trim());
  if (!m) return null;
  return {
    major: Number(m[1]),
    minor: m[2] === undefined ? 0 : Number(m[2]),
    patch: m[3] === undefined ? 0 : Number(m[3]),
    hasMinor: m[2] !== undefined,
    hasPatch: m[3] !== undefined,
    pre: m[4] === undefined ? [] : m[4].split('.'),
  };
}

function compareSemver(a, b) {
  for (const k of ['major', 'minor', 'patch']) {
    if (a[k] !== b[k]) return a[k] < b[k] ? -1 : 1;
  }
  if (a.pre.length === 0 && b.pre.length === 0) return 0;
  if (a.pre.length === 0) return 1;
  if (b.pre.length === 0) return -1;
  const len = Math.max(a.pre.length, b.pre.length);
  for (let i = 0; i < len; i += 1) {
    const x = a.pre[i];
    const y = b.pre[i];
    if (x === undefined) return -1;
    if (y === undefined) return 1;
    const xn = /^\d+$/.test(x);
    const yn = /^\d+$/.test(y);
    if (xn && yn) {
      if (Number(x) !== Number(y)) return Number(x) < Number(y) ? -1 : 1;
    } else if (xn !== yn) {
      return xn ? -1 : 1;
    } else if (x !== y) {
      return x < y ? -1 : 1;
    }
  }
  return 0;
}

function matchSemverClause(ver, rawClause) {
  const clause = rawClause.trim();
  if (!clause || clause === '*') return true;
  if (clause.startsWith('^')) {
    const base = parseSemver(clause.slice(1));
    if (!base) return true;
    if (compareSemver(ver, base) < 0) return false;
    const upper = base.major > 0
      ? { major: base.major + 1, minor: 0, patch: 0, pre: ['0'] }
      : base.minor > 0
        ? { major: 0, minor: base.minor + 1, patch: 0, pre: ['0'] }
        : { major: 0, minor: 0, patch: base.patch + 1, pre: ['0'] };
    return compareSemver(ver, upper) < 0;
  }
  if (clause.startsWith('~')) {
    const base = parseSemver(clause.slice(1));
    if (!base) return true;
    if (compareSemver(ver, base) < 0) return false;
    const upper = base.hasMinor
      ? { major: base.major, minor: base.minor + 1, patch: 0, pre: ['0'] }
      : { major: base.major + 1, minor: 0, patch: 0, pre: ['0'] };
    return compareSemver(ver, upper) < 0;
  }
  const m = /^(>=|<=|>|<|=)?\s*(.+)$/.exec(clause);
  if (!m) return true;
  const op = m[1] || '=';
  const target = parseSemver(m[2]);
  if (!target) return true;
  const cmp = compareSemver(ver, target);
  if (op === '>=') return cmp >= 0;
  if (op === '<=') return cmp <= 0;
  if (op === '>') return cmp > 0;
  if (op === '<') {
    // Match npm/DSH convention: "<0.4.0" rejects "0.4.0-rc.1" when no prerelease is given
    if (target.pre.length === 0 && ver.pre.length > 0
      && ver.major === target.major && ver.minor === target.minor && ver.patch === target.patch) {
      return false;
    }
    return cmp < 0;
  }
  return cmp === 0;
}

export function satisfiesDshEngine(runtimeVersion, engineRange) {
  const range = String(engineRange ?? '').trim();
  const rt = String(runtimeVersion ?? '').trim();
  if (!range || !rt) return true;
  const ver = parseSemver(rt);
  if (!ver) return true;
  const groups = range.split('||').map((g) => g.trim()).filter(Boolean);
  if (groups.length === 0) return true;
  for (const group of groups) {
    const clauses = group.replace(/(>=|<=|>|<|=|\^|~)\s+/g, '$1').split(/\s+/).filter(Boolean);
    if (clauses.every((c) => matchSemverClause(ver, c))) return true;
  }
  return false;
}

export function generateSyncToken() {
  return randomBytes(24).toString('base64url');
}

export function sanitizeNodeId(raw, fallback = 'node') {
  const cleaned = String(raw ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 32);
  if (cleaned.length >= 2) return cleaned;
  const fb = String(fallback || 'node').toLowerCase().replace(/[^a-z0-9-]+/g, '').slice(0, 32);
  return fb.length >= 2 ? fb : 'node';
}

export function buildWsLinkUrl(hubOrigin) {
  const raw = String(hubOrigin ?? '').trim();
  if (!raw) return '';
  let parsed;
  try {
    parsed = new URL(raw);
  } catch {
    return '';
  }
  const proto = parsed.protocol === 'https:' || parsed.protocol === 'wss:' ? 'wss:' : 'ws:';
  let path = parsed.pathname.replace(/\/+$/, '');
  if (!path.endsWith('/dsh-sync/link')) {
    path = `${path}/dsh-sync/link`;
  }
  return `${proto}//${parsed.host}${path}`;
}

export function buildHostProfile(platform = process.platform, dshVersion = readDshRuntimeVersion()) {
  if (platform === 'win32') {
    return {
      os: 'win32',
      osLabel: 'Windows',
      surface: 'desktop',
      surfaceLabel: '桌面端',
      viewports: ['wide', 'narrow'],
      hasGuiDesktop: true,
      profileLabel: 'Windows 桌面宽屏',
      dshVersion: dshVersion || '',
    };
  }
  if (platform === 'darwin') {
    return {
      os: 'darwin',
      osLabel: 'macOS',
      surface: 'desktop',
      surfaceLabel: '桌面端',
      viewports: ['wide', 'narrow'],
      hasGuiDesktop: true,
      profileLabel: 'macOS 桌面端',
      dshVersion: dshVersion || '',
    };
  }
  return {
    os: 'linux',
    osLabel: 'Linux',
    surface: 'web',
    surfaceLabel: '网页/移动端',
    viewports: ['mobile', 'narrow', 'wide'],
    hasGuiDesktop: false,
    profileLabel: 'Linux 无头云端（网页/手机端）',
    dshVersion: dshVersion || '',
  };
}

function formatPlatformListLabel(platforms) {
  const list = Array.isArray(platforms) && platforms.length > 0 ? platforms : ['win32', 'linux'];
  if (list.includes('*') || (list.includes('win32') && list.includes('linux'))) return '全系统（Windows/Linux）';
  return list.map((p) => platformLabel(p)).join(' / ');
}

function formatSurfaceListLabel(surfaces) {
  const list = Array.isArray(surfaces) && surfaces.length > 0 ? surfaces : ['desktop', 'web'];
  if (list.includes('*') || (list.includes('desktop') && list.includes('web'))) return '桌面 + 网页端';
  return list.map((s) => (s === 'desktop' ? '桌面端' : s === 'web' ? '网页/移动端' : s)).join(' / ');
}

function formatViewportListLabel(viewports) {
  const list = Array.isArray(viewports) && viewports.length > 0 ? viewports : ['all'];
  if (list.includes('all') || list.includes('*')) return '全分辨率通用';
  return list.map((v) => {
    if (v === 'mobile') return '手机竖屏';
    if (v === 'narrow') return '窄屏';
    if (v === 'wide') return '桌面宽屏';
    return v;
  }).join('·');
}

export function buildAdaptation({
  platforms = ['win32', 'linux'],
  surfaces = ['desktop', 'web'],
  viewports = ['all'],
  autoEnable = true,
  reason = '',
  overrideMode = 'auto',
} = {}, hostProfile = buildHostProfile()) {
  const normPlatforms = Array.isArray(platforms) && platforms.length > 0 ? [...new Set(platforms)] : ['win32', 'linux'];
  const normSurfaces = Array.isArray(surfaces) && surfaces.length > 0 ? [...new Set(surfaces)] : ['desktop', 'web'];
  const normViewports = Array.isArray(viewports) && viewports.length > 0 ? [...new Set(viewports)] : ['all'];
  const hp = hostProfile || buildHostProfile();
  const mode = overrideMode === 'force-on' || overrideMode === 'force-off' ? overrideMode : 'auto';
  const platformOk = normPlatforms.includes('*') || normPlatforms.includes(hp.os);
  const surfaceOk = normSurfaces.includes('*') || normSurfaces.includes(hp.surface);
  const viewportOk = normViewports.includes('all') || normViewports.includes('*') || normViewports.some((v) => hp.viewports.includes(v));
  const applicableOnLocal = mode === 'force-on'
    ? true
    : mode === 'force-off'
      ? false
      : Boolean(platformOk && surfaceOk && viewportOk && autoEnable !== false);
  return {
    platforms: normPlatforms,
    surfaces: normSurfaces,
    viewports: normViewports,
    platformOk,
    surfaceOk,
    viewportOk,
    autoEnable: autoEnable !== false,
    applicableOnLocal,
    overrideMode: mode,
    platformLabel: formatPlatformListLabel(normPlatforms),
    surfaceLabel: formatSurfaceListLabel(normSurfaces),
    viewportLabel: formatViewportListLabel(normViewports),
    reason: String(reason || ''),
  };
}

export function isProtectedPlugin(name) {
  const n = String(name || '').trim();
  if (!n) return true;
  return n === 'dsh-sync-center' || n.startsWith('@deepseek-ai/');
}

export function classifyPluginAdaptation(pkgJson, name, localOverrideMode = 'auto', hostProfile = buildHostProfile()) {
  const pkg = pkgJson && typeof pkgJson === 'object' ? pkgJson : {};
  const pkgName = String(name || pkg.name || '');
  const desc = String(pkg.description || '');
  const clientPlatform = String(pkg?.dsh?.client?.platform || '');
  const dshEngine = typeof pkg?.engines?.dsh === 'string' ? pkg.engines.dsh.trim() : '';
  const declaredPlatforms = Array.isArray(pkg?.dsh?.bundle?.platforms) && pkg.dsh.bundle.platforms.length > 0
    ? pkg.dsh.bundle.platforms.map((p) => String(p).toLowerCase())
    : (Array.isArray(pkg.os) && pkg.os.length > 0 ? pkg.os.filter((p) => !String(p).startsWith('!')).map((p) => String(p).toLowerCase()) : null);
  const hp = hostProfile || buildHostProfile();
  const runtimeVer = hp.dshVersion || '';
  const dshVersionOk = !dshEngine || !runtimeVer ? true : satisfiesDshEngine(runtimeVer, dshEngine);
  const withVersionCheck = (result) => {
    if (dshVersionOk) {
      return { ...result, dshEngine, dshVersionOk: true, installBlockedReason: '' };
    }
    const blockedMsg = `与当前 DSH 版本（${runtimeVer}）不兼容（要求 engines.dsh ${dshEngine}），已自动跳过安装`;
    return {
      ...result,
      dshEngine,
      dshVersionOk: false,
      installBlockedReason: blockedMsg,
      applicableOnLocal: localOverrideMode === 'force-on' ? true : false,
      reason: blockedMsg,
    };
  };

  if (isProtectedPlugin(pkgName)) {
    return withVersionCheck(buildAdaptation({
      platforms: ['*'],
      surfaces: ['*'],
      viewports: ['all'],
      autoEnable: true,
      reason: pkgName === 'dsh-sync-center' ? '同步中心核心插件（受保护）' : '官方内置核心插件（受保护，不同步）',
      overrideMode: localOverrideMode,
    }, hp));
  }

  const basePlatforms = declaredPlatforms && declaredPlatforms.length > 0
    ? [...new Set(declaredPlatforms.map((v) => (v === 'windows' || v === 'win' ? 'win32' : v === 'macos' || v === 'mac' ? 'darwin' : v)))]
    : ['win32', 'linux'];

  if (/always-show-model|mobile|narrow|compact/i.test(pkgName) || /phones?|mobile|narrow|手机|窄屏/i.test(desc)) {
    return withVersionCheck(buildAdaptation({
      platforms: basePlatforms,
      surfaces: ['web', 'desktop'],
      viewports: ['mobile', 'narrow'],
      autoEnable: hp.surface === 'web',
      reason: '手机/窄屏布局增强（网页端默认启用，桌面宽屏按需开启）',
      overrideMode: localOverrideMode,
    }, hp));
  }

  if (/pet|tray|desktop-host|cua|claude-style|skin|hotkey|overlay/i.test(pkgName) || clientPlatform === 'desktop') {
    const plat = declaredPlatforms ? basePlatforms : ['win32', 'darwin'];
    return withVersionCheck(buildAdaptation({
      platforms: plat,
      surfaces: ['desktop'],
      viewports: ['wide'],
      autoEnable: hp.surface === 'desktop',
      reason: '桌面端宽屏/GUI 专属（避免在手机窄屏或无头服务端遮挡界面）',
      overrideMode: localOverrideMode,
    }, hp));
  }

  if (/bark-push|push|notify|bark/i.test(pkgName)) {
    return withVersionCheck(buildAdaptation({
      platforms: basePlatforms,
      surfaces: ['desktop', 'web'],
      viewports: ['all'],
      autoEnable: true,
      reason: '全端推送通知（如避免双端重复推送可在单端禁用）',
      overrideMode: localOverrideMode,
    }, hp));
  }

  if (declaredPlatforms && declaredPlatforms.length > 0) {
    return withVersionCheck(buildAdaptation({
      platforms: basePlatforms,
      surfaces: basePlatforms.includes('win32') && !basePlatforms.includes('linux') ? ['desktop'] : ['desktop', 'web'],
      viewports: ['all'],
      autoEnable: true,
      reason: `插件声明适用系统：${formatPlatformListLabel(basePlatforms)}`,
      overrideMode: localOverrideMode,
    }, hp));
  }

  return withVersionCheck(buildAdaptation({
    platforms: ['win32', 'linux'],
    surfaces: ['desktop', 'web'],
    viewports: ['all'],
    autoEnable: true,
    reason: '全端通用插件（兼容 Windows/Linux 与桌面/网页端）',
    overrideMode: localOverrideMode,
  }, hp));
}

export function detectSkillAdaptation(content, name, overrides = {}, hostProfile = buildHostProfile()) {
  const hp = hostProfile || buildHostProfile();
  if (Array.isArray(overrides?.[name]) && overrides[name].length > 0) {
    return buildAdaptation({
      platforms: overrides[name],
      surfaces: overrides[name].includes('win32') && !overrides[name].includes('linux') ? ['desktop'] : ['desktop', 'web'],
      viewports: ['all'],
      autoEnable: true,
      reason: '已由用户手动覆盖适用平台',
      overrideMode: 'auto',
    }, hp);
  }
  const { data } = parseFrontmatter(content);
  const raw = data.platforms ?? data.platform ?? data.os ?? data.systems;
  if (raw) {
    const list = Array.isArray(raw) ? raw : String(raw).split(/[,\s]+/);
    const normalized = [];
    for (const item of list) {
      const value = String(item).toLowerCase();
      if (['win32', 'windows', 'win'].includes(value)) normalized.push('win32');
      else if (['linux', 'unix'].includes(value)) normalized.push('linux');
      else if (['darwin', 'macos', 'mac', 'osx'].includes(value)) normalized.push('darwin');
      else if (['*', 'all', 'any'].includes(value)) normalized.push('*');
    }
    if (normalized.length > 0) {
      const uniq = [...new Set(normalized)];
      return buildAdaptation({
        platforms: uniq,
        surfaces: uniq.includes('win32') && !uniq.includes('linux') ? ['desktop'] : ['desktop', 'web'],
        viewports: ['all'],
        autoEnable: true,
        reason: `Frontmatter 声明适用平台：${formatPlatformListLabel(uniq)}`,
      }, hp);
    }
  }
  const desc = typeof data.description === 'string' ? data.description : '';
  const n = String(name || '');
  if (/^(windows|win32|msstore|apkshellext|dex2js|ghidra|xlsx-a4|cpa-manager|deepseek-pp-native|kimi-webbridge|nami-webbridge)/i.test(n)
    || /Windows\s*桌面|PowerShell\s*专属|WPS\s*导出|Windows\s*Store|Win32/i.test(desc)) {
    return buildAdaptation({
      platforms: ['win32'],
      surfaces: ['desktop'],
      viewports: ['wide', 'narrow'],
      autoEnable: hp.os === 'win32',
      reason: '依赖 Windows 桌面/本地工具',
    }, hp);
  }
  if (/^(linux-|systemd-)/i.test(n) || /仅限\s*Linux|systemd\s*服务/i.test(desc)) {
    return buildAdaptation({
      platforms: ['linux'],
      surfaces: ['web'],
      viewports: ['all'],
      autoEnable: hp.os === 'linux',
      reason: '依赖 Linux 服务端环境',
    }, hp);
  }
  return buildAdaptation({
    platforms: ['win32', 'linux'],
    surfaces: ['desktop', 'web'],
    viewports: ['all'],
    autoEnable: true,
    reason: '跨平台通用技能',
  }, hp);
}

export function detectPlatforms(content, name, overrides = {}) {
  return detectSkillAdaptation(content, name, overrides).platforms;
}

export function detectMemoryAdaptation(item, content = '', overrides = {}, hostProfile = buildHostProfile(), currentHostId = '') {
  const hp = hostProfile || buildHostProfile();
  const relPath = String(item?.path || '');
  const shared = Boolean(item?.shared || relPath.startsWith('shared/'));
  const hostId = shared ? 'shared' : String(item?.hostId || (relPath.startsWith('hosts/') ? relPath.split('/')[1] : '') || '');
  const originOs = shared ? '*' : (hostId === 'pc' ? 'win32' : hostId === 'server' ? 'linux' : hp.os);
  const rawOverride = !shared && overrides && typeof overrides === 'object' ? overrides[relPath] : undefined;
  const overrideMode = ['auto', 'all', 'local-only', 'off'].includes(rawOverride) ? rawOverride : 'auto';
  const baseName = relPath.split('/').pop() || relPath;

  const makeMeta = (cfg) => {
    const base = buildAdaptation({
      platforms: cfg.platforms,
      surfaces: cfg.platforms.includes('win32') && !cfg.platforms.includes('linux') ? ['desktop'] : ['desktop', 'web'],
      viewports: ['all'],
      autoEnable: cfg.injectOnThisHost,
      reason: cfg.reason,
      overrideMode: cfg.overrideMode,
    }, hp);
    return {
      ...base,
      mode: cfg.mode,
      overrideMode: cfg.overrideMode,
      crossPlatform: cfg.crossPlatform,
      injectOnThisHost: cfg.injectOnThisHost,
      badgeLabel: cfg.badgeLabel,
      reason: cfg.reason,
    };
  };

  if (overrideMode === 'off') {
    return makeMeta({
      platforms: [],
      crossPlatform: false,
      injectOnThisHost: false,
      mode: 'off',
      overrideMode: 'off',
      badgeLabel: '不注入',
      reason: '已手动关闭上下文注入（仅保留文件同步查看）',
    });
  }
  if (shared || overrideMode === 'all') {
    return makeMeta({
      platforms: ['win32', 'linux'],
      crossPlatform: true,
      injectOnThisHost: true,
      mode: 'all',
      overrideMode: shared ? 'all' : overrideMode,
      badgeLabel: shared ? '全端注入' : '全平台同步',
      reason: shared
        ? '共享记忆 · 自动全平台同步并注入上下文'
        : '已设为全平台同步并注入所有节点上下文',
    });
  }
  if (overrideMode === 'local-only') {
    return makeMeta({
      platforms: [originOs],
      crossPlatform: false,
      injectOnThisHost: Boolean(currentHostId && hostId === currentHostId),
      mode: 'local-only',
      overrideMode: 'local-only',
      badgeLabel: originOs === 'win32' ? '仅 Windows' : originOs === 'linux' ? '仅 Linux' : '仅来源端',
      reason: '已设为仅来源主机注入（其他端只读参考）',
    });
  }

  // Automatic classification for hosts/* memory files
  const { data } = parseFrontmatter(String(content || ''));
  const rawFm = data?.platforms ?? data?.platform ?? data?.os;
  if (rawFm) {
    const list = (Array.isArray(rawFm) ? rawFm : String(rawFm).split(/[,\s]+/)).map((x) => String(x).toLowerCase());
    const hasWin = list.some((x) => ['win32', 'windows', 'win'].includes(x));
    const hasLinux = list.some((x) => ['linux', 'unix'].includes(x));
    const hasAll = list.some((x) => ['*', 'all', 'any'].includes(x));
    if (!hasAll && ((hasWin && !hasLinux) || (hasLinux && !hasWin))) {
      const onlyOs = hasWin ? 'win32' : 'linux';
      return makeMeta({
        platforms: [onlyOs],
        crossPlatform: false,
        injectOnThisHost: Boolean(currentHostId && hostId === currentHostId),
        mode: 'local-only',
        overrideMode: 'auto',
        badgeLabel: onlyOs === 'win32' ? '仅 Windows' : '仅 Linux',
        reason: 'Frontmatter 声明为单平台专属记忆（可手动切为全平台同步）',
      });
    }
  }

  const isGeneralIdentityOrMemory = /(IDENTITY|SOUL|USER|MEMORY|DOMAIN-NOTES|_memory\.md$)/i.test(baseName)
    || /User Memory Profile|Agent identity record|User profile record|Workspace Memory/i.test(String(content || '').slice(0, 400));
  const isPlatformPrefixed = /^(windows|win32|linux|systemd|macos|darwin)-/i.test(baseName);
  const textSample = String(content || '').slice(0, 4000);
  const heavyWinOps = /\b(regedit|HKLM|HKCU|New-ScheduledTask|Invoke-CimMethod|WPS\.Application|winget|choco)\b/i.test(textSample);
  const heavyLinuxOps = /\b(systemctl\s+(enable|start|restart)|\/etc\/systemd\/|\/etc\/nginx\/|apt-get\s+install|iptables\s+-A)\b/i.test(textSample);

  if (isPlatformPrefixed || (!isGeneralIdentityOrMemory && (heavyWinOps || heavyLinuxOps))) {
    return makeMeta({
      platforms: [originOs],
      crossPlatform: false,
      injectOnThisHost: Boolean(currentHostId && hostId === currentHostId),
      mode: 'local-only',
      overrideMode: 'auto',
      badgeLabel: originOs === 'win32' ? '仅 Windows' : originOs === 'linux' ? '仅 Linux' : '仅来源端',
      reason: '识别为单平台专属记忆，默认仅来源主机注入（可手动切为全平台同步）',
    });
  }

  return makeMeta({
    platforms: ['win32', 'linux'],
    crossPlatform: true,
    injectOnThisHost: true,
    mode: 'all',
    overrideMode: 'auto',
    badgeLabel: '全平台自适应',
    reason: '自适应记忆 · 已自动全平台同步并注入上下文（路径按当前主机适配）',
  });
}

export function detectScheduleAdaptation(item, hostProfile = buildHostProfile()) {
  const hostId = item?.hostId || '';
  const prompt = String(item?.prompt || '');
  const targetOs = hostId === 'pc' ? 'win32' : hostId === 'server' ? 'linux' : hostProfile.os;
  const targetSurface = hostId === 'pc' ? 'desktop' : hostId === 'server' ? 'web' : hostProfile.surface;
  let warning = '';
  if (targetOs === 'linux' && (/[A-Za-z]:\\/.test(prompt) || /\b(pwsh|powershell|WPS|Invoke-CimMethod)\b/i.test(prompt))) {
    warning = '提示词包含 Windows 路径/命令（如盘符或 pwsh/WPS），在 Linux 云端可能无法直接执行';
  } else if (targetOs === 'win32' && (/(?:^|\s)\/(?:root|home|srv|etc)\//.test(prompt) || /\b(systemctl|journalctl|apt|dnf)\b/i.test(prompt))) {
    warning = '提示词包含 Linux 路径/命令（如 /root/ 或 systemctl），在 Windows 桌面端可能无法直接执行';
  }
  return {
    targetOs,
    targetSurface,
    targetLabel: targetOs === 'win32' ? 'Windows 桌面执行' : 'Linux 云端执行',
    warning,
    reason: warning || (targetOs === 'win32' ? '由 Windows 桌面端独占执行（本机定时）' : '由 Linux 云端服务器独占执行（7×24）'),
  };
}

export function platformMatches(platforms, platform = process.platform) {
  if (!Array.isArray(platforms) || platforms.length === 0) return true;
  return platforms.includes('*') || platforms.includes(platform);
}

export function platformLabel(platform) {
  if (platform === 'win32') return 'Windows';
  if (platform === 'linux') return 'Linux';
  if (platform === 'darwin') return 'macOS';
  return String(platform || '未知');
}

export function humanBytes(bytes) {
  const n = Number(bytes || 0);
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(2)} MB`;
}

export function timingLabel(entry) {
  if (!entry || typeof entry !== 'object') return '未知计划';
  switch (entry.kind) {
    case 'daily': return `每天 ${entry.time || '--:--'}${entry.timeZone ? ` · ${entry.timeZone}` : ''}`;
    case 'weekly': return `每周 ${Array.isArray(entry.weekdays) ? entry.weekdays.join(',') : '?'} ${entry.time || '--:--'}`;
    case 'every': return `每 ${entry.everySeconds ?? '?'} 秒`;
    case 'after': return `一次性 · ${entry.afterSeconds ?? '?'} 秒后`;
    case 'at': return `一次性 · ${entry.scheduledAt || '--'}`;
    case 'cron': return `Cron ${entry.expression || ''}${entry.timeZone ? ` · ${entry.timeZone}` : ''}`;
    case 'rrule': return `RRULE ${String(entry.rrule || '').replace(/\n/g, ' ')}`;
    default: return String(entry.kind || '未知计划');
  }
}

export function frameBytes(frame) {
  return Buffer.byteLength(JSON.stringify(frame), 'utf8');
}

export function safeFileBasename(name) {
  const cleaned = String(name ?? '')
    .replace(/[<>:"/\\|?*\x00-\x1f]+/g, '_')
    .replace(/^\.+/, '')
    .trim();
  return cleaned ? cleaned.slice(0, 180) : 'file';
}

export function isAbsoluteRemotePath(p) {
  if (typeof p !== 'string') return false;
  const s = p.trim();
  if (!s || /[\r\n\0]/.test(s)) return false;
  if (/^(?:https?|data|file|mailto|conversation|blob):/i.test(s) || s.startsWith('#')) return false;
  return /^\/[^\r\n]+/.test(s) || /^[A-Za-z]:[\\/][^\r\n]+/.test(s);
}

function splitMarkdownTarget(rawTarget) {
  const s = String(rawTarget || '').trim();
  const hashIdx = s.indexOf('#');
  if (hashIdx > 0) {
    return { base: s.slice(0, hashIdx), suffix: s.slice(hashIdx) };
  }
  return { base: s, suffix: '' };
}

export function extractMarkdownFilePaths(text) {
  if (typeof text !== 'string' || !text) return [];
  const out = [];
  const seen = new Set();
  const re = /!?\[[^\]]*\]\((?:<([^>\r\n]+)>|([^)\s\r\n]+))\)/g;
  let m;
  while ((m = re.exec(text)) !== null) {
    const raw = (m[1] !== undefined ? m[1] : m[2]) || '';
    const { base } = splitMarkdownTarget(raw);
    if (!isAbsoluteRemotePath(base)) continue;
    if (!seen.has(base)) {
      seen.add(base);
      out.push(base);
    }
  }
  return out;
}

export function resolveNodeBadgeLabels(nodes) {
  const map = new Map();
  if (!Array.isArray(nodes)) return map;
  const pcNodes = [];
  for (const n of nodes) {
    if (!n || !n.instanceId) continue;
    const raw = String(n.badgeLabel || '').trim();
    const fallback = String(n.displayName || n.instanceId || '').trim().slice(0, 8) || String(n.instanceId);
    const isGenericPc = /^pc$/i.test(raw)
      || (!raw && String(n.instanceId).toLowerCase() === 'pc');
    if (isGenericPc) {
      pcNodes.push(n);
    } else {
      map.set(n.instanceId, raw || fallback);
    }
  }
  pcNodes.sort((a, b) => String(a.instanceId).localeCompare(String(b.instanceId)));
  if (pcNodes.length === 1) {
    map.set(pcNodes[0].instanceId, 'PC');
  } else {
    pcNodes.forEach((n, idx) => {
      map.set(n.instanceId, `PC${idx + 1}`);
    });
  }
  return map;
}

export function rewriteMarkdownFilePaths(text, mapper) {
  if (typeof text !== 'string' || !text || typeof mapper !== 'function') return text;
  return text.replace(/(!?\[[^\]]*\]\()(?:<([^>\r\n]+)>|([^)\s\r\n]+))(\))/g, (full, prefix, angleTarget, plainTarget, close) => {
    const raw = (angleTarget !== undefined ? angleTarget : plainTarget) || '';
    const { base, suffix } = splitMarkdownTarget(raw);
    if (!isAbsoluteRemotePath(base)) return full;
    const mapped = mapper(base);
    if (!mapped || typeof mapped !== 'string') return full;
    return `${prefix}<${mapped}${suffix}>${close}`;
  });
}
