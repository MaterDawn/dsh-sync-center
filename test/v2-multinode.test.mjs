import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as util from '../lib/util.js';
import { SyncCenter } from '../lib/sync-center.js';

// 1. Semver compatibility gating
assert.equal(util.satisfiesDshEngine('0.4.0-rc.1', '>=0.2.2-rc.1 <0.4.0-0'), false, '0.4.0-rc.1 must fail <0.4.0-0');
assert.equal(util.satisfiesDshEngine('0.4.0-rc.1', '>=0.2.0'), true, '0.4.0-rc.1 must satisfy >=0.2.0');
assert.equal(util.satisfiesDshEngine('0.3.0-rc.5', '>=0.2.2-rc.1 <0.4.0-0'), true, '0.3.0-rc.5 must satisfy <0.4.0-0');
assert.equal(util.satisfiesDshEngine('0.4.0-rc.1', '>=0.2.0 <0.4.0'), false, '0.4.0-rc.1 must fail <0.4.0');
assert.equal(util.satisfiesDshEngine('1.0.0', '>=0.2.0'), true, '1.0.0 must satisfy >=0.2.0');
assert.equal(util.satisfiesDshEngine('0.4.0-rc.1', ''), true, 'empty range allowed');

// 2. URL & identity helpers
assert.equal(util.buildWsLinkUrl('http://hub.example/dsh'), 'ws://hub.example/dsh/dsh-sync/link');
assert.equal(util.buildWsLinkUrl('https://hub.example/dsh/'), 'wss://hub.example/dsh/dsh-sync/link');
assert.equal(util.buildWsLinkUrl('http://127.0.0.1:3080'), 'ws://127.0.0.1:3080/dsh-sync/link');
assert.match(util.generateSyncToken(), /^[A-Za-z0-9_-]{32}$/);
assert.equal(util.sanitizeNodeId('My Office PC!', 'fallback'), 'my-office-pc');

// 3. Multi-node Hub relay + per-node offline isolation + reveal_token
class FakeWs extends EventEmitter {
  constructor() {
    super();
    this.readyState = 1;
    this.sent = [];
  }
  send(data) { this.sent.push(JSON.parse(data)); }
  ping() {}
  close() { this.readyState = 3; this.emit('close'); }
  terminate() { this.readyState = 3; this.emit('close'); }
}

const tmp = mkdtempSync(join(tmpdir(), 'dsh-sync-v2-test-'));
try {
  const ctx = {
    get: () => undefined,
    credentials: {
      get: async () => 'test-token-placeholder-00000000',
      resolve: async () => ({ value: 'test-token-placeholder-00000000' }),
      set: async () => {},
    },
    logger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
  };
  const hub = new SyncCenter(ctx, {
    role: 'hub',
    instanceId: 'hub',
    displayName: 'Test Hub',
    badgeLabel: 'Hub',
    badgeColor: 'blue',
    stateDir: tmp,
    peerOfflineGraceMs: 40,
  });
  hub.tokenConfigured = true;
  hub.link.online = false;

  const revealed = await hub.executeUiAction({ action: 'reveal_token' });
  assert.equal(revealed.configured, true);
  assert.equal(revealed.token.length > 0, true);

  const wsA = new FakeWs();
  const wsB = new FakeWs();
  hub.attachSocket(wsA, false);
  hub.attachSocket(wsB, false);

  await hub.handleIncoming(wsA, JSON.stringify({
    type: 'hello', protocol: 1, instanceId: 'node-a', displayName: 'PC A',
    badgeLabel: 'PCA', badgeColor: 'teal', role: 'node', platform: 'win32', platformLabel: 'Windows',
  }));
  await hub.handleIncoming(wsB, JSON.stringify({
    type: 'hello', protocol: 1, instanceId: 'node-b', displayName: 'Mac B',
    badgeLabel: 'MacB', badgeColor: 'purple', role: 'node', platform: 'darwin', platformLabel: 'macOS',
  }));

  assert.equal(hub.isNodeOnline('node-a'), true);
  assert.equal(hub.isNodeOnline('node-b'), true);

  await hub.handleIncoming(wsA, JSON.stringify({
    type: 'session.upsert',
    session: { id: 'sess-a', hostId: 'node-a', title: 'Task A', running: true, folderKey: 'node-a:ws1', updatedAt: Date.now() },
  }));
  await hub.handleIncoming(wsB, JSON.stringify({
    type: 'session.upsert',
    session: { id: 'sess-b', hostId: 'node-b', title: 'Task B', running: true, folderKey: 'node-b:ws1', updatedAt: Date.now() },
  }));

  assert.ok(wsB.sent.some((m) => m.type === 'session.upsert' && m.session?.id === 'sess-a'), 'Hub must fan out sess-a to node-b');

  wsB.sent.length = 0;
  wsA.sent.length = 0;
  await hub.handleIncoming(wsA, JSON.stringify({
    type: 'rpc', id: 'rpc-1', method: 'folder.rename', targetNodeId: 'node-b',
    params: { folderKey: 'node-b:ws1', title: 'Renamed' },
  }));
  assert.ok(wsB.sent.some((m) => m.type === 'rpc' && m.id === 'rpc-1' && m.method === 'folder.rename'));
  await hub.handleIncoming(wsB, JSON.stringify({ type: 'rpc.result', id: 'rpc-1', ok: true, result: { renamed: true } }));
  assert.ok(wsA.sent.some((m) => m.type === 'rpc.result' && m.id === 'rpc-1' && m.ok === true));

  wsA.close();
  await new Promise((r) => setTimeout(r, 90));

  assert.equal(hub.isNodeOnline('node-a'), false);
  assert.equal(hub.isNodeOnline('node-b'), true);
  assert.equal(hub.sessions.get('sess-a')?.running, false);
  assert.equal(hub.sessions.get('sess-a')?.offlineInterrupted, true);
  assert.equal(hub.sessions.get('sess-b')?.running, true);

  const blocked = util.classifyPluginAdaptation(
    { name: 'example-incompatible', engines: { dsh: '>=0.2.2-rc.1 <0.4.0-0' } },
    'example-incompatible', 'auto', { platform: 'win32', surface: 'desktop', dshVersion: '0.4.0-rc.1' }
  );
  assert.equal(blocked.dshVersionOk, false);
  assert.ok(blocked.installBlockedReason);

  const allowed = util.classifyPluginAdaptation(
    { name: 'example-compatible', engines: { dsh: '>=0.2.0' } },
    'example-compatible', 'auto', { platform: 'win32', surface: 'desktop', dshVersion: '0.4.0-rc.1' }
  );
  assert.equal(allowed.dshVersionOk, true);

  hub.dispose?.();
  console.log('v2-multinode.test.mjs: PASS');
} finally {
  rmSync(tmp, { recursive: true, force: true });
}
