import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { SyncCenter } from '../lib/sync-center.js';

class FakeWs extends EventEmitter {
  constructor() { super(); this.readyState = 1; this.sent = []; }
  send(data) { this.sent.push(JSON.parse(data)); }
  ping() {}
  close() { this.readyState = 3; this.emit('close'); }
  terminate() { this.readyState = 3; this.emit('close'); }
}

const tmpHub = mkdtempSync(join(tmpdir(), 'dsh-sync-fo-hub-'));
const tmpNode = mkdtempSync(join(tmpdir(), 'dsh-sync-fo-node-'));

try {
  const appended = [];
  const makeSession = (id, cwd, initialEvents = []) => {
    const events = [...initialEvents];
    return {
      id,
      header: { cwd },
      get seq() { return events.length - 1; },
      snapshotEvents() { return events; },
      append(type, data, opts) {
        const ev = { seq: events.length, type, data, ...(opts ? { opts } : {}) };
        events.push(ev);
        appended.push(ev);
      },
    };
  };

  const sessionObj = makeSession('session-fo-1', join(tmpHub, 'remote-workspaces', 'node-a'), [
    { seq: 0, type: 'turn/start', data: { turn: 1 } },
    { seq: 1, type: 'step/start', data: { turn: 1, step: 1 } },
    { seq: 2, type: 'assistant/message', data: { message: { content: [{ type: 'tool-call', id: 'tc-1', name: 'bash', arguments: '{"cmd":"ls"}' }] } } },
  ]);

  let origPromptCalls = 0;
  let shouldFailOrigPrompt = false;
  const sc = {
    async prompt() {
      origPromptCalls += 1;
      if (shouldFailOrigPrompt) throw new Error('Model not selected');
      sessionObj.append('user/message', { text: 'continued locally' });
      return { accepted: true };
    },
    async cancel() { return { cancelled: true, local: true }; },
  };

  const rollSession = makeSession('session-rb-1', join(tmpHub, 'remote-workspaces', 'node-a'), []);
  const hubCtx = {
    sessionController: sc,
    get(name) {
      if (name === 'sessions') {
        return { get: (id) => (id === 'session-fo-1' ? sessionObj : id === 'session-rb-1' ? rollSession : undefined) };
      }
      return undefined;
    },
    credentials: { get: async () => 'test-token-placeholder-00000000', set: async () => {} },
    logger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
  };

  const hub = new SyncCenter(hubCtx, {
    role: 'hub',
    instanceId: 'hub',
    displayName: 'Hub Server',
    stateDir: tmpHub,
    peerOfflineGraceMs: 20,
  });
  hub.tokenConfigured = true;
  hub.installNativeRouteHooks();

  hub.nodes.set('node-a', { instanceId: 'node-a', displayName: 'Node A', role: 'node', online: false });
  hub.proxyWorkspacesByFolderKey.set('node-a:ws1', {
    folderKey: 'node-a:ws1', hostId: 'node-a', hostLabel: 'Node A', title: 'Remote WS',
    localProxyPath: join(tmpHub, 'remote-workspaces', 'node-a'),
  });
  hub.sessions.set('session-rb-1', {
    id: 'session-rb-1', hostId: 'node-a', hostLabel: 'Node A', folderKey: 'node-a:ws1',
    title: 'Rollback Test', running: false, lastSeq: -1, ownerEpoch: 0,
  });
  hub.mirrorSessionIds.add('session-rb-1');

  // 1. Pre-flight failure rolls back cleanly
  shouldFailOrigPrompt = true;
  await assert.rejects(
    () => sc.prompt({ sessionId: 'session-rb-1', content: [{ type: 'text', text: 'hello' }] }),
    /Model not selected/
  );
  assert.equal(hub.sessions.get('session-rb-1').hostId, 'node-a');
  assert.equal(hub.takenOverLocalIds.has('session-rb-1'), false);
  assert.equal(hub.mirrorSessionIds.has('session-rb-1'), true);

  // 2. Full offline failover + dangling turn/tool closure
  hub.sessions.set('session-fo-1', {
    id: 'session-fo-1', hostId: 'node-a', hostLabel: 'Node A', folderKey: 'node-a:ws1',
    title: 'Failover Test', running: false, offlineInterrupted: true, lastSeq: 2, ownerEpoch: 0, ownerChangedAt: 0,
  });
  hub.mirrorSessionIds.add('session-fo-1');
  shouldFailOrigPrompt = false;
  const res = await sc.prompt({ sessionId: 'session-fo-1', content: [{ type: 'text', text: 'continue here' }] });
  assert.deepEqual(res, { accepted: true });
  assert.equal(origPromptCalls, 2);
  assert.deepEqual(appended.map((e) => e.type), ['tool/call', 'tool/result', 'step/end', 'turn/end', 'user/message']);
  assert.equal(appended[3].data.reason.kind, 'abandoned');

  const after = hub.sessions.get('session-fo-1');
  assert.equal(after.hostId, 'hub');
  assert.equal(after.ownerEpoch, 1);
  assert.equal(after.takenOverFrom, 'node-a');
  assert.equal(after.takeoverBaseSeq, 6);
  assert.equal(hub.isMirrorSession('session-fo-1', sessionObj.header.cwd), false);
  assert.equal(hub.resolveRemoteRouteForSessionId('session-fo-1'), null);

  // 3. Cancel routes locally after takeover
  assert.equal((await sc.cancel({ sessionId: 'session-fo-1' })).local, true);

  // 4. Reconnect yield on original owner & ignore stale epoch on new owner
  const nodeA = new SyncCenter({
    get: () => undefined,
    credentials: { get: async () => 'test-token-placeholder-00000000', set: async () => {} },
    logger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
  }, { role: 'node', instanceId: 'node-a', displayName: 'Node A', stateDir: tmpNode });
  nodeA.sessions.set('session-fo-1', { id: 'session-fo-1', hostId: 'node-a', hostLabel: 'Node A', lastSeq: 2, ownerEpoch: 0, ownerChangedAt: 0 });
  nodeA.handleRemoteSessionUpsert({ ...after, lastSeq: 7 });
  assert.equal(nodeA.sessions.get('session-fo-1').hostId, 'hub');
  assert.equal(nodeA.historySynced.get('session-fo-1'), 6);
  assert.equal(nodeA.mirroredRemoteSeq.get('session-fo-1'), 6);

  const ws = new FakeWs();
  hub.attachSocket(ws, false);
  await hub.handleIncoming(ws, JSON.stringify({
    type: 'hello', protocol: 1, instanceId: 'node-a', displayName: 'Node A', role: 'node', platform: 'win32',
  }));
  hub.handleRemoteSessionUpsert({ id: 'session-fo-1', hostId: 'node-a', hostLabel: 'Node A', lastSeq: 2, ownerEpoch: 0, ownerChangedAt: 0 });
  assert.equal(hub.sessions.get('session-fo-1').hostId, 'hub');

  hub.dispose?.();
  nodeA.dispose?.();
  console.log('offline-failover.test.mjs: PASS');
} finally {
  rmSync(tmpHub, { recursive: true, force: true });
  rmSync(tmpNode, { recursive: true, force: true });
}
