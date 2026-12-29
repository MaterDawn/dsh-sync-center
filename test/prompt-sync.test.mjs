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

const tmpOwner = mkdtempSync(join(tmpdir(), 'dsh-sync-pr-owner-'));
const tmpPeer = mkdtempSync(join(tmpdir(), 'dsh-sync-pr-peer-'));

try {
  let localAborted = false;
  let mode = 'hang'; // 'hang' | 'local-answer' | 'no-provider' | 'unavailable'
  const uq = {
    async dispatch(request) {
      if (mode === 'no-provider') {
        const err = new Error('no user-questions answerer accepted the request');
        err.code = 'NO_PROVIDER';
        throw err;
      }
      if (mode === 'local-answer') {
        return { answers: [{ id: 'q1', selected: ['Local choice'] }] };
      }
      return await new Promise((resolve, reject) => {
        request.signal?.addEventListener('abort', () => {
          localAborted = true;
          reject(request.signal.reason || new Error('aborted'));
        }, { once: true });
      });
    },
  };
  let approvalLocalAborted = false;
  const ap = {
    async decide(req) {
      if (mode === 'unavailable') return 'unavailable';
      return await new Promise((resolve) => {
        req.signal?.addEventListener('abort', () => {
          approvalLocalAborted = true;
          resolve('cancelled');
        }, { once: true });
      });
    },
  };

  const ownerCtx = {
    get(name) {
      if (name === 'userQuestions') return uq;
      if (name === 'approval') return ap;
      return undefined;
    },
    credentials: { get: async () => 'test-token-placeholder-00000000', set: async () => {} },
    logger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
  };

  const owner = new SyncCenter(ownerCtx, {
    role: 'node', instanceId: 'node-a', displayName: 'PC A', stateDir: tmpOwner, peerOfflineGraceMs: 25,
  });
  owner.tokenConfigured = true;
  owner.installPromptSyncHooks();

  const wsToHub = new FakeWs();
  owner.attachSocket(wsToHub, true);
  wsToHub.peerHello = true;
  wsToHub.remoteNodeId = 'hub';
  owner.nodes.set('hub', { instanceId: 'hub', displayName: 'Hub', role: 'hub', online: true, ws: wsToHub });
  owner.link.online = true;

  const sessionObj = { id: 'sess-p1', header: { cwd: '/tmp/work' } };

  // 1. Remote peer answers live ask_user_question -> resolves on owner & aborts local popup
  mode = 'hang';
  localAborted = false;
  wsToHub.sent.length = 0;
  const askPromise = uq.dispatch({
    agent: { session: sessionObj },
    wait: { callId: 'call-1', timed: true },
    questions: [{ id: 'q1', question: 'Pick one?', options: [{ label: 'Opt A' }, { label: 'Opt B' }] }],
  });
  await new Promise((r) => setTimeout(r, 20));
  const openFrame = wsToHub.sent.find((f) => f.type === 'prompt.open');
  assert.ok(openFrame, 'owner must send prompt.open');
  assert.equal(openFrame.prompt.kind, 'question');
  assert.equal(openFrame.prompt.callId, 'call-1');

  const resp = await owner.executeRpc('prompt.respond', {
    promptId: openFrame.prompt.promptId,
    sessionId: 'sess-p1',
    callId: 'call-1',
    kind: 'question',
    answer: { answers: [{ id: 'q1', selected: ['Opt B'] }] },
  });
  assert.equal(resp.resolved, 'live');
  const askResult = await askPromise;
  assert.deepEqual(askResult, { answers: [{ id: 'q1', selected: ['Opt B'] }] });
  assert.equal(localAborted, true, 'local popup must be aborted when answered remotely');
  assert.ok(wsToHub.sent.some((f) => f.type === 'prompt.close' && f.promptId === openFrame.prompt.promptId), 'owner must broadcast prompt.close');

  // 2. Local UI answers first -> resolves locally and broadcasts prompt.close
  mode = 'local-answer';
  wsToHub.sent.length = 0;
  const localRes = await uq.dispatch({
    agent: { session: sessionObj },
    wait: { callId: 'call-2', timed: true },
    questions: [{ id: 'q1', question: 'Local?' }],
  });
  assert.deepEqual(localRes, { answers: [{ id: 'q1', selected: ['Local choice'] }] });
  assert.ok(wsToHub.sent.some((f) => f.type === 'prompt.close'));

  // 3. Headless host (NO_PROVIDER from local UI) stays open and resolves when remote peer answers
  mode = 'no-provider';
  wsToHub.sent.length = 0;
  const headlessPromise = uq.dispatch({
    agent: { session: sessionObj },
    wait: { callId: 'call-3', timed: true },
    questions: [{ id: 'q1', question: 'Headless?' }],
  });
  await new Promise((r) => setTimeout(r, 25));
  const headlessOpen = wsToHub.sent.find((f) => f.type === 'prompt.open');
  assert.ok(headlessOpen, 'headless prompt must open remotely');
  await owner.executeRpc('prompt.respond', {
    promptId: headlessOpen.prompt.promptId,
    kind: 'question',
    answer: { answers: [{ id: 'q1', selected: [], custom: 'Remote text' }] },
  });
  assert.deepEqual(await headlessPromise, { answers: [{ id: 'q1', selected: [], custom: 'Remote text' }] });

  // 4. Approval request -> remote allows once, aborts local popup, ignores 'unavailable'
  mode = 'hang';
  approvalLocalAborted = false;
  wsToHub.sent.length = 0;
  const appPromise = ap.decide({ agent: { session: sessionObj }, toolName: 'bash', callId: 'call-ap-1', reason: 'Run command' }, sessionObj);
  await new Promise((r) => setTimeout(r, 20));
  const appOpen = wsToHub.sent.find((f) => f.type === 'prompt.open' && f.prompt.kind === 'approval');
  assert.ok(appOpen, 'approval must broadcast prompt.open');
  await owner.executeRpc('prompt.respond', {
    promptId: appOpen.prompt.promptId,
    kind: 'approval',
    outcome: 'allowed-once',
  });
  assert.equal(await appPromise, 'allowed-once');
  assert.equal(approvalLocalAborted, true, 'local approval popup must abort when decided remotely');

  // 4b. Approval 'unavailable' locally is ignored when peer is online
  mode = 'unavailable';
  wsToHub.sent.length = 0;
  const appPromise2 = ap.decide({ agent: { session: sessionObj }, toolName: 'write', callId: 'call-ap-2', reason: 'Write file' }, sessionObj);
  await new Promise((r) => setTimeout(r, 25));
  const appOpen2 = wsToHub.sent.find((f) => f.type === 'prompt.open' && f.prompt.callId === 'call-ap-2');
  assert.ok(appOpen2);
  await owner.executeRpc('prompt.respond', {
    promptId: appOpen2.prompt.promptId,
    kind: 'approval',
    outcome: 'rejected',
  });
  assert.equal(await appPromise2, 'rejected');

  // 5. Peer disconnect clears stale remotePrompts on peer
  const peer = new SyncCenter({
    get: () => undefined,
    credentials: { get: async () => 'test-token-placeholder-00000000', set: async () => {} },
    logger: () => ({ info() {}, warn() {}, error() {}, debug() {} }),
  }, { role: 'hub', instanceId: 'hub', displayName: 'Hub', stateDir: tmpPeer, peerOfflineGraceMs: 25 });
  peer.handleRemotePromptOpen({ prompt: { promptId: 'stale-1', hostId: 'node-a', sessionId: 'sess-p1', kind: 'question', questions: [] } }, null);
  assert.equal(peer.remotePrompts.has('stale-1'), true);
  peer.handlePeerOffline('node-a');
  assert.equal(peer.remotePrompts.has('stale-1'), false);

  owner.dispose?.();
  peer.dispose?.();
  console.log('prompt-sync.test.mjs: PASS');
} finally {
  rmSync(tmpOwner, { recursive: true, force: true });
  rmSync(tmpPeer, { recursive: true, force: true });
}
