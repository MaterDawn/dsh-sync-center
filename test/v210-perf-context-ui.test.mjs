import assert from 'node:assert/strict';
import { existsSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import http from 'node:http';
import { WebSocketServer } from '../vendor/ws/wrapper.mjs';
import { SyncCenter } from '../lib/sync-center.js';
import { compactEvent, detectMemoryAdaptation, extractFirstTokenTime, previewFromEvent, resolveNodeBadgeLabels } from '../lib/util.js';

function makeTmpHome(prefix) {
  return mkdtempSync(join(tmpdir(), `dsh-sync-v210-${prefix}-`));
}

function makeCenter(home, opts = {}) {
  const prevHome = process.env.DSH_HOME;
  process.env.DSH_HOME = home;
  const ctx = {
    logger: { info() {}, warn() {}, error() {}, debug() {} },
    workspaceRegistry: { workspaceIds: [], pinnedSessionIds: [], archivedSessionIds: [], list: () => [], get: () => undefined },
    workspaceController: {},
    sessionController: { async list() { return { items: [] }; } },
    on() {},
    emit() {},
    get() { return undefined; },
    inject() {},
  };
  const center = new SyncCenter(ctx, {
    instanceId: opts.instanceId || 'pc',
    role: opts.role || 'node',
    displayName: opts.displayName || 'PC',
    stateDir: join(home, 'dsh-sync'),
  });
  process.env.DSH_HOME = prevHome;
  return center;
}

const homeA = makeTmpHome('a');
const homeB = makeTmpHome('b');
try {
  // 1. compactEvent keeps context injections & developer/message, drops compact-checkpoint
  const agCtx = compactEvent({
    type: 'user/message',
    seq: 1,
    surfaceOp: 'append',
    data: {
      id: 'ctx-1',
      role: 'user',
      source: { kind: 'agent-instructions', form: 'instructions', changes: [{ path: '~/.dsh/AGENTS.md' }] },
      content: [{ type: 'text', text: 'x'.repeat(15000) }],
    },
  });
  assert.ok(agCtx, 'agent-instructions context injection must be kept');
  assert.equal(agCtx.surfaceOp, 'append');
  assert.equal(agCtx.data.source.kind, 'agent-instructions');
  assert.ok(agCtx.data.content[0].text.length < 13000, 'context injection text must be truncated to 12k');

  const rtCtx = compactEvent({
    type: 'user/message',
    seq: 2,
    surfaceOp: 'append',
    data: { id: 'ctx-2', role: 'user', source: { kind: 'runtime-context' }, content: [{ type: 'text', text: 'os=win32' }] },
  });
  assert.ok(rtCtx && rtCtx.data.source.kind === 'runtime-context');

  const tmCtx = compactEvent({
    type: 'user/message',
    seq: 3,
    surfaceOp: 'append',
    data: { id: 'ctx-3', role: 'user', source: { kind: 'time-context' }, content: [{ type: 'text', text: '2026-12-29' }] },
  });
  assert.ok(tmCtx && tmCtx.data.source.kind === 'time-context');

  const devEv = compactEvent({
    type: 'developer/message',
    seq: 4,
    surfaceOp: 'append',
    data: { message: { id: 'dev-1', role: 'developer', source: { kind: 'system-note' }, content: [{ type: 'text', text: 'note' }] } },
  });
  assert.ok(devEv && devEv.type === 'developer/message' && devEv.data.message.id === 'dev-1');

  const cpEv = compactEvent({
    type: 'user/message',
    seq: 5,
    surfaceOp: 'replace',
    data: { id: 'cp-1', role: 'user', source: { kind: 'compact-checkpoint' }, content: [{ type: 'text', text: 'summary' }] },
  });
  assert.equal(cpEv, null, 'compact-checkpoint replacement must be dropped');

  // 2. onSessionEvent does NOT overwrite preview or clear blank on context injections
  const center = makeCenter(homeA, { instanceId: 'pc' });
  center.link.online = true;
  const sent = [];
  center.sendFrame = (f) => { sent.push(f); return true; };
  center.sessions.set('session-c1', {
    id: 'session-c1',
    hostId: 'pc',
    folderKey: 'pc:unfiled',
    cwd: homeA,
    blank: true,
    running: false,
    preview: '',
    lastSeq: -1,
    updatedAt: 0,
  });
  center.onSessionEvent(
    { id: 'session-c1', header: { id: 'session-c1', cwd: homeA } },
    { type: 'user/message', seq: 1, time: Date.now(), surfaceOp: 'append', data: { id: 'ctx-1', role: 'user', source: { kind: 'runtime-context' }, content: [{ type: 'text', text: 'should not become preview' }] } },
  );
  const sAfter = center.sessions.get('session-c1');
  assert.equal(sAfter.blank, true, 'context injection must not clear blank');
  assert.equal(sAfter.running, false, 'context injection must not mark session running');
  assert.equal(sAfter.preview, '', 'context injection must not overwrite preview');
  assert.ok(sent.some((f) => f.type === 'session.event' && f.event.data?.source?.kind === 'runtime-context'), 'context injection event must still be sent');

  // 3. Stream coalescing merges text-delta frames and flushes on end
  const emitted = [];
  center.emitUi = (e) => { if (e.type === 'session.stream') emitted.push(e); };
  sent.length = 0;
  center.queueStreamCoalesce('s1', { type: 'chunk', turn: 1, step: 1, chunk: { type: 'text-delta', index: 0, text: 'Hel' } });
  center.queueStreamCoalesce('s1', { type: 'chunk', turn: 1, step: 1, chunk: { type: 'text-delta', index: 0, text: 'lo ' } });
  center.queueStreamCoalesce('s1', { type: 'chunk', turn: 1, step: 1, chunk: { type: 'text-delta', index: 0, text: 'World' } });
  assert.equal(emitted.length, 0, 'deltas should be buffered briefly');
  center.queueStreamCoalesce('s1', { type: 'end', turn: 1, step: 1 });
  assert.equal(emitted.length, 2, 'end frame should flush merged delta + emit end');
  assert.equal(emitted[0].frame.chunk.text, 'Hello World');
  assert.equal(emitted[1].frame.type, 'end');

  // 4. Adaptive gzip compression + transparent gunzip in handleIncoming
  const bigFrame = { type: 'test.big', payload: 'A'.repeat(12000) };
  let wireGz = null;
  let wirePlain = null;
  center.sendTo({ readyState: 1, remoteCaps: { gz: true }, send: (p) => { wireGz = p; } }, bigFrame);
  center.sendTo({ readyState: 1, remoteCaps: {}, send: (p) => { wirePlain = p; } }, bigFrame);
  assert.ok(wireGz && wireGz.includes('"__gz"'), 'large frame must be gzip-wrapped when peer supports caps.gz');
  assert.ok(wireGz.length < wirePlain.length, 'gzip wire payload must be smaller than plain JSON');
  assert.ok(wirePlain && !wirePlain.includes('"__gz"'), 'legacy peer without caps.gz must receive plain JSON');
  assert.ok(center.stats.bytesSaved > 0, 'bytesSaved must be tracked');

  const centerB = makeCenter(homeB, { instanceId: 'server', role: 'hub' });
  let gotHello = false;
  centerB.handleHello = () => { gotHello = true; };
  const bigHello = { type: 'hello', protocol: 1, instanceId: 'pc', pad: 'B'.repeat(8000) };
  let gzHello = null;
  center.sendTo({ readyState: 1, remoteCaps: { gz: true }, send: (p) => { gzHello = p; } }, bigHello);
  // Note: hello itself is never gzipped; test with session.event instead
  let receivedEvent = null;
  centerB.handleRemoteSessionEvent = (f) => { receivedEvent = f; };
  let gzEv = null;
  center.sendTo({ readyState: 1, remoteCaps: { gz: true }, send: (p) => { gzEv = p; } }, { type: 'session.event', sessionId: 'sx', event: { type: 'assistant/message', text: 'C'.repeat(8000) } });
  await centerB.handleIncoming({ remoteCaps: { gz: true } }, gzEv);
  assert.ok(receivedEvent && receivedEvent.sessionId === 'sx' && receivedEvent.event.text.length === 8000, 'handleIncoming must transparently gunzip');

  // 5. Partitioned section digests
  const d1 = center.computeSectionDigests();
  center.schedules.set('pc:s1', { key: 'pc:s1', status: 'active', updatedAt: 1 });
  const d2 = center.computeSectionDigests();
  assert.equal(d1.memory, d2.memory);
  assert.notEqual(d1.schedules, d2.schedules);

  // 6. Split dirty-flag persistence
  center.persistNow({ force: true });
  const sessFile = join(center.root, 'sessions.json');
  const marker = '{"marker":true}';
  writeFileSync(sessFile, marker, 'utf8');
  center.dirtyState = true;
  center.dirtySessions = false;
  center.persistNow();
  assert.equal(readFileSync(sessFile, 'utf8'), marker, 'persistNow with dirtySessions=false must not rewrite sessions.json');

  // 7. testConnectionDiagnostic against real local mock HTTP+WS server
  const badUrl = await center.testConnectionDiagnostic({ hubOrigin: 'not-a-url', token: 'abc' });
  assert.equal(badUrl.ok, false);

  const server = http.createServer((req, res) => {
    if (req.url === '/dsh-sync/api/health') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify({ ok: true, instanceId: 'mock-hub' }));
      return;
    }
    res.writeHead(404);
    res.end();
  });
  const wss = new WebSocketServer({ noServer: true });
  server.on('upgrade', (req, socket, head) => {
    if (req.headers.authorization !== 'Bearer test-tok-123') {
      socket.write('HTTP/1.1 401 Unauthorized\r\n\r\n');
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => { ws.on('close', () => {}); });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  try {
    const okRes = await center.testConnectionDiagnostic({ hubOrigin: `http://127.0.0.1:${port}`, token: 'test-tok-123' });
    assert.equal(okRes.ok, true);
    assert.equal(okRes.authOk, true);
    assert.equal(okRes.wsOk, true);
    assert.ok(okRes.rttMs >= 1);

    const failRes = await center.testConnectionDiagnostic({ hubOrigin: `http://127.0.0.1:${port}`, token: 'wrong-tok' });
    assert.equal(failRes.ok, false);
    assert.equal(failRes.authOk, false);
    assert.match(failRes.error, /401/);
  } finally {
    wss.close();
    await new Promise((r) => server.close(r));
  }

  // 8. resolveNodeBadgeLabels: single PC -> PC, multiple PCs -> PC1/PC2, explicit 电脑 & custom preserved
  const singlePc = resolveNodeBadgeLabels([
    { instanceId: 'server', role: 'hub', badgeLabel: '云端', displayName: 'Linux 服务器' },
    { instanceId: 'pc', role: 'node', badgeLabel: 'PC', displayName: 'Windows 本机' },
  ]);
  assert.equal(singlePc.get('server'), '云端');
  assert.equal(singlePc.get('pc'), 'PC');

  const multiPc = resolveNodeBadgeLabels([
    { instanceId: 'server', role: 'hub', badgeLabel: '云端', displayName: 'Linux 服务器' },
    { instanceId: 'office-pc', role: 'node', badgeLabel: 'pc', displayName: '办公室主机' },
    { instanceId: 'home-pc', role: 'node', badgeLabel: 'PC', displayName: '家里主机' },
    { instanceId: 'macbook', role: 'node', badgeLabel: '家里Mac', displayName: 'MacBook' },
  ]);
  assert.equal(multiPc.get('server'), '云端');
  assert.equal(multiPc.get('home-pc'), 'PC1');
  assert.equal(multiPc.get('office-pc'), 'PC2');
  assert.equal(multiPc.get('macbook'), '家里Mac');

  const explicitCn = resolveNodeBadgeLabels([
    { instanceId: 'pc', role: 'node', badgeLabel: '电脑', displayName: '电脑' },
  ]);
  assert.equal(explicitCn.get('pc'), '电脑', 'explicit custom label 电脑 must be preserved verbatim');

  // 9. save_config updates local folder metadata without dropping socket when connection params unchanged
  const cfgCenter = makeCenter(homeA, { instanceId: 'server', role: 'hub', displayName: 'Linux 服务器' });
  cfgCenter.folders.set('server:ws1', { key: 'server:ws1', hostId: 'server', workspaceId: 'ws1', title: '服务器任务', badgeLabel: '云端', badgeColor: 'blue', hostLabel: 'Linux 服务器' });
  cfgCenter.sessions.set('sess-m1', { id: 'sess-m1', hostId: 'server', folderKey: 'server:ws1', hostLabel: 'Linux 服务器' });
  let terminated = false;
  const pushedFrames = [];
  const mockSock = { readyState: 1, send: (p) => pushedFrames.push(JSON.parse(p)), terminate: () => { terminated = true; } };
  cfgCenter.outbound = mockSock;
  cfgCenter.sockets.add(mockSock);
  const metaSave = await cfgCenter.executeUiAction({ action: 'save_config', role: 'hub', badgeLabel: '主控云', displayName: '主服务器', hubOrigin: '' });
  assert.equal(metaSave.reconnected, false, 'metadata-only save must not reconnect');
  assert.equal(terminated, false, 'outbound socket must stay open on metadata-only save');
  assert.ok(pushedFrames.some((f) => f.type === 'hello' && f.badgeLabel === '主控云'), 'must push live hello refresh');
  assert.ok(pushedFrames.some((f) => f.type === 'workspace.upsert' && f.folder.badgeLabel === '主控云'), 'must push live folder refresh');
  assert.equal(cfgCenter.folders.get('server:ws1').badgeLabel, '主控云');
  assert.equal(cfgCenter.folders.get('server:ws1').hostLabel, '主服务器');
  assert.equal(cfgCenter.folders.size, 1);

  const idSave = await cfgCenter.executeUiAction({ action: 'save_config', instanceId: 'hub-main' });
  assert.equal(idSave.reconnected, true, 'instanceId change must reconnect');
  assert.equal(terminated, true, 'outbound socket must reconnect on instanceId change');
  assert.equal(cfgCenter.folders.has('server:ws1'), false, 'old folder key must be removed after instanceId migration');
  assert.equal(cfgCenter.folders.get('hub-main:ws1').hostId, 'hub-main');
  assert.equal(cfgCenter.sessions.get('sess-m1').hostId, 'hub-main');
  assert.equal(cfgCenter.sessions.get('sess-m1').folderKey, 'hub-main:ws1');

  // Verify handleHello metadata refresh preserves connectedSince and updates remote folder labels
  const remoteSock = { readyState: 1, send: () => {}, ping: () => {} };
  cfgCenter.nodes.set('peer-x', { instanceId: 'peer-x', online: true, ws: remoteSock, connectedSince: 123456, lastConnectedAt: 123456, displayName: 'Old', badgeLabel: 'PC', badgeColor: 'teal' });
  cfgCenter.folders.set('peer-x:w9', { key: 'peer-x:w9', hostId: 'peer-x', workspaceId: 'w9', title: 'W9', hostLabel: 'Old', badgeLabel: 'PC', badgeColor: 'teal' });
  cfgCenter.handleHello(remoteSock, { protocol: 1, instanceId: 'peer-x', displayName: '电脑', badgeLabel: '电脑', badgeColor: 'purple', role: 'node' });
  assert.equal(cfgCenter.nodes.get('peer-x').connectedSince, 123456, 'metadata hello must preserve connectedSince');
  assert.equal(cfgCenter.folders.get('peer-x:w9').badgeLabel, '电脑', 'metadata hello must update remote folder badgeLabel');
  assert.equal(cfgCenter.folders.get('peer-x:w9').badgeColor, 'purple', 'metadata hello must update remote folder badgeColor');

  cfgCenter.nodes.set('ghost', { instanceId: 'ghost', online: false });
  cfgCenter.folders.set('ghost:ws9', { key: 'ghost:ws9', hostId: 'ghost', workspaceId: 'ws9', title: 'Ghost' });
  cfgCenter.nodes.set('live-peer', { instanceId: 'live-peer', online: true });
  await assert.rejects(() => cfgCenter.executeUiAction({ action: 'remove_node', instanceId: 'hub-main' }));
  await assert.rejects(() => cfgCenter.executeUiAction({ action: 'remove_node', instanceId: 'live-peer' }));
  const rmRes = await cfgCenter.executeUiAction({ action: 'remove_node', instanceId: 'ghost' });
  assert.equal(rmRes.removed, true);
  assert.equal(cfgCenter.nodes.has('ghost'), false);
  assert.equal(cfgCenter.folders.has('ghost:ws9'), false);
  cfgCenter.dispose();

  // 10. v2.2.0 adaptive memory classification, editable AGENTS.md & shared memory, memory_override
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/workbuddy-SOUL.md', hostId: 'pc', shared: false }, '# SOUL', {}, undefined, 'server').crossPlatform, true);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/workbuddy-USER.md', hostId: 'pc', shared: false }, '# USER', {}, undefined, 'server').crossPlatform, true);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/workbuddy-MEMORY.md', hostId: 'pc', shared: false }, '# MEMORY', {}, undefined, 'server').crossPlatform, true);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/server/wb2api-DOMAIN-NOTES.md', hostId: 'server', shared: false }, '# Workspace Memory', {}, undefined, 'pc').crossPlatform, true);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/windows-local-reg.md', hostId: 'pc', shared: false }, 'regedit HKLM', {}, undefined, 'server').crossPlatform, false);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/windows-local-reg.md', hostId: 'pc', shared: false }, 'regedit HKLM', { 'hosts/pc/windows-local-reg.md': 'all' }, undefined, 'server').crossPlatform, true);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/workbuddy-SOUL.md', hostId: 'pc', shared: false }, '# SOUL', { 'hosts/pc/workbuddy-SOUL.md': 'local-only' }, undefined, 'server').injectOnThisHost, false);
  assert.equal(detectMemoryAdaptation({ path: 'hosts/pc/workbuddy-SOUL.md', hostId: 'pc', shared: false }, '# SOUL', { 'hosts/pc/workbuddy-SOUL.md': 'off' }, undefined, 'pc').injectOnThisHost, false);

  const memCenter = makeCenter(homeA, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  const memFrames = [];
  memCenter.link.online = true;
  memCenter.sendFrame = (f) => { memFrames.push(f); return true; };

  writeFileSync(memCenter.globalInstructionsPath, '# Initial AGENTS\n', 'utf8');
  await assert.rejects(() => memCenter.executeUiAction({ action: 'save_global_instructions', content: '   ' }));
  const instrRes = await memCenter.executeUiAction({ action: 'save_global_instructions', content: '# Updated AGENTS\nhello world\n' });
  assert.equal(instrRes.saved, true);
  assert.equal(readFileSync(memCenter.globalInstructionsPath, 'utf8'), '# Updated AGENTS\nhello world\n');
  assert.ok(memFrames.some((f) => f.type === 'instructions.put' && f.content.includes('Updated AGENTS')));
  const instrPayload = memCenter.getResourcePayload('instructions', new URLSearchParams());
  assert.equal(instrPayload.editable, true);
  assert.ok(instrPayload.content.includes('Updated AGENTS'));

  const sharedRel = 'shared/test-edit.md';
  writeFileSync(join(memCenter.memoryDir, sharedRel), '# Old Shared\n', 'utf8');
  memCenter.memoryIndex.set(sharedRel, { path: sharedRel, hostId: 'shared', shared: true, size: 13, updatedAt: Date.now(), hash: 'old' });
  await assert.rejects(() => memCenter.executeUiAction({ action: 'save_memory', path: 'hosts/pc/not-shared.md', content: 'x' }));
  const saveMemRes = await memCenter.executeUiAction({ action: 'save_memory', path: sharedRel, content: '# New Shared Content\n' });
  assert.equal(saveMemRes.saved, true);
  assert.equal(readFileSync(join(memCenter.memoryDir, sharedRel), 'utf8'), '# New Shared Content\n');
  assert.ok(memCenter.memoryPromptText.includes('New Shared Content'));

  const hostRel = 'hosts/server/wb2api-DOMAIN-NOTES.md';
  const hostFull = join(memCenter.memoryDir, hostRel);
  const { mkdirSync } = await import('node:fs');
  mkdirSync(join(memCenter.memoryDir, 'hosts', 'server'), { recursive: true });
  writeFileSync(hostFull, '# Workspace Memory\nadaptable note xyz\n', 'utf8');
  memCenter.memoryIndex.set(hostRel, { path: hostRel, hostId: 'server', shared: false, size: 40, updatedAt: Date.now(), hash: 'h-adapt' });
  memCenter.buildMemoryPrompt({ force: true });
  assert.ok(memCenter.memoryPromptText.includes('adaptable note xyz'), 'adaptable memory must be auto-injected');
  await memCenter.executeUiAction({ action: 'memory_override', path: hostRel, mode: 'local-only' });
  assert.ok(!memCenter.memoryPromptText.includes('adaptable note xyz'), 'local-only override must stop remote injection');
  assert.ok(memFrames.some((f) => f.type === 'memory.override' && f.path === hostRel && f.mode === 'local-only'));
  memCenter.dispose();

  // 11. v2.2.1 failed turn mirroring (DSH 0.4 step/start -> user/message -> context -> step/end -> turn/end error)
  const errCenter = makeCenter(homeA, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  const errSid = 'session-err-1';
  const appended = [];
  const mockMirrorSess = {
    id: errSid,
    seq: 0,
    log: [],
    projections: { values: {} },
    snapshotEvents() { return this.log; },
    append(type, data, opts) {
      this.seq += 1;
      const rec = { seq: this.seq, type, data, ...(opts || {}) };
      this.log.push(rec);
      appended.push(rec);
    },
  };
  errCenter.proxyWorkspacesByFolderKey.set('server:ws1', {
    localWorkspaceId: 'local-ws1', localProxyPath: homeA, folderKey: 'server:ws1', hostId: 'server',
  });
  errCenter.ctx.workspaceRegistry.get = () => ({ id: 'local-ws1', path: homeA, title: '服务器任务', sessionIds: [errSid] });
  errCenter.ctx.get = (name) => {
    if (name === 'sessions') return { get: (id) => (id === errSid ? mockMirrorSess : null) };
    return undefined;
  };
  errCenter.sessions.set(errSid, {
    id: errSid, hostId: 'server', folderKey: 'server:ws1', cwd: homeA, blank: false, running: false, preview: 'old', lastSeq: 0, updatedAt: Date.now(),
  });
  errCenter.scheduleMaterializeRemoteSession = () => {};
  const errDetail = '400: {"code":"loomy_upstream","message":"上游返回 400: 请求有误","type":"api_error"}';
  const seqEvents = [
    { seq: 10, time: Date.now(), type: 'step/start', data: { turn: 154, step: 1 } },
    { seq: 11, time: Date.now(), type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: '积分扣除问题' }] } },
    { seq: 12, time: Date.now(), type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'runtime-context' }, content: [{ type: 'text', text: 'runtime noise' }] } },
    { seq: 13, time: Date.now(), type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'time-context' }, content: [{ type: 'text', text: 'time noise' }] } },
    { seq: 14, time: Date.now(), type: 'step/end', data: { turn: 154, step: 1 } },
    { seq: 15, time: Date.now(), type: 'turn/end', data: { turn: 154, reason: { kind: 'error', error: { message: errDetail, code: 'INVALID_REQUEST', status: 400 } } } },
  ];
  for (const ev of seqEvents) {
    errCenter.handleRemoteSessionEvent({ sessionId: errSid, event: ev });
  }
  const esum = errCenter.sessions.get(errSid);
  assert.equal(esum.failed, true, 'turn/end error must set summary.failed=true');
  assert.ok(esum.lastError.includes('400'), 'summary.lastError must retain error detail');
  assert.equal(esum.preview, '积分扣除问题', 'context injections must not overwrite summary.preview');

  await errCenter._materializeRemoteSessionInner(errSid);
  const turnEnds = appended.filter((e) => e.type === 'turn/end');
  assert.equal(turnEnds.length, 1, 'must emit exactly one turn/end for step/start -> user/message -> turn/end error');
  assert.equal(turnEnds[0].data.reason.kind, 'error', 'turn/end reason.kind must remain error');
  assert.equal(turnEnds[0].data.reason.error.code, 'INVALID_REQUEST');
  assert.ok(turnEnds[0].data.reason.error.message.includes('loomy_upstream'));

  errCenter.handleRemoteSessionEvent({ sessionId: errSid, event: { seq: 16, time: Date.now(), type: 'turn/start', data: { turn: 155 } } });
  assert.equal(errCenter.sessions.get(errSid).failed, false, 'next turn/start must clear failed');
  assert.equal(errCenter.sessions.get(errSid).lastError, '');
  errCenter.dispose();

  // 12. v2.2.2 permission preset, compaction/command, request/context & first-token timing parity
  const tBase = Date.now() - 20000;
  const rawStream = [
    { type: 'chunk', time: tBase + 100, chunk: { type: 'block-start', index: 0, blockType: 'text' } },
    { type: 'text-chunks', time0: tBase + 500, index: 0, dt: [50], texts: ['', 'hi'] },
  ];
  assert.equal(extractFirstTokenTime(rawStream), tBase + 550);
  const compAsst = compactEvent({
    seq: 1,
    time: tBase + 1500,
    type: 'assistant/message',
    data: { turn: 1, step: 1, stream: rawStream, message: { role: 'assistant', content: [{ type: 'text', text: 'hi' }] } },
  });
  assert.deepEqual(compAsst.data.stream, [{ type: 'text-chunks', time0: tBase + 550, index: 0, dt: [], texts: [' '] }]);
  assert.equal(extractFirstTokenTime(compAsst.data.stream), tBase + 550);

  const compCmdRun = compactEvent({ seq: 2, time: tBase, type: 'command/run', data: { commandId: 'cmd-1', name: 'compact', args: ' now', source: { kind: 'user' }, extra: 1 } });
  assert.deepEqual(compCmdRun.data, { commandId: 'cmd-1', name: 'compact', args: ' now', source: { kind: 'user' } });
  const compCmdDone = compactEvent({ seq: 3, time: tBase, type: 'command/done', data: { commandId: 'cmd-1', kind: 'success', text: 'ok', sourceEventSeq: 2 } });
  assert.deepEqual(compCmdDone.data, { commandId: 'cmd-1', kind: 'success', text: 'ok' });
  assert.equal('sourceEventSeq' in compCmdDone.data, false, 'sourceEventSeq must be stripped');
  const compSummary = compactEvent({
    seq: 4,
    time: tBase,
    type: 'compaction/summary',
    data: { compactionId: 'cp-2', summary: 'huge text', rawOutput: [{ type: 'text', text: 'huge' }], shadowedSeqs: [1, 2, 3, 4], shadowedTokenCount: 1526342 },
  });
  assert.deepEqual(compSummary.data, { compactionId: 'cp-2', shadowedCount: 4, shadowedTokenCount: 1526342 });
  const compReqCtx = compactEvent({
    seq: 5,
    time: tBase,
    type: 'request/context',
    data: { provider: 'wb2api', model: 'raccoon:sn-deepseek-v4-1-flash-1214', contextWindow: 512000, extra: true },
  });
  assert.deepEqual(compReqCtx.data, { provider: 'wb2api', model: 'raccoon:sn-deepseek-v4-1-flash-1214', contextWindow: 512000 });

  const p2Center = makeCenter(homeA, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  const p2Sid = 'session-v222-1';
  const p2Appended = [];
  const p2PresetCalls = [];
  let p2CurrentPreset = 'workspace-write';
  const p2Sess = {
    id: p2Sid,
    seq: 0,
    log: [],
    projections: { values: {} },
    snapshotEvents() { return this.log; },
    append(type, data, opts) {
      this.seq += 1;
      const rec = { seq: this.seq, time: Date.now(), type, data, ...(opts || {}) };
      this.log.push(rec);
      p2Appended.push(rec);
    },
  };
  p2Center.proxyWorkspacesByFolderKey.set('server:ws1', {
    localWorkspaceId: 'local-ws1', localProxyPath: homeA, folderKey: 'server:ws1', hostId: 'server',
  });
  p2Center.ctx.workspaceRegistry.get = () => ({ id: 'local-ws1', path: homeA, title: '服务器任务', sessionIds: [p2Sid] });
  p2Center.ctx.get = (name) => {
    if (name === 'sessions') return { get: (id) => (id === p2Sid ? p2Sess : null) };
    if (name === 'permissionPresets') {
      return {
        current: () => p2CurrentPreset,
        async setPreset(req) {
          p2PresetCalls.push(req);
          p2CurrentPreset = req.preset;
        },
      };
    }
    return undefined;
  };
  p2Center.sessions.set(p2Sid, {
    id: p2Sid, hostId: 'server', folderKey: 'server:ws1', cwd: homeA, blank: false, running: false,
    permissionPreset: 'danger-full-access', lastSeq: 0, updatedAt: Date.now(),
  });
  p2Center.scheduleMaterializeRemoteSession = () => {};

  const p2Events = [
    { seq: 1, time: tBase + 100, type: 'request/context', data: { provider: 'wb2api', model: 'm1', contextWindow: 512000 } }, // outside open turn -> must be ignored
    { seq: 2, time: tBase + 200, type: 'turn/start', data: { turn: 1 } },
    { seq: 3, time: tBase + 300, type: 'compaction/start', data: { compactionId: 'c-abort', turn: 1 } },
    { seq: 4, time: tBase + 400, type: 'compaction/end', data: { compactionId: 'c-abort', turn: 1, error: 'Request aborted' } },
    { seq: 5, time: tBase + 500, type: 'compaction/start', data: { compactionId: 'c-ok', turn: 1 } },
    { seq: 6, time: tBase + 600, type: 'compaction/summary', data: { compactionId: 'c-ok', shadowedCount: 4407, shadowedTokenCount: 1526342 } },
    { seq: 7, time: tBase + 700, type: 'compaction/end', data: { compactionId: 'c-ok', turn: 1 } },
    { seq: 8, time: tBase + 800, type: 'command/run', data: { commandId: 'manual-1', name: 'compact', source: { kind: 'user' } } },
    { seq: 9, time: tBase + 850, type: 'command/run', data: { commandId: 'manual-1', name: 'compact', source: { kind: 'user' } } }, // dup -> must be ignored
    { seq: 10, time: tBase + 900, type: 'command/done', data: { commandId: 'manual-1', kind: 'success', text: 'done' } },
    { seq: 11, time: tBase + 950, type: 'step/start', data: { turn: 1, step: 1 } },
    { seq: 12, time: tBase + 1000, type: 'request/context', data: { provider: 'wb2api', model: 'm1', contextWindow: 512000 } },
    { seq: 13, time: tBase + 1800, type: 'assistant/message', data: { turn: 1, step: 1, stream: [{ type: 'text-chunks', time0: tBase + 1200, index: 0, dt: [], texts: [' '] }], message: { role: 'assistant', content: [{ type: 'text', text: 'hello' }] } } },
    { seq: 14, time: tBase + 1900, type: 'step/end', data: { turn: 1, step: 1 } },
    { seq: 15, time: tBase + 2000, type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } },
  ];
  for (const ev of p2Events) {
    p2Center.handleRemoteSessionEvent({ sessionId: p2Sid, event: ev });
  }
  await p2Center._materializeRemoteSessionInner(p2Sid);

  const cmdRuns = p2Appended.filter((e) => e.type === 'command/run');
  const cmdDones = p2Appended.filter((e) => e.type === 'command/done');
  assert.equal(cmdRuns.length, 3, 'two synthetic compactions + one deduplicated manual command');
  assert.equal(new Set(cmdRuns.map((e) => e.data.commandId)).size, 3, 'no duplicate commandIds');
  assert.equal(cmdDones.length, 3);
  assert.equal(cmdDones.find((e) => e.data.commandId === 'sync-compact-c-abort')?.kind ?? cmdDones.find((e) => e.data.commandId === 'sync-compact-c-abort')?.data?.kind, 'error');
  assert.equal(cmdDones.find((e) => e.data.commandId === 'sync-compact-c-abort')?.data?.text, 'Request aborted');
  assert.ok(cmdDones.find((e) => e.data.commandId === 'sync-compact-c-ok')?.data?.text.includes('4407'));
  assert.ok(cmdDones.find((e) => e.data.commandId === 'sync-compact-c-ok')?.data?.text.includes('1526342'));

  const reqCtxs = p2Appended.filter((e) => e.type === 'request/context');
  assert.equal(reqCtxs.length, 1, 'request/context outside open turn must be skipped');
  assert.equal(reqCtxs[0].data.contextWindow, 512000);

  const asstEv = p2Appended.find((e) => e.type === 'assistant/message');
  const stepEndEv = p2Appended.find((e) => e.type === 'step/end');
  assert.equal(asstEv.time, tBase + 1800, 'assistant/message must preserve original ev.time');
  assert.equal(stepEndEv.time, tBase + 1900, 'step/end must preserve original ev.time');
  assert.equal(extractFirstTokenTime(asstEv.data.stream), tBase + 1200);

  assert.equal(p2PresetCalls.length, 1, 'permission preset must align on mirror');
  assert.equal(p2PresetCalls[0].preset, 'danger-full-access');
  assert.equal(p2PresetCalls[0]._dshSyncBypass, true);

  // Also verify early-return path (hasNewEvents === false) still aligns permissionPreset
  p2CurrentPreset = 'workspace-write';
  await p2Center._materializeRemoteSessionInner(p2Sid);
  assert.equal(p2PresetCalls.length, 2, 'early-return mirror sync must still align permissionPreset');
  assert.equal(p2PresetCalls[1].preset, 'danger-full-access');
  p2Center.dispose();

  // 13. v2.2.3 cursor > uiSeq reset after server restart (waitForUi + handleSseStream)
  const rstCenter = makeCenter(homeA, { instanceId: 'server', role: 'hub', displayName: 'Server' });
  rstCenter.uiSeq = 3;
  rstCenter.uiRing = [{ seq: 1, type: 'status' }, { seq: 2, type: 'status' }, { seq: 3, type: 'status' }];
  const pollRst = await rstCenter.waitForUi(999, 50);
  assert.equal(pollRst.reset, true, 'waitForUi must return reset:true when cursor > uiSeq');
  assert.equal(pollRst.cursor, 3);
  const sseChunks = [];
  const sseHandlers = {};
  const mockReq = { on(ev, fn) { sseHandlers[ev] = fn; } };
  const mockRes = {
    writableEnded: false,
    destroyed: false,
    writeHead() {},
    write(chunk) { sseChunks.push(String(chunk)); },
    end() { this.writableEnded = true; },
    on() {},
  };
  rstCenter.handleSseStream(mockReq, mockRes, 999);
  assert.ok(sseChunks.some((c) => c.includes('"reset":true') && c.includes('"cursor":3')), 'handleSseStream must emit reset when cursor > uiSeq');
  if (sseHandlers.close) sseHandlers.close();
  rstCenter.dispose();

  // 14. v2.2.4 mirror permission/preset forwarding & previewFromEvent filtering
  assert.equal(previewFromEvent({ type: 'user/message', data: { source: { kind: 'model-selection' }, content: [{ type: 'text', text: '[model changed: a -> b]' }] } }), null);
  assert.equal(previewFromEvent({ type: 'user/message', data: { source: { kind: 'runtime-context' }, content: [{ type: 'text', text: 'ctx noise' }] } }), null);
  assert.equal(previewFromEvent({ type: 'user/message', data: { source: { kind: 'user' }, content: [{ type: 'text', text: 'real prompt' }] } }), 'real prompt');
  assert.equal(previewFromEvent({ type: 'user/message', data: { content: [{ type: 'text', text: 'implicit user' }] } }), 'implicit user');

  const fwdCenter = makeCenter(homeA, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  const fwdSid = 'session-perm-fwd-1';
  const rpcCalls = [];
  fwdCenter.link.online = true;
  fwdCenter.mirrorSessionIds.add(fwdSid);
  fwdCenter.sessions.set(fwdSid, {
    id: fwdSid, hostId: 'server', folderKey: 'server:ws1', cwd: homeA, permissionPreset: 'danger-full-access', updatedAt: Date.now(),
  });
  fwdCenter.rpc = async (method, params, timeout, targetHostId) => {
    rpcCalls.push({ method, params, timeout, targetHostId });
    return { accepted: true };
  };
  const fakeMirrorSessObj = { id: fwdSid, header: { cwd: homeA } };
  fwdCenter.onSessionEvent(fakeMirrorSessObj, { type: 'permission/preset', data: { preset: 'workspace-write' } });
  assert.equal(rpcCalls.length, 1, 'mirror permission/preset must forward to owner via task.setPermission');
  assert.equal(rpcCalls[0].method, 'task.setPermission');
  assert.deepEqual(rpcCalls[0].params, { sessionId: fwdSid, preset: 'workspace-write' });
  assert.equal(rpcCalls[0].targetHostId, 'server');
  assert.equal(fwdCenter.sessions.get(fwdSid).permissionPreset, 'workspace-write');

  // Guarded paths must NOT echo back
  fwdCenter.applyingPermissionSessions.add(fwdSid);
  fwdCenter.onSessionEvent(fakeMirrorSessObj, { type: 'permission/preset', data: { preset: 'danger-full-access' } });
  fwdCenter.applyingPermissionSessions.delete(fwdSid);
  assert.equal(rpcCalls.length, 1, 'applyingPermissionSessions must block echo');

  fwdCenter.materializingSessions.add(fwdSid);
  fwdCenter.onSessionEvent(fakeMirrorSessObj, { type: 'permission/preset', data: { preset: 'danger-full-access' } });
  fwdCenter.materializingSessions.delete(fwdSid);
  assert.equal(rpcCalls.length, 1, 'materializingSessions must block echo');
  fwdCenter.dispose();

  // 15. v2.2.5 protected system/message head, projcache cleanup, auto-resume marker pruning & observeSession auto-heal
  const shCenter = makeCenter(homeA, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  const shSid = 'session-syshead-1';
  const shAppended = [];
  const shSess = {
    id: shSid,
    seq: 0,
    log: [],
    projections: { values: {} },
    snapshotEvents() { return this.log; },
    append(type, data, opts) {
      this.seq += 1;
      const rec = { seq: this.seq, time: Date.now(), type, data, ...(opts || {}) };
      this.log.push(rec);
      shAppended.push(rec);
    },
  };
  shCenter.proxyWorkspacesByFolderKey.set('server:ws1', {
    localWorkspaceId: 'local-ws1', localProxyPath: homeA, folderKey: 'server:ws1', hostId: 'server',
  });
  shCenter.ctx.workspaceRegistry.get = () => ({ id: 'local-ws1', path: homeA, title: '服务器任务', sessionIds: [shSid] });
  shCenter.ctx.get = (name) => {
    if (name === 'sessions') return { get: (id) => (id === shSid ? shSess : null) };
    return undefined;
  };
  shCenter.sessions.set(shSid, {
    id: shSid, hostId: 'server', folderKey: 'server:ws1', cwd: homeA, blank: false, running: false, lastSeq: 0, updatedAt: Date.now(),
  });
  shCenter.scheduleMaterializeRemoteSession = () => {};
  const shNow = Date.now() - 5000;
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 1, time: shNow, type: 'turn/start', data: { turn: 1 } } });
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 2, time: shNow + 10, type: 'step/start', data: { turn: 1, step: 1 } } });
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 3, time: shNow + 20, type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'first msg' }] } } });
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 4, time: shNow + 30, type: 'turn/end', data: { turn: 1, reason: { kind: 'completed' } } } });
  await shCenter._materializeRemoteSessionInner(shSid);
  const firstSysIdx = shAppended.findIndex((e) => e.type === 'system/message');
  const firstUserIdx = shAppended.findIndex((e) => e.type === 'user/message');
  assert.ok(firstSysIdx >= 0 && firstSysIdx < firstUserIdx, 'system/message head must precede first user/message');
  assert.equal(shAppended[firstSysIdx].surfaceOp, 'append');
  assert.equal(shAppended[firstSysIdx].data.message.role, 'system');
  // Second turn must NOT add another system/message
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 5, time: shNow + 40, type: 'turn/start', data: { turn: 2 } } });
  shCenter.handleRemoteSessionEvent({ sessionId: shSid, event: { seq: 6, time: shNow + 50, type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'second msg' }] } } });
  await shCenter._materializeRemoteSessionInner(shSid);
  assert.equal(shAppended.filter((e) => e.type === 'system/message').length, 1, 'must emit protected system/message head only once');

  // Existing mirror whose first surface event is already user/message must NOT get mid-log system/message
  const legSid = 'session-legacy-1';
  const legAppended = [];
  const legSess = {
    id: legSid,
    seq: 1,
    log: [{ seq: 1, type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'old' }] } }],
    projections: { values: {} },
    snapshotEvents() { return this.log; },
    append(type, data, opts) {
      this.seq += 1;
      const rec = { seq: this.seq, type, data, ...(opts || {}) };
      this.log.push(rec);
      legAppended.push(rec);
    },
  };
  shCenter.ctx.workspaceRegistry.get = () => ({ id: 'local-ws1', path: homeA, title: '服务器任务', sessionIds: [shSid, legSid] });
  shCenter.ctx.get = (name) => {
    if (name === 'sessions') return { get: (id) => (id === shSid ? shSess : id === legSid ? legSess : null) };
    return undefined;
  };
  shCenter.sessions.set(legSid, {
    id: legSid, hostId: 'server', folderKey: 'server:ws1', cwd: homeA, blank: false, running: false, lastSeq: 0, updatedAt: Date.now(),
  });
  shCenter.handleRemoteSessionEvent({ sessionId: legSid, event: { seq: 2, time: shNow + 60, type: 'user/message', surfaceOp: 'append', data: { role: 'user', source: { kind: 'user' }, content: [{ type: 'text', text: 'new' }] } } });
  await shCenter._materializeRemoteSessionInner(legSid);
  assert.equal(legAppended.filter((e) => e.type === 'system/message').length, 0, 'must never insert system/message into existing non-headed surface');

  // removeMirrorSessionDirs must remove both mirror dir and projcache json
  const { mkdirSync: mkd } = await import('node:fs');
  const mirrorDir = join(homeA, 'sessions', '--dsh-sync-remote-workspaces-server--', 'session-rm-1');
  const projFile = join(homeA, 'storages', 'session_projcache', 'sessions', 'session-rm-1.json');
  mkd(mirrorDir, { recursive: true });
  mkd(join(homeA, 'storages', 'session_projcache', 'sessions'), { recursive: true });
  writeFileSync(join(mirrorDir, 'session.v4.jsonl.zstd'), 'x');
  writeFileSync(projFile, '{}');
  assert.equal(shCenter.removeMirrorSessionDirs('session-rm-1'), 1);
  assert.equal(existsSync(mirrorDir), false);
  assert.equal(existsSync(projFile), false, 'projcache file must also be removed');

  // pruneMirrorAutoResumeMarkers must drop mirror IDs and keep local IDs
  const arFile = join(homeA, 'storages', 'session_auto_resume.json');
  writeFileSync(arFile, JSON.stringify({
    unit: { name: 'session_auto_resume', version: 1 },
    global: { settled: true },
    tables: {
      running: {
        [shSid]: { title: 'Remote Mirror' },
        'session-local-keep': { title: 'Local Task' },
      },
      runs: {},
    },
  }));
  const pruned = shCenter.pruneMirrorAutoResumeMarkers();
  assert.equal(pruned, 1);
  const arAfter = JSON.parse(readFileSync(arFile, 'utf8'));
  assert.equal(shSid in arAfter.tables.running, false);
  assert.equal('session-local-keep' in arAfter.tables.running, true);

  // Wrapped sessionQuery.observeSession auto-heals corrupt mirror once and retries
  let obsCalls = 0;
  let healedCalled = 0;
  const fakeSq = {
    async observeSession(id) {
      obsCalls += 1;
      if (obsCalls === 1) throw new Error('stored log is corrupt: SessionFormatError: system/message requires a protected first surface head');
      return { id, ok: true };
    },
  };
  shCenter.ctx.sessionController = { async prompt() { return {}; } };
  shCenter.ctx.get = (name) => (name === 'sessionQuery' ? fakeSq : undefined);
  shCenter.materializeRemoteSession = async () => { healedCalled += 1; };
  shCenter.installNativeRouteHooks();
  const obsRes = await fakeSq.observeSession(shSid);
  assert.equal(obsRes.ok, true);
  assert.equal(obsCalls, 2);
  assert.equal(healedCalled, 1);
  shCenter.dispose();

  // v2.2.11: proxyDirForFolder ignores synthetic *:unfiled folders, pins primary folder to legacyDir,
  // and ensureProxyWorkspaces auto-prunes empty duplicate proxy workspaces.
  const pxHome = join(homeA, 'px-home');
  const pxLegacy = join(pxHome, 'dsh-sync', 'remote-workspaces', 'server');
  const pxDup = join(pxHome, 'dsh-sync', 'remote-workspaces', 'server-ws1');
  mkd(pxLegacy, { recursive: true });
  mkd(pxDup, { recursive: true });
  const pxWorkspaces = new Map([
    ['ws-legacy', { id: 'ws-legacy', title: '服务器任务', path: pxLegacy, sessionIds: ['session-keep-1'], async setTitle(t) { this.title = t; } }],
    ['ws-dup', { id: 'ws-dup', title: '服务器任务', path: pxDup, sessionIds: [], async setTitle(t) { this.title = t; } }],
  ]);
  const deletedWsIds = [];
  const pxRegistry = {
    list: () => [...pxWorkspaces.values()],
    get: (id) => pxWorkspaces.get(id),
    async create(dir, title) {
      const id = `ws-new-${pxWorkspaces.size + 1}`;
      const ws = { id, title, path: dir, sessionIds: [], async setTitle(t) { this.title = t; } };
      pxWorkspaces.set(id, ws);
      return ws;
    },
    async insertBefore() {},
    async delete(id) { deletedWsIds.push(id); pxWorkspaces.delete(id); },
  };
  const pxCenter = makeCenter(pxHome, { instanceId: 'pc', role: 'node', displayName: 'PC' });
  pxCenter.ctx.workspaceRegistry = pxRegistry;
  pxCenter.folders.set('server:ws1', { key: 'server:ws1', hostId: 'server', workspaceId: 'ws1', path: '/srv/ws1', title: '服务器任务', order: 0, isProxy: false });
  pxCenter.folders.set('server:unfiled', { key: 'server:unfiled', hostId: 'server', workspaceId: null, path: '', title: '未归类', order: 9999, isProxy: false });
  assert.equal(pxCenter.proxyDirForFolder(pxCenter.folders.get('server:ws1')), pxLegacy, 'unfiled folder must not force multiDir');
  await pxCenter.ensureProxyWorkspaces();
  assert.deepEqual(deletedWsIds, ['ws-dup'], 'empty duplicate proxy workspace must be pruned');
  assert.equal(pxWorkspaces.has('ws-legacy'), true, 'legacy workspace with sessions must be preserved');
  assert.equal(existsSync(pxDup), false, 'empty duplicate directory must be removed');
  assert.equal(pxCenter.proxyWorkspacesByFolderKey.get('server:ws1')?.localWorkspaceId, 'ws-legacy');

  // Adding a 2nd real workspace on server keeps the 1st pinned to legacyDir and gives the 2nd a multiDir
  pxCenter.folders.set('server:ws2', { key: 'server:ws2', hostId: 'server', workspaceId: 'ws2', path: '/srv/ws2', title: '第二工作区', order: 1, isProxy: false });
  await pxCenter.ensureProxyWorkspaces();
  assert.equal(pxCenter.proxyWorkspacesByFolderKey.get('server:ws1')?.localProxyPath, pxLegacy);
  assert.equal(pxCenter.proxyWorkspacesByFolderKey.get('server:ws2')?.localProxyPath, join(pxHome, 'dsh-sync', 'remote-workspaces', 'server-ws2'));
  assert.equal(pxWorkspaces.size, 2);
  pxCenter.dispose();

  center.dispose();
  centerB.dispose();
  console.log('v210-perf-context-ui.test.mjs: PASS');
} finally {
  rmSync(homeA, { recursive: true, force: true });
  rmSync(homeB, { recursive: true, force: true });
}
