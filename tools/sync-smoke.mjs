// End-to-end smoke test for dsh-sync-center.
// Connects as an authenticated peer to both Hub and Node, asks each to create
// one task in its own folder, and compares metrics before/after.
// Never prints the shared token or session content.
//
// Env:
//   DSH_SYNC_LOCAL_ORIGIN   (required, e.g. http://127.0.0.1:3080)
//   DSH_SYNC_HUB_ORIGIN     (required, e.g. https://your-hub.example/dsh)
//   DSH_SYNC_NODE_ID        (default: node)
//   DSH_SYNC_HUB_ID         (default: hub)
//   DSH_SYNC_TOKEN_REF      (default: DSH_SYNC_TOKEN)
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { homedir } from 'node:os';
import WebSocket from '../vendor/ws/wrapper.mjs';

const dshHome = process.env.DSH_HOME || join(homedir(), '.dsh');
const tokenRef = process.env.DSH_SYNC_TOKEN_REF || 'DSH_SYNC_TOKEN';
const creds = readFileSync(join(dshHome, '.credentials.yaml'), 'utf8');
const token = new RegExp(`^\\s*${tokenRef}:\\s*['"]?([A-Za-z0-9_-]{16,})['"]?\\s*$`, 'm').exec(creds)?.[1];
if (!token) throw new Error(`${tokenRef} is not configured`);

const LOCAL_ORIGIN = (process.env.DSH_SYNC_LOCAL_ORIGIN || '').replace(/\/+$/, '');
const HUB_ORIGIN = (process.env.DSH_SYNC_HUB_ORIGIN || '').replace(/\/+$/, '');
if (!LOCAL_ORIGIN || !HUB_ORIGIN) throw new Error('Set DSH_SYNC_LOCAL_ORIGIN and DSH_SYNC_HUB_ORIGIN');

const NODE_ID = process.env.DSH_SYNC_NODE_ID || 'node';
const HUB_ID = process.env.DSH_SYNC_HUB_ID || 'hub';
const state = JSON.parse(readFileSync(join(dshHome, 'dsh-sync', 'state.json'), 'utf8'));
const localFolder = state.folders.find((item) => item.hostId === NODE_ID);
const hubFolder = state.folders.find((item) => item.hostId === HUB_ID);
if (!localFolder || !hubFolder) throw new Error(`Both folders (${NODE_ID} and ${HUB_ID}) must exist in state.json`);

const LOCAL_WS = LOCAL_ORIGIN.replace(/^http/i, 'ws') + '/dsh-sync/link';
const HUB_WS = HUB_ORIGIN.replace(/^http/i, 'ws') + '/dsh-sync/link';
const LOCAL_METRICS = LOCAL_ORIGIN + '/dsh-sync/metrics';
const HUB_METRICS = HUB_ORIGIN + '/dsh-sync/metrics';

async function metrics(url) {
  const res = await fetch(url, { headers: { Authorization: `Bearer ${token}` } });
  if (!res.ok) throw new Error(`metrics ${url} -> HTTP ${res.status}`);
  return await res.json();
}

function rpc(url, identity, method, params, timeoutMs = 45000) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, {
      headers: { Authorization: `Bearer ${token}` },
      handshakeTimeout: 10000,
      perMessageDeflate: false,
    });
    const id = randomUUID();
    let done = false;
    const timer = setTimeout(() => finish(new Error(`rpc ${method} timed out`)), timeoutMs);
    const finish = (error, value) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws.close(); } catch { /* ignore */ }
      if (error) reject(error); else resolve(value);
    };
    ws.on('open', () => {
      ws.send(JSON.stringify({
        type: 'hello',
        protocol: 1,
        ...identity,
        hostname: 'smoke-test',
        version: '2.0.0',
        timeZone: 'UTC',
        time: Date.now(),
      }));
      ws.send(JSON.stringify({ type: 'rpc', id, method, params }));
    });
    ws.on('message', (raw) => {
      let frame;
      try { frame = JSON.parse(raw.toString('utf8')); } catch { return; }
      if (frame.type === 'rpc.result' && frame.id === id) {
        if (frame.ok) finish(undefined, frame.result);
        else finish(new Error(frame.error || 'rpc failed'));
      }
    });
    ws.on('error', (error) => finish(error));
    ws.on('close', () => { if (!done) finish(new Error('connection closed before rpc.result')); });
  });
}

async function waitForTask(targetMetrics, before, expectedSessions, label, seconds = 45) {
  const started = Date.now();
  let last;
  while (Date.now() - started < seconds * 1000) {
    await new Promise((resolve) => setTimeout(resolve, 2000));
    last = await metrics(targetMetrics);
    if (last.counts.sessions >= expectedSessions && last.counts.history?.pending === 0) {
      const deltaFrames = last.stats.framesSent - before.stats.framesSent;
      const deltaStreams = last.stats.streamsSent - before.stats.streamsSent;
      if (deltaStreams > 0) {
        console.log(`[${label}] OK; framesSent +${deltaFrames}, streamsSent +${deltaStreams}, sessions=${last.counts.sessions}`);
        return last;
      }
    }
  }
  console.log(`[${label}] timeout; last sessions=${last?.counts?.sessions} pending=${last?.counts?.history?.pending}`);
  return last;
}

async function main() {
  const beforeLocal = await metrics(LOCAL_METRICS);
  const beforeHub = await metrics(HUB_METRICS);
  console.log('BEFORE', JSON.stringify({
    local: { online: beforeLocal.online, sessions: beforeLocal.counts.sessions },
    hub: { online: beforeHub.online, sessions: beforeHub.counts.sessions },
  }));

  const localResult = await rpc(LOCAL_WS, { instanceId: HUB_ID, displayName: HUB_ID, role: 'hub', platform: 'linux', platformLabel: 'Linux' }, 'task.create', {
    folderKey: localFolder.key,
    title: 'Sync smoke test (Node)',
    prompt: 'Reply SYNC_OK_NODE and stop without calling any tool.',
  });
  console.log('local task created:', localResult.sessionId);
  await waitForTask(LOCAL_METRICS, beforeLocal, beforeLocal.counts.sessions + 1, 'Node task');

  const hubResult = await rpc(HUB_WS, { instanceId: NODE_ID, displayName: NODE_ID, role: 'node', platform: process.platform, platformLabel: process.platform }, 'task.create', {
    folderKey: hubFolder.key,
    title: 'Sync smoke test (Hub)',
    prompt: 'Reply SYNC_OK_HUB and stop without calling any tool.',
  });
  console.log('hub task created:', hubResult.sessionId);
  await waitForTask(HUB_METRICS, beforeHub, beforeHub.counts.sessions + 1, 'Hub task');
}

main().catch((error) => { console.error('SYNC SMOKE FAILED:', error.message); process.exitCode = 1; });
