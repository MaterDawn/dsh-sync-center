// Schedule mirror smoke test. Creates one far-future schedule on each owner
// through the same RPC path the Sync Center UI uses, verifies the mirror, then
// pauses and deletes it. Prints no token or prompt content.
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

const LOCAL = (process.env.DSH_SYNC_LOCAL_ORIGIN || '').replace(/\/+$/, '');
const HUB = (process.env.DSH_SYNC_HUB_ORIGIN || '').replace(/\/+$/, '');
if (!LOCAL || !HUB) throw new Error('Set DSH_SYNC_LOCAL_ORIGIN and DSH_SYNC_HUB_ORIGIN');

const NODE_ID = process.env.DSH_SYNC_NODE_ID || 'node';
const HUB_ID = process.env.DSH_SYNC_HUB_ID || 'hub';
const state = JSON.parse(readFileSync(join(dshHome, 'dsh-sync', 'state.json'), 'utf8'));
const localFolder = state.folders.find((f) => f.hostId === NODE_ID);
const hubFolder = state.folders.find((f) => f.hostId === HUB_ID);
if (!localFolder || !hubFolder) throw new Error(`Both folders (${NODE_ID} and ${HUB_ID}) must exist in state.json`);

const WS_LOCAL = LOCAL.replace(/^http/i, 'ws') + '/dsh-sync/link';
const WS_HUB = HUB.replace(/^http/i, 'ws') + '/dsh-sync/link';

async function metrics(base) {
  const res = await fetch(base + '/dsh-sync/metrics', { headers: { Authorization: `Bearer ${token}` } });
  if (!res.ok) throw new Error('metrics ' + res.status);
  return await res.json();
}

function rpc(url, identity, method, params, timeoutMs = 30000) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, { headers: { Authorization: `Bearer ${token}` }, handshakeTimeout: 10000, perMessageDeflate: false });
    const id = randomUUID();
    let done = false;
    const finish = (error, value) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws.close(); } catch { /* ignore */ }
      if (error) reject(error); else resolve(value);
    };
    const timer = setTimeout(() => finish(new Error(method + ' timed out')), timeoutMs);
    ws.on('open', () => {
      ws.send(JSON.stringify({ type: 'hello', protocol: 1, ...identity, hostname: 'schedule-smoke', version: '2.0.0', timeZone: 'UTC', time: Date.now() }));
      ws.send(JSON.stringify({ type: 'rpc', id, method, params }));
    });
    ws.on('message', (raw) => {
      let frame;
      try { frame = JSON.parse(raw.toString('utf8')); } catch { return; }
      if (frame.type === 'rpc.result' && frame.id === id) {
        if (frame.ok) finish(undefined, frame.result); else finish(new Error(frame.error || 'rpc failed'));
      }
    });
    ws.on('error', (error) => finish(error));
    ws.on('close', () => { if (!done) finish(new Error('closed before rpc.result')); });
  });
}

function scheduleState() {
  const s = JSON.parse(readFileSync(join(dshHome, 'dsh-sync', 'state.json'), 'utf8'));
  return s.schedules || [];
}

async function main() {
  const beforeLocal = await metrics(LOCAL);
  const beforeHub = await metrics(HUB);
  console.log('BEFORE', JSON.stringify({ local: beforeLocal.counts.schedules, hub: beforeHub.counts.schedules }));

  const a = await rpc(WS_HUB, { instanceId: NODE_ID, displayName: NODE_ID, role: 'node', platform: process.platform, platformLabel: process.platform }, 'schedule.create', {
    folderKey: hubFolder.key,
    title: 'Sync smoke test (Hub)',
    prompt: 'Reply SCHEDULE_OK and finish.',
    timing: { kind: 'after', afterSeconds: 86400 },
  });
  await new Promise((r) => setTimeout(r, 1800));
  const item = scheduleState().find((s) => s.key === a.key);
  if (!item) throw new Error('Hub schedule did not mirror to local');
  await rpc(WS_HUB, { instanceId: NODE_ID, displayName: NODE_ID, role: 'node', platform: process.platform, platformLabel: process.platform }, 'schedule.op', { scheduleKey: a.key, op: 'pause' });
  await rpc(WS_HUB, { instanceId: NODE_ID, displayName: NODE_ID, role: 'node', platform: process.platform, platformLabel: process.platform }, 'schedule.op', { scheduleKey: a.key, op: 'delete' });

  const b = await rpc(WS_LOCAL, { instanceId: HUB_ID, displayName: HUB_ID, role: 'hub', platform: 'linux', platformLabel: 'Linux' }, 'schedule.create', {
    folderKey: localFolder.key,
    title: 'Sync smoke test (Node)',
    prompt: 'Reply SCHEDULE_OK and finish.',
    timing: { kind: 'after', afterSeconds: 86400 },
  });
  await new Promise((r) => setTimeout(r, 2000));
  await rpc(WS_LOCAL, { instanceId: HUB_ID, displayName: HUB_ID, role: 'hub', platform: 'linux', platformLabel: 'Linux' }, 'schedule.op', { scheduleKey: b.key, op: 'delete' });
  console.log('SCHEDULE SMOKE OK');
}

main().catch((error) => { console.error('SCHEDULE SMOKE FAILED:', error.message); process.exitCode = 1; });
