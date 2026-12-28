// Small developer utility: call one Sync Center peer RPC as an authenticated test peer.
// Usage:
//   DSH_SYNC_HUB_ORIGIN=http://127.0.0.1:3080 node tools/rpc-call.mjs <hub|local> <method> '<json-params>'
import { readFileSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { homedir } from 'node:os';
import WebSocket from '../vendor/ws/wrapper.mjs';

const [target, method, rawParams] = process.argv.slice(2);
if (!target || !method) {
  console.error('usage: node tools/rpc-call.mjs <hub|local> <method> <json>');
  process.exit(2);
}
const dshHome = process.env.DSH_HOME || join(homedir(), '.dsh');
const tokenRef = process.env.DSH_SYNC_TOKEN_REF || 'DSH_SYNC_TOKEN';
const creds = readFileSync(join(dshHome, '.credentials.yaml'), 'utf8');
const token = new RegExp(`^\\s*${tokenRef}:\\s*['"]?([A-Za-z0-9_-]{16,})['"]?\\s*$`, 'm').exec(creds)?.[1];
if (!token) throw new Error(`${tokenRef} is not configured`);

const params = rawParams ? JSON.parse(rawParams) : {};
const isLocal = target === 'local';
const origin = (isLocal
  ? (process.env.DSH_SYNC_LOCAL_ORIGIN || 'http://127.0.0.1:3080')
  : (process.env.DSH_SYNC_HUB_ORIGIN || 'http://127.0.0.1:3080')).replace(/\/+$/, '');
const url = origin.replace(/^http/i, 'ws') + '/dsh-sync/link';
const identity = {
  instanceId: process.env.DSH_SYNC_NODE_ID || 'rpc-cli',
  displayName: 'RPC Utility',
  platform: process.platform,
  platformLabel: process.platform,
  role: 'node',
};
const ws = new WebSocket(url, { headers: { Authorization: `Bearer ${token}` }, handshakeTimeout: 10000, perMessageDeflate: false });
const id = randomUUID();
const timer = setTimeout(() => { console.error('RPC timeout'); process.exit(1); }, 30000);
ws.on('open', () => {
  ws.send(JSON.stringify({ type: 'hello', protocol: 1, ...identity, hostname: 'rpc-call', version: '2.0.0', timeZone: 'UTC', time: Date.now() }));
  ws.send(JSON.stringify({ type: 'rpc', id, method, params }));
});
ws.on('message', (raw) => {
  let frame;
  try { frame = JSON.parse(raw.toString('utf8')); } catch { return; }
  if (frame.type === 'rpc.result' && frame.id === id) {
    clearTimeout(timer);
    console.log(JSON.stringify(frame.ok ? { ok: true, result: frame.result } : { ok: false, error: frame.error }, null, 2));
    try { ws.close(); } catch { /* ignore */ }
    setTimeout(() => process.exit(frame.ok ? 0 : 1), 100);
  }
});
ws.on('error', (error) => { clearTimeout(timer); console.error('RPC error:', error.message); process.exit(1); });
