/**
 * dsh-sync-center — host half.
 *
 * A profile-level bundle that mirrors sessions, live assistant stream frames,
 * memory, skills and schedules between two DSH hosts. The instance identity and
 * peer route live in $DSH_HOME/dsh-sync/config.json (auto-created); the shared
 * secret is the DSH_SYNC_TOKEN credential ref. No secret ever reaches the
 * browser: the UI uses DSH's owner-authenticated same-origin API, while the
 * peer WebSocket link uses the bearer token.
 */
import { SyncCenter } from './lib/sync-center.js';

export const name = 'dsh-sync-center';
export const inject = ['credentials', 'sessionController', 'workspaceRegistry'];

export async function apply(ctx, config = {}) {
  const center = new SyncCenter(ctx, config || {});
  ctx.effect(() => () => center.dispose(), 'dsh-sync-center: teardown');
  try {
    await center.start();
  } catch (error) {
    center.dispose();
    throw error;
  }
}
