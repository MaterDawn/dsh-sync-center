window.__ModuleLoader__.load({
  id: 'dsh-sync-center',
  factory(require) {
    const React = require('react');
    const { useState, useEffect, useRef, useCallback, useMemo } = React;
    const h = React.createElement;
    const API_BASE = (() => {
      const path = window.location && window.location.pathname ? window.location.pathname : '/';
      return (path === '/dsh' || path.startsWith('/dsh/')) ? '/dsh/dsh-sync/api' : '/dsh-sync/api';
    })();

    const bus = {
      open: false,
      focusSessionId: '',
      openSession: null,
      listeners: new Set(),
      setOpen(value, sessionId) {
        this.open = Boolean(value);
        if (sessionId) this.focusSessionId = sessionId;
        else if (!this.open) this.focusSessionId = '';
        for (const listener of [...this.listeners]) listener(this.open);
      },
      toggle() { this.setOpen(!this.open); },
      subscribe(listener) { this.listeners.add(listener); return () => this.listeners.delete(listener); },
    };

    function normPathKey(p) {
      if (!p) return '';
      return String(p).replace(/[\\/]+/g, '/').replace(/\/+$/, '').toLowerCase();
    }

    function readViewMode() {
      try {
        const v = window.localStorage && window.localStorage.getItem('dsh-sync-view-mode');
        return v === 'frames' ? 'frames' : 'compact';
      } catch (_) { return 'compact'; }
    }

    function writeViewMode(mode) {
      try { if (window.localStorage) window.localStorage.setItem('dsh-sync-view-mode', mode); } catch (_) { /* ignore */ }
    }

    const syncStore = {
      snap: null,
      sessionsById: {},
      proxyByPath: {},
      proxyByWsId: {},
      streams: {},
      frameCounts: {},
      promptsBySession: {},
      schedulesBySession: {},
      listeners: new Set(),
      started: false,
      stopped: false,
      abort: null,
      refreshTimer: null,
      cursor: 0,
      version: 0,
      cachedView: null,
      subscribe(listener) {
        this.listeners.add(listener);
        return () => this.listeners.delete(listener);
      },
      notify() {
        this.version += 1;
        this.cachedView = null;
        try {
          if (pluginCtx) syncNativeRunningState(pluginCtx, this.getView());
        } catch (_) { /* ignore */ }
        try {
          if (pluginCtx && typeof syncRemotePendingInteractions === 'function') syncRemotePendingInteractions(this.getView());
        } catch (_) { /* ignore */ }
        try {
          scheduleDecorateFolders();
        } catch (_) { /* ignore */ }
        for (const l of [...this.listeners]) {
          try { l(); } catch (_) { /* ignore */ }
        }
      },
      indexSnap(state) {
        const sMap = {};
        if (state && Array.isArray(state.sessions)) {
          for (const s of state.sessions) {
            if (s && s.id) sMap[s.id] = s;
          }
        }
        const pPath = {};
        const pWs = {};
        if (state && Array.isArray(state.proxyWorkspaces)) {
          for (const pw of state.proxyWorkspaces) {
            if (!pw) continue;
            if (pw.localProxyPath) pPath[normPathKey(pw.localProxyPath)] = pw;
            if (pw.localWorkspaceId) pWs[pw.localWorkspaceId] = pw;
          }
        }
        this.sessionsById = sMap;
        this.proxyByPath = pPath;
        this.proxyByWsId = pWs;
        const nextStreams = {};
        const nextCounts = {};
        const serverActive = (state && state.activeStreams && typeof state.activeStreams === 'object') ? state.activeStreams : {};
        for (const [id, st] of Object.entries(serverActive)) {
          if (st && st.active && sMap[id] && sMap[id].running) {
            nextStreams[id] = this.streams[id] && this.streams[id].active ? this.streams[id] : st;
            nextCounts[id] = this.frameCounts[id] || 0;
          }
        }
        this.streams = nextStreams;
        this.frameCounts = nextCounts;
        const pBySess = {};
        if (state && Array.isArray(state.prompts)) {
          for (const pr of state.prompts) {
            if (!pr || !pr.sessionId || !pr.promptId) continue;
            if (!pBySess[pr.sessionId]) pBySess[pr.sessionId] = [];
            pBySess[pr.sessionId].push(pr);
          }
        }
        this.promptsBySession = pBySess;
        const schBySess = {};
        if (state && Array.isArray(state.schedules)) {
          for (const item of state.schedules) {
            if (!item || item.status !== 'active') continue;
            const sid = item.target && item.target.kind === 'session' ? item.target.sessionId : '';
            if (!sid) continue;
            if (!schBySess[sid]) schBySess[sid] = [];
            schBySess[sid].push(item);
          }
        }
        this.schedulesBySession = schBySess;
      },
      getView() {
        if (!this.cachedView) {
          this.cachedView = {
            version: this.version,
            snap: this.snap,
            sessionsById: this.sessionsById,
            proxyByPath: this.proxyByPath,
            proxyByWsId: this.proxyByWsId,
            streams: this.streams,
            frameCounts: this.frameCounts,
            promptsBySession: this.promptsBySession,
          schedulesBySession: this.schedulesBySession,
          };
        }
        return this.cachedView;
      },
      ingestState(state) {
        if (!state || typeof state !== 'object' || this.stopped) return;
        this.snap = state;
        this.indexSnap(state);
        this.notify();
      },
      async refreshState() {
        try {
          const state = await api('/state?lite=1');
          if (this.stopped) return null;
          this.ingestState(state);
          return state;
        } catch (_) {
          return null;
        }
      },
      scheduleRefresh() {
        if (this.refreshTimer || this.stopped) return;
        this.refreshTimer = setTimeout(() => {
          this.refreshTimer = null;
          void this.refreshState();
        }, 300);
      },
      handleEvent(ev) {
        if (!ev || typeof ev.type !== 'string') return;
        if (ev.type === 'snapshot') { this.scheduleRefresh(); return; }
        if (ev.type === 'status' && this.snap) {
          this.snap = Object.assign({}, this.snap, { status: ev.status });
          if (ev.status && !ev.status.online) {
            this.streams = {};
            this.frameCounts = {};
            if (typeof syncNativeRunningState === 'function' && pluginCtx) {
              try { syncNativeRunningState(pluginCtx, this.getView()); } catch (_) { /* ignore */ }
            }
          }
          this.notify();
          return;
        }
        if (ev.type === 'prompt.open' && ev.prompt && ev.prompt.sessionId && ev.prompt.promptId) {
          const sid = ev.prompt.sessionId;
          const prevList = Array.isArray(this.promptsBySession[sid]) ? this.promptsBySession[sid].slice() : [];
          const idx = prevList.findIndex((p) => p && p.promptId === ev.prompt.promptId);
          if (idx >= 0) prevList[idx] = ev.prompt;
          else prevList.push(ev.prompt);
          this.promptsBySession = Object.assign({}, this.promptsBySession, { [sid]: prevList });
          this.notify();
          return;
        }
        if (ev.type === 'prompt.close' && ev.promptId) {
          const nextMap = {};
          let changed = false;
          for (const [sid, list] of Object.entries(this.promptsBySession || {})) {
            const filtered = (Array.isArray(list) ? list : []).filter((p) => p && p.promptId !== ev.promptId);
            if (filtered.length !== (Array.isArray(list) ? list.length : 0)) changed = true;
            if (filtered.length > 0) nextMap[sid] = filtered;
          }
          if (changed) {
            this.promptsBySession = nextMap;
            this.notify();
          }
          return;
        }
        if (ev.type === 'history' && this.snap) {
          this.snap = Object.assign({}, this.snap, { history: ev.history });
          this.notify();
          return;
        }
        if (ev.type === 'session.upsert' && ev.session && this.snap) {
          const sessions = this.snap.sessions.slice();
          const idx = sessions.findIndex((s) => s.id === ev.session.id);
          const merged = idx >= 0 ? Object.assign({}, sessions[idx], ev.session) : ev.session;
          if (idx >= 0) sessions[idx] = merged;
          else sessions.unshift(merged);
          sessions.sort((a, b) => Number(b.updatedAt || 0) - Number(a.updatedAt || 0));
          this.sessionsById = Object.assign({}, this.sessionsById, { [merged.id]: merged });
          this.snap = Object.assign({}, this.snap, { sessions });
          if (merged.running === false && (this.streams[merged.id] || this.frameCounts[merged.id])) {
            const nextStreams = Object.assign({}, this.streams);
            delete nextStreams[merged.id];
            this.streams = nextStreams;
            const nextCounts = Object.assign({}, this.frameCounts);
            delete nextCounts[merged.id];
            this.frameCounts = nextCounts;
          }
          this.notify();
          return;
        }
        if (ev.type === 'session.remove' && this.snap) {
          const nextMap = Object.assign({}, this.sessionsById);
          delete nextMap[ev.sessionId];
          this.sessionsById = nextMap;
          const nextStreams = Object.assign({}, this.streams);
          delete nextStreams[ev.sessionId];
          this.streams = nextStreams;
          const sessions = this.snap.sessions.filter((s) => s.id !== ev.sessionId);
          this.snap = Object.assign({}, this.snap, { sessions });
          this.notify();
          return;
        }
        if (ev.type === 'session.event' && ev.event) {
          if (ev.event.type === 'assistant/message' || ev.event.type === 'assistant/attempt' || ev.event.type === 'turn/end') {
            if (this.streams[ev.sessionId]) {
              const nextStreams = Object.assign({}, this.streams);
              delete nextStreams[ev.sessionId];
              this.streams = nextStreams;
              this.notify();
            }
          }
          return;
        }
        if (ev.type === 'session.stream' && ev.sessionId && ev.frame) {
          if (ev.frame.type === 'end') {
            if (this.streams[ev.sessionId] || this.frameCounts[ev.sessionId]) {
              const nextStreams = Object.assign({}, this.streams);
              delete nextStreams[ev.sessionId];
              this.streams = nextStreams;
              const nextCounts = Object.assign({}, this.frameCounts);
              delete nextCounts[ev.sessionId];
              this.frameCounts = nextCounts;
              this.notify();
            }
            return;
          }
          const nextStream = applyStreamClient(this.streams[ev.sessionId] || null, ev.frame);
          this.streams = Object.assign({}, this.streams, { [ev.sessionId]: nextStream });
          const prevCount = ev.frame.type === 'start' ? 0 : (this.frameCounts[ev.sessionId] || 0);
          this.frameCounts = Object.assign({}, this.frameCounts, { [ev.sessionId]: prevCount + 1 });
          this.notify();
        }
      },
      start() {
        if (this.started) return;
        this.started = true;
        this.stopped = false;
        const abort = new AbortController();
        this.abort = abort;
        const consumeSse = async () => {
          const url = API_BASE + '/stream?cursor=' + encodeURIComponent(this.cursor);
          const resp = await fetch(url, { credentials: 'same-origin', headers: { Accept: 'text/event-stream' }, signal: abort.signal });
          if (!resp.ok || !resp.body || typeof resp.body.getReader !== 'function') {
            throw new Error('SSE_UNAVAILABLE_' + resp.status);
          }
          const ct = String(resp.headers.get('content-type') || '');
          if (!ct.includes('text/event-stream')) {
            throw new Error('SSE_BAD_CONTENT_TYPE');
          }
          const reader = resp.body.getReader();
          const decoder = new TextDecoder();
          let buf = '';
          while (!this.stopped) {
            const { value, done } = await reader.read();
            if (done) break;
            buf += decoder.decode(value, { stream: true });
            let idx;
            while ((idx = buf.indexOf('\n\n')) >= 0) {
              const block = buf.slice(0, idx);
              buf = buf.slice(idx + 2);
              const lines = block.split(/\r?\n/);
              for (const line of lines) {
                if (!line.startsWith('data:')) continue;
                const raw = line.slice(5).trim();
                if (!raw) continue;
                let ev;
                try { ev = JSON.parse(raw); } catch (_) { continue; }
                if (ev && ev.reset) {
                  const st = await this.refreshState();
                  if (st) this.cursor = st.uiCursor || 0;
                  continue;
                }
                if (ev && typeof ev.seq === 'number') this.cursor = ev.seq;
                this.handleEvent(ev);
              }
            }
          }
        };
        const loop = async () => {
          await sleep(250);
          if (this.stopped) return;
          const state = await this.refreshState();
          if (this.stopped) return;
          this.cursor = state ? (state.uiCursor || 0) : 0;
          await sleep(300);
          let sseFailures = 0;
          let needResync = false;
          while (!this.stopped) {
            if (sseFailures < 3) {
              if (needResync) {
                const st = await this.refreshState();
                if (this.stopped) break;
                if (st) this.cursor = st.uiCursor || 0;
                needResync = false;
              }
              try {
                await consumeSse();
                sseFailures = 0;
                needResync = true;
                if (!this.stopped) await sleep(600);
                continue;
              } catch (error) {
                if (this.stopped || (error && error.name === 'AbortError')) break;
                sseFailures += 1;
                needResync = true;
              }
            }
            try {
              const result = await api('/events?cursor=' + encodeURIComponent(this.cursor) + '&timeout=18000', { signal: abort.signal });
              if (this.stopped) break;
              if (result.reset) {
                const st = await this.refreshState();
                if (st) this.cursor = st.uiCursor || 0;
                needResync = false;
                continue;
              }
              if (typeof result.cursor === 'number') this.cursor = result.cursor;
              for (const ev of result.events || []) this.handleEvent(ev);
              sseFailures = 0;
            } catch (error) {
              if (this.stopped || (error && error.name === 'AbortError')) break;
              needResync = true;
              await sleep(1600);
            }
          }
        };
        void loop();
      },
      dispose() {
        this.stopped = true;
        this.started = false;
        if (this.abort) { try { this.abort.abort(); } catch (_) { /* ignore */ } this.abort = null; }
        if (this.refreshTimer) { clearTimeout(this.refreshTimer); this.refreshTimer = null; }
      },
    };

    function useSyncStore(selector) {
      const selectorRef = useRef(selector);
      selectorRef.current = selector;
      const lastRef = useRef(selector ? selector(syncStore.getView()) : syncStore.getView());
      const [, setTick] = useState(0);
      useEffect(() => {
        ensureStyle();
        syncStore.start();
        return syncStore.subscribe(() => {
          const view = syncStore.getView();
          const fn = selectorRef.current;
          if (!fn) {
            lastRef.current = view;
            setTick((n) => n + 1);
            return;
          }
          const next = fn(view);
          if (!Object.is(lastRef.current, next)) {
            lastRef.current = next;
            setTick((n) => n + 1);
          }
        });
      }, []);
      return selector ? selector(syncStore.getView()) : syncStore.getView();
    }

    function resolveProxyForSession(ctx, sessionId, storeView) {
      if (!storeView || !storeView.snap) return null;
      const localId = storeView.snap.local && storeView.snap.local.instanceId;
      const rs = sessionId ? storeView.sessionsById[sessionId] : null;
      if (rs && rs.hostId && rs.hostId === localId) {
        return rs.takenOverFrom ? { kind: 'local-taken-over', remoteSession: rs, proxy: null } : null;
      }
      if (rs && rs.hostId && rs.hostId !== localId) {
        let proxy = null;
        if (Array.isArray(storeView.snap.proxyWorkspaces)) {
          proxy = storeView.snap.proxyWorkspaces.find((p) => p.folderKey === rs.folderKey)
            || storeView.snap.proxyWorkspaces.find((p) => p.hostId === rs.hostId)
            || null;
        }
        return { kind: 'remote-session', remoteSession: rs, proxy };
      }
      if (!ctx || !sessionId) return null;
      try {
        const wsSvc = ctx.get && ctx.get('workspaces');
        const wsSnap = wsSvc && wsSvc.list && wsSvc.list.getSnapshot ? wsSvc.list.getSnapshot() : null;
        if (wsSnap && Array.isArray(wsSnap.items)) {
          for (const ws of wsSnap.items) {
            if (ws && Array.isArray(ws.sessionIds) && ws.sessionIds.includes(sessionId)) {
              const proxy = storeView.proxyByWsId[ws.workspaceId] || storeView.proxyByPath[normPathKey(ws.path)];
              if (proxy) return { kind: 'proxy-workspace', remoteSession: rs || null, proxy };
            }
          }
        }
      } catch (_) { /* ignore */ }
      try {
        const sSvc = ctx.get && ctx.get('sessions');
        const sSnap = sSvc && sSvc.list && sSvc.list.getSnapshot ? sSvc.list.getSnapshot() : null;
        const item = sSnap && Array.isArray(sSnap.items)
          ? sSnap.items.find((it) => it && (it.sessionId === sessionId || it.id === sessionId))
          : null;
        if (item && item.cwd) {
          const proxy = storeView.proxyByPath[normPathKey(item.cwd)];
          if (proxy) return { kind: 'proxy-workspace', remoteSession: rs || null, proxy };
        }
      } catch (_) { /* ignore */ }
      return null;
    }

    const CSS = `
.dsh-sync-overlay{position:fixed;inset:0;z-index:1000;display:flex;align-items:center;justify-content:center;padding:max(24px,var(--dsh-frame-overlay-top,44px)) 24px 24px;box-sizing:border-box;pointer-events:auto;color:var(--dsw-alias-label-primary);font-family:inherit;}
.dsh-sync-mask{position:absolute;inset:var(--dsh-frame-chrome-top,0px) 0 0;background:var(--dsw-alias-bg-mask-1,rgba(0,0,0,.24));backdrop-filter:var(--dsw-mask-blur,blur(2px));}
.dsh-sync-panel{position:relative;z-index:1;display:grid;grid-template-columns:204px minmax(0,1fr);grid-template-rows:54px minmax(0,1fr);grid-template-areas:'title header' 'nav options';width:min(920px,calc(100vw - 48px));height:min(740px,calc(100vh - 2 * max(24px,var(--dsh-frame-overlay-top,44px))));border-radius:var(--dsw-radius-panel,16px);overflow:hidden;background:var(--dsw-alias-bg-layer-2);box-shadow:var(--dsw-elevation-prominent,0 20px 60px rgba(0,0,0,.18),0 4px 16px rgba(0,0,0,.08));outline:none;--dsh-scrollbar-thumb:var(--dsw-alias-scrollbar-bg-l2);--dsh-scrollbar-thumb-hover:var(--dsw-alias-scrollbar-hover-l2);}
.dsh-sync-panel *{box-sizing:border-box;}
.dsh-sync-panel button,.dsh-sync-trigger{font-family:inherit;}
.dsh-sync-panel button:focus-visible,.dsh-sync-panel input:focus-visible,.dsh-sync-panel textarea:focus-visible,.dsh-sync-panel select:focus-visible,.dsh-sync-trigger:focus-visible{outline:2px solid var(--dsw-alias-label-primary);outline-offset:1px;}
.dsh-sync-nav-title{grid-area:title;display:flex;align-items:center;gap:8px;padding:18px 12px 6px 20px;font-size:16px;line-height:24px;font-weight:500;color:var(--dsw-alias-label-primary);min-width:0;overflow:hidden;white-space:nowrap;}
.dsh-sync-nav-title span{overflow:hidden;text-overflow:ellipsis;}
.dsh-sync-nav{grid-area:nav;min-width:0;min-height:0;display:flex;flex-direction:column;justify-content:space-between;padding:8px 12px 14px;gap:10px;overflow:hidden;}
.dsh-sync-nav-list{display:flex;flex-direction:column;gap:4px;min-height:0;overflow-y:auto;scrollbar-width:thin;}
.dsh-sync-nav-cell{display:flex;align-items:center;gap:9px;height:38px;padding:8px 10px 8px 12px;border:none;border-radius:var(--dsw-radius-md,10px);background:transparent;cursor:pointer;font-family:inherit;font-size:13.5px;line-height:20px;font-weight:400;color:var(--dsw-alias-label-primary);text-align:left;width:100%;transition:background .12s ease,color .12s ease;}
.dsh-sync-nav-cell:hover{background:var(--dsw-alias-interactive-bg-hover);}
.dsh-sync-nav-cell.active{background:var(--dsw-specific-sidebar-nav-item-active);font-weight:500;}
.dsh-sync-nav-icon{display:flex;align-items:center;justify-content:center;flex:none;color:var(--dsw-alias-label-secondary);}
.dsh-sync-nav-cell.active .dsh-sync-nav-icon{color:var(--dsw-alias-label-primary);}
.dsh-sync-nav-label{flex:1;min-width:0;overflow:hidden;white-space:nowrap;text-overflow:ellipsis;}
.dsh-sync-nav-count{flex:none;font-size:11px;line-height:16px;color:var(--dsw-alias-label-secondary);font-variant-numeric:tabular-nums;padding:0 5px;border-radius:999px;background:color-mix(in srgb,var(--dsw-alias-label-primary) 5%,transparent);}
.dsh-sync-nav-cell.active .dsh-sync-nav-count{color:var(--dsw-alias-label-primary);background:color-mix(in srgb,var(--dsw-alias-label-primary) 9%,transparent);}
.dsh-sync-nav-footer{flex:none;display:flex;flex-direction:column;gap:8px;padding:10px 8px 2px;border-top:1px solid color-mix(in srgb,var(--dsw-alias-border-l1) 80%,transparent);}
.dsh-sync-nav-status{display:flex;align-items:center;gap:6px;font-size:12px;color:var(--dsw-alias-label-primary);min-width:0;}
.dsh-sync-nav-status-text{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-variant-numeric:tabular-nums;}
.dsh-sync-nav-topo{font-size:11px;line-height:1.45;color:var(--dsw-alias-label-secondary);overflow:hidden;text-overflow:ellipsis;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;word-break:break-word;}
.dsh-sync-nav-syncinfo{font-size:10.5px;color:var(--dsw-alias-label-secondary);font-variant-numeric:tabular-nums;}
.dsh-sync-header{grid-area:header;display:flex;align-items:center;justify-content:space-between;gap:12px;height:54px;padding:14px 16px 6px 24px;box-sizing:border-box;border-bottom:1px solid color-mix(in srgb,var(--dsw-alias-border-l1) 70%,transparent);min-width:0;}
.dsh-sync-header-left{display:flex;align-items:center;gap:10px;min-width:0;overflow:hidden;}
.dsh-sync-header-title{font-size:15px;font-weight:500;line-height:22px;color:var(--dsw-alias-label-primary);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
.dsh-sync-header-meta{display:inline-flex;align-items:center;gap:6px;font-size:11.5px;color:var(--dsw-alias-label-secondary);white-space:nowrap;font-variant-numeric:tabular-nums;padding:2px 8px;border-radius:999px;background:color-mix(in srgb,var(--dsw-alias-label-primary) 5%,transparent);}
.dsh-sync-header-right{display:flex;align-items:center;gap:6px;flex:none;}
.dsh-sync-options{grid-area:options;min-width:0;min-height:0;display:flex;flex-direction:column;overflow:hidden;}
.dsh-sync-dot{width:7px;height:7px;border-radius:50%;background:var(--dsw-alias-state-idle-primary);flex-shrink:0;}
.dsh-sync-dot.ok{background:var(--dsw-alias-state-success-primary);}
.dsh-sync-dot.warn{background:var(--dsw-alias-state-warn-primary);}
.dsh-sync-dot.err{background:var(--dsw-alias-state-error-primary);}
.dsh-sync-dot.pulse{box-shadow:0 0 0 3px color-mix(in srgb,var(--dsw-alias-state-success-primary) 20%,transparent);}
.dsh-sync-btn{display:inline-flex;align-items:center;justify-content:center;gap:5px;min-height:30px;padding:5px 11px;border-radius:var(--dsw-radius-md,8px);border:0.5px solid var(--dsw-alias-border-l4,var(--dsw-alias-border-l2));background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));color:var(--dsw-alias-label-primary);font-size:12px;line-height:1.2;cursor:pointer;white-space:nowrap;transition:background .12s ease,border-color .12s ease,opacity .12s ease;}
.dsh-sync-btn:hover:not(:disabled){background:var(--dsw-alias-interactive-bg-hover);}
.dsh-sync-btn:disabled{opacity:.48;cursor:not-allowed;}
.dsh-sync-btn.primary{background:var(--dsw-alias-label-primary);border-color:var(--dsw-alias-label-primary);color:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));font-weight:500;}
.dsh-sync-btn.primary:hover:not(:disabled){opacity:.88;background:var(--dsw-alias-label-primary);}
.dsh-sync-btn.ghost{background:transparent;border-color:transparent;color:var(--dsw-alias-label-secondary);}
.dsh-sync-btn.ghost:hover:not(:disabled){background:var(--dsw-alias-interactive-bg-hover);color:var(--dsw-alias-label-primary);}
.dsh-sync-btn.danger{color:var(--dsw-alias-state-error-primary);border-color:color-mix(in srgb,var(--dsw-alias-state-error-primary) 35%,var(--dsw-alias-border-l1));background:transparent;}
.dsh-sync-btn.small{min-height:26px;padding:3px 9px;font-size:11.5px;}
.dsh-sync-btn.block{width:100%;}
.dsh-sync-icon-btn{width:28px;height:28px;padding:0;border-radius:var(--dsw-radius-sm,6px);border:none;background:transparent;color:var(--dsw-alias-label-secondary);display:inline-flex;align-items:center;justify-content:center;cursor:pointer;flex:none;}
.dsh-sync-icon-btn:hover{background:var(--dsw-alias-interactive-bg-hover);color:var(--dsw-alias-label-primary);}
.dsh-sync-progress{height:2px;background:color-mix(in srgb,var(--dsw-alias-border-l1) 90%,transparent);border-radius:999px;overflow:hidden;}
.dsh-sync-progress > span{display:block;height:100%;background:var(--dsw-alias-label-primary);transition:width .3s ease;}
.dsh-sync-banner{margin:10px 24px 0;padding:9px 12px;border-radius:var(--dsw-radius-md,10px);font-size:12px;line-height:1.45;border:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));color:var(--dsw-alias-label-secondary);display:flex;gap:8px;align-items:flex-start;flex-shrink:0;}
.dsh-sync-banner.error{border-color:color-mix(in srgb,var(--dsw-alias-state-error-primary) 40%,var(--dsw-alias-border-l1));background:color-mix(in srgb,var(--dsw-alias-state-error-primary) 7%,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)));color:var(--dsw-alias-label-primary);}
.dsh-sync-banner.warn{border-color:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 42%,var(--dsw-alias-border-l1));background:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 8%,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)));color:var(--dsw-alias-label-primary);}
.dsh-sync-body{flex:1;min-height:0;display:flex;flex-direction:column;overflow:hidden;}
.dsh-sync-main{flex:1;min-height:0;display:flex;overflow:hidden;}
.dsh-sync-label{display:flex;flex-direction:column;gap:4px;font-size:11.5px;color:var(--dsw-alias-label-secondary);}
.dsh-sync-input,.dsh-sync-select,.dsh-sync-textarea{width:100%;border:0.5px solid var(--dsw-alias-border-l4,var(--dsw-alias-border-l2));border-radius:var(--dsw-radius-md,8px);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));color:var(--dsw-alias-label-primary);font-size:12.5px;font-family:inherit;padding:6px 9px;line-height:1.4;}
.dsh-sync-textarea{resize:vertical;min-height:70px;max-height:180px;}
.dsh-sync-select{height:32px;padding:3px 8px;}
.dsh-sync-badge{display:inline-flex;align-items:center;gap:4px;padding:1px 6px;border-radius:999px;font-size:10.5px;line-height:1.55;background:color-mix(in srgb,var(--dsw-alias-label-primary) 5%,transparent);color:var(--dsw-alias-label-secondary);border:0.5px solid var(--dsw-alias-border-l1);white-space:nowrap;}
.dsh-sync-badge.host{background:color-mix(in srgb,var(--dsw-alias-brand-primary) 10%,transparent);border-color:color-mix(in srgb,var(--dsw-alias-brand-primary) 26%,transparent);color:var(--dsw-alias-label-primary);}
.dsh-sync-badge.shared{background:color-mix(in srgb,var(--dsw-alias-state-success-primary) 12%,transparent);border-color:color-mix(in srgb,var(--dsw-alias-state-success-primary) 28%,transparent);color:var(--dsw-alias-label-primary);}
.dsh-sync-badge.warn{background:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 12%,transparent);border-color:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 30%,transparent);color:var(--dsw-alias-label-primary);}
.dsh-sync-empty{padding:26px 18px;text-align:center;color:var(--dsw-alias-label-secondary);font-size:12px;line-height:1.7;white-space:pre-line;}
.dsh-sync-reasoning{border:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-base);border-radius:8px;padding:6px 8px;margin-bottom:6px;font-size:11px;color:var(--dsw-alias-label-secondary);white-space:pre-wrap;max-height:240px;overflow:auto;}
.dsh-sync-reasoning summary{cursor:pointer;font-weight:550;color:var(--dsw-alias-label-secondary);}
.dsh-sync-toolcall{display:inline-flex;align-items:center;gap:5px;font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-size:11px;background:var(--dsw-alias-bg-layer-2);border:1px solid var(--dsw-alias-border-l1);border-radius:6px;padding:3px 7px;margin:3px 4px 3px 0;max-width:100%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;color:var(--dsw-alias-label-secondary);vertical-align:middle;}
.dsh-sync-stream-caret{display:inline-block;width:6px;height:14px;background:var(--dsw-alias-brand-primary);vertical-align:-2px;margin-left:2px;border-radius:1px;animation:dsh-sync-blink 1s steps(2,start) infinite;}
@keyframes dsh-sync-blink{to{visibility:hidden;}}
.dsh-sync-resources{flex:1;min-height:0;min-width:0;display:flex;flex-direction:column;padding:14px 24px 20px;gap:10px;overflow:hidden;}
.dsh-sync-subtabs{display:flex;align-items:center;gap:4px;flex-wrap:wrap;}
.dsh-sync-subtab{border:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));color:var(--dsw-alias-label-secondary);font-size:12px;padding:5px 10px;border-radius:999px;cursor:pointer;}
.dsh-sync-subtab.active{background:color-mix(in srgb,var(--dsw-alias-label-primary) 10%,transparent);border-color:color-mix(in srgb,var(--dsw-alias-label-primary) 26%,transparent);color:var(--dsw-alias-label-primary);font-weight:500;}
.dsh-sync-resource-split{flex:1;min-height:0;display:flex;gap:12px;}
.dsh-sync-resource-list{width:248px;flex-shrink:0;min-height:0;overflow:auto;display:flex;flex-direction:column;gap:6px;padding-right:2px;scrollbar-width:thin;}
.dsh-sync-resource-preview{flex:1;min-width:0;min-height:0;overflow:auto;border:1px solid var(--dsw-alias-border-l1);border-radius:var(--dsw-radius-md,10px);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));padding:14px 16px;scrollbar-width:thin;display:flex;flex-direction:column;}
.dsh-sync-preview-head{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;margin-bottom:6px;}
.dsh-sync-preview-head h3{margin:0;}
.dsh-sync-editor{flex:1;min-height:260px;width:100%;resize:none;border:0.5px solid var(--dsw-alias-border-l4,var(--dsw-alias-border-l2));border-radius:var(--dsw-radius-md,8px);background:var(--dsw-alias-bg-layer-2);color:var(--dsw-alias-label-primary);font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-size:12px;line-height:1.65;padding:10px 12px;outline:none;}
.dsh-sync-editor:focus{border-color:var(--dsw-alias-label-primary);}
.dsh-sync-mem-toggle{appearance:none;border:0.5px solid var(--dsw-alias-border-l3,var(--dsw-alias-border-l2));background:transparent;color:var(--dsw-alias-label-secondary);border-radius:999px;font-size:10px;line-height:1.5;padding:1px 7px;cursor:pointer;font-family:inherit;white-space:nowrap;transition:background .12s ease,border-color .12s ease,color .12s ease;}
.dsh-sync-mem-toggle:hover{background:var(--dsw-alias-interactive-bg-hover);color:var(--dsw-alias-label-primary);}
.dsh-sync-mem-toggle.on{background:color-mix(in srgb,var(--dsw-alias-state-success-primary) 13%,transparent);border-color:color-mix(in srgb,var(--dsw-alias-state-success-primary) 34%,transparent);color:var(--dsw-alias-label-primary);font-weight:500;}
.dsh-sync-resource-preview h3{margin:0 0 6px;font-size:13.5px;font-weight:600;word-break:break-all;}
.dsh-sync-resource-preview .meta{font-size:11px;color:var(--dsw-alias-label-secondary);margin-bottom:10px;display:flex;gap:6px;flex-wrap:wrap;align-items:center;}
.dsh-sync-resource-preview pre{margin:0;white-space:pre-wrap;word-break:break-word;overflow-wrap:anywhere;font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-size:11.5px;line-height:1.65;color:var(--dsw-alias-label-primary);}
.dsh-sync-item{width:100%;text-align:left;border:1px solid var(--dsw-alias-border-l1);border-radius:var(--dsw-radius-md,10px);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));padding:9px 11px;cursor:pointer;color:var(--dsw-alias-label-primary);display:flex;flex-direction:column;gap:4px;transition:background .12s ease,border-color .12s ease;}
.dsh-sync-item:hover{background:var(--dsw-alias-interactive-bg-hover);}
.dsh-sync-item.active{border-color:color-mix(in srgb,var(--dsw-alias-label-primary) 28%,var(--dsw-alias-border-l1));background:var(--dsw-specific-sidebar-nav-item-active);}
.dsh-sync-item-title{font-size:12.5px;font-weight:500;line-height:1.35;word-break:break-word;display:flex;align-items:center;gap:6px;flex-wrap:wrap;}
.dsh-sync-item-desc{font-size:11.5px;line-height:1.5;color:var(--dsw-alias-label-secondary);overflow:hidden;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow-wrap:anywhere;word-break:break-word;}
.dsh-sync-item-meta{font-size:10.5px;color:var(--dsw-alias-label-secondary);display:flex;align-items:center;gap:6px;flex-wrap:wrap;}
.dsh-sync-resource-toolbar{display:flex;align-items:center;gap:10px;justify-content:space-between;flex-wrap:wrap;}
.dsh-sync-resource-toolbar .hint{flex:1;min-width:200px;font-size:12px;color:var(--dsw-alias-label-secondary);line-height:1.5;}
.dsh-sync-form-card{border:1px solid var(--dsw-alias-border-l1);border-radius:var(--dsw-radius-md,10px);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));padding:12px 14px;display:flex;flex-direction:column;gap:10px;flex-shrink:0;}
.dsh-sync-form-row{display:flex;gap:10px;align-items:flex-end;flex-wrap:wrap;}
.dsh-sync-form-row > .dsh-sync-label{flex:1;min-width:120px;}
.dsh-sync-form-actions{display:flex;align-items:center;gap:8px;justify-content:flex-end;}
.dsh-sync-schedule{border:1px solid var(--dsw-alias-border-l1);border-radius:var(--dsw-radius-md,10px);background:var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base));padding:12px 14px;display:flex;flex-direction:column;gap:7px;min-width:0;}
.dsh-sync-schedule .dsh-sync-item-desc{display:block;-webkit-line-clamp:unset;overflow:visible;white-space:normal;overflow-wrap:anywhere;word-break:break-word;}
.dsh-sync-schedule-top{display:flex;align-items:center;gap:7px;flex-wrap:wrap;}
.dsh-sync-schedule-title{font-size:13px;font-weight:500;flex:1;min-width:140px;word-break:break-word;}
.dsh-sync-schedule-prompt{font-size:12px;color:var(--dsw-alias-label-secondary);line-height:1.5;white-space:pre-wrap;word-break:break-word;max-height:70px;overflow:auto;}
.dsh-sync-schedule-actions{display:flex;gap:6px;flex-wrap:wrap;align-items:center;}
.dsh-sync-notice{position:absolute;right:18px;bottom:18px;z-index:10;max-width:min(420px,62%);padding:8px 13px;border-radius:10px;border:1px solid var(--dsw-alias-border-l2);background:var(--dsw-alias-bg-overlay,var(--dsw-alias-bg-layer-3));color:var(--dsw-alias-label-primary);font-size:12px;line-height:1.45;box-shadow:0 8px 28px color-mix(in srgb,var(--dsw-alias-label-primary) 18%,transparent);display:flex;gap:8px;align-items:flex-start;}
.dsh-sync-notice.error{border-color:color-mix(in srgb,var(--dsw-alias-state-error-primary) 50%,var(--dsw-alias-border-l2));}
.dsh-sync-notice.success{border-color:color-mix(in srgb,var(--dsw-alias-state-success-primary) 50%,var(--dsw-alias-border-l2));}
.dsh-sync-trigger{flex:1;min-width:0;width:100%;display:flex;align-items:center;justify-content:flex-start;gap:var(--dsh-sidebar-label-gap,8px);height:40px;margin:0;padding:0 calc(var(--dsh-sidebar-row-padding,12px) - var(--dsh-sidebar-paint-inset,8px));box-sizing:border-box;border:none;border-radius:var(--dsw-radius-md,10px);border-inline:var(--dsh-sidebar-paint-inset,8px) solid transparent;background:transparent;background-clip:padding-box;color:var(--dsw-alias-label-primary);font-size:14px;line-height:22px;font-weight:400;cursor:pointer;overflow:hidden;white-space:nowrap;transition:background-color .12s ease;}
.dsh-sync-trigger:hover{background-color:var(--dsw-alias-interactive-bg-hover);}
.dsh-sync-trigger.active,.dsh-sync-trigger:active{background-color:var(--dsw-specific-sidebar-nav-item-active,var(--dsw-alias-interactive-bg-hover));}
.dsh-sync-trigger.rail{flex:none;width:36px;height:36px;padding:0;justify-content:center;gap:0;border-inline:0;background-clip:border-box;position:relative;}
.dsh-sync-trigger.rail .dsh-sync-dot{position:absolute;right:5px;bottom:5px;width:6px;height:6px;box-shadow:0 0 0 1.5px var(--dsw-specific-sidebar-fill,var(--dsw-alias-bg-layer-1));}
.dsh-sync-trigger-label{flex:1;min-width:0;text-align:left;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.dsh-sync-mobile-back{display:none;}
.dsh-sync-mobile-footer{display:none;grid-area:footer;align-items:center;justify-content:space-between;gap:10px;padding:10px 14px calc(10px + env(safe-area-inset-bottom,0px));border-top:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-layer-2);min-width:0;}
.dsh-sync-mobile-footer-info{display:flex;align-items:center;gap:7px;min-width:0;flex:1;font-size:12px;color:var(--dsw-alias-label-primary);}
.dsh-sync-mobile-footer-text{min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-variant-numeric:tabular-nums;}
.dsh-sync-mobile-footer-sub{color:var(--dsw-alias-label-secondary);font-size:11px;}
.dsh-sync-spinner{width:13px;height:13px;border:1.8px solid var(--dsw-alias-border-l2);border-top-color:var(--dsw-alias-label-primary);border-radius:50%;animation:dsh-sync-spin .8s linear infinite;flex-shrink:0;}
@keyframes dsh-sync-spin{to{transform:rotate(360deg);}}
.dsh-sync-loading{display:flex;align-items:center;justify-content:center;gap:8px;padding:30px;color:var(--dsw-alias-label-secondary);font-size:12px;}
.dsh-sync-native-dock{flex:none;flex-shrink:0;position:relative;z-index:2;width:calc(100% - var(--dsh-composer-side-clearance,16px) * 2);max-width:var(--dsh-composer-card-max-width,860px);margin:0 auto 2px;border:1px solid var(--dsw-alias-border-l2);border-radius:12px;background:var(--dsw-alias-bg-layer-1);color:var(--dsw-alias-label-primary);overflow:hidden;font-family:inherit;font-size:12px;box-sizing:border-box;}
.dsh-sync-native-dock *{box-sizing:border-box;}
.dsh-sync-dock-bar{display:flex;align-items:center;gap:8px;padding:7px 10px;min-height:36px;flex-wrap:wrap;}
.dsh-sync-dock-preview{flex:1;min-width:120px;color:var(--dsw-alias-label-secondary);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;font-size:11.5px;}
.dsh-sync-seg{display:inline-flex;border:1px solid var(--dsw-alias-border-l2);border-radius:7px;overflow:hidden;background:var(--dsw-alias-bg-base);flex-shrink:0;}
.dsh-sync-seg button{border:0;background:transparent;color:var(--dsw-alias-label-secondary);font-size:11px;padding:2px 8px;cursor:pointer;font-family:inherit;}
.dsh-sync-seg button.active{background:var(--dsw-alias-brand-primary);color:var(--dsw-alias-bg-base);font-weight:600;}
.dsh-sync-dock-frames{border-top:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-base);padding:9px 12px;max-height:240px;overflow:auto;display:flex;flex-direction:column;gap:6px;scrollbar-width:thin;}
.dsh-sync-dock-text{white-space:pre-wrap;word-break:break-word;line-height:1.55;font-size:12.5px;color:var(--dsw-alias-label-primary);}
.dsh-sync-hdr-badge{display:inline-flex;align-items:center;gap:5px;padding:3px 9px;border-radius:999px;border:1px solid color-mix(in srgb,var(--dsw-alias-brand-primary) 30%,var(--dsw-alias-border-l1));background:color-mix(in srgb,var(--dsw-alias-brand-primary) 10%,var(--dsw-alias-bg-base));color:var(--dsw-alias-label-primary);font-size:11.5px;cursor:pointer;white-space:nowrap;font-family:inherit;}
.dsh-sync-hdr-badge:hover{background:color-mix(in srgb,var(--dsw-alias-brand-primary) 16%,var(--dsw-alias-bg-base));}
[data-dsh-sync-badge]{flex-direction:row !important;align-items:center !important;gap:5px !important;}
[class*="workspaceLabel"][data-dsh-sync-badge],[role="menuitem"] [data-dsh-sync-badge],[role="menuitemradio"] [data-dsh-sync-badge],[role="option"] [data-dsh-sync-badge]{display:inline-flex !important;align-items:center !important;gap:5px !important;}
[data-dsh-sync-badge] > span{flex:0 1 auto;}
[data-dsh-sync-badge]::after{content:attr(data-dsh-sync-badge);display:inline-flex;align-items:center;flex:none;height:18px;padding:0 7px;border-radius:999px;font-size:10.5px;font-weight:500;line-height:18px;letter-spacing:.01em;box-sizing:border-box;white-space:nowrap;--_c:var(--dsw-alias-brand-primary,#2563eb);color:var(--_c);background-color:color-mix(in srgb,var(--_c) 10%,transparent);border:1px solid color-mix(in srgb,var(--_c) 26%,transparent);}
[data-dsh-sync-badge][data-dsh-sync-color="blue"]::after{--_c:#2563eb;}
[data-dsh-sync-badge][data-dsh-sync-color="teal"]::after{--_c:#0f766e;}
[data-dsh-sync-badge][data-dsh-sync-color="purple"]::after{--_c:#7c3aed;}
[data-dsh-sync-badge][data-dsh-sync-color="amber"]::after{--_c:#b45309;}
[data-dsh-sync-badge][data-dsh-sync-color="rose"]::after{--_c:#be123c;}
[data-dsh-sync-badge][data-dsh-sync-icon]::after{padding:0 7px 0 20px;background-repeat:no-repeat;background-position:5px center;background-size:12px 12px;}
[data-dsh-sync-badge][data-dsh-sync-icon="cloud"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%232563eb' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="cloud"][data-dsh-sync-color="teal"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%230f766e' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="cloud"][data-dsh-sync-color="purple"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%237c3aed' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="cloud"][data-dsh-sync-color="amber"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%23b45309' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="cloud"][data-dsh-sync-color="rose"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%23be123c' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="desktop"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%230f766e' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect width='20' height='14' x='2' y='3' rx='2'/%3E%3Cpath d='M8 21h8'/%3E%3Cpath d='M12 17v4'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="desktop"][data-dsh-sync-color="blue"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%232563eb' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect width='20' height='14' x='2' y='3' rx='2'/%3E%3Cpath d='M8 21h8'/%3E%3Cpath d='M12 17v4'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="desktop"][data-dsh-sync-color="purple"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%237c3aed' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect width='20' height='14' x='2' y='3' rx='2'/%3E%3Cpath d='M8 21h8'/%3E%3Cpath d='M12 17v4'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="desktop"][data-dsh-sync-color="amber"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%23b45309' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect width='20' height='14' x='2' y='3' rx='2'/%3E%3Cpath d='M8 21h8'/%3E%3Cpath d='M12 17v4'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-icon="desktop"][data-dsh-sync-color="rose"]::after{background-image:url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='12' height='12' viewBox='0 0 24 24' fill='none' stroke='%23be123c' stroke-width='2.1' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect width='20' height='14' x='2' y='3' rx='2'/%3E%3Cpath d='M8 21h8'/%3E%3Cpath d='M12 17v4'/%3E%3C/svg%3E");}
[data-dsh-sync-badge][data-dsh-sync-local="1"]::after{font-weight:600;background-color:color-mix(in srgb,var(--_c) 16%,transparent);border-color:color-mix(in srgb,var(--_c) 46%,transparent);}
.dsh-sync-input-wrap{display:flex;align-items:center;gap:4px;width:100%;}
.dsh-sync-input-wrap > .dsh-sync-input{flex:1;min-width:0;}
.dsh-sync-eye-btn{display:inline-flex;align-items:center;justify-content:center;width:30px;height:30px;flex-shrink:0;border:1px solid var(--dsw-alias-border-l2);border-radius:8px;background:var(--dsw-alias-bg-base);color:var(--dsw-alias-label-secondary);cursor:pointer;padding:0;}
.dsh-sync-eye-btn:hover{background:var(--dsw-alias-bg-layer-2);color:var(--dsw-alias-label-primary);}
.dsh-sync-eye-btn:disabled{opacity:.5;cursor:not-allowed;}
:has(> [data-dsh-sync-locked="1"]) > [class*="rowActions"] button[aria-haspopup="menu"]{display:none !important;}
.dsh-sync-settings-page{display:flex;flex-direction:column;gap:12px;width:100%;max-width:860px;font-size:12px;color:var(--dsw-alias-label-primary);box-sizing:border-box;}
.dsh-sync-panel .dsh-sync-settings-page{max-width:none;}
.dsh-sync-settings-page *{box-sizing:border-box;}
.dsh-sync-settings-scroll{flex:1;min-height:0;overflow:auto;padding-right:4px;scrollbar-width:thin;}
.dsh-sync-settings-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;}
.dsh-sync-id-row1{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;}
.dsh-sync-id-row2{display:grid;grid-template-columns:minmax(0,1.25fr) minmax(0,1fr);gap:12px;}
@media (max-width:720px){.dsh-sync-id-row1,.dsh-sync-id-row2{grid-template-columns:1fr;}}
.dsh-sync-sec-head{display:flex;align-items:center;justify-content:space-between;gap:8px;padding-bottom:8px;border-bottom:1px solid color-mix(in srgb,var(--dsw-alias-border-l1) 70%,transparent);}
.dsh-sync-sec-title{display:flex;align-items:center;gap:8px;font-weight:500;font-size:13.5px;color:var(--dsw-alias-label-primary);}
.dsh-sync-sec-num{display:inline-flex;align-items:center;justify-content:center;width:22px;height:20px;border-radius:6px;font-size:10.5px;font-weight:600;font-variant-numeric:tabular-nums;background:color-mix(in srgb,var(--dsw-alias-label-primary) 7%,transparent);color:var(--dsw-alias-label-secondary);}
.dsh-sync-dirty-pill{display:inline-flex;align-items:center;gap:5px;padding:2px 8px;border-radius:999px;font-size:10.5px;font-weight:500;background:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 14%,transparent);color:var(--dsw-alias-state-warn-primary);border:1px solid color-mix(in srgb,var(--dsw-alias-state-warn-primary) 30%,transparent);}
.dsh-sync-switch-list{display:flex;flex-direction:column;gap:6px;padding-top:2px;}
.dsh-sync-switch-row{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:9px 11px;border-radius:var(--dsw-radius-md,8px);background:var(--dsw-alias-bg-layer-2);border:1px solid var(--dsw-alias-border-l1);cursor:pointer;transition:border-color .12s ease,background .12s ease;}
.dsh-sync-switch-row:hover{border-color:var(--dsw-alias-border-l2);background:var(--dsw-alias-interactive-bg-hover);}
.dsh-sync-switch-meta{display:flex;flex-direction:column;gap:1px;min-width:0;flex:1;}
.dsh-sync-switch-label{font-size:12.5px;font-weight:500;color:var(--dsw-alias-label-primary);}
.dsh-sync-switch-desc{font-size:11px;color:var(--dsw-alias-label-secondary);}
.dsh-sync-switch{position:relative;display:inline-block;width:34px;height:19px;flex-shrink:0;}
.dsh-sync-switch input{opacity:0;width:0;height:0;position:absolute;}
.dsh-sync-switch-track{position:absolute;inset:0;border-radius:999px;background:color-mix(in srgb,var(--dsw-alias-label-secondary) 28%,transparent);transition:background .16s ease;}
.dsh-sync-switch-track::after{content:'';position:absolute;top:2px;left:2px;width:15px;height:15px;border-radius:50%;background:#fff;box-shadow:0 1px 3px rgba(0,0,0,.22);transition:transform .16s cubic-bezier(.2,.8,.2,1);}
.dsh-sync-switch input:checked + .dsh-sync-switch-track{background:var(--dsw-alias-label-primary);}
.dsh-sync-switch input:checked + .dsh-sync-switch-track::after{transform:translateX(15px);}
.dsh-sync-sticky-save{position:sticky;bottom:8px;z-index:20;margin-top:4px;padding:10px 14px;border-radius:var(--dsw-radius-md,10px);display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;background:color-mix(in srgb,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)) 92%,transparent);backdrop-filter:blur(10px);border:1px solid color-mix(in srgb,var(--dsw-alias-state-warn-primary) 42%,var(--dsw-alias-border-l2));box-shadow:0 8px 24px rgba(0,0,0,.14);}
.dsh-sync-diag{padding:8px 11px;border-radius:var(--dsw-radius-md,8px);font-size:11.5px;display:flex;align-items:center;gap:8px;border:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-layer-2);}
.dsh-sync-diag.ok{border-color:color-mix(in srgb,var(--dsw-alias-state-success-primary) 40%,transparent);background:color-mix(in srgb,var(--dsw-alias-state-success-primary) 8%,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)));}
.dsh-sync-diag.err{border-color:color-mix(in srgb,var(--dsw-alias-state-error-primary) 40%,transparent);background:color-mix(in srgb,var(--dsw-alias-state-error-primary) 8%,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)));}
.dsh-sync-https-tip{padding:8px 11px;border-radius:var(--dsw-radius-md,8px);font-size:11.5px;display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;border:1px solid color-mix(in srgb,var(--dsw-alias-state-warn-primary) 34%,transparent);background:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 8%,var(--dsw-alias-bg-layer-3,var(--dsw-alias-bg-base)));color:var(--dsw-alias-label-primary);}
.dsh-sync-check{display:flex;align-items:center;gap:8px;font-size:12px;color:var(--dsw-alias-label-primary);cursor:pointer;user-select:none;}
.dsh-sync-check input{width:14px;height:14px;margin:0;}
.dsh-sync-node-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:10px;}
.dsh-sync-node-card{border:1px solid var(--dsw-alias-border-l1);border-radius:var(--dsw-radius-md,10px);background:var(--dsw-alias-bg-layer-2);padding:11px 13px;display:flex;flex-direction:column;gap:7px;transition:border-color .12s ease;}
.dsh-sync-node-card:hover{border-color:var(--dsw-alias-border-l2);}
.dsh-sync-node-top{display:flex;align-items:center;gap:6px;flex-wrap:wrap;}
.dsh-sync-node-name{font-size:12.5px;font-weight:600;flex:1;min-width:0;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.dsh-sync-node-meta{font-size:11px;color:var(--dsw-alias-label-secondary);display:flex;flex-wrap:wrap;gap:6px;align-items:center;}
.dsh-sync-badge.err{background:color-mix(in srgb,var(--dsw-alias-state-error-primary) 12%,var(--dsw-alias-bg-base));border-color:color-mix(in srgb,var(--dsw-alias-state-error-primary) 34%,var(--dsw-alias-border-l1));color:var(--dsw-alias-state-error-primary);}
.dsh-sync-token-box{border:1px solid color-mix(in srgb,var(--dsw-alias-state-warn-primary) 45%,var(--dsw-alias-border-l1));background:color-mix(in srgb,var(--dsw-alias-state-warn-primary) 10%,var(--dsw-alias-bg-base));border-radius:10px;padding:9px 11px;display:flex;flex-direction:column;gap:6px;font-size:11.5px;}
.dsh-sync-token-code{font-family:ui-monospace,SFMono-Regular,Consolas,monospace;font-size:11px;background:var(--dsw-alias-bg-base);border:1px solid var(--dsw-alias-border-l2);border-radius:6px;padding:5px 8px;word-break:break-all;user-select:all;}
.dsh-sync-folder-row{display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:6px 0;border-bottom:1px solid var(--dsw-alias-border-l1);}
.dsh-sync-folder-row:last-child{border-bottom:0;}
.dsh-sync-swatch{display:inline-block;width:9px;height:9px;border-radius:50%;flex-shrink:0;}
.dsh-sync-color-pill{display:inline-flex;align-items:center;gap:4px;height:18px;padding:0 7px;border-radius:999px;font-size:10.5px;font-weight:500;border:1px solid color-mix(in srgb,var(--_c,#2563eb) 30%,transparent);background:color-mix(in srgb,var(--_c,#2563eb) 10%,transparent);color:var(--_c,#2563eb);white-space:nowrap;}
.dsh-sync-prompt-card{border-bottom:1px solid var(--dsw-alias-border-l1);background:var(--dsw-alias-bg-base);padding:12px 14px;display:flex;flex-direction:column;gap:10px;}
.dsh-sync-prompt-head{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;}
.dsh-sync-prompt-meta{font-size:11px;color:var(--dsw-alias-label-secondary);display:flex;align-items:center;gap:6px;flex-wrap:wrap;}
.dsh-sync-prompt-title{font-size:13.5px;font-weight:650;color:var(--dsw-alias-label-primary);line-height:1.45;}
.dsh-sync-prompt-detail{border:1px solid var(--dsw-alias-border-l1);border-radius:8px;background:var(--dsw-alias-bg-layer-1);padding:8px 10px;font-size:11.5px;line-height:1.55;max-height:160px;overflow:auto;white-space:pre-wrap;word-break:break-word;color:var(--dsw-alias-label-secondary);}
.dsh-sync-prompt-options{display:flex;flex-direction:column;gap:6px;}
.dsh-sync-prompt-opt{width:100%;text-align:left;border:1px solid var(--dsw-alias-border-l1);border-radius:9px;background:var(--dsw-alias-bg-base);padding:8px 10px;cursor:pointer;display:flex;align-items:flex-start;gap:8px;font-family:inherit;color:var(--dsw-alias-label-primary);transition:background .12s,border-color .12s;}
.dsh-sync-prompt-opt:hover{background:var(--dsw-alias-bg-layer-1);border-color:var(--dsw-alias-border-l2);}
.dsh-sync-prompt-opt.selected{background:color-mix(in srgb,var(--dsw-alias-brand-primary) 9%,var(--dsw-alias-bg-base));border-color:color-mix(in srgb,var(--dsw-alias-brand-primary) 55%,var(--dsw-alias-border-l1));}
.dsh-sync-prompt-idx{display:inline-flex;align-items:center;justify-content:center;width:19px;height:19px;border-radius:5px;background:var(--dsw-alias-bg-layer-2);color:var(--dsw-alias-label-secondary);font-size:11px;font-weight:600;flex-shrink:0;margin-top:1px;}
.dsh-sync-prompt-opt.selected .dsh-sync-prompt-idx{background:var(--dsw-alias-brand-primary);color:#fff;}
.dsh-sync-prompt-opt-body{display:flex;flex-direction:column;gap:2px;min-width:0;flex:1;}
.dsh-sync-prompt-opt-label{font-size:12.5px;font-weight:550;line-height:1.35;}
.dsh-sync-prompt-opt-desc{font-size:11px;color:var(--dsw-alias-label-secondary);line-height:1.4;}
.dsh-sync-prompt-foot{display:flex;align-items:center;justify-content:space-between;gap:8px;flex-wrap:wrap;}
.dsh-sync-prompt-pager{display:inline-flex;align-items:center;gap:6px;font-size:11.5px;color:var(--dsw-alias-label-secondary);}
.dsh-sync-prompt-actions{display:flex;align-items:center;gap:6px;flex-wrap:wrap;}
.dsh-sync-prompt-err{font-size:11px;color:var(--dsw-alias-state-error-primary);}
@media (max-width:767px){
  .dsh-sync-overlay{padding:0;}
  .dsh-sync-panel{grid-template-columns:minmax(0,1fr) auto;grid-template-rows:auto auto minmax(0,1fr) auto;grid-template-areas:'title header' 'nav nav' 'options options' 'footer footer';width:100%;height:100vh;height:100dvh;max-height:100dvh;border-radius:0;}
  .dsh-sync-nav-title{padding:14px 0 6px 16px;flex-shrink:0;}
  .dsh-sync-header{height:auto;padding:12px 12px 6px 8px;border-bottom:0;}
  .dsh-sync-header-title{display:none;}
  .dsh-sync-nav{padding:0 0 6px;border-bottom:1px solid var(--dsw-alias-border-l1);gap:0;}
  .dsh-sync-nav-list{flex-direction:row;gap:4px;padding:6px 12px;overflow-x:auto;overflow-y:hidden;scrollbar-width:none;-webkit-overflow-scrolling:touch;}
  .dsh-sync-nav-list::-webkit-scrollbar{display:none;}
  .dsh-sync-nav-cell{flex:0 0 auto;width:auto;height:34px;padding:0 12px;font-size:13px;}
  .dsh-sync-nav-footer{display:none;}
  .dsh-sync-mobile-footer{display:flex;}
  .dsh-sync-resources{padding:10px 14px 12px;}
  .dsh-sync-resource-toolbar .dsh-sync-input{width:100% !important;}
  .dsh-sync-banner{margin:8px 14px 0;}
  .dsh-sync-resource-split{flex-direction:column;}
  .dsh-sync-resource-split:not(.has-preview) .dsh-sync-resource-preview{display:none;}
  .dsh-sync-resource-split:not(.has-preview) .dsh-sync-resource-list{flex:1;width:100%;max-height:none;}
  .dsh-sync-resource-split.has-preview .dsh-sync-resource-list{display:none;}
  .dsh-sync-resource-split.has-preview .dsh-sync-resource-preview{flex:1;min-height:0;width:100%;}
  .dsh-sync-mobile-back{display:inline-flex;margin-bottom:8px;}
}
@media (max-width:640px){
  .dsh-sync-hdr-badge{font-size:10.5px;padding:2px 7px;max-width:128px;overflow:hidden;text-overflow:ellipsis;}
  .dsh-sync-dock-bar{gap:5px;padding:6px 8px;}
  .dsh-sync-dock-preview{min-width:90px;font-size:11px;}
  .dsh-sync-badge{font-size:9.5px;padding:1px 5px;}
}
.dsh-sync-sched-mark {
  display: inline-flex; align-items: center; justify-content: center;
  width: 14px; height: 14px; color: var(--dsw-alias-label-secondary, #6b7280);
  opacity: .85; cursor: default;
}
.dsh-sync-sched-hover {
  display: flex; flex-direction: column; gap: 4px; margin: 4px 0;
  padding: 4px 0; border-top: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.16));
}
.dsh-sync-sched-hover-row {
  display: flex; align-items: flex-start; gap: 6px; font-size: 11.5px; line-height: 1.35;
  color: var(--dsw-alias-label-primary, #1f2328);
}
.dsh-sync-sched-hover-meta { color: var(--dsw-alias-label-secondary, #6b7280); font-size: 11px; }
.dsh-sync-sched-hdr-wrap { position: relative; display: inline-flex; align-items: center; }
.dsh-sync-sched-hdr-btn {
  display: inline-flex; align-items: center; gap: 4px; height: 26px; padding: 0 7px;
  border-radius: 7px; border: 1px solid transparent; background: transparent;
  color: var(--dsw-alias-label-secondary, #6b7280); cursor: pointer; font-size: 11.5px;
}
.dsh-sync-sched-hdr-btn:hover { background: var(--dsw-alias-interactive-bg-hover, rgba(127,127,127,.12)); color: var(--dsw-alias-label-primary, #1f2328); }
.dsh-sync-sched-pop {
  position: absolute; top: calc(100% + 6px); right: 0; z-index: 9999; width: 290px;
  max-width: calc(100vw - 24px); padding: 10px; border-radius: 11px;
  background: var(--dsw-alias-bg-layer-2, #ffffff);
  border: 1px solid var(--dsw-alias-border-l3, rgba(127,127,127,.24));
  box-shadow: 0 10px 30px rgba(0,0,0,.16);
  display: flex; flex-direction: column; gap: 8px;
}
.dsh-sync-sched-pop-item {
  padding: 7px 8px; border-radius: 8px;
  border: 1px solid var(--dsw-alias-border-l2, rgba(127,127,127,.18));
  background: var(--dsw-alias-bg-layer-1, rgba(127,127,127,.04));
  display: flex; flex-direction: column; gap: 4px;
}
.dsh-sync-prefs-card {
  display: flex; align-items: center; justify-content: space-between; gap: 10px;
  padding: 10px 12px; border-radius: var(--dsw-radius-md, 10px);
  border: 1px solid var(--dsw-alias-border-l1);
  background: var(--dsw-alias-bg-layer-3, var(--dsw-alias-bg-base));
  font-size: 12px; flex-wrap: wrap;
}
.dsh-sync-prefs-card.clickable { cursor: pointer; transition: background .12s ease, border-color .12s ease; }
.dsh-sync-prefs-card.clickable:hover { background: var(--dsw-alias-interactive-bg-hover); }
.dsh-sync-prefs-card.active { border-color: color-mix(in srgb, var(--dsw-alias-label-primary) 28%, var(--dsw-alias-border-l1)); background: var(--dsw-specific-sidebar-nav-item-active); }
.dsh-sync-prefs-card-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; flex-shrink: 0; }
.dsh-sync-prefs-card-info { display: flex; flex-direction: column; gap: 2px; min-width: 0; flex: 1; }
.dsh-sync-prefs-card-title { font-weight: 600; display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
.dsh-sync-prefs-card-meta { color: var(--dsw-alias-label-secondary, #6b7280); font-size: 11px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }

.dsh-sync-sr-only {
  position: absolute;
  width: 1px;
  height: 1px;
  padding: 0;
  margin: -1px;
  overflow: hidden;
  clip: rect(0, 0, 0, 0);
  white-space: nowrap;
  border: 0;
}
.dsh-sync-turn-proc {
  box-sizing: border-box;
  display: flex;
  align-items: center;
  gap: 8px;
  width: 100%;
  min-width: 0;
  min-height: calc(33px + var(--dsh-content-font-delta, 0px));
  padding: 0 0 8px;
  border: none;
  border-bottom: 0.5px solid var(--dsw-alias-border-l2);
  background: none;
  color: var(--dsw-alias-label-tertiary);
  font: inherit;
  font-size: var(--dsh-content-font-size, 14px);
  cursor: pointer;
  text-align: left;
  -webkit-user-select: none;
  user-select: none;
  transition: color 100ms ease;
}
.dsh-sync-turn-proc:disabled { cursor: default; }
@media (hover: hover) {
  .dsh-sync-turn-proc:hover:not(:disabled) {
    color: var(--dsw-alias-label-secondary);
  }
  .dsh-sync-turn-proc:hover:not(:disabled) .dsh-sync-turn-model-pill {
    border-color: color-mix(in srgb, var(--dsw-alias-brand-primary, #4d6bfe) 38%, var(--dsw-alias-border-l1, rgba(0, 0, 0, 0.22)));
    background: color-mix(in srgb, var(--dsw-alias-brand-primary, #4d6bfe) 13%, var(--dsw-alias-bg-surface-secondary, rgba(15, 23, 42, 0.08)));
  }
  .dsh-sync-turn-proc:hover:not(:disabled) .dsh-sync-turn-model-pill.is-error {
    border-color: color-mix(in srgb, #dc2626 48%, transparent);
    background: color-mix(in srgb, #dc2626 14%, transparent);
  }
  .dsh-sync-turn-proc:hover:not(:disabled) .dsh-sync-turn-model-pill.is-stopped {
    border-color: color-mix(in srgb, #d97706 48%, transparent);
    background: color-mix(in srgb, #d97706 14%, transparent);
  }
}
.dsh-sync-turn-proc-left {
  display: inline-flex;
  align-items: center;
  min-width: 0;
  flex: 0 0 auto;
}
.dsh-sync-turn-proc-label {
  min-width: 0;
  overflow: hidden;
  font-size: inherit;
  line-height: calc(24px + var(--dsh-content-font-delta, 0px));
  text-overflow: ellipsis;
  white-space: nowrap;
}
.dsh-sync-turn-proc-num {
  font-family: var(--ds-font-family-code);
  font-variant-numeric: tabular-nums;
}
.dsh-sync-turn-proc-chev {
  flex: none;
  width: 14px;
  height: 14px;
  margin-left: 4px;
  color: inherit;
  transition: transform 100ms ease;
}
.dsh-sync-turn-proc[data-open] .dsh-sync-turn-proc-chev { transform: rotate(180deg); }
.dsh-sync-turn-model-pill {
  margin-left: 2px;
  flex: 0 1 auto;
  min-width: 0;
  max-width: min(400px, 68%);
  height: 23px;
  padding: 0 9px 0 7px;
  border-radius: 999px;
  border: 1px solid color-mix(in srgb, var(--dsw-alias-brand-primary, #4d6bfe) 26%, var(--dsw-alias-border-l1, rgba(0, 0, 0, 0.16)));
  background: color-mix(in srgb, var(--dsw-alias-brand-primary, #4d6bfe) 9%, var(--dsw-alias-bg-surface-secondary, rgba(15, 23, 42, 0.06)));
  color: var(--dsw-alias-label-primary, #1f2329);
  font-size: 12px;
  line-height: 1;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.06);
  transition: border-color 120ms ease, background 120ms ease, box-shadow 120ms ease;
}
.dsh-sync-turn-model-icon {
  flex: none;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: var(--dsw-alias-brand-primary, #4d6bfe);
}
.dsh-sync-turn-model-pill.is-error {
  border-color: color-mix(in srgb, #dc2626 38%, transparent);
  background: color-mix(in srgb, #dc2626 11%, transparent);
  color: color-mix(in srgb, #b91c1c 65%, var(--dsw-alias-label-primary, #1f2329));
}
.dsh-sync-turn-model-pill.is-error .dsh-sync-turn-model-icon { color: #dc2626; }
.dsh-sync-turn-model-pill.is-stopped {
  border-color: color-mix(in srgb, #d97706 38%, transparent);
  background: color-mix(in srgb, #d97706 11%, transparent);
  color: color-mix(in srgb, #b45309 65%, var(--dsw-alias-label-primary, #1f2329));
}
.dsh-sync-turn-model-pill.is-stopped .dsh-sync-turn-model-icon { color: #d97706; }
.dsh-sync-turn-model-name {
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-weight: 600;
  letter-spacing: -0.005em;
}
.dsh-sync-turn-model-effort {
  flex: none;
  padding-left: 6px;
  margin-left: 1px;
  border-left: 1px solid color-mix(in srgb, currentColor 22%, transparent);
  font-size: 11px;
  font-weight: 600;
  font-family: var(--ds-font-family-code);
  color: var(--dsw-alias-label-secondary, #4e5969);
  opacity: 0.95;
}
@media (max-width: 640px) {
  .dsh-sync-turn-model-pill { max-width: 60%; font-size: 11px; height: 21px; padding: 0 7px 0 6px; }
}
@media (prefers-reduced-motion: reduce) {
  .dsh-sync-turn-proc,
  .dsh-sync-turn-proc-chev,
  .dsh-sync-turn-model-pill { transition: none; }
}
`;

    const STYLE_TAG_ID = 'dsh-sync-center-style';
    function ensureStyle() {
      if (typeof document === 'undefined' || !document.head) return;
      let tag = document.getElementById(STYLE_TAG_ID);
      if (!tag) {
        tag = document.createElement('style');
        tag.id = STYLE_TAG_ID;
        document.head.appendChild(tag);
      }
      if (tag.textContent !== CSS) tag.textContent = CSS;
    }
    function removeStyle() {
      if (typeof document === 'undefined') return;
      const tag = document.getElementById(STYLE_TAG_ID);
      if (tag && tag.parentNode) tag.parentNode.removeChild(tag);
    }

    const ICON_SVG = (size) => h('svg', { xmlns: 'http://www.w3.org/2000/svg', width: size || 18, height: size || 18, viewBox: '0 0 36 36', 'aria-hidden': true, style: { display: 'block', flexShrink: 0 } },
      h('rect', { x: 5, y: 7.5, width: 11, height: 8, rx: 2.5, fill: 'var(--dsw-alias-brand-primary, #2f7fd8)' }),
      h('rect', { x: 20, y: 20.5, width: 11, height: 8, rx: 2.5, fill: 'var(--dsw-alias-state-success-primary, #1f9e9a)' }),
      h('path', { d: 'M8 22.5c0 3.1 2.5 5.5 5.5 5.5H21', fill: 'none', stroke: 'var(--dsw-alias-brand-primary, #2f7fd8)', strokeWidth: 2, strokeLinecap: 'round' }),
      h('path', { d: 'M17.5 25.5 21 28l-3.5 2.5', fill: 'none', stroke: 'var(--dsw-alias-brand-primary, #2f7fd8)', strokeWidth: 2, strokeLinecap: 'round', strokeLinejoin: 'round' }),
      h('path', { d: 'M28 13.5c0-3.1-2.5-5.5-5.5-5.5H15', fill: 'none', stroke: 'var(--dsw-alias-state-success-primary, #1f9e9a)', strokeWidth: 2, strokeLinecap: 'round' }),
      h('path', { d: 'M18.5 10.5 15 8l3.5-2.5', fill: 'none', stroke: 'var(--dsw-alias-state-success-primary, #1f9e9a)', strokeWidth: 2, strokeLinecap: 'round', strokeLinejoin: 'round' })
    );

    async function api(path, options) {
      const opts = options || {};
      const headers = Object.assign({}, opts.headers || {});
      if (opts.body) headers['content-type'] = 'application/json';
      const res = await fetch(API_BASE + path, Object.assign({ credentials: 'same-origin', cache: 'no-store' }, opts, { headers }));
      const text = await res.text();
      let data;
      try { data = text ? JSON.parse(text) : {}; } catch (_) { data = { ok: false, error: text ? text.slice(0, 300) : '空响应' }; }
      if (!res.ok || data.ok === false) throw new Error(data.error || ('HTTP ' + res.status));
      return data;
    }

    function sleep(ms) { return new Promise((resolve) => setTimeout(resolve, ms)); }
    function formatTime(ms) {
      if (!ms) return '';
      const date = new Date(ms);
      const diff = Date.now() - date.getTime();
      if (diff >= 0 && diff < 60000) return '刚刚';
      if (diff >= 0 && diff < 3600000) return Math.floor(diff / 60000) + ' 分钟前';
      if (diff >= 0 && diff < 86400000) return Math.floor(diff / 3600000) + ' 小时前';
      const nowDate = new Date();
      const sameYear = date.getFullYear() === nowDate.getFullYear();
      return (sameYear ? '' : (date.getFullYear() + '-')) + String(date.getMonth() + 1).padStart(2, '0') + '-' + String(date.getDate()).padStart(2, '0') + ' ' + String(date.getHours()).padStart(2, '0') + ':' + String(date.getMinutes()).padStart(2, '0');
    }
    function formatClock(ms) {
      if (!ms) return '';
      const d = new Date(ms);
      return String(d.getHours()).padStart(2, '0') + ':' + String(d.getMinutes()).padStart(2, '0');
    }
    function formatBytes(n) {
      const value = Number(n || 0);
      if (value < 1024) return value + ' B';
      if (value < 1024 * 1024) return (value / 1024).toFixed(1) + ' KB';
      return (value / 1024 / 1024).toFixed(2) + ' MB';
    }
    function statusLabel(status) {
      switch (status) {
        case 'connected': return '已连接';
        case 'connecting': return '握手中';
        case 'reconnecting': return '重连中';
        case 'token-missing': return '缺少 Token';
        case 'starting': return '启动中';
        default: return status || '未连接';
      }
    }
    function statusTone(status, online) {
      if (online || status === 'connected') return 'ok';
      if (status === 'connecting' || status === 'reconnecting' || status === 'starting') return 'warn';
      return 'err';
    }
    function platformText(platforms) {
      if (!Array.isArray(platforms) || platforms.length === 0 || platforms.includes('*')) return '通用';
      return platforms.map((p) => p === 'win32' ? 'Windows' : p === 'linux' ? 'Linux' : p === 'darwin' ? 'macOS' : p).join(' / ');
    }
    function applyStreamClient(prev, frame) {
      if (!frame || typeof frame !== 'object') return prev;
      let state = prev;
      if (frame.type === 'start' || !state || (frame.attemptId && state.attemptId && String(frame.attemptId) !== state.attemptId)) {
        state = { attemptId: String(frame.attemptId || ''), revision: Number(frame.revision || 0), turn: Number(frame.turn || 0), step: Number(frame.step || 0), blocks: {}, active: true, startedAt: Date.now(), finished: false, abandoned: false };
      } else {
        state = Object.assign({}, state, { blocks: Object.assign({}, state.blocks || {}) });
      }
      if (frame.revision !== undefined) state.revision = Number(frame.revision);
      if (frame.type === 'chunk' && frame.chunk && typeof frame.chunk === 'object') {
        const chunk = frame.chunk;
        const idx = String(Number(chunk.index || 0));
        let block = state.blocks[idx];
        if (chunk.type === 'block-start') {
          if (!block) state.blocks[idx] = chunk.blockType === 'tool-call' ? { type: 'tool-call', index: Number(idx), id: '', name: '', arguments: '' } : { type: chunk.blockType || 'text', index: Number(idx), text: '' };
        } else if (chunk.type === 'text-delta') {
          if (!block) block = state.blocks[idx] = { type: 'text', index: Number(idx), text: '' };
          block = Object.assign({}, block, { type: 'text', text: (block.text || '') + (chunk.text || '') });
          state.blocks[idx] = block;
        } else if (chunk.type === 'reasoning-delta') {
          if (!block) block = state.blocks[idx] = { type: 'reasoning', index: Number(idx), text: '' };
          block = Object.assign({}, block, { type: 'reasoning', text: (block.text || '') + (chunk.text || '') });
          state.blocks[idx] = block;
        } else if (chunk.type === 'tool-call-delta') {
          if (!block) block = state.blocks[idx] = { type: 'tool-call', index: Number(idx), id: '', name: '', arguments: '' };
          block = Object.assign({}, block, { type: 'tool-call', id: chunk.id !== undefined ? String(chunk.id) : (block.id || ''), name: chunk.name !== undefined ? String(chunk.name) : (block.name || ''), arguments: (block.arguments || '') + (chunk.argumentsDelta || '') });
          state.blocks[idx] = block;
        } else if (chunk.type === 'block-end' && chunk.block && typeof chunk.block === 'object') {
          state.blocks[idx] = Object.assign({}, chunk.block, { index: Number(idx) });
        } else if (chunk.type === 'finish') {
          state.finished = true;
        }
      } else if (frame.type === 'end') {
        state.active = false;
        state.finished = true;
        if (frame.outcome && frame.outcome.kind === 'abandoned') state.abandoned = true;
      }
      return state;
    }
    function streamBlocks(stream) {
      if (!stream || !stream.blocks) return [];
      return Object.values(stream.blocks).sort((a, b) => Number(a.index || 0) - Number(b.index || 0));
    }
    function BlockView(props) {
      const block = props.block;
      if (!block) return null;
      if (block.type === 'reasoning') return h('details', { className: 'dsh-sync-reasoning' }, h('summary', null, '思考过程'), h('div', null, block.text || ''));
      if (block.type === 'tool-call') {
        const args = String(block.arguments || '');
        return h('span', { className: 'dsh-sync-toolcall', title: args.slice(0, 500) }, '工具 · ' + (block.name || '调用中') + (args ? ' ' + args.replace(/\s+/g, ' ').slice(0, 70) : ''));
      }
      if (block.type === 'text') return h('div', null, block.text || '');
      return null;
    }

    function isNodeOnline(snap, nodeId) {
      if (!snap || !snap.status) return false;
      const localId = snap.local && snap.local.instanceId;
      if (nodeId && localId && nodeId === localId) return true;
      const nodes = Array.isArray(snap.status.nodes) ? snap.status.nodes : (Array.isArray(snap.nodes) ? snap.nodes : null);
      if (nodes && nodeId) {
        const hit = nodes.find((n) => n && n.instanceId === nodeId);
        if (hit && typeof hit.online === 'boolean') return hit.online;
      }
      return Boolean(snap.status.online);
    }

    const BADGE_COLORS = [
      { id: 'blue', label: '蓝', hex: '#2563eb' },
      { id: 'teal', label: '青', hex: '#0f766e' },
      { id: 'purple', label: '紫', hex: '#7c3aed' },
      { id: 'amber', label: '琥珀', hex: '#b45309' },
      { id: 'rose', label: '玫红', hex: '#be123c' },
    ];
    function badgeHex(color) {
      const hit = BADGE_COLORS.find((c) => c.id === color);
      return hit ? hit.hex : '#2563eb';
    }
    function NODE_ICON_SVG(kind, size) {
      const sz = size || 12;
      if (kind === 'cloud') {
        return h('svg', { width: sz, height: sz, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 2.1, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true, style: { flexShrink: 0 } },
          h('path', { d: 'M17.5 19H9a7 7 0 1 1 6.71-9h1.79a4.5 4.5 0 1 1 0 9Z' })
        );
      }
      return h('svg', { width: sz, height: sz, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 2.1, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true, style: { flexShrink: 0 } },
        h('rect', { width: 20, height: 14, x: 2, y: 3, rx: 2 }),
        h('path', { d: 'M8 21h8' }),
        h('path', { d: 'M12 17v4' })
      );
    }
    function EYE_ICON_SVG(open) {
      if (open) {
        return h('svg', { width: 14, height: 14, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 2, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true },
          h('path', { d: 'M17.94 17.94A10.07 10.07 0 0 1 12 20c-7 0-11-8-11-8a18.45 18.45 0 0 1 5.06-5.94' }),
          h('path', { d: 'M9.9 4.24A9.12 9.12 0 0 1 12 4c7 0 11 8 11 8a18.5 18.5 0 0 1-2.16 3.19' }),
          h('path', { d: 'M14.12 14.12a3 3 0 1 1-4.24-4.24' }),
          h('line', { x1: 1, y1: 1, x2: 23, y2: 23 })
        );
      }
      return h('svg', { width: 14, height: 14, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 2, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true },
        h('path', { d: 'M1 12s4-8 11-8 11 8 11 8-4 8-11 8-11-8-11-8z' }),
        h('circle', { cx: 12, cy: 12, r: 3 })
      );
    }
    function CLOSE_ICON_SVG() {
      return h('svg', { width: 16, height: 16, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 1.9, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true },
        h('path', { d: 'M18 6 6 18' }),
        h('path', { d: 'm6 6 12 12' })
      );
    }
    function NAV_ICON_SVG(id) {
      const p = { width: 16, height: 16, viewBox: '0 0 24 24', fill: 'none', stroke: 'currentColor', strokeWidth: 1.75, strokeLinecap: 'round', strokeLinejoin: 'round', 'aria-hidden': true };
      if (id === 'memory') return h('svg', p, h('path', { d: 'M4 19.5v-15A2.5 2.5 0 0 1 6.5 2H20v20H6.5a2.5 2.5 0 0 1 0-5H20' }), h('path', { d: 'M8 7h8' }), h('path', { d: 'M8 11h6' }));
      if (id === 'skills') return h('svg', p, h('path', { d: 'm12 3-1.9 5.8a2 2 0 0 1-1.3 1.3L3 12l5.8 1.9a2 2 0 0 1 1.3 1.3L12 21l1.9-5.8a2 2 0 0 1 1.3-1.3L21 12l-5.8-1.9a2 2 0 0 1-1.3-1.3Z' }));
      if (id === 'schedules') return h('svg', p, h('circle', { cx: 12, cy: 12, r: 9 }), h('path', { d: 'M12 7v5l3 2' }));
      if (id === 'plugins') return h('svg', p, h('path', { d: 'M19.4 13a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1Z' }), h('circle', { cx: 12, cy: 12, r: 2.5 }));
      if (id === 'models') return h('svg', p, h('rect', { x: 4, y: 4, width: 16, height: 16, rx: 3 }), h('rect', { x: 9, y: 9, width: 6, height: 6, rx: 1 }), h('path', { d: 'M9 1v3M15 1v3M9 20v3M15 20v3M1 9h3M1 15h3M20 9h3M20 15h3' }));
      return h('svg', p, h('circle', { cx: 12, cy: 5, r: 2.5 }), h('circle', { cx: 5, cy: 18, r: 2.5 }), h('circle', { cx: 19, cy: 18, r: 2.5 }), h('path', { d: 'M12 7.5v4.5M12 12l-5.2 4.2M12 12l5.2 4.2' }));
    }
    async function copyText(text) {
      if (!text) return false;
      try {
        if (navigator && navigator.clipboard && navigator.clipboard.writeText) {
          await navigator.clipboard.writeText(text);
          return true;
        }
      } catch (_) { /* fallback below */ }
      try {
        const ta = document.createElement('textarea');
        ta.value = text;
        ta.style.position = 'fixed';
        ta.style.opacity = '0';
        document.body.appendChild(ta);
        ta.select();
        const ok = document.execCommand('copy');
        document.body.removeChild(ta);
        return ok;
      } catch (_) { return false; }
    }

    function SyncSettingsForm(props) {
      const compact = Boolean(props && props.compact);
      const onNotify = props && typeof props.onNotify === 'function' ? props.onNotify : null;
      const onSaved = props && typeof props.onSaved === 'function' ? props.onSaved : null;
      const [form, setForm] = useState(null);
      const [savedForm, setSavedForm] = useState(null);
      const roleDraftsRef = useRef({});
      const [tokenInput, setTokenInput] = useState('');
      const [tokenEdited, setTokenEdited] = useState(false);
      const [showToken, setShowToken] = useState(false);
      const [revealedToken, setRevealedToken] = useState('');
      const [revealingToken, setRevealingToken] = useState(false);
      const [generatedToken, setGeneratedToken] = useState('');
      const [nodes, setNodes] = useState([]);
      const [localPluginVer, setLocalPluginVer] = useState('');
      const [diag, setDiag] = useState(null);
      const [testing, setTesting] = useState(false);
      const [folders, setFolders] = useState([]);
      const [renameDrafts, setRenameDrafts] = useState({});
      const [loading, setLoading] = useState(true);
      const [saving, setSaving] = useState('');
      const [msg, setMsg] = useState(null);

      const report = useCallback((text, tone) => {
        setMsg({ text, tone: tone || 'info' });
        if (onNotify) onNotify(text, tone || 'info');
      }, [onNotify]);

      const loadAll = useCallback(async () => {
        setLoading(true);
        try {
          const [cfg, st] = await Promise.all([
            api('/action', { method: 'POST', body: JSON.stringify({ action: 'get_config' }) }),
            api('/state').catch(() => null),
          ]);
          const tun = cfg.tunnel || {};
          const nextForm = {
            role: cfg.role === 'hub' ? 'hub' : 'node',
            instanceId: cfg.instanceId || '',
            nodeName: cfg.badgeLabel || cfg.displayName || cfg.instanceId || '',
            badgeColor: cfg.badgeColor || (cfg.role === 'hub' ? 'blue' : 'teal'),
            connectionMode: cfg.connectionMode === 'ssh-tunnel' ? 'ssh-tunnel' : 'direct',
            hubOrigin: cfg.hubOrigin || '',
            publicHubUrl: cfg.publicHubUrl || '',
            lockWorkspaceFolders: Boolean(cfg.lockWorkspaceFolders),
            syncGlobalInstructions: cfg.syncGlobalInstructions !== false,
            syncGlobalModelPrefs: cfg.syncGlobalModelPrefs !== false,
            tokenRef: cfg.tokenRef || 'DSH_SYNC_TOKEN',
            tokenConfigured: Boolean(cfg.tokenConfigured),
            tunnelHost: tun.host || '',
            localForwardPort: Number(tun.localForwardPort || 13080),
            remoteTargetPort: Number(tun.remoteTargetPort || 3080),
            remoteReversePort: Number(tun.remoteReversePort || 13081),
          };
          roleDraftsRef.current = {};
          roleDraftsRef.current[nextForm.role] = {
            nodeName: nextForm.nodeName,
            badgeColor: nextForm.badgeColor,
            connectionMode: nextForm.connectionMode,
            hubOrigin: nextForm.hubOrigin,
            publicHubUrl: nextForm.publicHubUrl,
          };
          setForm(nextForm);
          setSavedForm(nextForm);
          setLocalPluginVer((st && st.status && st.status.pluginVersion) || '');
          setNodes(Array.isArray(cfg.nodes) ? cfg.nodes : (st && Array.isArray(st.nodes) ? st.nodes : []));
          const allFolders = st && Array.isArray(st.folders) ? st.folders : [];
          const localId = (st && st.local && st.local.instanceId) || cfg.instanceId || '';
          const localList = allFolders.filter((f) => f && f.hostId === localId && f.workspaceId);
          setFolders(localList);
          setRenameDrafts((prev) => {
            const next = Object.assign({}, prev);
            for (const f of localList) {
              if (next[f.key] === undefined) next[f.key] = f.title || '';
            }
            return next;
          });
        } catch (err) {
          report('读取同步配置失败：' + (err.message || String(err)), 'error');
        } finally {
          setLoading(false);
        }
      }, [report]);

      useEffect(() => { void loadAll(); }, [loadAll]);

      const patch = (key, val) => setForm((prev) => (prev ? Object.assign({}, prev, { [key]: val }) : prev));

      const handleRoleChange = (nextRole) => {
        if (!form || nextRole === form.role) return;
        roleDraftsRef.current[form.role] = {
          nodeName: form.nodeName,
          badgeColor: form.badgeColor,
          connectionMode: form.connectionMode,
          hubOrigin: form.hubOrigin,
          publicHubUrl: form.publicHubUrl,
        };
        const savedDraft = roleDraftsRef.current[nextRole];
        setDiag(null);
        if (savedDraft) {
          setForm((prev) => (prev ? Object.assign({}, prev, { role: nextRole }, savedDraft) : prev));
          return;
        }
        // Never silently overwrite instanceId when toggling role; preserve host identity!
        if (nextRole === 'node') {
          setForm((prev) => (prev ? Object.assign({}, prev, {
            role: 'node',
            nodeName: (savedForm && savedForm.role === 'node' && savedForm.nodeName) ? savedForm.nodeName : 'PC',
            badgeColor: 'teal',
            connectionMode: 'direct',
            hubOrigin: prev.hubOrigin || '',
          }) : prev));
        } else {
          setForm((prev) => (prev ? Object.assign({}, prev, {
            role: 'hub',
            nodeName: (savedForm && savedForm.role === 'hub' && savedForm.nodeName) ? savedForm.nodeName : '云端',
            badgeColor: 'blue',
            hubOrigin: '',
            publicHubUrl: prev.publicHubUrl || '',
          }) : prev));
        }
      };

      const buildSaveBody = (extra) => {
        const unifiedName = String(form.nodeName || '').trim() || form.instanceId.trim();
        const base = {
          action: 'save_config',
          role: form.role,
          instanceId: form.instanceId.trim(),
          displayName: unifiedName,
          badgeLabel: unifiedName.slice(0, 12),
          badgeColor: form.badgeColor,
          connectionMode: form.connectionMode,
          hubOrigin: form.role === 'hub' ? '' : form.hubOrigin.trim(),
          publicHubUrl: form.publicHubUrl.trim(),
          lockWorkspaceFolders: Boolean(form.lockWorkspaceFolders),
          syncGlobalInstructions: Boolean(form.syncGlobalInstructions),
          syncGlobalModelPrefs: Boolean(form.syncGlobalModelPrefs),
          tunnel: {
            enabled: form.connectionMode === 'ssh-tunnel',
            host: form.tunnelHost.trim(),
            localForwardPort: Number(form.localForwardPort) || 13080,
            remoteTargetPort: Number(form.remoteTargetPort) || 3080,
            remoteReversePort: Number(form.remoteReversePort) || 13081,
          },
        };
        if (tokenEdited && tokenInput.trim()) base.token = tokenInput.trim();
        return Object.assign(base, extra || {});
      };

      const toggleRevealToken = async () => {
        if (showToken) {
          setShowToken(false);
          setRevealedToken('');
          return;
        }
        if (tokenEdited) {
          setShowToken(true);
          return;
        }
        if (!form || !form.tokenConfigured) {
          setShowToken(true);
          return;
        }
        setRevealingToken(true);
        try {
          const res = await api('/action', { method: 'POST', body: JSON.stringify({ action: 'reveal_token' }) });
          if (res && res.token) {
            setRevealedToken(res.token);
            setShowToken(true);
          } else {
            report('当前尚未保存 Token', 'warn');
          }
        } catch (err) {
          report('读取 Token 失败：' + (err.message || String(err)), 'error');
        } finally {
          setRevealingToken(false);
        }
      };

      const saveConfig = async (extra, okLabel) => {
        if (!form) return;
        setSaving(extra && extra.generateToken ? 'token' : 'save');
        try {
          const res = await api('/action', { method: 'POST', body: JSON.stringify(buildSaveBody(extra)) });
          if (res.generatedToken) setGeneratedToken(res.generatedToken);
          setTokenInput('');
          setTokenEdited(false);
          setShowToken(false);
          setRevealedToken('');
          report(okLabel || (res && res.reconnected ? '配置已保存并热生效（正在重连链路）' : '配置已保存并即时生效（连接保持不断开）'), 'success');
          await loadAll();
          try { await syncStore.refreshState(); } catch (_) { /* ignore */ }
          if (onSaved) await onSaved(res);
        } catch (err) {
          report('保存失败：' + (err.message || String(err)), 'error');
        } finally {
          setSaving('');
        }
      };

      const copyNodeParams = async () => {
        if (!form) return;
        const hubUrl = form.publicHubUrl.trim() || (typeof window !== 'undefined' ? (window.location.origin + (API_BASE.startsWith('/dsh/') ? '/dsh' : '')) : '');
        const payload = {
          role: 'node',
          connectionMode: 'direct',
          hubOrigin: hubUrl,
          tokenRef: form.tokenRef || 'DSH_SYNC_TOKEN',
        };
        if (generatedToken) payload.token = generatedToken;
        const text = JSON.stringify(payload, null, 2);
        const ok = await copyText(text);
        report(ok ? (generatedToken ? '已复制子节点接入参数（含本次生成 Token）' : '已复制子节点接入参数（Token 请使用两端一致的值）') : '复制失败，请手动复制', ok ? 'success' : 'error');
      };

      const submitRename = async (folder) => {
        const nextTitle = String(renameDrafts[folder.key] || '').trim();
        if (!nextTitle) { report('文件夹名称不能为空', 'error'); return; }
        setSaving('rename:' + folder.key);
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'rename_folder', folderKey: folder.key, title: nextTitle }) });
          report('已重命名文件夹为「' + nextTitle + '」并广播到所有节点', 'success');
          await loadAll();
          try { await syncStore.refreshState(); } catch (_) { /* ignore */ }
          if (onSaved) await onSaved();
        } catch (err) {
          report('重命名失败：' + (err.message || String(err)), 'error');
        } finally {
          setSaving('');
        }
      };

      if (loading && !form) {
        return h('div', { className: 'dsh-sync-loading' }, h('span', { className: 'dsh-sync-spinner' }), '正在加载同步配置…');
      }
      if (!form) {
        return h('div', { className: 'dsh-sync-empty' }, '无法读取同步配置。', h('div', { style: { marginTop: 8 } }, h('button', { type: 'button', className: 'dsh-sync-btn small', onClick: loadAll }, '重试')));
      }

      const toggleInstantPref = async (key, value, label) => {
        if (!form) return;
        const prevVal = form[key];
        setForm((prev) => (prev ? Object.assign({}, prev, { [key]: value }) : prev));
        setSavedForm((prev) => (prev ? Object.assign({}, prev, { [key]: value }) : prev));
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'save_config', [key]: value }) });
          report(label + (value ? '已开启并立即生效' : '已关闭并立即生效'), 'success');
          try { await syncStore.refreshState(); } catch (_) { /* ignore */ }
        } catch (err) {
          setForm((prev) => (prev ? Object.assign({}, prev, { [key]: prevVal }) : prev));
          setSavedForm((prev) => (prev ? Object.assign({}, prev, { [key]: prevVal }) : prev));
          report('保存失败：' + (err.message || String(err)), 'error');
        }
      };

      const removeOfflineNode = async (node) => {
        if (!node || !node.instanceId || node.isSelf || node.online) return;
        setSaving('remove:' + node.instanceId);
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'remove_node', instanceId: node.instanceId }) });
          report('已移除离线节点 ' + (node.displayName || node.instanceId) + ' 及其关联镜像文件夹', 'success');
          await loadAll();
          try { await syncStore.refreshState(); } catch (_) { /* ignore */ }
          if (onSaved) await onSaved();
        } catch (err) {
          report('移除失败：' + (err.message || String(err)), 'error');
        } finally {
          setSaving('');
        }
      };

      const runDiag = async () => {
        if (!form) return;
        setTesting(true);
        setDiag(null);
        try {
          const targetUrl = form.role === 'hub' ? (form.publicHubUrl || form.hubOrigin) : form.hubOrigin;
          const res = await api('/action', {
            method: 'POST',
            body: JSON.stringify({
              action: 'test_connection',
              hubOrigin: targetUrl,
              token: tokenEdited && tokenInput.trim() ? tokenInput.trim() : '',
            }),
          });
          setDiag(res);
        } catch (err) {
          setDiag({ ok: false, error: err.message || String(err) });
        } finally {
          setTesting(false);
        }
      };

      const isDirty = Boolean(form && savedForm && (
        tokenEdited && tokenInput.trim().length > 0
        || form.role !== savedForm.role
        || form.instanceId !== savedForm.instanceId
        || form.nodeName !== savedForm.nodeName
        || form.badgeColor !== savedForm.badgeColor
        || form.connectionMode !== savedForm.connectionMode
        || form.hubOrigin !== savedForm.hubOrigin
        || form.publicHubUrl !== savedForm.publicHubUrl
        || form.tunnelHost !== savedForm.tunnelHost
        || String(form.localForwardPort) !== String(savedForm.localForwardPort)
        || String(form.remoteTargetPort) !== String(savedForm.remoteTargetPort)
        || String(form.remoteReversePort) !== String(savedForm.remoteReversePort)
      ));

      const discardChanges = () => {
        if (savedForm) setForm(Object.assign({}, savedForm));
        setTokenInput('');
        setTokenEdited(false);
        setShowToken(false);
        setRevealedToken('');
      };

      const rawActiveUrl = form ? (form.role === 'hub' ? form.publicHubUrl : (form.connectionMode === 'direct' ? form.hubOrigin : '')) : '';
      const isPlainPublicHttp = Boolean(rawActiveUrl && /^http:\/\//i.test(rawActiveUrl) && !/^http:\/\/(127\.0\.0\.1|localhost|\[\:\:1\])/i.test(rawActiveUrl));

      const SwitchRow = (key, label, desc) => h('div', { className: 'dsh-sync-switch-row', onClick: () => toggleInstantPref(key, !form[key], label) },
        h('div', { className: 'dsh-sync-switch-meta' },
          h('span', { className: 'dsh-sync-switch-label' }, label),
          h('span', { className: 'dsh-sync-switch-desc' }, desc)
        ),
        h('label', { className: 'dsh-sync-switch', onClick: (e) => e.stopPropagation() },
          h('input', { type: 'checkbox', checked: Boolean(form[key]), onChange: (e) => toggleInstantPref(key, e.target.checked, label) }),
          h('span', { className: 'dsh-sync-switch-track' })
        )
      );

      return h('div', { className: 'dsh-sync-settings-page' },
        !compact ? h('div', null,
          h('div', { style: { fontSize: 15, fontWeight: 700, letterSpacing: '-.01em' } }, 'DSH 多节点同步中心配置'),
          h('div', { style: { fontSize: 12, color: 'var(--dsw-alias-label-secondary)', marginTop: 3 } }, '支持 1 台公网总协调服务器（Hub）接入任意数量电脑/子节点（Node）。开关项即时生效，其余改动点击底部「保存并应用」热生效。')
        ) : null,
        msg ? h('div', { className: 'dsh-sync-banner ' + (msg.tone === 'error' ? 'error' : msg.tone === 'success' ? '' : 'warn'), style: { margin: 0 } },
          h('span', null, msg.tone === 'error' ? '⚠' : msg.tone === 'success' ? '✓' : 'ℹ'),
          h('span', null, msg.text)
        ) : null,
        h('div', { className: 'dsh-sync-form-card' },
          h('div', { className: 'dsh-sync-sec-head' },
            h('div', { className: 'dsh-sync-sec-title' }, h('span', { className: 'dsh-sync-sec-num' }, '01'), '角色与节点身份'),
            isDirty ? h('span', { className: 'dsh-sync-dirty-pill' }, h('span', { className: 'dsh-sync-dot warn' }), '已修改 · 待保存') : null
          ),
          h('div', { className: 'dsh-sync-id-row1' },
            h('label', { className: 'dsh-sync-label' }, '节点角色',
              h('select', { className: 'dsh-sync-select', value: form.role, onChange: (e) => handleRoleChange(e.target.value) },
                h('option', { value: 'hub' }, '公网总协调服务器 (Hub)'),
                h('option', { value: 'node' }, '子节点主机 (Node)')
              )
            ),
            h('label', { className: 'dsh-sync-label' }, '节点 ID（唯一标识）',
              h('input', { className: 'dsh-sync-input', value: form.instanceId, placeholder: '例如：hub / pc-home / office-mac', onChange: (e) => patch('instanceId', e.target.value) })
            ),
            h('label', { className: 'dsh-sync-label' }, '角标颜色',
              h('div', { style: { display: 'flex', gap: 8, alignItems: 'center' } },
                h('span', { className: 'dsh-sync-swatch', style: { background: badgeHex(form.badgeColor), width: 12, height: 12 } }),
                h('select', { className: 'dsh-sync-select', value: form.badgeColor, onChange: (e) => patch('badgeColor', e.target.value) },
                  BADGE_COLORS.map((c) => h('option', { key: c.id, value: c.id }, c.label + '（' + c.id + '）'))
                )
              )
            )
          ),
          savedForm && form.instanceId.trim() !== savedForm.instanceId
            ? h('div', { style: { fontSize: 11.5, color: 'var(--dsw-alias-state-warn-primary)', padding: '6px 9px', borderRadius: 8, background: 'color-mix(in srgb,var(--dsw-alias-state-warn-primary) 10%,transparent)', border: '1px solid color-mix(in srgb,var(--dsw-alias-state-warn-primary) 30%,transparent)' } },
              '⚠ 修改节点 ID 会改变本机身份标识；已有会话的主机建议保持原 ID 不变。'
            )
            : null,
          h('label', { className: 'dsh-sync-label' }, '节点名称（同时用于主机显示与工作区角标）',
            h('div', { style: { display: 'flex', gap: 8, alignItems: 'center' } },
              h('input', { className: 'dsh-sync-input', style: { flex: 1 }, value: form.nodeName, maxLength: 16, placeholder: '例如：PC / 电脑 / 云端 / 家里主机', onChange: (e) => patch('nodeName', e.target.value) }),
              h('span', { className: 'dsh-sync-color-pill', style: { '--_c': badgeHex(form.badgeColor) } }, NODE_ICON_SVG(form.role === 'hub' ? 'cloud' : 'desktop', 12), (form.nodeName || form.instanceId || '节点').slice(0, 12))
            )
          ),
          h('div', { className: 'dsh-sync-switch-list' },
            SwitchRow('lockWorkspaceFolders', '锁定工作区防误删', '仅隐藏危险操作，所有文件夹仍保留原生右键重命名能力'),
            SwitchRow('syncGlobalInstructions', '同步全局工作指令（~/.dsh/AGENTS.md）', '空内容防覆盖保护，覆盖前自动保留最近 3 份备份'),
            SwitchRow('syncGlobalModelPrefs', '同步全局默认模型与辅助模型偏好', '通过 configEditor 实时对齐各节点默认与标题辅助模型')
          )
        ),
        h('div', { className: 'dsh-sync-form-card' },
          h('div', { className: 'dsh-sync-sec-head' },
            h('div', { className: 'dsh-sync-sec-title' }, h('span', { className: 'dsh-sync-sec-num' }, '02'), form.role === 'hub' ? 'Hub 公网入口与认证 Token' : '连接公网 Hub 与认证 Token'),
            isDirty ? h('span', { className: 'dsh-sync-dirty-pill' }, h('span', { className: 'dsh-sync-dot warn' }), '已修改 · 待保存') : null
          ),
          form.role === 'hub' ? h('div', { className: 'dsh-sync-settings-grid' },
            h('label', { className: 'dsh-sync-label', style: { gridColumn: '1 / -1' } }, '对外公网地址（供子节点复制接入）',
              h('input', { className: 'dsh-sync-input', value: form.publicHubUrl, placeholder: '例如：https://your-server.example/dsh 或 http://公网IP/dsh', onChange: (e) => patch('publicHubUrl', e.target.value) })
            )
          ) : h(React.Fragment, null,
            h('div', { className: 'dsh-sync-settings-grid' },
              h('label', { className: 'dsh-sync-label' }, '连接模式',
                h('select', { className: 'dsh-sync-select', value: form.connectionMode, onChange: (e) => patch('connectionMode', e.target.value) },
                  h('option', { value: 'direct' }, '公网直连 IP / URL（推荐）'),
                  h('option', { value: 'ssh-tunnel' }, 'SSH 隧道')
                )
              ),
              h('label', { className: 'dsh-sync-label' }, form.connectionMode === 'direct' ? 'Hub 公网地址' : '本地隧道地址',
                h('input', { className: 'dsh-sync-input', value: form.hubOrigin, placeholder: form.connectionMode === 'direct' ? '例如：http://公网IP/dsh' : 'http://127.0.0.1:13080', onChange: (e) => patch('hubOrigin', e.target.value) })
              )
            ),
            form.connectionMode === 'ssh-tunnel' ? h('div', { className: 'dsh-sync-settings-grid' },
              h('label', { className: 'dsh-sync-label' }, 'SSH 主机别名',
                h('input', { className: 'dsh-sync-input', value: form.tunnelHost, placeholder: '例如：my-server', onChange: (e) => patch('tunnelHost', e.target.value) })
              ),
              h('label', { className: 'dsh-sync-label' }, '本地转发端口',
                h('input', { className: 'dsh-sync-input', type: 'number', value: form.localForwardPort, onChange: (e) => patch('localForwardPort', e.target.value) })
              ),
              h('label', { className: 'dsh-sync-label' }, '远端 DSH 端口',
                h('input', { className: 'dsh-sync-input', type: 'number', value: form.remoteTargetPort, onChange: (e) => patch('remoteTargetPort', e.target.value) })
              ),
              h('label', { className: 'dsh-sync-label' }, '远端反向端口',
                h('input', { className: 'dsh-sync-input', type: 'number', value: form.remoteReversePort, onChange: (e) => patch('remoteReversePort', e.target.value) })
              )
            ) : null
          ),
          h('div', { className: 'dsh-sync-form-row' },
            h('label', { className: 'dsh-sync-label' }, '共享 Token（凭据键：' + form.tokenRef + ' · ' + (form.tokenConfigured ? '已配置' : '未配置') + '）',
              h('div', { className: 'dsh-sync-input-wrap' },
                h('input', {
                  className: 'dsh-sync-input',
                  type: showToken ? 'text' : 'password',
                  autoComplete: 'new-password',
                  value: tokenEdited ? tokenInput : (showToken ? revealedToken : ''),
                  placeholder: form.tokenConfigured ? '留空表示保持现有 Token 不变（点右侧小眼睛查看）' : '粘贴与 Hub 一致的 Token，或点击右侧生成',
                  onChange: (e) => { setTokenEdited(true); setTokenInput(e.target.value); },
                }),
                h('button', {
                  type: 'button',
                  className: 'dsh-sync-eye-btn',
                  disabled: revealingToken,
                  title: showToken ? '隐藏 Token' : '查看已保存的 Token',
                  'aria-label': showToken ? '隐藏 Token' : '查看已保存的 Token',
                  onClick: toggleRevealToken,
                }, EYE_ICON_SVG(showToken)),
                showToken && (tokenEdited ? tokenInput : revealedToken) ? h('button', {
                  type: 'button',
                  className: 'dsh-sync-btn small',
                  style: { height: 30, flexShrink: 0 },
                  onClick: async () => { const ok = await copyText(tokenEdited ? tokenInput : revealedToken); report(ok ? '已复制 Token' : '复制失败', ok ? 'success' : 'error'); },
                }, '复制') : null
              )
            ),
            h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: Boolean(saving), onClick: () => saveConfig({ generateToken: true }, '已生成新 Token 并写入本机凭据库，请立即复制保存') }, saving === 'token' ? '生成中…' : '生成随机 Token')
          ),
          generatedToken ? h('div', { className: 'dsh-sync-token-box' },
            h('div', { style: { fontWeight: 600 } }, '新生成的 Token（仅本次显示，关闭后不再明文展示）：'),
            h('div', { className: 'dsh-sync-token-code' }, generatedToken),
            h('div', { style: { display: 'flex', gap: 6, flexWrap: 'wrap' } },
              h('button', { type: 'button', className: 'dsh-sync-btn small', onClick: async () => { const ok = await copyText(generatedToken); report(ok ? '已复制 Token' : '复制失败', ok ? 'success' : 'error'); } }, '复制 Token'),
              h('button', { type: 'button', className: 'dsh-sync-btn small ghost', onClick: () => setGeneratedToken('') }, '我已保存，隐藏')
            )
          ) : null,
          isPlainPublicHttp ? h('div', { className: 'dsh-sync-https-tip' },
            h('span', null, '安全建议：当前公网地址使用明文 http://，若服务器已配证书建议切换为 https://（走 WSS 加密链路）。'),
            h('button', {
              type: 'button',
              className: 'dsh-sync-btn small',
              onClick: () => patch(form.role === 'hub' ? 'publicHubUrl' : 'hubOrigin', rawActiveUrl.replace(/^http:\/\//i, 'https://')),
            }, '改为 HTTPS')
          ) : null,
          diag ? h('div', { className: 'dsh-sync-diag ' + (diag.ok ? 'ok' : 'err') },
            h('span', { className: 'dsh-sync-dot ' + (diag.ok ? 'ok' : 'err') }),
            h('span', { style: { flex: 1 } }, diag.ok
              ? ('连通正常 · RTT ' + diag.rttMs + 'ms · WebSocket 与 Token 鉴权通过' + (diag.isHttps ? ' (WSS)' : ' (WS)'))
              : ('探测失败：' + (diag.error || '无法连接目标地址')))
          ) : null,
          h('div', { className: 'dsh-sync-form-actions', style: { flexWrap: 'wrap' } },
            form.role === 'hub' ? h('button', { type: 'button', className: 'dsh-sync-btn small', onClick: copyNodeParams }, '一键复制子节点接入参数') : null,
            h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: testing, onClick: runDiag }, testing ? '探测中…' : '测试连通'),
            h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: Boolean(saving), onClick: loadAll }, '刷新状态'),
            h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: Boolean(saving), onClick: () => saveConfig(null) }, saving === 'save' ? '保存中…' : '保存并应用')
          )
        ),
        h('div', { className: 'dsh-sync-form-card' },
          h('div', { className: 'dsh-sync-sec-head' },
            h('div', { className: 'dsh-sync-sec-title' }, h('span', { className: 'dsh-sync-sec-num' }, '03'), '已接入节点（' + nodes.length + '）')
          ),
          nodes.length === 0
            ? h('div', { style: { fontSize: 11.5, color: 'var(--dsw-alias-label-secondary)' } }, '当前仅本机在线。在另一台电脑安装本插件并填入 Hub 地址与同一 Token 后，会自动出现在这里。')
            : h('div', { className: 'dsh-sync-node-grid' },
              nodes.map((n) => {
                const verMismatch = Boolean(n.pluginVersion && localPluginVer && n.pluginVersion !== localPluginVer);
                const uptimeMin = n.online && n.connectedSince ? Math.max(0, Math.floor((Date.now() - n.connectedSince) / 60000)) : 0;
                const uptimeTxt = uptimeMin >= 60 ? (Math.floor(uptimeMin / 60) + 'h' + (uptimeMin % 60) + 'm') : (uptimeMin + 'm');
                return h('div', { key: n.instanceId, className: 'dsh-sync-node-card' },
                  h('div', { className: 'dsh-sync-node-top' },
                    h('span', { className: 'dsh-sync-dot ' + (n.online ? 'ok' : 'err') }),
                    h('span', { className: 'dsh-sync-node-name', title: n.displayName || n.instanceId }, n.displayName || n.instanceId),
                    h('span', { className: 'dsh-sync-color-pill', style: { '--_c': badgeHex(n.badgeColor || (n.role === 'hub' ? 'blue' : 'teal')) } }, NODE_ICON_SVG(n.role === 'hub' || n.instanceId === 'server' ? 'cloud' : 'desktop', 12), n.badgeLabel || n.instanceId)
                  ),
                  h('div', { className: 'dsh-sync-node-meta' },
                    h('span', { className: 'dsh-sync-badge ' + (n.role === 'hub' ? 'host' : '') }, n.role === 'hub' ? 'Hub' : 'Node'),
                    h('span', { className: 'dsh-sync-badge ' + (n.online ? 'shared' : 'err') }, n.online ? '在线' : '离线'),
                    n.online && n.rttMs > 0 && !n.isSelf ? h('span', { className: 'dsh-sync-badge' }, n.rttMs + 'ms') : null,
                    n.pluginVersion ? h('span', { className: 'dsh-sync-badge ' + (verMismatch ? 'warn' : ''), title: verMismatch ? ('与本机版本 ' + localPluginVer + ' 不一致') : '插件版本一致' }, 'v' + n.pluginVersion) : null,
                    n.platformLabel ? h('span', null, n.platformLabel) : null,
                    n.hostProfile && n.hostProfile.dshVersion ? h('span', null, 'DSH ' + n.hostProfile.dshVersion) : null,
                    typeof n.sessionCount === 'number' ? h('span', null, n.sessionCount + ' 会话') : null,
                    n.online && uptimeMin > 0 ? h('span', null, '在线 ' + uptimeTxt) : null
                  ),
                  h('div', { style: { display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 6 } },
                    h('div', { style: { fontSize: 10.5, color: 'var(--dsw-alias-label-secondary)', fontFamily: 'ui-monospace,SFMono-Regular,Consolas,monospace' } }, 'ID: ' + n.instanceId + (n.instanceId === form.instanceId ? '（本机）' : '')),
                    !n.isSelf && !n.online && n.instanceId !== form.instanceId
                      ? h('button', { type: 'button', className: 'dsh-sync-btn small danger', disabled: saving === 'remove:' + n.instanceId, onClick: () => removeOfflineNode(n) }, saving === 'remove:' + n.instanceId ? '移除中…' : '移除')
                      : null
                  )
                );
              })
            )
        ),
        folders.length > 0 ? h('div', { className: 'dsh-sync-form-card' },
          h('div', { className: 'dsh-sync-sec-head' },
            h('div', { className: 'dsh-sync-sec-title' }, h('span', { className: 'dsh-sync-sec-num' }, '04'), '本机工作区文件夹重命名')
          ),
          h('div', { style: { fontSize: 11.5, color: 'var(--dsw-alias-label-secondary)' } }, '也可以直接在左侧工作区列表右键 → 重命名；重命名后会自动同步到所有已连接节点。'),
          folders.map((f) => h('div', { key: f.key, className: 'dsh-sync-folder-row' },
            h('span', { className: 'dsh-sync-color-pill', style: { '--_c': badgeHex(f.badgeColor || form.badgeColor) } }, NODE_ICON_SVG(form.role === 'hub' || f.hostId === 'server' ? 'cloud' : 'desktop', 12), f.badgeLabel || form.badgeLabel || f.hostId),
            h('input', { className: 'dsh-sync-input', style: { flex: 1, minWidth: 150 }, value: renameDrafts[f.key] !== undefined ? renameDrafts[f.key] : (f.title || ''), onChange: (e) => setRenameDrafts((prev) => Object.assign({}, prev, { [f.key]: e.target.value })) }),
            h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: saving === 'rename:' + f.key, onClick: () => submitRename(f) }, saving === 'rename:' + f.key ? '保存中…' : '重命名')
          ))
        ) : null,
        isDirty ? h('div', { className: 'dsh-sync-sticky-save' },
          h('div', { style: { display: 'flex', alignItems: 'center', gap: 8, fontSize: 12.5, fontWeight: 550 } },
            h('span', { className: 'dsh-sync-dot warn' }),
            '有未保存的配置更改（开关项已自动保存）'
          ),
          h('div', { style: { display: 'flex', alignItems: 'center', gap: 8 } },
            h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: Boolean(saving), onClick: discardChanges }, '放弃修改'),
            h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: Boolean(saving), onClick: () => saveConfig(null) }, saving === 'save' ? '保存中…' : '保存并应用')
          )
        ) : null
      );
    }

    function SettingsSectionView() {
      return h('div', { style: { padding: '4px 0 18px' } }, h(SyncSettingsForm, { compact: false }));
    }

    function Trigger(props) {
      const [open, setOpen] = useState(bus.open);
      const store = useSyncStore();
      useEffect(() => bus.subscribe(setOpen), []);
      const online = store.snap && store.snap.status ? Boolean(store.snap.status.online) : null;
      const wide = props.wide !== false;
      const dotClass = online === true ? 'ok' : online === false ? 'err' : '';
      return h('button', {
        type: 'button',
        className: 'dsh-sync-trigger' + (wide ? '' : ' rail') + (open ? ' active' : ''),
        onClick: () => bus.setOpen(true),
        title: '打开 DSH 多节点同步中心',
        'aria-label': '打开 DSH 多节点同步中心',
        'aria-pressed': open,
      },
        ICON_SVG(18),
        wide ? h('span', { className: 'dsh-sync-trigger-label' }, '同步中心') : null,
        h('span', { className: 'dsh-sync-dot ' + dotClass, 'aria-hidden': true })
      );
    }

    function Overlay() {
      const [open, setOpen] = useState(bus.open);
      const [snap, setSnap] = useState(null);
      const [loading, setLoading] = useState(false);
      const [loadError, setLoadError] = useState('');
      const [resourceTab, setResourceTab] = useState('memory');
      const [busy, setBusy] = useState('');
      const [notice, setNotice] = useState(null);
      const [memoryForm, setMemoryForm] = useState({ open: false, title: '', content: '' });
      const [memoryPreview, setMemoryPreview] = useState(null);
      const [editingDoc, setEditingDoc] = useState(null);
      const [skillQuery, setSkillQuery] = useState('');
      const [skillPreview, setSkillPreview] = useState(null);
      const [scheduleForm, setScheduleForm] = useState({ open: false, folderKey: '', title: '', prompt: '', kind: 'daily', time: '09:00', everySeconds: 3600, afterSeconds: 3600 });
      const refreshTimerRef = useRef(null);
      const noticeTimerRef = useRef(null);
      const panelRef = useRef(null);
      const lastFocusRef = useRef(null);
      const lastStoreVersionRef = useRef(0);

      useEffect(() => bus.subscribe(setOpen), []);

      const showNotice = useCallback((message, tone) => {
        setNotice({ message, tone: tone || 'info' });
        if (noticeTimerRef.current) clearTimeout(noticeTimerRef.current);
        noticeTimerRef.current = setTimeout(() => setNotice(null), 4200);
      }, []);

      useEffect(() => {
        if (!open) return undefined;
        const onKey = (e) => { if (e.key === 'Escape') bus.setOpen(false); };
        window.addEventListener('keydown', onKey);
        return () => window.removeEventListener('keydown', onKey);
      }, [open]);

      useEffect(() => {
        if (open) {
          lastFocusRef.current = document.activeElement;
          const timer = setTimeout(() => {
            if (panelRef.current) panelRef.current.focus();
          }, 40);
          return () => clearTimeout(timer);
        }
        const previous = lastFocusRef.current;
        if (previous && typeof previous.focus === 'function') {
          try { previous.focus(); } catch { /* ignore */ }
        }
        return undefined;
      }, [open]);

      useEffect(() => {
        if (!open) {
          setLoadError('');
          setNotice(null);
          return undefined;
        }
        bus.focusSessionId = '';
        setLoading(true);
        setLoadError('');
        let cancelled = false;
        const loadFull = async () => {
          try {
            const state = await api('/state');
            if (cancelled) return null;
            setSnap(state);
            lastStoreVersionRef.current = syncStore.version + 1;
            syncStore.ingestState(state);
            lastStoreVersionRef.current = syncStore.version;
            return state;
          } catch (error) {
            if (!cancelled) setLoadError(error.message || String(error));
            return null;
          }
        };
        const scheduleRefresh = () => {
          if (refreshTimerRef.current || cancelled) return;
          refreshTimerRef.current = setTimeout(() => {
            refreshTimerRef.current = null;
            void loadFull();
          }, 350);
        };
        lastStoreVersionRef.current = syncStore.version;
        const unsubStore = syncStore.subscribe(() => {
          if (syncStore.version !== lastStoreVersionRef.current) {
            lastStoreVersionRef.current = syncStore.version;
            scheduleRefresh();
          }
        });
        void loadFull().finally(() => { if (!cancelled) setLoading(false); });
        return () => {
          cancelled = true;
          unsubStore();
          if (refreshTimerRef.current) { clearTimeout(refreshTimerRef.current); refreshTimerRef.current = null; }
        };
      }, [open]);

      useEffect(() => {
        if (!snap) return;
        const defaultFolder = (snap.folders || [])[0];
        if (defaultFolder) {
          setScheduleForm((prev) => prev.folderKey ? prev : Object.assign({}, prev, { folderKey: defaultFolder.key }));
        }
      }, [snap]);

      async function refreshState() {
        try {
          const state = await api('/state');
          setSnap(state);
          lastStoreVersionRef.current = syncStore.version + 1;
          syncStore.ingestState(state);
          lastStoreVersionRef.current = syncStore.version;
          return state;
        } catch (error) { showNotice(error.message || String(error), 'error'); return null; }
      }

      async function doAction(body, successMessage) {
        setBusy(body.action);
        try {
          const result = await api('/action', { method: 'POST', body: JSON.stringify(body) });
          if (successMessage) showNotice(successMessage, 'success');
          return result;
        } catch (error) {
          showNotice(error.message || String(error), 'error');
          return null;
        } finally {
          setBusy('');
        }
      }

      async function syncNow() {
        const result = await doAction({ action: 'sync_now' }, '已触发双端并集同步');
        if (result) await refreshState();
      }

      async function reconnectNow() {
        const result = await doAction({ action: 'reconnect' }, '已请求立即重拨对端');
        if (result) {
          await new Promise((r) => setTimeout(r, 1500));
          await refreshState();
        }
      }

      async function submitSchedule() {
        const form = scheduleForm;
        if (!form.title.trim() || !form.prompt.trim()) { showNotice('请填写定时任务标题和内容', 'error'); return; }
        const timing = form.kind === 'daily' ? { kind: 'daily', time: form.time }
          : form.kind === 'every' ? { kind: 'every', everySeconds: Number(form.everySeconds) }
            : { kind: 'after', afterSeconds: Number(form.afterSeconds) };
        const result = await doAction({ action: 'create_schedule', folderKey: form.folderKey, title: form.title.trim(), prompt: form.prompt.trim(), timing }, '定时任务已创建，由所属主机执行');
        if (result) {
          setScheduleForm((prev) => Object.assign({}, prev, { open: false, title: '', prompt: '' }));
          await refreshState();
        }
      }

      async function scheduleOp(item, op) {
        if (op === 'delete' && !window.confirm('确定删除定时任务「' + item.title + '」？此操作会同步到执行主机。')) return;
        await doAction({ action: 'schedule_op', scheduleKey: item.key, op }, op === 'run' ? '已请求立即运行' : '定时任务已更新');
        await refreshState();
      }

      async function submitMemory() {
        if (!memoryForm.content.trim()) { showNotice('请输入共享记忆内容', 'error'); return; }
        const result = await doAction({ action: 'add_memory', title: memoryForm.title.trim(), content: memoryForm.content.trim() }, '共享记忆已写入并同步');
        if (result) {
          setMemoryForm({ open: false, title: '', content: '' });
          await refreshState();
        }
      }

      async function deleteMemory(path) {
        if (!window.confirm('确定删除共享记忆 ' + path + '？此操作会同步到另一端。')) return;
        const result = await doAction({ action: 'delete_memory', path }, '共享记忆已删除');
        if (result) { setMemoryPreview(null); await refreshState(); }
      }

      async function openMemory(item) {
        try {
          setEditingDoc(null);
          const payload = await api('/resource?kind=memory&path=' + encodeURIComponent(item.path));
          setMemoryPreview(payload);
        } catch (error) { showNotice(error.message || String(error), 'error'); }
      }

      async function openGlobalInstructions(startEdit) {
        try {
          const payload = await api('/resource?kind=instructions');
          setMemoryPreview(payload);
          if (startEdit) {
            setEditingDoc({
              kind: 'instructions',
              path: payload.path || '~/.dsh/AGENTS.md',
              content: payload.content || '',
              originalContent: payload.content || '',
            });
          } else {
            setEditingDoc(null);
          }
        } catch (error) { showNotice(error.message || String(error), 'error'); }
      }

      async function saveEditingDoc() {
        if (!editingDoc) return;
        if (!String(editingDoc.content || '').trim()) {
          showNotice(editingDoc.kind === 'instructions' ? '全局工作指令内容不能为空' : '共享记忆内容不能为空', 'error');
          return;
        }
        setBusy('save-doc');
        try {
          if (editingDoc.kind === 'instructions') {
            await api('/action', { method: 'POST', body: JSON.stringify({ action: 'save_global_instructions', content: editingDoc.content }) });
            const next = await api('/resource?kind=instructions');
            setMemoryPreview(next);
            setEditingDoc(null);
            await refreshState();
            showNotice('全局工作指令已保存并同步（原文件已自动备份）', 'success');
          } else {
            await api('/action', { method: 'POST', body: JSON.stringify({ action: 'save_memory', path: editingDoc.path, content: editingDoc.content }) });
            const next = await api('/resource?kind=memory&path=' + encodeURIComponent(editingDoc.path));
            setMemoryPreview(next);
            setEditingDoc(null);
            await refreshState();
            showNotice('共享记忆已保存并同步', 'success');
          }
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function setMemoryOverride(path, mode) {
        setBusy('mem-ov:' + path);
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'memory_override', path, mode }) });
          await refreshState();
          if (memoryPreview && memoryPreview.kind === 'memory' && memoryPreview.path === path) {
            const next = await api('/resource?kind=memory&path=' + encodeURIComponent(path));
            setMemoryPreview(next);
          }
          showNotice(mode === 'all' ? '已设为全平台同步并注入上下文' : (mode === 'local-only' ? '已设为仅来源主机注入' : (mode === 'off' ? '已关闭上下文注入' : '已恢复自动适配')), 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function syncAdaptableMemoriesNow() {
        setBusy('sync-adaptable-mem');
        try {
          const res = await api('/action', { method: 'POST', body: JSON.stringify({ action: 'memory_sync_adaptable' }) });
          await refreshState();
          showNotice('已完成全平台自适应记忆扫描与同步（共 ' + (res && res.count ? res.count : 0) + ' 项）', 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function openSkill(item) {
        try {
          const payload = await api('/resource?kind=skill&name=' + encodeURIComponent(item.name));
          setSkillPreview(payload);
        } catch (error) { showNotice(error.message || String(error), 'error'); }
      }

      async function syncModelsNow() {
        setBusy('sync-models');
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'sync-models' }) });
          await refreshState();
          showNotice('已触发第三方模型配置与密钥同步', 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function toggleOrSyncGlobalInstructions(enabled) {
        setBusy('sync-instr');
        try {
          const payload = enabled === undefined ? { action: 'sync_global_instructions' } : { action: 'sync_global_instructions', enabled: Boolean(enabled) };
          await api('/action', { method: 'POST', body: JSON.stringify(payload) });
          await refreshState();
          showNotice(enabled === undefined ? '已触发全局 AGENTS.md 同步' : (enabled ? '已开启全局 AGENTS.md 同步' : '已关闭全局 AGENTS.md 同步'), 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function toggleOrSyncGlobalModelPrefs(enabled) {
        setBusy('sync-model-prefs');
        try {
          const payload = enabled === undefined ? { action: 'sync_global_model_prefs' } : { action: 'sync_global_model_prefs', enabled: Boolean(enabled) };
          await api('/action', { method: 'POST', body: JSON.stringify(payload) });
          await refreshState();
          showNotice(enabled === undefined ? '已触发全局默认/辅助模型同步' : (enabled ? '已开启全局模型偏好同步' : '已关闭全局模型偏好同步'), 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function syncPluginsNow() {
        setBusy('sync_plugins');
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'sync_plugins' }) });
          await refreshState();
          showNotice('已触发双端插件清单同步与自适应检查', 'success');
        } catch (error) {
          showNotice(error.message || String(error), 'error');
        } finally {
          setBusy('');
        }
      }

      async function setPluginOverride(name, mode) {
        await doAction({ action: 'plugin_override', name, mode }, '插件适配策略已更新');
        await refreshState();
      }

      async function togglePluginInstallOrEnable(item, enabled) {
        if (!item.localInstalled) {
          await doAction({ action: 'plugin_override', name: item.name, mode: 'force-on' }, '已开始安装并启用 ' + item.name);
        } else {
          await doAction({ action: 'plugin_toggle', name: item.name, enabled }, (enabled ? '已启用 ' : '已禁用 ') + item.name);
        }
        await refreshState();
      }

      async function setSkillOverride(name, value) {
        const platforms = value === 'all' ? ['win32', 'linux'] : value === 'win32' ? ['win32'] : value === 'linux' ? ['linux'] : null;
        await doAction({ action: 'skill_override', name, platforms }, '技能平台适配策略已更新');
        await refreshState();
      }

      const folders = snap ? snap.folders || [] : [];
      const filteredSkills = useMemo(() => {
        const list = snap ? snap.skills || [] : [];
        const q = skillQuery.trim().toLowerCase();
        if (!q) return list;
        return list.filter((s) => (s.name + ' ' + (s.description || '')).toLowerCase().includes(q));
      }, [snap, skillQuery]);
      const status = snap ? snap.status || {} : {};
      const online = Boolean(status.online);
      const tokenMissing = status.tokenConfigured === false || status.status === 'token-missing';
      const history = snap ? snap.history || { pending: 0, ready: 0, remoteTotal: 0 } : { pending: 0, ready: 0, remoteTotal: 0 };
      const progressPercent = history.remoteTotal > 0 ? Math.round(((history.remoteTotal - history.pending) / history.remoteTotal) * 100) : 100;

      if (!open) return null;

      const navItems = [
        { id: 'memory', label: '记忆', count: snap && typeof snap.counts.memory === 'number' ? snap.counts.memory : null, onClick: () => { setResourceTab('memory'); setMemoryPreview(null); setEditingDoc(null); } },
        { id: 'skills', label: '技能', count: snap && typeof snap.counts.skills === 'number' ? snap.counts.skills : null, onClick: () => { setResourceTab('skills'); setSkillPreview(null); setEditingDoc(null); } },
        { id: 'schedules', label: '定时任务', count: snap && typeof snap.counts.schedules === 'number' ? snap.counts.schedules : null, onClick: () => { setResourceTab('schedules'); setSkillPreview(null); setEditingDoc(null); } },
        { id: 'plugins', label: '插件', count: snap && typeof snap.counts.plugins === 'number' ? snap.counts.plugins : null, onClick: () => { setResourceTab('plugins'); setSkillPreview(null); setEditingDoc(null); } },
        { id: 'models', label: '第三方模型', count: snap && typeof snap.counts.models === 'number' ? snap.counts.models : null, onClick: () => { setResourceTab('models'); setSkillPreview(null); setEditingDoc(null); } },
        { id: 'nodes', label: '节点与配置', count: null, onClick: () => { setResourceTab('nodes'); setSkillPreview(null); setMemoryPreview(null); setEditingDoc(null); } },
      ];
      const activeNav = navItems.find((x) => x.id === resourceTab) || navItems[0];
      const topoText = (() => {
        const localPart = snap ? (snap.local.displayName || snap.local.instanceId) : '本机';
        const nodeList = (snap && Array.isArray(snap.nodes)) ? snap.nodes : (Array.isArray(status.nodes) ? status.nodes : []);
        const others = nodeList.filter((n) => n && (!snap || !snap.local || n.instanceId !== snap.local.instanceId));
        if (others.length === 0) return localPart + ' · 等待其他节点接入';
        if (others.length === 1) return localPart + ' ⇄ ' + (others[0].displayName || others[0].instanceId) + (others[0].online ? '' : '（离线）');
        const onlineCount = others.filter((n) => n.online).length;
        return localPart + ' ⇄ ' + onlineCount + '/' + others.length + ' 在线';
      })();
      const statusTooltip = status.lastError
        ? status.lastError
        : ('上次全量对齐：' + (status.lastSyncAt ? formatTime(status.lastSyncAt) : '—')
          + ' · 发送 ' + (status.framesSent || 0) + ' 帧 / ' + formatBytes(status.bytesSent || 0)
          + ' · 接收 ' + (status.framesReceived || 0) + ' 帧 / ' + formatBytes(status.bytesReceived || 0)
          + (status.bytesSaved ? (' · gzip 节省 ' + formatBytes(status.bytesSaved)) : ''));

      const navTitle = h('div', { className: 'dsh-sync-nav-title' },
        ICON_SVG(18),
        h('span', null, '同步中心')
      );

      const navRail = h('nav', { className: 'dsh-sync-nav', 'aria-label': '同步中心导航' },
        h('div', { className: 'dsh-sync-nav-list' },
          navItems.map((it) => h('button', {
            key: it.id,
            type: 'button',
            className: 'dsh-sync-nav-cell' + (resourceTab === it.id ? ' active' : ''),
            'aria-current': resourceTab === it.id ? 'page' : undefined,
            onClick: it.onClick,
          },
            h('span', { className: 'dsh-sync-nav-icon' }, NAV_ICON_SVG(it.id)),
            h('span', { className: 'dsh-sync-nav-label' }, it.label),
            it.count !== null ? h('span', { className: 'dsh-sync-nav-count' }, it.count) : null
          ))
        ),
        h('div', { className: 'dsh-sync-nav-footer' },
          h('div', { className: 'dsh-sync-nav-status', title: statusTooltip, 'aria-live': 'polite' },
            h('span', { className: 'dsh-sync-dot ' + statusTone(status.status, online) + (online ? ' pulse' : '') }),
            h('span', { className: 'dsh-sync-nav-status-text' },
              statusLabel(status.status) + (online ? (' · ' + (status.rttMs > 0 ? (status.rttMs + 'ms') : '实时')) : '')
            )
          ),
          h('div', { className: 'dsh-sync-nav-topo', title: topoText }, topoText),
          history.pending > 0 ? h('div', { className: 'dsh-sync-progress', title: '正在补齐 ' + history.pending + ' 个会话的历史' },
            h('span', { style: { width: Math.max(0, Math.min(100, progressPercent)) + '%' } })
          ) : null,
          h('div', { className: 'dsh-sync-nav-syncinfo', role: 'progressbar', 'aria-valuemin': 0, 'aria-valuemax': history.remoteTotal || 0, 'aria-valuenow': Math.max(0, (history.remoteTotal || 0) - history.pending), 'aria-label': '对端会话历史同步进度' },
            history.pending > 0
              ? '历史补齐 ' + ((history.remoteTotal || 0) - history.pending) + '/' + (history.remoteTotal || 0)
              : '历史已齐 · 对端 ' + (history.remoteTotal || 0) + ' 个会话'
          ),
          online
            ? h('button', { type: 'button', className: 'dsh-sync-btn small block', disabled: busy === 'sync_now', onClick: syncNow, title: '重新交换并集信息并补齐缺失历史' }, busy === 'sync_now' ? h('span', { className: 'dsh-sync-spinner' }) : null, '立即同步')
            : h('button', { type: 'button', className: 'dsh-sync-btn small block', disabled: busy === 'reconnect', onClick: reconnectNow, title: '立即重拨对端；token 或隧道修复后不必等待退避' }, busy === 'reconnect' ? h('span', { className: 'dsh-sync-spinner' }) : null, '重新连接')
        )
      );

      const header = h('header', { className: 'dsh-sync-header' },
        h('div', { className: 'dsh-sync-header-left' },
          h('div', { className: 'dsh-sync-header-title' }, activeNav.label),
          snap ? h('span', { className: 'dsh-sync-header-meta' }, '会话 ' + snap.counts.sessions + ' · 运行 ' + snap.counts.running + (snap.counts.sharedMemory ? (' · 共享记忆 ' + snap.counts.sharedMemory) : '')) : null
        ),
        h('div', { className: 'dsh-sync-header-right' },
          h('button', { type: 'button', className: 'dsh-sync-icon-btn', onClick: () => bus.setOpen(false), 'aria-label': '关闭同步中心', title: '关闭（Esc）' }, CLOSE_ICON_SVG())
        )
      );

      const banners = [];
      if (tokenMissing) {
        banners.push(h('div', { key: 'token', className: 'dsh-sync-banner warn' }, h('span', null, '⚠'),
          h('div', null,
            '固定 Token 尚未配置：请在两端凭据文件的 refs 下设置同一个 ' + (status.tokenRef || 'DSH_SYNC_TOKEN') + '（只填名称，不要写进配置或仓库）。当前状态：' + statusLabel(status.status) + '。',
            h('div', { style: { marginTop: 6 } },
              h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'reconnect', onClick: reconnectNow }, '配置好后重新连接')
            )
          )));
      } else if (!online && snap) {
        const offlineText = status.lastError
          ? '对端尚未连通：' + status.lastError + '（已重试 ' + (status.reconnectAttempt || 0) + ' 次）。本地已有 ' + snap.counts.sessions + ' 个会话缓存；隧道或 token 修好后会自动补齐并集与历史。'
          : '对端尚未连通，正在自动重连（已重试 ' + (status.reconnectAttempt || 0) + ' 次）。本地已有 ' + snap.counts.sessions + ' 个会话缓存；对端恢复后会自动补齐并集与历史。';
        banners.push(h('div', { key: 'offline', className: 'dsh-sync-banner ' + (status.lastError ? 'error' : 'warn') }, h('span', null, '⚠'),
          h('div', null, offlineText,
            h('div', { style: { marginTop: 6 } },
              h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'reconnect', onClick: reconnectNow }, busy === 'reconnect' ? '连接中…' : '立即重新连接')
            )
          )));
      }
      if (loadError) banners.push(h('div', { key: 'loaderr', className: 'dsh-sync-banner error' }, h('span', null, '⚠'), h('div', null, '读取同步中心失败：' + loadError + '。请刷新页面或检查 DSH 日志。')));

      const memoryList = snap ? snap.memory || [] : [];
      const skills = filteredSkills;
      const schedules = snap ? snap.schedules || [] : [];
      const resourceContent = resourceTab === 'memory'
        ? h(React.Fragment, null,
          h('div', { className: 'dsh-sync-resource-toolbar' },
            h('div', { className: 'hint' }, '共享记忆与自适应记忆自动全平台同步并注入上下文；点击列表右侧按钮可切换单条记忆的同步范围。'),
            h('div', { style: { display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' } },
              h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'sync-adaptable-mem', onClick: syncAdaptableMemoriesNow }, busy === 'sync-adaptable-mem' ? '同步中…' : '同步自适应记忆'),
              h('button', { type: 'button', className: 'dsh-sync-btn small primary', onClick: () => setMemoryForm((v) => Object.assign({}, v, { open: !v.open })) }, memoryForm.open ? '收起' : '＋ 新增共享记忆')
            )
          ),
          (() => {
            const gi = (snap && snap.globalInstructions) || {};
            const giOn = !snap || !snap.config || snap.config.syncGlobalInstructions !== false;
            const giActive = Boolean(memoryPreview && memoryPreview.kind === 'instructions');
            return h('div', {
              className: 'dsh-sync-prefs-card clickable' + (giActive ? ' active' : ''),
              title: '点击查看或编辑 ~/.dsh/AGENTS.md',
              onClick: () => openGlobalInstructions(false),
            },
              h('div', { className: 'dsh-sync-prefs-card-info' },
                h('div', { className: 'dsh-sync-prefs-card-title' },
                  h('span', { className: 'dsh-sync-dot ' + (giOn && gi.exists ? 'ok' : (giOn ? 'warn' : '')) }),
                  '全局工作指令（~/.dsh/AGENTS.md）',
                  h('span', { className: 'dsh-sync-badge ' + (giOn ? 'shared' : '') }, giOn ? (gi.exists ? '已同步' : '等待同步') : '已关闭')
                ),
                h('div', { className: 'dsh-sync-prefs-card-meta' },
                  gi.exists ? (formatBytes(gi.size || 0) + (gi.updatedBy ? (' · 来源 ' + gi.updatedBy) : '') + (gi.mtimeMs ? (' · 更新 ' + formatTime(gi.mtimeMs)) : '')) : '本机尚无 AGENTS.md，同步覆盖前自动备份'
                )
              ),
              h('div', { className: 'dsh-sync-prefs-card-actions', onClick: (e) => e.stopPropagation() },
                h('button', { type: 'button', className: 'dsh-sync-btn small', onClick: () => openGlobalInstructions(true) }, '编辑'),
                h('label', { className: 'dsh-sync-check', style: { margin: 0 } },
                  h('input', { type: 'checkbox', checked: giOn, onChange: (e) => toggleOrSyncGlobalInstructions(e.target.checked) }),
                  h('span', null, '启用')
                ),
                h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'sync-instr' || !giOn, onClick: () => toggleOrSyncGlobalInstructions(undefined) }, busy === 'sync-instr' ? '同步中…' : '立即同步')
              )
            );
          })(),
          memoryForm.open ? h('div', { className: 'dsh-sync-form-card' },
            h('div', { className: 'dsh-sync-form-row' },
              h('label', { className: 'dsh-sync-label' }, '标题', h('input', { className: 'dsh-sync-input', value: memoryForm.title, placeholder: '例如：项目约定', onChange: (e) => setMemoryForm(Object.assign({}, memoryForm, { title: e.target.value })) }))
            ),
            h('label', { className: 'dsh-sync-label' }, '内容（Markdown）', h('textarea', { className: 'dsh-sync-textarea', value: memoryForm.content, placeholder: '写入会实时出现在另一端，并进入两端会话上下文。', onChange: (e) => setMemoryForm(Object.assign({}, memoryForm, { content: e.target.value })) })),
            h('div', { className: 'dsh-sync-form-actions' },
              h('button', { type: 'button', className: 'dsh-sync-btn ghost small', onClick: () => setMemoryForm({ open: false, title: '', content: '' }) }, '取消'),
              h('button', { type: 'button', className: 'dsh-sync-btn primary small', disabled: busy === 'add_memory', onClick: submitMemory }, busy === 'add_memory' ? '写入中…' : '保存并同步')
            )
          ) : null,
          h('div', { className: 'dsh-sync-resource-split' + (memoryPreview ? ' has-preview' : '') },
            h('div', { className: 'dsh-sync-resource-list' },
              memoryList.length === 0 ? h('div', { className: 'dsh-sync-empty' }, '暂无记忆文件') : null,
              memoryList.map((item) => {
                const ad = item.adaptation || {};
                const isCross = Boolean(item.shared || item.crossPlatform || ad.crossPlatform);
                const isActive = Boolean(memoryPreview && memoryPreview.kind !== 'instructions' && memoryPreview.path === item.path);
                const ovBusy = busy === 'mem-ov:' + item.path;
                return h('div', {
                  key: item.path,
                  role: 'button',
                  tabIndex: 0,
                  className: 'dsh-sync-item' + (isActive ? ' active' : ''),
                  onClick: () => openMemory(item),
                  onKeyDown: (e) => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); openMemory(item); } },
                },
                  h('div', { className: 'dsh-sync-item-title' },
                    item.shared ? '共享记忆' : (item.hostId === (snap && snap.local.instanceId) ? '本机记忆' : '对端记忆'),
                    h('span', { className: 'dsh-sync-badge ' + (item.shared ? 'shared' : '') }, item.shared ? '共享' : item.hostId),
                    !item.shared ? h('button', {
                      type: 'button',
                      className: 'dsh-sync-mem-toggle' + (isCross ? ' on' : ''),
                      disabled: ovBusy,
                      style: { marginLeft: 'auto' },
                      title: isCross ? '点击切换为仅来源端注入' : '点击开启全平台同步并注入上下文',
                      onClick: (e) => { e.stopPropagation(); setMemoryOverride(item.path, isCross ? 'local-only' : 'all'); },
                    }, ovBusy ? '切换中…' : (isCross ? '✓ 全平台' : '仅来源端')) : null
                  ),
                  h('div', { className: 'dsh-sync-item-desc' }, item.path),
                  h('div', { className: 'dsh-sync-item-meta' },
                    h('span', null, formatBytes(item.size)),
                    h('span', null, formatTime(item.updatedAt)),
                    ad.badgeLabel ? h('span', { className: 'dsh-sync-badge' + (isCross ? ' shared' : (ad.mode === 'off' ? ' err' : '')), title: ad.reason }, ad.badgeLabel) : null
                  )
                );
              })
            ),
            h('div', { className: 'dsh-sync-resource-preview' },
              memoryPreview ? (() => {
                const isInstr = memoryPreview.kind === 'instructions';
                const canEdit = Boolean(isInstr || memoryPreview.editable || (memoryPreview.entry && memoryPreview.entry.shared));
                const isEditingThis = Boolean(editingDoc && editingDoc.path === memoryPreview.path && ((isInstr && editingDoc.kind === 'instructions') || (!isInstr && editingDoc.kind === 'memory')));
                const ad = memoryPreview.adaptation || {};
                return h(React.Fragment, null,
                  h('button', { type: 'button', className: 'dsh-sync-btn small ghost dsh-sync-mobile-back', style: { alignSelf: 'flex-start' }, onClick: () => { setEditingDoc(null); setMemoryPreview(null); } }, '← 返回列表'),
                  h('div', { className: 'dsh-sync-preview-head' },
                    h('h3', null, memoryPreview.path),
                    canEdit ? (
                      isEditingThis
                        ? h('div', { style: { display: 'flex', alignItems: 'center', gap: 6, flexWrap: 'wrap' } },
                          h('span', { style: { fontSize: 11, color: 'var(--dsw-alias-label-secondary)', fontVariantNumeric: 'tabular-nums' } }, (editingDoc.content || '').length + ' 字'),
                          h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: busy === 'save-doc', onClick: () => setEditingDoc(null) }, '取消'),
                          h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: busy === 'save-doc', onClick: saveEditingDoc }, busy === 'save-doc' ? '保存中…' : '保存并同步')
                        )
                        : h('button', {
                          type: 'button',
                          className: 'dsh-sync-btn small primary',
                          onClick: () => setEditingDoc({
                            kind: isInstr ? 'instructions' : 'memory',
                            path: memoryPreview.path,
                            content: memoryPreview.content || '',
                            originalContent: memoryPreview.content || '',
                          }),
                        }, '编辑')
                    ) : null
                  ),
                  h('div', { className: 'meta' },
                    isInstr
                      ? h('span', { className: 'dsh-sync-badge host' }, '全局工作指令')
                      : h('span', { className: 'dsh-sync-badge host' }, memoryPreview.entry && memoryPreview.entry.shared ? '共享记忆' : (memoryPreview.entry ? memoryPreview.entry.hostId : '')),
                    memoryPreview.entry && memoryPreview.entry.size ? h('span', null, formatBytes(memoryPreview.entry.size)) : null,
                    isInstr && memoryPreview.entry && memoryPreview.entry.updatedBy ? h('span', null, '来源：' + memoryPreview.entry.updatedBy) : null,
                    isInstr ? h('span', { className: 'dsh-sync-badge shared' }, '保存前自动备份') : null,
                    !isInstr && ad.badgeLabel ? h('span', { className: 'dsh-sync-badge' + (ad.crossPlatform ? ' shared' : '') }, ad.badgeLabel) : null,
                    !isInstr && !(memoryPreview.entry && memoryPreview.entry.shared)
                      ? h('select', {
                        className: 'dsh-sync-select',
                        style: { width: 'auto', height: 24, fontSize: 11, padding: '1px 6px' },
                        value: ad.overrideMode || 'auto',
                        disabled: busy === 'mem-ov:' + memoryPreview.path,
                        title: '设置此记忆的跨平台同步与上下文注入策略',
                        onChange: (e) => setMemoryOverride(memoryPreview.path, e.target.value),
                      },
                        h('option', { value: 'auto' }, '自动适配'),
                        h('option', { value: 'all' }, '全平台同步'),
                        h('option', { value: 'local-only' }, '仅来源主机'),
                        h('option', { value: 'off' }, '不注入上下文')
                      )
                      : null,
                    !isInstr && !isEditingThis && memoryPreview.entry && memoryPreview.entry.shared
                      ? h('button', { type: 'button', className: 'dsh-sync-btn danger small', onClick: () => deleteMemory(memoryPreview.path) }, '删除共享记忆')
                      : null
                  ),
                  !isInstr && ad.reason ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-label-secondary)', marginBottom: 8 } }, '适配说明：' + ad.reason) : null,
                  isEditingThis
                    ? h('textarea', {
                      className: 'dsh-sync-editor',
                      value: editingDoc.content,
                      spellCheck: false,
                      onChange: (e) => setEditingDoc((prev) => (prev ? Object.assign({}, prev, { content: e.target.value }) : prev)),
                    })
                    : h('pre', null, memoryPreview.content || '（空文件）')
                );
              })() : h('div', { className: 'dsh-sync-empty' }, '选择左侧「全局工作指令」或记忆文件查看/编辑内容。\n自适应记忆已自动全平台同步；可随时用按钮切换单条同步范围。')
            )
          )
        )
        : resourceTab === 'skills'
          ? h(React.Fragment, null,
            h('div', { className: 'dsh-sync-resource-toolbar' },
              h('div', { className: 'hint' }, '技能并集按主机文本资产同步到各自的 $DSH_HOME/skills；本机原有技能不被覆盖，平台不匹配的技能仍保留但标记为未启用。'),
              h('input', { className: 'dsh-sync-input', style: { width: 220 }, value: skillQuery, placeholder: '搜索技能名或描述…', onChange: (e) => setSkillQuery(e.target.value) })
            ),
            h('div', { className: 'dsh-sync-resource-split' + (skillPreview ? ' has-preview' : '') },
              h('div', { className: 'dsh-sync-resource-list' },
                skills.length === 0 ? h('div', { className: 'dsh-sync-empty' }, '没有匹配的技能') : null,
                skills.map((item) => h('button', { key: item.name, type: 'button', className: 'dsh-sync-item' + (skillPreview && skillPreview.name === item.name ? ' active' : ''), onClick: () => openSkill(item) },
                  h('div', { className: 'dsh-sync-item-title' }, item.name, h('span', { className: 'dsh-sync-badge ' + (item.activeOnThisHost ? 'shared' : 'warn') }, item.activeOnThisHost ? '本机可用' : '平台不适用')),
                  h('div', { className: 'dsh-sync-item-desc' }, item.description),
                  h('div', { className: 'dsh-sync-item-meta' }, h('span', { className: 'dsh-sync-badge host' }, item.sourceHost === (snap && snap.local.instanceId) ? '本机来源' : '对端来源'), h('span', null, platformText(item.platforms)), h('span', null, item.fileCount + ' 个文本文件'), h('span', null, formatBytes(item.size)))
                ))
              ),
              h('div', { className: 'dsh-sync-resource-preview' },
                skillPreview ? h(React.Fragment, null,
                  h('button', { type: 'button', className: 'dsh-sync-btn small ghost dsh-sync-mobile-back', onClick: () => setSkillPreview(null) }, '← 返回列表'),
                  h('h3', null, skillPreview.name),
                  h('div', { className: 'meta' },
                    h('span', { className: 'dsh-sync-badge host' }, platformText(skillPreview.meta.platforms)),
                    h('span', null, '来源：' + skillPreview.meta.sourceHost),
                    h('span', null, formatBytes(skillPreview.meta.size)),
                    h('span', null, formatTime(skillPreview.meta.updatedAt)),
                    (() => {
                      const sk = (snap && Array.isArray(snap.skills)) ? snap.skills.find((x) => x.name === skillPreview.name) : null;
                      const curVal = sk && Array.isArray(sk.overridePlatforms) && sk.overridePlatforms.length > 0
                        ? (sk.overridePlatforms.includes('win32') && sk.overridePlatforms.includes('linux') ? 'all' : sk.overridePlatforms[0])
                        : 'auto';
                      return h('select', {
                        className: 'dsh-sync-select',
                        style: { width: 'auto', height: 24, fontSize: 11, padding: '1px 6px' },
                        value: curVal,
                        title: '覆盖此技能的适用平台（不兼容时本机自动跳过物化）',
                        onChange: (e) => setSkillOverride(skillPreview.name, e.target.value),
                      },
                        h('option', { value: 'auto' }, '自动识别'),
                        h('option', { value: 'all' }, '全平台'),
                        h('option', { value: 'win32' }, '仅 Windows'),
                        h('option', { value: 'linux' }, '仅 Linux')
                      );
                    })()
                  ),
                  (() => {
                    const sk = (snap && Array.isArray(snap.skills)) ? snap.skills.find((x) => x.name === skillPreview.name) : null;
                    return sk && sk.adaptation && sk.adaptation.reason ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-label-secondary)', marginBottom: 8 } }, '适配说明：' + sk.adaptation.reason) : null;
                  })(),
                  h('pre', null, (skillPreview.files.find((f) => f.path === 'SKILL.md') || { content: '（未找到 SKILL.md）' }).content)
                ) : h('div', { className: 'dsh-sync-empty' }, '选择左侧技能查看 SKILL.md 正文。\n两端技能会自动写入各自 $DSH_HOME/skills，路径已按当前主机重写；不兼容平台会自动跳过物化。')
              )
            )
          )
          : resourceTab === 'plugins'
          ? (() => {
            const pluginList = (snap && Array.isArray(snap.plugins)) ? snap.plugins : [];
            const hp = (snap && snap.local && snap.local.hostProfile) || {};
            const vp = typeof window !== 'undefined' ? (window.innerWidth <= 640 ? '手机竖屏 (' + window.innerWidth + 'px)' : window.innerWidth <= 900 ? '窄屏 (' + window.innerWidth + 'px)' : '宽屏 (' + window.innerWidth + 'px)') : '未知';
            return h(React.Fragment, null,
              h('div', { className: 'dsh-sync-resource-toolbar' },
                h('div', { className: 'hint' },
                  '自动双向同步两端已安装插件（npm / 本地源码），并按系统与屏幕形态自适应启停。当前端：' + (hp.profileLabel || '本机') + ' · 视口：' + vp + '。'
                ),
                h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: busy === 'sync_plugins', onClick: syncPluginsNow }, busy === 'sync_plugins' ? '同步中…' : '立即同步插件')
              ),
              h('div', { className: 'dsh-sync-resource-list', style: { width: '100%', flex: 1 } },
                pluginList.length === 0
                  ? h('div', { className: 'dsh-sync-empty' }, '尚未检测到第三方已安装插件。点击「立即同步插件」扫描并拉取对端插件。')
                  : pluginList.map((item) => {
                    const ad = item.adaptation || {};
                    const localStatus = item.localInstalled
                      ? (item.localEnabled ? '本机已启用' : '本机已安装（未启用）')
                      : (ad.platformOk === false ? '本机系统不适用' : '本机未安装');
                    const peerStatus = item.peerInstalled
                      ? (item.peerEnabled ? '对端已启用' : '对端已安装')
                      : '仅本机';
                    return h('div', { key: item.name, className: 'dsh-sync-schedule' },
                      h('div', { className: 'dsh-sync-schedule-top' },
                        h('span', { className: 'dsh-sync-dot ' + (item.localEnabled ? 'ok' : item.localInstalled ? 'warn' : '') }),
                        h('span', { className: 'dsh-sync-schedule-title' }, item.name + (item.version ? (' @' + item.version) : '')),
                        h('span', { className: 'dsh-sync-badge host' }, item.sourceType === 'npm' ? 'npm 包' : '本地源码'),
                        h('span', { className: 'dsh-sync-badge ' + (item.localEnabled ? 'shared' : 'warn') }, localStatus),
                        h('span', { className: 'dsh-sync-badge' }, peerStatus)
                      ),
                      item.description ? h('div', { className: 'dsh-sync-item-desc' }, item.description) : null,
                      h('div', { className: 'dsh-sync-item-meta' },
                        ad.platformLabel ? h('span', { className: 'dsh-sync-badge' }, '系统：' + ad.platformLabel) : null,
                        ad.surfaceLabel ? h('span', { className: 'dsh-sync-badge' }, '形态：' + ad.surfaceLabel) : null,
                        ad.viewportLabel ? h('span', { className: 'dsh-sync-badge' }, '分辨率：' + ad.viewportLabel) : null,
                        ad.dshEngine ? h('span', { className: 'dsh-sync-badge' }, 'DSH 要求：' + ad.dshEngine) : null,
                        ad.dshVersionOk === false ? h('span', { className: 'dsh-sync-badge err' }, 'DSH 版本不兼容') : null,
                        item.filesCount ? h('span', null, item.filesCount + ' 个文件') : null,
                        item.size ? h('span', null, formatBytes(item.size)) : null
                      ),
                      ad.dshVersionOk === false && ad.installBlockedReason ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-state-error-primary)' } }, '版本拦截：' + ad.installBlockedReason) : null,
                      ad.reason ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-label-secondary)' } }, '适配策略：' + ad.reason) : null,
                      item.lastInstallError ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-state-error-primary)' } }, '最近同步错误：' + item.lastInstallError) : null,
                      h('div', { className: 'dsh-sync-schedule-actions' },
                        h('select', {
                          className: 'dsh-sync-select',
                          style: { width: 'auto', height: 26, fontSize: 11 },
                          value: item.overrideMode || 'auto',
                          disabled: Boolean(busy),
                          onChange: (e) => setPluginOverride(item.name, e.target.value),
                        },
                          h('option', { value: 'auto' }, '自动适配'),
                          h('option', { value: 'force-on' }, '本机强制启用'),
                          h('option', { value: 'force-off' }, '本机强制禁用')
                        ),
                        !item.localInstalled
                          ? h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: Boolean(busy), onClick: () => togglePluginInstallOrEnable(item, true) }, '安装到本机')
                          : h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: Boolean(busy), onClick: () => togglePluginInstallOrEnable(item, !item.localEnabled) }, item.localEnabled ? '本机禁用' : '本机启用')
                      )
                    );
                  })
              )
            );
          })()
        : resourceTab === 'nodes'
          ? h('div', { className: 'dsh-sync-settings-scroll' },
            h(SyncSettingsForm, { compact: true, onNotify: showNotice, onSaved: async () => { await refreshState(); } })
          )
        : resourceTab === 'models'
            ? h(React.Fragment, null,
              h('div', { className: 'dsh-sync-resource-toolbar' },
                h('div', { className: 'hint' }, '自动双向同步两端 cordis.patch.yml 中的第三方 API 模型配置（llm-pi-ai）及对应 API Key 凭据；本机回环地址（127.0.0.1）与对端外网地址自动保留不互覆。'),
                h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: busy === 'sync-models', onClick: syncModelsNow }, busy === 'sync-models' ? '同步中…' : '立即同步模型')
              ),
              (() => {
                const gp = (snap && snap.globalModelPrefs) || {};
                const gpOn = !snap || !snap.config || snap.config.syncGlobalModelPrefs !== false;
                const defTxt = gp.defaultModel ? (gp.defaultModel.provider + '/' + gp.defaultModel.model + (gp.defaultModel.reasoningEffort ? (' · ' + gp.defaultModel.reasoningEffort) : '')) : '未设置';
                const auxModel = gp.auxiliaryModel && gp.auxiliaryModel.model;
                const auxTxt = typeof auxModel === 'string' ? auxModel : (auxModel && auxModel.provider ? (auxModel.provider + '/' + auxModel.model) : '自动');
                return h('div', { className: 'dsh-sync-prefs-card' },
                  h('div', { className: 'dsh-sync-prefs-card-info' },
                    h('div', { className: 'dsh-sync-prefs-card-title' },
                      h('span', { className: 'dsh-sync-dot ' + (gpOn && gp.defaultModel ? 'ok' : (gpOn ? 'warn' : '')) }),
                      '全局默认模型 & 辅助模型',
                      h('span', { className: 'dsh-sync-badge ' + (gpOn ? 'shared' : '') }, gpOn ? '自动同步' : '已关闭')
                    ),
                    h('div', { className: 'dsh-sync-prefs-card-meta' },
                      '默认：' + defTxt + ' · 辅助：' + auxTxt + (gp.updatedBy ? (' · 来源 ' + gp.updatedBy) : '')
                    )
                  ),
                  h('label', { className: 'dsh-sync-check', style: { margin: 0 } },
                    h('input', { type: 'checkbox', checked: gpOn, onChange: (e) => toggleOrSyncGlobalModelPrefs(e.target.checked) }),
                    h('span', null, '启用')
                  ),
                  h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'sync-model-prefs' || !gpOn, onClick: () => toggleOrSyncGlobalModelPrefs(undefined) }, busy === 'sync-model-prefs' ? '同步中…' : '立即同步')
                );
              })(),
              h('div', { className: 'dsh-sync-resource-list', style: { width: '100%', flex: 1 } },
                (!snap || !Array.isArray(snap.models) || snap.models.length === 0)
                  ? h('div', { className: 'dsh-sync-empty' }, '当前尚未检测到第三方 API 模型提供方。')
                  : snap.models.map((item) => h('div', { key: item.id, className: 'dsh-sync-schedule' },
                    h('div', { className: 'dsh-sync-schedule-top' },
                      h('span', { className: 'dsh-sync-dot ' + (item.hasApiKey ? 'ok' : 'warn') }),
                      h('span', { className: 'dsh-sync-schedule-title' }, (item.displayName || item.id) + (item.displayName && item.displayName !== item.id ? ' (' + item.id + ')' : '')),
                      h('span', { className: 'dsh-sync-badge host' }, item.api || 'custom'),
                      h('span', { className: 'dsh-sync-badge ' + (item.hasApiKey ? 'shared' : 'warn') }, item.hasApiKey ? '已配置密钥' : '未配置密钥'),
                      h('span', { className: 'dsh-sync-badge' }, (item.modelCount || 0) + ' 个模型')
                    ),
                    h('div', { className: 'dsh-sync-item-meta' },
                      item.baseURL ? h('span', null, item.baseURL) : null,
                      item.baseURL ? h('span', { className: 'dsh-sync-badge' }, /127\.0\.0\.1|localhost/.test(item.baseURL) ? '本机回环直连' : '跨网访问') : null,
                      item.apiKeyEnv ? h('span', null, '凭据: ' + item.apiKeyEnv) : null,
                      item.originHost ? h('span', null, '最近变更: ' + item.originHost) : null,
                      item.updatedAt ? h('span', null, formatTime(item.updatedAt)) : null
                    ),
                    Array.isArray(item.models) && item.models.length > 0
                      ? h('div', { style: { display: 'flex', flexWrap: 'wrap', gap: 5, marginTop: 4 } },
                        item.models.map((m) => h('span', { key: m.id, className: 'dsh-sync-badge', title: m.id }, m.name || m.id))
                      )
                      : null
                  ))
              )
            )
            : h(React.Fragment, null,
              h('div', { className: 'dsh-sync-resource-toolbar' },
                h('div', { className: 'hint' }, '定时任务只由所属主机执行一次，另一端只读镜像并显示状态；在任一端新建时，选择目标文件夹即可交给对应主机。'),
                h('button', { type: 'button', className: 'dsh-sync-btn small primary', onClick: () => setScheduleForm((v) => Object.assign({}, v, { open: !v.open })) }, scheduleForm.open ? '收起' : '＋ 新建定时任务')
              ),
              scheduleForm.open ? h('div', { className: 'dsh-sync-form-card' },
                h('div', { className: 'dsh-sync-form-row' },
                  h('label', { className: 'dsh-sync-label' }, '执行文件夹 / 主机', h('select', { className: 'dsh-sync-select', value: scheduleForm.folderKey, onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { folderKey: e.target.value })) }, folders.map((f) => h('option', { key: f.key, value: f.key }, f.title + ' · ' + f.hostLabel)))),
                  h('label', { className: 'dsh-sync-label' }, '规则', h('select', { className: 'dsh-sync-select', value: scheduleForm.kind, onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { kind: e.target.value })) }, h('option', { value: 'daily' }, '每天'), h('option', { value: 'every' }, '每隔 N 秒'), h('option', { value: 'after' }, 'N 秒后执行一次'))),
                  scheduleForm.kind === 'daily' ? h('label', { className: 'dsh-sync-label' }, '时间（HH:MM）', h('input', { className: 'dsh-sync-input', value: scheduleForm.time, placeholder: '09:00', onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { time: e.target.value })) })) : null,
                  scheduleForm.kind === 'every' ? h('label', { className: 'dsh-sync-label' }, '间隔（秒，≥10）', h('input', { className: 'dsh-sync-input', type: 'number', min: 10, value: scheduleForm.everySeconds, onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { everySeconds: e.target.value })) })) : null,
                  scheduleForm.kind === 'after' ? h('label', { className: 'dsh-sync-label' }, '延迟（秒）', h('input', { className: 'dsh-sync-input', type: 'number', min: 1, value: scheduleForm.afterSeconds, onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { afterSeconds: e.target.value })) })) : null
                ),
                h('div', { className: 'dsh-sync-form-row' },
                  h('label', { className: 'dsh-sync-label' }, '标题', h('input', { className: 'dsh-sync-input', value: scheduleForm.title, maxLength: 120, placeholder: '例如：每日巡检', onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { title: e.target.value })) }))
                ),
                h('label', { className: 'dsh-sync-label' }, '执行内容', h('textarea', { className: 'dsh-sync-textarea', value: scheduleForm.prompt, placeholder: '到点后在该文件夹新建会话并执行这段内容。', onChange: (e) => setScheduleForm(Object.assign({}, scheduleForm, { prompt: e.target.value })) })),
                h('div', { className: 'dsh-sync-form-actions' },
                  h('button', { type: 'button', className: 'dsh-sync-btn ghost small', onClick: () => setScheduleForm((v) => Object.assign({}, v, { open: false })) }, '取消'),
                  h('button', { type: 'button', className: 'dsh-sync-btn primary small', disabled: busy === 'create_schedule', onClick: submitSchedule }, busy === 'create_schedule' ? '创建中…' : '创建并同步')
                )
              ) : null,
              h('div', { className: 'dsh-sync-resource-list', style: { width: '100%', flex: 1 } },
                schedules.length === 0 ? h('div', { className: 'dsh-sync-empty' }, '还没有定时任务。点击「＋ 新建定时任务」会在目标主机的对应文件夹里创建真实 DSH 定时任务，另一端立即出现镜像。') : null,
                schedules.map((item) => h('div', { key: item.key, className: 'dsh-sync-schedule' },
                  h('div', { className: 'dsh-sync-schedule-top' },
                    h('span', { className: 'dsh-sync-dot ' + (item.status === 'active' ? 'ok' : item.status === 'paused' ? 'warn' : '') }),
                    h('span', { className: 'dsh-sync-schedule-title' }, item.title || '未命名定时任务'),
                    h('span', { className: 'dsh-sync-badge host' }, '执行于 ' + (item.hostLabel || item.hostId)),
                    h('span', { className: 'dsh-sync-badge ' + (item.status === 'active' ? 'shared' : 'warn') }, item.status === 'active' ? '运行中' : item.status === 'paused' ? '已暂停' : '已结束')
                  ),
                  h('div', { className: 'dsh-sync-item-meta' }, h('span', null, item.timingLabel || item.kind), item.adaptation && item.adaptation.targetLabel ? h('span', { className: 'dsh-sync-badge' }, item.adaptation.targetLabel) : null, item.adaptation && item.adaptation.warning ? h('span', { className: 'dsh-sync-badge warn', title: item.adaptation.warning }, '跨系统兼容提示') : null, item.scheduledAt ? h('span', null, '下次 ' + formatTime(Date.parse(item.scheduledAt))) : null, item.executionActive ? h('span', { className: 'dsh-sync-badge warn' }, '正在投递') : null, item.lastDelivery ? h('span', null, '上次投递 ' + formatTime(Date.parse(item.lastDelivery.deliveredAt))) : null),
                  item.adaptation && item.adaptation.warning ? h('div', { style: { fontSize: 11, color: 'var(--dsw-alias-state-warn-primary)' } }, '⚠ ' + item.adaptation.warning) : null,
                  h('div', { className: 'dsh-sync-schedule-prompt' }, item.prompt || ''),
                  h('div', { className: 'dsh-sync-schedule-actions' },
                    h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: Boolean(busy), onClick: () => scheduleOp(item, 'run') }, '立即运行'),
                    item.status === 'active' ? h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: Boolean(busy), onClick: () => scheduleOp(item, 'pause') }, '暂停') : null,
                    item.status === 'paused' ? h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: Boolean(busy), onClick: () => scheduleOp(item, 'resume') }, '恢复') : null,
                    h('button', { type: 'button', className: 'dsh-sync-btn small danger', disabled: Boolean(busy), onClick: () => scheduleOp(item, 'delete') }, '删除'),
                    h('span', { className: 'dsh-sync-badge' }, '仅由 ' + (item.hostLabel || item.hostId) + ' 执行 · 对端只读')
                  )
                ))
              )
            );
      const detail = h('section', { className: 'dsh-sync-resources' }, resourceContent);

      return h('div', { className: 'dsh-sync-overlay', role: 'presentation' },
        h('div', { className: 'dsh-sync-mask', 'aria-hidden': true, onMouseDown: () => bus.setOpen(false) }),
        h('section', {
          className: 'dsh-sync-panel',
          role: 'dialog',
          'aria-modal': 'true',
          'aria-label': 'DSH 多节点同步中心',
          tabIndex: -1,
          ref: panelRef,
          onKeyDown: (e) => {
            if (e.key !== 'Tab') return;
            const panel = panelRef.current;
            if (!panel) return;
            const focusables = [...panel.querySelectorAll('button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])')]
              .filter((el) => !el.disabled && el.offsetParent !== null);
            if (focusables.length === 0) return;
            const first = focusables[0];
            const last = focusables[focusables.length - 1];
            if (e.shiftKey && document.activeElement === first) { e.preventDefault(); last.focus(); }
            else if (!e.shiftKey && document.activeElement === last) { e.preventDefault(); first.focus(); }
          },
        },
          navTitle,
          header,
          navRail,
          h('div', { className: 'dsh-sync-options' },
            banners,
            h('div', { className: 'dsh-sync-body' },
              loading && !snap ? h('div', { className: 'dsh-sync-loading' }, h('span', { className: 'dsh-sync-spinner' }), '正在连接同步中心…')
                : h('div', { className: 'dsh-sync-main' }, detail)
            )
          ),
          h('div', { className: 'dsh-sync-mobile-footer' },
            h('div', { className: 'dsh-sync-mobile-footer-info', title: statusTooltip },
              h('span', { className: 'dsh-sync-dot ' + statusTone(status.status, online) + (online ? ' pulse' : '') }),
              h('span', { className: 'dsh-sync-mobile-footer-text' },
                statusLabel(status.status) + (online ? (' · ' + (status.rttMs > 0 ? (status.rttMs + 'ms') : '实时')) : ''),
                h('span', { className: 'dsh-sync-mobile-footer-sub' }, ' · ' + topoText)
              )
            ),
            online
              ? h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'sync_now', onClick: syncNow }, busy === 'sync_now' ? h('span', { className: 'dsh-sync-spinner' }) : null, '立即同步')
              : h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busy === 'reconnect', onClick: reconnectNow }, busy === 'reconnect' ? h('span', { className: 'dsh-sync-spinner' }) : null, '重新连接')
          ),
          notice ? h('div', { className: 'dsh-sync-notice ' + (notice.tone || ''), role: 'status', 'aria-live': 'polite' }, h('span', null, notice.tone === 'error' ? '⚠' : notice.tone === 'success' ? '✓' : 'ℹ'), h('span', null, notice.message)) : null
        )
      );
    }

    let pluginCtx = null;
    const lastAppliedRunning = new Map();
    let applyingNativeRunning = false;
    let folderObserver = null;
    let decorateRaf = 0;

    function getNativeSessionObj(sessionsSvc, sessionId) {
      if (!sessionsSvc || !sessionId) return null;
      try {
        if (sessionsSvc.sessions && typeof sessionsSvc.sessions.get === 'function') {
          const obj = sessionsSvc.sessions.get(sessionId);
          if (obj) return obj;
        }
      } catch (_) { /* ignore */ }
      try {
        if (typeof sessionsSvc.resolve === 'function') {
          const obj = sessionsSvc.resolve(sessionId);
          if (obj) return obj;
        }
      } catch (_) { /* ignore */ }
      return null;
    }

    function getSessionStatusSvc(ctx) {
      if (!ctx) return null;
      try {
        if (ctx.get) {
          const svc = ctx.get('uiSession.sessionStatus');
          if (svc) return svc;
        }
      } catch (_) { /* ignore */ }
      try {
        if (ctx.uiSession && ctx.uiSession.sessionStatus) return ctx.uiSession.sessionStatus;
      } catch (_) { /* ignore */ }
      return null;
    }

    function applyRunningToNative(sessionsSvc, statusSvc, sessionId, running) {
      if (!sessionId) return;
      if (sessionsSvc) {
        if (typeof sessionsSvc.handleSessionStatus === 'function') {
          try { sessionsSvc.handleSessionStatus(sessionId, running); } catch (_) { /* fallback below */ }
        } else {
          const obj = getNativeSessionObj(sessionsSvc, sessionId);
          if (obj && typeof obj.handleRunning === 'function') {
            try { obj.handleRunning(running); } catch (_) { /* ignore */ }
          }
          try {
            if (sessionsSvc.list && typeof sessionsSvc.list.apply === 'function') {
              sessionsSvc.list.apply({ type: 'status', sessionId, running });
            }
          } catch (_) { /* ignore */ }
        }
      }
      if (statusSvc && typeof statusSvc.observeRunning === 'function') {
        try { statusSvc.observeRunning(sessionId, running); } catch (_) { /* ignore */ }
      }
    }

    function syncNativeRunningState(ctx, storeView) {
      if (!ctx || !storeView || !storeView.snap || applyingNativeRunning) return;
      const sessionsSvc = ctx.get && ctx.get('sessions');
      if (!sessionsSvc) return;
      const statusSvc = getSessionStatusSvc(ctx);
      const listSnap = sessionsSvc.list && typeof sessionsSvc.list.getSnapshot === 'function' ? sessionsSvc.list.getSnapshot() : null;
      const statusSnap = statusSvc && typeof statusSvc.getSnapshot === 'function' ? statusSvc.getSnapshot() : null;
      const localId = storeView.snap.local && storeView.snap.local.instanceId;
      applyingNativeRunning = true;
      try {
        const seenRemote = new Set();
        const byId = storeView.sessionsById || {};
        for (const id of Object.keys(byId)) {
          const rs = byId[id];
          if (!rs || !rs.hostId || rs.hostId === localId) continue;
          seenRemote.add(id);
          const nodeOnline = isNodeOnline(storeView.snap, rs.hostId);
          const running = Boolean(nodeOnline && (rs.running || (storeView.streams && storeView.streams[id] && storeView.streams[id].active)));
          if (nodeOnline && Array.isArray(rs.runningSubagentIds)) {
            for (const childId of rs.runningSubagentIds) {
              if (!childId || typeof childId !== 'string') continue;
              seenRemote.add(childId);
              const cPrev = lastAppliedRunning.get(childId) === true;
              const cRowRunning = listSnap && listSnap.byId && listSnap.byId[childId] ? Boolean(listSnap.byId[childId].running) : undefined;
              if (!cPrev || cRowRunning === false) {
                applyRunningToNative(sessionsSvc, statusSvc, childId, true);
                lastAppliedRunning.set(childId, true);
              }
            }
          }
          const prev = lastAppliedRunning.get(id) === true;
          const listRowRunning = listSnap && listSnap.byId && listSnap.byId[id] ? Boolean(listSnap.byId[id].running) : undefined;
          const sessionObj = getNativeSessionObj(sessionsSvc, id);
          const objRunning = sessionObj && typeof sessionObj.getSnapshot === 'function' ? Boolean(sessionObj.getSnapshot().running) : undefined;
          const statusEntry = statusSnap && typeof statusSnap.get === 'function' ? statusSnap.get(id) : undefined;
          const statusRunning = statusEntry && typeof statusEntry.running === 'boolean' ? statusEntry.running : undefined;
          const mismatch = (prev !== running)
            || (listRowRunning !== undefined && listRowRunning !== running)
            || (objRunning !== undefined && objRunning !== running)
            || (statusRunning !== undefined && statusRunning !== running);
          if (!mismatch) continue;
          applyRunningToNative(sessionsSvc, statusSvc, id, running);
          if (running) lastAppliedRunning.set(id, true);
          else lastAppliedRunning.delete(id);
        }
        for (const id of [...lastAppliedRunning.keys()]) {
          if (!seenRemote.has(id)) {
            applyRunningToNative(sessionsSvc, statusSvc, id, false);
            lastAppliedRunning.delete(id);
          }
        }
      } finally {
        applyingNativeRunning = false;
      }
    }

    function resolveFolderBadgeInfo(title, titleMap) {
      const norm = String(title || '').replace(/\s+/g, '').toLowerCase();
      if (!norm) return null;
      return (titleMap && titleMap.has(norm)) ? titleMap.get(norm) : null;
    }

    function setHostBadgeAttr(el, info) {
      if (!el) return;
      if (info && info.label) {
        if (el.getAttribute('data-dsh-sync-badge') !== info.label) el.setAttribute('data-dsh-sync-badge', info.label);
        const color = info.color || 'blue';
        if (el.getAttribute('data-dsh-sync-color') !== color) el.setAttribute('data-dsh-sync-color', color);
        if (info.isLocal) {
          if (el.getAttribute('data-dsh-sync-local') !== '1') el.setAttribute('data-dsh-sync-local', '1');
        } else if (el.hasAttribute('data-dsh-sync-local')) {
          el.removeAttribute('data-dsh-sync-local');
        }
        if (info.locked) {
          if (el.getAttribute('data-dsh-sync-locked') !== '1') el.setAttribute('data-dsh-sync-locked', '1');
        } else if (el.hasAttribute('data-dsh-sync-locked')) {
          el.removeAttribute('data-dsh-sync-locked');
        }
        if (info.icon) {
          if (el.getAttribute('data-dsh-sync-icon') !== info.icon) el.setAttribute('data-dsh-sync-icon', info.icon);
        } else if (el.hasAttribute('data-dsh-sync-icon')) {
          el.removeAttribute('data-dsh-sync-icon');
        }
      } else {
        if (el.hasAttribute('data-dsh-sync-badge')) el.removeAttribute('data-dsh-sync-badge');
        if (el.hasAttribute('data-dsh-sync-color')) el.removeAttribute('data-dsh-sync-color');
        if (el.hasAttribute('data-dsh-sync-local')) el.removeAttribute('data-dsh-sync-local');
        if (el.hasAttribute('data-dsh-sync-locked')) el.removeAttribute('data-dsh-sync-locked');
        if (el.hasAttribute('data-dsh-sync-icon')) el.removeAttribute('data-dsh-sync-icon');
      }
    }

    function resolveClientBadgeMap(nodes) {
      const map = new Map();
      if (!Array.isArray(nodes)) return map;
      const pcNodes = [];
      for (const n of nodes) {
        if (!n || !n.instanceId) continue;
        const raw = String(n.badgeLabel || '').trim();
        const fallback = String(n.displayName || n.instanceId || '').trim().slice(0, 8) || String(n.instanceId);
        const isGenericPc = /^pc$/i.test(raw) || (!raw && String(n.instanceId).toLowerCase() === 'pc');
        if (isGenericPc) pcNodes.push(n);
        else map.set(n.instanceId, raw || fallback);
      }
      pcNodes.sort((a, b) => String(a.instanceId).localeCompare(String(b.instanceId)));
      if (pcNodes.length === 1) map.set(pcNodes[0].instanceId, 'PC');
      else pcNodes.forEach((n, idx) => map.set(n.instanceId, 'PC' + (idx + 1)));
      return map;
    }

    function decorateWorkspaceFolders() {
      if (typeof document === 'undefined') return;
      const titleMap = new Map();
      const nodeMap = new Map();
      const snap = syncStore && syncStore.snap;
      const localId = (snap && snap.local && snap.local.instanceId) || '';
      const locked = Boolean(snap && snap.status && snap.status.lockWorkspaceFolders);
      const nodes = (snap && Array.isArray(snap.nodes)) ? snap.nodes : ((snap && snap.status && Array.isArray(snap.status.nodes)) ? snap.status.nodes : []);
      const clientBadgeMap = resolveClientBadgeMap(nodes);
      for (const n of nodes) {
        if (n && n.instanceId) nodeMap.set(n.instanceId, n);
      }
      if (snap && Array.isArray(snap.folders)) {
        const scoreByTitle = new Map();
        for (const f of snap.folders) {
          if (!f || !f.title) continue;
          const key = String(f.title).replace(/\s+/g, '').toLowerCase();
          const ownerNode = nodeMap.get(f.hostId);
          const isLocal = Boolean(localId && f.hostId === localId);
          const isOnline = Boolean(ownerNode && ownerNode.online);
          const hasSessions = Boolean(ownerNode && Number(ownerNode.sessionCount || 0) > 0);
          const score = (isLocal ? 4 : 0) + (isOnline ? 2 : 0) + (hasSessions ? 1 : 0);
          const prevScore = scoreByTitle.has(key) ? scoreByTitle.get(key) : -1;
          if (score < prevScore) continue;
          const rawFBadge = String(f.badgeLabel || '').trim();
          const isGenericFBadge = !rawFBadge || /^pc$/i.test(rawFBadge);
          const baseLabel = (isGenericFBadge && clientBadgeMap.has(f.hostId))
            ? clientBadgeMap.get(f.hostId)
            : (rawFBadge || clientBadgeMap.get(f.hostId) || f.hostLabel || (ownerNode && ownerNode.displayName) || f.hostId || '');
          if (!baseLabel) continue;
          scoreByTitle.set(key, score);
          const color = f.badgeColor || (ownerNode && ownerNode.badgeColor) || (ownerNode && ownerNode.role === 'hub' ? 'blue' : 'teal');
          titleMap.set(key, {
            label: baseLabel + (isLocal ? '·本机' : ''),
            color,
            icon: (ownerNode && ownerNode.role === 'hub') || f.hostId === 'server' ? 'cloud' : 'desktop',
            isLocal,
            locked,
          });
        }
      }
      // 1) Left sidebar workspace folder rows
      const sidebarNodes = document.querySelectorAll('[class*="projectText"]');
      for (const el of sidebarNodes) {
        if (!el || !el.parentElement) continue;
        if (!el.parentElement.querySelector('[class*="folder"]')) {
          setHostBadgeAttr(el, null);
          continue;
        }
        setHostBadgeAttr(el, resolveFolderBadgeInfo((el.textContent || '').trim(), titleMap));
      }
      // 2) Hero workspace selector button label
      const chipLabels = document.querySelectorAll('button[aria-haspopup="menu"] [class*="workspaceLabel"]');
      for (const el of chipLabels) {
        setHostBadgeAttr(el, resolveFolderBadgeInfo((el.textContent || '').trim(), titleMap));
      }
      // 3) Workspace dropdown menu items
      const menuItems = document.querySelectorAll('[role="menu"] [role="menuitem"], [role="menu"] [role="menuitemradio"], [role="listbox"] [role="option"]');
      for (const item of menuItems) {
        const spans = item.querySelectorAll('span');
        let matched = null;
        let matchedInfo = null;
        for (const sp of spans) {
          if (!sp || sp.querySelector('svg')) continue;
          const text = (sp.textContent || '').trim();
          if (!text) continue;
          const info = resolveFolderBadgeInfo(text, titleMap);
          if (info) {
            matched = sp;
            matchedInfo = info;
          }
        }
        for (const sp of spans) {
          if (sp === matched) setHostBadgeAttr(sp, matchedInfo);
          else if (sp.hasAttribute('data-dsh-sync-badge')) setHostBadgeAttr(sp, null);
        }
      }
    }

    function scheduleDecorateFolders() {
      if (typeof document === 'undefined' || decorateRaf) return;
      decorateRaf = setTimeout(() => {
        decorateRaf = 0;
        decorateWorkspaceFolders();
      }, 250);
    }

    function clearFolderDecorations() {
      if (decorateRaf) {
        try { clearTimeout(decorateRaf); } catch (_) { /* ignore */ }
      }
      decorateRaf = 0;
      if (typeof document === 'undefined') return;
      const nodes = document.querySelectorAll('[data-dsh-sync-badge]');
      for (const el of nodes) setHostBadgeAttr(el, null);
    }

    function RemotePromptCard(props) {
      const prompt = props && props.prompt;
      const hostLabel = (prompt && prompt.hostLabel) || (props && props.hostLabel) || '对端';
      const [index, setIndex] = useState(0);
      const [drafts, setDrafts] = useState({});
      const [busy, setBusy] = useState(false);
      const [err, setErr] = useState('');

      useEffect(() => {
        setIndex(0);
        setDrafts({});
        setBusy(false);
        setErr('');
      }, [prompt && prompt.promptId]);

      if (!prompt) return null;

      if (prompt.kind === 'approval') {
        const decide = async (outcome) => {
          setBusy(true);
          setErr('');
          try {
            await api('/action', {
              method: 'POST',
              body: JSON.stringify({
                action: 'respond_prompt',
                promptId: prompt.promptId,
                sessionId: prompt.sessionId,
                callId: prompt.callId || '',
                kind: 'approval',
                outcome,
              }),
            });
          } catch (e) {
            setErr(e && e.message ? e.message : String(e));
            setBusy(false);
          }
        };
        return h('div', { className: 'dsh-sync-prompt-card' },
          h('div', { className: 'dsh-sync-prompt-head' },
            h('div', { className: 'dsh-sync-prompt-meta' },
              h('span', { className: 'dsh-sync-dot warn' }),
              h('span', { className: 'dsh-sync-badge warn' }, '权限审批'),
              h('span', null, '来自 ' + hostLabel + ' · 工具：' + (prompt.toolName || '未知工具'))
            )
          ),
          h('div', { className: 'dsh-sync-prompt-title' }, '是否允许执行 ' + (prompt.toolName || '此操作') + '？'),
          prompt.reason ? h('div', { className: 'dsh-sync-prompt-detail' }, prompt.reason) : null,
          err ? h('div', { className: 'dsh-sync-prompt-err' }, err) : null,
          h('div', { className: 'dsh-sync-prompt-foot' },
            h('span', { className: 'dsh-sync-prompt-meta' }, '在此端决定后，原主机弹窗会同步关闭'),
            h('div', { className: 'dsh-sync-prompt-actions' },
              h('button', { type: 'button', className: 'dsh-sync-btn small danger', disabled: busy, onClick: () => decide('rejected') }, '拒绝'),
              h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: busy, onClick: () => decide('allowed-once') }, busy ? '提交中…' : '允许一次')
            )
          )
        );
      }

      const questions = Array.isArray(prompt.questions) ? prompt.questions : [];
      if (questions.length === 0) return null;
      const safeIdx = Math.max(0, Math.min(index, questions.length - 1));
      const q = questions[safeIdx];
      const draft = drafts[q.id] || { selected: [], custom: '' };
      const options = Array.isArray(q.options) ? q.options : [];
      const isApprovalIntent = q.intent && q.intent.kind === 'approval';

      const setDraft = (next) => setDrafts((prev) => Object.assign({}, prev, { [q.id]: next }));
      const toggleOption = (label) => {
        if (q.multiSelect) {
          const exists = draft.selected.includes(label);
          const nextSel = exists ? draft.selected.filter((x) => x !== label) : draft.selected.concat([label]);
          setDraft({ selected: nextSel, custom: draft.custom });
        } else {
          setDraft({ selected: [label], custom: '' });
        }
      };

      const submitAnswers = async (overrideDrafts) => {
        const map = overrideDrafts || drafts;
        const answers = questions.map((item) => {
          const d = map[item.id] || { selected: [], custom: '' };
          const sel = Array.isArray(d.selected) ? d.selected : [];
          const custom = typeof d.custom === 'string' && d.custom.trim() ? d.custom.trim() : undefined;
          return custom !== undefined ? { id: item.id, selected: sel, custom } : { id: item.id, selected: sel };
        });
        setBusy(true);
        setErr('');
        try {
          await api('/action', {
            method: 'POST',
            body: JSON.stringify({
              action: 'respond_prompt',
              promptId: prompt.promptId,
              sessionId: prompt.sessionId,
              callId: prompt.callId || '',
              kind: 'question',
              answer: { answers },
            }),
          });
        } catch (e) {
          setErr(e && e.message ? e.message : String(e));
          setBusy(false);
        }
      };

      const onSkip = () => {
        const nextDrafts = Object.assign({}, drafts, { [q.id]: { selected: [], custom: '' } });
        setDrafts(nextDrafts);
        if (safeIdx < questions.length - 1) setIndex(safeIdx + 1);
        else void submitAnswers(nextDrafts);
      };

      const onNextOrSubmit = () => {
        if (safeIdx < questions.length - 1) {
          setIndex(safeIdx + 1);
          return;
        }
        void submitAnswers(drafts);
      };

      const hasCurrentAnswer = draft.selected.length > 0 || (draft.custom && draft.custom.trim().length > 0);

      return h('div', { className: 'dsh-sync-prompt-card' },
        h('div', { className: 'dsh-sync-prompt-head' },
          h('div', { className: 'dsh-sync-prompt-meta' },
            h('span', { className: 'dsh-sync-dot warn' }),
            h('span', { className: 'dsh-sync-badge warn' }, q.header || (q.multiSelect ? '多选提问' : '等待回答')),
            h('span', null, '同步自 ' + hostLabel + '（回答后对端弹窗自动关闭）')
          ),
          prompt.state === 'continued' ? h('span', { className: 'dsh-sync-badge' }, '超时可续答') : null
        ),
        h('div', { className: 'dsh-sync-prompt-title' }, q.question),
        q.detail ? h('div', { className: 'dsh-sync-prompt-detail' }, q.detail) : null,
        options.length > 0 ? h('div', { className: 'dsh-sync-prompt-options' },
          options.map((opt, oi) => {
            const selected = draft.selected.includes(opt.label);
            return h('button', {
              key: opt.label + ':' + oi,
              type: 'button',
              className: 'dsh-sync-prompt-opt' + (selected ? ' selected' : ''),
              disabled: busy,
              onClick: () => toggleOption(opt.label),
            },
              h('span', { className: 'dsh-sync-prompt-idx' }, q.multiSelect ? (selected ? '✓' : String(oi + 1)) : String(oi + 1)),
              h('div', { className: 'dsh-sync-prompt-opt-body' },
                h('div', { className: 'dsh-sync-prompt-opt-label' }, opt.label),
                opt.description ? h('div', { className: 'dsh-sync-prompt-opt-desc' }, opt.description) : null
              )
            );
          })
        ) : null,
        !isApprovalIntent ? h('input', {
          className: 'dsh-sync-input',
          value: draft.custom || '',
          disabled: busy,
          placeholder: options.length > 0 ? '输入你的答案（可选）' : '输入你的答案',
          onChange: (e) => {
            const val = e.target.value;
            setDraft({ selected: q.multiSelect ? draft.selected : (val.trim() ? [] : draft.selected), custom: val });
          },
          onKeyDown: (e) => {
            if (e.key === 'Enter' && !e.shiftKey) {
              e.preventDefault();
              onNextOrSubmit();
            }
          },
        }) : null,
        err ? h('div', { className: 'dsh-sync-prompt-err' }, err) : null,
        h('div', { className: 'dsh-sync-prompt-foot' },
          h('div', { className: 'dsh-sync-prompt-pager' },
            questions.length > 1 ? h(React.Fragment, null,
              h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: busy || safeIdx === 0, onClick: () => setIndex(Math.max(0, safeIdx - 1)) }, '‹'),
              h('span', null, (safeIdx + 1) + ' / ' + questions.length),
              h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: busy || safeIdx >= questions.length - 1, onClick: () => setIndex(Math.min(questions.length - 1, safeIdx + 1)) }, '›')
            ) : null
          ),
          h('div', { className: 'dsh-sync-prompt-actions' },
            !isApprovalIntent ? h('button', { type: 'button', className: 'dsh-sync-btn small ghost', disabled: busy, onClick: onSkip }, '跳过') : null,
            h('button', { type: 'button', className: 'dsh-sync-btn small primary', disabled: busy || (!hasCurrentAnswer && safeIdx < questions.length - 1 && isApprovalIntent), onClick: onNextOrSubmit },
              busy ? '提交中…' : (safeIdx < questions.length - 1 ? '下一题' : '提交回答')
            )
          )
        )
      );
    }

    function RemoteStatusDock(props) {
      const store = useSyncStore();
      const [mode, setMode] = useState(readViewMode);
      const framesRef = useRef(null);
      const sessionId = props.sessionId || (props.session && props.session.sessionId) || '';
      const info = resolveProxyForSession(pluginCtx, sessionId, store);
      const rs = info && info.remoteSession;
      const proxy = info && info.proxy;
      const stream = sessionId ? store.streams[sessionId] : null;
      const frameCount = sessionId ? (store.frameCounts[sessionId] || 0) : 0;
      const localId = store.snap && store.snap.local && store.snap.local.instanceId;
      const isBlank = Boolean(props.session && props.session.blank);
      const isBlankProxy = Boolean(isBlank && proxy);
      const isRemote = Boolean(!isBlank && rs && store.snap && rs.hostId !== localId);
      const blocks = stream ? streamBlocks(stream) : [];
      const targetHostId = (rs && rs.hostId) || (proxy && proxy.hostId) || '';
      const online = isNodeOnline(store.snap, targetHostId);
      const running = Boolean(online && ((rs && rs.running) || (stream && stream.active)));
      const wasRunningOffline = Boolean(!online && rs && (rs.offlineInterrupted || rs.running));
      const activePrompts = (sessionId && store.promptsBySession && Array.isArray(store.promptsBySession[sessionId]))
        ? store.promptsBySession[sessionId].filter((p) => p && p.hostId && p.hostId !== localId)
        : [];
      const activePrompt = online && activePrompts.length > 0 ? activePrompts[0] : null;

      useEffect(() => {
        if (!isRemote || !sessionId || !pluginCtx) return;
        syncNativeRunningState(pluginCtx, syncStore.getView());
        try {
          const sessionsSvc = pluginCtx.get && pluginCtx.get('sessions');
          const statusSvc = getSessionStatusSvc(pluginCtx);
          applyRunningToNative(sessionsSvc, statusSvc, sessionId, running);
        } catch (_) { /* ignore */ }
      }, [isRemote, sessionId, running, online]);

      useEffect(() => {
        if (mode === 'frames' && framesRef.current) {
          framesRef.current.scrollTop = framesRef.current.scrollHeight;
        }
      }, [mode, stream, frameCount]);

      if (!isRemote && !isBlankProxy) return null;

      const switchToLocalWorkspace = () => {
        try {
          const uiWs = pluginCtx && pluginCtx.get && pluginCtx.get('uiWorkspace');
          const wsSvc = pluginCtx && pluginCtx.get && pluginCtx.get('workspaces');
          const wsSnap = wsSvc && wsSvc.list && wsSvc.list.getSnapshot ? wsSvc.list.getSnapshot() : null;
          if (!uiWs || !wsSnap || !Array.isArray(wsSnap.items)) return;
          const nativeWs = wsSnap.items.find((ws) => !store.proxyByWsId[ws.workspaceId] && !store.proxyByPath[normPathKey(ws.path)]);
          if (nativeWs && typeof uiWs.openWorkspace === 'function') {
            void uiWs.openWorkspace(nativeWs.workspaceId);
          }
        } catch (_) { /* ignore */ }
      };

      // New blank session inside a remote proxy folder: show target host + 1-click switch back to local host
      const localName = (store.snap && store.snap.local && store.snap.local.displayName) || '本机';
      if (isBlankProxy) {
        return h('div', { className: 'dsh-sync-native-dock' },
          h('div', { className: 'dsh-sync-dock-bar' },
            h('span', { className: 'dsh-sync-dot ' + (online ? 'ok' : 'err') }),
            h('span', { className: 'dsh-sync-badge host' }, '将在 ' + (proxy.hostLabel || proxy.hostId) + ' · ' + (proxy.title || '') + ' 执行'),
            !online ? h('span', { className: 'dsh-sync-badge warn' }, '对端离线') : null,
            h('span', { className: 'dsh-sync-dock-preview' }, !online ? ('对端已离线 · 发送消息将自动在「' + localName + '」执行') : '保留完整原生功能（模型 · 权限 · 图片 · 任意文件 · / 指令）'),
            h('button', { type: 'button', className: 'dsh-sync-btn small', onClick: switchToLocalWorkspace }, '切回' + localName)
          )
        );
      }

      const hostLabel = rs.hostLabel || (proxy && proxy.hostLabel) || rs.hostId;
      const subCount = online ? (Number(rs.runningSubagentCount) || 0) : 0;
      const failed = Boolean(rs.failed);
      const lastErr = String(rs.lastError || '').replace(/\s+/g, ' ').trim();
      const toolBlocks = blocks.filter((b) => b.type === 'tool-call');
      const lastTool = toolBlocks.length > 0 ? toolBlocks[toolBlocks.length - 1] : null;
      const textSum = blocks.filter((b) => b.type === 'text').map((b) => b.text || '').join('');
      const reasonBlocks = blocks.filter((b) => b.type === 'reasoning' && b.text);
      const lastReason = reasonBlocks.length > 0 ? String(reasonBlocks[reasonBlocks.length - 1].text || '').replace(/\s+/g, ' ').trim() : '';
      const charCount = textSum.length;
      const preview = !online
        ? (wasRunningOffline ? ('对端已离线（断连前仍在运行）· 发送消息将切换至「' + localName + '」继续执行') : ('对端已离线 · 发送消息将自动切换至「' + localName + '」继续执行'))
        : running
          ? (lastTool
            ? ('执行中 · 正在调用工具 ' + (lastTool.name || ''))
            : (textSum
              ? textSum.replace(/\s+/g, ' ').slice(-80)
              : (lastReason ? ('思考 · ' + lastReason.slice(-68)) : '正在执行中，等待模型/工具返回…')))
          : failed
            ? (lastErr ? ('本轮运行失败 · ' + lastErr.slice(0, 90)) : '本轮运行失败')
            : (subCount > 0 ? (subCount + ' 个子代理运行中') : (rs.preview ? ('已完成 · ' + rs.preview.slice(0, 72)) : '已完成 · 已同步至上方对话'));

      const switchMode = (next) => { setMode(next); writeViewMode(next); };

      return h('div', { className: 'dsh-sync-native-dock' },
        activePrompt ? h(RemotePromptCard, { prompt: activePrompt, hostLabel }) : null,
        h('div', { className: 'dsh-sync-dock-bar' },
          (running || subCount > 0) ? h('span', { className: 'dsh-sync-spinner', style: { width: 12, height: 12, borderWidth: 1.8 } }) : h('span', { className: 'dsh-sync-dot ' + (online ? (failed ? 'err' : 'ok') : 'err') }),
          h('span', { className: 'dsh-sync-badge host' }, '运行于 ' + hostLabel),
          !running && online && failed ? h('span', { className: 'dsh-sync-badge err' }, '处理失败') : null,
          subCount > 0 ? h('span', { className: 'dsh-sync-badge shared' }, subCount + ' 个子代理运行中') : null,
          running ? h('span', { className: 'dsh-sync-badge shared' }, (stream && stream.step ? ('Step ' + stream.step + ' · ') : '') + frameCount + ' 帧' + (charCount ? (' · ' + charCount + ' 字') : '')) : null,
          !online ? h('span', { className: 'dsh-sync-badge warn' }, '对端离线') : null,
          h('span', { className: 'dsh-sync-dock-preview', title: preview }, preview),
          h('div', { className: 'dsh-sync-seg', role: 'group', 'aria-label': '显示模式' },
            h('button', { type: 'button', className: mode === 'compact' ? 'active' : '', onClick: () => switchMode('compact') }, '简略'),
            h('button', { type: 'button', className: mode === 'frames' ? 'active' : '', onClick: () => switchMode('frames') }, '按帧')
          )
        ),
        mode === 'frames' && (running || blocks.length > 0) ? h('div', { className: 'dsh-sync-dock-frames', ref: framesRef },
          blocks.length === 0
            ? h('div', { style: { color: 'var(--dsw-alias-label-secondary)', fontSize: '11.5px' } }, running ? '正在等待对端首帧输出…' : '当前无活跃帧，完整记录已同步至上方对话。')
            : blocks.map((b, i) => {
                if (b.type === 'reasoning') {
                  return h('details', { key: i, className: 'dsh-sync-reasoning', open: i === blocks.length - 1 && running },
                    h('summary', null, '思考过程（' + (b.text || '').length + ' 字）'),
                    h('div', null, b.text || '')
                  );
                }
                if (b.type === 'tool-call') {
                  return h('div', { key: i }, h(BlockView, { block: b }));
                }
                if (b.type === 'text') {
                  return h('div', { key: i, className: 'dsh-sync-dock-text' }, b.text || '', running && i === blocks.length - 1 ? h('span', { className: 'dsh-sync-stream-caret' }) : null);
                }
                return null;
              }),
          running && blocks.length > 0 && blocks[blocks.length - 1].type !== 'text' ? h('span', { className: 'dsh-sync-stream-caret' }) : null
        ) : null
      );
    }

    function RemoteHeaderBadge(props) {
      const store = useSyncStore();
      const sessionId = props.sessionId || (props.session && props.session.sessionId) || '';
      const info = resolveProxyForSession(pluginCtx, sessionId, store);
      const rs = info && info.remoteSession;
      if (!rs || !store.snap) return null;
      const localId = store.snap.local && store.snap.local.instanceId;
      if (rs.hostId === localId) {
        if (!rs.takenOverFrom) return null;
        const localName = (store.snap.local && store.snap.local.displayName) || '本机';
        const fromLabel = rs.takenOverFromLabel || rs.takenOverFrom;
        return h('button', {
          type: 'button',
          className: 'dsh-sync-hdr-badge',
          title: '原运行于 ' + fromLabel + '（离线），已切换至本机继续执行',
          onClick: () => bus.setOpen(true),
        }, h('span', { className: 'dsh-sync-dot ok' }), h('span', null, '已接管 · ' + localName));
      }
      const online = isNodeOnline(store.snap, rs.hostId);
      const activePrompts = (sessionId && store.promptsBySession && Array.isArray(store.promptsBySession[sessionId]))
        ? store.promptsBySession[sessionId].filter((p) => p && p.hostId && p.hostId !== localId)
        : [];
      const activePrompt = online && activePrompts.length > 0 ? activePrompts[0] : null;
      const running = Boolean(online && (rs.running || (store.streams[sessionId] && store.streams[sessionId].active)));
      const subCount = online ? (Number(rs.runningSubagentCount) || 0) : 0;
      const hostLabel = rs.hostLabel || rs.hostId;
      const badgeText = !online
        ? ('已离线 · ' + hostLabel)
        : activePrompt
          ? ((activePrompt.kind === 'approval' ? '待审批 · ' : (activePrompt.intent && activePrompt.intent.kind === 'plan-review' ? '计划待审 · ' : '待回答 · ')) + hostLabel)
          : (running ? ('实时运行 · ' + hostLabel + (subCount > 0 ? (' · ' + subCount + '子代理') : '')) : (subCount > 0 ? (subCount + '子代理运行中 · ' + hostLabel) : ('运行于 ' + hostLabel)));
      return h('button', {
        type: 'button',
        className: 'dsh-sync-hdr-badge',
        title: !online ? ('对端主机 ' + hostLabel + ' 已离线，点击打开同步中心') : (activePrompt ? '对端有待处理的交互弹窗，可在下方直接选择或审批' : ('此会话运行于 ' + hostLabel + '，点击打开同步中心')),
        onClick: () => bus.setOpen(true),
      }, h('span', { className: 'dsh-sync-dot ' + (!online ? 'err' : (activePrompt ? 'warn pulse' : (running ? 'ok pulse' : 'ok'))) }), h('span', null, badgeText));
    }

    // ---------------------------------------------------------------------------
    // P0-1: Remote schedule native UI projection (clock icon, hover card, header)
    // ---------------------------------------------------------------------------

    const CLOCK_SVG = (size) => h('svg', {
      width: size || 14,
      height: size || 14,
      viewBox: '0 0 24 24',
      fill: 'none',
      stroke: 'currentColor',
      strokeWidth: 2,
      strokeLinecap: 'round',
      strokeLinejoin: 'round',
      'aria-hidden': 'true',
    }, h('circle', { cx: 12, cy: 12, r: 9 }), h('path', { d: 'M12 7v5l3 2' }));

    function remoteSchedulesForSession(storeView, sessionId) {
      if (!storeView || !sessionId || !storeView.snap) return [];
      const localId = storeView.snap.local && storeView.snap.local.instanceId;
      const map = storeView.schedulesBySession;
      const list = map && Array.isArray(map[sessionId]) ? map[sessionId] : [];
      if (list.length === 0) return [];
      return list.filter((item) => item && item.status === 'active' && item.hostId && item.hostId !== localId);
    }

    function formatRemoteNextRun(iso) {
      if (!iso) return '';
      const ts = Date.parse(iso);
      if (!Number.isFinite(ts)) return String(iso);
      const diff = ts - Date.now();
      const absMin = Math.round(Math.abs(diff) / 60000);
      const stamp = formatTime(ts);
      if (diff < 0) return stamp + '（已过 ' + (absMin < 60 ? absMin + '分钟' : Math.round(absMin / 60) + '小时') + '）';
      if (absMin < 60) return stamp + '（' + Math.max(1, absMin) + '分钟后）';
      if (absMin < 1440) return stamp + '（' + Math.round(absMin / 60) + '小时后）';
      return stamp + '（' + Math.round(absMin / 1440) + '天后）';
    }

    function formatRemoteScheduleFreq(item) {
      const label = String((item && item.timingLabel) || '');
      const m = /FREQ=([A-Z]+)/i.exec(label);
      const freq = m ? m[1].toUpperCase() : '';
      if (freq === 'DAILY') return '每天';
      if (freq === 'WEEKLY') return '每周';
      if (freq === 'MONTHLY') return '每月';
      if (freq === 'HOURLY') return '每小时';
      if (item && item.kind === 'once') return '单次';
      return label.replace(/\s+/g, ' ').slice(0, 26) || '定时';
    }

    function RemoteScheduleMark(props) {
      const sessionId = props && props.sessionId;
      const list = useSyncStore((view) => {
        if (!sessionId || !view || !view.schedulesBySession) return null;
        return view.schedulesBySession[sessionId] || null;
      });
      const localId = useSyncStore((view) => (view && view.snap && view.snap.local && view.snap.local.instanceId) || '');
      const active = list ? list.filter((item) => item && item.status === 'active' && item.hostId && item.hostId !== localId) : [];
      if (active.length === 0) return null;
      const label = active.length + ' 个远端定时任务（' + (active[0].hostLabel || active[0].hostId) + '）';
      return h('span', {
        className: 'dsh-sync-sched-mark',
        'data-dsh-sync-schedule-mark': String(active.length),
        title: label,
        onClick: (e) => { if (e && e.stopPropagation) e.stopPropagation(); },
      }, CLOCK_SVG(14));
    }

    function RemoteScheduleHover(props) {
      const sessionId = props && props.sessionId;
      const list = useSyncStore((view) => {
        if (!sessionId || !view || !view.schedulesBySession) return null;
        return view.schedulesBySession[sessionId] || null;
      });
      const localId = useSyncStore((view) => (view && view.snap && view.snap.local && view.snap.local.instanceId) || '');
      const active = list ? list.filter((item) => item && item.status === 'active' && item.hostId && item.hostId !== localId) : [];
      if (active.length === 0) return null;
      const shown = active.slice(0, 2);
      const omitted = Math.max(0, active.length - shown.length);
      return h('div', { className: 'dsh-sync-sched-hover', 'data-dsh-sync-schedule-hover': '' },
        shown.map((item) => h('div', { key: item.key, className: 'dsh-sync-sched-hover-row' },
          h('span', { style: { flexShrink: 0, marginTop: 2, opacity: 0.78 } }, CLOCK_SVG(12)),
          h('div', { style: { minWidth: 0, display: 'flex', flexDirection: 'column', gap: 1 } },
            h('span', { style: { fontWeight: 500 } }, (item.title || '定时任务') + ' · ' + (item.hostLabel || item.hostId)),
            h('span', { className: 'dsh-sync-sched-hover-meta' }, formatRemoteScheduleFreq(item) + (item.scheduledAt ? (' · ' + formatRemoteNextRun(item.scheduledAt)) : ''))
          )
        )),
        omitted > 0 ? h('div', { className: 'dsh-sync-sched-hover-meta' }, '另有 ' + omitted + ' 个远端定时任务') : null
      );
    }

    function RemoteScheduleHeaderAction(props) {
      const [open, setOpen] = useState(false);
      const [busyKey, setBusyKey] = useState('');
      const wrapRef = useRef(null);
      const sessionId = (props && props.sessionId) || (props && props.session && props.session.sessionId) || '';
      const rawList = useSyncStore((view) => (sessionId && view && view.schedulesBySession ? (view.schedulesBySession[sessionId] || null) : null));
      const localId = useSyncStore((view) => (view && view.snap && view.snap.local && view.snap.local.instanceId) || '');
      const list = rawList ? rawList.filter((item) => item && item.status === 'active' && item.hostId && item.hostId !== localId) : [];
      useEffect(() => {
        if (!open) return undefined;
        const onDocClick = (e) => {
          if (wrapRef.current && !wrapRef.current.contains(e.target)) setOpen(false);
        };
        document.addEventListener('pointerdown', onDocClick);
        return () => document.removeEventListener('pointerdown', onDocClick);
      }, [open]);
      if (list.length === 0) return null;
      const runOp = async (item, op) => {
        setBusyKey(item.key + ':' + op);
        try {
          await api('/action', { method: 'POST', body: JSON.stringify({ action: 'schedule_op', scheduleKey: item.key, op }) });
          syncStore.refreshState && syncStore.refreshState();
        } catch (_) { /* ignore */ } finally {
          setBusyKey('');
        }
      };
      return h('div', { className: 'dsh-sync-sched-hdr-wrap', ref: wrapRef },
        h('button', {
          type: 'button',
          className: 'dsh-sync-sched-hdr-btn',
          title: list.length + ' 个远端定时任务',
          onClick: () => setOpen((v) => !v),
        }, CLOCK_SVG(14), h('span', null, String(list.length))),
        open ? h('div', { className: 'dsh-sync-sched-pop' },
          h('div', { style: { fontWeight: 600, fontSize: 12, display: 'flex', justifyContent: 'space-between', alignItems: 'center' } },
            h('span', null, '远端定时任务（' + list.length + '）'),
            h('button', { type: 'button', className: 'dsh-sync-btn ghost small', onClick: () => { setOpen(false); bus.setOpen(true); } }, '打开同步中心')
          ),
          list.map((item) => h('div', { key: item.key, className: 'dsh-sync-sched-pop-item' },
            h('div', { style: { fontWeight: 500, fontSize: 12 } }, (item.title || '定时任务')),
            h('div', { className: 'dsh-sync-sched-hover-meta' }, (item.hostLabel || item.hostId) + ' · ' + formatRemoteScheduleFreq(item) + (item.scheduledAt ? (' · ' + formatRemoteNextRun(item.scheduledAt)) : '')),
            h('div', { style: { display: 'flex', gap: 6, marginTop: 2 } },
              h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busyKey === item.key + ':run', onClick: () => runOp(item, 'run') }, busyKey === item.key + ':run' ? '运行中…' : '立即运行'),
              h('button', { type: 'button', className: 'dsh-sync-btn small', disabled: busyKey === item.key + ':pause', onClick: () => runOp(item, 'pause') }, '暂停')
            )
          ))
        ) : null
      );
    }

    // ---------------------------------------------------------------------------
    // P0-2: Native sidebar pending interaction bridge (待回答 / 待审批 / 计划待审)
    // ---------------------------------------------------------------------------

    let publishRemotePending = null;
    const activeRemotePending = new Map();

    function pendingKindOf(prompt) {
      if (!prompt) return 'question';
      if (prompt.kind === 'approval' || (prompt.intent && prompt.intent.kind === 'approval')) return 'approval';
      if (prompt.intent && prompt.intent.kind === 'plan-review') return 'plan-review';
      return 'question';
    }

    function syncRemotePendingInteractions(storeView) {
      if (!publishRemotePending || !storeView || !storeView.snap) return;
      const localId = storeView.snap.local && storeView.snap.local.instanceId;
      const wanted = new Map();
      const map = storeView.promptsBySession || {};
      for (const sid of Object.keys(map)) {
        const list = Array.isArray(map[sid]) ? map[sid] : [];
        for (const pr of list) {
          if (!pr || !pr.promptId || !pr.sessionId || !pr.hostId || pr.hostId === localId) continue;
          if (!isNodeOnline(storeView.snap, pr.hostId)) continue;
          wanted.set(pr.promptId, {
            key: 'dsh-sync-remote-prompt:' + pr.promptId,
            sessionId: pr.sessionId,
            kind: pendingKindOf(pr),
          });
        }
      }
      for (const [promptId, entry] of [...activeRemotePending.entries()]) {
        const next = wanted.get(promptId);
        if (!next || next.kind !== entry.kind || next.sessionId !== entry.sessionId) {
          try { if (typeof entry.dispose === 'function') entry.dispose(); } catch (_) { /* ignore */ }
          activeRemotePending.delete(promptId);
        }
      }
      for (const [promptId, item] of wanted.entries()) {
        if (activeRemotePending.has(promptId)) continue;
        try {
          const dispose = publishRemotePending(item, () => {});
          activeRemotePending.set(promptId, Object.assign({}, item, { dispose }));
        } catch (_) { /* ignore */ }
      }
    }

    function clearRemotePendingInteractions() {
      for (const entry of activeRemotePending.values()) {
        try { if (typeof entry.dispose === 'function') entry.dispose(); } catch (_) { /* ignore */ }
      }
      activeRemotePending.clear();
    }

    return {
      inject: ['slots', 'uiWorkspace'],
      apply(ctx) {
        pluginCtx = ctx;
        ensureStyle();
        try {
          const uiSessionSvc = (ctx.get && ctx.get('uiSession')) || ctx.uiSession;
          if (uiSessionSvc && typeof uiSessionSvc.registerPendingInteraction === 'function') {
            publishRemotePending = uiSessionSvc.registerPendingInteraction(
              (item) => (item && item.kind === 'approval' ? 3 : (item && item.kind === 'plan-review' ? 2 : 1))
            );
          }
        } catch (_) { publishRemotePending = null; }
        syncStore.start();
        let unsubList = null;
        try {
          const sessionsSvc = ctx.get && ctx.get('sessions');
          if (sessionsSvc && sessionsSvc.list && typeof sessionsSvc.list.subscribe === 'function') {
            unsubList = sessionsSvc.list.subscribe(() => {
              if (!applyingNativeRunning) syncNativeRunningState(ctx, syncStore.getView());
            });
          }
        } catch (_) { /* ignore */ }
        if (typeof document !== 'undefined' && document.body && typeof MutationObserver === 'function') {
          if (folderObserver) { try { folderObserver.disconnect(); } catch (_) { /* ignore */ } }
          folderObserver = new MutationObserver(() => scheduleDecorateFolders());
          folderObserver.observe(document.body, { childList: true, subtree: true });
          scheduleDecorateFolders();
        }
        if (ctx.effect) {
          ctx.effect(() => () => {
            if (typeof unsubList === 'function') { try { unsubList(); } catch (_) { /* ignore */ } unsubList = null; }
            if (folderObserver) { try { folderObserver.disconnect(); } catch (_) { /* ignore */ } folderObserver = null; }
            clearRemotePendingInteractions();
            publishRemotePending = null;
            clearFolderDecorations();
            syncStore.dispose();
            removeStyle();
          }, 'dsh-sync-center: store');
        }
        bus.openSession = (sessionId) => {
          const api = ctx.uiWorkspace;
          if (!api || typeof api.openSession !== 'function') throw new Error('原生会话视图不可用');
          api.openSession(sessionId);
        };
        ctx.slots.inject('sidebar.footer.action', () => ctx.slots.register({
          name: 'sidebar.footer.action',
          id: 'dsh-sync-center-trigger',
          order: 20,
          label: '同步中心',
        }, Trigger));
        ctx.slots.inject('shell.overlay', () => ctx.slots.register({
          name: 'shell.overlay',
          id: 'dsh-sync-center-overlay',
          order: 30,
        }, Overlay));
        try {
          ctx.slots.inject('settings.section', () => ctx.slots.register({
            name: 'settings.section',
            id: 'dsh-sync-center',
            order: 60,
            label: '同步中心',
          }, SettingsSectionView));
        } catch (_) {
          // Optional settings slot on minimal DSH shells.
        }
        try {
          ctx.slots.inject('settings.section.icon', () => ctx.slots.register({
            name: 'settings.section.icon',
            id: 'dsh-sync-center',
            order: 1,
          }, (iconProps) => ICON_SVG(iconProps && iconProps.size ? iconProps.size : 16)));
        } catch (_) {
          // Fallback glyph on shells without settings.section.icon.
        }
        // Keep the 100% native DSH composer (model, permissions, +, images, files, /, @).
        // Routing to the owning host happens transparently inside host sessionController.prompt!
        ctx.slots.inject('conversation.input.dock', () => ctx.slots.register({
          name: 'conversation.input.dock',
          id: 'dsh-sync-remote-status',
          order: 10,
        }, RemoteStatusDock));
        ctx.slots.inject('conversation.session.header.actions', () => ctx.slots.register({
          name: 'conversation.session.header.actions',
          id: 'dsh-sync-remote-badge',
          order: 5,
        }, RemoteHeaderBadge));
        try {
          ctx.slots.inject('sidebar.session.row.leading', () => ctx.slots.register({
            name: 'sidebar.session.row.leading',
            id: 'dsh-sync-schedule-mark',
            order: 15,
          }, RemoteScheduleMark));
        } catch (_) { /* optional slot */ }
        try {
          ctx.slots.inject('sidebar.session.row.hover', () => ctx.slots.register({
            name: 'sidebar.session.row.hover',
            id: 'dsh-sync-schedule-hover',
            order: 15,
          }, RemoteScheduleHover));
        } catch (_) { /* optional slot */ }
        try {
          ctx.slots.inject('conversation.session.header.utilities', () => ctx.slots.register({
            name: 'conversation.session.header.utilities',
            id: 'dsh-sync-schedule-header',
            order: -4,
          }, RemoteScheduleHeaderAction));
        } catch (_) { /* optional slot */ }

        // Per-turn AI model pill on every settled turn header (success, error & stopped).
        const formatEffortLabel = (effort) => {
          const e = String(effort || '').trim();
          if (!e) return '';
          const lower = e.toLowerCase();
          if (lower === 'low') return 'Low';
          if (lower === 'medium') return 'Medium';
          if (lower === 'high') return 'High';
          if (lower === 'xhigh') return 'XHigh';
          if (lower === 'max') return 'Max';
          return e.charAt(0).toUpperCase() + e.slice(1);
        };
        const resolveTurnModelDisplay = (groups, info) => {
          if (!info || !info.model) return null;
          const prov = String(info.provider || '').trim();
          const mod = String(info.model || '').trim();
          let matchedGroup = null;
          let matchedModel = null;
          if (Array.isArray(groups)) {
            if (prov) {
              matchedGroup = groups.find((g) => g && g.id === prov) || null;
              if (matchedGroup && Array.isArray(matchedGroup.models)) {
                matchedModel = matchedGroup.models.find((m) => m && m.id === mod) || null;
              }
            }
            if (!matchedModel) {
              for (const g of groups) {
                if (!g || !Array.isArray(g.models)) continue;
                const hit = g.models.find((m) => m && m.id === mod);
                if (hit) {
                  matchedGroup = matchedGroup || g;
                  matchedModel = hit;
                  break;
                }
              }
            }
          }
          const rawName = (matchedModel && matchedModel.name) ? String(matchedModel.name).trim() : mod;
          const provName = (matchedGroup && matchedGroup.name) ? String(matchedGroup.name).trim() : prov;
          const rawEffort = String(info.reasoningEffort || '').trim();
          const matchedEffort = (rawEffort && matchedModel && matchedModel.reasoning && Array.isArray(matchedModel.reasoning.efforts))
            ? matchedModel.reasoning.efforts.find((item) => item && item.id === rawEffort)
            : null;
          const effort = (matchedEffort && matchedEffort.name)
            ? String(matchedEffort.name).trim()
            : formatEffortLabel(rawEffort);
          const title = [provName, rawName, effort].filter(Boolean).join(' · ');
          return { name: rawName, effort, title };
        };
        const formatTurnRunDuration = (ms, t) => {
          const safeT = (key, fb) => {
            try {
              const v = typeof t === 'function' ? t(key) : '';
              return (v && v !== key) ? v : fb;
            } catch (_) { return fb; }
          };
          const total = Math.max(0, Math.floor(ms / 1000));
          const hours = Math.floor(total / 3600);
          const minutes = Math.floor(total / 60) % 60;
          const seconds = total % 60;
          const parts = [];
          if (hours > 0) parts.push({ text: String(hours), numeric: true }, { text: safeT('duration.hourUnit', '小时'), numeric: false });
          if (total >= 60) parts.push({ text: String(minutes), numeric: true }, { text: safeT('duration.minuteUnit', '分'), numeric: false });
          parts.push({ text: String(seconds), numeric: true }, { text: safeT('duration.secondUnit', '秒'), numeric: false });
          return parts;
        };
        const MODEL_SPARK_ICON = () => h('svg', { width: 12.5, height: 12.5, viewBox: '0 0 16 16', fill: 'none', 'aria-hidden': true },
          h('path', { d: 'M8 1.5l1.55 4.2L13.75 7.25l-4.2 1.55L8 13l-1.55-4.2L2.25 7.25l4.2-1.55L8 1.5z', stroke: 'currentColor', strokeWidth: 1.55, strokeLinejoin: 'round' })
        );
        const CHEVRON_DOWN_ICON = () => h('svg', { className: 'dsh-sync-turn-proc-chev', width: 14, height: 14, viewBox: '0 0 16 16', fill: 'none', 'aria-hidden': true },
          h('path', { d: 'M4 6l4 4 4-4', stroke: 'currentColor', strokeWidth: 1.5, strokeLinecap: 'round', strokeLinejoin: 'round' })
        );

        const modelCatalogStore = {
          groups: [],
          listeners: new Set(),
          setGroups(groups) {
            this.groups = Array.isArray(groups) ? groups : [];
            for (const fn of this.listeners) {
              try { fn(this.groups); } catch (_) { /* ignore */ }
            }
          },
          subscribe(fn) {
            this.listeners.add(fn);
            return () => { this.listeners.delete(fn); };
          },
        };
        const readCatalogGroupsFrom = (md) => {
          const cs = md && md.catalogState;
          if (!cs) return null;
          if (typeof cs.getSnapshot === 'function') {
            const snap = cs.getSnapshot();
            if (snap && snap.value && Array.isArray(snap.value.groups)) return snap.value.groups;
            if (snap && Array.isArray(snap.groups)) return snap.groups;
            return null;
          }
          return null;
        };
        if (typeof ctx.inject === 'function') {
          ctx.inject(['modelDirectories'], (mdCtx) => {
            try {
              const md = mdCtx.modelDirectories || (mdCtx.get && mdCtx.get('modelDirectories'));
              const cs = md && md.catalogState;
              if (!cs) return;
              const syncCatalog = () => {
                try {
                  const groups = readCatalogGroupsFrom(md);
                  if (groups) modelCatalogStore.setGroups(groups);
                } catch (err) {
                  console.warn('[dsh-sync-center] modelDirectories snapshot failed:', err);
                }
              };
              syncCatalog();
              const initial = readCatalogGroupsFrom(md);
              if ((!initial || initial.length === 0) && typeof md.readCatalog === 'function') {
                void Promise.resolve(md.readCatalog()).then(() => syncCatalog()).catch(() => {});
              }
              if (typeof cs.subscribe === 'function') {
                const unsub = cs.subscribe(syncCatalog);
                if (mdCtx.effect) {
                  mdCtx.effect(() => () => {
                    try { unsub(); } catch (_) { /* ignore */ }
                  }, 'dsh-sync-center: model-catalog');
                }
              }
            } catch (err) {
              console.warn('[dsh-sync-center] modelDirectories inject failed:', err);
            }
          });
        } else {
          try {
            const md = ctx.get && ctx.get('modelDirectories');
            const groups = readCatalogGroupsFrom(md);
            if (groups) modelCatalogStore.setGroups(groups);
          } catch (err) {
            console.warn('[dsh-sync-center] modelDirectories read failed:', err);
          }
        }

        const registerTurnModelEvents = (uiConv) => {
          if (!uiConv || !uiConv.events || typeof uiConv.events.register !== 'function') {
            console.warn('[dsh-sync-center] uiConversation.events.register unavailable');
            return;
          }
          try {
            uiConv.events.register({
              kind: 'dsh-sync:model-trace',
              match: {
                'model/selection': (event) => (event && event.data && event.data.model ? { id: 'mt:' + event.seq, role: 'start' } : null),
                'request/header': (event) => {
                  const cfg = event && event.data && (event.data.header && event.data.header.config ? event.data.header.config : event.data.header);
                  return (cfg && cfg.model) ? { id: 'mt:' + event.seq, role: 'start' } : null;
                },
                'request/context': (event) => (event && event.data && event.data.model ? { id: 'mt:' + event.seq, role: 'start' } : null),
                'assistant/message': (event) => (event && event.data && event.data.request && event.data.request.model ? { id: 'mt:' + event.seq, role: 'start' } : null),
              },
              start(_context, match, reader) {
                const prevEntry = reader && typeof reader.previous === 'function' ? reader.previous('dsh-sync:model-trace') : null;
                const prev = prevEntry && prevEntry.state ? prevEntry.state : null;
                const ev = match && match.event ? match.event : {};
                const d = ev.data || {};
                if (ev.type === 'model/selection') {
                  return {
                    provider: String(d.provider || '').trim(),
                    model: String(d.model || '').trim(),
                    reasoningEffort: String(d.reasoningEffort || '').trim(),
                  };
                }
                if (ev.type === 'request/header') {
                  const cfg = (d.header && d.header.config) ? d.header.config : (d.header || {});
                  const provider = String(cfg.provider || (prev && prev.provider) || '').trim();
                  const model = String(cfg.model || (prev && prev.model) || '').trim();
                  const same = Boolean(prev && prev.provider === provider && prev.model === model);
                  const reasoningEffort = String(cfg.reasoningEffort || (same ? (prev.reasoningEffort || '') : '')).trim();
                  return { provider, model, reasoningEffort };
                }
                if (ev.type === 'request/context') {
                  const provider = String(d.provider || '').trim();
                  const model = String(d.model || '').trim();
                  const same = Boolean(prev && prev.provider === provider && prev.model === model);
                  const reasoningEffort = same ? String(prev.reasoningEffort || '').trim() : '';
                  return { provider, model, reasoningEffort };
                }
                if (ev.type === 'assistant/message') {
                  const req = d.request || {};
                  const provider = String(req.provider || (prev && prev.provider) || '').trim();
                  const model = String(req.model || (prev && prev.model) || '').trim();
                  const same = Boolean(prev && prev.provider === provider && prev.model === model);
                  const reasoningEffort = String(req.reasoningEffort || (same ? (prev.reasoningEffort || '') : '')).trim();
                  return { provider, model, reasoningEffort };
                }
                return prev || { provider: '', model: '', reasoningEffort: '' };
              },
              update(context) { return context.state; },
            });
          } catch (err) {
            console.warn('[dsh-sync-center] register dsh-sync:model-trace failed:', err);
          }

          try {
            uiConv.events.register({
              kind: 'dsh-sync:turn-model',
              match: {
                'turn/end': (event) => (event && event.data && typeof event.data.turn === 'number' ? { id: 'tm:' + event.data.turn, role: 'start' } : null),
              },
              start(_context, match, reader) {
                const tracedEntry = reader && typeof reader.previous === 'function' ? reader.previous('dsh-sync:model-trace') : null;
                const traced = tracedEntry && tracedEntry.state ? tracedEntry.state : null;
                return {
                  turn: match.event.data.turn,
                  provider: traced ? (traced.provider || '') : '',
                  model: traced ? (traced.model || '') : '',
                  reasoningEffort: traced ? (traced.reasoningEffort || '') : '',
                };
              },
              update(context) { return context.state; },
              buildLocationData(context, scope, previous) {
                if (scope !== 'turn') return null;
                const st = context && context.state;
                if (!st || !st.model) return null;
                if (previous
                  && previous.kind === 'turn'
                  && previous.turn === st.turn
                  && previous.key === 'dsh-sync:turn-model'
                  && previous.value
                  && previous.value.provider === st.provider
                  && previous.value.model === st.model
                  && previous.value.reasoningEffort === st.reasoningEffort) {
                  return previous;
                }
                return {
                  kind: 'turn',
                  turn: st.turn,
                  key: 'dsh-sync:turn-model',
                  value: { provider: st.provider, model: st.model, reasoningEffort: st.reasoningEffort },
                };
              },
            });
          } catch (err) {
            console.warn('[dsh-sync-center] register dsh-sync:turn-model failed:', err);
          }
        };

        if (typeof ctx.inject === 'function') {
          ctx.inject(['uiConversation'], (convCtx) => {
            try {
              const uiConv = convCtx.uiConversation || (convCtx.get && convCtx.get('uiConversation'));
              registerTurnModelEvents(uiConv);
            } catch (err) {
              console.warn('[dsh-sync-center] uiConversation inject failed:', err);
            }
          });
        } else {
          try {
            registerTurnModelEvents(ctx.get && ctx.get('uiConversation'));
          } catch (err) {
            console.warn('[dsh-sync-center] uiConversation lookup failed:', err);
          }
        }

        function TurnProcessWithModelView(props) {
          const node = props && props.node;
          const turnProcess = props && props.turnProcess;
          const t = props && props.t;
          const sessionId = props && props.sessionId;
          const hookedTurnModel = (props && typeof props.useTurnData === 'function')
            ? props.useTurnData('dsh-sync:turn-model')
            : null;
          const hookedModelSel = (props && typeof props.useProjection === 'function')
            ? props.useProjection('modelSelection')
            : null;
          const [catalogGroups, setCatalogGroups] = useState(() => {
            if (modelCatalogStore.groups.length > 0) return modelCatalogStore.groups;
            try {
              const md = ctx.get && ctx.get('modelDirectories');
              return readCatalogGroupsFrom(md) || [];
            } catch (_) { return []; }
          });

          useEffect(() => {
            ensureStyle();
            if (modelCatalogStore.groups.length > 0) {
              setCatalogGroups(modelCatalogStore.groups);
            } else {
              try {
                const md = ctx.get && ctx.get('modelDirectories');
                const groups = readCatalogGroupsFrom(md);
                if (groups && groups.length > 0) {
                  modelCatalogStore.setGroups(groups);
                  setCatalogGroups(groups);
                }
              } catch (_) { /* ignore */ }
            }
            const unsub = modelCatalogStore.subscribe((groups) => {
              setCatalogGroups(groups);
            });
            return () => { unsub(); };
          }, []);

          if (!turnProcess) return null;
          const turn = (node && node.location && (node.location.kind === 'turn' || node.location.kind === 'step'))
            ? node.location.turn
            : undefined;
          if (!turn || turn.status !== 'closed') return null;
          const open = !turnProcess.foldable || turnProcess.open;
          const reason = turn.end && turn.end.data && turn.end.data.reason ? turn.end.data.reason.kind : undefined;
          const stopped = reason === 'aborted' || reason === 'interrupted';
          const alwaysOpen = turn.status === 'open' || reason === 'aborted' || reason === 'interrupted' || reason === 'error';
          const canCollapse = Boolean(turnProcess.foldable && turnProcess.hasContent && !alwaysOpen);
          const elapsedMs = (turn.start && turn.end && typeof turn.start.time === 'number' && typeof turn.end.time === 'number')
            ? Math.max(1000, turn.end.time - turn.start.time)
            : undefined;
          const duration = (elapsedMs === undefined || stopped || reason === 'error')
            ? undefined
            : formatTurnRunDuration(elapsedMs, t);
          const safeText = (key, fb) => {
            try {
              const v = typeof t === 'function' ? t(key) : '';
              return (v && v !== key) ? v : fb;
            } catch (_) { return fb; }
          };
          const label = stopped
            ? safeText('message.stopped', '已停止')
            : reason === 'error'
              ? safeText('message.turnProcess.failed', '处理失败')
              : duration === undefined
                ? safeText('message.turnProcess.worked', '已完成')
                : safeText('message.turnProcess.took', '已完成，用时 ');
          const announcement = stopped
            ? safeText('message.stopped', '已停止')
            : reason === 'error'
              ? safeText('message.turnProcess.failed', '处理失败')
              : safeText('message.turnProcess.worked', '已完成');

          let turnModel = (hookedTurnModel && hookedTurnModel.model) ? hookedTurnModel : null;
          if (!turnModel) {
            try {
              if (turn.data && typeof turn.data.get === 'function') {
                const direct = turn.data.get('dsh-sync:turn-model') || null;
                if (direct && direct.model) turnModel = direct;
              }
            } catch (_) { turnModel = null; }
          }
          if (!turnModel && hookedModelSel) {
            const pick = (hookedModelSel.lastUsed && hookedModelSel.lastUsed.model)
              ? hookedModelSel.lastUsed
              : (hookedModelSel.pending && hookedModelSel.pending.model ? hookedModelSel.pending : null);
            if (pick) turnModel = pick;
          }
          if (!turnModel) {
            try {
              const sessionsSvc = ctx.get && ctx.get('sessions');
              const binding = sessionsSvc && typeof sessionsSvc.binding === 'function' && sessionId ? sessionsSvc.binding(sessionId) : null;
              const face = binding && binding.session && binding.session.projections && typeof binding.session.projections.faceOf === 'function'
                ? binding.session.projections.faceOf('modelSelection')
                : null;
              const ms = face && typeof face.getSnapshot === 'function' ? face.getSnapshot() : null;
              const pick = (ms && ms.lastUsed && ms.lastUsed.model) ? ms.lastUsed : (ms && ms.pending && ms.pending.model ? ms.pending : null);
              if (pick) turnModel = pick;
            } catch (_) { /* ignore */ }
          }
          const display = turnModel && turnModel.model ? resolveTurnModelDisplay(catalogGroups, turnModel) : null;
          const nodeData = (node && node.data) || {};

          return h(React.Fragment, null,
            h('span', { className: 'dsh-sync-sr-only', role: 'status', 'aria-live': 'polite', 'aria-atomic': 'true' }, announcement),
            h('button', {
              type: 'button',
              className: 'dsh-sync-turn-proc',
              'data-open': open || undefined,
              'data-turn-process': nodeData.turn,
              'data-turn-process-messages': nodeData.messageCount,
              'data-turn-process-tool-calls': nodeData.toolCallCount,
              'data-turn-process-subagents': nodeData.subagentCount,
              disabled: !canCollapse,
              'aria-expanded': turnProcess.hasContent ? open : undefined,
              onClick: (event) => {
                if (!canCollapse) return;
                try { event.currentTarget.focus(); } catch (_) { /* ignore */ }
                turnProcess.setOpen(!open);
              },
            },
              h('span', { className: 'dsh-sync-turn-proc-left' },
                h('span', { className: 'dsh-sync-turn-proc-label' },
                  label,
                  duration ? duration.map((part, idx) => h('span', { key: idx, className: part.numeric ? 'dsh-sync-turn-proc-num' : undefined }, part.text)) : null
                ),
                canCollapse ? CHEVRON_DOWN_ICON() : null
              ),
              display ? h('span', {
                className: 'dsh-sync-turn-model-pill' + (reason === 'error' ? ' is-error' : (stopped ? ' is-stopped' : '')),
                title: display.title,
              },
                h('span', { className: 'dsh-sync-turn-model-icon' }, MODEL_SPARK_ICON()),
                h('span', { className: 'dsh-sync-turn-model-name' }, display.name),
                display.effort ? h('span', { className: 'dsh-sync-turn-model-effort' }, display.effort) : null
              ) : null
            )
          );
        }

        try {
          ctx.slots.inject('conversation.chat.node', () => ctx.slots.register({
            name: 'conversation.chat.node',
            key: 'turn-process',
            locale: 'chat',
            priority: -10,
          }, TurnProcessWithModelView));
        } catch (err) {
          console.warn('[dsh-sync-center] conversation.chat.node inject failed:', err);
        }
      },
    };
  },
});
