/**
 * VRCX → n8n Bridge Script (WebSocket Client)
 *
 * 放在 %AppData%/VRCX/custom.js
 * 通过 WebSocket 连接 n8n VRCXEventTrigger 节点的 WS Server
 * 双向通信：推送事件 + 响应查询
 *
 * 使用方式：
 *   1. 将此文件内容合并到 %AppData%/VRCX/custom.js
 *   2. n8n 拖入 VRCX Event Trigger 节点，端口 29971
 *   3. VRCX 启动后自动连接
 *   4. 控制台：VrcxBridge.configure({ wsUrl: "ws://localhost:29971" })
 */
(() => {
    'use strict';

    const VERSION = '2.0.0';
    const STORAGE_KEY = 'vrcx_n8n_bridge_config';

    // ==================== 配置 ====================
    const defaultConfig = {
        enabled: true,
        wsUrl: 'ws://localhost:29971',
        events: {
            playerJoined: true,
            playerLeft: true,
            roomChanged: true,
            friendOnline: true,
            friendOffline: true,
            friendGps: true,
            friendStatus: true,
            locationSnapshot: false,
            snapshotInterval: 60000,
        },
        batchDelay: 300,
        dedupWindow: 10000,
        reconnectBaseDelay: 2000,
        reconnectMaxDelay: 30000,
        debug: false,
    };

    function loadConfig() {
        try {
            const raw = localStorage.getItem(STORAGE_KEY);
            if (!raw) return { ...defaultConfig };
            const saved = JSON.parse(raw);
            return { ...defaultConfig, ...saved, events: { ...defaultConfig.events, ...saved.events } };
        } catch {
            return { ...defaultConfig };
        }
    }

    function saveConfig(cfg) {
        localStorage.setItem(STORAGE_KEY, JSON.stringify(cfg));
    }

    let config = loadConfig();

    // ==================== 去重 ====================
    const recentEvents = new Map();

    function isDuplicate(key) {
        const now = Date.now();
        const lastTime = recentEvents.get(key);
        if (lastTime && (now - lastTime) < config.dedupWindow) return true;
        recentEvents.set(key, now);
        if (recentEvents.size > 500) {
            for (const [k, t] of recentEvents) {
                if (now - t > config.dedupWindow * 2) recentEvents.delete(k);
            }
        }
        return false;
    }

    // ==================== 批量发送 ====================
    let pendingEvents = [];
    let batchTimer = null;

    function queueEvent(event, data, locationContext) {
        if (!config.enabled || !ws || ws.readyState !== WebSocket.OPEN) return;

        const dedupKey = `${event}:${JSON.stringify(data)}`;
        if (isDuplicate(dedupKey)) {
            if (config.debug) console.log('[VrcxBridge] Deduped:', event);
            return;
        }

        pendingEvents.push({
            type: 'event',
            event,
            timestamp: new Date().toISOString(),
            data,
            ...(locationContext ? { location: locationContext } : {}),
        });

        if (batchTimer) clearTimeout(batchTimer);
        batchTimer = setTimeout(flushEvents, config.batchDelay);
    }

    function flushEvents() {
        if (pendingEvents.length === 0 || !ws || ws.readyState !== WebSocket.OPEN) return;

        const events = [...pendingEvents];
        pendingEvents = [];

        if (events.length === 1) {
            ws.send(JSON.stringify(events[0]));
        } else {
            ws.send(JSON.stringify({
                type: 'event',
                event: 'batch',
                timestamp: new Date().toISOString(),
                data: { events },
            }));
        }

        if (config.debug) console.log(`[VrcxBridge] Sent ${events.length} event(s)`);
    }

    // ==================== 查询响应 ====================
    const queryHandlers = {
        room: {
            'get-room-info': () => {
                const loc = getLocStore();
                if (!loc) return null;
                return {
                    location: loc.lastLocation?.location || '',
                    worldName: loc.lastLocation?.name || '',
                    playerCount: loc.lastLocation?.playerList?.size || 0,
                    friendCount: loc.lastLocation?.friendList?.size || 0,
                    timestamp: loc.lastLocation?.date || null,
                };
            },
            'get-players': () => {
                const loc = getLocStore();
                if (!loc?.lastLocation?.playerList) return [];
                return Array.from(loc.lastLocation.playerList.values()).map(p => ({
                    id: p.id || '',
                    displayName: p.displayName || '',
                }));
            },
            'get-friends-in-room': () => {
                const loc = getLocStore();
                if (!loc?.lastLocation?.friendList) return [];
                return Array.from(loc.lastLocation.friendList.values()).map(f => ({
                    id: f.id || '',
                    displayName: f.displayName || '',
                }));
            },
        },
        user: {
            'get-current-user': () => {
                try {
                    const store = getStore('user');
                    const u = store?.currentUser;
                    if (!u) return null;
                    return {
                        id: u.id || '',
                        displayName: u.displayName || '',
                        status: u.status || '',
                        statusDescription: u.statusDescription || '',
                        bio: u.bio || '',
                        currentAvatarImageUrl: u.currentAvatarImageUrl || '',
                    };
                } catch { return null; }
            },
            'get-status': () => {
                try {
                    const store = getStore('user');
                    const u = store?.currentUser;
                    return { status: u?.status || '', statusDescription: u?.statusDescription || '' };
                } catch { return null; }
            },
        },
        friends: {
            'get-online': () => {
                try {
                    const store = getStore('friend');
                    if (!store?.friends) return [];
                    return Array.from(store.friends.values())
                        .filter(f => f.state === 'online')
                        .map(f => ({
                            id: f.id || '',
                            displayName: f.displayName || '',
                            location: f.$location?.tag || '',
                            status: f.status || '',
                        }));
                } catch { return []; }
            },
            'get-count': () => {
                try {
                    const store = getStore('friend');
                    return { onlineCount: store?.onlineFriendCount || 0 };
                } catch { return { onlineCount: 0 }; }
            },
        },
        feed: {
            'get-recent': () => {
                try {
                    const store = getStore('sharedFeed');
                    if (!store?.sharedFeedData) return [];
                    return store.sharedFeedData.slice(0, 50).map(f => ({
                        type: f.type || '',
                        userId: f.userId || '',
                        displayName: f.displayName || '',
                        location: f.location || '',
                        worldName: f.worldName || '',
                        created_at: f.created_at || '',
                    }));
                } catch { return []; }
            },
        },
        system: {
            'get-status': () => {
                return {
                    bridgeVersion: VERSION,
                    wsConnected: ws && ws.readyState === WebSocket.OPEN,
                    clientCount: 1,
                    config: { enabled: config.enabled, wsUrl: config.wsUrl },
                };
            },
        },
    };

    function handleQuery(msg) {
        const { id, resource, operation, params } = msg;
        try {
            const handler = queryHandlers[resource]?.[operation];
            if (!handler) {
                send({ type: 'query-response', id, data: null, error: `Unknown query: ${resource}/${operation}` });
                return;
            }
            const data = handler(params || {});
            send({ type: 'query-response', id, data, error: null });
            if (config.debug) console.log(`[VrcxBridge] Query ${resource}/${operation} responded`);
        } catch (err) {
            send({ type: 'query-response', id, data: null, error: err.message });
        }
    }

    // ==================== 工具函数 ====================
    function getStore(name) {
        try {
            const pinia = window.$pinia;
            if (!pinia?._s) return null;
            return pinia._s.get(name) || null;
        } catch { return null; }
    }

    function getLocStore() {
        return getStore('location');
    }

    function getLocationContext() {
        const loc = getLocStore();
        if (!loc) return null;
        return {
            location: loc.lastLocation?.location || '',
            worldName: loc.lastLocation?.name || '',
            playerCount: loc.lastLocation?.playerList?.size || 0,
        };
    }

    // ==================== WebSocket ====================
    let ws = null;
    let reconnectDelay = 2000;
    let reconnectTimer = null;
    let watchers = [];
    let snapshotTimer = null;
    let initialized = false;

    function send(obj) {
        if (ws && ws.readyState === WebSocket.OPEN) {
            ws.send(JSON.stringify(obj));
        }
    }

    function connect() {
        if (!config.enabled) return;

        try {
            ws = new WebSocket(config.wsUrl);
        } catch (err) {
            if (config.debug) console.warn('[VrcxBridge] WS create failed:', err.message);
            scheduleReconnect();
            return;
        }

        ws.onopen = () => {
            console.log(`[VrcxBridge] Connected to ${config.wsUrl}`);
            reconnectDelay = config.reconnectBaseDelay;

            // Send initial status
            send({
                type: 'event',
                event: 'bridge-connected',
                timestamp: new Date().toISOString(),
                data: { version: VERSION, location: getLocationContext() },
            });
        };

        ws.onmessage = (evt) => {
            try {
                const msg = JSON.parse(evt.data);
                if (msg.type === 'query') {
                    handleQuery(msg);
                }
            } catch (err) {
                if (config.debug) console.warn('[VrcxBridge] Message parse error:', err.message);
            }
        };

        ws.onclose = () => {
            if (config.debug) console.log('[VrcxBridge] Disconnected');
            scheduleReconnect();
        };

        ws.onerror = () => {
            // onclose will fire after this
        };
    }

    function scheduleReconnect() {
        if (reconnectTimer) return;
        const delay = Math.min(reconnectDelay, config.reconnectMaxDelay);
        if (config.debug) console.log(`[VrcxBridge] Reconnecting in ${delay / 1000}s...`);
        reconnectTimer = setTimeout(() => {
            reconnectTimer = null;
            reconnectDelay *= 2;
            connect();
        }, delay);
    }

    // ==================== Watchers ====================
    let prevPlayerIds = new Set();
    let prevLocation = '';
    let prevFriendFeed = [];

    function setupWatchers() {
        const Vue = window.Vue;
        const watchFn = Vue?.watch;
        if (!watchFn) {
            console.warn('[VrcxBridge] Vue.watch not available, using poll-based monitoring');
            setupPollWatchers();
            return;
        }

        const locStore = getLocStore();
        const sharedFeedStore = getStore('sharedFeed');

        // Player list changes
        if (locStore && config.events.playerJoined && config.events.playerLeft) {
            try {
                watchFn(
                    () => locStore.lastLocation?.playerList,
                    (newList) => {
                        if (!newList || !(newList instanceof Map)) return;
                        const currentIds = new Set(newList.keys());
                        const locCtx = getLocationContext();

                        for (const id of currentIds) {
                            if (!prevPlayerIds.has(id)) {
                                const p = newList.get(id);
                                queueEvent('player-joined', { userId: id, displayName: p?.displayName || id }, locCtx);
                            }
                        }
                        for (const id of prevPlayerIds) {
                            if (!currentIds.has(id)) {
                                queueEvent('player-left', { userId: id }, locCtx);
                            }
                        }
                        prevPlayerIds = currentIds;
                    },
                    { deep: true }
                );
            } catch (e) {
                if (config.debug) console.warn('[VrcxBridge] playerList watch failed:', e.message);
            }
        }

        // Location changes
        if (locStore && config.events.roomChanged) {
            try {
                watchFn(
                    () => locStore.lastLocation?.location,
                    (newLoc) => {
                        if (!newLoc || newLoc === prevLocation || newLoc === 'traveling') return;
                        const oldLoc = prevLocation;
                        prevLocation = newLoc;
                        if (!oldLoc) return; // skip initial
                        queueEvent('room-changed', { from: oldLoc, to: newLoc, worldName: locStore.lastLocation?.name || '' }, getLocationContext());
                    }
                );
            } catch (e) {
                if (config.debug) console.warn('[VrcxBridge] location watch failed:', e.message);
            }
        }

        // Friend feed events
        if (sharedFeedStore) {
            try {
                watchFn(
                    () => sharedFeedStore.sharedFeedData,
                    (newFeed) => {
                        if (!Array.isArray(newFeed)) return;
                        const prevSet = new Set(prevFriendFeed.map(f => `${f.type}:${f.userId}:${f.created_at}`));
                        const locCtx = getLocationContext();

                        for (const entry of newFeed) {
                            const key = `${entry.type}:${entry.userId}:${entry.created_at}`;
                            if (prevSet.has(key)) continue;

                            let eventType = null;
                            let eventData = {};

                            switch (entry.type) {
                                case 'Online':
                                    if (config.events.friendOnline) {
                                        eventType = 'friend-online';
                                        eventData = { userId: entry.userId, displayName: entry.displayName, location: entry.location, worldName: entry.worldName };
                                    }
                                    break;
                                case 'Offline':
                                    if (config.events.friendOffline) {
                                        eventType = 'friend-offline';
                                        eventData = { userId: entry.userId, displayName: entry.displayName };
                                    }
                                    break;
                                case 'GPS':
                                    if (config.events.friendGps) {
                                        eventType = 'friend-gps';
                                        eventData = { userId: entry.userId, displayName: entry.displayName, location: entry.location, worldName: entry.worldName, previousLocation: entry.previousLocation };
                                    }
                                    break;
                                case 'Status':
                                    if (config.events.friendStatus) {
                                        eventType = 'friend-status';
                                        eventData = { userId: entry.userId, displayName: entry.displayName, status: entry.status, statusDescription: entry.statusDescription, previousStatus: entry.previousStatus };
                                    }
                                    break;
                            }

                            if (eventType) queueEvent(eventType, eventData, locCtx);
                        }

                        prevFriendFeed = newFeed.slice(0, 200);
                    },
                    { deep: false }
                );
            } catch (e) {
                if (config.debug) console.warn('[VrcxBridge] sharedFeed watch failed:', e.message);
            }
        }
    }

    // Poll-based fallback
    function setupPollWatchers() {
        let lastPlayerIds = new Set();
        let lastLocation = '';

        const poll = setInterval(() => {
            if (!config.enabled || !ws || ws.readyState !== WebSocket.OPEN) return;

            const locStore = getLocStore();
            const locCtx = getLocationContext();

            // Player list
            if (locStore && (config.events.playerJoined || config.events.playerLeft)) {
                const playerList = locStore.lastLocation?.playerList;
                if (playerList instanceof Map) {
                    const currentIds = new Set(playerList.keys());
                    for (const id of currentIds) {
                        if (!lastPlayerIds.has(id)) {
                            queueEvent('player-joined', { userId: id, displayName: playerList.get(id)?.displayName || id }, locCtx);
                        }
                    }
                    for (const id of lastPlayerIds) {
                        if (!currentIds.has(id)) queueEvent('player-left', { userId: id }, locCtx);
                    }
                    lastPlayerIds = currentIds;
                }
            }

            // Location
            if (locStore && config.events.roomChanged) {
                const currentLoc = locStore.lastLocation?.location || '';
                if (currentLoc && currentLoc !== lastLocation && currentLoc !== 'traveling' && lastLocation) {
                    queueEvent('room-changed', { from: lastLocation, to: currentLoc, worldName: locStore.lastLocation?.name || '' }, locCtx);
                }
                lastLocation = currentLoc;
            }
        }, 2000);

        watchers.push(poll);
    }

    // Snapshot timer
    function startSnapshot() {
        if (snapshotTimer) clearInterval(snapshotTimer);
        if (!config.events.locationSnapshot) return;

        snapshotTimer = setInterval(() => {
            if (!config.enabled) return;
            const locCtx = getLocationContext();
            if (!locCtx?.location) return;

            const locStore = getLocStore();
            const players = locStore?.lastLocation?.playerList instanceof Map
                ? Array.from(locStore.lastLocation.playerList.values()).map(p => ({ id: p.id, displayName: p.displayName }))
                : [];
            const friends = locStore?.lastLocation?.friendList instanceof Map
                ? Array.from(locStore.lastLocation.friendList.values()).map(f => ({ id: f.id, displayName: f.displayName }))
                : [];

            queueEvent('location-snapshot', { playerList: players, friendList: friends }, locCtx);
        }, config.events.snapshotInterval);
    }

    // ==================== 初始化 ====================
    async function waitForDeps() {
        let attempts = 0;
        while (attempts < 60) {
            if (window.$pinia?._s) return true;
            await new Promise(r => setTimeout(r, 1000));
            attempts++;
        }
        return false;
    }

    async function init() {
        if (initialized) return;
        initialized = true;

        console.log(`[VrcxBridge] v${VERSION} starting...`);

        const ready = await waitForDeps();
        if (!ready) {
            console.error('[VrcxBridge] Timed out waiting for VRCX Pinia stores');
            return;
        }

        // Init state
        const locStore = getLocStore();
        if (locStore?.lastLocation?.playerList instanceof Map) {
            prevPlayerIds = new Set(locStore.lastLocation.playerList.keys());
        }
        prevLocation = locStore?.lastLocation?.location || '';

        setupWatchers();
        startSnapshot();
        connect();

        console.log(`[VrcxBridge] Initialized → ${config.wsUrl}`);
    }

    // ==================== 公开接口 ====================
    const VrcxBridge = {
        version: VERSION,

        configure(newConfig) {
            if (newConfig) {
                const oldWsUrl = config.wsUrl;
                config = { ...config, ...newConfig, events: { ...config.events, ...(newConfig.events || {}) } };
                saveConfig(config);
                console.log('[VrcxBridge] Config updated:', config);
                if (newConfig.wsUrl && newConfig.wsUrl !== oldWsUrl) {
                    if (ws) { ws.close(); ws = null; }
                    connect();
                }
            } else {
                console.log('[VrcxBridge] Current config:', config);
            }
            return config;
        },

        enable() { config.enabled = true; saveConfig(config); connect(); console.log('[VrcxBridge] Enabled'); },
        disable() { config.enabled = false; saveConfig(config); if (ws) ws.close(); console.log('[VrcxBridge] Disabled'); },

        status() {
            return {
                version: VERSION,
                enabled: config.enabled,
                wsUrl: config.wsUrl,
                connected: ws && ws.readyState === WebSocket.OPEN,
                pendingEvents: pendingEvents.length,
                playerCount: prevPlayerIds.size,
                currentLocation: prevLocation,
            };
        },

        snapshot() {
            const locCtx = getLocationContext();
            if (!locCtx) { console.warn('[VrcxBridge] No location data'); return; }
            const locStore = getLocStore();
            const players = locStore?.lastLocation?.playerList instanceof Map
                ? Array.from(locStore.lastLocation.playerList.values()).map(p => ({ id: p.id, displayName: p.displayName }))
                : [];
            queueEvent('location-snapshot', { playerList: players }, locCtx);
            console.log('[VrcxBridge] Snapshot sent');
        },

        disconnect() { if (ws) { ws.close(); ws = null; } },
        reconnect() { if (ws) ws.close(); reconnectDelay = config.reconnectBaseDelay; connect(); },

        destroy() {
            for (const w of watchers) clearInterval(w);
            watchers = [];
            if (snapshotTimer) clearInterval(snapshotTimer);
            if (reconnectTimer) clearTimeout(reconnectTimer);
            if (batchTimer) clearTimeout(batchTimer);
            if (ws) ws.close();
            initialized = false;
            console.log('[VrcxBridge] Destroyed');
        },
    };

    window.VrcxBridge = VrcxBridge;
    init();
})();
