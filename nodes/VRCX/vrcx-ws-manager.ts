/**
 * Shared VRCX WebSocket server manager (singleton).
 * Used by both VRCXEventTrigger (trigger) and VRCXQuery (regular node).
 */
import { WebSocketServer, WebSocket } from 'ws';
import { setTimeout as nodeSetTimeout, clearTimeout as nodeClearTimeout } from 'timers';
import { v4 as uuidv4 } from 'uuid';

// ===== Protocol Types =====

export interface VrcxMessage {
    type: string;
    [key: string]: unknown;
}

export interface VrcxEvent extends VrcxMessage {
    type: 'event';
    event: string;
    timestamp: string;
    data: Record<string, unknown>;
    location?: Record<string, unknown>;
}

export interface VrcxQueryRequest {
    type: 'query';
    id: string;
    resource: string;
    operation: string;
    params?: Record<string, unknown>;
}

export interface VrcxQueryResponse {
    type: 'query-response';
    id: string;
    data: unknown;
    error?: string;
}

export interface VrcxPong {
    type: 'pong';
    timestamp: string;
}

// ===== Pending Query Tracker =====

interface PendingQuery {
    resolve: (data: unknown) => void;
    reject: (err: Error) => void;
    timer: ReturnType<typeof nodeSetTimeout>;
}

// ===== Singleton Manager =====

class VrcxWsManager {
    private wss: WebSocketServer | null = null;
    private clients: Set<WebSocket> = new Set();
    private pendingQueries: Map<string, PendingQuery> = new Map();
    private eventListeners: Array<(event: VrcxEvent) => void> = [];
    private port: number = 0;
    private started = false;

    get isRunning(): boolean {
        return this.started && this.wss !== null;
    }

    get clientCount(): number {
        return this.clients.size;
    }

    get currentPort(): number {
        return this.port;
    }

    start(port: number): Promise<void> {
        return new Promise((resolve, reject) => {
            if (this.started && this.port === port) {
                resolve();
                return;
            }

            this.stop();

            this.port = port;
            this.wss = new WebSocketServer({ port });

            this.wss.on('listening', () => {
                this.started = true;
                resolve();
            });

            this.wss.on('error', (err) => {
                if (!this.started) {
                    reject(err);
                }
            });

            this.wss.on('connection', (ws) => {
                this.clients.add(ws);

                ws.on('message', (raw) => {
                    try {
                        const msg = JSON.parse(raw.toString()) as VrcxMessage;
                        this.handleMessage(msg);
                    } catch {
                        // ignore malformed messages
                    }
                });

                ws.on('close', () => {
                    this.clients.delete(ws);
                });

                ws.on('error', () => {
                    this.clients.delete(ws);
                });
            });
        });
    }

    stop(): void {
        // Reject all pending queries
        for (const [, pending] of this.pendingQueries) {
            nodeClearTimeout(pending.timer);
            pending.reject(new Error('WebSocket server stopped'));
        }
        this.pendingQueries.clear();

        // Close all clients
        for (const client of this.clients) {
            try { client.close(); } catch { /* ignore */ }
        }
        this.clients.clear();

        // Close server
        if (this.wss) {
            this.wss.close();
            this.wss = null;
        }
        this.started = false;
    }

    private handleMessage(msg: VrcxMessage): void {
        switch (msg.type) {
            case 'event': {
                const event = msg as VrcxEvent;
                for (const listener of this.eventListeners) {
                    try { listener(event); } catch { /* ignore */ }
                }
                break;
            }
            case 'query-response': {
                const resp = msg as unknown as VrcxQueryResponse;
                const pending = this.pendingQueries.get(resp.id);
                if (pending) {
                    this.pendingQueries.delete(resp.id);
                    nodeClearTimeout(pending.timer);
                    if (resp.error) {
                        pending.reject(new Error(resp.error));
                    } else {
                        pending.resolve(resp.data);
                    }
                }
                break;
            }
            // pong, etc. - ignore for now
        }
    }

    /** Send a query to connected VRCX client and wait for response */
    query(resource: string, operation: string, params?: Record<string, unknown>, timeoutMs = 10000): Promise<unknown> {
        return new Promise((resolve, reject) => {
            if (this.clients.size === 0) {
                reject(new Error('No VRCX clients connected'));
                return;
            }

            const id = uuidv4();
            const request: VrcxQueryRequest = {
                type: 'query',
                id,
                resource,
                operation,
                params,
            };

            const timer = nodeSetTimeout(() => {
                this.pendingQueries.delete(id);
                reject(new Error(`Query timed out after ${timeoutMs}ms: ${resource}/${operation}`));
            }, timeoutMs);

            this.pendingQueries.set(id, { resolve, reject, timer });

            // Send to all connected clients (usually just one)
            const payload = JSON.stringify(request);
            for (const client of this.clients) {
                if (client.readyState === WebSocket.OPEN) {
                    client.send(payload);
                }
            }
        });
    }

    /** Register a listener for incoming VRCX events */
    onEvent(listener: (event: VrcxEvent) => void): () => void {
        this.eventListeners.push(listener);
        return () => {
            const idx = this.eventListeners.indexOf(listener);
            if (idx >= 0) this.eventListeners.splice(idx, 1);
        };
    }
}

// Singleton
export const vrcxWsManager = new VrcxWsManager();
