/**
 * 测试脚本：验证 WS 通信协议 + Database 读库
 * 
 * 运行: node test-vrcx.js
 */
const WebSocket = require('ws');
const path = require('path');
const fs = require('fs');

const WS_PORT = 29971;
const DB_PATH = path.join(process.env.APPDATA, 'VRCX', 'VRCX.sqlite3');
let passed = 0;
let failed = 0;

function ok(name) { passed++; console.log(`  [PASS] ${name}`); }
function fail(name, err) { failed++; console.error(`  [FAIL] ${name}: ${err}`); }

// ====== Test 1: WS Server + Client Protocol ======
async function testWsProtocol() {
    console.log('\n=== Test 1: WS Communication Protocol ===\n');

    return new Promise((resolve) => {
        // Start WS server (same as VRCXEventTrigger does)
        const wss = new WebSocket.Server({ port: WS_PORT }, () => {
            ok(`WS Server started on port ${WS_PORT}`);

            // Connect a mock VRCX client (same as custom.js does)
            const client = new WebSocket(`ws://localhost:${WS_PORT}`);
            let queryReceived = false;

            client.on('open', () => {
                ok('Mock VRCX client connected');

                // Test 1a: Client sends event (like custom.js push)
                client.send(JSON.stringify({
                    type: 'event',
                    event: 'player-joined',
                    timestamp: new Date().toISOString(),
                    data: { userId: 'usr_test-1234', displayName: 'TestPlayer' },
                    location: { location: 'wrld_test:12345~region(jp)', worldName: 'Test World', playerCount: 5 },
                }));
                ok('Client sent player-joined event');
            });

            client.on('message', (raw) => {
                // Test 1c: Client receives query from server
                const msg = JSON.parse(raw.toString());
                if (msg.type === 'query') {
                    queryReceived = true;
                    ok(`Client received query: ${msg.resource}/${msg.operation}`);

                    // Client responds with data (like custom.js handleQuery)
                    client.send(JSON.stringify({
                        type: 'query-response',
                        id: msg.id,
                        data: {
                            location: 'wrld_test:12345~region(jp)',
                            worldName: 'Test World',
                            playerCount: 5,
                            friendCount: 2,
                        },
                        error: null,
                    }));
                    ok('Client sent query-response');
                }
            });

            // Server receives and validates
            wss.on('connection', (ws) => {
                ok('Server accepted client connection');

                ws.on('message', (raw) => {
                    const msg = JSON.parse(raw.toString());

                    if (msg.type === 'event' && msg.event === 'player-joined') {
                        ok(`Server received event: ${msg.event}`);
                        if (msg.data.userId === 'usr_test-1234') ok('Event data integrity verified');
                        else fail('Event data', 'userId mismatch');
                        if (msg.location?.worldName === 'Test World') ok('Location context included');
                        else fail('Location context', 'missing or wrong');

                        // Test 1b: Server sends query to client (like VRCXQuery does)
                        const { v4: uuidv4 } = require('uuid');
                        const queryId = uuidv4();
                        ws.send(JSON.stringify({
                            type: 'query',
                            id: queryId,
                            resource: 'room',
                            operation: 'get-room-info',
                        }));
                        ok('Server sent query: room/get-room-info');

                        // Wait for query response
                        setTimeout(() => {
                            if (queryReceived) ok('Query-response round-trip complete');
                            else fail('Query-response', 'No response received');

                            // Cleanup
                            client.close();
                            wss.close(() => {
                                ok('WS cleanup complete');
                                resolve();
                            });
                        }, 500);
                    }
                });
            });

            client.on('error', (err) => fail('Client WS error', err.message));
        });

        wss.on('error', (err) => fail('Server WS error', err.message));
    });
}

// ====== Test 2: Database Reading ======
async function testDatabase() {
    console.log('\n=== Test 2: Database Reading ===\n');

    if (!fs.existsSync(DB_PATH)) {
        fail('Database file', `Not found at ${DB_PATH}`);
        return;
    }
    ok(`Database found: ${DB_PATH}`);
    console.log(`    Size: ${(fs.statSync(DB_PATH).size / 1024 / 1024).toFixed(1)} MB`);

    // Use sql.js to read
    const initSqlJs = require('sql.js');
    const SQL = await initSqlJs();
    const buffer = fs.readFileSync(DB_PATH);
    const db = new SQL.Database(new Uint8Array(buffer));
    ok('Database opened with sql.js');

    // Test 2a: List tables
    const tablesResult = db.exec("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name");
    if (tablesResult.length > 0) {
        const tableNames = tablesResult[0].values.map(r => r[0]);
        ok(`Found ${tableNames.length} tables`);
        console.log(`    Tables: ${tableNames.slice(0, 10).join(', ')}${tableNames.length > 10 ? '...' : ''}`);

        // Test 2b: Detect user prefix
        const prefixTables = tableNames.filter(t => t.endsWith('_friend_log_current'));
        if (prefixTables.length > 0) {
            const prefix = prefixTables[0].replace('_friend_log_current', '');
            ok(`User prefix detected: ${prefix}`);

            // Test 2c: Read friend log
            const friends = db.exec(`SELECT COUNT(*) as cnt FROM ${prefix}_friend_log_current`);
            if (friends.length > 0) {
                ok(`Friend log current: ${friends[0].values[0][0]} entries`);
            }

            // Test 2d: Read feed GPS
            const feedGps = db.exec(`SELECT COUNT(*) as cnt FROM ${prefix}_feed_gps`);
            if (feedGps.length > 0) {
                ok(`Feed GPS: ${feedGps[0].values[0][0]} entries`);
            }

            // Test 2e: Read gamelog_location
            const gamelog = db.exec("SELECT COUNT(*) as cnt FROM gamelog_location");
            if (gamelog.length > 0) {
                ok(`GameLog locations: ${gamelog[0].values[0][0]} entries`);
            }

            // Test 2f: Sample data query
            const sample = db.exec(`SELECT display_name, location, created_at FROM ${prefix}_feed_gps ORDER BY created_at DESC LIMIT 3`);
            if (sample.length > 0 && sample[0].values.length > 0) {
                ok('Sample feed_gps query returned data:');
                for (const row of sample[0].values) {
                    console.log(`    ${row[0]} @ ${row[1]} (${row[2]})`);
                }
            } else {
                ok('Feed GPS table is empty (no data yet, but query works)');
            }

            // Test 2g: Gamelog join/leave
            const joinLeave = db.exec("SELECT display_name, type, created_at FROM gamelog_join_leave ORDER BY created_at DESC LIMIT 3");
            if (joinLeave.length > 0 && joinLeave[0].values.length > 0) {
                ok('Sample gamelog_join_leave query:');
                for (const row of joinLeave[0].values) {
                    console.log(`    ${row[0]} ${row[1]} (${row[2]})`);
                }
            }
        } else {
            fail('User prefix', 'No *_friend_log_current table found');
        }
    } else {
        fail('Tables', 'No tables found in database');
    }

    db.close();
    ok('Database closed cleanly');
}

// ====== Run ======
(async () => {
    console.log('VRCX n8n Nodes - Test Suite');
    console.log('===========================\n');

    try {
        await testWsProtocol();
    } catch (err) {
        fail('WS Protocol', err.message);
    }

    try {
        await testDatabase();
    } catch (err) {
        fail('Database', err.message);
    }

    console.log('\n===========================');
    console.log(`Results: ${passed} passed, ${failed} failed`);
    process.exit(failed > 0 ? 1 : 0);
})();
