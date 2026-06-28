import {
    INodeType,
    INodeTypeDescription,
    IExecuteFunctions,
    INodeExecutionData,
    INodeProperties,
    IDataObject,
    NodeOperationError,
} from 'n8n-workflow';
import * as fs from 'fs';
import * as path from 'path';

// sql.js types
interface SqlJsDatabase {
    exec(sql: string, params?: unknown[]): { columns: string[]; values: unknown[][] }[];
    close(): void;
}

interface SqlJsStatic {
    Database: new (buffer?: ArrayBuffer | Uint8Array) => SqlJsDatabase;
}

// Predefined query templates per resource+operation
function buildQuery(resource: string, operation: string, p: QueryParams): { sql: string; params: unknown[] } {
    const key = `${resource}/${operation}`;
    switch (key) {
        // === Feed ===
        case 'feed/Get GPS History':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_gps WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'feed/Get Status History':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_status WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'feed/Get Bio History':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_bio WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'feed/Get Avatar History':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_avatar WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'feed/Get Online/Offline History':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_online_offline WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'feed/Search Feed':
            return {
                sql: `SELECT * FROM ${p.prefix}_feed_gps WHERE (display_name LIKE ? OR world_name LIKE ? OR location LIKE ?)${p.dateFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [p.search, p.search, p.search, ...p.dateValues, p.limit, p.offset],
            };
        // === GameLog ===
        case 'gamelog/Get Location History':
            return {
                sql: `SELECT * FROM gamelog_location WHERE 1=1${p.dateFilter}${p.worldFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.worldValue, p.limit, p.offset],
            };
        case 'gamelog/Get Join/Leave Events':
            return {
                sql: `SELECT * FROM gamelog_join_leave WHERE 1=1${p.dateFilter}${p.userIdFilter}${p.displayNameFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, ...p.displayNameValue, p.limit, p.offset],
            };
        case 'gamelog/Get Video Play History':
            return {
                sql: `SELECT * FROM gamelog_video_play WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'gamelog/Get Portal Spawns':
            return {
                sql: `SELECT * FROM gamelog_portal_spawn WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'gamelog/Get External Messages':
            return {
                sql: `SELECT * FROM gamelog_external WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        // === Friends ===
        case 'friends/Get Current Friends':
            return {
                sql: `SELECT * FROM ${p.prefix}_friend_log_current ORDER BY friend_number ASC LIMIT ? OFFSET ?`,
                params: [p.limit, p.offset],
            };
        case 'friends/Get Friend History':
            return {
                sql: `SELECT * FROM ${p.prefix}_friend_log_history WHERE 1=1${p.dateFilter}${p.userIdFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.userIdValue, p.limit, p.offset],
            };
        case 'friends/Get Mutual Friends':
            return {
                sql: `SELECT mgf.friend_id, mgm.last_fetched_at FROM ${p.prefix}_mutual_graph_friends mgf LEFT JOIN ${p.prefix}_mutual_graph_meta mgm ON mgf.friend_id = mgm.friend_id LIMIT ? OFFSET ?`,
                params: [p.limit, p.offset],
            };
        case 'friends/Get Mutual Links For User':
            return {
                sql: `SELECT mutual_id FROM ${p.prefix}_mutual_graph_links WHERE friend_id = ?`,
                params: [p.userId],
            };
        case 'friends/Search Friends':
            return {
                sql: `SELECT * FROM ${p.prefix}_friend_log_current WHERE display_name LIKE ? ORDER BY friend_number ASC LIMIT ? OFFSET ?`,
                params: [p.search, p.limit, p.offset],
            };
        // === Favorites ===
        case 'favorites/Get Favorite Worlds':
            return {
                sql: `SELECT fw.*, cw.name as world_name, cw.author_name, cw.image_url, cw.thumbnail_image_url FROM favorite_world fw LEFT JOIN cache_world cw ON fw.world_id = cw.id WHERE 1=1${p.groupFilter} ORDER BY fw.created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.groupValue, p.limit, p.offset],
            };
        case 'favorites/Get Favorite Avatars':
            return {
                sql: `SELECT fa.*, ca.name as avatar_name, ca.author_name, ca.image_url FROM favorite_avatar fa LEFT JOIN cache_avatar ca ON fa.avatar_id = ca.id WHERE 1=1${p.groupFilter} ORDER BY fa.created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.groupValue, p.limit, p.offset],
            };
        case 'favorites/Get Favorite Friends':
            return {
                sql: `SELECT * FROM favorite_friend WHERE 1=1${p.groupFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.groupValue, p.limit, p.offset],
            };
        // === Memos ===
        case 'memos/Get User Memos':
            return {
                sql: `SELECT * FROM memos WHERE 1=1${p.searchFilter} ORDER BY edited_at DESC LIMIT ? OFFSET ?`,
                params: [...p.searchValues, p.limit, p.offset],
            };
        case 'memos/Get World Memos':
            return {
                sql: `SELECT * FROM world_memos WHERE 1=1${p.searchFilter} ORDER BY edited_at DESC LIMIT ? OFFSET ?`,
                params: [...p.searchValues, p.limit, p.offset],
            };
        case 'memos/Get Avatar Memos':
            return {
                sql: `SELECT * FROM avatar_memos WHERE 1=1${p.searchFilter} ORDER BY edited_at DESC LIMIT ? OFFSET ?`,
                params: [...p.searchValues, p.limit, p.offset],
            };
        // === Notifications ===
        case 'notifications/Get Notifications':
            return {
                sql: `SELECT * FROM ${p.prefix}_notifications WHERE 1=1${p.dateFilter}${p.typeFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.typeValue, p.limit, p.offset],
            };
        case 'notifications/Get Notifications V2':
            return {
                sql: `SELECT * FROM ${p.prefix}_notifications_v2 WHERE 1=1${p.dateFilter}${p.typeFilter} ORDER BY created_at DESC LIMIT ? OFFSET ?`,
                params: [...p.dateValues, ...p.typeValue, p.limit, p.offset],
            };
        // === Moderation ===
        case 'moderation/Get Blocked Users':
            return {
                sql: `SELECT * FROM ${p.prefix}_moderation WHERE block = 1 ORDER BY updated_at DESC LIMIT ? OFFSET ?`,
                params: [p.limit, p.offset],
            };
        case 'moderation/Get Muted Users':
            return {
                sql: `SELECT * FROM ${p.prefix}_moderation WHERE mute = 1 ORDER BY updated_at DESC LIMIT ? OFFSET ?`,
                params: [p.limit, p.offset],
            };
        case 'moderation/Get All Moderations':
            return {
                sql: `SELECT * FROM ${p.prefix}_moderation ORDER BY updated_at DESC LIMIT ? OFFSET ?`,
                params: [p.limit, p.offset],
            };
        // === Cache ===
        case 'cache/Get Cached World':
            return {
                sql: 'SELECT * FROM cache_world WHERE id = ?',
                params: [p.worldId],
            };
        case 'cache/Search Cached Worlds':
            return {
                sql: 'SELECT * FROM cache_world WHERE name LIKE ? ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                params: [p.search, p.limit, p.offset],
            };
        case 'cache/Get Cached Avatar':
            return {
                sql: 'SELECT * FROM cache_avatar WHERE id = ?',
                params: [p.avatarId],
            };
        case 'cache/Search Cached Avatars':
            return {
                sql: 'SELECT * FROM cache_avatar WHERE name LIKE ? ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                params: [p.search, p.limit, p.offset],
            };
        case 'cache/Get Avatar Tags':
            return {
                sql: p.avatarId ? 'SELECT * FROM avatar_tags WHERE avatar_id = ?' : 'SELECT * FROM avatar_tags LIMIT ? OFFSET ?',
                params: p.avatarId ? [p.avatarId] : [p.limit, p.offset],
            };
        // === Room (from gamelog_join_leave) ===
        case 'room/Get Current Room Players': {
            // 找到最近的 location，然后查该 location 最后一次 join 后没有 leave 的玩家
            return {
                sql: `WITH current_loc AS (
                    SELECT location FROM gamelog_location ORDER BY created_at DESC LIMIT 1
                ),
                last_events AS (
                    SELECT jl.display_name, jl.user_id, jl.type, jl.created_at,
                           ROW_NUMBER() OVER (PARTITION BY jl.display_name ORDER BY jl.created_at DESC) as rn
                    FROM gamelog_join_leave jl, current_loc cl
                    WHERE jl.location = cl.location
                )
                SELECT display_name, user_id, created_at as last_seen
                FROM last_events
                WHERE rn = 1 AND type = 'OnPlayerJoined'
                ORDER BY created_at DESC`,
                params: [],
            };
        }
        case 'room/Get Current World': {
            return {
                sql: 'SELECT * FROM gamelog_location ORDER BY created_at DESC LIMIT 1',
                params: [],
            };
        }
        default:
            throw new Error(`Unknown operation: ${key}`);
    }
}

interface QueryParams {
    prefix: string;
    limit: number;
    offset: number;
    dateFilter: string;
    dateValues: unknown[];
    userIdFilter: string;
    userIdValue: unknown[];
    userId: string;
    worldId: string;
    avatarId: string;
    search: string;
    worldFilter: string;
    worldValue: unknown[];
    displayNameFilter: string;
    displayNameValue: unknown[];
    groupFilter: string;
    groupValue: unknown[];
    searchFilter: string;
    searchValues: unknown[];
    typeFilter: string;
    typeValue: unknown[];
}

export class VRCXDatabase implements INodeType {
    description: INodeTypeDescription = {
        displayName: 'VRCX Database',
        name: 'vrcxDatabase',
        icon: 'file:../../icons/vrcx.svg',
        group: ['transform'],
        version: 1,
        subtitle: '={{$parameter["resource"]}} : {{$parameter["operation"]}}',
        description: 'Read data directly from VRCX database. Works even when VRCX is not running.',
        defaults: { name: 'VRCX SQLite' },
        inputs: ['main'],
        outputs: ['main'],
        properties: [
            {
                displayName: 'Database Path',
                name: 'dbPath',
                type: 'string',
                default: '',
                placeholder: 'Leave empty for auto-detect (%AppData%/VRCX/VRCX.sqlite3)',
                description: 'Path to VRCX database file. Leave empty to auto-detect.',
            },
            {
                displayName: 'User Prefix',
                name: 'userPrefix',
                type: 'string',
                default: '',
                placeholder: 'e.g. 87654321abcdef12',
                description: 'VRChat user ID cleaned (remove usr_, hyphens, underscores). Auto-detected from DB if empty.',
            },
            {
                displayName: 'Resource',
                name: 'resource',
                type: 'options',
                options: [
                    { name: 'Feed (Status/Bio/Avatar/GPS)', value: 'feed' },
                    { name: 'Game Log (Location/Join/Video)', value: 'gamelog' },
                    { name: 'Friends', value: 'friends' },
                    { name: 'Favorites', value: 'favorites' },
                    { name: 'Memos', value: 'memos' },
                    { name: 'Notifications', value: 'notifications' },
                    { name: 'Moderation', value: 'moderation' },
                    { name: 'Cache (World/Avatar)', value: 'cache' },
                    { name: 'Custom SQL', value: 'customsql' },
                    { name: 'Room (Current Players)', value: 'room' },
                ],
                default: 'feed',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['feed'] } },
                options: [
                    { name: 'Get GPS History', value: 'Get GPS History' },
                    { name: 'Get Status History', value: 'Get Status History' },
                    { name: 'Get Bio History', value: 'Get Bio History' },
                    { name: 'Get Avatar History', value: 'Get Avatar History' },
                    { name: 'Get Online/Offline History', value: 'Get Online/Offline History' },
                    { name: 'Search Feed', value: 'Search Feed' },
                ],
                default: 'Get GPS History',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['gamelog'] } },
                options: [
                    { name: 'Get Location History', value: 'Get Location History' },
                    { name: 'Get Join/Leave Events', value: 'Get Join/Leave Events' },
                    { name: 'Get Video Play History', value: 'Get Video Play History' },
                    { name: 'Get Portal Spawns', value: 'Get Portal Spawns' },
                    { name: 'Get External Messages', value: 'Get External Messages' },
                ],
                default: 'Get Location History',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['friends'] } },
                options: [
                    { name: 'Get Current Friends', value: 'Get Current Friends' },
                    { name: 'Get Friend History', value: 'Get Friend History' },
                    { name: 'Get Mutual Friends', value: 'Get Mutual Friends' },
                    { name: 'Get Mutual Links For User', value: 'Get Mutual Links For User' },
                    { name: 'Search Friends', value: 'Search Friends' },
                ],
                default: 'Get Current Friends',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['favorites'] } },
                options: [
                    { name: 'Get Favorite Worlds', value: 'Get Favorite Worlds' },
                    { name: 'Get Favorite Avatars', value: 'Get Favorite Avatars' },
                    { name: 'Get Favorite Friends', value: 'Get Favorite Friends' },
                ],
                default: 'Get Favorite Worlds',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['memos'] } },
                options: [
                    { name: 'Get User Memos', value: 'Get User Memos' },
                    { name: 'Get World Memos', value: 'Get World Memos' },
                    { name: 'Get Avatar Memos', value: 'Get Avatar Memos' },
                ],
                default: 'Get User Memos',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['notifications'] } },
                options: [
                    { name: 'Get Notifications', value: 'Get Notifications' },
                    { name: 'Get Notifications V2', value: 'Get Notifications V2' },
                ],
                default: 'Get Notifications V2',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['moderation'] } },
                options: [
                    { name: 'Get Blocked Users', value: 'Get Blocked Users' },
                    { name: 'Get Muted Users', value: 'Get Muted Users' },
                    { name: 'Get All Moderations', value: 'Get All Moderations' },
                ],
                default: 'Get All Moderations',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['cache'] } },
                options: [
                    { name: 'Get Cached World', value: 'Get Cached World' },
                    { name: 'Search Cached Worlds', value: 'Search Cached Worlds' },
                    { name: 'Get Cached Avatar', value: 'Get Cached Avatar' },
                    { name: 'Search Cached Avatars', value: 'Search Cached Avatars' },
                    { name: 'Get Avatar Tags', value: 'Get Avatar Tags' },
                ],
                default: 'Search Cached Worlds',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['customsql'] } },
                options: [
                    { name: 'Execute SQL', value: 'Execute SQL' },
                ],
                default: 'Execute SQL',
            },
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['room'] } },
                options: [
                    { name: 'Get Current Room Players', value: 'Get Current Room Players' },
                    { name: 'Get Current World', value: 'Get Current World' },
                ],
                default: 'Get Current Room Players',
            },
            {
                displayName: 'User ID',
                name: 'userId',
                type: 'string',
                default: '',
                placeholder: 'usr_xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                description: 'Filter by VRChat user ID',
                displayOptions: {
                    show: {
                        resource: ['feed', 'gamelog', 'friends'],
                        operation: ['Get GPS History', 'Get Status History', 'Get Bio History', 'Get Avatar History', 'Get Online/Offline History', 'Get Join/Leave Events', 'Get Video Play History', 'Get Portal Spawns', 'Get External Messages', 'Get Friend History', 'Get Mutual Links For User'],
                    },
                },
            },
            {
                displayName: 'Display Name',
                name: 'displayName',
                type: 'string',
                default: '',
                placeholder: 'Username',
                description: 'Filter by display name',
                displayOptions: {
                    show: { resource: ['gamelog'], operation: ['Get Join/Leave Events'] },
                },
            },
            {
                displayName: 'World ID',
                name: 'worldId',
                type: 'string',
                default: '',
                placeholder: 'wrld_xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                description: 'Filter by world ID or lookup specific world',
                displayOptions: {
                    show: { resource: ['gamelog', 'cache'], operation: ['Get Location History', 'Get Cached World'] },
                },
            },
            {
                displayName: 'Avatar ID',
                name: 'avatarId',
                type: 'string',
                default: '',
                placeholder: 'avtr_xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx',
                description: 'Avatar ID for cache lookup or tag filter',
                displayOptions: {
                    show: { resource: ['cache'], operation: ['Get Cached Avatar', 'Get Avatar Tags'] },
                },
            },
            {
                displayName: 'Search Query',
                name: 'search',
                type: 'string',
                default: '',
                placeholder: 'Search text...',
                description: 'Search text for name/content filtering',
                displayOptions: {
                    show: {
                        resource: ['feed', 'friends', 'cache', 'memos'],
                        operation: ['Search Feed', 'Search Friends', 'Search Cached Worlds', 'Search Cached Avatars', 'Get User Memos', 'Get World Memos', 'Get Avatar Memos'],
                    },
                },
            },
            {
                displayName: 'Favorite Group',
                name: 'groupName',
                type: 'string',
                default: '',
                placeholder: 'group1',
                description: 'Filter by favorite group name',
                displayOptions: { show: { resource: ['favorites'] } },
            },
            {
                displayName: 'Notification Type',
                name: 'notificationType',
                type: 'string',
                default: '',
                placeholder: 'invite, friendRequest, etc.',
                description: 'Filter by notification type',
                displayOptions: { show: { resource: ['notifications'] } },
            },
            {
                displayName: 'Date From',
                name: 'dateFrom',
                type: 'string',
                default: '',
                placeholder: '2026-01-01',
                description: 'Filter from date (ISO format)',
                displayOptions: { show: { resource: ['feed', 'gamelog', 'friends', 'notifications'] } },
            },
            {
                displayName: 'Date To',
                name: 'dateTo',
                type: 'string',
                default: '',
                placeholder: '2026-12-31',
                description: 'Filter to date (ISO format)',
                displayOptions: { show: { resource: ['feed', 'gamelog', 'friends', 'notifications'] } },
            },
            {
                displayName: 'Limit',
                name: 'limit',
                type: 'number',
                default: 100,
                description: 'Max rows to return',
                displayOptions: { show: { resource: ['feed', 'gamelog', 'friends', 'favorites', 'memos', 'notifications', 'moderation', 'cache'] } },
            },
            {
                displayName: 'Offset',
                name: 'offset',
                type: 'number',
                default: 0,
                description: 'Rows to skip',
                displayOptions: { show: { resource: ['feed', 'gamelog', 'friends', 'favorites', 'memos', 'notifications', 'moderation', 'cache'] } },
            },
            {
                displayName: 'SQL Query',
                name: 'sqlQuery',
                type: 'string',
                typeOptions: { rows: 4 },
                default: '',
                placeholder: 'SELECT * FROM cache_world LIMIT 10',
                description: 'Raw SQL query to execute (read-only, SELECT only)',
                displayOptions: { show: { resource: ['customsql'] } },
            },
        ] as INodeProperties[],
    };

    async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
        let initSqlJs: (config?: object) => Promise<SqlJsStatic>;
        try {
            // eslint-disable-next-line @typescript-eslint/no-var-requires
            initSqlJs = require('sql.js') as typeof initSqlJs;
        } catch {
            throw new NodeOperationError(this.getNode(), 'sql.js is not installed. Run: npm install sql.js');
        }

        const resource = this.getNodeParameter('resource', 0) as string;
        const operation = this.getNodeParameter('operation', 0) as string;
        let dbPath = (this.getNodeParameter('dbPath', 0, '') as string).trim();

        if (!dbPath) {
            const appData = process.env.APPDATA || process.env.HOME || '';
            // Try common VRCX database file names
            const candidates = [
                path.join(appData, 'VRCX', 'VRCX.sqlite3'),
                path.join(appData, 'VRCX', 'VRCX.db'),
            ];
            for (const candidate of candidates) {
                if (fs.existsSync(candidate)) {
                    dbPath = candidate;
                    break;
                }
            }
            if (!dbPath) {
                throw new NodeOperationError(this.getNode(), 'VRCX database not found. Tried: ' + candidates.join(', '));
            }
        }

        if (!fs.existsSync(dbPath)) {
            throw new NodeOperationError(this.getNode(), `Database not found: ${dbPath}`);
        }

        let db: SqlJsDatabase;
        try {
            const SQL = await initSqlJs();
            const buffer = fs.readFileSync(dbPath);
            db = new SQL.Database(new Uint8Array(buffer));
        } catch (err) {
            throw new NodeOperationError(this.getNode(), `Cannot open database: ${dbPath}. Error: ${(err as Error).message}`);
        }

        try {
            // Detect user prefix
            let userPrefix = (this.getNodeParameter('userPrefix', 0, '') as string).trim();
            if (!userPrefix && !['gamelog', 'cache', 'customsql'].includes(resource)) {
                try {
                    const tables = db.exec("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%_friend_log_current'");
                    if (tables.length > 0 && tables[0].values.length > 0) {
                        userPrefix = (tables[0].values[0][0] as string).replace('_friend_log_current', '');
                    }
                } catch { /* ignore */ }
            }

            const limit = this.getNodeParameter('limit', 0, 100) as number;
            const offset = this.getNodeParameter('offset', 0, 0) as number;
            const dateFrom = (this.getNodeParameter('dateFrom', 0, '') as string).trim();
            const dateTo = (this.getNodeParameter('dateTo', 0, '') as string).trim();
            const userId = (this.getNodeParameter('userId', 0, '') as string).trim();
            const search = (this.getNodeParameter('search', 0, '') as string).trim();
            const worldId = (this.getNodeParameter('worldId', 0, '') as string).trim();
            const avatarId = (this.getNodeParameter('avatarId', 0, '') as string).trim();
            const groupName = (this.getNodeParameter('groupName', 0, '') as string).trim();
            const displayName = (this.getNodeParameter('displayName', 0, '') as string).trim();
            const notificationType = (this.getNodeParameter('notificationType', 0, '') as string).trim();

            const dateValues: unknown[] = [];
            let dateFilter = '';
            if (dateFrom) { dateFilter += ' AND created_at >= ?'; dateValues.push(dateFrom); }
            if (dateTo) { dateFilter += ' AND created_at <= ?'; dateValues.push(dateTo); }

            const params: QueryParams = {
                prefix: userPrefix,
                limit,
                offset,
                dateFilter,
                dateValues,
                userIdFilter: userId ? ' AND user_id = ?' : '',
                userIdValue: userId ? [userId] : [],
                userId,
                worldId,
                avatarId,
                search: search ? `%${search}%` : '',
                worldFilter: worldId ? ' AND world_id = ?' : '',
                worldValue: worldId ? [worldId] : [],
                displayNameFilter: displayName ? ' AND display_name LIKE ?' : '',
                displayNameValue: displayName ? [`%${displayName}%`] : [],
                groupFilter: groupName ? ' AND group_name = ?' : '',
                groupValue: groupName ? [groupName] : [],
                searchFilter: search ? ' AND (display_name LIKE ? OR note LIKE ? OR memo LIKE ?)' : '',
                searchValues: search ? [`%${search}%`, `%${search}%`, `%${search}%`] : [],
                typeFilter: notificationType ? ' AND type = ?' : '',
                typeValue: notificationType ? [notificationType] : [],
            };

            let results: IDataObject[];

            if (resource === 'customsql') {
                const sqlQuery = (this.getNodeParameter('sqlQuery', 0) as string).trim();
                if (!sqlQuery) throw new NodeOperationError(this.getNode(), 'SQL query cannot be empty');
                if (!sqlQuery.toUpperCase().startsWith('SELECT')) throw new NodeOperationError(this.getNode(), 'Only SELECT queries are allowed');
                const raw = db.exec(sqlQuery);
                results = raw.length > 0
                    ? raw[0].values.map(row => {
                        const obj: IDataObject = {};
                        raw[0].columns.forEach((col, i) => { obj[col] = row[i] as string | number | boolean | null; });
                        return obj;
                    })
                    : [];
            } else {
                const { sql, params: queryParams } = buildQuery(resource, operation, params);
                const raw = db.exec(sql, queryParams);
                results = raw.length > 0
                    ? raw[0].values.map(row => {
                        const obj: IDataObject = {};
                        raw[0].columns.forEach((col, i) => { obj[col] = row[i] as string | number | boolean | null; });
                        return obj;
                    })
                    : [];
            }

            return [this.helpers.returnJsonArray(results)];
        } finally {
            db.close();
        }
    }
}
