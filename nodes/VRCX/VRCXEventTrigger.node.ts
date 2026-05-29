import {
    INodeType,
    INodeTypeDescription,
    ITriggerFunctions,
    ITriggerResponse,
    INodeProperties,
    IDataObject,
} from 'n8n-workflow';
import { vrcxWsManager, VrcxEvent } from './vrcx-ws-manager';

const VRCX_EVENT_TYPES = [
    { name: 'Player Joined Room', value: 'player-joined' },
    { name: 'Player Left Room', value: 'player-left' },
    { name: 'Room Changed', value: 'room-changed' },
    { name: 'Friend Online', value: 'friend-online' },
    { name: 'Friend Offline', value: 'friend-offline' },
    { name: 'Friend GPS Update', value: 'friend-gps' },
    { name: 'Friend Status Change', value: 'friend-status' },
    { name: 'Friend Avatar Change', value: 'friend-avatar' },
    { name: 'Invite Received', value: 'invite' },
    { name: 'Friend Request', value: 'friend-request' },
    { name: 'Notification', value: 'notification' },
    { name: 'Video Play', value: 'video-play' },
    { name: 'Location Snapshot', value: 'location-snapshot' },
];

export class VRCXEventTrigger implements INodeType {
    description: INodeTypeDescription = {
        displayName: 'VRCX Event Trigger',
        name: 'vrcxEventTrigger',
        icon: 'file:../../icons/vrcx.svg',
        group: ['trigger'],
        version: 1,
        description:
            'Receives real-time events from VRCX via WebSocket. Requires VRCX with custom.js bridge script installed.',
        defaults: { name: 'VRCX Event Trigger' },
        subtitle: '=:WS :{{$parameter["wsPort"]}}',
        inputs: [],
        outputs: ['main'],
        properties: [
            {
                displayName: 'WebSocket Port',
                name: 'wsPort',
                type: 'number',
                default: 29971,
                description: 'Port for the WebSocket server. VRCX custom.js will connect to this port.',
                required: true,
            },
            {
                displayName: 'Event Filters',
                name: 'eventFilters',
                type: 'multiOptions',
                options: VRCX_EVENT_TYPES,
                default: [],
                description:
                    'Only trigger on these event types. Leave empty to receive ALL events from VRCX.',
            },
            {
                displayName: 'Include Location Context',
                name: 'includeLocation',
                type: 'boolean',
                default: true,
                description: 'Whether to include current room/location info with each event',
            },
        ] as INodeProperties[],
    };

    async trigger(this: ITriggerFunctions): Promise<ITriggerResponse> {
        const wsPort = this.getNodeParameter('wsPort') as number;
        const eventFilters = this.getNodeParameter('eventFilters', []) as string[];
        const includeLocation = this.getNodeParameter('includeLocation', true) as boolean;

        // Start WS server
        try {
            await vrcxWsManager.start(wsPort);
            this.logger.info(`VRCX WebSocket server started on port ${wsPort}`);
        } catch (err) {
            this.logger.error(`Failed to start WS server on port ${wsPort}: ${(err as Error).message}`);
            throw err;
        }

        // Register event listener
        const removeListener = vrcxWsManager.onEvent((event: VrcxEvent) => {
            // Apply event filter
            if (eventFilters.length > 0 && !eventFilters.includes(event.event)) {
                return;
            }

            const output: Record<string, unknown> = {
                event: event.event,
                timestamp: event.timestamp,
                data: event.data,
                source: 'vrcx',
            };

            if (includeLocation && event.location) {
                output.location = event.location;
            }

            this.emit([this.helpers.returnJsonArray(output as unknown as IDataObject)]);
        });

        return {
            closeFunction: async () => {
                removeListener();
                vrcxWsManager.stop();
                this.logger.info('VRCX WebSocket server stopped');
            },
        };
    }
}
