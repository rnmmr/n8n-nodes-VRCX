import {
    INodeType,
    INodeTypeDescription,
    IExecuteFunctions,
    INodeExecutionData,
    INodeProperties,
    IDataObject,
    NodeOperationError,
} from 'n8n-workflow';
import { vrcxWsManager } from './vrcx-ws-manager';

export class VRCXQuery implements INodeType {
    description: INodeTypeDescription = {
        displayName: 'VRCX Live Query',
        name: 'vrcxQuery',
        icon: 'file:../../icons/vrcx.svg',
        group: ['transform'],
        version: 1,
        subtitle: '={{$parameter["resource"]}} : {{$parameter["operation"]}}',
        description:
            'Query live data from a running VRCX instance via WebSocket. Requires VRCX Event Trigger to be active in the workflow.',
        defaults: { name: 'VRCX Live Query' },
        inputs: ['main'],
        outputs: ['main'],
        properties: [
            {
                displayName: 'WebSocket Port',
                name: 'wsPort',
                type: 'number',
                default: 29971,
                description: 'Must match the port configured in VRCX Event Trigger',
                required: true,
            },
            {
                displayName: 'Resource',
                name: 'resource',
                type: 'options',
                options: [
                    { name: 'Room (Current Room & Players)', value: 'room' },
                    { name: 'User (Current User Info)', value: 'user' },
                    { name: 'Friends (Online Friends)', value: 'friends' },
                    { name: 'Feed (Recent Activity)', value: 'feed' },
                    { name: 'System (Connection Status)', value: 'system' },
                ],
                default: 'room',
            },
            // Room operations
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['room'] } },
                options: [
                    { name: 'Get Room Info', value: 'get-room-info' },
                    { name: 'Get Player List', value: 'get-players' },
                    { name: 'Get Friends In Room', value: 'get-friends-in-room' },
                ],
                default: 'get-room-info',
            },
            // User operations
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['user'] } },
                options: [
                    { name: 'Get Current User', value: 'get-current-user' },
                    { name: 'Get Current Status', value: 'get-status' },
                ],
                default: 'get-current-user',
            },
            // Friends operations
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['friends'] } },
                options: [
                    { name: 'Get Online Friends', value: 'get-online' },
                    { name: 'Get Online Count', value: 'get-count' },
                ],
                default: 'get-online',
            },
            // Feed operations
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['feed'] } },
                options: [
                    { name: 'Get Recent Feed', value: 'get-recent' },
                ],
                default: 'get-recent',
            },
            // System operations
            {
                displayName: 'Operation',
                name: 'operation',
                type: 'options',
                displayOptions: { show: { resource: ['system'] } },
                options: [
                    { name: 'Get Connection Status', value: 'get-status' },
                ],
                default: 'get-status',
            },
            {
                displayName: 'Timeout (ms)',
                name: 'timeout',
                type: 'number',
                default: 10000,
                description: 'How long to wait for VRCX to respond',
            },
        ] as INodeProperties[],
    };

    async execute(this: IExecuteFunctions): Promise<INodeExecutionData[][]> {
        const wsPort = this.getNodeParameter('wsPort', 0) as number;
        const resource = this.getNodeParameter('resource', 0) as string;
        const operation = this.getNodeParameter('operation', 0) as string;
        const timeout = this.getNodeParameter('timeout', 0, 10000) as number;

        // Ensure WS server is running
        if (!vrcxWsManager.isRunning) {
            try {
                await vrcxWsManager.start(wsPort);
            } catch (err) {
                throw new NodeOperationError(
                    this.getNode(),
                    `Cannot start WebSocket server on port ${wsPort}: ${(err as Error).message}. Make sure VRCX Event Trigger is configured with the same port.`,
                );
            }
        }

        if (vrcxWsManager.clientCount === 0) {
            throw new NodeOperationError(
                this.getNode(),
                'No VRCX clients connected. Make sure VRCX is running with the custom.js bridge script and the VRCX Event Trigger is active.',
            );
        }

        try {
            const data = await vrcxWsManager.query(resource, operation, undefined, timeout);
            const results = Array.isArray(data) ? data : [data];
            return [this.helpers.returnJsonArray(results as IDataObject[])];
        } catch (err) {
            throw new NodeOperationError(this.getNode(), `VRCX query failed: ${(err as Error).message}`);
        }
    }
}
