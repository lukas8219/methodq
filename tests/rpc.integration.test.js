const amqplib = require('amqplib');
const { GenericContainer } = require('testcontainers');
const { RpcClient, RpcServer } = require('../src/rpc');

class ExampleRpcService {
    async greet(name) {
        return { message: `Hello ${name}` };
    }
}

describe('RPC integration', () => {
    jest.setTimeout(120000);

    let container;
    let connection;
    let channel;

    beforeAll(async () => {
        container = await new GenericContainer('cloudamqp/lavinmq')
            .withExposedPorts(5672)
            .start();

        const port = container.getMappedPort(5672);
        const host = container.getHost();

        connection = await amqplib.connect({
            hostname: host,
            port,
            username: 'guest',
            password: 'guest',
        });
        channel = await connection.createChannel();
    });

    afterAll(async () => {
        await channel?.close();
        await connection?.close();
        await container?.stop();
    });

    it('client calls server and receives response', async () => {
        const RpcServiceServer = RpcServer.create(ExampleRpcService, channel);
        const rpcServer = new RpcServiceServer();
        await rpcServer.listen();

        const rpcClient = new RpcClient(ExampleRpcService.name, channel, { timeout: 5000 });
        await rpcClient.start();

        const response = await rpcClient.call('greet', 'MethodQ');
        expect(response).toEqual({ message: 'Hello MethodQ' });
    });
});
