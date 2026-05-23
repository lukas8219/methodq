/* TODO LIST
- Improve reliability for failed scenarios
*/

class RpcServer {
    resource;
    channel;
    methods;
    constructor(resource, amqpChannel) {
        this.resource = resource;
        this.channel = amqpChannel;
        this.methods = new Map();
    }

    static create(clazz, amqpChannel) {
        const server = new RpcServer(clazz.name, amqpChannel);
        const enhancedClazz = class { };
        for (const key of Object.getOwnPropertyNames(clazz.prototype)) {
            if (key === 'constructor') {
                continue;
            }
            server.addListener(key, clazz.prototype[key]);
        }
        Object.defineProperty(enhancedClazz.prototype, 'listen', {
            value: server.listen.bind(server),
        })
        return enhancedClazz;
    }

    addListener(methodName, handler) {
        this.methods.set(methodName, handler);
    }

    async listen() {
        await this.channel.assertExchange(this.resource, 'direct');
        for (const [method, handler] of this.methods.entries()) {
            const methodName = `${this.resource}:${method}`;
            await this.channel.assertQueue(methodName);
            await this.channel.bindQueue(methodName, this.resource, methodName);
            await this.channel.consume(methodName, async (message) => {
                const [...args] = JSON.parse(message.content);
                const { replyTo, correlationId, headers } = message.properties;
                const rpcExpireAt = headers?.['rpc-expire-at'];
                const isExpired = typeof rpcExpireAt === 'number' && rpcExpireAt < Date.now();
                if (isExpired) {
                    this.channel.ack(message);
                    return;
                }
                //TODO: Is it possible to chain an AbortSignal to stop handler?
                const response = await handler(...args);
                const expiredAfterProcessing = typeof rpcExpireAt === 'number' && rpcExpireAt < Date.now();
                if (expiredAfterProcessing) {
                    this.channel.ack(message);
                    return;
                }
                await this.channel.sendToQueue(replyTo, Buffer.from(JSON.stringify(response ?? null)), { correlationId });
                this.channel.ack(message);
            }, {});
        }
    }
}

module.exports = RpcServer;
