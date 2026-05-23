const SequenceNumber = require('./sequence-number')
const { RpcUtils } = require('./utils')

class RpcClient {
    resource
    __inFlightObject = new Map();
    __initialized = false
    __identifier
    __seqNumber = 0
    __options = {}
    methodResponseQueue
    constructor(resource, amqpChannel, options) {
        this.resource = resource
        this.amqpChannel = amqpChannel
        this.__identifier = `${SequenceNumber.generateHash(resource)}`
        this.__options = Object.assign({ timeout: 30000 }, options)
        this.methodResponseQueue = RpcUtils.createClientQueue(this.resource, this.__identifier)
    }

    static create(clazz, amqpChannel, options) {
        const client = new RpcClient(clazz.name, amqpChannel, options)
        const enhancedClazz = class { }
        for (const key of Object.getOwnPropertyNames(clazz.prototype)) {
            if (key === 'constructor') {
                continue
            }
            Object.defineProperty(enhancedClazz.prototype, key, {
                value() {
                    return client.call(key, ...arguments)
                }
            })
        }
        return enhancedClazz
    }

    async start() {
        if (this.__initialized) {
            return
        }

        await this.amqpChannel.assertExchange(this.resource, 'direct')
        await this.amqpChannel.consume('amq.rabbitmq.reply-to', async (message) => {
            const { properties: { correlationId }, content } = message
            const method = this.__inFlightMethod.search(correlationId)
            if (!method) {
                if ((process.env.DEBUG || '').includes('methodq')) {
                    console.log(`debug: ${correlationId} not found for client ${this.__identifier}`)
                    return this.amqpChannel.ack(message)
                }
                throw new Error(`Correlation ${correlationId} not found for identifier ${this.__identifier}`)
            }
            this.__inFlightMethod.delete(correlationId)
            await method(JSON.parse(content))
        }, { noAck: true })
        this.__initialized = true
    }

    async call(method, ...args) {
        const timeout = this.__options.timeout
        const methodName = `${this.resource}:${method}`
        const _id = `${Date.now()} ${++this.__seqNumber}`

        return new Promise((resolve, reject) => {
            const timeoutId = setTimeout(() => {
                this.__inFlightMethod.delete(_id)
                reject(new Error(`${methodName} @${this.__identifier}: request Id ${_id} timed out.Exceed limit ${timeout} ms`))
            }, timeout)

            this.__inFlightMethod.insert(_id, (response) => {
                clearTimeout(timeoutId)
                resolve(response)
            })

            try {
                this.amqpChannel.publish(this.resource, methodName, Buffer.from(JSON.stringify(args)), {
                    replyTo: `amq.rabbitmq.reply-to`,
                    correlationId: _id,
                    headers: {
                        'rpc-expire-at': Date.now() + timeout
                    }
                });
            } catch (err) {
                clearTimeout(timeoutId)
                this.__inFlightMethod.delete(_id)
                reject(err)
            }
        })
    }

    get __inFlightMethod() {
        const self = this.__inFlightObject
        return {
            search(correlation) {
                return self.get(correlation)
            },
            insert(correlation, method) {
                self.set(correlation, method)
            },
            delete(correlation) {
                self.delete(correlation)
            },
            length() {
                return self.size;
            }
        }
    }
}

//TODO experiment better data structures for high concurrency scenarios
module.exports = RpcClient
