# MethodQ

MethodQ is a lightweight RPC framework for AMQP brokers such as RabbitMQ or LavinMQ that lets you treat distributed services as plain JavaScript classes. It centralizes exchange/queue management, response correlation, timeout handling, and serialization so you can focus on business logic.

## Highlights
- **Class-first RPC** – Declare services as JavaScript classes. MethodQ generates the client/server bindings automatically.
- **Configurable timeouts** – Every RPC call can expire after a configurable timeout to avoid stalled consumers.
- **Transparent routing** – Exchanges, queues, bindings, and correlation identifiers are managed for you with sensible defaults.
- **AMQP-neutral core** – Works with any channel <code>amqplib</code> exposes, including RabbitMQ and LavinMQ.

## Installation
```bash
npm install
```

## Quick start
### Define a service
```javascript
class UserService {
  constructor(repository) {
    this.repository = repository;
  }

  async listUsers(query) {
    return this.repository.list(query);
  }
}
```

### Start the server
```javascript
const amqp = require('amqplib');
const { ServerFactory } = require('./src/rpc');
const repository = require('./src/repository/user-repository');

const channel = await amqp.connect('amqp://guest:guest@localhost:5672').then(conn => conn.createChannel());
const UserServiceServer = ServerFactory.create(UserService, channel);
const serverInstance = new UserServiceServer(repository);
await serverInstance.listen();
```

### Call from the client
```javascript
const { ClientFactory } = require('./src/rpc');
const UserService = require('./src/services/user-service'); // same interface as server

const channel = await amqp.connect('amqp://guest:guest@localhost:5672').then(conn => conn.createChannel());
const UserServiceClientClass = await ClientFactory.create(UserService, channel, { timeout: 3000 });
const userServiceClient = new UserServiceClientClass(repository);

const users = await userServiceClient.listUsers({ name: { $eq: 'Lucas' } });
```

## API overview
### `ClientFactory.create(ServiceClass, channel, options)`
- `ServiceClass` – JavaScript class that exposes the RPC methods.
- `channel` – `amqplib` channel that will publish requests and consume replies.
- `options.timeout` *(optional)* – Timeout in milliseconds for each RPC call (default: 30 seconds).

The factory returns an enhanced constructor that proxies method calls to the remote server.

### `ServerFactory.create(ServiceClass, channel)`
Returns an enhanced constructor with a `listen()` method that binds service methods to AMQP queues, handles incoming requests, respects RPC expiration metadata, and replies to the `replyTo` queue.

## Testing
A live integration test runs against a LavinMQ container to validate the client/server flow:
```bash
npm test
```

## Roadmap
- [ ] Fluent factory API for customizing exchanges, queue names, and bindings without touching internal classes.
- [ ] Mirror the client factory experience for the server implementation.
- [ ] Add client-side resilience policies (timeouts, retries, circuit breakers) configurable per method.
- [ ] Introduce OpenTelemetry-compatible hooks for tracing and metrics on each RPC call.
- [ ] Offer optional TypeScript bindings and interface generation tools.
