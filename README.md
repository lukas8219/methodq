# MethodQ

MethodQ is a lightweight RPC framework for AMQP brokers like RabbitMQ and LavinMQ, designed to let you treat distributed services as plain JavaScript classes.
It wraps method invocation, response correlation, and error handling so you can focus on defining your domain logic. Core features already in place include response timeouts, easy client/server scaffolding, and convenience utilities to keep message handling predictable.

## Highlights
- **Class-first RPC** – Define services with simple JavaScript classes. MethodQ auto-generates RPC bindings for you.
- **Timeouts and circuit awareness** – Calls can auto-expire after a configurable timeout to keep clients responsive.
- **Minimal plumbing** – MethodQ handles exchanges, queues, and response queues with sensible defaults, letting you focus on business rules.

## Getting started
The `examples` folder demonstrates how to wire MethodQ into your service stack.

### Service
```javascript
class UserService {
    constructor(repository){
        this.repository = repository;
    }

    async listUsers(queryParameters){
        return this.repository.list(queryParameters);
    }
}
```

### Client
```javascript
const { RpcClient } = require('./rpc');
const { UserService } = require('./src/services/user-service');
const UserServiceRpcClient = RpcClient.create(UserService, amqpChannel, { timeout: 3000 });
const userServiceRpc = new UserServiceRpcClient(repository);

const users = await userServiceRpc.listUsers({ name: { $eq: 'Lucas' } });
```

### Server
```javascript
const { RpcServer } = require('./rpc');
const { UserService } = require('./src/services/user-service');
const repository = require('./src/repository/user-repository');
const UserServiceRpcServer = RpcServer.create(UserService, amqpChannel);
const userServiceRpcServer = new UserServiceRpcServer(repository);

userServiceRpcServer.listen();
```

## Roadmap
- [ ] Build a fluent factory API to customize exchanges, queues, bindings, and identifiers without touching internal implementation details.
- [ ] Complete the RPC server implementation so it mirrors the client factory experience.
- [ ] Introduce client-side resilience policies (timeouts, retries, and circuit breakers) that can be configured globally or per method.
- [ ] Add OpenTelemetry-compliant observability hooks to emit tracing metadata and metrics for each RPC call.
- [ ] Offer optional TypeScript bindings and type generation for service interfaces.
