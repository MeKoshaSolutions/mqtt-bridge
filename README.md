# MQTT-Bridge

MQTT-Bridge bridges protocols over MQTT with a focus on gRPC. It provides two transports:

| Transport | Package API | Best for |
|---|---|---|
| **Network Bridge** | `MQTTNetBridge` (`net.Listener` / `net.Conn`) | Production gRPC clients and servers — use standard `grpc.NewClient` / `grpc.Server` |
| **gRPC Bridge** | `MQTTBridge` (`grpc.ServiceRegistrar`) | MQTT-native services and lightweight unary clients via `GRPCBridgeClient` |

The network bridge works with any code that uses `net.Listener` and `net.Conn` (gRPC, HTTP, custom protocols).

## Production recommendation

**Use the Network Bridge** for daemon/service deployments that run standard gRPC clients. It provides handshake, suspend/resume, deadlines, and full streaming support.

Use the **gRPC Bridge** when you need MQTT-topic-level RPC routing or a lightweight unary client without a full gRPC stack.

See [REMEDIATION_PLAN.md](./REMEDIATION_PLAN.md) for the full architecture review and fix history.

---

## Quick start

### Prerequisites

- Go 1.23+
- MQTT broker (e.g. Mosquitto) on `localhost:1883`
- Broker TLS/ACL configured for production (ops responsibility)

### Network bridge (recommended)

**Server:**

```bash
go run example/net_bridge/server/main.go
```

**Client:**

```bash
go run example/net_bridge/client/main.go
```

### gRPC bridge

```bash
go run example/grpc_bridge/server/main.go
go run example/grpc_bridge/client/main.go
```

---

## Client transport selection

Use `NewGRPCClientConn` to pick the transport:

```go
// Network bridge — standard grpc.ClientConn (recommended)
conn, err := bridge.NewGRPCClientConn(bridge.GRPCClientConfig{
    MQTTClient:    mqttClient,
    NetBridge:     netBridge,
    Transport:     bridge.TransportNetBridge,
    LocalBridgeID: "my-service-client",
    Logger:        logger,
}, "remote-server-id")

// gRPC bridge — MQTT-native unary client
client := bridge.NewGRPCBridgeClient(mqttClient)
err := client.InvokeUnary(ctx, "echo", "EchoService", "Echo", sessionID, req, resp)
```

---

## MQTT configuration (required for daemons)

Always configure Paho with keepalive, reconnect, and bridge connection cleanup:

```go
var netBridge *bridge.MQTTNetBridge

opts := bridge.DefaultMQTTClientOptions("tcp://broker:1883", clientID)
opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
    if netBridge != nil {
        netBridge.CloseAllClientConnections() // unblocks hung gRPC reads after sleep/reconnect
    }
})

mqttClient := mqtt.NewClient(opts)
mqttClient.Connect()

netBridge = bridge.NewMQTTNetBridge(mqttClient, localBridgeID, bridge.WithLogger(logger))
```

### Defaults (`DefaultMQTTClientOptions`)

| Setting | Value |
|---|---|
| Keepalive | 30s |
| Ping timeout | 10s |
| Auto-reconnect | on |
| Connect retry | on |
| Max reconnect interval | 1m |
| Write timeout | 10s |

---

## Daemon / service guidance

For long-running Windows/Linux/macOS services:

1. **Use Network Bridge** with `NewGRPCClientConn` and standard gRPC stubs.
2. **Wire `ConnectionLostHandler`** before `mqtt.NewClient()` to close stale connections after OS sleep/hibernate or broker blips.
3. **Set RPC deadlines** on every call: `context.WithTimeout(ctx, 30*time.Second)`.
4. **Retry** gRPC calls or re-create the client connection after `Unavailable` / `net.ErrClosed` errors.
5. **Do not rely on terminal input** to recover — stale `net.Conn` reads are now closed explicitly on MQTT disconnect.

After MQTT reconnects, call `Dial` again (or create a new `grpc.ClientConn`). The library does not auto re-bind gRPC streams across reconnect.

---

## Configuration options

### Network bridge

| Option | Purpose |
|---|---|
| `WithQoS` | MQTT QoS (default 1) |
| `WithMaxConnections` | Cap concurrent sessions |
| `WithRateLimit` / `WithRateBurst` | Handshake rate limiting |
| `WithReadBufferSize` | Per-connection read buffer depth |
| `WithSuspendTimeout` | Suspend ack wait (default 5s) |
| `WithShutdownTimeout` | Graceful close timeout |

### gRPC bridge

| Option | Purpose |
|---|---|
| `WithGRPCQoS` | MQTT QoS (default 1) |
| `WithGRPCDedup` | Suppress QoS1 duplicate unary delivery |
| `WithGRPCDedupWindow` | Dedup cache TTL |
| `WithGRPCMaxWorkers` | RPC handler concurrency cap |
| `WithGRPCShutdownTimeout` | Graceful close timeout |

---

## Graceful shutdown

```go
// Network bridge
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
netBridge.CloseWithContext(ctx)

// gRPC bridge
grpcBridge.Close() // or CloseWithContext(ctx)
```

Both bridges unsubscribe MQTT topics, close sessions, and wait for in-flight handlers (within timeout).

---

## Echo service example

The `example/` package implements unary, server-streaming, and bidirectional streaming RPCs. See `example/echo.proto` and `example/echo_service.go`.

---

## Testing

Unit tests run without a broker:

```bash
go test ./... -run 'TestMessageDedup|TestMQTTBridgeCloseWithContext' -count=1
```

Integration tests (streaming, session lifecycle) require Mosquitto on `localhost:1883` and skip automatically if unavailable:

```bash
go test ./... -run 'TestNetBridgeGRPCStreaming|TestGRPCBridgeUnaryWithDedup' -count=1
```

---

## License

MIT License — Copyright 2024 Golain Systems Private Limited.
