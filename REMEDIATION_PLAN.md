# MQTT Bridge Remediation Plan

**Date:** 2026-06-07  
**Source:** [CodeAnalysis.pdf](./CodeAnalysis.pdf)  
**Excluded:** Item #1 (MQTT ACL + TLS on broker topics) — handled server-side by ops  
**Primary goal:** Stop invoking applications from entering a hung/deep-sleep state that only recovers after terminal input (Enter/Escape), and make bridge services reliably recover from broker/network disruption.

---

## Executive Summary

The deep-sleep symptom — application appears frozen until Enter or Escape is pressed — is most consistent with **indefinite blocking** on I/O paths that lack timeouts, cancellation, or reconnect recovery. Terminal keystrokes can coincidentally unblock these waits (TTY wake, process signal delivery, or Paho MQTT client activity triggered by the event loop).

The remediation plan targets **all CodeAnalysis items except #1**, organized into three phases. **Phase A** addresses the highest-probability causes of hangs. **Phase B** hardens reliability under load and reconnect. **Phase C** covers polish, documentation, and longer-term items.

**Recommended production path:** Network Bridge (`bridge_net.go`) for standard gRPC clients/servers. gRPC Bridge (`bridge_grpc.go`) receives P0 fixes but remains secondary until a real client library exists.

---

## Symptom → Root Cause Mapping

| Observable symptom | Likely code-level cause | Remediation items |
|---|---|---|
| App frozen until Enter/Escape | Blocking `token.Wait()` on MQTT publish/subscribe with no timeout | #3, #14 |
| gRPC call never returns | `context.Background()` in unary handler; no dial/RPC deadlines in examples | #9, #14 |
| Stream RPC hangs mid-flight | `RecvMsg` blocks forever; full buffer drops messages silently | #11 |
| Connection "works" then dies silently | `acceptCh` drop when full; suspend assumes success after 100ms | #13 (accept), suspend fix (see §Net Bridge) |
| Hang after broker blip | No MQTT keepalive / auto-reconnect; subscriptions not re-bound | #14, resume/re-dial |
| Large RPC payloads fail or hang | `fragmentManager` never used on gRPC bridge receive | #5, #6 |
| Panic or undefined behavior under load | Data race in `handleUnaryCall`; unbounded goroutines per message | #4, #8 |
| Session hijack / wrong state after resume | No MQTT client ID binding on gRPC bridge; weak resume ownership on net bridge | #2, resume hardening |

---

## Clarifying Questions (please answer before implementation)

### 1. Production transport path
Which bridge do invoking applications use today?

- [ ] **Network Bridge** — `grpc.NewClient` / `grpc.Server` over `netBridge.Dial()` / `netBridge.Accept()`
- [ ] **gRPC Bridge** — `MQTTBridge.RegisterService()` with ad-hoc MQTT client in examples
- [ ] **Both**
- [ ] **PTY bridge** (`example/pty`) — interactive shell over MQTT

> This determines whether Phase A prioritizes `bridge_net.go` or `bridge_grpc.go`.

### 2. Where does deep-sleep occur?
- [ ] Client process only
- [ ] Server process only
- [ ] Both
- [ ] Only after MQTT broker disconnect / network loss
- [ ] Only during suspend/resume or reconnect
- [ ] Randomly under load

### 3. MQTT client configuration today
Do consuming applications already set any of the following on their Paho client?

- `SetKeepAlive`
- `SetPingTimeout`
- `SetAutoReconnect`
- `SetConnectRetry` / `SetMaxReconnectInterval`
- TLS (broker-side only per your note)

### 4. Session lifecycle in production
- Do apps call `SuspendSession` / `ResumeSession` on MQTT disconnect?
- Is session persistence (SQLite hook) enabled?
- Is the 100ms suspend-timeout workaround (`bridge_net.go:821`) observed in logs?

### 5. Strategic direction (from CodeAnalysis approval checkpoint)
- [ ] **Net bridge only** for production; gRPC bridge stays experimental with P0 fixes only
- [ ] **Invest in gRPC bridge client library** (#10) as a first-class path alongside net bridge

### 6. Scope of "invoking applications"
Are the hung apps:

- Standalone Go binaries using this library directly?
- Embedded in a larger service (e.g. sidecar, agent on edge device)?
- Using the PTY example pattern (stdin relay)?

---

## Remediation Items (excluding #1)

### P0 — Security & Correctness

| # | Fix | Scope | Deep-sleep / reliability impact |
|---|---|---|---|
| **2** | Bind session to MQTT client ID | gRPC bridge server | Prevents cross-client injection; reduces spurious blocked sessions |
| **3** | Replace blocking `token.Wait()` with timeout | gRPC bridge server | **Critical** — unblocks goroutines when broker is slow/disconnected |
| **4** | Fix `servicesRW` data race in `handleUnaryCall` | gRPC bridge server | Prevents panic/nil deref that can stall the process |
| **5** | Integrate `fragmentManager` on receive path | gRPC bridge server | Large messages no longer silently fail → fewer stuck RPCs |
| **6** | Cap payload size before unmarshal | Both bridges | Prevents OOM / long unmarshal blocking |
| **7** | Fix header sentinel (`headerSent bool`) | gRPC bridge server | Metadata/trailers work; removes false "header already sent" failures |

### P1 — Reliability

| # | Fix | Scope | Deep-sleep / reliability impact |
|---|---|---|---|
| **8** | Worker pool for RPC handlers | gRPC bridge server | Caps goroutine explosion under burst load |
| **9** | Propagate context and deadlines | gRPC bridge server + examples | **Critical** — RPCs cancel when client disconnects |
| **10** | Implement gRPC client **or** document net-bridge-only | Library + docs | Strategic; net bridge already has real gRPC client |
| **11** | Backpressure instead of drop on full buffer | gRPC bridge streams + net bridge `readBuf` | **Critical** — prevents `RecvMsg` / `Read` permanent block |
| **12** | Central session janitor (replace per-session `monitorSession`) | gRPC bridge server | Fixes `time.NewTicker(0)` panic; consistent cleanup |
| **13** | Wire `WithMaxConnections` / `WithRateLimit` | Net bridge server | Prevents unbounded sessions; optional rate gate on handshake |
| **14** | Standard MQTT options helper | Client + server examples + exported API | **Critical** — keepalive, ping timeout, auto-reconnect |

### P2 — Polish

| # | Fix | Scope |
|---|---|---|
| **15** | Configurable QoS for gRPC bridge | gRPC bridge server |
| **16** | Idempotency for QoS1 duplicates | Both (optional, lower priority) |
| **17** | Graceful shutdown API | gRPC bridge server |
| **18** | Streaming integration tests | Both |
| **19** | Document recommended stack in README | Docs |

### Additional net-bridge issues (from CodeAnalysis §2, not numbered)

| Issue | Fix | Priority |
|---|---|---|
| Handshake has no authentication | Bind handshake to known client IDs or signed token (lightweight; full auth is #1 TLS/ACL) | P1 |
| Resume without ownership proof | Require `clientID` match on resume (like suspend) | P0 |
| `acceptCh` drop on full | Block with timeout or reject with error to client; never silent drop | P0 |
| Suspend timeout assumes success (100ms) | Wait for real `suspend_ack` or return error; remove false-success path | **P0 — high hang risk** |
| Dial leaves handshake subscription on failure | `defer` unsubscribe on all Dial error paths | P1 |
| `SuspendSession(sessionID, "")` in client lifecycle handler | Pass actual `clientID`; empty string bypasses auth | P0 |
| Examples omit MQTT resilience | Apply `DefaultMQTTClientOptions()` helper | P1 |

---

## Implementation Plan

### Phase A — Unblock hung I/O (estimated 2–3 days)

**Objective:** Eliminate indefinite blocking paths that cause deep-sleep.

#### A1. MQTT publish/subscribe timeouts (Item #3)

**Files:** `bridge_grpc.go`, `bridge_net.go`

- Add `const defaultMQTTPublishTimeout = 5 * time.Second` (align with net bridge `Write`).
- Replace all bare `token.Wait()` with `token.WaitTimeout(defaultMQTTPublishTimeout)`.
- On timeout: log, return error, cancel associated RPC/session context where applicable.
- Locations in gRPC bridge: `sendResponse`, `subscribeToService`.
- Locations in net bridge: `Close`, handshake ack publishes, `DisconnectSession`, remaining `token.Wait()` calls.

#### A2. Suspend flow correctness (net bridge — extra P0)

**Files:** `bridge_net.go`, `session_manager.go`

- Remove 100ms "assume success" branch in `SuspendSession` (lines 821–824).
- Wait for `suspend_ack` via existing `sessionSuspendedChanMap` or response channel with configurable timeout (default 5s).
- Fix `HandleLifecycleMessage` → `SuspendSession(sessionID, "")` to pass `b.clientID`.
- Server resume: verify `session.ClientID == clientID` from handshake topic before resuming.

#### A3. Context propagation (Item #9)

**Files:** `bridge_grpc.go`, examples

- Derive handler context from session `cancelCtx` with optional deadline from frame metadata (if present) or bridge-level default (e.g. 30s).
- Replace `context.Background()` in `handleUnaryCall`.
- Ensure `sendResponse` / handler exit when context is cancelled.
- Update `example/net_bridge/client` and `example/grpc_bridge/*` to use `context.WithTimeout` on all RPCs (client already partially does this).

#### A4. Backpressure on full buffers (Item #11)

**Files:** `bridge_grpc.go` (`handleStreamMessage`), `bridge_net.go` (`handleIncomingData`)

- Replace `default:` drop with:
  - **Option A (preferred):** block send to `recvBuf`/`readBuf` with `select` including `ctx.Done()` and a max wait timeout.
  - **Option B:** return MQTT NACK equivalent — send error frame / close stream so client retries.
- Document buffer size (100) and add `WithReadBufferSize` option if needed.

#### A5. `acceptCh` silent drop fix

**Files:** `bridge_net.go` (`handleNewConnection`)

- On full `acceptCh`: publish `error:max_sessions` to client, close connection, do not mark connected.
- Wire `WithMaxConnections` to check `len(sessions)` before accepting (Item #13 partial).

---

### Phase B — Correctness & hardening (estimated 2–3 days)

#### B1. gRPC bridge P0 correctness (#2, #4, #5, #6, #7)

**Files:** `bridge_grpc.go`, `protocol.go`

| Fix | Approach |
|---|---|
| #2 Session → client ID | Store `mqttClientID` from Paho `msg.Client()` or topic metadata on session create; reject mismatched publishes |
| #4 Data race | Acquire `servicesRWMutex.RLock()` in `handleUnaryCall` before reading `serviceImpl` |
| #5 Fragment reassembly | Add per-session `fragmentManager`; in `handleMessage`, if `header.FragmentTotal > 1`, call `addFragment` before dispatch |
| #6 Payload cap | Add `MaxPayloadSize` (e.g. 4MB); reject in `handleMessage` and `handleIncomingData` before unmarshal |
| #7 Header sentinel | Add `headerSent bool` to `serverStream`; initialize `header` as nil; set flag on successful `SendHeader` |

#### B2. Central session janitor (#12)

**Files:** `bridge_grpc.go`

- Remove `go b.monitorSession(sessionID)` per session.
- Single bridge-level ticker goroutine iterates `sessions` map and closes expired sessions.
- Guard: if `timeout <= 0`, use `defaultSessionTimeout`; never call `time.NewTicker(0)`.

#### B3. Worker pool (#8)

**Files:** `bridge_grpc.go`

- Bounded channel + fixed worker count (default: `runtime.NumCPU() * 4`, configurable).
- `handleMessage` enqueues work; workers call `handleUnaryCall` / stream handlers.
- Reject with error when queue is full (backpressure).

#### B4. Wire rate limit & max connections (#13)

**Files:** `bridge_net.go`, `bridge_options.go`

- Apply `cfg.maxConns` in `handleHandshake` / `handleNewConnection`.
- Apply `cfg.rateLimit` + `cfg.rateBurst` via `golang.org/x/time/rate` on handshake handler.
- Defaults already exist in `BridgeConfig`; thread through `NewMQTTNetBridge`.

#### B5. Dial cleanup on failure

**Files:** `bridge_net.go` (`Dial`)

- `defer mqttClient.Unsubscribe(responseTopic)` on all paths after subscribe.
- On handshake timeout/error, ensure no orphan subscriptions.

#### B6. Standard MQTT options helper (#14)

**Files:** new `mqtt_options.go`, all `example/*/main.go`

```go
// Proposed API
func DefaultMQTTClientOptions(broker, clientID string) *mqtt.ClientOptions
```

Recommended defaults:

| Setting | Value | Rationale |
|---|---|---|
| `SetKeepAlive` | 30s | Detect dead connections |
| `SetPingTimeout` | 10s | Fail fast on unresponsive broker |
| `SetAutoReconnect` | true | Recover from network blips |
| `SetConnectRetry` | true | Initial connect resilience |
| `SetMaxReconnectInterval` | 1m | Cap backoff |
| `SetOrderMatters` | false | Avoid publish deadlocks (Paho default) |
| `SetWriteTimeout` | 10s | Extra guard on writes |

- Add `OnConnectionLost` / `OnReconnecting` hooks that log and optionally trigger `ResumeSession`.
- Document that apps must re-`Dial` or `ResumeSession` after reconnect (net bridge gap).

---

### Phase C — Polish & documentation (estimated 1–2 days)

#### C1. Configurable QoS (#15)

- Add `WithQoS` to `NewMQTTBridge`; replace hardcoded `1` in subscribe/publish.

#### C2. Graceful shutdown (#17)

- `MQTTBridge.Close(ctx)` — unsubscribe all topics, drain worker pool, close sessions.

#### C3. Idempotency (#16)

- Optional sequence-number dedup cache per session for QoS1 duplicates (defer if not seen in production).

#### C4. Streaming integration tests (#18)

- Net bridge: Echo bidi stream over MQTT with timeout assertions.
- gRPC bridge: stream init/data/end round-trip after fragment fix.

#### C5. README / docs (#10, #19)

- State clearly: **production gRPC → use Network Bridge**.
- gRPC bridge: experimental, unary tested, streaming requires Phase B fixes.
- MQTT configuration checklist.
- Reconnect playbook: `ResumeSession` vs re-`Dial`.
- Link to `REMEDIATION_PLAN.md`.

---

## File Change Matrix

| File | Phase A | Phase B | Phase C |
|---|---|---|---|
| `bridge_grpc.go` | A3, A4 | B1, B2, B3 | C1, C2 |
| `bridge_net.go` | A1, A2, A4, A5 | B4, B5 | — |
| `session_manager.go` | A2 | — | — |
| `protocol.go` | — | B1 (#6) | — |
| `bridge_options.go` | — | B4 | C1 |
| `mqtt_options.go` (new) | — | B6 | — |
| `example/net_bridge/*/main.go` | A3 | B6 | — |
| `example/grpc_bridge/*/main.go` | A3 | B6 | — |
| `example/pty/*/main.go` | — | B6 | — |
| `README.md` | — | — | C5 |
| `*_test.go` | A2, A4 | B1 | C4 |

---

## Test Plan

### Regression tests for deep-sleep / hang

1. **MQTT publish timeout** — mock/slow broker; assert handler returns within 5s, no goroutine leak.
2. **Suspend without ack** — assert error returned, session state unchanged (not false success).
3. **Context cancel** — start unary RPC, cancel context, assert handler exits.
4. **Full read buffer** — fill `readBuf`, assert writer blocks then unblocks on read (not drop).
5. **acceptCh full** — assert client receives error, server does not silently drop.
6. **Fragment reassembly** — send 25KB payload, assert successful unary response.
7. **Resume wrong clientID** — assert `errUnauthorized`.
8. **Bridge close deadlock** — existing `TestBridgeCloseDeadlock` must still pass.

### Manual smoke test

1. Start Mosquitto, net bridge server + client with new MQTT options.
2. Run echo unary + bidi stream.
3. Kill broker for 30s, restart — verify reconnect + re-dial/recovery without terminal input.
4. Load test: 50 concurrent unary calls — no hang, bounded goroutines.

---

## Risk & Rollback

| Risk | Mitigation |
|---|---|
| Stricter suspend breaks clients relying on 100ms false-success | Configurable `SuspendTimeout`; log migration warning |
| Backpressure blocking slows throughput | Configurable buffer size; monitor logs |
| Worker pool queue full returns errors | Size queue ≥ expected burst; document tuning |
| Resume clientID check breaks multi-device resume | Document: same MQTT client ID required, or explicit session transfer API later |

All changes are backward-compatible at the MQTT topic level except stricter resume auth (may reject previously-allowed cross-client resume).

---

## Implementation Order (recommended)

```
Phase A (unblock)  →  Phase B (harden)  →  Phase C (polish)
     │                      │
     ├─ A1 MQTT timeouts    ├─ B1 gRPC P0 fixes
     ├─ A2 Suspend fix      ├─ B2 Janitor
     ├─ A3 Context          ├─ B3 Worker pool
     ├─ A4 Backpressure    ├─ B4 Max conns / rate
     └─ A5 acceptCh         ├─ B5 Dial cleanup
                            └─ B6 MQTT helper + examples
```

**Start with Phase A** regardless of answers to clarifying questions — it addresses the highest-probability deep-sleep causes shared by both bridges.

---

## Approval Checklist

Confirmed 2026-06-07:

- [x] Production bridge path: **Both** (Net + gRPC)
- [x] Strategic direction: **gRPC client library with selectable transport**
- [x] Accept stricter resume ownership (clientID match)
- [x] Accept breaking change: suspend no longer assumes success after 100ms
- [x] Phase scope: **A + B**
- [x] Default MQTT helper values (keepalive 30s, ping 10s) acceptable

## Implementation Status (Phase A + B)

| Item | Status | Notes |
|---|---|---|
| #2 Session → MQTT client ID | Done | `bridge_grpc.go` |
| #3 MQTT publish timeouts | Done | `waitMQTTToken` / `WaitMQTTToken` |
| #4 servicesRW data race | Done | RLock in `handleUnaryCall` |
| #5 Fragment reassembly | Done | Per-session `fragmentManager` |
| #6 Payload size cap | Done | `MaxPayloadSize` in both bridges |
| #7 Header sentinel | Done | `headerSent bool` on `serverStream` |
| #8 Worker pool | Done | Semaphore-limited dispatch |
| #9 Context propagation | Done | Handler uses `session.cancelCtx` + timeout |
| #10 gRPC client library | Done | `grpc_client.go`, `grpc_bridge_client.go` |
| #11 Backpressure | Done | Block with timeout, not drop |
| #12 Central session janitor | Done | Replaces per-session `monitorSession` |
| #13 Max connections / rate limit | Done | Wired in `NewMQTTNetBridge` |
| #14 MQTT options helper | Done | `DefaultMQTTClientOptions`, reconnect handler |
| Suspend ack fix | Done | Real `suspend_ack` wait, no 100ms false-success |
| Resume clientID check | Done | Server handshake |
| acceptCh silent drop | Done | Ack after queue; reject on full |
| Dial subscription leak | Done | `defer` unsubscribe on dial failure |
| Client reconnect recovery | Done | `CloseAllClientConnections` + `ConnectionLostHandler` |

### Client daemon integration (recommended)

```go
var netBridge *bridge.MQTTNetBridge
opts := bridge.DefaultMQTTClientOptions(broker, clientID)
opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
    if netBridge != nil {
        netBridge.CloseAllClientConnections() // unblocks hung gRPC reads
    }
})
mqttClient := mqtt.NewClient(opts)
// connect, then:
netBridge = bridge.NewMQTTNetBridge(mqttClient, localBridgeID, ...)
```

After OS sleep/hibernate, Paho auto-reconnects; stale `net.Conn` instances are closed so the service can re-dial instead of hanging until terminal input.

## Implementation Status (Phase C)

| Item | Status | Notes |
|---|---|---|
| #15 Configurable QoS (gRPC bridge) | Done | `WithGRPCQoS`, `MQTTBridge.QoS()` |
| #16 QoS1 idempotency | Done | `dedup.go`, `WithGRPCDedup`, enabled by default |
| #17 Graceful shutdown API | Done | `CloseWithContext` on both bridges |
| #18 Streaming integration tests | Done | `streaming_integration_test.go` (skips without broker) |
| #19 README production guide | Done | Transport selection, daemon guidance, config tables |

---

## References

- [CodeAnalysis.pdf](./CodeAnalysis.pdf) — full architecture review
- [README.md](./README.md) — current usage guidance
- Key hang sites:
  - `bridge_grpc.go:347` — `token.Wait()` in `sendResponse`
  - `bridge_grpc.go:584` — `context.Background()` in `handleUnaryCall`
  - `bridge_net.go:821` — suspend false-success timeout
  - `bridge_net.go:1107` — `acceptCh` silent drop
  - `session_manager.go:466` — `SuspendSession(sessionID, "")` auth bypass
