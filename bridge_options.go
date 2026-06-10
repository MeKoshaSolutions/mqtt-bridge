package bridge

import (
	"net"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"
)

// BridgeOption configures bridge behavior
type BridgeOption func(*BridgeConfig)

// BridgeConfig holds bridge-specific configuration
type BridgeConfig struct {
	rootTopic       string
	qos             byte
	logger          *zap.Logger
	mqttClient      mqtt.Client
	rateLimit       float64
	rateBurst       int
	maxConns        int
	cleanUpInterval time.Duration
	proxyAddr       net.Addr
	readBufferSize  int
	suspendTimeout    time.Duration
	shutdownTimeout   time.Duration
}

const (
	defaultRootTopic       = "golain"
	defaultQoS             = byte(1)
	defaultRateLimit       = 100  // Default operations per second
	defaultRateBurst       = 200  // Default burst size
	defaultConnLimit       = 1000 // Default maximum concurrent connections
	defaultCleanUpInterval = 30 * time.Minute
	defaultReadBufferSize  = 100
)

// WithMQTTClient sets the MQTT client for the bridge
func WithMQTTClient(client mqtt.Client) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.mqttClient = client
	}
}

// WithLogger sets the logger for the bridge
func WithLogger(logger *zap.Logger) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.logger = logger
	}
}

// WithRootTopic sets the root topic for the bridge
func WithRootTopic(topic string) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.rootTopic = topic
	}
}

func WithCleanUpInterval(interval time.Duration) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.cleanUpInterval = interval
	}
}

// WithQoS sets the MQTT QoS level for the bridge
func WithQoS(qos byte) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.qos = qos
	}
}

// WithRateLimit sets the rate limit for operations
func WithRateLimit(ops float64) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.rateLimit = ops
	}
}

// WithRateBurst sets the burst size for rate limiting
func WithRateBurst(burst int) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.rateBurst = burst
	}
}

// WithMaxConnections sets the maximum number of concurrent connections
func WithMaxConnections(max int) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.maxConns = max
	}
}

func WithProxyAddr(network, addr string) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.proxyAddr = &ProxyAddr{
			network: network,
			address: addr,
		}
	}
}

// WithReadBufferSize sets the per-connection read buffer depth.
func WithReadBufferSize(size int) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.readBufferSize = size
	}
}

// WithSuspendTimeout sets how long to wait for a suspend acknowledgment.
func WithSuspendTimeout(timeout time.Duration) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.suspendTimeout = timeout
	}
}

// WithShutdownTimeout sets the default graceful shutdown timeout for the network bridge.
func WithShutdownTimeout(timeout time.Duration) BridgeOption {
	return func(cfg *BridgeConfig) {
		cfg.shutdownTimeout = timeout
	}
}

// GRPCBridgeConfig holds gRPC bridge server configuration.
type GRPCBridgeConfig struct {
	logger          *zap.Logger
	mqttClient      mqtt.Client
	timeout         time.Duration
	qos             byte
	maxPayloadSize  int
	maxWorkers      int
	workerQueueSize int
	dedupEnabled    bool
	dedupWindow     time.Duration
	shutdownTimeout time.Duration
}

const (
	defaultGRPCTimeout         = 30 * time.Minute
	defaultGRPCMaxWorkers      = 32
	defaultGRPCWorkerQueueSize = 256
)

// GRPCBridgeOption configures the MQTT gRPC bridge server.
type GRPCBridgeOption func(*GRPCBridgeConfig)

func WithGRPCTimeout(timeout time.Duration) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.timeout = timeout
	}
}

func WithGRPCQoS(qos byte) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.qos = qos
	}
}

func WithGRPCMaxPayloadSize(size int) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.maxPayloadSize = size
	}
}

func WithGRPCMaxWorkers(workers int) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.maxWorkers = workers
	}
}

func WithGRPCWorkerQueueSize(size int) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.workerQueueSize = size
	}
}

// WithGRPCDedup enables suppression of duplicate QoS1 message delivery by sequence number.
func WithGRPCDedup(enabled bool) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.dedupEnabled = enabled
	}
}

// WithGRPCDedupWindow sets how long processed sequence numbers are remembered.
func WithGRPCDedupWindow(window time.Duration) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.dedupWindow = window
	}
}

// WithGRPCShutdownTimeout sets the default graceful shutdown timeout.
func WithGRPCShutdownTimeout(timeout time.Duration) GRPCBridgeOption {
	return func(cfg *GRPCBridgeConfig) {
		cfg.shutdownTimeout = timeout
	}
}

// BridgeSessionState represents the current state of a bridge session
type BridgeSessionState int

const (
	BridgeSessionStateActive BridgeSessionState = iota
	BridgeSessionStateSuspended
	BridgeSessionStateClosed
)

// String returns the string representation of BridgeSessionState
func (s BridgeSessionState) String() string {
	switch s {
	case BridgeSessionStateActive:
		return "active"
	case BridgeSessionStateSuspended:
		return "suspended"
	case BridgeSessionStateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// SessionOption configures session behavior
type SessionOption func(*SessionConfig)

// SessionConfig holds session-specific configuration
type SessionConfig struct {
	SessionID   string
	State       BridgeSessionState
	Timeout     time.Duration
	DialTimeout time.Duration
}

// WithSessionID sets a specific session ID for connection
func WithSessionID(sessionID string) SessionOption {
	return func(cfg *SessionConfig) {
		cfg.SessionID = sessionID
	}
}

// WithSessionState sets the initial session state
func WithSessionState(state BridgeSessionState) SessionOption {
	return func(cfg *SessionConfig) {
		cfg.State = state
	}
}

func WithDialTimeout(timeout time.Duration) SessionOption {
	return func(cfg *SessionConfig) {
		cfg.DialTimeout = timeout
	}
}

func WithSessionTimeout(timeout time.Duration) SessionOption {
	return func(cfg *SessionConfig) {
		cfg.Timeout = timeout
	}
}
