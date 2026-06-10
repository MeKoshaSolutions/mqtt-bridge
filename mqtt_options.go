package bridge

import (
	"fmt"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"
)

const (
	defaultMQTTPublishTimeout = 5 * time.Second
	defaultMQTTKeepAlive      = 30 * time.Second
	defaultMQTTPingTimeout    = 10 * time.Second
	defaultMQTTWriteTimeout   = 10 * time.Second
	defaultSuspendTimeout     = 5 * time.Second
	defaultReadBufferTimeout  = 30 * time.Second
)

// DefaultMQTTClientOptions returns production-oriented Paho client options.
func DefaultMQTTClientOptions(broker, clientID string) *mqtt.ClientOptions {
	return mqtt.NewClientOptions().
		AddBroker(broker).
		SetClientID(clientID).
		SetKeepAlive(defaultMQTTKeepAlive).
		SetPingTimeout(defaultMQTTPingTimeout).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetMaxReconnectInterval(1 * time.Minute).
		SetWriteTimeout(defaultMQTTWriteTimeout).
		SetOrderMatters(false)
}

// WaitMQTTToken waits for an MQTT token with the default publish timeout.
func WaitMQTTToken(token mqtt.Token) error {
	return waitMQTTToken(token, defaultMQTTPublishTimeout)
}

// waitMQTTToken waits for an MQTT token with a timeout.
func waitMQTTToken(token mqtt.Token, timeout time.Duration) error {
	if !token.WaitTimeout(timeout) {
		return fmt.Errorf("mqtt operation timed out after %s", timeout)
	}
	return token.Error()
}

// WithBridgeReconnectHandler configures Paho to close stale bridge connections on MQTT disconnect.
// Apply to ClientOptions before mqtt.NewClient() on client-side daemons.
func WithBridgeReconnectHandler(opts *mqtt.ClientOptions, bridge *MQTTNetBridge, logger *zap.Logger) {
	if logger == nil {
		logger = zap.NewNop()
	}
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		logger.Warn("MQTT connection lost, closing bridge connections", zap.Error(err))
		bridge.CloseAllClientConnections()
	})
}
