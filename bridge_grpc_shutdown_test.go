package bridge

import (
	"context"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

type noopMQTTClient struct{}

func (noopMQTTClient) IsConnected() bool                    { return false }
func (noopMQTTClient) IsConnectionOpen() bool               { return false }
func (noopMQTTClient) Connect() mqtt.Token                  { return noopToken{} }
func (noopMQTTClient) Disconnect(uint)                      {}
func (noopMQTTClient) Publish(string, byte, bool, interface{}) mqtt.Token {
	return noopToken{}
}
func (noopMQTTClient) Subscribe(string, byte, mqtt.MessageHandler) mqtt.Token {
	return noopToken{}
}
func (noopMQTTClient) SubscribeMultiple(map[string]byte, mqtt.MessageHandler) mqtt.Token {
	return noopToken{}
}
func (noopMQTTClient) Unsubscribe(...string) mqtt.Token { return noopToken{} }
func (noopMQTTClient) AddRoute(string, mqtt.MessageHandler) {}
func (noopMQTTClient) OptionsReader() mqtt.ClientOptionsReader {
	return mqtt.NewOptionsReader(mqtt.NewClientOptions())
}

type noopToken struct{}

func (noopToken) Wait() bool              { return true }
func (noopToken) WaitTimeout(time.Duration) bool { return true }
func (noopToken) Error() error            { return nil }
func (noopToken) Done() <-chan struct{}   { return nil }

func TestMQTTBridgeCloseWithContext(t *testing.T) {
	bridge := NewMQTTBridge(noopMQTTClient{}, zap.NewNop(), time.Minute)
	assert.Equal(t, defaultQoS, bridge.QoS())

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	assert.NoError(t, bridge.CloseWithContext(ctx))
	assert.NoError(t, bridge.CloseWithContext(ctx))
}
