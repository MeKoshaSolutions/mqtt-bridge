package bridge

import (
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

const testMQTTBroker = "tcp://localhost:1883"

func requireMQTTBroker(t *testing.T) mqtt.Client {
	t.Helper()

	opts := DefaultMQTTClientOptions(testMQTTBroker, "test-"+t.Name())
	client := mqtt.NewClient(opts)
	token := client.Connect()
	if err := waitMQTTToken(token, 3*time.Second); err != nil {
		t.Skipf("MQTT broker not available at %s: %v", testMQTTBroker, err)
	}
	t.Cleanup(func() { client.Disconnect(250) })
	return client
}
