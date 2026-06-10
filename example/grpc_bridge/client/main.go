package main

import (
	"context"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"

	bridge "github.com/golain-io/mqtt-bridge"
	echo "github.com/golain-io/mqtt-bridge/example"
)

func main() {
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	opts := bridge.DefaultMQTTClientOptions("tcp://localhost:1883", "echo-client")
	mqttClient := mqtt.NewClient(opts)
	token := mqttClient.Connect()
	if err := bridge.WaitMQTTToken(token); err != nil {
		logger.Fatal("Failed to connect to MQTT broker", zap.Error(err))
	}
	defer mqttClient.Disconnect(0)

	client := bridge.NewGRPCBridgeClient(mqttClient,
		bridge.WithGRPCBridgeClientLogger(logger),
		bridge.WithGRPCBridgeClientTimeout(10*time.Second),
	)
	defer client.Close()

	sessionID := client.SessionID("echo")

	req := &echo.EchoRequest{Message: "Hello, MQTT-gRPC Bridge!"}
	resp := &echo.EchoResponse{}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.InvokeUnary(ctx, "echo", "EchoService", "Echo", sessionID, req, resp); err != nil {
		logger.Fatal("Unary invoke failed", zap.Error(err))
	}

	logger.Info("Received response",
		zap.String("message", resp.Message),
		zap.Int32("sequence", resp.Sequence))
}
