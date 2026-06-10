package main

import (
	"os"
	"os/signal"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	bridge "github.com/golain-io/mqtt-bridge"
	echo "github.com/golain-io/mqtt-bridge/example"
	"go.uber.org/zap"
	"google.golang.org/grpc/reflection"
)

func main() {
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	opts := bridge.DefaultMQTTClientOptions("tcp://localhost:1883", "echo-server")
	mqttClient := mqtt.NewClient(opts)
	token := mqttClient.Connect()
	if err := bridge.WaitMQTTToken(token); err != nil {
		logger.Fatal("Failed to connect to MQTT broker", zap.Error(err))
	}
	defer mqttClient.Disconnect(0)

	mqttBridge := bridge.NewMQTTBridge(mqttClient, logger, 30*time.Minute,
		bridge.WithGRPCTimeout(30*time.Minute),
	)
	if err := mqttBridge.Close(); err != nil {
		logger.Warn("Bridge close completed with errors", zap.Error(err))
	}

	echoServer := echo.NewEchoServer()
	mqttBridge.RegisterService(&echo.EchoService_ServiceDesc, echoServer)
	reflection.Register(mqttBridge)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("Shutting down server...")
}
