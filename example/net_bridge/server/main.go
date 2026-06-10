package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	bridge "github.com/golain-io/mqtt-bridge"
	echo "github.com/golain-io/mqtt-bridge/example"
)

func main() {
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	opts := bridge.DefaultMQTTClientOptions("tcp://localhost:1883", "echo-net-server")
	mqttClient := mqtt.NewClient(opts)
	token := mqttClient.Connect()
	if err := bridge.WaitMQTTToken(token); err != nil {
		log.Fatal("Failed to connect to MQTT broker:", err)
	}
	defer mqttClient.Disconnect(0)

	netBridge := bridge.NewMQTTNetBridge(mqttClient, "echo-service", bridge.WithLogger(logger))

	grpcServer := grpc.NewServer()
	echoServer := echo.NewEchoServer()
	echo.RegisterEchoServiceServer(grpcServer, echoServer)
	reflection.Register(grpcServer)

	go grpcServer.Serve(netBridge)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	<-sigChan

	logger.Info("Shutting down server...")
	grpcServer.GracefulStop()
	netBridge.Close()
}
