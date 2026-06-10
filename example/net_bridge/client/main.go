package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	bridge "github.com/golain-io/mqtt-bridge"
	echo "github.com/golain-io/mqtt-bridge/example"
)

func main() {
	logger, _ := zap.NewDevelopment()
	defer logger.Sync()

	broker := "tcp://localhost:1883"
	clientID := "echo-net-client-" + uuid.New().String()

	var netBridge *bridge.MQTTNetBridge
	opts := bridge.DefaultMQTTClientOptions(broker, clientID)
	opts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		logger.Warn("MQTT connection lost", zap.Error(err))
		if netBridge != nil {
			netBridge.CloseAllClientConnections()
		}
	})

	mqttClient := mqtt.NewClient(opts)
	token := mqttClient.Connect()
	if err := bridge.WaitMQTTToken(token); err != nil {
		log.Fatal("Failed to connect to MQTT broker:", err)
	}
	defer mqttClient.Disconnect(0)

	netBridge = bridge.NewMQTTNetBridge(mqttClient, "echo-client", bridge.WithLogger(logger))

	conn, err := bridge.NewGRPCClientConn(bridge.GRPCClientConfig{
		MQTTClient:    mqttClient,
		NetBridge:     netBridge,
		Transport:     bridge.TransportNetBridge,
		LocalBridgeID: "echo-client",
		Logger:        logger,
	}, "echo-service", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatal("Failed to create gRPC client:", err)
	}
	defer conn.Close()

	client := echo.NewEchoServiceClient(conn)

	callCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	resp, err := client.Echo(callCtx, &echo.EchoRequest{Message: "Hello from client!"})
	if err != nil {
		log.Fatal("Echo call failed:", err)
	}
	fmt.Println("Response:", resp.Message)

	stream, err := client.EchoStream(callCtx, &echo.EchoRequest{Message: "Hello from client!"})
	if err != nil {
		log.Fatal("StreamEcho call failed:", err)
	}

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatal("Stream recv failed:", err)
		}
		fmt.Println("Response:", resp.Message)
	}

	stream, err = client.EchoBidiStream(callCtx)
	if err != nil {
		log.Fatal("Bidi stream call failed:", err)
	}

	go func() {
		for i := 0; i < 10; i++ {
			if err := stream.SendMsg(&echo.EchoRequest{Message: fmt.Sprintf("Hello from client! %d", i)}); err != nil {
				log.Fatal("Stream send failed:", err)
			}
			time.Sleep(100 * time.Millisecond)
		}
		stream.CloseSend()
	}()

	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatal("Bidi recv failed:", err)
		}
		fmt.Println("Response:", resp.Message)
	}
}
