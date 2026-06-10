package bridge

import (
	"context"
	"io"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	echo "github.com/golain-io/mqtt-bridge/example"
)

func mqttNewConnected(t *testing.T, opts *mqtt.ClientOptions) mqtt.Client {
	t.Helper()
	client := mqtt.NewClient(opts)
	token := client.Connect()
	if err := waitMQTTToken(token, 3*time.Second); err != nil {
		t.Skipf("MQTT broker not available: %v", err)
	}
	t.Cleanup(func() { client.Disconnect(250) })
	return client
}

func TestNetBridgeGRPCStreaming(t *testing.T) {
	logger := zap.NewNop()
	rootTopic := "golain/test/streaming"

	serverMQTT := mqttNewConnected(t, DefaultMQTTClientOptions(testMQTTBroker, "stream-server-"+t.Name()))
	serverBridge := NewMQTTNetBridge(serverMQTT, "stream-server",
		WithRootTopic(rootTopic),
		WithLogger(logger),
	)
	require.NotNil(t, serverBridge)
	defer serverBridge.Close()

	grpcServer := grpc.NewServer()
	echo.RegisterEchoServiceServer(grpcServer, echo.NewEchoServer())

	serverReady := make(chan struct{})
	go func() {
		close(serverReady)
		_ = grpcServer.Serve(serverBridge)
	}()
	defer grpcServer.GracefulStop()
	<-serverReady

	var clientBridge *MQTTNetBridge
	clientOpts := DefaultMQTTClientOptions(testMQTTBroker, "stream-client-"+t.Name())
	clientOpts.SetConnectionLostHandler(func(_ mqtt.Client, err error) {
		if clientBridge != nil {
			clientBridge.CloseAllClientConnections()
		}
	})
	clientMQTT := mqttNewConnected(t, clientOpts)

	clientBridge = NewMQTTNetBridge(clientMQTT, "stream-client",
		WithRootTopic(rootTopic),
		WithLogger(logger),
	)
	defer clientBridge.Close()

	conn, err := NewGRPCClientConn(GRPCClientConfig{
		MQTTClient:    clientMQTT,
		NetBridge:     clientBridge,
		Transport:     TransportNetBridge,
		LocalBridgeID: "stream-client",
		Logger:        logger,
	}, "stream-server", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()

	client := echo.NewEchoServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("server_streaming", func(t *testing.T) {
		stream, err := client.EchoStream(ctx, &echo.EchoRequest{Message: "stream-me"})
		require.NoError(t, err)

		count := 0
		for {
			resp, err := stream.Recv()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			assert.Contains(t, resp.Message, "stream-me")
			count++
		}
		assert.Equal(t, 5, count)
	})

	t.Run("bidirectional_streaming", func(t *testing.T) {
		stream, err := client.EchoBidiStream(ctx)
		require.NoError(t, err)

		for i := 0; i < 3; i++ {
			require.NoError(t, stream.Send(&echo.EchoRequest{Message: "ping"}))
			resp, err := stream.Recv()
			require.NoError(t, err)
			assert.Contains(t, resp.Message, "ping")
		}
		require.NoError(t, stream.CloseSend())
	})
}

func TestGRPCBridgeUnaryWithDedup(t *testing.T) {
	logger := zap.NewNop()

	serverMQTT := mqttNewConnected(t, DefaultMQTTClientOptions(testMQTTBroker, "grpc-bridge-server-"+t.Name()))
	bridge := NewMQTTBridge(serverMQTT, logger, time.Minute,
		WithGRPCQoS(1),
		WithGRPCDedup(true),
	)
	echoServer := echo.NewEchoServer()
	bridge.RegisterService(&echo.EchoService_ServiceDesc, echoServer)
	defer bridge.Close()

	clientMQTT := mqttNewConnected(t, DefaultMQTTClientOptions(testMQTTBroker, "grpc-bridge-client-"+t.Name()))
	client := NewGRPCBridgeClient(clientMQTT, WithGRPCBridgeClientLogger(logger))
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	sessionID := "stream-session-1"
	req := &echo.EchoRequest{Message: "grpc-bridge-streaming"}
	resp := &echo.EchoResponse{}
	require.NoError(t, client.InvokeUnary(ctx, "echo", "EchoService", "Echo", sessionID, req, resp))
	assert.Contains(t, resp.Message, "grpc-bridge-streaming")
	assert.Equal(t, byte(1), bridge.QoS())
}
