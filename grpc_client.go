package bridge

import (
	"context"
	"fmt"
	"net"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TransportMode selects how gRPC traffic is carried over MQTT.
type TransportMode int

const (
	// TransportNetBridge uses the network bridge (recommended for standard gRPC clients).
	TransportNetBridge TransportMode = iota
	// TransportGRPCBridge uses the MQTT-native gRPC bridge client.
	TransportGRPCBridge
)

// GRPCClientConfig configures a selectable gRPC client transport.
type GRPCClientConfig struct {
	MQTTClient    mqtt.Client
	NetBridge     *MQTTNetBridge
	Transport     TransportMode
	LocalBridgeID string
	Logger        *zap.Logger
	BridgeOptions []BridgeOption
}

// NewGRPCClientConn creates a grpc.ClientConn using the selected transport.
// For TransportGRPCBridge, use NewGRPCBridgeClient instead.
func NewGRPCClientConn(cfg GRPCClientConfig, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	switch cfg.Transport {
	case TransportNetBridge:
		return newNetBridgeClientConn(cfg, target, opts...)
	case TransportGRPCBridge:
		return nil, fmt.Errorf("transport %v requires NewGRPCBridgeClient; standard grpc.ClientConn is not supported for MQTT-native RPCs", cfg.Transport)
	default:
		return nil, fmt.Errorf("unknown transport mode: %d", cfg.Transport)
	}
}

func newNetBridgeClientConn(cfg GRPCClientConfig, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if cfg.MQTTClient == nil {
		return nil, fmt.Errorf("mqtt client is required")
	}
	if cfg.LocalBridgeID == "" {
		return nil, fmt.Errorf("local bridge ID is required")
	}

	netBridge := cfg.NetBridge
	if netBridge == nil {
		bridgeOpts := append([]BridgeOption{}, cfg.BridgeOptions...)
		if cfg.Logger != nil {
			bridgeOpts = append(bridgeOpts, WithLogger(cfg.Logger))
		}
		netBridge = NewMQTTNetBridge(cfg.MQTTClient, cfg.LocalBridgeID, bridgeOpts...)
		if netBridge == nil {
			return nil, fmt.Errorf("failed to create network bridge")
		}
	}

	dialOpts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithResolvers(netBridge),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			return netBridge.Dial(ctx, addr)
		}),
	}, opts...)

	return grpc.NewClient(
		fmt.Sprintf("mqtt://%s", target),
		dialOpts...,
	)
}
