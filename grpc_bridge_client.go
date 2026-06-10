package bridge

import (
	"context"
	"fmt"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"go.uber.org/zap"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// GRPCBridgeClient performs unary RPCs over the MQTT gRPC bridge transport.
type GRPCBridgeClient struct {
	mqttClient mqtt.Client
	logger     *zap.Logger
	qos        byte
	timeout    time.Duration

	mu       sync.Mutex
	sessions map[string]string // sessionID -> response topic prefix key
}

// GRPCBridgeClientOption configures the MQTT-native gRPC client.
type GRPCBridgeClientOption func(*GRPCBridgeClient)

// WithGRPCBridgeClientLogger sets the client logger.
func WithGRPCBridgeClientLogger(logger *zap.Logger) GRPCBridgeClientOption {
	return func(c *GRPCBridgeClient) {
		c.logger = logger
	}
}

// WithGRPCBridgeClientQoS sets MQTT QoS for the client.
func WithGRPCBridgeClientQoS(qos byte) GRPCBridgeClientOption {
	return func(c *GRPCBridgeClient) {
		c.qos = qos
	}
}

// WithGRPCBridgeClientTimeout sets the default RPC timeout.
func WithGRPCBridgeClientTimeout(timeout time.Duration) GRPCBridgeClientOption {
	return func(c *GRPCBridgeClient) {
		c.timeout = timeout
	}
}

// NewGRPCBridgeClient creates an MQTT-native gRPC bridge client.
func NewGRPCBridgeClient(mqttClient mqtt.Client, opts ...GRPCBridgeClientOption) *GRPCBridgeClient {
	c := &GRPCBridgeClient{
		mqttClient: mqttClient,
		logger:     zap.NewNop(),
		qos:        defaultQoS,
		timeout:    30 * time.Second,
		sessions:   make(map[string]string),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// InvokeUnary performs a unary RPC over MQTT topics.
func (c *GRPCBridgeClient) InvokeUnary(ctx context.Context, pkg, service, method, sessionID string, req, resp proto.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	reqData, err := proto.Marshal(req)
	if err != nil {
		return status.Errorf(codes.Internal, "marshal request: %v", err)
	}

	frame, err := NewFrame(MessageTypeData, 1, reqData)
	if err != nil {
		return status.Errorf(codes.Internal, "create frame: %v", err)
	}

	responseTopic := BuildTopicPath(pkg, service, method, sessionID, topicUp)
	requestTopic := BuildTopicPath(pkg, service, method, sessionID, topicDown)

	respCh := make(chan Frame, 1)
	token := c.mqttClient.Subscribe(responseTopic, c.qos, func(_ mqtt.Client, msg mqtt.Message) {
		frame, err := UnmarshalFrame(msg.Payload())
		if err != nil {
			c.logger.Error("unmarshal response frame", zap.Error(err))
			return
		}
		select {
		case respCh <- frame:
		default:
		}
	})
	if err := waitMQTTToken(token, defaultMQTTPublishTimeout); err != nil {
		return status.Errorf(codes.Unavailable, "subscribe response topic: %v", err)
	}
	defer func() {
		token := c.mqttClient.Unsubscribe(responseTopic)
		_ = waitMQTTToken(token, defaultMQTTPublishTimeout)
	}()

	token = c.mqttClient.Publish(requestTopic, c.qos, false, frame.Marshal())
	if err := waitMQTTToken(token, defaultMQTTPublishTimeout); err != nil {
		return status.Errorf(codes.Unavailable, "publish request: %v", err)
	}

	timeout := c.timeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}

	select {
	case frame := <-respCh:
		if frame.Header.Type == MessageTypeError {
			st := &spb.Status{}
			if err := proto.Unmarshal(frame.Data, st); err != nil {
				return status.Error(codes.Internal, "unmarshal error status")
			}
			return status.FromProto(st).Err()
		}
		if err := proto.Unmarshal(frame.Data, resp); err != nil {
			return status.Errorf(codes.Internal, "unmarshal response: %v", err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(timeout):
		return status.Error(codes.DeadlineExceeded, "rpc timeout")
	}
}

// Close releases client-side session tracking state.
func (c *GRPCBridgeClient) Close() {
	c.mu.Lock()
	c.sessions = make(map[string]string)
	c.mu.Unlock()
}

// SessionID returns a stable session identifier for unary calls.
func (c *GRPCBridgeClient) SessionID(key string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id, ok := c.sessions[key]; ok {
		return id
	}
	optsReader := c.mqttClient.OptionsReader()
	id := fmt.Sprintf("%s-%s", (&optsReader).ClientID(), key)
	c.sessions[key] = id
	return id
}
