/*
Copyright 2023 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"golang.org/x/exp/maps"

	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/utils"
)

const (
	// Keys for request metadata
	unsubscribeOnCloseKey = "unsubscribeOnClose"
)

// mqttPubSub type allows sending and receiving data to/from MQTT broker.
type mqttPubSub struct {
	conn            mqtt.Client
	connMu          sync.Mutex
	connected       atomic.Bool
	metadata        *mqttMetadata
	logger          logger.Logger
	topics          map[string]mqttPubSubSubscription
	subscribingLock sync.RWMutex
	reconnectCh     chan struct{}
	closeCh         chan struct{}
	closed          atomic.Bool
	wg              sync.WaitGroup
}

type mqttPubSubSubscription struct {
	handler pubsub.Handler
	alias   string
	matcher func(topic string) bool
}

// NewMQTTPubSub returns a new mqttPubSub instance.
func NewMQTTPubSub(logger logger.Logger) pubsub.PubSub {
	return &mqttPubSub{
		logger:      logger,
		reconnectCh: make(chan struct{}),
		closeCh:     make(chan struct{}),
	}
}

// Init parses metadata and creates a new Pub Sub client.
func (m *mqttPubSub) Init(ctx context.Context, metadata pubsub.Metadata) error {
	mqttMeta, err := parseMQTTMetaData(metadata, m.logger)
	if err != nil {
		return err
	}
	m.metadata = mqttMeta

	//      err = m.connect(ctx)
	////    if err != nil {
	//              return fmt.Errorf("failed to establish connection to broker: %w", err)
	//      }
	m.topics = make(map[string]mqttPubSubSubscription)

	m.logger.Debug("mqtt message bus initialization complete")

	return nil
}

// Publish the topic to mqtt pub sub.
func (m *mqttPubSub) Publish(ctx context.Context, req *pubsub.PublishRequest) (err error) {
	gid := goroutineID()
	m.logger.Infof("[gid=%d] Publish: enter topic=%q", gid, req.Topic)

	if m.closed.Load() {
		m.logger.Warnf("[gid=%d] Publish: component is closed, rejecting topic=%q", gid, req.Topic)
		return errors.New("component is closed")
	}

	if req.Topic == "" {
		return errors.New("topic name is empty")
	}
	m.logger.Infof("[gid=%d] Publish: calling connect", gid)
	if err := m.connect(ctx); err != nil {
		m.logger.Errorf("[gid=%d] Publish: connect failed: %v", gid, err)
		return fmt.Errorf("failed to establish connection to broker in publish method: %w", err)
	}
	m.logger.Infof("[gid=%d] Publish: connect ok, publishing topic=%q", gid, req.Topic)

	// Note this can contain PII
	// m.logger.Debugf("mqtt publishing topic %s with data: %v", req.Topic, req.Data)
	m.logger.Debugf("mqtt publishing topic %s", req.Topic)

	retain := m.metadata.Retain
	if val, ok := req.Metadata[mqttRetain]; ok && val != "" {
		retain, err = strconv.ParseBool(val)
		if err != nil {
			return fmt.Errorf("mqtt invalid retain %s, %s", val, err)
		}
	}

	conn := m.getConn()
	if conn == nil {
		return errors.New("mqtt client is not connected")
	}

	token := conn.Publish(req.Topic, m.metadata.Qos, retain, req.Data)
	ctx, cancel := context.WithTimeout(ctx, defaultWait)
	defer cancel()
	select {
	case <-token.Done():
		err = token.Error()
	case <-m.closeCh:
		err = errors.New("mqtt client closed")
	case <-ctx.Done():
		// Context canceled
		err = ctx.Err()
	}
	if err != nil {
		return fmt.Errorf("failed to publish: %w", err)
	}

	return nil
}

// Subscribe to the topic on MQTT.
// Request metadata includes:
// - "unsubscribeOnClose": if true, when the subscription is stopped (context canceled), then an Unsubscribe message is sent to the MQTT broker, which will stop delivering messages to this consumer ID until the subscription is explicitly re-started with a new Subscribe call. Otherwise, messages continue to be delivered but are not handled and are NACK'd automatically. "unsubscribeOnClose" should be used with dynamic subscriptions.
func (m *mqttPubSub) Subscribe(ctx context.Context, req pubsub.SubscribeRequest, handler pubsub.Handler) error {
	if m.closed.Load() {
		return errors.New("component is closed")
	}

	topic := req.Topic
	if topic == "" {
		return errors.New("topic name is empty")
	}

	unsubscribeOnClose := utils.IsTruthy(req.Metadata[unsubscribeOnCloseKey])

	// Step 1: register handler BEFORE connecting so old-session
	// messages flushed by broker on CONNACK land on a valid handler.
	m.subscribingLock.Lock()
	m.addTopic(topic, handler)
	m.subscribingLock.Unlock()

	// Step 2: connect (uses connMu, never contends with subscribingLock)
	if err := m.connect(ctx); err != nil {
		// Roll back topic registration since we won't be subscribing.
		m.subscribingLock.Lock()
		delete(m.topics, topic)
		m.subscribingLock.Unlock()
		return fmt.Errorf("failed to connect: %w", err)
	}

	// Step 3: send SUBSCRIBE packet to broker.
	conn := m.getConn()
	if conn == nil {
		m.subscribingLock.Lock()
		delete(m.topics, topic)
		m.subscribingLock.Unlock()
		return errors.New("mqtt client is not connected")
	}

	token := conn.Subscribe(topic, m.metadata.Qos, m.onMessage(ctx))
	var err error
	select {
	case <-token.Done():
		// Subscription went through (sucecessfully or not)
		err = token.Error()
	case <-ctx.Done():
		err = fmt.Errorf("error waiting for subscription token: %w", ctx.Err())
	case <-time.After(defaultWait):
		err = errors.New("timeout waiting for subscription")
	}
	if err != nil {
		// Return an error
		m.subscribingLock.Lock()
		delete(m.topics, topic)
		m.subscribingLock.Unlock()
		return fmt.Errorf("mqtt error from subscribe: %v", err)
	}

	m.logger.Infof("MQTT subscribed to topic %s (qos: %d)", topic, m.metadata.Qos)

	// Step 4: watch for context cancellation.
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()

		select {
		case <-ctx.Done():
		case <-m.closeCh:
			// If Close has been called, nothing to do here as the entire connection
			// will be closed.
			return
		}

		// Delete the topic from the map first, which stops routing messages to handlers.
		m.subscribingLock.Lock()
		delete(m.topics, topic)
		m.subscribingLock.Unlock()

		// We will call Unsubscribe only if cleanSession is true or if "unsubscribeOnClose" in the request metadata is true
		// Otherwise, calling this will make the broker lose the position of our subscription, which is not what we want if we are going to reconnect later
		if !m.metadata.CleanSession && !unsubscribeOnClose {
			return
		}

		conn := m.getConn()
		if conn == nil {
			m.logger.Warnf("Cannot unsubscribe from %s: mqtt client is not connected", topic)
			return
		}

		unsubToken := conn.Unsubscribe(topic)
		var unsubErr error
		select {
		case <-unsubToken.Done():
			// Subscription went through (sucecessfully or not)
			unsubErr = unsubToken.Error()
		case <-time.After(defaultWait):
			unsubErr = fmt.Errorf("timeout unsubscribing from %s", topic)
		}
		if unsubErr != nil {
			m.logger.Warnf("Failed to unsubscribe from %s: %v", topic, unsubErr)
		}
	}()

	return nil
}

// onMessage returns the callback to be invoked when there's a new message from a topic
func (m *mqttPubSub) onMessage(ctx context.Context) func(client mqtt.Client, mqttMsg mqtt.Message) {
	return func(client mqtt.Client, mqttMsg mqtt.Message) {
		msg := pubsub.NewMessage{
			Topic:    mqttMsg.Topic(),
			Data:     mqttMsg.Payload(),
			Metadata: map[string]string{"retained": strconv.FormatBool(mqttMsg.Retained()), "mqtt-topic": mqttMsg.Topic()},
		}

		topicHandler := m.handlerForTopic(msg.Topic)
		if topicHandler == nil {
			m.logger.Warnf("No handler defined for messages received on topic %s", msg.Topic)
			return
		}

		m.logger.Debugf("Processing MQTT message %s#%d (retained=%v)", mqttMsg.Topic(), mqttMsg.MessageID(), mqttMsg.Retained())
		err := topicHandler(ctx, &msg)
		if err != nil {
			m.logger.Errorf("Failed processing MQTT message %s#%d: %v", mqttMsg.Topic(), mqttMsg.MessageID(), err)
			return
		}

		m.logger.Debugf("Done processing MQTT message %s#%d; sending ACK", mqttMsg.Topic(), mqttMsg.MessageID())
		mqttMsg.Ack()
	}
}

// Returns the handler for a message sent to a given topic, supporting wildcards and other special syntaxes.
func (m *mqttPubSub) handlerForTopic(topic string) pubsub.Handler {
	m.subscribingLock.RLock()
	defer m.subscribingLock.RUnlock()

	// First, try to see if we have a handler for the exact topic (no wildcards etc)
	topicHandler, ok := m.topics[topic]
	if ok && topicHandler.handler != nil {
		return topicHandler.handler
	}

	// Iterate through the topics and run the matchers
	for _, obj := range m.topics {
		if obj.alias == topic {
			return obj.handler
		}
		if obj.matcher != nil && obj.matcher(topic) {
			return obj.handler
		}
	}

	return nil
}

func (m *mqttPubSub) doConnect(ctx context.Context, clientID string) (mqtt.Client, error) {
	gid := goroutineID()
	m.logger.Infof("[gid=%d] doConnect: start clientID=%q", gid, clientID)

	uri, err := url.Parse(m.metadata.URL)
	if err != nil {
		m.logger.Errorf("[gid=%d] doConnect: url.Parse failed: %v", gid, err)
		return nil, err
	}

	opts := m.createClientOptions(uri, clientID)
	client := mqtt.NewClient(opts)
	m.logger.Infof("[gid=%d] doConnect: mqtt.NewClient created, calling Connect() broker=%q", gid, uri.Host)

	token := client.Connect()
	select {
	case <-token.Done():
		err = token.Error()
	case <-ctx.Done():
		err = ctx.Err()
	}
	if err != nil {
		m.logger.Errorf("[gid=%d] doConnect: Connect() failed, disconnecting orphan client: %v", gid, err)
		client.Disconnect(100)
		return nil, err
	}

	m.logger.Infof("[gid=%d] doConnect: Connect() succeeded clientID=%q", gid, clientID)
	return client, nil
}

// Create a connection
func (m *mqttPubSub) connect(ctx context.Context) error {
	m.connMu.Lock()
	defer m.connMu.Unlock()

	// Once m.conn is assigned, Paho owns reconnection.
	// Never create a second client.
	if m.conn != nil {
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, defaultWait)
	defer cancel()

	conn, err := m.doConnect(ctx, m.metadata.ConsumerID)
	if err != nil {
		return err
	}
	m.conn = conn
	return nil
}

func (m *mqttPubSub) getConn() mqtt.Client {
	m.connMu.Lock()
	defer m.connMu.Unlock()
	return m.conn
}

func (m *mqttPubSub) createClientOptions(uri *url.URL, clientID string) *mqtt.ClientOptions {
	opts := mqtt.NewClientOptions().
		SetClientID(clientID).
		SetCleanSession(m.metadata.CleanSession).
		// If OrderMatters is true (default), handlers must not block, which is not an option for us
		SetOrderMatters(false).
		// Disable automatic ACKs as we need to do it manually
		SetAutoAckDisabled(true).
		// Configure reconnections
		SetResumeSubs(true).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(20 * time.Second)

	opts.OnConnectionLost = func(c mqtt.Client, err error) {
		m.logger.Errorf("Connection with broker lost; error: %v", err)
	}

	opts.OnReconnecting = func(c mqtt.Client, co *mqtt.ClientOptions) {
		m.logger.Info("Attempting to reconnect to broker…")
	}

	// On (re-)connection, add all established topic subscriptions
	opts.OnConnect = func(c mqtt.Client) {
		// Guard wg.Add against racing with Close()/wg.Wait().
		// If closeCh is already closed, the component is shutting down and we must not
		// add new work to the WaitGroup.
		select {
		case <-m.closeCh:
			return
		default:
		}

		// First successful connect is handled by explicit Subscribe calls.
		// Re-subscribe all topics only on reconnects.
		if m.connected.CompareAndSwap(false, true) {
			return
		}

		// With persistent sessions, Paho's SetResumeSubs(true) automatically
		// re-sends SUBSCRIBE packets on reconnect for subscriptions created on
		// this client instance. Manual re-subscription here would cause duplicates.
		if !m.metadata.CleanSession {
			return
		}

		gid := goroutineID()
		m.logger.Infof("[gid=%d] OnConnect: fired, acquiring read lock", gid)
		m.subscribingLock.RLock()
		defer m.subscribingLock.RUnlock()

		m.logger.Infof("[gid=%d] OnConnect: read lock acquired, topics=%d", gid, len(m.topics))
		// If there's nothing to subscribe to, just return
		if len(m.topics) == 0 {
			m.logger.Infof("[gid=%d] OnConnect: no topics registered, skipping SubscribeMultiple", gid)
			return
		}

		// Create the list of topics to subscribe to
		subscribeTopics := make(map[string]byte, len(m.topics))
		for k := range m.topics {
			subscribeTopics[k] = m.metadata.Qos
		}

		// For clean sessions we need to re-subscribe manually after reconnect.
		// Tie the handler context to the component lifetime so Close() cancels it.
		ctx, cancel := context.WithCancel(context.Background())
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			defer cancel()
			<-m.closeCh
		}()

		token := c.SubscribeMultiple(
			subscribeTopics,
			m.onMessage(ctx),
		)

		var err error
		subscribeCtx, subscribeCancel := context.WithTimeout(ctx, defaultWait)
		defer subscribeCancel()
		select {
		case <-token.Done():
			// Subscription went through (sucecessfully or not)
			err = token.Error()
		case <-subscribeCtx.Done():
			err = fmt.Errorf("error while waiting for subscription token: %w", subscribeCtx.Err())
		}

		// Nothing we can do in case of errors besides logging them
		// If we get here, the connection is almost likely broken anyways, so the client will attempt a reconnection soon if it hasn't already
		if err != nil {
			m.logger.Errorf("[gid=%d] OnConnect: SubscribeMultiple failed: %v", gid, err)
		} else {
			m.logger.Infof("[gid=%d] OnConnect: SubscribeMultiple succeeded topics=%v", gid, subscribeTopics)
		}
	}

	// URL scheme backwards-compatibility
	scheme := uri.Scheme
	switch scheme {
	case "mqtt":
		scheme = "tcp"
	case "mqtts", "tcps", "tls":
		scheme = "ssl"
	}
	opts.AddBroker(scheme + "://" + uri.Host)
	opts.SetUsername(uri.User.Username())
	password, _ := uri.User.Password()
	if password != "" {
		opts.SetPassword(password)
	}

	// TLS
	tlsConfig, err := pubsub.ConvertTLSPropertiesToTLSConfig(m.metadata.TLSProperties)
	if err != nil {
		m.logger.Warnf("failed to load TLS config: %s", err)
	} else {

		// ====================== APPENDED ======================
		tlsConfig.ServerName = uri.Hostname()
		m.logger.Infof("TLS DEBUG: ServerName=%q", tlsConfig.ServerName)
		dumpTLSConfig(m.logger, tlsConfig)
		// =====================================================

		opts.SetTLSConfig(tlsConfig)
	}

	return opts
}

// ====================== APPENDED ======================

// goroutineID extracts the current goroutine ID from the stack trace.
// Used only for debug logging — not for any logic.
func goroutineID() int64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// Stack line format: "goroutine NNN [...]"
	var gid int64
	fmt.Sscanf(string(buf[:n]), "goroutine %d ", &gid)
	return gid
}

func dumpTLSConfig(log logger.Logger, cfg *tls.Config) {
	log.Infof("TLS DEBUG: InsecureSkipVerify=%v", cfg.InsecureSkipVerify)
	log.Infof("TLS DEBUG: Certificates=%d", len(cfg.Certificates))
	if cfg.RootCAs != nil {
		log.Infof("TLS DEBUG: RootCAs subjects=%d", len(cfg.RootCAs.Subjects()))
	}
}

// =====================================================

// Close the connection. Blocks until all subscriptions are closed.
func (m *mqttPubSub) Close() error {
	gid := goroutineID()
	m.logger.Infof("[gid=%d] Close: enter, acquiring write lock", gid)
	m.subscribingLock.Lock()
	m.logger.Debug("Closing component")
	m.logger.Infof("[gid=%d] Close: write lock acquired, topics=%d", gid, len(m.topics))

	// Clear all topics from the map as a first thing, before stopping all subscriptions (we have the lock anyways)
	maps.Clear(m.topics)
	m.subscribingLock.Unlock()

	if m.closed.CompareAndSwap(false, true) {
		close(m.closeCh)
	}

	// Disconnect if we ever created a client.
	m.connMu.Lock()
	if m.conn != nil {
		m.conn.Disconnect(100)
	}
	m.connMu.Unlock()

	m.wg.Wait()

	return nil
}

func (m *mqttPubSub) Features() []pubsub.Feature {
	return []pubsub.Feature{pubsub.FeatureSubscribeWildcards}
}

var sharedSubscriptionMatch = regexp.MustCompile(`^\$share\/(.*?)\/.`)

// Adds a topic to the list of subscriptions.
func (m *mqttPubSub) addTopic(origTopicName string, handler pubsub.Handler) {
	obj := mqttPubSubSubscription{
		handler: handler,
	}

	// Shared subscriptions begin with "$share/GROUPID/" and we can remove that prefix
	topicName := origTopicName
	if found := sharedSubscriptionMatch.FindStringIndex(origTopicName); found != nil && found[0] == 0 {
		topicName = topicName[(found[1] - 1):]
		obj.alias = topicName
	}

	// If the topic name contains a wildcard, we need to add a matcher
	regexStr := buildRegexForTopic(topicName)
	if regexStr != "" {
		// We built our own regex and this should never panic
		match := regexp.MustCompile(regexStr)
		obj.matcher = func(topic string) bool {
			return match.MatchString(topic)
		}
	}

	m.topics[origTopicName] = obj
}

// Returns a regular expression string that matches the topic, with support for wildcards.
func buildRegexForTopic(topicName string) string {
	// This is a bit more lax than the specs, which for example require "#" to be at the end of the string only:
	// in practice, seems that (at least some) brokers are more flexible and allow "#" in the middle of a string too
	var (
		regexStr string
		lastPos  int = -1
		start    int
		okPos    bool
	)
	if strings.ContainsAny(topicName, "#+") {
		regexStr = "^"
		// It's ok to iterate over bytes here (rather than codepoints) because all characters we're looking for are always single-byte
		for i := range len(topicName) {
			// Wildcard chars must either be at the beginning of the string or must follow a /
			okPos = (i == 0 || topicName[i-1] == '/')
			if topicName[i] == '#' && okPos {
				lastPos = i
				if i > 0 && i == (len(topicName)-1) {
					// Edge case: we're at the end of the string so we can allow omitting the preceding /
					regexStr += regexp.QuoteMeta(topicName[start:(i-1)]) + "(.*)"
				} else {
					regexStr += regexp.QuoteMeta(topicName[start:i]) + "(.*)"
				}
				start = i + 1
			} else if topicName[i] == '+' && okPos {
				lastPos = i
				if i > 0 && i == (len(topicName)-1) {
					// Edge case: we're at the end of the string so we can allow omitting the preceding /
					regexStr += regexp.QuoteMeta(topicName[start:(i-1)]) + `((\/|)[^\/]*)`
				} else {
					regexStr += regexp.QuoteMeta(topicName[start:i]) + `([^\/]*)`
				}
				start = i + 1
			}
		}
		regexStr += regexp.QuoteMeta(topicName[(lastPos+1):]) + "$"
	}

	if lastPos == -1 {
		return ""
	}

	return regexStr
}

// GetComponentMetadata returns the metadata of the component.
func (m *mqttPubSub) GetComponentMetadata() (metadataInfo metadata.MetadataMap) {
	metadataStruct := mqttMetadata{}
	metadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, metadata.PubSubType)
	return
}

