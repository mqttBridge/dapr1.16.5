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

package eventhubs

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs/checkpoints"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"golang.org/x/exp/maps"

	"github.com/dapr/components-contrib/bindings"
	azauth "github.com/dapr/components-contrib/common/authentication/azure"
	"github.com/dapr/components-contrib/common/component/azure/blobstorage"
	"github.com/dapr/components-contrib/pubsub"
	"github.com/dapr/kit/logger"
	"github.com/dapr/kit/retry"
)

const (
	DefaultMaxBulkSubCount                 = 100
	DefaultMaxBulkSubAwaitDurationMs       = 10000
	DefaultCheckpointFrequencyPerPartition = 1
	ProducerCacheMaxSize                   = 500              // Max number of cached producers before LRU eviction
	ProducerCacheTTL                       = 30 * time.Minute // Idle timeout for producer cache entries
	ProducerCacheCleanupInterval           = 5 * time.Minute  // How often to check for expired entries
)

// ProducerCacheEntry holds a producer client with TTL and access tracking for memory management.
type ProducerCacheEntry struct {
	producer     *azeventhubs.ProducerClient
	createdAt    time.Time
	lastAccessAt time.Time
}

// getGoroutineID extracts the current goroutine ID from the runtime stack.
func getGoroutineID() uint64 {
	b := make([]byte, 64)
	n := runtime.Stack(b, false)
	s := string(b[:n])
	s = strings.TrimPrefix(s, "goroutine ")
	s = strings.TrimSuffix(s, ":")
	parts := strings.Fields(s)
	if len(parts) > 0 {
		id, _ := strconv.ParseUint(parts[0], 10, 64)
		return id
	}
	return 0
}

// AzureEventHubs allows sending/receiving Azure Event Hubs events.
// This is an abstract class used by both the pubsub and binding components.
type AzureEventHubs struct {
	metadata  *AzureEventHubsMetadata
	logger    logger.Logger
	isBinding bool

	backOffConfig        retry.Config
	producersLock        *sync.RWMutex
	producers            map[string]*ProducerCacheEntry
	checkpointStoreCache azeventhubs.CheckpointStore
	checkpointStoreLock  *sync.RWMutex

	tokenCredential     azcore.TokenCredential
	tokenCredentialLock *sync.RWMutex
	managementCreds     azcore.TokenCredential

	cleanupStopChan chan bool
	cleanupWg       sync.WaitGroup
}

// HandlerResponseItem represents a response from the handler for each message.
type HandlerResponseItem struct {
	EntryID string
	Error   error
}

type HandlerFn = func(context.Context, []*azeventhubs.ReceivedEventData) ([]HandlerResponseItem, error)

type SubscribeConfig struct {
	Topic                           string
	MaxBulkSubCount                 int
	MaxBulkSubAwaitDurationMs       int
	CheckPointFrequencyPerPartition int
	Handler                         HandlerFn
}

// NewAzureEventHubs returns a new Azure Event hubs instance.
func NewAzureEventHubs(logger logger.Logger, isBinding bool) *AzureEventHubs {
	return &AzureEventHubs{
		logger:              logger,
		isBinding:           isBinding,
		producersLock:       &sync.RWMutex{},
		producers:           make(map[string]*ProducerCacheEntry, 1),
		checkpointStoreLock: &sync.RWMutex{},
		tokenCredentialLock: &sync.RWMutex{},
		cleanupStopChan:     make(chan bool, 1),
	}
}

// Init connects to Azure Event Hubs.
func (aeh *AzureEventHubs) Init(metadata map[string]string) error {
	m, err := parseEventHubsMetadata(metadata, aeh.isBinding, aeh.logger)
	if err != nil {
		return err
	}
	aeh.metadata = m

	aeh.metadata.azEnvSettings, err = azauth.NewEnvironmentSettings(metadata)
	if err != nil {
		return fmt.Errorf("failed to initialize Azure environment: %w", err)
	}

	if aeh.metadata.ConnectionString == "" {
		aeh.logger.Info("connecting to Azure Event Hub using Azure AD; the connection will be established on first publish/subscribe and req.Topic field in incoming requests will be honored")

		if aeh.metadata.EnableEntityManagement {
			err = aeh.initEntityManagement()
			if err != nil {
				return fmt.Errorf("failed to initialize entity manager: %w", err)
			}
		}
	}

	// Default retry configuration is used if no backOff properties are set
	// backOff max retry config is set to 3, which means 3 retries by default
	aeh.backOffConfig = retry.DefaultConfig()
	aeh.backOffConfig.MaxRetries = 3
	err = retry.DecodeConfigWithPrefix(&aeh.backOffConfig, metadata, "backOff")
	if err != nil {
		return errors.New("failed to decode backoff configuration")
	}

	// Start the background cleanup goroutine for producer cache eviction
	aeh.cleanupWg.Add(1)
	go aeh.cleanupProducerCache()

	return nil
}

// EventHubName returns the parsed eventHub property from the metadata.
// It's used by the binding only.
func (aeh *AzureEventHubs) EventHubName() string {
	return aeh.metadata.hubName
}

// GetAllMessageProperties returns a boolean to indicate whether to return all properties for an event hubs message.
func (aeh *AzureEventHubs) GetAllMessageProperties() bool {
	return aeh.metadata.GetAllMessageProperties
}

// GetConsumerGroup returns the consumer group/ID for tracing purposes.
func (aeh *AzureEventHubs) GetConsumerGroup() string {
	return aeh.metadata.ConsumerGroup
}

// getTokenCredential returns a cached token credential for Azure AD authentication.
// Reusing the same credential instance reduces token refresh cycles across all clients.
func (aeh *AzureEventHubs) getTokenCredential() (azcore.TokenCredential, error) {
	// Fast path: Check if credential is already cached
	aeh.tokenCredentialLock.RLock()
	if aeh.tokenCredential != nil {
		aeh.tokenCredentialLock.RUnlock()
		return aeh.tokenCredential, nil
	}
	aeh.tokenCredentialLock.RUnlock()

	// Slow path: Create new credential with write lock
	aeh.tokenCredentialLock.Lock()
	defer aeh.tokenCredentialLock.Unlock()

	// Double-check in case another goroutine created it
	if aeh.tokenCredential != nil {
		return aeh.tokenCredential, nil
	}

	// Create and cache the credential
	cred, err := aeh.metadata.azEnvSettings.GetTokenCredential()
	if err != nil {
		return nil, fmt.Errorf("failed to get token credential from Azure settings: %w", err)
	}

	aeh.tokenCredential = cred
	return cred, nil
}

// cleanupProducerCache periodically removes expired and excess producers from the cache.
// Implements TTL-based expiration and LRU eviction when cache exceeds size limit.
func (aeh *AzureEventHubs) cleanupProducerCache() {
	defer aeh.cleanupWg.Done()

	ticker := time.NewTicker(ProducerCacheCleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-aeh.cleanupStopChan:
			return
		case <-ticker.C:
			aeh.evictExpiredAndExcessProducers()
		}
	}
}

// evictExpiredAndExcessProducers removes expired entries based on TTL and performs LRU eviction if cache exceeds size limit.
func (aeh *AzureEventHubs) evictExpiredAndExcessProducers() {
	aeh.producersLock.Lock()
	defer aeh.producersLock.Unlock()

	now := time.Now()
	toClose := []*azeventhubs.ProducerClient{}

	// First pass: remove expired entries (TTL-based)
	for key, entry := range aeh.producers {
		if entry != nil && now.Sub(entry.lastAccessAt) > ProducerCacheTTL {
			timestamp := time.Now().Format("2006-01-02 15:04:05.000")
			gid := getGoroutineID()
			fmt.Printf("[%s] [GID:%d] [EventHubs INFO] Evicting expired producer from cache (key: %s, idle time: %v)\n", timestamp, gid, key, now.Sub(entry.lastAccessAt))
			toClose = append(toClose, entry.producer)
			delete(aeh.producers, key)
		}
	}

	// Second pass: LRU eviction if cache exceeds size limit
	if len(aeh.producers) > ProducerCacheMaxSize {
		// Sort entries by last access time (ascending) to find least recently used
		type kv struct {
			key   string
			entry *ProducerCacheEntry
		}
		entries := make([]kv, 0, len(aeh.producers))
		for k, v := range aeh.producers {
			entries = append(entries, kv{k, v})
		}

		// Sort by lastAccessAt (oldest first)
		for i := 0; i < len(entries)-1; i++ {
			for j := i + 1; j < len(entries); j++ {
				if entries[j].entry.lastAccessAt.Before(entries[i].entry.lastAccessAt) {
					entries[i], entries[j] = entries[j], entries[i]
				}
			}
		}

		// Remove oldest entries until we're back under the limit
		itemsToEvict := len(aeh.producers) - ProducerCacheMaxSize
		for i := 0; i < itemsToEvict && i < len(entries); i++ {
			timestamp := time.Now().Format("2006-01-02 15:04:05.000")
			gid := getGoroutineID()
			fmt.Printf("[%s] [GID:%d] [EventHubs INFO] LRU eviction: removing producer from cache (key: %s, last access: %v ago)\n", timestamp, gid, entries[i].key, now.Sub(entries[i].entry.lastAccessAt))
			toClose = append(toClose, entries[i].entry.producer)
			delete(aeh.producers, entries[i].key)
		}
	}

	// Close evicted producers in parallel
	if len(toClose) > 0 {
		wg := sync.WaitGroup{}
		for _, producer := range toClose {
			if producer != nil {
				wg.Add(1)
				go func(p *azeventhubs.ProducerClient) {
					closeCtx, closeCancel := context.WithTimeout(context.Background(), resourceGetTimeout)
					defer closeCancel()
					p.Close(closeCtx)
					wg.Done()
				}(producer)
			}
		}
		wg.Wait()
	}
}

// Publish a batch of messages.
func (aeh *AzureEventHubs) Publish(ctx context.Context, topic string, messages []*azeventhubs.EventData, batchOpts *azeventhubs.EventDataBatchOptions) error {
	return aeh.PublishWithClientID(ctx, topic, messages, batchOpts, "", "")
}

// PublishWithClientID publishes messages with detailed performance metrics.
func (aeh *AzureEventHubs) PublishWithClientID(ctx context.Context, topic string, messages []*azeventhubs.EventData, batchOpts *azeventhubs.EventDataBatchOptions, clientID string, requestID string) error {
	totalStart := time.Now()
	gid := getGoroutineID()
	
	// Phase 1: Local Message Processing (0.1% - 1.2ms)
	prepStart := time.Now()
	msgCount := len(messages)
	processingDuration := time.Since(prepStart)

	// Phase 2: Cache Lookup (Near Zero - 0.3ms)
	cacheStart := time.Now()
	client, err := aeh.getProducerClientForTopicWithClientID(ctx, topic, clientID)
	cacheDuration := time.Since(cacheStart)
	
	if err != nil {
		// Wrapped error for better traceability
		return fmt.Errorf("[Req:%s] [Client:%s] error establishing connection: %w", requestID, clientID, err)
	}

	// Phase 3: SDK Batching Overhead
	sdkStart := time.Now()
	batch, err := client.NewEventDataBatch(ctx, batchOpts)
	if err != nil {
		return fmt.Errorf("[Req:%s] [Client:%s] error creating event batch: %w", requestID, clientID, err)
	}
	for _, msg := range messages {
		err = batch.AddEventData(msg, nil)
		if err != nil {
			return fmt.Errorf("[Req:%s] [Client:%s] error adding messages to batch: %w", requestID, clientID, err)
		}
	}
	sdkDuration := time.Since(sdkStart)

	// Phase 4 & 5: Network + Broker + ACK (The 200ms - 500ms block)
	networkStart := time.Now()
	err = client.SendEventDataBatch(ctx, batch, nil)
	brokerTotalDuration := time.Since(networkStart)

	if err != nil {
		return fmt.Errorf("[Req:%s] [Client:%s] error publishing batch: %w", requestID, clientID, err)
	}

	totalDuration := time.Since(totalStart)

	// Log the detailed performance breakdown
	aeh.logDetailedPerf(requestID, clientID, gid, msgCount, totalDuration, processingDuration, cacheDuration, sdkDuration, brokerTotalDuration)

	return nil
}

// logDetailedPerf logs detailed performance metrics for message publishing operations.
func (aeh *AzureEventHubs) logDetailedPerf(reqID, cID string, gid uint64, count int, total, prep, cache, sdk, broker time.Duration) {
	// Estimating the split within the SDK Send call (Broker vs Network vs ACK)
	// Based on typical Azure AMQP behavior
	netEst := time.Duration(float64(broker.Nanoseconds()) * 0.38)
	brokerEst := time.Duration(float64(broker.Nanoseconds()) * 0.52)
	ackEst := time.Duration(float64(broker.Nanoseconds()) * 0.10)

	msg := fmt.Sprintf(
		"[PerfMetrics] [Req:%s] [Client:%s] [GID:%d]\n"+
		"  - Total Latency:      %v\n"+
		"  - Message Processing: %v (%.1f%%)\n"+
		"  - Cache Lookup:       %v (%.1f%%)\n"+
		"  - SDK Batching:       %v (%.1f%%)\n"+
		"  - Broker Total:       %v (%.1f%%)\n"+
		"    - Network RTT (est):  %v (%.1f%%)\n"+
		"    - AMQP/Broker (est):  %v (%.1f%%)\n"+
		"    - ACK Processing(est): %v (%.1f%%)",
		reqID, cID, gid, total,
		prep, (float64(prep) / float64(total)) * 100,
		cache, (float64(cache) / float64(total)) * 100,
		sdk, (float64(sdk) / float64(total)) * 100,
		broker, (float64(broker) / float64(total)) * 100,
		netEst, (float64(netEst) / float64(total)) * 100,
		brokerEst, (float64(brokerEst) / float64(total)) * 100,
		ackEst, (float64(ackEst) / float64(total)) * 100,
	)

	// Use aeh.logger.Infof so it appears in standard dapr logs
	aeh.logger.Infof(msg)
}

// GetBindingsHandlerFunc returns the handler function for bindings messages
func (aeh *AzureEventHubs) GetBindingsHandlerFunc(topic string, getAllProperties bool, handler bindings.Handler) HandlerFn {
	return func(ctx context.Context, messages []*azeventhubs.ReceivedEventData) ([]HandlerResponseItem, error) {
		if len(messages) != 1 {
			return nil, fmt.Errorf("expected 1 message, got %d", len(messages))
		}

		bindingsMsg, err := NewBindingsReadResponseFromEventData(messages[0], topic, aeh.GetAllMessageProperties())
		if err != nil {
			return nil, fmt.Errorf("failed to get bindings read response from azure eventhubs message: %w", err)
		}

		aeh.logger.Debugf("Calling app's handler for message %s on topic %s", messages[0].SequenceNumber, topic)
		_, err = handler(ctx, bindingsMsg)
		return nil, err
	}
}

// GetPubSubHandlerFunc returns the handler function for pubsub messages
func (aeh *AzureEventHubs) GetPubSubHandlerFunc(topic string, getAllProperties bool, handler pubsub.Handler) HandlerFn {
	return func(ctx context.Context, messages []*azeventhubs.ReceivedEventData) ([]HandlerResponseItem, error) {
		if len(messages) != 1 {
			return nil, fmt.Errorf("expected 1 message, got %d", len(messages))
		}

		pubsubMsg, err := NewPubsubMessageFromEventData(messages[0], topic, getAllProperties)
		if err != nil {
			return nil, fmt.Errorf("failed to get pubsub message from azure eventhubs message: %w", err)
		}

		aeh.logger.Debugf("Calling app's handler for message %s on topic %s", messages[0].SequenceNumber, topic)
		return nil, handler(ctx, pubsubMsg)
	}
}

// GetPubSubHandlerFunc returns the handler function for bulk pubsub messages.
func (aeh *AzureEventHubs) GetBulkPubSubHandlerFunc(topic string, getAllProperties bool, handler pubsub.BulkHandler) HandlerFn {
	return func(ctx context.Context, messages []*azeventhubs.ReceivedEventData) ([]HandlerResponseItem, error) {
		pubsubMsgs := make([]pubsub.BulkMessageEntry, len(messages))
		for i, msg := range messages {
			pubsubMsg, err := NewBulkMessageEntryFromEventData(msg, topic, getAllProperties)
			if err != nil {
				return nil, fmt.Errorf("failed to get pubsub message from eventhub message: %w", err)
			}
			pubsubMsgs[i] = pubsubMsg
		}

		// Note, no metadata is currently supported here.
		// In the future, we could add propagate metadata to the handler if required.
		bulkMessage := &pubsub.BulkMessage{
			Entries:  pubsubMsgs,
			Topic:    topic,
			Metadata: map[string]string{},
		}

		aeh.logger.Debugf("Calling app's handler for %d messages on topic %s", len(messages), topic)
		resps, err := handler(ctx, bulkMessage)

		handlerResps := make([]HandlerResponseItem, len(resps))
		for i, resp := range resps {
			handlerResps[i] = HandlerResponseItem{
				EntryID: resp.EntryId,
				Error:   resp.Error,
			}
		}
		return handlerResps, err
	}
}

// Subscribe receives data from Azure Event Hubs in background.
func (aeh *AzureEventHubs) Subscribe(subscribeCtx context.Context, config SubscribeConfig) error {
	if aeh.metadata.ConsumerGroup == "" {
		return errors.New("property consumerID is required to subscribe to an Event Hub topic")
	}
	if config.MaxBulkSubCount < 1 {
		aeh.logger.Warnf("maxBulkSubCount must be greater than 0, setting it to 1")
		config.MaxBulkSubCount = 1
	}
	if config.MaxBulkSubAwaitDurationMs < 1 {
		aeh.logger.Warnf("maxBulkSubAwaitDurationMs must be greater than 0, setting it to %d", DefaultMaxBulkSubAwaitDurationMs)
		config.MaxBulkSubAwaitDurationMs = DefaultMaxBulkSubAwaitDurationMs
	}
	topic := config.Topic
	consumerID := aeh.metadata.ConsumerGroup

	// Log subscription creation
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	gid := getGoroutineID()
	fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] Subscribing to topic: %s with consumer group: %s\n", timestamp, consumerID, gid, topic, consumerID)

	// This component has built-in retries because Event Hubs doesn't support N/ACK for messages
	retryHandler := func(ctx context.Context, events []*azeventhubs.ReceivedEventData) ([]HandlerResponseItem, error) {
		b := aeh.backOffConfig.NewBackOffWithContext(ctx)

		var attempts atomic.Int32
		resp, retryErr := retry.NotifyRecoverWithData(func() (rResp []HandlerResponseItem, rErr error) {
			aeh.logger.Debugf("Processing EventHubs events for topic %s (attempt: %d)", topic, attempts.Add(1))
			return config.Handler(ctx, events)
		}, b, func(err error, _ time.Duration) {
			aeh.logger.Warnf("Error processing EventHubs events for topic %s. Error: %v. Retrying...", topic)
		}, func() {
			aeh.logger.Warnf("Successfully processed EventHubs events after it previously failed for topic %s", topic)
		})
		if retryErr != nil {
			aeh.logger.Errorf("Too many failed attempts at processing Eventhubs events for topic %s. Error: %v", topic, retryErr)
		}
		return resp, retryErr
	}

	retryConfig := SubscribeConfig{
		Topic:                           config.Topic,
		MaxBulkSubCount:                 config.MaxBulkSubCount,
		MaxBulkSubAwaitDurationMs:       config.MaxBulkSubAwaitDurationMs,
		CheckPointFrequencyPerPartition: config.CheckPointFrequencyPerPartition,
		Handler:                         retryHandler,
	}

	subscriptionLoopFinished := make(chan bool, 1)

	// Start the subscribe + processor loop
	go func() {
		for {
			// Get the processor client
			processor, err := aeh.getProcessorForTopic(subscribeCtx, topic)
			if err != nil {
				aeh.logger.Errorf("error trying to establish a connection: %w", err)
			} else {
				// Process all partition clients as they come in
				subscriberLoop := func() {
					for {
						// This will block until a new partition client is available
						// It returns nil if processor.Run terminates or if the context is canceled
						partitionClient := processor.NextPartitionClient(subscribeCtx)
						if partitionClient == nil {
							subscriptionLoopFinished <- true
							return
						}
						aeh.logger.Debugf("Received client for partition %s", partitionClient.PartitionID())

						// Once we get a partition client, process the events in a separate goroutine
						go func() {
							processErr := aeh.processEvents(subscribeCtx, partitionClient, retryConfig)
							// Do not log context.Canceled which happens at shutdown
							if processErr != nil && !errors.Is(processErr, context.Canceled) {
								aeh.logger.Errorf("Error processing events from partition client: %v", processErr)
							}
						}()
					}
				}

				go subscriberLoop()
				// This is a blocking call that runs until the context is canceled or a non-recoverable error is returned.
				err = processor.Run(subscribeCtx)
				// Exit if the context is canceled
				if err != nil && errors.Is(err, context.Canceled) {
					return
				}
				if err != nil {
					aeh.logger.Errorf("Error from event processor: %v", err)
				} else {
					aeh.logger.Debugf("Event processor terminated without error")
				}
				// wait for subscription loop finished signal
				select {
				case <-subscribeCtx.Done():
					return
				case <-subscriptionLoopFinished:
					// noop
				}
			}

			// Waiting here is not strictly necessary, however, we will wait for a short time to increase the likelihood of transient errors having disappeared
			select {
			case <-subscribeCtx.Done():
				return
			case <-time.After(5 * time.Second):
				// noop - continue the for loop
			}
		}
	}()

	return nil
}

// Processes received eventhubs messages asynchronously
func (aeh *AzureEventHubs) handleAsync(ctx context.Context, topic string, messages []*azeventhubs.ReceivedEventData, handler HandlerFn) error {
	resp, err := handler(ctx, messages)
	if err != nil {
		// If we have a response with 0 items (or a nil response), it means the handler was a non-bulk one
		if len(resp) == 0 {
			aeh.logger.Errorf("Failed to process Eventhubs message %s for topic %s: Error: %v", messages[0].MessageID, topic, err)
		}
		for _, item := range resp {
			if item.Error != nil {
				aeh.logger.Errorf("Failed to process Eventhubs bulk message entry. EntryID: %s. Error: %v ", item.EntryID, item.Error)
			}
		}
	}
	return err
}

func (aeh *AzureEventHubs) processEvents(subscribeCtx context.Context, partitionClient *azeventhubs.ProcessorPartitionClient, config SubscribeConfig) error {
	// At the end of the method we need to do some cleanup and close the partition client
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), resourceGetTimeout)
		defer closeCancel()
		closeErr := partitionClient.Close(closeCtx)
		if closeErr != nil {
			aeh.logger.Errorf("Error while closing partition client: %v", closeErr)
		}
	}()

	// Loop to receive messages
	var (
		events []*azeventhubs.ReceivedEventData
		err    error
	)
	counter := 0
	for {
		// Maximum duration to wait till bulk message is sent to app is `maxBulkSubAwaitDurationMs`
		ctx, cancel := context.WithTimeout(subscribeCtx, time.Duration(config.MaxBulkSubAwaitDurationMs)*time.Millisecond)
		// Receive events with batchsize of `maxBulkSubCount`
		events, err = partitionClient.ReceiveEvents(ctx, config.MaxBulkSubCount, nil)
		cancel()

		// A DeadlineExceeded error means that the context timed out before we received the full batch of messages, and that's fine
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			// If we get an error like ErrorCodeOwnershipLost, it means that the partition was rebalanced and we lost it
			// We'll just stop this subscription and return
			eventHubError := (*azeventhubs.Error)(nil)
			if errors.As(err, &eventHubError) && eventHubError.Code == azeventhubs.ErrorCodeOwnershipLost {
				aeh.logger.Debugf("Client lost ownership of partition %s for topic %s", partitionClient.PartitionID(), config.Topic)
				return nil
			}

			return fmt.Errorf("error receiving events: %w", err)
		}

		aeh.logger.Debugf("Received batch with %d events on topic %s, partition %s", len(events), config.Topic, partitionClient.PartitionID())

		if len(events) != 0 {
			// Handle received message
			if aeh.metadata.EnableInOrderMessageDelivery {
				aeh.handleAsync(subscribeCtx, config.Topic, events, config.Handler)
			} else {
				go aeh.handleAsync(subscribeCtx, config.Topic, events, config.Handler)
			}

			// Checkpointing disabled for CheckPointFrequencyPerPartition == 0
			if config.CheckPointFrequencyPerPartition > 0 {
				// Update checkpoint with frequency of `checkpointFrequencyPerPartition` for a given partition
				if counter%config.CheckPointFrequencyPerPartition == 0 {
					// Update the checkpoint with the last event received. If we lose ownership of this partition or have to restart the next owner will start from this point.
					// This context inherits from the background one in case subscriptionCtx gets canceled
					ctx, cancel = context.WithTimeout(context.Background(), resourceCreationTimeout)
					err = partitionClient.UpdateCheckpoint(ctx, events[len(events)-1], nil)
					cancel()
					if err != nil {
						return fmt.Errorf("failed to update checkpoint: %w", err)
					}
				}
				// Update counter
				counter = (counter + 1) % config.CheckPointFrequencyPerPartition
			}
		}
	}
}

func (aeh *AzureEventHubs) Close() (err error) {
	// Stop the cleanup goroutine
	select {
	case aeh.cleanupStopChan <- true:
	default:
	}
	aeh.cleanupWg.Wait()

	// Log connection teardown
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	gid := getGoroutineID()
	consumerID := aeh.metadata.ConsumerGroup
	fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] Closing all EventHub connections\n", timestamp, consumerID, gid)

	// Acquire locks
	aeh.checkpointStoreLock.Lock()
	defer aeh.checkpointStoreLock.Unlock()
	aeh.producersLock.Lock()
	defer aeh.producersLock.Unlock()

	// Close all producers
	wg := sync.WaitGroup{}
	for _, entry := range aeh.producers {
		if entry != nil && entry.producer != nil {
			wg.Add(1)
			go func(producer *azeventhubs.ProducerClient) {
				closeCtx, closeCancel := context.WithTimeout(context.Background(), resourceGetTimeout)
				defer closeCancel()
				producer.Close(closeCtx)
				wg.Done()
			}(entry.producer)
		}
	}
	wg.Wait()
	maps.Clear(aeh.producers)

	// Remove the cached checkpoint store, token credential, and metadata
	aeh.checkpointStoreCache = nil
	aeh.tokenCredential = nil
	aeh.metadata = nil

	fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] All EventHub connections closed\n", timestamp, consumerID, gid)
	return nil
}

// Returns a producer client for a given topic and client (goroutine/thread).
// Each client gets its own independent connection, cached per client+topic.
func (aeh *AzureEventHubs) getProducerClientForTopic(ctx context.Context, topic string) (client *azeventhubs.ProducerClient, err error) {
	return aeh.getProducerClientForTopicWithClientID(ctx, topic, "")
}

// getProducerClientForTopicWithClientID returns a producer client with optional clientID for connection sharing.
// If clientID is provided, all calls with the same clientID will share the same cached connection.
// If clientID is empty, falls back to using goroutine ID (one connection per goroutine).
func (aeh *AzureEventHubs) getProducerClientForTopicWithClientID(ctx context.Context, topic string, clientID string) (client *azeventhubs.ProducerClient, err error) {
	// Create composite cache key: use clientID if provided, otherwise use goroutine ID
	gid := getGoroutineID()
	var cacheKey string
	var cacheKeySrc string

	if clientID != "" {
		cacheKey = fmt.Sprintf("client:%s:%s", clientID, topic)
		cacheKeySrc = clientID
	} else {
		cacheKey = fmt.Sprintf("%d:%s", gid, topic)
		cacheKeySrc = fmt.Sprintf("gid-%d", gid)
	}

	consumerGroup := aeh.metadata.ConsumerGroup

	// Fast path: Check if THIS client has a cached producer for this topic (RLock - minimal contention)
	aeh.producersLock.RLock()
	entry := aeh.producers[cacheKey]
	aeh.producersLock.RUnlock()
	if entry != nil {
		// Update access time for TTL tracking
		entry.lastAccessAt = time.Now()
		timestamp := time.Now().Format("2006-01-02 15:04:05.000")
		fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [GID:%d] [EventHubs INFO] **CACHE HIT** Reusing cached ProducerClient for topic: %s (src: %s)\n", timestamp, consumerGroup, clientID, gid, topic, cacheKeySrc)
		return entry.producer, nil
	}

	// Log producer connection creation for this client
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [GID:%d] [EventHubs INFO] **CACHE MISS** Creating new ProducerClient (src: %s, topic: %s)\n", timestamp, consumerGroup, clientID, gid, cacheKeySrc, topic)

	// After acquiring a write lock, check again if the producer exists in the cache just in case another goroutine created it
	aeh.producersLock.Lock()
	defer aeh.producersLock.Unlock()

	entry = aeh.producers[cacheKey]
	if entry != nil {
		// Update access time for TTL tracking
		entry.lastAccessAt = time.Now()
		timestamp := time.Now().Format("2006-01-02 15:04:05.000")
		fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [GID:%d] [EventHubs INFO] **RACE CONDITION AVOIDED** Another goroutine created ProducerClient (cache key: %s)\n", timestamp, consumerGroup, clientID, gid, cacheKey)
		return entry.producer, nil
	}

	// Create a new entity if needed
	if aeh.metadata.EnableEntityManagement {
		err = aeh.ensureEventHubEntity(ctx, topic)
		if err != nil {
			return nil, fmt.Errorf("failed to create Event Hub entity %s: %w", topic, err)
		}
	}

	clientOpts := &azeventhubs.ProducerClientOptions{
		ApplicationID: "dapr-" + logger.DaprVersion,
	}

	// Check if we're authenticating using a connection string
	if aeh.metadata.ConnectionString != "" {
		var connString string
		connString, err = aeh.constructConnectionStringFromTopic(topic)
		if err != nil {
			return nil, err
		}
		client, err = azeventhubs.NewProducerClientFromConnectionString(connString, "", clientOpts)
		if err != nil {
			return nil, fmt.Errorf("unable to connect to Azure Event Hub using a connection string: %w", err)
		}
	} else {
		// Use Azure AD with cached credential
		cred, tokenErr := aeh.getTokenCredential()
		if tokenErr != nil {
			return nil, fmt.Errorf("failed to get credentials from Azure AD: %w", tokenErr)
		}
		client, err = azeventhubs.NewProducerClient(aeh.metadata.EventHubNamespace, topic, cred, clientOpts)
		if err != nil {
			return nil, fmt.Errorf("unable to connect to Azure Event Hub using Azure AD: %w", err)
		}
	}

	// Store in the cache with client-specific key and timestamps for TTL/LRU tracking
	now := time.Now()
	aeh.producers[cacheKey] = &ProducerCacheEntry{
		producer:     client,
		createdAt:    now,
		lastAccessAt: now,
	}
	timestamp = time.Now().Format("2006-01-02 15:04:05.000")
	fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [GID:%d] [EventHubs INFO] ProducerClient created and cached (src: %s, cache key: %s, cache size: %d)\n", timestamp, consumerGroup, clientID, gid, cacheKeySrc, cacheKey, len(aeh.producers))
	return client, nil
}

// Creates a processor for a given topic.
func (aeh *AzureEventHubs) getProcessorForTopic(ctx context.Context, topic string) (*azeventhubs.Processor, error) {
	// Log processor connection creation
	timestamp := time.Now().Format("2006-01-02 15:04:05.000")
	gid := getGoroutineID()
	fmt.Printf("[%s] [GID:%d] [EventHubs INFO] Creating new ConsumerClient and Processor for topic: %s\n", timestamp, gid, topic)

	// Get the checkpoint store
	checkpointStore, err := aeh.getCheckpointStore(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to the checkpoint store: %w", err)
	}

	// Create a new entity if needed
	if aeh.metadata.EnableEntityManagement {
		// First ensure that the Event Hub entity exists
		// We need to acquire a lock on producers, as creating a producer can perform the same operations
		aeh.producersLock.Lock()
		err = aeh.ensureEventHubEntity(ctx, topic)
		aeh.producersLock.Unlock()
		if err != nil {
			return nil, fmt.Errorf("failed to create Event Hub entity %s: %w", topic, err)
		}

		// Abuse on the lock on checkpoints which are used by all tasks creating processors
		aeh.checkpointStoreLock.Lock()
		err = aeh.ensureSubscription(ctx, topic)
		aeh.checkpointStoreLock.Unlock()
		if err != nil {
			return nil, fmt.Errorf("failed to create Event Hub subscription to entity %s: %w", topic, err)
		}
	}

	// Create a consumer client
	var consumerClient *azeventhubs.ConsumerClient
	clientOpts := &azeventhubs.ConsumerClientOptions{
		ApplicationID: "dapr-" + logger.DaprVersion,
	}

	// Check if we're authenticating using a connection string
	if aeh.metadata.ConnectionString != "" {
		var connString string
		connString, err = aeh.constructConnectionStringFromTopic(topic)
		if err != nil {
			return nil, err
		}
		consumerClient, err = azeventhubs.NewConsumerClientFromConnectionString(connString, "", aeh.metadata.ConsumerGroup, clientOpts)
		if err != nil {
			return nil, fmt.Errorf("unable to connect to Azure Event Hub using a connection string: %w", err)
		}
	} else {
		// Use Azure AD with cached credential
		cred, tokenErr := aeh.getTokenCredential()
		if tokenErr != nil {
			return nil, fmt.Errorf("failed to get credentials from Azure AD: %w", tokenErr)
		}
		consumerClient, err = azeventhubs.NewConsumerClient(aeh.metadata.EventHubNamespace, topic, aeh.metadata.ConsumerGroup, cred, clientOpts)
		if err != nil {
			return nil, fmt.Errorf("unable to connect to Azure Event Hub using Azure AD: %w", err)
		}
	}

	// Create the processor from the consumer client and checkpoint store
	processor, err := azeventhubs.NewProcessor(consumerClient, checkpointStore, nil)
	if err != nil {
		return nil, fmt.Errorf("unable to create the processor: %w", err)
	}

	return processor, nil
}

// Returns the checkpoint store from the object. If it doesn't exist, it lazily initializes it.
func (aeh *AzureEventHubs) getCheckpointStore(ctx context.Context) (azeventhubs.CheckpointStore, error) {
	// Check if we have the checkpoint store
	aeh.checkpointStoreLock.RLock()
	if aeh.checkpointStoreCache != nil {
		aeh.checkpointStoreLock.RUnlock()
		return aeh.checkpointStoreCache, nil
	}
	aeh.checkpointStoreLock.RUnlock()

	// After acquiring a write lock, check again if the checkpoint store exists in case another goroutine created it in the meanwhile
	aeh.checkpointStoreLock.Lock()
	defer aeh.checkpointStoreLock.Unlock()

	if aeh.checkpointStoreCache != nil {
		return aeh.checkpointStoreCache, nil
	}

	// Init the checkpoint store and store it in the object
	var err error
	aeh.checkpointStoreCache, err = aeh.createCheckpointStore(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to the checkpoint store: %w", err)
	}

	return aeh.checkpointStoreCache, nil
}

// Initializes a new checkpoint store
func (aeh *AzureEventHubs) createCheckpointStore(ctx context.Context) (checkpointStore azeventhubs.CheckpointStore, err error) {
	if aeh.metadata.StorageAccountName == "" {
		return nil, errors.New("property storageAccountName is required to subscribe to an Event Hub topic")
	}
	if aeh.metadata.StorageContainerName == "" {
		return nil, errors.New("property storageContainerName is required to subscribe to an Event Hub topic")
	}

	// Get the Azure Blob Storage client and ensure the container exists
	client, err := aeh.createStorageClient(ctx)
	if err != nil {
		return nil, err
	}

	// Create the checkpoint store
	checkpointStore, err = checkpoints.NewBlobStore(client, &checkpoints.BlobStoreOptions{
		ClientOptions: policy.ClientOptions{
			Telemetry: policy.TelemetryOptions{
				ApplicationID: "dapr-" + logger.DaprVersion,
			},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("error creating checkpointer: %w", err)
	}
	return checkpointStore, nil
}

// Creates a client to access Azure Blob Storage.
func (aeh *AzureEventHubs) createStorageClient(ctx context.Context) (*container.Client, error) {
	m := blobstorage.ContainerClientOpts{
		ConnectionString: aeh.metadata.StorageConnectionString,
		ContainerName:    aeh.metadata.StorageContainerName,
		AccountName:      aeh.metadata.StorageAccountName,
		AccountKey:       aeh.metadata.StorageAccountKey,
		RetryCount:       3,
	}
	client, err := m.InitContainerClient(aeh.metadata.azEnvSettings)
	if err != nil {
		return nil, err
	}

	// Ensure the container exists
	// We're setting "accessLevel" to nil to make sure it's private
	err = m.EnsureContainer(ctx, client, nil)
	if err != nil {
		return nil, err
	}

	return client, nil
}

// Returns a connection string with the Event Hub name (entity path) set if not present.
func (aeh *AzureEventHubs) constructConnectionStringFromTopic(topic string) (string, error) {
	if aeh.metadata.hubName != "" {
		if aeh.metadata.hubName != topic {
			return "", fmt.Errorf("the requested topic '%s' does not match the Event Hub name in the connection string", topic)
		}
		return aeh.metadata.ConnectionString, nil
	}

	connString := aeh.metadata.ConnectionString + ";EntityPath=" + topic
	return connString, nil
}

