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
        "encoding/base64"
        "errors"
        "fmt"
        "reflect"
        "runtime"
        "strconv"
        "strings"
        "time"

        "github.com/google/uuid"

        azlog "github.com/Azure/azure-sdk-for-go/sdk/azcore/log"
        "github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"

        impl "github.com/dapr/components-contrib/common/component/azure/eventhubs"
        commonutils "github.com/dapr/components-contrib/common/utils"
        "github.com/dapr/components-contrib/metadata"
        "github.com/dapr/components-contrib/pubsub"
        "github.com/dapr/kit/logger"
        "github.com/dapr/kit/ptr"
        "github.com/dapr/kit/utils"
)

// AzureEventHubs allows sending/receiving Azure Event Hubs events.
type AzureEventHubs struct {
        *impl.AzureEventHubs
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

// NewAzureEventHubs returns a new Azure Event hubs instance.
func NewAzureEventHubs(logger logger.Logger) pubsub.PubSub {
        return &AzureEventHubs{
                AzureEventHubs: impl.NewAzureEventHubs(logger, false),
        }
}

// enableDebugLogging sets up Azure SDK debug logging for EventHubs.
// It logs AMQP connection, authentication, producer, and consumer events with timestamps and thread ID.
func (aeh *AzureEventHubs) enableDebugLogging() {
        // Set listener to print log output to stdout with timestamp and goroutine ID
        azlog.SetListener(func(event azlog.Event, s string) {
                timestamp := time.Now().Format("2006-01-02 15:04:05.000")
                gid := getGoroutineID()
                fmt.Printf("[%s] [GID:%d] [EventHubs DEBUG] [%s] %s\n", timestamp, gid, event, s)
        })

        // Enable specific event types
        azlog.SetEvents(
                azeventhubs.EventConn,     // AMQP connection and link events
                azeventhubs.EventAuth,     // Authentication/credential events
                azeventhubs.EventProducer, // Producer send operations
                azeventhubs.EventConsumer, // Consumer receive operations
        )
}

// Init the object.
func (aeh *AzureEventHubs) Init(_ context.Context, metadata pubsub.Metadata) error {
        // Enable debug logging for Azure SDK
        aeh.enableDebugLogging()

        return aeh.AzureEventHubs.Init(metadata.Properties)
}

func (aeh *AzureEventHubs) Features() []pubsub.Feature {
        return []pubsub.Feature{pubsub.FeatureBulkPublish}
}

// Publish sends a message to Azure Event Hubs.
func (aeh *AzureEventHubs) Publish(ctx context.Context, req *pubsub.PublishRequest) error {
        if req.Topic == "" {
                return errors.New("parameter 'topic' is required")
        }

        // Extract clientID and requestID from metadata if provided
        clientID := req.Metadata["clientID"]
        requestID := req.Metadata["requestID"]
        // Generate a requestID if not provided
        if requestID == "" {
                requestID = uuid.New().String()
        }

        // Log connection creation for publish
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerGroup := aeh.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] Publish request for topic: %s\n", timestamp, consumerGroup, clientID, requestID, gid, req.Topic)

        // Get the partition key and create the batch of messages
        batchOpts := &azeventhubs.EventDataBatchOptions{}
        if pk := req.Metadata["partitionKey"]; pk != "" {
                batchOpts.PartitionKey = &pk
        }
        var messageID *string
        if mid := req.Metadata["messageID"]; mid != "" {
                messageID = ptr.Of(mid)
        } else {
                // Use requestID as messageID if no messageID provided
                messageID = ptr.Of(requestID)
        }

        // Handle base64 encoding based on contentType and rawPayload
        msgBody := req.Data
        rawPayload := utils.IsTruthy(req.Metadata["rawPayload"])
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] rawPayload:: +%v\n", timestamp, consumerGroup, clientID, requestID, gid, rawPayload)
        if req.ContentType != nil && *req.ContentType == "application/json" {
                //rawPayload := utils.IsTruthy(req.Metadata["rawPayload"])
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] contenttype json:: +%v\n", timestamp, consumerGroup, clientID, requestID, gid)
                if !rawPayload {
                        // If rawPayload is false/not set, decode from base64
                        decoded, err := base64.StdEncoding.DecodeString(string(req.Data))
                        if err == nil {
                                msgBody = decoded
                        }
                }
        }

        messages := []*azeventhubs.EventData{
                {
                        Body:        msgBody,
                        ContentType: req.ContentType,
                        MessageID:   messageID,
                },
        }

        // Publish the message passing clientID for connection caching
        return aeh.AzureEventHubs.PublishWithClientID(ctx, req.Topic, messages, batchOpts, clientID, requestID)
}

// BulkPublish sends data to Azure Event Hubs in bulk.
func (aeh *AzureEventHubs) BulkPublish(ctx context.Context, req *pubsub.BulkPublishRequest) (pubsub.BulkPublishResponse, error) {
        var err error

        if req.Topic == "" {
                err = errors.New("parameter 'topic' is required")
                return pubsub.NewBulkPublishResponse(req.Entries, err), err
        }

        // Extract clientID from metadata if provided
        clientID := req.Metadata[metadata.MaxBulkPubBytesKey] // Try the main metadata first
        if clientID == "" && len(req.Entries) > 0 {
                // Also check first entry's metadata
                clientID = req.Entries[0].Metadata["clientID"]
        }

        // Extract requestID from metadata if provided
        requestID := req.Metadata["requestID"]
        // Generate a requestID if not provided
        if requestID == "" {
                requestID = uuid.New().String()
        }

        // Log bulk publish connection creation
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerGroup := aeh.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] BulkPublishing %d message(s) to topic: %s\n", timestamp, consumerGroup, clientID, requestID, gid, len(req.Entries), req.Topic)

        // Batch options
        batchOpts := &azeventhubs.EventDataBatchOptions{}
        if val := req.Metadata[metadata.MaxBulkPubBytesKey]; val != "" {
                var maxBytes uint64
                maxBytes, err = strconv.ParseUint(val, 10, 63)
                if err == nil && maxBytes > 0 {
                        batchOpts.MaxBytes = maxBytes
                }
        }

        // Build the batch of messages
        messages := make([]*azeventhubs.EventData, len(req.Entries))
        for i, entry := range req.Entries {
                // Handle base64 encoding based on contentType and rawPayload
                msgBody := entry.Event
                if entry.ContentType == "application/json" {
                        rawPayload := utils.IsTruthy(entry.Metadata["rawPayload"])
                        if !rawPayload {
                                // If rawPayload is false/not set, decode from base64
                                decoded, err := base64.StdEncoding.DecodeString(string(entry.Event))
                                if err == nil {
                                        msgBody = decoded
                                }
                        }
                }

                messages[i] = &azeventhubs.EventData{
                        Body: msgBody,
                }
                if entry.ContentType != "" {
                        messages[i].ContentType = ptr.Of(entry.ContentType)
                }
                if mid := entry.Metadata["messageID"]; mid != "" {
                        messages[i].MessageID = ptr.Of(mid)
                } else {
                        // Use requestID as messageID if no messageID provided for this entry
                        messages[i].MessageID = ptr.Of(requestID)
                }
                if val := entry.Metadata["partitionKey"]; val != "" {
                        if batchOpts.PartitionKey != nil && *batchOpts.PartitionKey != val {
                                err = errors.New("cannot send messages to different partitions")
                                return pubsub.NewBulkPublishResponse(req.Entries, err), err
                        }
                        batchOpts.PartitionKey = &val
                }
        }

        // Publish the message with clientID for connection caching
        err = aeh.AzureEventHubs.PublishWithClientID(ctx, req.Topic, messages, batchOpts, clientID, requestID)
        if err != nil {
                // Partial success is not supported by Azure Event Hubs.
                // If an error occurs, all events are considered failed.
                return pubsub.NewBulkPublishResponse(req.Entries, err), err
        }

        return pubsub.BulkPublishResponse{}, nil
}

// Subscribe receives messages from Azure Event Hubs.
func (aeh *AzureEventHubs) Subscribe(ctx context.Context, req pubsub.SubscribeRequest, handler pubsub.Handler) error {
        topic := req.Topic
        if topic == "" {
                return errors.New("parameter 'topic' is required")
        }

        // Log connection creation for subscribe
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerID := aeh.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] Creating consumer connection for topic: %s\n", timestamp, consumerID, gid, topic)

        // Check if requireAllProperties is set and is truthy
        getAllProperties := utils.IsTruthy(req.Metadata["requireAllProperties"])
        if !getAllProperties {
                getAllProperties = aeh.GetAllMessageProperties()
        }

        checkPointFrequencyPerPartition := commonutils.GetIntValFromString(req.Metadata["checkPointFrequencyPerPartition"], impl.DefaultCheckpointFrequencyPerPartition)

        pubsubHandler := aeh.GetPubSubHandlerFunc(topic, getAllProperties, handler)

        subscribeConfig := impl.SubscribeConfig{
                Topic:                           topic,
                MaxBulkSubCount:                 1,
                MaxBulkSubAwaitDurationMs:       impl.DefaultMaxBulkSubAwaitDurationMs,
                CheckPointFrequencyPerPartition: checkPointFrequencyPerPartition,
                Handler:                         pubsubHandler,
        }
        // Start the subscription
        // This is non-blocking
        return aeh.AzureEventHubs.Subscribe(ctx, subscribeConfig)
}

// BulkSubscribe receives bulk messages from Azure Event Hubs.
func (aeh *AzureEventHubs) BulkSubscribe(ctx context.Context, req pubsub.SubscribeRequest, handler pubsub.BulkHandler) error {
        topic := req.Topic
        if topic == "" {
                return errors.New("parameter 'topic' is required")
        }

        // Log connection creation for bulk subscribe
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerID := aeh.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] Creating bulk consumer connection for topic: %s\n", timestamp, consumerID, gid, topic)

        // Check if requireAllProperties is set and is truthy
        getAllProperties := utils.IsTruthy(req.Metadata["requireAllProperties"])
        if !getAllProperties {
                getAllProperties = aeh.GetAllMessageProperties()
        }
        checkPointFrequencyPerPartition := commonutils.GetIntValFromString(req.Metadata["checkPointFrequencyPerPartition"], impl.DefaultCheckpointFrequencyPerPartition)
        maxBulkSubCount := commonutils.GetIntValOrDefault(req.BulkSubscribeConfig.MaxMessagesCount, impl.DefaultMaxBulkSubCount)
        maxBulkSubAwaitDurationMs := commonutils.GetIntValOrDefault(req.BulkSubscribeConfig.MaxAwaitDurationMs, impl.DefaultMaxBulkSubAwaitDurationMs)

        bulkPubsubHandler := aeh.GetBulkPubSubHandlerFunc(topic, getAllProperties, handler)

        subscribeConfig := impl.SubscribeConfig{
                Topic:                           topic,
                MaxBulkSubCount:                 maxBulkSubCount,
                MaxBulkSubAwaitDurationMs:       maxBulkSubAwaitDurationMs,
                CheckPointFrequencyPerPartition: checkPointFrequencyPerPartition,
                Handler:                         bulkPubsubHandler,
        }

        // Start the subscription
        // This is non-blocking
        return aeh.AzureEventHubs.Subscribe(ctx, subscribeConfig)
}

func (aeh *AzureEventHubs) Close() (err error) {
        // Log connection teardown
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerID := aeh.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] Closing all EventHub connections\n", timestamp, consumerID, gid)

        err = aeh.AzureEventHubs.Close()

        if err != nil {
                fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs ERROR] Error closing connections: %v\n", timestamp, consumerID, gid, err)
        } else {
                fmt.Printf("[%s] [ClientID:%s] [GID:%d] [EventHubs INFO] EventHub connections closed successfully\n", timestamp, consumerID, gid)
        }

        return err
}

// GetComponentMetadata returns the metadata of the component.
func (aeh *AzureEventHubs) GetComponentMetadata() (metadataInfo metadata.MetadataMap) {
        metadataStruct := impl.AzureEventHubsMetadata{}
        metadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, metadata.PubSubType)
        return
}

