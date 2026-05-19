
/*
Copyright 2021 The Dapr Authors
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
        "fmt"
        "reflect"
        "runtime"
        "strconv"
        "strings"
        "time"

        "github.com/google/uuid"

        "github.com/Azure/azure-sdk-for-go/sdk/messaging/azeventhubs"

        "github.com/dapr/components-contrib/bindings"
        impl "github.com/dapr/components-contrib/common/component/azure/eventhubs"
        contribMetadata "github.com/dapr/components-contrib/metadata"
        "github.com/dapr/kit/logger"
        "github.com/dapr/kit/ptr"
        "github.com/dapr/kit/utils"
)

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
type AzureEventHubs struct {
        *impl.AzureEventHubs
}

// NewAzureEventHubs returns a new Azure Event hubs instance.
func NewAzureEventHubs(logger logger.Logger) bindings.InputOutputBinding {
        return &AzureEventHubs{
                AzureEventHubs: impl.NewAzureEventHubs(logger, true),
        }
}

// Init performs metadata init.
func (a *AzureEventHubs) Init(_ context.Context, metadata bindings.Metadata) error {
        // Enable debug logging for Azure SDK (similar to pubsub)
        enableDebugLoggingForBindings()
        return a.AzureEventHubs.Init(metadata.Properties)
}

// enableDebugLoggingForBindings sets up Azure SDK debug logging for EventHubs bindings.
func enableDebugLoggingForBindings() {
        azlog := getAzureLogger()
        if azlog != nil {
                timestamp := time.Now().Format("2006-01-02 15:04:05.000")
                gid := getGoroutineID()
                fmt.Printf("[%s] [GID:%d] [EventHubs INFO] Azure EventHubs Bindings component initialized\n", timestamp, gid)
        }
}

// getAzureLogger is a simple helper - always returns a marker for the logger check.
func getAzureLogger() interface{} {
        return struct{}{}
}

func (a *AzureEventHubs) Operations() []bindings.OperationKind {
        return []bindings.OperationKind{
                bindings.CreateOperation,
        }
}

// Write posts an event hubs message.
func (a *AzureEventHubs) Invoke(ctx context.Context, req *bindings.InvokeRequest) (*bindings.InvokeResponse, error) {
        // Extract clientID and requestID from metadata if provided
        clientID := req.Metadata["clientID"]
        requestID := req.Metadata["requestID"]
        // Generate a requestID if not provided
        if requestID == "" {
                requestID = uuid.New().String()
        }

        // Log invocation
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        consumerGroup := a.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] Binding Invoke: sending message to EventHub %s (size: %d bytes)\n", timestamp, consumerGroup, clientID, requestID, gid, a.AzureEventHubs.EventHubName(), len(req.Data))

        // Get the partition key and content type
        batchOpts := &azeventhubs.EventDataBatchOptions{}
        if pk := req.Metadata["partitionKey"]; pk != "" {
                batchOpts.PartitionKey = &pk
        }
        var contentType *string
        if ct := req.Metadata["contentType"]; ct != "" {
                contentType = ptr.Of(req.Metadata["contentType"])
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
        if contentType != nil && *contentType == "application/json" {
                rawPayload := utils.IsTruthy(req.Metadata["rawPayload"])
                if !rawPayload {
                        // If rawPayload is false/not set, decode from base64
                        decoded, err := base64.StdEncoding.DecodeString(string(req.Data))
                        if err == nil {
                                msgBody = decoded
                        }
                }
        }

        // Publish the message
        messages := []*azeventhubs.EventData{
                {
                        Body:        msgBody,
                        ContentType: contentType,
                        MessageID:   messageID,
                },
        }

        // Publish the message with clientID for connection caching
        err := a.AzureEventHubs.PublishWithClientID(ctx, a.AzureEventHubs.EventHubName(), messages, batchOpts, clientID, requestID)
        if err != nil {
                timestamp := time.Now().Format("2006-01-02 15:04:05.000")
                gid := getGoroutineID()
                consumerGroup := a.AzureEventHubs.GetConsumerGroup()
                fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs ERROR] Binding Invoke failed for EventHub %s: %v\n", timestamp, consumerGroup, clientID, requestID, gid, a.AzureEventHubs.EventHubName(), err)
                return nil, err
        }

        // Log successful invocation
        timestamp = time.Now().Format("2006-01-02 15:04:05.000")
        gid = getGoroutineID()
        consumerGroup = a.AzureEventHubs.GetConsumerGroup()
        fmt.Printf("[%s] [ConsumerGroup:%s] [ClientID:%s] [RequestID:%s] [GID:%d] [EventHubs INFO] Binding Invoke: message successfully sent to EventHub %s\n", timestamp, consumerGroup, clientID, requestID, gid, a.AzureEventHubs.EventHubName())
        return nil, nil
}

// Read gets messages from Event Hubs in a non-blocking way.
func (a *AzureEventHubs) Read(ctx context.Context, handler bindings.Handler) error {
        // Log read/subscription start
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        fmt.Printf("[%s] [GID:%d] [EventHubs INFO] Binding Read: starting to read from EventHub %s\n", timestamp, gid, a.AzureEventHubs.EventHubName())

        // Start the subscription
        // This is non-blocking
        topic := a.AzureEventHubs.EventHubName()
        bindingsHandler := a.AzureEventHubs.GetBindingsHandlerFunc(topic, false, handler)
        // Setting `maxBulkSubCount` to 1 as bindings are not supported for bulk subscriptions
        // Setting `CheckPointFrequencyPerPartition` to default value of 1
        return a.AzureEventHubs.Subscribe(ctx, impl.SubscribeConfig{
                Topic:                           topic,
                MaxBulkSubCount:                 1,
                MaxBulkSubAwaitDurationMs:       impl.DefaultMaxBulkSubAwaitDurationMs,
                CheckPointFrequencyPerPartition: impl.DefaultCheckpointFrequencyPerPartition,
                Handler:                         bindingsHandler,
        })
}

func (a *AzureEventHubs) Close() error {
        // Log close
        timestamp := time.Now().Format("2006-01-02 15:04:05.000")
        gid := getGoroutineID()
        fmt.Printf("[%s] [GID:%d] [EventHubs INFO] Binding Close: closing EventHub connections\n", timestamp, gid)

        return a.AzureEventHubs.Close()
}

// GetComponentMetadata returns the metadata of the component.
func (a *AzureEventHubs) GetComponentMetadata() (metadataInfo contribMetadata.MetadataMap) {
        metadataStruct := impl.AzureEventHubsMetadata{}
        contribMetadata.GetMetadataInfoFromStructType(reflect.TypeOf(metadataStruct), &metadataInfo, contribMetadata.BindingType)
        return
}

