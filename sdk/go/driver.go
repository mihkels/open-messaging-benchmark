// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package omb

import (
	"context"
	"errors"
	"math"
)

const (
	// SDKVersion is reported in GET /info.
	SDKVersion = "0.6.0" // x-release-please-version

	// NoPublishTimestamp marks a received message that carries no publish timestamp.
	// End-to-end latency becomes negative and is skipped while counters still increment (SEM-LAT-05).
	NoPublishTimestamp int64 = math.MaxInt64 / 1000

	// UnknownPartition indicates a send or receive whose partition is unknown (SEM-LAT-10).
	UnknownPartition = -1
)

// Capabilities describes optional features supported by a Driver implementation (PROTO-HTTP-03,
// SEM-ERR-02, SEM-ERR-06).
type Capabilities struct {
	Headers             bool
	PartitionTelemetry  bool
	SharedSubscriptions bool
}

// RebalanceKind classifies a consumer partition assignment change (SEM-LAT-10).
type RebalanceKind string

const (
	RebalanceAssigned RebalanceKind = "ASSIGNED"
	RebalanceRevoked  RebalanceKind = "REVOKED"
	RebalanceLost     RebalanceKind = "LOST"
)

// RebalanceEvent describes a consumer group partition rebalance reported to ConsumerCallback.
type RebalanceEvent struct {
	Kind            RebalanceKind
	TimestampMillis int64
	Partitions      []int
}

// SendResult carries partition metadata for an acknowledged send.
type SendResult struct {
	Partition int
}

// ConsumerCallback receives messages and partition rebalance events from a Consumer.
type ConsumerCallback interface {
	// MessageReceived reports a message arrival with epoch millisecond publishTimestampMillis
	// (or NoPublishTimestamp when unavailable).
	MessageReceived(payload []byte, publishTimestampMillis int64)

	// MessageReceivedWithPartition reports a message arrival along with its partition (or
	// UnknownPartition when unknown).
	MessageReceivedWithPartition(payload []byte, publishTimestampMillis int64, partition int)

	// PartitionsChanged reports a partition assignment change for the consumer's topic.
	PartitionsChanged(event RebalanceEvent)
}

// Producer publishes benchmark messages asynchronously for one topic.
type Producer interface {
	// SendAsync initiates an asynchronous send and invokes ack exactly once on completion.
	// Returning a non-nil error synchronously fails the producer task (SEM-STAT-06) rather than
	// counting as an async send error (SEM-STAT-03).
	SendAsync(ctx context.Context, key *string, payload []byte, headers map[string][]byte, ack func(SendResult, error)) error

	// Close releases producer resources and settles any pending sends.
	Close() error
}

// Consumer represents an active topic subscription created by Driver.CreateConsumer.
type Consumer interface {
	// Close unsubscribes and releases consumer resources.
	Close() error
}

// Driver is the Go SPI mirroring Java BenchmarkDriver.
type Driver interface {
	// Initialize configures the driver from raw YAML received via POST /initialize-driver.
	// Relative paths must resolve from the current working directory (PROTO-HTTP-04).
	Initialize(ctx context.Context, configYAML []byte) error

	// TopicNamePrefix returns the driver-specific prefix for generated topic names (SEM-MSG-06).
	TopicNamePrefix() string

	// ClientLibrary returns an optional client library identifier (e.g., "loopback"), or "".
	ClientLibrary() string

	// Capabilities returns the driver's supported optional capabilities (SEM-ERR-06).
	Capabilities() Capabilities

	// CreateTopic creates a topic with the specified partition count.
	CreateTopic(ctx context.Context, topic string, partitions int) error

	// CreateProducer creates a producer handle for topic.
	CreateProducer(ctx context.Context, topic string) (Producer, error)

	// CreateConsumer creates a consumer handle subscribed to (topic, subscription) and ready
	// to receive messages published after CreateConsumer returns.
	CreateConsumer(ctx context.Context, topic, subscription string, callback ConsumerCallback) (Consumer, error)

	// Close releases shared driver resources.
	Close() error
}

type kindedError struct {
	kind string
	err  error
}

func (e *kindedError) Error() string {
	return e.err.Error()
}

func (e *kindedError) Unwrap() error {
	return e.err
}

// InvalidRequestError marks an error as an invalid caller request/configuration (HTTP 400
// invalid_request, SEM-ERR-01).
func InvalidRequestError(err error) error {
	if err == nil {
		return nil
	}
	return &kindedError{kind: "invalid_request", err: err}
}

// NewInvalidRequestError creates an invalid_request error with msg.
func NewInvalidRequestError(msg string) error {
	return &kindedError{kind: "invalid_request", err: errors.New(msg)}
}

// UnsupportedError marks an error as an unsupported capability request (HTTP 400 unsupported,
// SEM-ERR-02).
func UnsupportedError(err error) error {
	if err == nil {
		return nil
	}
	return &kindedError{kind: "unsupported", err: err}
}

// NewUnsupportedError creates an unsupported error with msg.
func NewUnsupportedError(msg string) error {
	return &kindedError{kind: "unsupported", err: errors.New(msg)}
}
