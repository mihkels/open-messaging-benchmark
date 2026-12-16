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

package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
)

const (
	CurrentProtocolVersion = 1
)

// ErrorKind enumerates ErrorResponse.kind values in driver-protocol.yaml.
type ErrorKind string

const (
	ErrorKindInvalidRequest ErrorKind = "invalid_request"
	ErrorKindUnsupported    ErrorKind = "unsupported"
	ErrorKindInternal       ErrorKind = "internal"
)

// ErrorResponse matches components.schemas.ErrorResponse.
type ErrorResponse struct {
	Kind    ErrorKind `json:"kind"`
	Message string    `json:"message"`
}

// SdkInfo matches components.schemas.SdkInfo.
type SdkInfo struct {
	Language string `json:"language"`
	Version  string `json:"version"`
}

// DriverCapabilities matches components.schemas.DriverCapabilities.
type DriverCapabilities struct {
	Headers             bool `json:"headers"`
	PartitionTelemetry  bool `json:"partitionTelemetry"`
	SharedSubscriptions bool `json:"sharedSubscriptions"`
}

// DriverInfo matches components.schemas.DriverInfo.
type DriverInfo struct {
	ProtocolVersion int                 `json:"protocolVersion"`
	SDK             SdkInfo             `json:"sdk"`
	Runtime         string              `json:"runtime"`
	Client          *string             `json:"client,omitempty"`
	Capabilities    *DriverCapabilities `json:"capabilities,omitempty"`
}

// RunPhase matches components.schemas.RunPhase.
type RunPhase string

const (
	PhaseWarmup        RunPhase = "WARMUP"
	PhaseBacklogBuild  RunPhase = "BACKLOG_BUILD"
	PhaseBacklogDrain  RunPhase = "BACKLOG_DRAIN"
	PhaseMeasure       RunPhase = "MEASURE"
	PhaseDeliveryDrain RunPhase = "DELIVERY_DRAIN"
)

// Valid reports whether p is a valid RunPhase value.
func (p RunPhase) Valid() bool {
	switch p {
	case PhaseWarmup, PhaseBacklogBuild, PhaseBacklogDrain, PhaseMeasure, PhaseDeliveryDrain:
		return true
	default:
		return false
	}
}

// TopicsInfo matches components.schemas.TopicsInfo.
type TopicsInfo struct {
	NumberOfTopics             int `json:"numberOfTopics"`
	NumberOfPartitionsPerTopic int `json:"numberOfPartitionsPerTopic"`
}

// UnmarshalJSON rejects a body without the required fields, whose zero value is valid and so
// cannot be told apart from a misspelled key once unknown keys are ignored.
func (t *TopicsInfo) UnmarshalJSON(data []byte) error {
	type plain TopicsInfo
	return decodeRequired(data, (*plain)(t), "numberOfTopics", "numberOfPartitionsPerTopic")
}

// Validate checks TopicsInfo field bounds per driver-protocol.yaml.
func (t TopicsInfo) Validate() error {
	if t.NumberOfTopics < 0 {
		return fmt.Errorf("numberOfTopics must be >= 0, got %d", t.NumberOfTopics)
	}
	if t.NumberOfPartitionsPerTopic < 1 {
		return fmt.Errorf("numberOfPartitionsPerTopic must be >= 1, got %d", t.NumberOfPartitionsPerTopic)
	}
	return nil
}

// TopicSubscription matches components.schemas.TopicSubscription.
type TopicSubscription struct {
	Topic        string `json:"topic"`
	Subscription string `json:"subscription"`
}

// ConsumerAssignment matches components.schemas.ConsumerAssignment.
type ConsumerAssignment struct {
	TopicsSubscriptions []TopicSubscription `json:"topicsSubscriptions"`
	VerifyDelivery      bool                `json:"verifyDelivery,omitempty"`
	PartitionTelemetry  bool                `json:"partitionTelemetry,omitempty"`
	SharedSubscriptions bool                `json:"sharedSubscriptions,omitempty"`
}

// Validate checks ConsumerAssignment required fields.
func (c ConsumerAssignment) Validate() error {
	if c.TopicsSubscriptions == nil {
		return errors.New("topicsSubscriptions is required")
	}
	for i, ts := range c.TopicsSubscriptions {
		if ts.Topic == "" {
			return fmt.Errorf("topicsSubscriptions[%d].topic must not be empty", i)
		}
		if ts.Subscription == "" {
			return fmt.Errorf("topicsSubscriptions[%d].subscription must not be empty", i)
		}
	}
	return nil
}

// HasSharedSubscriptions reports whether sharedSubscriptions is true or any (topic, subscription)
// pair appears more than once (SEM-ERR-02).
func (c ConsumerAssignment) HasSharedSubscriptions() bool {
	if c.SharedSubscriptions {
		return true
	}
	type pair struct {
		topic string
		sub   string
	}
	seen := make(map[pair]struct{}, len(c.TopicsSubscriptions))
	for _, ts := range c.TopicsSubscriptions {
		p := pair{topic: ts.Topic, sub: ts.Subscription}
		if _, exists := seen[p]; exists {
			return true
		}
		seen[p] = struct{}{}
	}
	return false
}

// KeyDistributorType matches components.schemas.KeyDistributorType.
type KeyDistributorType string

const (
	KeyDistributorNoKey      KeyDistributorType = "NO_KEY"
	KeyDistributorRoundRobin KeyDistributorType = "KEY_ROUND_ROBIN"
	KeyDistributorRandomNano KeyDistributorType = "RANDOM_NANO"
	KeyDistributorZipfian    KeyDistributorType = "ZIPFIAN"
)

// Valid reports whether k is a known KeyDistributorType.
func (k KeyDistributorType) Valid() bool {
	switch k {
	case KeyDistributorNoKey, KeyDistributorRoundRobin, KeyDistributorRandomNano, KeyDistributorZipfian:
		return true
	default:
		return false
	}
}

// KeyDistribution matches components.schemas.KeyDistribution.
type KeyDistribution struct {
	Keys     int     `json:"keys"`
	Exponent float64 `json:"exponent"`
}

// UnmarshalJSON rejects a key distribution without its required fields.
func (k *KeyDistribution) UnmarshalJSON(data []byte) error {
	type plain KeyDistribution
	return decodeRequired(data, (*plain)(k), "keys", "exponent")
}

// MessageHeaders matches components.schemas.MessageHeaders.
type MessageHeaders struct {
	Count     int `json:"count"`
	ValueSize int `json:"valueSize"`
}

// UnmarshalJSON rejects headers without their required fields.
func (m *MessageHeaders) UnmarshalJSON(data []byte) error {
	type plain MessageHeaders
	return decodeRequired(data, (*plain)(m), "count", "valueSize")
}

// decodeRequired decodes an object into dst after checking that every named field is present and
// not null.
func decodeRequired(data []byte, dst any, required ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for _, name := range required {
		if value, ok := fields[name]; !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return fmt.Errorf("%s is required", name)
		}
	}
	return json.Unmarshal(data, dst)
}

// ProducerWorkAssignment matches components.schemas.ProducerWorkAssignment.
type ProducerWorkAssignment struct {
	PayloadData        [][]byte           `json:"payloadData"`
	PublishRate        float64            `json:"publishRate"`
	KeyDistributorType KeyDistributorType `json:"keyDistributorType"`
	PayloadWeights     []int              `json:"payloadWeights"`
	KeyDistribution    *KeyDistribution   `json:"keyDistribution,omitempty"`
	VerifyDelivery     bool               `json:"verifyDelivery,omitempty"`
	Headers            *MessageHeaders    `json:"headers,omitempty"`
	PartitionTelemetry bool               `json:"partitionTelemetry,omitempty"`
}

// Validate checks required fields and basic bounds of ProducerWorkAssignment.
func (p ProducerWorkAssignment) Validate() error {
	if len(p.PayloadData) == 0 {
		return errors.New("payloadData must contain at least one template")
	}
	if math.IsNaN(p.PublishRate) || math.IsInf(p.PublishRate, 0) || p.PublishRate <= 0 {
		return fmt.Errorf("publishRate must be finite and > 0, got %v", p.PublishRate)
	}
	if !p.KeyDistributorType.Valid() {
		return fmt.Errorf("invalid keyDistributorType %q", p.KeyDistributorType)
	}
	return nil
}

// CountersStats matches components.schemas.CountersStats.
type CountersStats struct {
	MessagesSent      int64 `json:"messagesSent"`
	MessageSendErrors int64 `json:"messageSendErrors"`
	MessagesReceived  int64 `json:"messagesReceived"`
	VerifiedSent      int64 `json:"verifiedSent"`
	Delivered         int64 `json:"delivered"`
	Duplicated        int64 `json:"duplicated"`
	OutOfOrder        int64 `json:"outOfOrder"`
}

// WorkerLoad matches components.schemas.WorkerLoad.
type WorkerLoad struct {
	CPU float64  `json:"cpu"`
	GC  *float64 `json:"gc,omitempty"`
}

// PartitionPeriod matches components.schemas.PartitionPeriod.
type PartitionPeriod struct {
	Topic            string `json:"topic"`
	Partition        int    `json:"partition"`
	MessagesSent     int64  `json:"messagesSent"`
	MessagesReceived int64  `json:"messagesReceived"`
	PublishLatency   string `json:"publishLatency"`
	EndToEndLatency  string `json:"endToEndLatency"`
}

// RebalanceKind matches components.schemas.RebalanceKind.
type RebalanceKind string

const (
	RebalanceAssigned RebalanceKind = "ASSIGNED"
	RebalanceRevoked  RebalanceKind = "REVOKED"
	RebalanceLost     RebalanceKind = "LOST"
)

// RebalanceRecord matches components.schemas.RebalanceRecord.
type RebalanceRecord struct {
	Period          *int64        `json:"period,omitempty"`
	TimestampMillis int64         `json:"timestampMillis"`
	Worker          *string       `json:"worker,omitempty"`
	Topic           string        `json:"topic"`
	Kind            RebalanceKind `json:"kind"`
	Partitions      []int         `json:"partitions"`
}

// PeriodStats matches components.schemas.PeriodStats.
type PeriodStats struct {
	MessagesSent           int64             `json:"messagesSent"`
	MessageSendErrors      int64             `json:"messageSendErrors"`
	BytesSent              int64             `json:"bytesSent"`
	MessagesReceived       int64             `json:"messagesReceived"`
	BytesReceived          int64             `json:"bytesReceived"`
	TotalMessagesSent      int64             `json:"totalMessagesSent"`
	TotalMessageSendErrors int64             `json:"totalMessageSendErrors"`
	TotalMessagesReceived  int64             `json:"totalMessagesReceived"`
	PublishLatency         string            `json:"publishLatency"`
	PublishDelayLatency    string            `json:"publishDelayLatency"`
	EndToEndLatency        string            `json:"endToEndLatency"`
	PublishScheduleLatency string            `json:"publishScheduleLatency"`
	SendErrorReasons       map[string]string `json:"sendErrorReasons,omitempty"`
	Load                   *WorkerLoad       `json:"load,omitempty"`
	Partitions             []PartitionPeriod `json:"partitions,omitempty"`
	Rebalances             []RebalanceRecord `json:"rebalances,omitempty"`
	DroppedRebalances      int64             `json:"droppedRebalances,omitempty"`
}

// CumulativeLatencies matches components.schemas.CumulativeLatencies.
type CumulativeLatencies struct {
	PublishLatency         string `json:"publishLatency"`
	PublishDelayLatency    string `json:"publishDelayLatency"`
	PublishScheduleLatency string `json:"publishScheduleLatency"`
	EndToEndLatency        string `json:"endToEndLatency"`
}

// DecodeStrictJSON decodes a non-null JSON body into dst, rejecting empty/null bodies and trailing data.
// Unknown fields are ignored, as in Java and Rust, because a new optional field keeps protocolVersion.
func DecodeStrictJSON(body []byte, dst any) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return errors.New("request body must not be empty")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return errors.New("the request body must not be null")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err == nil {
		return errors.New("unexpected trailing JSON content")
	}
	return nil
}

// ValidateTopicList validates POST /create-producers topic array elements.
func ValidateTopicList(topics []string) error {
	if topics == nil {
		return errors.New("topics array must not be null")
	}
	for i, topic := range topics {
		if strings.TrimSpace(topic) == "" {
			return fmt.Errorf("topics[%d] must not be empty", i)
		}
	}
	return nil
}
