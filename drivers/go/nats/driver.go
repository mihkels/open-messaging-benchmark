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

package nats

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gopkg.in/yaml.v3"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
)

const (
	natsGoModulePath       = "github.com/nats-io/nats.go"
	defaultNatsHostURL     = "localhost:4222"
	defaultStorageType     = "file"
	defaultReplication     = 1
	defaultMaxBytes        = int64(-1)
	publishTimestampHeader = "omb-ts"
	topicPrefix            = "Nats-benchmark"
	consumerCloseTimeout   = 5 * time.Second
	// A lost PubAck becomes a send error after this, instead of waiting until close
	defaultPublishAckTimeout = 30 * time.Second
	// The nats.go default, made explicit; shared by every producer of the driver
	defaultPublishMaxPending = 4000
	// How long a publish waits for room once maxPending acks are outstanding. The wait shows up as
	// latency, like the Java client's blocking publish, and stays below the SDK's 10 s wait for
	// producer tasks at stop-all.
	publishStallWait = 5 * time.Second
)

type rawConfig struct {
	Name              string  `yaml:"name"`
	Driver            string  `yaml:"driver"`
	DriverClass       string  `yaml:"driverClass"`
	NatsHostURL       *string `yaml:"natsHostUrl"`
	StorageType       *string `yaml:"storageType"`
	ReplicationFactor *int    `yaml:"replicationFactor"`
	MaxBytes          *int64  `yaml:"maxBytes"`
	AckWait           *string `yaml:"ackWait"`
	MaxAckPending     *int    `yaml:"maxAckPending"`
	PublishAckTimeout *string `yaml:"publishAckTimeout"`
	PublishMaxPending *int    `yaml:"publishMaxPending"`
}

// Config holds validated NATS JetStream driver settings.
type Config struct {
	NatsHostURL       string
	StorageType       jetstream.StorageType
	ReplicationFactor int
	MaxBytes          int64
	AckWait           time.Duration
	MaxAckPending     int
	PublishAckTimeout time.Duration
	PublishMaxPending int
}

func parsePositiveDuration(name, value string) (time.Duration, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, omb.NewInvalidRequestError(name + " must not be blank")
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, omb.InvalidRequestError(fmt.Errorf("invalid %s %q: %w", name, value, err))
	}
	if d <= 0 {
		return 0, omb.NewInvalidRequestError(name + " must be > 0")
	}
	return d, nil
}

// ParseConfig parses and validates raw driver YAML into Config.
func ParseConfig(configYAML []byte) (Config, error) {
	var raw rawConfig
	if err := yaml.Unmarshal(configYAML, &raw); err != nil {
		return Config{}, omb.InvalidRequestError(fmt.Errorf("invalid NATS YAML: %w", err))
	}

	cfg := Config{
		NatsHostURL:       defaultNatsHostURL,
		StorageType:       jetstream.FileStorage,
		ReplicationFactor: defaultReplication,
		MaxBytes:          defaultMaxBytes,
		PublishAckTimeout: defaultPublishAckTimeout,
		PublishMaxPending: defaultPublishMaxPending,
	}

	if raw.NatsHostURL != nil {
		hostURL := strings.TrimSpace(*raw.NatsHostURL)
		if hostURL == "" {
			return Config{}, omb.NewInvalidRequestError("natsHostUrl must not be blank")
		}
		cfg.NatsHostURL = hostURL
	}

	storage := defaultStorageType
	if raw.StorageType != nil {
		storage = strings.TrimSpace(*raw.StorageType)
	}
	switch strings.ToLower(storage) {
	case "file":
		cfg.StorageType = jetstream.FileStorage
	case "memory":
		cfg.StorageType = jetstream.MemoryStorage
	default:
		return Config{}, omb.NewInvalidRequestError(fmt.Sprintf("unsupported storageType %q: expected file or memory", storage))
	}

	if raw.ReplicationFactor != nil {
		cfg.ReplicationFactor = *raw.ReplicationFactor
	}
	if cfg.ReplicationFactor < 1 {
		return Config{}, omb.NewInvalidRequestError("replicationFactor must be >= 1")
	}

	if raw.MaxBytes != nil {
		cfg.MaxBytes = *raw.MaxBytes
	}
	if cfg.MaxBytes < -1 {
		return Config{}, omb.NewInvalidRequestError("maxBytes must be >= -1")
	}

	if raw.AckWait != nil {
		d, err := parsePositiveDuration("ackWait", *raw.AckWait)
		if err != nil {
			return Config{}, err
		}
		cfg.AckWait = d
	}

	if raw.PublishAckTimeout != nil {
		d, err := parsePositiveDuration("publishAckTimeout", *raw.PublishAckTimeout)
		if err != nil {
			return Config{}, err
		}
		cfg.PublishAckTimeout = d
	}

	if raw.PublishMaxPending != nil {
		cfg.PublishMaxPending = *raw.PublishMaxPending
		if cfg.PublishMaxPending < 1 {
			return Config{}, omb.NewInvalidRequestError("publishMaxPending must be >= 1")
		}
	}

	if raw.MaxAckPending != nil {
		cfg.MaxAckPending = *raw.MaxAckPending
		if cfg.MaxAckPending == 0 || cfg.MaxAckPending < -1 {
			return Config{}, omb.NewInvalidRequestError("maxAckPending must be > 0 or -1")
		}
	}

	return cfg, nil
}

// Driver implements omb.Driver for NATS JetStream.
type Driver struct {
	mu        sync.Mutex
	consumeMu sync.Mutex
	cfg       Config
	nc        *natsgo.Conn
	js        jetstream.JetStream
	closed    bool
}

// New creates an uninitialized NATS JetStream Driver.
func New() *Driver {
	return &Driver{}
}

// Initialize parses configuration YAML and connects to the NATS server with JetStream enabled.
func (d *Driver) Initialize(ctx context.Context, configYAML []byte) error {
	cfg, err := ParseConfig(configYAML)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	nc, err := natsgo.Connect(
		cfg.NatsHostURL,
		natsgo.MaxReconnects(-1),
		natsgo.ReconnectWait(time.Second),
		natsgo.Timeout(5*time.Second),
		natsgo.PingInterval(60*time.Second),
		natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
			logf("NATS connection error: %v", err)
		}),
		natsgo.DisconnectErrHandler(func(_ *natsgo.Conn, err error) {
			if err != nil {
				logf("NATS connection lost, reconnecting: %v", err)
			}
		}),
		natsgo.ReconnectHandler(func(*natsgo.Conn) {
			logf("NATS connection restored")
		}),
	)
	if err != nil {
		// A URL parse error quotes the whole URL, password included
		var invalid *url.Error
		if errors.As(err, &invalid) {
			return fmt.Errorf("connect to NATS at %s: invalid server URL", redactURL(cfg.NatsHostURL))
		}
		return fmt.Errorf("connect to NATS at %s: %w", redactURL(cfg.NatsHostURL), err)
	}

	js, err := jetstream.New(nc,
		jetstream.WithPublishAsyncTimeout(cfg.PublishAckTimeout),
		jetstream.WithPublishAsyncMaxPending(cfg.PublishMaxPending),
	)
	if err != nil {
		nc.Close()
		return fmt.Errorf("initialize JetStream context: %w", err)
	}

	d.mu.Lock()
	d.cfg = cfg
	d.nc = nc
	d.js = js
	d.closed = false
	d.mu.Unlock()
	return nil
}

// TopicNamePrefix returns the driver-specific prefix for generated topic names.
func (d *Driver) TopicNamePrefix() string {
	return topicPrefix
}

// ClientLibrary returns the nats.go module name and version from build info.
func (d *Driver) ClientLibrary() string {
	info, ok := debug.ReadBuildInfo()
	return clientLibraryFromBuildInfo(info, ok)
}

func clientLibraryFromBuildInfo(info *debug.BuildInfo, ok bool) string {
	if !ok || info == nil {
		return ""
	}
	for _, dep := range info.Deps {
		if dep.Path != natsGoModulePath {
			continue
		}
		version := dep.Version
		if dep.Replace != nil && dep.Replace.Version != "" {
			version = dep.Replace.Version
		}
		if version != "" && version != "(devel)" {
			return "nats.go " + version
		}
	}
	return ""
}

// Capabilities returns the optional capabilities supported by the Go NATS driver.
func (d *Driver) Capabilities() omb.Capabilities {
	return omb.Capabilities{
		Headers:             true,
		PartitionTelemetry:  false,
		SharedSubscriptions: true,
	}
}

// CreateTopic creates or updates a JetStream stream for topic.
func (d *Driver) CreateTopic(ctx context.Context, topic string, _ int) error {
	js, cfg, err := d.state()
	if err != nil {
		return err
	}
	streamCfg := jetstream.StreamConfig{
		Name:     streamName(topic),
		Subjects: []string{topic},
		Storage:  cfg.StorageType,
		Replicas: cfg.ReplicationFactor,
		MaxBytes: cfg.MaxBytes,
	}
	if _, err := js.CreateOrUpdateStream(ctx, streamCfg); err != nil {
		return fmt.Errorf("create JetStream stream %q: %w", streamCfg.Name, err)
	}
	return nil
}

// CreateProducer creates an asynchronous JetStream producer for topic.
func (d *Driver) CreateProducer(ctx context.Context, topic string) (omb.Producer, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	js, _, err := d.state()
	if err != nil {
		return nil, err
	}
	return &producer{
		js:      js,
		topic:   topic,
		closeCh: make(chan struct{}),
	}, nil
}

// CreateConsumer creates a durable JetStream pull consumer for (topic, subscription).
// Multiple consumers sharing the same (topic, subscription) share the durable consumer.
func (d *Driver) CreateConsumer(
	ctx context.Context,
	topic, subscription string,
	callback omb.ConsumerCallback,
) (omb.Consumer, error) {
	if callback == nil {
		return nil, errors.New("consumer callback must not be nil")
	}
	js, cfg, err := d.state()
	if err != nil {
		return nil, err
	}

	consumerCfg := jetstream.ConsumerConfig{
		Durable:       durableName(subscription),
		FilterSubject: topic,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       cfg.AckWait,
		MaxAckPending: cfg.MaxAckPending,
	}

	d.consumeMu.Lock()
	defer d.consumeMu.Unlock()

	jsConsumer, err := js.CreateOrUpdateConsumer(ctx, streamName(topic), consumerCfg)
	if err != nil {
		return nil, fmt.Errorf("create JetStream consumer %q on %q: %w", consumerCfg.Durable, topic, err)
	}

	c := &consumer{}
	durable, stream := consumerCfg.Durable, topic
	consumeCtx, err := jsConsumer.Consume(func(msg jetstream.Msg) {
		if c.closed.Load() {
			return
		}
		callback.MessageReceived(msg.Data(), publishTimestamp(msg))
		if !c.closed.Load() {
			_ = msg.Ack()
		}
	}, jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
		// Missed heartbeats or a deleted consumer stop deliveries; without this nothing says why
		if !c.closed.Load() {
			logf("NATS consumer %q on %q: %v", durable, stream, err)
		}
	}))
	if err != nil {
		return nil, fmt.Errorf("start JetStream consumer %q on %q: %w", consumerCfg.Durable, topic, err)
	}
	c.consumeCtx = consumeCtx
	return c, nil
}

// Close closes the underlying NATS connection.
func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	nc := d.nc
	d.nc = nil
	d.js = nil
	d.mu.Unlock()

	if nc != nil {
		nc.Close()
	}
	return nil
}

func (d *Driver) state() (jetstream.JetStream, Config, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed || d.js == nil {
		return nil, Config{}, errors.New("NATS driver is not initialized or is closed")
	}
	return d.js, d.cfg, nil
}

type producer struct {
	js      jetstream.JetStream
	topic   string
	mu      sync.Mutex
	closed  atomic.Bool
	closeCh chan struct{}
	wg      sync.WaitGroup
}

func (p *producer) SendAsync(
	ctx context.Context,
	_ *string,
	payload []byte,
	headers map[string][]byte,
	ack func(omb.SendResult, error),
) error {
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		ack(omb.SendResult{Partition: omb.UnknownPartition}, errors.New("nats producer is closed"))
		return nil
	}
	p.wg.Add(1)
	p.mu.Unlock()

	msg := &natsgo.Msg{
		Subject: p.topic,
		Header:  buildNatsHeaders(headers, time.Now().UnixMilli()),
		Data:    bytes.Clone(payload),
	}

	paf, err := p.js.PublishMsgAsync(msg, jetstream.WithStallWait(publishStallWait))
	if err != nil {
		p.wg.Done()
		ack(omb.SendResult{Partition: omb.UnknownPartition}, err)
		return nil
	}

	go func() {
		defer p.wg.Done()
		var once sync.Once
		finish := func(ackErr error) {
			once.Do(func() {
				ack(omb.SendResult{Partition: omb.UnknownPartition}, ackErr)
			})
		}
		select {
		case <-paf.Ok():
			finish(nil)
		case ackErr := <-paf.Err():
			finish(ackErr)
		case <-p.closeCh:
			finish(errors.New("nats producer closed"))
		case <-ctx.Done():
			finish(ctx.Err())
		}
	}()
	return nil
}

func (p *producer) Close() error {
	p.mu.Lock()
	if p.closed.Swap(true) {
		p.mu.Unlock()
		p.wg.Wait()
		return nil
	}
	close(p.closeCh)
	p.mu.Unlock()
	p.wg.Wait()
	return nil
}

type consumer struct {
	consumeCtx jetstream.ConsumeContext
	closed     atomic.Bool
}

func (c *consumer) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	if c.consumeCtx != nil {
		c.consumeCtx.Stop()
		timer := time.NewTimer(consumerCloseTimeout)
		defer timer.Stop()
		select {
		case <-c.consumeCtx.Closed():
		case <-timer.C:
			return errors.New("timed out waiting for NATS JetStream consumer to stop")
		}
	}
	return nil
}

func buildNatsHeaders(headers map[string][]byte, publishTimeMillis int64) natsgo.Header {
	hdr := make(natsgo.Header, len(headers)+1)
	for name, value := range headers {
		hdr.Set(name, string(value))
	}
	// Written last so a workload header cannot overwrite the publish timestamp.
	hdr.Set(publishTimestampHeader, strconv.FormatInt(publishTimeMillis, 10))
	return hdr
}

func publishTimestamp(msg jetstream.Msg) int64 {
	hdr := msg.Headers()
	if hdr == nil {
		return omb.NoPublishTimestamp
	}
	raw := hdr.Get(publishTimestampHeader)
	if raw == "" {
		return omb.NoPublishTimestamp
	}
	ts, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return omb.NoPublishTimestamp
	}
	return ts
}

func streamName(topic string) string {
	return sanitizeNatsName(topic)
}

func durableName(subscription string) string {
	return sanitizeNatsName("durable-" + subscription)
}

func sanitizeNatsName(name string) string {
	var b strings.Builder
	b.Grow(len(name))
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// logf writes a driver warning to stderr, which the supervisor keeps in its log, as the Java
// driver's ErrorListener does.
func logf(format string, args ...any) {
	_, _ = fmt.Fprintf(os.Stderr, format+"\n", args...)
}

// redactURL hides the user, password or token of each comma-separated server URL, because connect
// errors reach the HTTP response and the supervisor log. A password holding a comma, slash, "?" or
// "#" splits or bends the list, so when it does not parse cleanly the whole list is hidden instead
// of guessing where the credentials end.
func redactURL(servers string) string {
	const hidden = "<server list hidden>"
	parts := strings.Split(servers, ",")
	withUser := 0
	for i, part := range parts {
		raw := strings.TrimSpace(part)
		if !strings.Contains(raw, "://") {
			raw = "nats://" + raw
		}
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" || u.Opaque != "" || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return hidden
		}
		if u.User != nil {
			u.User = url.User("redacted")
			withUser++
		}
		parts[i] = u.String()
	}
	// A list where only some entries carry credentials may be one URL split inside its password
	if withUser != 0 && withUser != len(parts) {
		return hidden
	}
	return strings.Join(parts, ",")
}
