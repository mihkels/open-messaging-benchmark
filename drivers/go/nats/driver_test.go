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
	"context"
	"os"
	"runtime/debug"
	"strings"
	"testing"
	"time"
	"unicode"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"gopkg.in/yaml.v3"
)

func TestParseConfigDefaultsAndOverrides(t *testing.T) {
	cfg, err := ParseConfig([]byte("name: NATS (Go)\ndriver: nats-go\n"))
	if err != nil {
		t.Fatalf("ParseConfig defaults failed: %v", err)
	}
	if cfg.NatsHostURL != "localhost:4222" {
		t.Fatalf("unexpected default natsHostUrl: %q", cfg.NatsHostURL)
	}
	if cfg.StorageType != jetstream.FileStorage {
		t.Fatalf("unexpected default storageType: %v", cfg.StorageType)
	}
	if cfg.ReplicationFactor != 1 {
		t.Fatalf("unexpected default replicationFactor: %d", cfg.ReplicationFactor)
	}
	if cfg.MaxBytes != -1 {
		t.Fatalf("unexpected default maxBytes: %d", cfg.MaxBytes)
	}
	if cfg.AckWait != 0 || cfg.MaxAckPending != 0 {
		t.Fatalf("expected zero optional ack settings, got ackWait=%v maxAckPending=%d", cfg.AckWait, cfg.MaxAckPending)
	}
	if cfg.PublishAckTimeout != 30*time.Second || cfg.PublishMaxPending != 4000 {
		t.Fatalf("unexpected publish defaults: timeout=%v maxPending=%d", cfg.PublishAckTimeout, cfg.PublishMaxPending)
	}

	custom := `
name: NATS (Go)
driver: nats-go
driverClass: io.github.mihkels.omb.driver.nats.NatsBenchmarkDriver
natsHostUrl: nats://nats-1:4222,nats://nats-2:4222
storageType: Memory
replicationFactor: 3
maxBytes: 1048576
ackWait: 45s
maxAckPending: 256
publishAckTimeout: 2s
publishMaxPending: 20000
`
	cfg, err = ParseConfig([]byte(custom))
	if err != nil {
		t.Fatalf("ParseConfig custom failed: %v", err)
	}
	if cfg.NatsHostURL != "nats://nats-1:4222,nats://nats-2:4222" {
		t.Fatalf("unexpected natsHostUrl: %q", cfg.NatsHostURL)
	}
	if cfg.StorageType != jetstream.MemoryStorage {
		t.Fatalf("unexpected storageType: %v", cfg.StorageType)
	}
	if cfg.ReplicationFactor != 3 {
		t.Fatalf("unexpected replicationFactor: %d", cfg.ReplicationFactor)
	}
	if cfg.MaxBytes != 1048576 {
		t.Fatalf("unexpected maxBytes: %d", cfg.MaxBytes)
	}
	if cfg.AckWait != 45*time.Second {
		t.Fatalf("unexpected ackWait: %v", cfg.AckWait)
	}
	if cfg.MaxAckPending != 256 {
		t.Fatalf("unexpected maxAckPending: %d", cfg.MaxAckPending)
	}
	if cfg.PublishAckTimeout != 2*time.Second || cfg.PublishMaxPending != 20000 {
		t.Fatalf("unexpected publish settings: timeout=%v maxPending=%d", cfg.PublishAckTimeout, cfg.PublishMaxPending)
	}
	for _, bad := range []string{"publishAckTimeout: 0s\n", "publishAckTimeout: soon\n", "publishMaxPending: 0\n"} {
		if _, err := ParseConfig([]byte(bad)); err == nil {
			t.Fatalf("ParseConfig(%q) accepted an invalid value", bad)
		}
	}
}

func TestParseConfigRejectsInvalidYAML(t *testing.T) {
	invalidConfigs := []string{
		":\n\t[invalid",
		"natsHostUrl: \"   \"\n",
		"storageType: disk\n",
		"replicationFactor: 0\n",
		"replicationFactor: -1\n",
		"maxBytes: -2\n",
		"ackWait: \"\"\n",
		"ackWait: notaduration\n",
		"ackWait: 0s\n",
		"ackWait: -5s\n",
		"maxAckPending: 0\n",
		"maxAckPending: -2\n",
	}
	for _, raw := range invalidConfigs {
		if _, err := ParseConfig([]byte(raw)); err == nil {
			t.Fatalf("expected error for invalid config %q", raw)
		}
	}
}

func TestInitializeRejectsInvalidConfigAndUnreachableBroker(t *testing.T) {
	d := New()
	if err := d.Initialize(context.Background(), []byte("storageType: invalid\n")); err == nil {
		t.Fatal("expected Initialize to reject invalid storageType")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Initialize(ctx, []byte("name: NATS (Go)\ndriver: nats-go\n")); err == nil {
		t.Fatal("expected Initialize to fail on cancelled context")
	}
}

func TestDriverMetadataAndCapabilities(t *testing.T) {
	d := New()
	if got := d.TopicNamePrefix(); got != "Nats-benchmark" {
		t.Fatalf("unexpected TopicNamePrefix: %q", got)
	}
	caps := d.Capabilities()
	if !caps.Headers || !caps.SharedSubscriptions || caps.PartitionTelemetry {
		t.Fatalf("unexpected Capabilities: %+v", caps)
	}

	lib := d.ClientLibrary()
	if !strings.HasPrefix(lib, "nats.go ") {
		t.Fatalf("expected ClientLibrary to start with \"nats.go \", got %q", lib)
	}
	hasDigit := false
	for _, r := range lib[len("nats.go "):] {
		if unicode.IsDigit(r) {
			hasDigit = true
			break
		}
	}
	if !hasDigit {
		t.Fatalf("expected ClientLibrary version to contain digits, got %q", lib)
	}

	replaced := clientLibraryFromBuildInfo(&debug.BuildInfo{
		Deps: []*debug.Module{
			{
				Path:    natsGoModulePath,
				Version: "v1.0.0",
				Replace: &debug.Module{Path: natsGoModulePath, Version: "v1.56.0"},
			},
		},
	}, true)
	if replaced != "nats.go v1.56.0" {
		t.Fatalf("unexpected replaced ClientLibrary: %q", replaced)
	}
	if empty := clientLibraryFromBuildInfo(nil, false); empty != "" {
		t.Fatalf("expected empty string when build info unavailable, got %q", empty)
	}
}

func TestHeaderMappingAndPublishTimestamp(t *testing.T) {
	headers := map[string][]byte{
		"omb_h0": []byte("alpha"),
		"omb-ts": []byte("12345"),
	}
	hdr := buildNatsHeaders(headers, 9876543210)
	if got := hdr.Get("omb_h0"); got != "alpha" {
		t.Fatalf("expected omb_h0=alpha, got %q", got)
	}
	if got := hdr.Get(publishTimestampHeader); got != "9876543210" {
		t.Fatalf("expected producer timestamp to overwrite caller header, got %q", got)
	}

	if got := publishTimestamp(fakeMsg{headers: hdr}); got != 9876543210 {
		t.Fatalf("unexpected publishTimestamp: %d", got)
	}
	if got := publishTimestamp(fakeMsg{}); got != 9223372036854775 { // math.MaxInt64 / 1000
		t.Fatalf("unexpected NoPublishTimestamp sentinel: %d", got)
	}
	if got := publishTimestamp(fakeMsg{headers: natsgo.Header{publishTimestampHeader: {"not-a-number"}}}); got != 9223372036854775 {
		t.Fatalf("expected NoPublishTimestamp for malformed header, got %d", got)
	}
}

func TestStreamAndDurableNaming(t *testing.T) {
	if got := streamName("Nats-benchmark-0000000-abc123_"); got != "Nats-benchmark-0000000-abc123_" {
		t.Fatalf("unexpected streamName: %q", got)
	}
	if got := streamName("topic.with/chars"); got != "topic_with_chars" {
		t.Fatalf("unexpected sanitized streamName: %q", got)
	}
	if got := durableName("conf-sub-123"); got != "durable-conf-sub-123" {
		t.Fatalf("unexpected durableName: %q", got)
	}
	if got := durableName("sub.with spaces"); got != "durable-sub_with_spaces" {
		t.Fatalf("unexpected sanitized durableName: %q", got)
	}
}

func TestBundleDescriptorAndConfigFile(t *testing.T) {
	raw, err := os.ReadFile("plugin.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var desc struct {
		DescriptorVersion int      `yaml:"descriptorVersion"`
		ID                string   `yaml:"id"`
		Version           string   `yaml:"version"`
		ProtocolVersion   int      `yaml:"protocolVersion"`
		Command           []string `yaml:"command"`
	}
	if err := yaml.Unmarshal(raw, &desc); err != nil {
		t.Fatal(err)
	}
	if desc.DescriptorVersion != 2 || desc.ID != "nats-go" || desc.Version != "0.6.0" || desc.ProtocolVersion != 1 {
		t.Fatalf("unexpected plugin.yaml: %+v", desc)
	}
	if len(desc.Command) != 1 || desc.Command[0] != "bin/run.sh" {
		t.Fatalf("unexpected command in plugin.yaml: %v", desc.Command)
	}
	info, err := os.Stat(desc.Command[0])
	if err != nil {
		t.Fatalf("stat %s: %v", desc.Command[0], err)
	}
	if info.Mode()&0o111 == 0 {
		t.Fatalf("%s must be executable", desc.Command[0])
	}

	cfgBytes, err := os.ReadFile("configuration/nats-go.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := ParseConfig(cfgBytes)
	if err != nil {
		t.Fatalf("configuration/nats-go.yaml invalid: %v", err)
	}
	if cfg.NatsHostURL != "localhost:4222" || cfg.StorageType != jetstream.FileStorage || cfg.ReplicationFactor != 1 {
		t.Fatalf("unexpected configuration/nats-go.yaml values: %+v", cfg)
	}
}

type fakeMsg struct {
	headers natsgo.Header
}

func (f fakeMsg) Metadata() (*jetstream.MsgMetadata, error) { return nil, nil }
func (f fakeMsg) Data() []byte                              { return nil }
func (f fakeMsg) Headers() natsgo.Header                    { return f.headers }
func (f fakeMsg) Subject() string                           { return "" }
func (f fakeMsg) Reply() string                             { return "" }
func (f fakeMsg) Ack() error                                { return nil }
func (f fakeMsg) DoubleAck(context.Context) error           { return nil }
func (f fakeMsg) Nak() error                                { return nil }
func (f fakeMsg) NakWithDelay(time.Duration) error          { return nil }
func (f fakeMsg) InProgress() error                         { return nil }
func (f fakeMsg) Term() error                               { return nil }
func (f fakeMsg) TermWithReason(string) error               { return nil }

func TestConnectErrorsHideCredentials(t *testing.T) {
	for in, want := range map[string]string{
		"host-c:4222,nats://host-d:4222":                          "host-c:4222,nats://host-d:4222",
		"nats://user:secret@host-a:4222, tls://token@host-b:4222": "<server list hidden>",
		// A comma, "@", slash or question mark inside the password must not leave a piece of it behind
		"nats://user:sec,ret@127.0.0.1:1":              "<server list hidden>",
		"nats://user:pass@SECRETPART,rest@127.0.0.1:1": "<server list hidden>",
		"nats://user:12/ret@127.0.0.1:1":               "<server list hidden>",
		"nats://user:se?cret@127.0.0.1:1":              "<server list hidden>",
		"nats://user:secret@127.0.0.1:bad":             "<server list hidden>",
	} {
		if got := redactURL(in); got != want {
			t.Errorf("redactURL(%q) = %q, want %q", in, got, want)
		}
	}

	for _, hostURL := range []string{"nats://user:secret@127.0.0.1:1", "nats://user:secret@127.0.0.1:bad"} {
		err := New().Initialize(context.Background(), []byte("natsHostUrl: "+hostURL+"\n"))
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("Initialize(%s) error = %v, want a connect error without the password", hostURL, err)
		}
		t.Log(err)
	}
}
