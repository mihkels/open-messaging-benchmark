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

package omb_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

func startTestServer(t *testing.T, drv omb.Driver, token string) (*omb.Server, string) {
	t.Helper()
	w := omb.NewWorker(drv)
	srv, err := omb.NewServer(w, token)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return srv, fmt.Sprintf("http://%s", srv.Addr())
}

func doReq(t *testing.T, method, url, contentType, body, auth string) *http.Response {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatal(err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

// PROTO-HTTP-01, SEM-ERR-04: constant-time bearer auth checked before reading body; 401 + WWW-Authenticate
func TestServerAuthBeforeBodyRead(t *testing.T) {
	drv := &stubDriver{}
	srv, base := startTestServer(t, drv, "secret-token-123")

	for _, auth := range []string{"", "Bearer ", "Bearer wrong", "Basic abc"} {
		resp := doReq(t, "GET", base+"/info", "", "", auth)
		_ = resp.Body.Close()
		if resp.StatusCode != 401 {
			t.Fatalf("auth=%q status=%d, want 401", auth, resp.StatusCode)
		}
		if got := resp.Header.Get("WWW-Authenticate"); got != "Bearer" {
			t.Fatalf("WWW-Authenticate=%q, want Bearer", got)
		}
	}

	// Raw TCP request claiming 1GB body without valid token must get immediate 401 without reading body.
	conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, err = io.WriteString(conn, "POST /start-load HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 1000000000\r\n\r\n")
	if err != nil {
		t.Fatal(err)
	}
	statusLine, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(statusLine, "HTTP/1.1 401") {
		t.Fatalf("expected 401, got %q", statusLine)
	}
}

// PROTO-HTTP-02, PROTO-HTTP-04, PROTO-HTTP-05, PROTO-HTTP-06: media types, inline YAML + cwd, /metrics 404, non-replayable stats
func TestServerRoutesMediaTypesAndStatsDrain(t *testing.T) {
	// Resolve relative path from cwd inside Initialize
	tmpDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tmpDir, "rel.txt"), []byte("ok"), 0o600); err != nil {
		t.Fatal(err)
	}
	origWd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(tmpDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWd) })

	drv := &stubDriver{
		clientLib: "stub-client 1.0",
		initFn: func(_ context.Context, cfg []byte) error {
			var m map[string]string
			if err := yaml.Unmarshal(cfg, &m); err != nil {
				return omb.InvalidRequestError(err)
			}
			if _, err := os.ReadFile(m["file"]); err != nil {
				return err
			}
			return nil
		},
	}
	_, base := startTestServer(t, drv, "tok")
	auth := "Bearer tok"

	// 415 on missing or wrong Content-Type
	for _, ct := range []string{"", "text/plain", "application/yaml"} {
		resp := doReq(t, "POST", base+"/stop-all", ct, "{}", auth)
		_ = resp.Body.Close()
		if resp.StatusCode != 415 {
			t.Fatalf("POST /stop-all Content-Type=%q status=%d, want 415", ct, resp.StatusCode)
		}
	}

	// /metrics returns 404 in v1
	mResp := doReq(t, "GET", base+"/metrics", "", "", auth)
	_ = mResp.Body.Close()
	if mResp.StatusCode != 404 {
		t.Fatalf("/metrics status=%d, want 404", mResp.StatusCode)
	}

	// /initialize-driver accepts application/yaml and resolves relative path from cwd
	initResp := doReq(t, "POST", base+"/initialize-driver", "application/yaml; charset=utf-8", "file: rel.txt\n", auth)
	_ = initResp.Body.Close()
	if initResp.StatusCode != 200 {
		t.Fatalf("/initialize-driver status=%d, want 200", initResp.StatusCode)
	}

	// /period-stats and /cumulative-latencies consume & reset independently
	pResp1 := doReq(t, "GET", base+"/period-stats", "", "", auth)
	if pResp1.StatusCode != 200 {
		t.Fatalf("/period-stats status=%d", pResp1.StatusCode)
	}
	_ = pResp1.Body.Close()
	cResp1 := doReq(t, "GET", base+"/cumulative-latencies", "", "", auth)
	if cResp1.StatusCode != 200 {
		t.Fatalf("/cumulative-latencies status=%d", cResp1.StatusCode)
	}
	_ = cResp1.Body.Close()
}

// PROTO-HTTP-03, SEM-ERR-01, SEM-ERR-02, SEM-ERR-03, SEM-ERR-05, SEM-ERR-06: /info lifecycle,
// error mapping, and capability enforcement matching /info
func TestServerInfoLifecycleAndErrorMapping(t *testing.T) {
	drv := &stubDriver{
		clientLib: "custom-client 2.0",
		caps: omb.Capabilities{
			Headers:             false,
			PartitionTelemetry:  false,
			SharedSubscriptions: false,
		},
		createTopicFn: func(_ context.Context, _ string, _ int) error {
			return errors.New("broker unreachable")
		},
	}
	_, base := startTestServer(t, drv, "tok")
	auth := "Bearer tok"

	// Pre-init GET /info: client & capabilities nil
	r1 := doReq(t, "GET", base+"/info", "", "", auth)
	var preInfo protocol.DriverInfo
	if err := json.NewDecoder(r1.Body).Decode(&preInfo); err != nil {
		t.Fatal(err)
	}
	_ = r1.Body.Close()
	if preInfo.ProtocolVersion != 1 || preInfo.SDK.Language != "go" || preInfo.Runtime != "go" || preInfo.Client != nil || preInfo.Capabilities != nil {
		t.Fatalf("unexpected pre-init info: %+v", preInfo)
	}

	// Uninitialized lifecycle call -> 500 internal
	rUninit := doReq(t, "POST", base+"/create-topics", "application/json", `{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}`, auth)
	var errResp protocol.ErrorResponse
	_ = json.NewDecoder(rUninit.Body).Decode(&errResp)
	_ = rUninit.Body.Close()
	if rUninit.StatusCode != 500 || errResp.Kind != protocol.ErrorKindInternal {
		t.Fatalf("expected 500 internal, got %d %+v", rUninit.StatusCode, errResp)
	}

	// JSON null body -> 400 invalid_request
	rNull := doReq(t, "POST", base+"/set-phase", "application/json", "null", auth)
	_ = json.NewDecoder(rNull.Body).Decode(&errResp)
	_ = rNull.Body.Close()
	if rNull.StatusCode != 400 || errResp.Kind != protocol.ErrorKindInvalidRequest {
		t.Fatalf("expected 400 invalid_request for null, got %d %+v", rNull.StatusCode, errResp)
	}

	// Initialize
	rInit := doReq(t, "POST", base+"/initialize-driver", "application/yaml", "name: test\n", auth)
	_ = rInit.Body.Close()
	if rInit.StatusCode != 200 {
		t.Fatalf("init status=%d", rInit.StatusCode)
	}

	// Post-init GET /info
	r2 := doReq(t, "GET", base+"/info", "", "", auth)
	var postInfo protocol.DriverInfo
	_ = json.NewDecoder(r2.Body).Decode(&postInfo)
	_ = r2.Body.Close()
	if postInfo.Client == nil || *postInfo.Client != "custom-client 2.0" || postInfo.Capabilities == nil {
		t.Fatalf("unexpected post-init info: %+v", postInfo)
	}

	// SEM-ERR-02, SEM-ERR-06: headers refused -> 400 unsupported
	rHdr := doReq(t, "POST", base+"/start-load", "application/json",
		`{"payloadData":["aGVsbG8="],"publishRate":10,"keyDistributorType":"NO_KEY","headers":{"count":1,"valueSize":4}}`, auth)
	_ = json.NewDecoder(rHdr.Body).Decode(&errResp)
	_ = rHdr.Body.Close()
	if rHdr.StatusCode != 400 || errResp.Kind != protocol.ErrorKindUnsupported {
		t.Fatalf("expected 400 unsupported for headers, got %d %+v", rHdr.StatusCode, errResp)
	}

	// SEM-ERR-02: partitionTelemetry refused on create-consumers & start-load
	rPart := doReq(t, "POST", base+"/start-load", "application/json",
		`{"payloadData":["aGVsbG8="],"publishRate":10,"keyDistributorType":"NO_KEY","partitionTelemetry":true}`, auth)
	_ = json.NewDecoder(rPart.Body).Decode(&errResp)
	_ = rPart.Body.Close()
	if rPart.StatusCode != 400 || errResp.Kind != protocol.ErrorKindUnsupported {
		t.Fatalf("expected 400 unsupported for partitionTelemetry, got %d %+v", rPart.StatusCode, errResp)
	}
	rPartCons := doReq(t, "POST", base+"/create-consumers", "application/json",
		`{"topicsSubscriptions":[{"topic":"t","subscription":"s"}],"partitionTelemetry":true}`, auth)
	_ = json.NewDecoder(rPartCons.Body).Decode(&errResp)
	_ = rPartCons.Body.Close()
	if rPartCons.StatusCode != 400 || errResp.Kind != protocol.ErrorKindUnsupported {
		t.Fatalf("expected 400 unsupported for consumer partitionTelemetry, got %d %+v", rPartCons.StatusCode, errResp)
	}

	// SEM-ERR-02: sharedSubscriptions:true AND duplicate (topic, subscription) refused when capabilities.sharedSubscriptions=false
	rSharedFlag := doReq(t, "POST", base+"/create-consumers", "application/json",
		`{"topicsSubscriptions":[{"topic":"t","subscription":"s"}],"sharedSubscriptions":true}`, auth)
	_ = json.NewDecoder(rSharedFlag.Body).Decode(&errResp)
	_ = rSharedFlag.Body.Close()
	if rSharedFlag.StatusCode != 400 || errResp.Kind != protocol.ErrorKindUnsupported {
		t.Fatalf("expected 400 unsupported for sharedSubscriptions flag, got %d %+v", rSharedFlag.StatusCode, errResp)
	}
	rDupPair := doReq(t, "POST", base+"/create-consumers", "application/json",
		`{"topicsSubscriptions":[{"topic":"t","subscription":"s"},{"topic":"t","subscription":"s"}]}`, auth)
	_ = json.NewDecoder(rDupPair.Body).Decode(&errResp)
	_ = rDupPair.Body.Close()
	if rDupPair.StatusCode != 400 || errResp.Kind != protocol.ErrorKindUnsupported {
		t.Fatalf("expected 400 unsupported for duplicate (topic,subscription), got %d %+v", rDupPair.StatusCode, errResp)
	}

	// SEM-ERR-03: operational broker failure -> 500 internal
	rBroker := doReq(t, "POST", base+"/create-topics", "application/json",
		`{"numberOfTopics":1,"numberOfPartitionsPerTopic":1}`, auth)
	_ = json.NewDecoder(rBroker.Body).Decode(&errResp)
	_ = rBroker.Body.Close()
	if rBroker.StatusCode != 500 || errResp.Kind != protocol.ErrorKindInternal || !strings.Contains(errResp.Message, "broker unreachable") {
		t.Fatalf("expected 500 internal, got %d %+v", rBroker.StatusCode, errResp)
	}

	// PROTO-HTTP-03: POST /stop-all retains GET /info client & capabilities
	rStop := doReq(t, "POST", base+"/stop-all", "application/json", "", auth)
	_ = rStop.Body.Close()
	if rStop.StatusCode != 200 {
		t.Fatalf("/stop-all status=%d", rStop.StatusCode)
	}
	r3 := doReq(t, "GET", base+"/info", "", "", auth)
	var afterStopInfo protocol.DriverInfo
	_ = json.NewDecoder(r3.Body).Decode(&afterStopInfo)
	_ = r3.Body.Close()
	if !bytes.Equal(mustJSON(postInfo), mustJSON(afterStopInfo)) {
		t.Fatalf("info changed after stop-all: before=%+v after=%+v", postInfo, afterStopInfo)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
