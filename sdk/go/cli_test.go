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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	omb "github.com/mihkels/open-messaging-benchmark/sdk/go"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/repofile"
)

// PROTO-LAUNCH-01, PROTO-LAUNCH-02: missing/repeated --port-file/--token-file fails with exit 2; --tag key=value accepted repeatedly
func TestCLIArgsParsingAndExitCode2(t *testing.T) {
	parsed, err := omb.ParseArgs([]string{
		"--port-file", "/tmp/p",
		"--token-file", "/tmp/t",
		"--tag", "run_id=r1",
		"--tag", "workload=w1",
	})
	if err != nil {
		t.Fatalf("ParseArgs failed: %v", err)
	}
	if parsed.PortFile != "/tmp/p" || parsed.TokenFile != "/tmp/t" || parsed.Tags["run_id"] != "r1" || parsed.Tags["workload"] != "w1" {
		t.Fatalf("unexpected parsed args: %+v", parsed)
	}

	invalidCases := [][]string{
		{},
		{"--port-file", "/tmp/p"},
		{"--token-file", "/tmp/t"},
		{"--port-file", "/tmp/p", "--port-file", "/tmp/p2", "--token-file", "/tmp/t"},
		{"--port-file", "/tmp/p", "--token-file", "/tmp/t", "--token-file", "/tmp/t2"},
		{"--port-file", "/tmp/p", "--token-file", "/tmp/t", "--tag", "noequals"},
	}
	for i, args := range invalidCases {
		if _, err := omb.ParseArgs(args); err == nil {
			t.Fatalf("case %d (%v) expected ParseArgs error", i, args)
		}
	}
}

// PROTO-LAUNCH-03: reads UTF-8 token, trims whitespace, rejects blank, deletes --token-file immediately
func TestReadAndDeleteToken(t *testing.T) {
	dir := t.TempDir()
	tokPath := filepath.Join(dir, "token")
	if err := os.WriteFile(tokPath, []byte("  my-secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	tok, err := omb.ReadAndDeleteToken(tokPath)
	if err != nil {
		t.Fatalf("ReadAndDeleteToken: %v", err)
	}
	if tok != "my-secret-token" {
		t.Fatalf("tok=%q, want my-secret-token", tok)
	}
	if _, err := os.Stat(tokPath); !os.IsNotExist(err) {
		t.Fatalf("expected token file to be deleted, stat err=%v", err)
	}

	blankPath := filepath.Join(dir, "blank")
	if err := os.WriteFile(blankPath, []byte(" \n\t "), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := omb.ReadAndDeleteToken(blankPath); err == nil {
		t.Fatal("expected blank token file to fail")
	}
	if _, err := os.Stat(blankPath); !os.IsNotExist(err) {
		t.Fatalf("expected blank token file to be deleted, stat err=%v", err)
	}
}

// PROTO-LAUNCH-01, PROTO-LAUNCH-02, PROTO-LAUNCH-03, PROTO-LAUNCH-04, PROTO-LAUNCH-05, PROTO-LAUNCH-06:
// spawns descriptor v2 bundle loopback/bin/run.sh as a real child process and verifies handshake,
// exit 2 on bad flags, loopback bind, atomic port file, token deletion, /info, and exit 0 on stdin EOF
func TestLoopbackBundleSubprocessHandshakeAndStdinEOF(t *testing.T) {
	// Module downloads drop the executable bit of bin/run.sh, so this runs only in the checkout.
	repofile.Find(t, filepath.Join("sdk", "go", "loopback", "bin", "run.sh"))
	bundleDir, err := filepath.Abs("loopback")
	if err != nil {
		t.Fatal(err)
	}
	runSh := filepath.Join(bundleDir, "bin", "run.sh")

	// Build binary once in bundleDir? No, let run.sh build to cache or run directly.
	// 1. Missing flags -> exit status 2 (PROTO-LAUNCH-01)
	badCmd := exec.Command(runSh, "--port-file", filepath.Join(t.TempDir(), "port"))
	badCmd.Dir = bundleDir
	err = badCmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("expected exit code 2 for missing --token-file, got err=%v", err)
	}

	// 2. Full launch handshake with --tag and stdin EOF shutdown
	workDir := t.TempDir()
	portFile := filepath.Join(workDir, "port")
	tokenFile := filepath.Join(workDir, "token")
	const secret = "dGVzdC10b2tlbi0zMi1ieXRlcy1iYXNlNjR1cmw"
	if err := os.WriteFile(tokenFile, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(runSh,
		"--port-file", portFile,
		"--token-file", tokenFile,
		"--tag", "run_id=test-run",
		"--tag", "driver=loopback",
	)
	cmd.Dir = bundleDir
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start run.sh: %v", err)
	}
	t.Cleanup(func() {
		_ = stdinPipe.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	})

	// Poll port file
	var port int
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		raw, readErr := os.ReadFile(portFile)
		if readErr == nil && len(raw) > 0 && len(raw) <= 16 {
			p, perr := strconv.Atoi(strings.TrimSpace(string(raw)))
			if perr == nil && p >= 1 && p <= 65535 {
				port = p
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	if port == 0 {
		t.Fatalf("port file never populated (stderr=%s)", stderr.String())
	}

	// Token file must be deleted
	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("token file still exists after startup: %v", err)
	}

	// Query GET /info on 127.0.0.1:<port>
	req, _ := http.NewRequest("GET", fmt.Sprintf("http://127.0.0.1:%d/info", port), nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /info failed: %v", err)
	}
	var info protocol.DriverInfo
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if info.ProtocolVersion != 1 || info.SDK.Language != "go" || info.Runtime != "go" {
		t.Fatalf("unexpected GET /info: %+v", info)
	}

	// Close stdin -> orderly exit 0 (PROTO-LAUNCH-06)
	if err := stdinPipe.Close(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	select {
	case waitErr := <-waitCh:
		if waitErr != nil {
			t.Fatalf("expected clean exit 0 on stdin EOF, got %v (stderr=%s)", waitErr, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("process did not exit within 5s after stdin EOF (stderr=%s)", stderr.String())
	}
}

// PROTO-LAUNCH-05: a rename replaces the file a reader may hold with a new one, while a direct
// write rewrites the same file in place, where a reader can see it partial.
func TestWritePortAtomicRenamesATempFileOntoThePortFile(t *testing.T) {
	dir := t.TempDir()
	portFile := filepath.Join(dir, "port")
	if err := omb.WritePortAtomic(portFile, 8080); err != nil {
		t.Fatal(err)
	}
	assertPortFile(t, portFile, "8080")
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "port" {
		t.Fatalf("expected only the port file, got %v (%v)", entries, err)
	}

	before := statFile(t, portFile)
	if err := omb.WritePortAtomic(portFile, 9090); err != nil {
		t.Fatal(err)
	}
	assertPortFile(t, portFile, "9090")
	if os.SameFile(before, statFile(t, portFile)) {
		t.Fatal("port file was rewritten in place instead of replaced by a rename")
	}

	// Negative case: an in-place write keeps the file identity this test rejects
	direct := statFile(t, portFile)
	if err := os.WriteFile(portFile, []byte("7070"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(direct, statFile(t, portFile)) {
		t.Fatal("expected a direct write to keep the file identity")
	}
}

func assertPortFile(t *testing.T, portFile, want string) {
	t.Helper()
	got, err := os.ReadFile(portFile)
	if err != nil || string(got) != want {
		t.Fatalf("port file = %q (%v), want %q", got, err, want)
	}
}

func statFile(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}
