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
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// LaunchArgs holds parsed driver process CLI arguments (PROTO-LAUNCH-01, PROTO-LAUNCH-02).
type LaunchArgs struct {
	PortFile  string
	TokenFile string
	Tags      map[string]string
}

// ParseArgs parses --port-file, --token-file, and repeated --tag key=value flags.
// Unknown arguments are ignored (matching Java DriverProcessMain). Missing or repeated
// --port-file/--token-file returns an error (causing exit status 2 in Run).
func ParseArgs(args []string) (LaunchArgs, error) {
	var parsed LaunchArgs
	parsed.Tags = make(map[string]string)

	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--port-file":
			if i+1 >= len(args) {
				return LaunchArgs{}, errors.New("--port-file requires a value")
			}
			if parsed.PortFile != "" {
				return LaunchArgs{}, errors.New("--port-file given more than once")
			}
			parsed.PortFile = args[i+1]
			i++
		case "--token-file":
			if i+1 >= len(args) {
				return LaunchArgs{}, errors.New("--token-file requires a value")
			}
			if parsed.TokenFile != "" {
				return LaunchArgs{}, errors.New("--token-file given more than once")
			}
			parsed.TokenFile = args[i+1]
			i++
		case "--tag":
			if i+1 >= len(args) {
				return LaunchArgs{}, errors.New("--tag requires key=value")
			}
			tag := args[i+1]
			sep := strings.IndexByte(tag, '=')
			if sep <= 0 {
				return LaunchArgs{}, fmt.Errorf("tag must be key=value: %q", tag)
			}
			parsed.Tags[tag[:sep]] = tag[sep+1:]
			i++
		}
	}

	if parsed.PortFile == "" || parsed.TokenFile == "" {
		return LaunchArgs{}, errors.New("--port-file and --token-file are required")
	}
	return parsed, nil
}

// ReadAndDeleteToken reads the UTF-8 bearer token from tokenFile, trims surrounding whitespace,
// rejects empty tokens, and deletes tokenFile immediately (PROTO-LAUNCH-03).
func ReadAndDeleteToken(tokenFile string) (string, error) {
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		return "", err
	}
	delErr := os.Remove(tokenFile)
	token := strings.TrimSpace(string(raw))
	if token == "" {
		if delErr != nil {
			return "", errors.Join(errors.New("token file is empty"), delErr)
		}
		return "", errors.New("token file is empty")
	}
	if delErr != nil {
		return "", fmt.Errorf("cannot delete token file %s: %w", tokenFile, delErr)
	}
	return token, nil
}

// WritePortAtomic writes port to a sibling temporary file and atomically renames it onto
// portFile (PROTO-LAUNCH-05).
func WritePortAtomic(portFile string, port int) error {
	dir := filepath.Dir(portFile)
	tmp, err := os.CreateTemp(dir, filepath.Base(portFile)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := io.WriteString(tmp, strconv.Itoa(port)); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, portFile); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// Run executes the driver process protocol lifecycle for driver using os.Args, os.Stdin, and
// os.Stderr, exiting with status 2 on invalid flags, 1 on startup failure, and 0 on stdin EOF.
func Run(driver Driver) {
	RunFactory(func() Driver { return driver })
}

// RunFactory executes the driver process protocol lifecycle using factory per initialization.
func RunFactory(factory func() Driver) {
	code := runMain(factory, os.Args[1:], os.Stdin, os.Stderr)
	os.Exit(code)
}

func runMain(factory func() Driver, args []string, stdin io.Reader, stderr io.Writer) int {
	parsed, err := ParseArgs(args)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		_, _ = fmt.Fprintln(stderr, "Usage: <driver> --port-file <file> --token-file <file> [--tag <key>=<value>]...")
		return 2
	}

	token, err := ReadAndDeleteToken(parsed.TokenFile)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to read token file: %v\n", err)
		return 1
	}

	worker := NewWorkerWithTimeouts(factory, WorkerTimeouts{})
	srv, err := NewServer(worker, token)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to start loopback server: %v\n", err)
		_ = worker.Close()
		return 1
	}

	srvErrCh := make(chan error, 1)
	go func() {
		srvErrCh <- srv.Serve()
	}()

	if err := WritePortAtomic(parsed.PortFile, srv.Port()); err != nil {
		_, _ = fmt.Fprintf(stderr, "failed to write port file: %v\n", err)
		ctx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		_ = srv.Shutdown(ctx)
		cancel()
		return 1
	}

	// PROTO-LAUNCH-06: wait for stdin EOF, then run orderly shutdown and exit 0.
	eofCh := make(chan struct{})
	go func() {
		var buf [64]byte
		for {
			_, rerr := stdin.Read(buf[:])
			if rerr != nil {
				close(eofCh)
				return
			}
		}
	}()

	select {
	case <-eofCh:
		// Like the Java SDK: stop-all can wait far longer on a stuck broker than the supervisor waits
		watchdog := time.AfterFunc(defaultShutdownTimeout, func() {
			_, _ = fmt.Fprintf(stderr, "driver shutdown exceeded %s; forcing exit\n", defaultShutdownTimeout)
			os.Exit(1)
		})
		defer watchdog.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		_ = srv.Shutdown(ctx)
		cancel()
		return 0
	case err := <-srvErrCh:
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "server exited unexpectedly: %v\n", err)
			return 1
		}
		return 0
	}
}
