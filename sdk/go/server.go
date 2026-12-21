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
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

const (
	contentTypeJSON = "application/json"
	contentTypeYAML = "application/yaml"
	contentTypeText = "text/plain; charset=utf-8"

	// Payload templates travel base64-encoded in /start-load; the same limit as the other SDKs
	maxRequestBodyBytes = 256 << 20
)

// Server serves the driver process HTTP/1.1 loopback protocol (PROTO-HTTP-*).
type Server struct {
	worker   *Worker
	token    string
	listener net.Listener
	httpSrv  *http.Server
	closeMu  sync.Mutex
	closed   bool
}

// NewServer creates and binds an HTTP/1.1 loopback server on 127.0.0.1:0 (PROTO-LAUNCH-04).
func NewServer(worker *Worker, token string) (*Server, error) {
	return NewServerOn(worker, token, "127.0.0.1:0")
}

// NewServerOn creates and binds an HTTP/1.1 server on addr.
func NewServerOn(worker *Worker, token string, addr string) (*Server, error) {
	if worker == nil {
		return nil, errors.New("worker must not be nil")
	}
	if strings.TrimSpace(token) == "" {
		return nil, errors.New("bearer token must not be empty")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{
		worker:   worker,
		token:    token,
		listener: ln,
	}
	s.httpSrv = &http.Server{
		Handler: s.handler(),
	}
	return s, nil
}

// Port returns the bound TCP port.
func (s *Server) Port() int {
	return s.listener.Addr().(*net.TCPAddr).Port
}

// Addr returns the bound listener address (e.g. 127.0.0.1:<port>).
func (s *Server) Addr() string {
	return s.listener.Addr().String()
}

// Serve accepts connections until Shutdown/Close is called.
func (s *Server) Serve() error {
	err := s.httpSrv.Serve(s.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully stops the HTTP server and closes the worker.
func (s *Server) Shutdown(ctx context.Context) error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	s.closeMu.Unlock()

	srvErr := s.httpSrv.Shutdown(ctx)
	workerErr := s.worker.Close()
	return errors.Join(srvErr, workerErr)
}

func (s *Server) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// PROTO-HTTP-01 / SEM-ERR-04: constant-time bearer token check before reading body.
		if !s.authorized(r.Header.Get("Authorization")) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeText(w, http.StatusUnauthorized, "Missing or invalid bearer token")
			return
		}
		if _, hasOrigin := r.Header["Origin"]; hasOrigin {
			writeText(w, http.StatusForbidden, "Requests with an Origin header are not accepted")
			return
		}

		// PROTO-HTTP-02 / SEM-ERR-04: Content-Type enforcement on POST.
		if r.Method == http.MethodPost {
			mt := mediaType(r.Header.Get("Content-Type"))
			if r.URL.Path == "/initialize-driver" {
				if mt != contentTypeYAML && mt != contentTypeJSON {
					writeText(w, http.StatusUnsupportedMediaType, "POST /initialize-driver requires Content-Type application/yaml or application/json")
					return
				}
			} else if mt != contentTypeJSON {
				writeText(w, http.StatusUnsupportedMediaType, "POST requests must use Content-Type application/json")
				return
			}
		}

		s.route(w, r)
	})
}

func (s *Server) route(w http.ResponseWriter, r *http.Request) {
	switch r.Method + " " + r.URL.Path {
	case "GET /info":
		writeJSON(w, http.StatusOK, s.worker.Info())
	case "GET /metrics":
		// PROTO-HTTP-05: optional in v1; 404 is tolerated by the supervisor.
		w.WriteHeader(http.StatusNotFound)
	case "GET /period-stats":
		stats, err := s.worker.PeriodStats()
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, stats)
	case "GET /cumulative-latencies":
		lat, err := s.worker.CumulativeLatencies()
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, lat)
	case "GET /counters-stats":
		counters, err := s.worker.CountersStats()
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, counters)
	case "POST /initialize-driver":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if err := s.worker.InitializeDriver(r.Context(), body); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /set-phase":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var phase protocol.RunPhase
		if err := protocol.DecodeStrictJSON(body, &phase); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if err := s.worker.SetPhase(phase); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /create-topics":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var req protocol.TopicsInfo
		if err := protocol.DecodeStrictJSON(body, &req); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		topics, err := s.worker.CreateTopics(r.Context(), req)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, topics)
	case "POST /create-producers":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var topics []string
		if err := protocol.DecodeStrictJSON(body, &topics); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if err := s.worker.CreateProducers(r.Context(), topics); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /probe-producers":
		if err := s.worker.ProbeProducers(r.Context()); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /create-consumers":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var assignment protocol.ConsumerAssignment
		if err := protocol.DecodeStrictJSON(body, &assignment); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if err := s.worker.CreateConsumers(r.Context(), assignment); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /pause-consumers":
		if err := s.worker.PauseConsumers(); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /resume-consumers":
		if err := s.worker.ResumeConsumers(); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /start-load":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var assignment protocol.ProducerWorkAssignment
		if err := protocol.DecodeStrictJSON(body, &assignment); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if err := s.worker.StartLoad(assignment); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /adjust-publish-rate":
		body, err := readBody(r)
		if err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		var rate float64
		if err := protocol.DecodeStrictJSON(body, &rate); err != nil {
			writeError(w, InvalidRequestError(err))
			return
		}
		if math.IsNaN(rate) || math.IsInf(rate, 0) {
			writeError(w, NewInvalidRequestError("publishRate must be finite"))
			return
		}
		if err := s.worker.AdjustPublishRate(rate); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /stop-all":
		if err := s.worker.StopAll(); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	case "POST /reset-stats":
		if err := s.worker.ResetStats(); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *Server) authorized(header string) bool {
	const prefix = "Bearer "
	if len(header) <= len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return false
	}
	presented := header[len(prefix):]
	return subtle.ConstantTimeCompare([]byte(presented), []byte(s.token)) == 1
}

func mediaType(contentType string) string {
	if idx := strings.IndexByte(contentType, ';'); idx >= 0 {
		contentType = contentType[:idx]
	}
	return strings.ToLower(strings.TrimSpace(contentType))
}

func readBody(r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxRequestBodyBytes {
		return nil, errors.New("request body exceeds maximum size")
	}
	return body, nil
}

func writeText(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", contentTypeText)
	w.WriteHeader(status)
	_, _ = io.WriteString(w, msg)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_, _ = w.Write(bytes.TrimRight(buf.Bytes(), "\n"))
}

func writeError(w http.ResponseWriter, err error) {
	kind := protocol.ErrorKindInternal
	status := http.StatusInternalServerError
	var ke *kindedError
	if errors.As(err, &ke) {
		switch ke.kind {
		case string(protocol.ErrorKindInvalidRequest):
			kind = protocol.ErrorKindInvalidRequest
			status = http.StatusBadRequest
		case string(protocol.ErrorKindUnsupported):
			kind = protocol.ErrorKindUnsupported
			status = http.StatusBadRequest
		}
	}
	msg := strings.TrimSpace(err.Error())
	if msg == "" {
		switch kind {
		case protocol.ErrorKindInvalidRequest:
			msg = "Invalid request"
		case protocol.ErrorKindUnsupported:
			msg = "Unsupported capability"
		default:
			msg = "Internal server error"
		}
	}
	resp := protocol.ErrorResponse{
		Kind:    kind,
		Message: msg,
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(resp)
	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(status)
	_, _ = w.Write(bytes.TrimRight(buf.Bytes(), "\n"))
}
