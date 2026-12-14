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

package semantics

import (
	"crypto/rand"
	"fmt"
	mrand "math/rand/v2"
	"strconv"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

const (
	// HeaderPoolSize is the pre-generated header map pool size (SEM-MSG-04).
	HeaderPoolSize = 64
	// HeaderAlphabet is the ASCII alphanumeric alphabet for generated header values.
	HeaderAlphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
)

// ValidateHeaders checks MessageHeaders bounds per SEM-MSG-04.
func ValidateHeaders(cfg protocol.MessageHeaders) error {
	if cfg.Count < 1 {
		return fmt.Errorf("headers.count must be >= 1, got %d", cfg.Count)
	}
	if cfg.ValueSize < 0 {
		return fmt.Errorf("headers.valueSize must be >= 0, got %d", cfg.ValueSize)
	}
	return nil
}

// BuildHeaderPool generates 64 immutable header maps with keys "omb_h0".."omb_h{count-1}"
// and random ASCII alphanumeric values of length valueSize (SEM-MSG-04).
func BuildHeaderPool(cfg protocol.MessageHeaders) ([]map[string][]byte, error) {
	if err := ValidateHeaders(cfg); err != nil {
		return nil, err
	}
	keys := make([]string, cfg.Count)
	for i := range cfg.Count {
		keys[i] = "omb_h" + strconv.Itoa(i)
	}

	pool := make([]map[string][]byte, HeaderPoolSize)
	randBuf := make([]byte, cfg.ValueSize)
	for i := range HeaderPoolSize {
		m := make(map[string][]byte, cfg.Count)
		for _, k := range keys {
			val := make([]byte, cfg.ValueSize)
			if cfg.ValueSize > 0 {
				if _, err := rand.Read(randBuf); err != nil {
					for j := range randBuf {
						randBuf[j] = byte(mrand.Uint32())
					}
				}
				for j, b := range randBuf {
					val[j] = HeaderAlphabet[int(b)%len(HeaderAlphabet)]
				}
			}
			m[k] = val
		}
		pool[i] = m
	}
	return pool, nil
}

// HeadersForSend selects the header map for send index sentIndex mod 64 (SEM-MSG-04).
func HeadersForSend(pool []map[string][]byte, sentIndex int) map[string][]byte {
	if len(pool) == 0 {
		return nil
	}
	idx := sentIndex % len(pool)
	if idx < 0 {
		idx += len(pool)
	}
	return pool[idx]
}
