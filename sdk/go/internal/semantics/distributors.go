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
	"encoding/base64"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"sync"

	"github.com/mihkels/open-messaging-benchmark/sdk/go/internal/protocol"
)

const (
	keyPoolSize = 10_000
	keyByteSize = 7
	maxZipfKeys = 1_000_000
)

var (
	keyPoolOnce sync.Once
	keyPool     [keyPoolSize]string
)

func getKeyPool() *[keyPoolSize]string {
	keyPoolOnce.Do(func() {
		var buf [keyByteSize]byte
		for i := range keyPool {
			if _, err := rand.Read(buf[:]); err != nil {
				// Fallback deterministic entropy only if OS CSPRNG fails unexpectedly.
				for j := range buf {
					buf[j] = byte(mrand.Uint32())
				}
			}
			keyPool[i] = base64.RawURLEncoding.EncodeToString(buf[:])
		}
	})
	return &keyPool
}

// KeyPool returns the shared 10,000-entry pool of 10-char base64url keys (SEM-MSG-02).
func KeyPool() []string {
	p := getKeyPool()
	return p[:]
}

// KeyDistributor generates message keys according to a KeyDistributorType (SEM-MSG-01..03).
type KeyDistributor interface {
	Next() (string, bool)
}

// NewKeyDistributorSupplier validates distribution parameters once and returns a factory
// producing one KeyDistributor per producer task (SEM-MSG-01..03).
func NewKeyDistributorSupplier(kind protocol.KeyDistributorType, dist *protocol.KeyDistribution) (func() KeyDistributor, error) {
	switch kind {
	case protocol.KeyDistributorNoKey:
		noKey := noKeyDistributor{}
		return func() KeyDistributor { return noKey }, nil
	case protocol.KeyDistributorRoundRobin:
		pool := getKeyPool()
		return func() KeyDistributor {
			return &roundRobinKeyDistributor{pool: pool}
		}, nil
	case protocol.KeyDistributorRandomNano:
		pool := getKeyPool()
		return func() KeyDistributor {
			return &randomNanoKeyDistributor{
				pool: pool,
				rng:  mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64())),
			}
		}, nil
	case protocol.KeyDistributorZipfian:
		keys := keyPoolSize
		exponent := 0.99
		if dist != nil {
			keys = dist.Keys
			exponent = dist.Exponent
		}
		table, err := newZipfianTable(keys, exponent)
		if err != nil {
			return nil, err
		}
		return func() KeyDistributor {
			return &zipfianKeyDistributor{
				table: table,
				rng:   mrand.New(mrand.NewPCG(mrand.Uint64(), mrand.Uint64())),
			}
		}, nil
	default:
		return nil, fmt.Errorf("unsupported keyDistributorType %q", kind)
	}
}

type noKeyDistributor struct{}

func (noKeyDistributor) Next() (string, bool) {
	return "", false
}

type roundRobinKeyDistributor struct {
	pool  *[keyPoolSize]string
	index int
}

func (d *roundRobinKeyDistributor) Next() (string, bool) {
	k := d.pool[d.index]
	d.index++
	if d.index >= keyPoolSize {
		d.index = 0
	}
	return k, true
}

type randomNanoKeyDistributor struct {
	pool *[keyPoolSize]string
	rng  *mrand.Rand
}

func (d *randomNanoKeyDistributor) Next() (string, bool) {
	return d.pool[d.rng.IntN(keyPoolSize)], true
}

type zipfianTable struct {
	keys        []string
	probability []float64
	alias       []int
}

type zipfianKeyDistributor struct {
	table *zipfianTable
	rng   *mrand.Rand
}

func (d *zipfianKeyDistributor) Next() (string, bool) {
	col := d.rng.IntN(len(d.table.keys))
	if d.rng.Float64() < d.table.probability[col] {
		return d.table.keys[col], true
	}
	return d.table.keys[d.table.alias[col]], true
}

// ValidateZipfian checks Zipfian parameters against SEM-MSG-03 bounds.
func ValidateZipfian(keys int, exponent float64) error {
	if keys < 1 || keys > maxZipfKeys {
		return fmt.Errorf("keyDistribution.keys must be in [1, %d], got %d", maxZipfKeys, keys)
	}
	if math.IsNaN(exponent) || math.IsInf(exponent, 0) || exponent < 0 {
		return fmt.Errorf("keyDistribution.exponent must be finite and >= 0, got %v", exponent)
	}
	return nil
}

// ZipfianDistribution computes normalized keys, probabilities, and CDF per SEM-MSG-03.
func ZipfianDistribution(keys int, exponent float64) (keyNames []string, probs []float64, cdf []float64, err error) {
	if err := ValidateZipfian(keys, exponent); err != nil {
		return nil, nil, nil, err
	}
	keyNames = make([]string, keys)
	probs = make([]float64, keys)
	cdf = make([]float64, keys)
	var sum float64
	for i := range keys {
		keyNames[i] = fmt.Sprintf("zipf-%d", i)
		probs[i] = math.Pow(float64(i+1), -exponent)
		sum += probs[i]
	}
	var cumulative float64
	for i := range keys {
		probs[i] /= sum
		cumulative += probs[i]
		cdf[i] = cumulative
	}
	cdf[keys-1] = 1.0
	return keyNames, probs, cdf, nil
}

func newZipfianTable(keys int, exponent float64) (*zipfianTable, error) {
	if err := ValidateZipfian(keys, exponent); err != nil {
		return nil, err
	}
	keyNames := make([]string, keys)
	probability := make([]float64, keys)
	alias := make([]int, keys)
	var sum float64
	for i := range keys {
		keyNames[i] = fmt.Sprintf("zipf-%d", i)
		probability[i] = math.Pow(float64(i+1), -exponent)
		sum += probability[i]
	}
	small := make([]int, keys)
	large := make([]int, keys)
	smallCount := 0
	largeCount := 0
	scale := float64(keys) / sum
	for i := range keys {
		probability[i] *= scale
		if probability[i] < 1.0 {
			small[smallCount] = i
			smallCount++
		} else {
			large[largeCount] = i
			largeCount++
		}
	}
	for smallCount > 0 && largeCount > 0 {
		smallCount--
		low := small[smallCount]
		largeCount--
		high := large[largeCount]
		alias[low] = high
		probability[high] = (probability[high] + probability[low]) - 1.0
		if probability[high] < 1.0 {
			small[smallCount] = high
			smallCount++
		} else {
			large[largeCount] = high
			largeCount++
		}
	}
	for largeCount > 0 {
		largeCount--
		probability[large[largeCount]] = 1.0
	}
	for smallCount > 0 {
		smallCount--
		probability[small[smallCount]] = 1.0
	}
	return &zipfianTable{
		keys:        keyNames,
		probability: probability,
		alias:       alias,
	}, nil
}
