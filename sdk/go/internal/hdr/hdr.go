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

package hdr

import (
	"bytes"
	"compress/zlib"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sync"
)

const (
	v2Cookie           uint32 = 0x1c849313
	v2CompressedCookie uint32 = 0x1c849314
	v2HeaderBytes             = 40
	compressedHdrBytes        = 8
)

// Histogram implements an integer-valued HdrHistogram compatible with the Java reference
// library's V2 compressed wire format (SEM-LAT-06, SEM-LAT-07, SEM-LAT-10).
type Histogram struct {
	lowestDiscernible  int64
	highestTrackable   int64
	significantDigits  int
	unitMagnitude      int
	subBucketHalfMag   int
	subBucketCount     int
	subBucketHalfCount int
	subBucketMask      int64
	bucketCount        int
	counts             []int64
	totalCount         int64
	minNonZeroIndex    int
	maxIndex           int
}

// New constructs a Histogram with lowestDiscernibleValue=1, highestTrackableValue, and significantDigits (1..5).
func New(highestTrackable int64, significantDigits int) (*Histogram, error) {
	return NewWithLowest(1, highestTrackable, significantDigits)
}

// NewWithLowest constructs a Histogram with explicit lowestDiscernibleValue.
func NewWithLowest(lowestDiscernible, highestTrackable int64, significantDigits int) (*Histogram, error) {
	if lowestDiscernible < 1 {
		return nil, fmt.Errorf("lowestDiscernibleValue must be >= 1, got %d", lowestDiscernible)
	}
	if highestTrackable < 2*lowestDiscernible {
		return nil, fmt.Errorf("highestTrackableValue (%d) must be >= 2*lowest (%d)", highestTrackable, lowestDiscernible)
	}
	if significantDigits < 0 || significantDigits > 5 {
		return nil, fmt.Errorf("significantDigits must be in [0, 5], got %d", significantDigits)
	}

	largestSingle := int64(2) * int64(math.Pow10(significantDigits))
	subBucketCountMag := int(math.Ceil(math.Log2(float64(largestSingle))))
	subBucketHalfMag := max(subBucketCountMag-1, 0)
	unitMag := int(math.Floor(math.Log2(float64(lowestDiscernible))))
	subBucketCount := 1 << (subBucketHalfMag + 1)
	subBucketHalfCount := subBucketCount >> 1
	subBucketMask := int64(subBucketCount-1) << unitMag

	bucketCount := 1
	smallestUntrackable := int64(subBucketCount) << unitMag
	for smallestUntrackable <= highestTrackable {
		if smallestUntrackable > math.MaxInt64/2 {
			bucketCount++
			break
		}
		smallestUntrackable <<= 1
		bucketCount++
	}
	countsLen := (bucketCount + 1) * subBucketHalfCount

	return &Histogram{
		lowestDiscernible:  lowestDiscernible,
		highestTrackable:   highestTrackable,
		significantDigits:  significantDigits,
		unitMagnitude:      unitMag,
		subBucketHalfMag:   subBucketHalfMag,
		subBucketCount:     subBucketCount,
		subBucketHalfCount: subBucketHalfCount,
		subBucketMask:      subBucketMask,
		bucketCount:        bucketCount,
		counts:             make([]int64, countsLen),
		minNonZeroIndex:    -1,
		maxIndex:           -1,
	}, nil
}

// SignificantDigits returns the configured significant value digits.
func (h *Histogram) SignificantDigits() int {
	return h.significantDigits
}

// HighestTrackable returns the highest trackable value.
func (h *Histogram) HighestTrackable() int64 {
	return h.highestTrackable
}

// TotalCount returns the total number of recorded samples.
func (h *Histogram) TotalCount() int64 {
	return h.totalCount
}

// MinValue returns the lowest recorded equivalent value, or 0 when empty.
func (h *Histogram) MinValue() int64 {
	if h.totalCount == 0 || h.minNonZeroIndex < 0 {
		return 0
	}
	if h.minNonZeroIndex == 0 {
		return 0
	}
	return h.lowestEquivalentValue(h.valueFromIndex(h.minNonZeroIndex))
}

// MaxValue returns the highest recorded equivalent value, or 0 when empty.
func (h *Histogram) MaxValue() int64 {
	if h.totalCount == 0 || h.maxIndex < 0 {
		return 0
	}
	if h.maxIndex == 0 && h.counts[0] > 0 {
		return 0
	}
	return h.highestEquivalentValue(h.valueFromIndex(h.maxIndex))
}

// RecordValue records a single non-negative sample; values exceeding highestTrackable are clamped.
func (h *Histogram) RecordValue(value int64) {
	if value < 0 {
		return
	}
	if value > h.highestTrackable {
		value = h.highestTrackable
	}
	idx := h.countsIndex(value)
	if idx >= len(h.counts) {
		idx = len(h.counts) - 1
	}
	h.addAtIndex(idx, 1)
}

func (h *Histogram) addAtIndex(idx int, count int64) {
	if count <= 0 {
		return
	}
	h.counts[idx] += count
	h.totalCount += count
	if h.minNonZeroIndex < 0 || idx < h.minNonZeroIndex {
		h.minNonZeroIndex = idx
	}
	if idx > h.maxIndex {
		h.maxIndex = idx
	}
}

// Add merges all counts from other into h.
func (h *Histogram) Add(other *Histogram) {
	if other == nil || other.totalCount == 0 {
		return
	}
	limit := min(other.maxIndex, len(h.counts)-1)
	for i := max(other.minNonZeroIndex, 0); i <= limit; i++ {
		if c := other.counts[i]; c > 0 {
			h.addAtIndex(i, c)
		}
	}
}

// Reset clears all recorded counts.
func (h *Histogram) Reset() {
	if h.totalCount == 0 {
		return
	}
	start := max(h.minNonZeroIndex, 0)
	end := min(h.maxIndex, len(h.counts)-1)
	clear(h.counts[start : end+1])
	h.totalCount = 0
	h.minNonZeroIndex = -1
	h.maxIndex = -1
}

// Clone returns an independent copy of h.
func (h *Histogram) Clone() *Histogram {
	cp := *h
	cp.counts = make([]int64, len(h.counts))
	if h.totalCount > 0 {
		start := max(h.minNonZeroIndex, 0)
		end := min(h.maxIndex, len(h.counts)-1)
		copy(cp.counts[start:end+1], h.counts[start:end+1])
	}
	return &cp
}

func (h *Histogram) countsIndex(value int64) int {
	bucketIdx := h.bucketIndex(value)
	subBucketIdx := int(value >> (bucketIdx + h.unitMagnitude))
	bucketBase := (bucketIdx + 1) << h.subBucketHalfMag
	offset := subBucketIdx - h.subBucketHalfCount
	return bucketBase + offset
}

func (h *Histogram) bucketIndex(value int64) int {
	pow2Ceiling := 64 - bits.LeadingZeros64(uint64(value|h.subBucketMask))
	idx := pow2Ceiling - h.unitMagnitude - (h.subBucketHalfMag + 1)
	if idx < 0 {
		return 0
	}
	return idx
}

func (h *Histogram) valueFromIndex(idx int) int64 {
	bucketIdx := (idx >> h.subBucketHalfMag) - 1
	subBucketIdx := (idx & (h.subBucketHalfCount - 1)) + h.subBucketHalfCount
	if bucketIdx < 0 {
		subBucketIdx -= h.subBucketHalfCount
		bucketIdx = 0
	}
	return int64(subBucketIdx) << (bucketIdx + h.unitMagnitude)
}

func (h *Histogram) lowestEquivalentValue(value int64) int64 {
	bucketIdx := h.bucketIndex(value)
	subBucketIdx := int(value >> (bucketIdx + h.unitMagnitude))
	return int64(subBucketIdx) << (bucketIdx + h.unitMagnitude)
}

func (h *Histogram) highestEquivalentValue(value int64) int64 {
	bucketIdx := h.bucketIndex(value)
	subBucketIdx := int(value >> (bucketIdx + h.unitMagnitude))
	lowest := int64(subBucketIdx) << (bucketIdx + h.unitMagnitude)
	step := int64(1) << (bucketIdx + h.unitMagnitude)
	return lowest + step - 1
}

// Equal reports whether two histograms have the same configuration and non-zero bucket counts.
func (h *Histogram) Equal(other *Histogram) bool {
	if h == nil || other == nil {
		return h == other
	}
	if h.lowestDiscernible != other.lowestDiscernible ||
		h.highestTrackable != other.highestTrackable ||
		h.significantDigits != other.significantDigits ||
		h.totalCount != other.totalCount {
		return false
	}
	if h.totalCount == 0 {
		return true
	}
	maxIdx := max(h.maxIndex, other.maxIndex)
	for i := 0; i <= maxIdx; i++ {
		var a, b int64
		if i < len(h.counts) {
			a = h.counts[i]
		}
		if i < len(other.counts) {
			b = other.counts[i]
		}
		if a != b {
			return false
		}
	}
	return true
}

// EncodeCompressedV2 encodes h in HdrHistogram V2 compressed binary format.
func (h *Histogram) EncodeCompressedV2() ([]byte, error) {
	var countsBuf bytes.Buffer
	if h.totalCount == 0 || h.maxIndex < 0 {
		countsBuf.WriteByte(0)
	} else {
		limit := h.maxIndex + 1
		var enc [10]byte
		for idx := 0; idx < limit; {
			v := h.counts[idx]
			if v == 0 {
				zeros := 1
				for idx+zeros < limit && h.counts[idx+zeros] == 0 {
					zeros++
				}
				if zeros > 1 {
					n := putZigZagLEB128(enc[:], int64(-zeros))
					countsBuf.Write(enc[:n])
					idx += zeros
					continue
				}
			}
			n := putZigZagLEB128(enc[:], v)
			countsBuf.Write(enc[:n])
			idx++
		}
	}

	uncomp := make([]byte, v2HeaderBytes+countsBuf.Len())
	binary.BigEndian.PutUint32(uncomp[0:4], v2Cookie)
	binary.BigEndian.PutUint32(uncomp[4:8], uint32(countsBuf.Len()))
	binary.BigEndian.PutUint32(uncomp[8:12], 0)
	binary.BigEndian.PutUint32(uncomp[12:16], uint32(h.significantDigits))
	binary.BigEndian.PutUint64(uncomp[16:24], uint64(h.lowestDiscernible))
	binary.BigEndian.PutUint64(uncomp[24:32], uint64(h.highestTrackable))
	binary.BigEndian.PutUint64(uncomp[32:40], math.Float64bits(1.0))
	copy(uncomp[40:], countsBuf.Bytes())

	var compBuf bytes.Buffer
	zw := zlib.NewWriter(&compBuf)
	if _, err := zw.Write(uncomp); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}

	out := make([]byte, compressedHdrBytes+compBuf.Len())
	binary.BigEndian.PutUint32(out[0:4], v2CompressedCookie)
	binary.BigEndian.PutUint32(out[4:8], uint32(compBuf.Len()))
	copy(out[8:], compBuf.Bytes())
	return out, nil
}

// EncodeCompressedV2Base64 encodes h as standard base64 over its V2 compressed bytes (SEM-LAT-07).
func (h *Histogram) EncodeCompressedV2Base64() (string, error) {
	raw, err := h.EncodeCompressedV2()
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

// DecodeCompressedV2Base64 decodes a base64-encoded HdrHistogram V2 compressed buffer.
func DecodeCompressedV2Base64(encoded string) (*Histogram, error) {
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, fmt.Errorf("invalid base64 histogram: %w", err)
	}
	return DecodeCompressedV2(raw)
}

// DecodeCompressedV2 decodes an HdrHistogram V2 compressed binary buffer.
func DecodeCompressedV2(raw []byte) (*Histogram, error) {
	if len(raw) < compressedHdrBytes {
		return nil, errors.New("compressed histogram too short")
	}
	cookie := binary.BigEndian.Uint32(raw[0:4])
	if cookie != v2CompressedCookie {
		return nil, fmt.Errorf("unexpected compressed histogram cookie 0x%x", cookie)
	}
	compLen := int(binary.BigEndian.Uint32(raw[4:8]))
	if compLen < 0 || compressedHdrBytes+compLen > len(raw) {
		return nil, fmt.Errorf("invalid compressed length %d for buffer size %d", compLen, len(raw))
	}

	zr, err := zlib.NewReader(bytes.NewReader(raw[compressedHdrBytes : compressedHdrBytes+compLen]))
	if err != nil {
		return nil, fmt.Errorf("zlib header error: %w", err)
	}
	defer func() { _ = zr.Close() }()

	uncomp, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("zlib decompress error: %w", err)
	}
	if len(uncomp) < v2HeaderBytes {
		return nil, errors.New("uncompressed histogram header too short")
	}

	uCookie := binary.BigEndian.Uint32(uncomp[0:4])
	if uCookie != v2Cookie {
		return nil, fmt.Errorf("unexpected V2 histogram cookie 0x%x", uCookie)
	}
	payloadLen := int(binary.BigEndian.Uint32(uncomp[4:8]))
	normOffset := int32(binary.BigEndian.Uint32(uncomp[8:12]))
	if normOffset != 0 {
		return nil, fmt.Errorf("unsupported normalizingIndexOffset %d", normOffset)
	}
	sigDigits := int(binary.BigEndian.Uint32(uncomp[12:16]))
	lowest := int64(binary.BigEndian.Uint64(uncomp[16:24]))
	highest := int64(binary.BigEndian.Uint64(uncomp[24:32]))
	if payloadLen < 0 || v2HeaderBytes+payloadLen > len(uncomp) {
		return nil, fmt.Errorf("invalid V2 payload length %d", payloadLen)
	}

	h, err := NewWithLowest(lowest, highest, sigDigits)
	if err != nil {
		return nil, err
	}

	countsData := uncomp[v2HeaderBytes : v2HeaderBytes+payloadLen]
	pos := 0
	idx := 0
	for pos < len(countsData) {
		val, n, err := getZigZagLEB128(countsData[pos:])
		if err != nil {
			return nil, err
		}
		pos += n
		if val < 0 {
			idx += int(-val)
			continue
		}
		if idx >= len(h.counts) {
			return nil, fmt.Errorf("histogram count index %d out of range (%d)", idx, len(h.counts))
		}
		if val > 0 {
			h.addAtIndex(idx, val)
		}
		idx++
	}
	return h, nil
}

func putZigZagLEB128(dst []byte, value int64) int {
	u := uint64((value << 1) ^ (value >> 63))
	i := 0
	for {
		b := byte(u & 0x7f)
		u >>= 7
		if u == 0 {
			dst[i] = b
			return i + 1
		}
		dst[i] = b | 0x80
		i++
	}
}

func getZigZagLEB128(src []byte) (int64, int, error) {
	var u uint64
	var shift uint
	for i, b := range src {
		u |= uint64(b&0x7f) << shift
		if b&0x80 == 0 {
			v := int64(u>>1) ^ -int64(u&1)
			return v, i + 1, nil
		}
		shift += 7
		if shift >= 64 {
			return 0, 0, errors.New("LEB128 overflow")
		}
	}
	return 0, 0, errors.New("truncated LEB128 value")
}

// Metric tracks one latency metric with independent interval and cumulative views (SEM-LAT-06,
// SEM-LAT-08, SEM-LAT-09).
type Metric struct {
	mu                sync.Mutex
	highestTrackable  int64
	significantDigits int
	skipNegatives     bool
	interval          *Histogram
	cumulative        *Histogram
}

// NewMetric creates a thread-safe Metric with separate interval and cumulative histograms.
func NewMetric(highestTrackable int64, significantDigits int, skipNegatives bool) (*Metric, error) {
	interval, err := New(highestTrackable, significantDigits)
	if err != nil {
		return nil, err
	}
	cumulative, err := New(highestTrackable, significantDigits)
	if err != nil {
		return nil, err
	}
	return &Metric{
		highestTrackable:  highestTrackable,
		significantDigits: significantDigits,
		skipNegatives:     skipNegatives,
		interval:          interval,
		cumulative:        cumulative,
	}, nil
}

// Record records a value in microseconds into both interval and cumulative views.
func (m *Metric) Record(micros int64) {
	if micros < 0 {
		if m.skipNegatives {
			return
		}
		micros = 0
	}
	if micros > m.highestTrackable {
		micros = m.highestTrackable
	}
	m.mu.Lock()
	m.interval.RecordValue(micros)
	m.cumulative.RecordValue(micros)
	m.mu.Unlock()
}

// TakeInterval drains and resets only the interval histogram (SEM-LAT-08, SEM-LAT-09).
func (m *Metric) TakeInterval() *Histogram {
	m.mu.Lock()
	out := m.interval.Clone()
	m.interval.Reset()
	m.mu.Unlock()
	return out
}

// TakeCumulative drains and resets only the cumulative histogram (SEM-LAT-09).
func (m *Metric) TakeCumulative() *Histogram {
	m.mu.Lock()
	out := m.cumulative.Clone()
	m.cumulative.Reset()
	m.mu.Unlock()
	return out
}

// Reset clears both interval and cumulative histograms (SEM-STAT-04).
func (m *Metric) Reset() {
	m.mu.Lock()
	m.interval.Reset()
	m.cumulative.Reset()
	m.mu.Unlock()
}
