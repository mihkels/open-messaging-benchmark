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
	"encoding/binary"
)

const (
	// DeliveryStampMagic is the 4-byte ASCII prefix "OMBV" (0x4F4D4256).
	DeliveryStampMagic uint32 = 0x4F4D4256
	// DeliveryStampLength is the exact size of the big-endian delivery stamp header.
	DeliveryStampLength = 20
)

// NewProducerID returns a random signed 64-bit producer identifier (SEM-VER-02).
func NewProducerID() (int64, error) {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}
	return int64(binary.BigEndian.Uint64(buf[:])), nil
}

// StampPayload clones template and overwrites bytes 0..19 in big-endian byte order with
// DeliveryStampMagic, producerID, and sequence while preserving template length (SEM-VER-03).
func StampPayload(template []byte, producerID int64, sequence int64) []byte {
	out := make([]byte, len(template))
	copy(out, template)
	if len(out) >= DeliveryStampLength {
		binary.BigEndian.PutUint32(out[0:4], DeliveryStampMagic)
		binary.BigEndian.PutUint64(out[4:12], uint64(producerID))
		binary.BigEndian.PutUint64(out[12:20], uint64(sequence))
	}
	return out
}

// IsStamped reports whether payload is at least 20 bytes and starts with DeliveryStampMagic
// (SEM-VER-05).
func IsStamped(payload []byte) bool {
	return len(payload) >= DeliveryStampLength &&
		binary.BigEndian.Uint32(payload[0:4]) == DeliveryStampMagic
}

// DecodeStamp extracts producerID and sequence from a stamped payload (SEM-VER-03, SEM-VER-05).
func DecodeStamp(payload []byte) (producerID int64, sequence int64, ok bool) {
	if !IsStamped(payload) {
		return 0, 0, false
	}
	producerID = int64(binary.BigEndian.Uint64(payload[4:12]))
	sequence = int64(binary.BigEndian.Uint64(payload[12:20]))
	return producerID, sequence, true
}
