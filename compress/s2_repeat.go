//  Copyright (c) 2026 The AtomAI.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 		http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package compress

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"

	s2c "github.com/klauspost/compress/s2"
)

// repeatRatio is the decoded to encoded size ratio from which S2Decompress
// uses decodeRepeats: such blocks are mostly long copies of a short
// pattern, which s2's assembly decoder copies a byte at a time when they
// reach the end of the block (verySlowForwardCopy).
const repeatRatio = 16

// s2 block element tags (the low two bits of an element's first byte).
const (
	tagLiteral = 0x00
	tagCopy1   = 0x01
	tagCopy2   = 0x02
	tagCopy4   = 0x03
	tagMask    = 0x03
	tagBits    = 2 // the element bits start above the tag
)

// s2 block element layout.
const (
	literalInline  = 60   // literal lengths from here on follow the tag, in x-59 bytes
	copy1LenMask   = 0x07 // tag bits 2-4: copy1 length - 4
	copy1OffHigh   = 0xe0 // tag bits 5-7: high bits of the copy1 offset
	repeatInline   = 5    // repeat lengths from here on follow the tag, in length-4 bytes
	copy1Size      = 2
	copy2Size      = 3
	copy4Size      = 5
	copyMinLength  = 4 // added to copy1 and repeat lengths
	lenByteBias    = literalInline - 1
	repeatByteBias = repeatInline - 1

	maxSnappyCopy = 64
	repeat1Base   = copyMinLength + copyMinLength
	repeat2Base   = copyMinLength + 1<<8
	repeat3Base   = copyMinLength + 1<<16
	maxRepeat     = repeat3Base + 1<<24 - 1
)

// encodePeriodic handles whole postings chunks made of one short pattern.
// Write a literal, a copy to establish the offset, and a single repeat.
func encodePeriodic(dst, src []byte) []byte {
	const probe = 8
	if len(src) < literalInline+copyMinLength+maxSnappyCopy || len(src) > maxRepeat {
		return nil
	}
	period := bytes.Index(src[1:literalInline+probe], src[:probe]) + 1
	if period <= 0 || period > literalInline || !bytes.Equal(src[period:], src[:len(src)-period]) {
		return nil
	}
	const overhead = binary.MaxVarintLen32 + 1 + copy1Size + copy1Size + 3
	dst = binary.AppendUvarint(slices.Grow(dst[:0], period+overhead), uint64(len(src)))
	dst = append(dst, (byte(period)-1)<<tagBits)
	dst = append(dst, src[:period]...)
	dst = append(dst, tagCopy1, byte(period))
	return appendRepeat(dst, len(src)-period-copyMinLength)
}

// hasLongCopies looks for the two tags in a row that EncodeSnappyBetter
// splits a long match into: 60-byte copies up to 64 KiB back, 64-byte ones
// further. It scans instead of parsing, so a false positive only costs time.
func hasLongCopies(block []byte) bool {
	return hasTagPair(block, tagCopy2|(60-1)<<tagBits, copy2Size) ||
		hasTagPair(block, tagCopy4|(maxSnappyCopy-1)<<tagBits, copy4Size)
}

// hasTagPair reports whether block holds tag twice, size bytes apart.
func hasTagPair(block []byte, tag byte, size int) bool {
	for len(block) > size {
		i := bytes.IndexByte(block[:len(block)-size], tag)
		if i < 0 {
			return false
		}
		if block[i+size] == tag {
			return true
		}
		block = block[i+1:]
	}
	return false
}

// compactRepeats works in place on a freshly encoded Snappy block. Keep
// the first copy to set the offset, then replace consecutive copies at
// that offset with one S2 repeat. Folding only runs longer than a single
// Snappy copy ensures the output never overtakes the input.
func compactRepeats(block []byte) []byte {
	_, pos := binary.Uvarint(block)
	dst, start := block[:0], 0
	for pos < len(block) {
		if block[pos]&tagMask == tagLiteral {
			next, n, _ := readLiteral(block, pos)
			pos = next + n
			continue
		}
		first, _, offset, _ := readCopy(block, pos, 0)
		pos = first
		n := 0
		for pos < len(block) && block[pos]&tagMask != tagLiteral {
			next, length, off, _ := readCopy(block, pos, 0)
			if off != offset || n+length > maxRepeat {
				break
			}
			n += length
			pos = next
		}
		if n <= maxSnappyCopy {
			continue
		}
		dst = append(dst, block[start:first]...)
		dst = appendRepeat(dst, n)
		start = pos
	}
	return append(dst, block[start:]...)
}

// appendRepeat reuses the previous offset for repeat1Base <= n <= maxRepeat.
func appendRepeat(dst []byte, n int) []byte {
	if n < repeat2Base {
		return append(dst, tagCopy1|5<<tagBits, 0, byte((n-repeat1Base)&math.MaxUint8))
	}
	if n < repeat3Base {
		dst = append(dst, tagCopy1|6<<tagBits, 0)
		return binary.LittleEndian.AppendUint16(dst, uint16((n-repeat2Base)&math.MaxUint16))
	}
	n -= repeat3Base
	dst = append(dst, tagCopy1|7<<tagBits, 0)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(n&math.MaxUint16))
	return append(dst, byte(n>>16&math.MaxUint8))
}

// decodeRepeats is s2c.Decode, block format with s2's repeat offsets,
// that expands an overlapping copy by doubling the span it copies.
func decodeRepeats(dst, src []byte) ([]byte, error) {
	dLen, err := s2c.DecodedLen(src)
	if err != nil {
		return nil, err
	}
	_, s := binary.Uvarint(src)
	if dLen <= cap(dst) {
		dst = dst[:dLen]
	} else {
		dst = make([]byte, dLen)
	}
	var d, offset int
	for s < len(src) {
		var length int
		var ok bool
		if src[s]&tagMask == tagLiteral {
			if s, length, ok = readLiteral(src, s); !ok || length > len(dst)-d {
				return nil, s2c.ErrCorrupt
			}
			d += copy(dst[d:], src[s:s+length])
			s += length
			continue
		}
		if s, length, offset, ok = readCopy(src, s, offset); !ok || offset <= 0 || d < offset || length > len(dst)-d {
			return nil, s2c.ErrCorrupt
		}
		// dst[from:d] repeats with period offset, so copying it forward
		// keeps the period and doubles what the next round can copy
		from, end := d-offset, d+length
		for d < end {
			d += copy(dst[d:end], dst[from:d])
		}
	}
	if d != len(dst) {
		return nil, s2c.ErrCorrupt
	}
	return dst, nil
}

// readLiteral reads the literal element tagged at src[s]: its bytes are
// src[next:next+length]. ok is false when src ends first.
func readLiteral(src []byte, s int) (next, length int, ok bool) {
	x := int(src[s] >> tagBits)
	s++
	if x >= literalInline {
		n := x - lenByteBias
		if x, ok = uintLE(src, s, n); !ok {
			return 0, 0, false
		}
		s += n
	}
	length = x + 1
	return s, length, length > 0 && length <= len(src)-s
}

// readCopy reads the copy element tagged at src[s], given the offset of
// the last copy, which an s2 repeat reuses. ok is false when src ends
// first; the caller checks offset and length against the output.
func readCopy(src []byte, s, lastOffset int) (next, length, offset int, ok bool) {
	tag := src[s]
	switch tag & tagMask {
	case tagCopy1:
		if len(src)-s < copy1Size {
			return 0, 0, 0, false
		}
		length, offset = int(tag>>tagBits&copy1LenMask), int(tag&copy1OffHigh)<<3|int(src[s+1])
		s += copy1Size
		if offset == 0 {
			offset = lastOffset
			if length >= repeatInline { // the repeat length follows
				n := length - repeatByteBias
				x, ok := uintLE(src, s, n)
				if !ok {
					return 0, 0, 0, false
				}
				s += n
				length = x + [...]int{copyMinLength, 1 << 8, 1 << 16}[n-1]
			}
		}
		return s, length + copyMinLength, offset, true
	case tagCopy2:
		if len(src)-s < copy2Size {
			return 0, 0, 0, false
		}
		return s + copy2Size, 1 + int(tag>>tagBits), int(binary.LittleEndian.Uint16(src[s+1:])), true
	default: // tagCopy4
		if len(src)-s < copy4Size {
			return 0, 0, 0, false
		}
		return s + copy4Size, 1 + int(tag>>tagBits), int(binary.LittleEndian.Uint32(src[s+1:])), true
	}
}

// uintLE returns the n-byte little-endian value at src[s:]; ok is false
// when src ends first.
func uintLE(src []byte, s, n int) (x int, ok bool) {
	if n > len(src)-s {
		return 0, false
	}
	for i := n - 1; i >= 0; i-- {
		x = x<<8 | int(src[s+i])
	}
	return x, true
}
