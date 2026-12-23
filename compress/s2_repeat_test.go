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
	"errors"
	"math/rand/v2"
	"testing"

	s2c "github.com/klauspost/compress/s2"
	"github.com/minio/minlz"
)

// repeatInputs are blocks of every shape s2 encodes: literals of each
// length size, short and long overlapping copies (the postings chunks of a
// term in every document), repeats and far copies.
func repeatInputs() map[string][]byte {
	rng := rand.New(rand.NewPCG(1, 2)) // #nosec G404 -- deterministic test data.
	random := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rng.Uint32()) // #nosec G115 -- any byte.
		}
		return b
	}
	var mixed []byte
	for i := range 300 {
		mixed = append(mixed, random(rng.IntN(40))...)
		mixed = append(mixed, bytes.Repeat([]byte{byte(i), 7, 9}[:1+i%3], rng.IntN(300))...) // #nosec G115 -- any byte.
		if i%50 == 0 {
			mixed = append(mixed, mixed[:rng.IntN(len(mixed)+1)]...) // far copies
		}
	}
	return map[string][]byte{
		"empty":     nil,
		"one":       {42},
		"freqNorm":  bytes.Repeat([]byte{3, 60}, 1020),
		"locs":      bytes.Repeat([]byte{2, 1, 4}, 1020),
		"byte":      make([]byte, 1<<17),
		"period7":   bytes.Repeat([]byte("abcdefg"), 5000),
		"period9":   bytes.Repeat([]byte("abcdefghi"), 5000),
		"random":    random(70000), // literals with 1-3 length bytes
		"mixed":     mixed,
		"repeatEnd": append(random(100), bytes.Repeat([]byte{5, 6}, 40000)...),
	}
}

// Segments on disk hold s2 blocks, so both encoders must write blocks
// that s2 itself decodes, not those of its successor minlz.
func TestS2CompressWritesS2(t *testing.T) {
	for name, src := range repeatInputs() {
		for _, compress := range []func(dst, src []byte) ([]byte, error){S2Compress, S2SnappyCompress} {
			block, err := compress(nil, src)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			got, err := s2c.Decode(nil, block)
			if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("%s: s2 cannot decode the block: %v", name, err)
			}
		}
	}
}

// Blocks written by the previous S2 encoder, with 1-, 2- and 3-byte repeat lengths.
func TestLegacyS2Blocks(t *testing.T) {
	for _, tc := range []struct {
		block, want []byte
	}{
		{[]byte("\x80\x01\x00a\x11\x01\x15\x00\x6f"), bytes.Repeat([]byte("a"), 128)},
		{[]byte("\xf8\x0f\x04\x03\x3c\x11\x02\x19\x00\xea\x06"), bytes.Repeat([]byte{3, 60}, 1020)},
		{[]byte("\x80\x80\x08\x00a\x11\x01\x1d\x00\xf3\xff\x00"), bytes.Repeat([]byte("a"), 1<<17)},
	} {
		for _, decode := range []func([]byte, []byte) ([]byte, error){S2Decompress, MinLZDecompress} {
			got, err := decode(nil, tc.block)
			if err != nil || !bytes.Equal(got, tc.want) {
				t.Fatalf("legacy block %x: decoded %d bytes, want %d: %v", tc.block, len(got), len(tc.want), err)
			}
		}
	}
}

// S2Compress is the default encoder; its output must not change.
func TestS2CompressIsEncodeBetter(t *testing.T) {
	for name, src := range repeatInputs() {
		got, err := S2Compress(nil, src)
		//nolint:staticcheck // SA1019: pins the default encoder.
		if want := s2c.EncodeBetter(nil, src); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s: %d bytes differ from EncodeBetter's %d: %v", name, len(got), len(want), err)
		}
	}
}

func TestS2CompactRepeats(t *testing.T) {
	inputs := repeatInputs()
	for _, name := range []string{"freqNorm", "locs", "period9", "byte", "repeatEnd", "mixed"} {
		src := inputs[name]
		block, err := S2SnappyCompress(nil, src)
		if err != nil {
			t.Fatal(err)
		}
		if len(block) > len(s2c.EncodeSnappyBetter(nil, src))/2 {
			t.Errorf("%s: long repeats not compacted (%d bytes)", name, len(block))
		}
	}
}

// A merged doc-value chunk can have a long duplicate run even if most of
// the block is incompressible. Its encoded size affects the storage kind.
func TestS2CompactPartialRun(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 10)) // #nosec G404 -- deterministic test data.
	text := make([]byte, 100000)        // printable, so no literal looks like a copy tag
	for i := range text {
		text[i] = byte(' ' + rng.IntN(95)) // #nosec G115 -- printable ASCII.
	}
	for _, n := range []int{4096, len(text)} { // near and far copies
		src := bytes.Repeat(text[:n], 2)
		block, err := S2SnappyCompress(nil, src)
		if err != nil {
			t.Fatal(err)
		}
		if len(block) > n+64 {
			t.Errorf("run %d back not compacted: %d bytes", n, len(block))
		}
		got, err := s2c.Decode(nil, block)
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("S2 round trip failed: %v", err)
		}
	}
}

func TestS2RepeatBoundaries(t *testing.T) {
	// Include the largest inline literal, a partial final period, and a
	// block too large for one repeat. Check against the upstream decoder.
	pattern := []byte("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWX")
	base := len(pattern) + copyMinLength
	for _, n := range []int{
		127, 128, base + repeat2Base - 1, base + repeat2Base,
		base + repeat3Base - 1, base + repeat3Base, maxRepeat + 1024,
	} {
		src := bytes.Repeat(pattern, n/len(pattern)+1)[:n]
		dst := make([]byte, s2c.MaxEncodedLen(n))
		block, err := S2SnappyCompress(dst[:0], src)
		if err != nil {
			t.Fatal(err)
		}
		if &block[0] != &dst[0] {
			t.Fatalf("%d bytes: did not reuse destination", n)
		}
		got, err := s2c.Decode(nil, block)
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("%d bytes: S2 round trip failed: %v", n, err)
		}
	}
}

func TestMinLZOversizedHeader(t *testing.T) {
	block := binary.AppendUvarint(nil, s2c.MaxBlockSize+1)
	if _, err := MinLZDecompress(nil, block); !errors.Is(err, minlz.ErrTooLarge) {
		t.Fatalf("MinLZDecompress: %v", err)
	}
}

func TestDecodeRepeatsMatchesS2(t *testing.T) {
	encoders := map[string]func([]byte, []byte) []byte{
		//nolint:staticcheck // SA1019: indexes hold blocks of these encoders.
		"encode": s2c.Encode, "better": s2c.EncodeBetter, "best": s2c.EncodeBest,
		"snappy": s2c.EncodeSnappy, "snappyBetter": s2c.EncodeSnappyBetter, "snappyBest": s2c.EncodeSnappyBest,
	}
	for name, src := range repeatInputs() {
		for ename, enc := range encoders {
			block := enc(nil, src)
			for _, dst := range [][]byte{nil, make([]byte, 0, len(src)+64)} {
				got, err := decodeRepeats(dst, block)
				if err != nil {
					t.Fatalf("%s/%s: %v", name, ename, err)
				}
				if !bytes.Equal(got, src) {
					t.Fatalf("%s/%s: decoded %d bytes differ from the %d encoded", name, ename, len(got), len(src))
				}
			}
			got, err := S2Decompress(nil, block)
			if err != nil || !bytes.Equal(got, src) {
				t.Fatalf("%s/%s: S2Decompress: %v", name, ename, err)
			}
		}
	}
}

// Corrupt blocks must fail as they do for s2c.Decode, never panic, and a
// block both accept must decode to the same bytes.
func TestDecodeRepeatsCorrupt(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4)) // #nosec G404 -- deterministic test data.
	for name, src := range repeatInputs() {
		block, err := S2Compress(nil, src)
		if err != nil {
			t.Fatal(err)
		}
		bad := make([]byte, len(block), len(block)+1)
		wantBuf, gotBuf := make([]byte, len(src)), make([]byte, len(src))
		for range 2000 {
			bad = bad[:len(block)]
			copy(bad, block)
			switch rng.IntN(3) {
			case 0:
				if len(bad) > 0 {
					bad[rng.IntN(len(bad))] ^= byte(1 + rng.IntN(255)) // #nosec G115 -- 1 to 255.
				}
			case 1:
				bad = bad[:rng.IntN(len(bad)+1)]
			default:
				bad = append(bad, byte(rng.Uint32())) // #nosec G115 -- any byte.
			}
			// A mutated size header must not make this test allocate gigabytes.
			if n, err := s2c.DecodedLen(bad); err == nil && n > len(src) {
				continue
			}
			want, wantErr := s2c.Decode(wantBuf, bad)
			got, err := decodeRepeats(gotBuf, bad)
			if (err != nil) != (wantErr != nil) {
				t.Fatalf("%s: error %v, s2 error %v", name, err, wantErr)
			}
			if err == nil && !bytes.Equal(got, want) {
				t.Fatalf("%s: decoded bytes differ from s2", name)
			}
		}
	}
}

func BenchmarkS2Decompress(b *testing.B) {
	inputs := repeatInputs()
	for _, name := range []string{"freqNorm", "locs", "period9", "mixed", "random"} {
		block, err := S2Compress(nil, inputs[name])
		if err != nil {
			b.Fatal(err)
		}
		dst := make([]byte, len(inputs[name]))
		for _, dec := range []struct {
			name string
			fn   func([]byte, []byte) ([]byte, error)
		}{{"s2", s2c.Decode}, {"repeats", decodeRepeats}} {
			b.Run(name+"/"+dec.name, func(b *testing.B) {
				b.SetBytes(int64(len(dst)))
				for b.Loop() {
					if _, err := dec.fn(dst, block); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
