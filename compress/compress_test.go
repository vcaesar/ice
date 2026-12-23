package compress

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/minio/minlz"
)

func TestCompressionRoundTrip(t *testing.T) {
	previous := Algorithm
	t.Cleanup(func() { Algorithm = previous })
	for _, tc := range []struct {
		name      string
		algorithm int
	}{
		{"snappy", SNAPPY},
		{"s2", S2},
		{"zstd", ZSTD},
		{"minlz", MINLZ},
		{"lz4", LZ4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			Algorithm = tc.algorithm
			for _, src := range [][]byte{nil, []byte("ice"), bytes.Repeat([]byte("stored field data"), 10000), repeatInputs()["random"]} {
				for _, reuse := range []bool{false, true} {
					var encoded, decoded []byte
					if reuse {
						encoded = bytes.Repeat([]byte{0xff}, len(src)+1024)
						decoded = bytes.Repeat([]byte{0xff}, len(src)+1024)
					}
					encoded, err := Compress(encoded, src)
					if err != nil {
						t.Fatal(err)
					}
					decoded, err = Decompress(decoded, encoded)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(decoded, src) {
						t.Fatalf("round trip failed: length=%d reuse=%v", len(src), reuse)
					}
				}
			}
			if _, err := Decompress(nil, []byte{0xff}); err == nil {
				t.Fatal("expected corrupt data to fail")
			}
		})
	}
}

func TestDefaultAlgorithm(t *testing.T) {
	if Algorithm != S2 {
		t.Fatalf("Algorithm = %d, want S2", Algorithm)
	}
}

// MinLZDecompress reads s2 blocks, which MinLZCompress writes over its limit.
func TestMinLZDecompressReadsS2(t *testing.T) {
	for name, src := range repeatInputs() {
		block, err := S2Compress(nil, src)
		if err != nil {
			t.Fatal(err)
		}
		got, err := MinLZDecompress(nil, block)
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestMinLZOverMaxBlockSize(t *testing.T) {
	pattern := []byte("stored field data")
	data := bytes.Repeat(pattern, minlz.MaxBlockSize/len(pattern)+1)
	for _, n := range []int{minlz.MaxBlockSize, minlz.MaxBlockSize + 1} {
		src := data[:n]
		block, err := MinLZCompress(nil, src, MinLZCompressionLevel)
		if err != nil {
			t.Fatalf("%d bytes: %v", n, err)
		}
		isMinLZ, size, err := minlz.IsMinLZ(block)
		if err != nil || size != n || isMinLZ != (n <= minlz.MaxBlockSize) {
			t.Fatalf("%d bytes: minlz = %v, decoded size = %d: %v", n, isMinLZ, size, err)
		}
		got, err := MinLZDecompress(nil, block)
		if err != nil || !bytes.Equal(got, src) {
			t.Fatalf("%d bytes: round trip: %v", n, err)
		}
	}
}

func TestMinLZFallbackErrors(t *testing.T) {
	for _, block := range [][]byte{nil, {0}, {0, 0}, {1}, {0xff}, {0xff, 1, 0}, {1, 4, 8}} {
		_, want := minlz.Decode(nil, block)
		if _, err := MinLZDecompress(nil, block); !errors.Is(err, want) {
			t.Errorf("%x: got %v, want %v", block, err, want)
		}
	}
	if _, err := MinLZCompress(nil, make([]byte, minlz.MaxBlockSize+1), 100); !errors.Is(err, minlz.ErrInvalidLevel) {
		t.Errorf("invalid level ignored for large block: %v", err)
	}
}

// Corrupt minlz and s2 blocks must fail or decode, never panic.
func TestMinLZDecompressCorrupt(t *testing.T) {
	rng := rand.New(rand.NewPCG(7, 8)) // #nosec G404 -- deterministic test data.
	for name, src := range repeatInputs() {
		if len(src) == 0 {
			continue
		}
		for _, compress := range []func(dst, src []byte) ([]byte, error){
			S2Compress, func(d, s []byte) ([]byte, error) { return MinLZCompress(d, s, MinLZCompressionLevel) },
		} {
			block, err := compress(nil, src)
			if err != nil {
				t.Fatal(err)
			}
			// minlz stores incompressible data as 0, 0 and the bytes, without a length
			raw := bytes.HasPrefix(block, []byte{0, 0})
			if _, err := MinLZDecompress(nil, block[:len(block)-1]); err == nil && !raw {
				t.Fatalf("%s: truncated block decoded", name)
			}
			// Mutate only the payload, not the decoded length.
			header := 0
			if block[0] == 0 {
				header++
			}
			_, n := binary.Uvarint(block[header:])
			header += n
			bad, dst := bytes.Clone(block), make([]byte, len(src))
			for range 500 {
				i := header + rng.IntN(len(block)-header)
				bad[i] ^= byte(1 + rng.IntN(255)) // #nosec G115 -- 1 to 255.
				got, err := MinLZDecompress(dst, bad)
				bad[i] = block[i]
				if err == nil && len(got) != len(src) {
					t.Fatalf("%s: decoded %d bytes, want %d", name, len(got), len(src))
				}
			}
		}
	}
}
