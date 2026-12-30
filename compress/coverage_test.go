package compress

import "testing"

func TestUnknownAlgorithm(t *testing.T) {
	previous := Algorithm
	t.Cleanup(func() { Algorithm = previous })
	Algorithm = -1

	if _, err := Compress(nil, []byte("x")); err == nil {
		t.Fatal("Compress: expected error for unknown algorithm")
	}
	if _, err := Decompress(nil, []byte("x")); err == nil {
		t.Fatal("Decompress: expected error for unknown algorithm")
	}
}

func TestZSTDCompressBound(t *testing.T) {
	for _, tc := range []struct{ in, want int }{
		{0, 64},
		{1024, 1024 + 4 + 63},
		{128 << 10, 128<<10 + 512},
		{1 << 20, 1<<20 + 4096},
	} {
		if got := ZSTDCompressBound(tc.in); got != tc.want {
			t.Errorf("ZSTDCompressBound(%d) = %d, want %d", tc.in, got, tc.want)
		}
	}

	src := make([]byte, 4096)
	for i := range src {
		src[i] = byte(i * 7)
	}
	out, err := ZSTDCompress(nil, src, ZSTDCompressionLevel)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) > ZSTDCompressBound(len(src)) {
		t.Fatalf("compressed %d bytes exceeds bound %d", len(out), ZSTDCompressBound(len(src)))
	}
}
