package ice

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	segment "github.com/vcaesar/bluge_segment_api"

	"github.com/vcaesar/ice/vec"
)

var errCVCWrite = errors.New("cvc write failed")

// cvcFailWriter fails its failAt-th Write call (1-based) and every later one.
type cvcFailWriter struct {
	calls  int
	failAt int
	buf    bytes.Buffer
}

func (w *cvcFailWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.calls >= w.failAt {
		return 0, errCVCWrite
	}
	return w.buf.Write(p)
}

// cvcBadCompression makes compress.Compress/Decompress fail for the test.
func cvcBadCompression(t *testing.T) {
	t.Helper()
	useCompression(t, math.MaxInt)
}

func cvcFileData(t *testing.T, contents []byte) (data *segment.Data, path string) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "data")
	if err := os.WriteFile(path, contents, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if closeErr := f.Close(); closeErr != nil {
			t.Error(closeErr)
		}
	})
	data, err = segment.NewDataFile(f)
	if err != nil {
		t.Fatal(err)
	}
	return data, path
}

func TestCVC_ContentCoderReset(t *testing.T) {
	var buf bytes.Buffer
	c := newChunkedContentCoder(2, 5, &buf, false)
	encode := func() []byte {
		buf.Reset()
		for doc := uint64(0); doc < 6; doc++ {
			if err := c.Add(doc, []byte{byte('a' + doc)}); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(); err != nil {
			t.Fatal(err)
		}
		return append([]byte(nil), buf.Bytes()...)
	}
	first := encode()
	c.Reset()
	if c.currChunk != 0 || len(c.final) != 0 || len(c.chunkMeta) != 0 || c.chunkBuf.Len() != 0 {
		t.Fatalf("reset left state: chunk %d final %d meta %d buf %d",
			c.currChunk, len(c.final), len(c.chunkMeta), c.chunkBuf.Len())
	}
	for i, l := range c.chunkLens {
		if l != 0 {
			t.Fatalf("chunkLens[%d] = %d after reset", i, l)
		}
	}
	if second := encode(); !bytes.Equal(first, second) {
		t.Fatalf("reused coder output differs:\n%x\n%x", first, second)
	}
}

func TestCVC_ContentCoderProgressiveWriteError(t *testing.T) {
	w := &cvcFailWriter{failAt: 1}
	c := newChunkedContentCoder(1, 3, w, true)
	if err := c.Add(0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	// moving to chunk 1 flushes chunk 0 through the failing writer
	if err := c.Add(1, []byte("y")); !errors.Is(err, errCVCWrite) {
		t.Fatalf("Add error %v, want %v", err, errCVCWrite)
	}
	if err := c.Close(); !errors.Is(err, errCVCWrite) {
		t.Fatalf("Close error %v, want %v", err, errCVCWrite)
	}
}

func TestCVC_ContentCoderCompressError(t *testing.T) {
	cvcBadCompression(t)
	c := newChunkedContentCoder(1, 1, io.Discard, false)
	if err := c.Add(0, []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err == nil {
		t.Fatal("Close succeeded with an unknown compression algorithm")
	}
}

func TestCVC_ContentCoderWriteErrors(t *testing.T) {
	// two chunks: final data, 2 offsets, offsets length, chunk count
	for _, failAt := range []int{1, 2, 3, 4, 5} {
		c := newChunkedContentCoder(1, 1, nil, false)
		for doc := uint64(0); doc < 2; doc++ {
			if err := c.Add(doc, []byte("value")); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		w := &cvcFailWriter{failAt: failAt}
		c.w = w
		n, err := c.Write()
		if !errors.Is(err, errCVCWrite) {
			t.Fatalf("failAt %d: error %v, want %v", failAt, err, errCVCWrite)
		}
		if n != w.buf.Len() {
			t.Fatalf("failAt %d: reported %d bytes, writer holds %d", failAt, n, w.buf.Len())
		}
	}
}

func TestCVC_DocumentCoderCopyChunkOverflow(t *testing.T) {
	var buf bytes.Buffer
	c := newChunkedDocumentCoder(2, &buf)
	c.bytes = math.MaxUint64
	if err := c.copyChunk([]byte{1}); err == nil || err.Error() != "stored-field chunk copy overflow" {
		t.Fatalf("bytes overflow error %v", err)
	}
	c.bytes, c.n = 0, math.MaxUint64-1
	if err := c.copyChunk([]byte{1}); err == nil || err.Error() != "stored-field chunk copy overflow" {
		t.Fatalf("doc count overflow error %v", err)
	}
	if buf.Len() != 0 || c.Len() != 1 {
		t.Fatalf("overflowing copies wrote %d bytes, %d offsets", buf.Len(), c.Len())
	}
}

func TestCVC_DocumentCoderCompressError(t *testing.T) {
	cvcBadCompression(t)
	c := newChunkedDocumentCoder(1, io.Discard)
	if _, err := c.Add(0, []byte{0}, []byte("doc")); err == nil {
		t.Fatal("Add succeeded flushing with an unknown compression algorithm")
	}
	c = newChunkedDocumentCoder(4, io.Discard)
	if _, err := c.Add(0, []byte{0}, []byte("doc")); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(); err == nil {
		t.Fatal("Write succeeded flushing with an unknown compression algorithm")
	}
}

func TestCVC_DocumentCoderWriteErrors(t *testing.T) {
	// an empty coder writes 2 offsets, then offsets length and chunk count
	for _, failAt := range []int{1, 2, 3, 4} {
		w := &cvcFailWriter{failAt: failAt}
		c := newChunkedDocumentCoder(4, w)
		if err := c.Write(); !errors.Is(err, errCVCWrite) {
			t.Fatalf("failAt %d: error %v, want %v", failAt, err, errCVCWrite)
		}
	}
	// a pending chunk makes the flush the first write
	w := &cvcFailWriter{failAt: 1}
	c := newChunkedDocumentCoder(4, w)
	if _, err := c.Add(0, []byte{0}, []byte("doc")); err != nil {
		t.Fatal(err)
	}
	if c.Size() == 0 {
		t.Fatal("pending document not buffered")
	}
	if err := c.Write(); !errors.Is(err, errCVCWrite) {
		t.Fatalf("flush error %v, want %v", err, errCVCWrite)
	}
	w = &cvcFailWriter{failAt: math.MaxInt}
	c = newChunkedDocumentCoder(4, w)
	if err := c.Write(); err != nil {
		t.Fatal(err)
	}
	// offsets 0 and 0, offsets length 2, chunk count 2
	if want := []byte{0, 0, 0, 0, 0, 2, 0, 0, 0, 2}; !bytes.Equal(w.buf.Bytes(), want) {
		t.Fatalf("empty coder wrote %v, want %v", w.buf.Bytes(), want)
	}
}

func TestCVC_IntCoderCloseErrors(t *testing.T) {
	cvcBadCompression(t)
	c := newChunkedIntCoder(1, 2)
	c.recordVals(1, 2)
	if err := c.addRecord(0); err != nil {
		t.Fatal(err)
	}
	c.recordVals(3)
	if err := c.addRecord(1); err == nil {
		t.Fatal("addRecord succeeded closing a chunk with an unknown compression algorithm")
	}
	c.Reset()
	c.recordVals(1)
	if err := c.addLocRecord(0, 1); err != nil {
		t.Fatal(err)
	}
	if err := c.addLocRecord(1, 1); err == nil {
		t.Fatal("addLocRecord succeeded closing a chunk with an unknown compression algorithm")
	}

	prev := writeVersion
	writeVersion = versionS2Chunks - 1
	t.Cleanup(func() { writeVersion = prev })
	c = newChunkedIntCoder(1, 0)
	c.compact = true
	if err := c.Add(0, 1, 2, 3); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err == nil {
		t.Fatal("compact Close succeeded with an unknown compression algorithm")
	}
}

func TestCVC_IntCoderWriteErrors(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		c := newChunkedIntCoder(1, 0)
		if err := c.Add(0, 7); err != nil {
			t.Fatal(err)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		w := &cvcFailWriter{failAt: failAt}
		n, err := c.Write(w)
		if !errors.Is(err, errCVCWrite) {
			t.Fatalf("failAt %d: error %v, want %v", failAt, err, errCVCWrite)
		}
		if n != w.buf.Len() {
			t.Fatalf("failAt %d: reported %d bytes, writer holds %d", failAt, n, w.buf.Len())
		}
	}
}

func TestCVC_IntDecoderTruncatedBounds(t *testing.T) {
	for _, raw := range [][]byte{
		{0, 1, 0},    // missing max freq
		{0, 1, 0, 5}, // missing min norm
	} {
		data := segment.NewDataBytes(raw)
		if _, err := newChunkedIntDecoder(data, 1, nil, true, true); err == nil ||
			err.Error() != "integer chunk header truncated" {
			t.Fatalf("%v: error %v", raw, err)
		}
	}
	rv, err := newChunkedIntDecoder(segment.NewDataBytes([]byte{0, 1, 0, 5, 3}), 1, nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(rv.maxFreqs) != 1 || rv.maxFreqs[0] != 5 || rv.minNorms[0] != 3 {
		t.Fatalf("bounds %v %v", rv.maxFreqs, rv.minNorms)
	}
}

func TestCVC_IntDecoderReadErrors(t *testing.T) {
	data, path := cvcFileData(t, []byte{0, 1, 2, 0, 7})
	d, err := newChunkedIntDecoder(data, 1, nil, false, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Truncate(path, 1); err != nil {
		t.Fatal(err)
	}
	if err = d.loadChunk(0); err == nil {
		t.Fatal("loadChunk read past a truncated file")
	}
	if _, err = newChunkedIntDecoder(data, 1, nil, false, true); err == nil {
		t.Fatal("header read past a truncated file")
	}
}

func TestCVC_IntDecoderEmptyChunk(t *testing.T) {
	c := newChunkedIntCoder(1, 2)
	c.compact = true
	for _, doc := range []uint64{0, 2} {
		if err := c.Add(doc, doc+1); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	buf := bytes.NewBuffer([]byte{0})
	if _, err := c.Write(buf); err != nil {
		t.Fatal(err)
	}
	d, err := newChunkedIntDecoder(segment.NewDataBytes(buf.Bytes()), 1, nil, false, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, chunk := range []int{1, 0, 1, 2} {
		if err = d.loadChunk(chunk); err != nil {
			t.Fatal(err)
		}
		if chunk == 1 {
			if !d.isNil() || d.Len() != 0 {
				t.Fatalf("empty chunk has %d bytes", d.Len())
			}
			continue
		}
		v, err := d.readUvarint()
		if err != nil || v != uint64(chunk)+1 { // #nosec G115 -- small chunk numbers.
			t.Fatalf("chunk %d value %d: %v", chunk, v, err)
		}
	}
}

func TestCVC_IntDecoderCorruptChunks(t *testing.T) {
	garbage := []byte{0xff, 0xff, 0xff, 0xff}
	for _, tc := range []struct {
		name    string
		compact bool
		chunk   []byte
	}{
		{"s2", true, append([]byte{chunkS2}, garbage...)},
		{"s2 fixed", true, append([]byte{chunkS2Fixed}, garbage...)},
		{"legacy", false, garbage},
	} {
		raw := append([]byte{0, 1, byte(len(tc.chunk))}, tc.chunk...) // #nosec G115 -- a few bytes.
		d, err := newChunkedIntDecoder(segment.NewDataBytes(raw), 1, nil, false, tc.compact)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if err = d.loadChunk(0); err == nil {
			t.Fatalf("%s: corrupt chunk decoded", tc.name)
		}
	}
}

func TestCVC_SearchVectorsCancelled(t *testing.T) {
	s := vectorSegment(t,
		FakeDocument{vectorField(t, 1, 0)},
		FakeDocument{vectorField(t, 2, 0)},
	)
	query := []float32{1, 0}

	// canceled while skipping document 0: caught before document 1
	ctx, cancel := context.WithCancel(context.Background())
	_, err := s.SearchVectors(ctx, "vector", query, 1, vec.DotProduct, func(uint64) bool {
		cancel()
		return false
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("loop cancel error %v", err)
	}

	// canceled after accepting document 0: caught visiting its fields
	ctx, cancel = context.WithCancel(context.Background())
	_, err = s.SearchVectors(ctx, "vector", query, 1, vec.DotProduct, func(uint64) bool {
		cancel()
		return true
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("visit cancel error %v", err)
	}
}

func TestCVC_SearchVectorsStoredError(t *testing.T) {
	s := vectorSegment(t, FakeDocument{vectorField(t, 1, 0)})
	s.storedFieldChunkOffsets = s.storedFieldChunkOffsets[:1]
	_, err := s.SearchVectors(context.Background(), "vector", []float32{1, 0}, 1, vec.DotProduct, nil)
	if err == nil {
		t.Fatal("search succeeded with missing stored-field chunk offsets")
	}
}

func TestCVC_VectorHeapPop(t *testing.T) {
	h := &vectorHeap{}
	for _, m := range []vec.Match{{Number: 1, Score: 2}, {Number: 0, Score: 1}, {Number: 2, Score: 2}} {
		heap.Push(h, m)
	}
	want := []vec.Match{{Number: 0, Score: 1}, {Number: 2, Score: 2}, {Number: 1, Score: 2}}
	for i, w := range want {
		if got := heap.Pop(h).(vec.Match); got != w {
			t.Fatalf("pop %d = %v, want %v", i, got, w)
		}
	}
	if h.Len() != 0 {
		t.Fatalf("heap has %d left", h.Len())
	}
}
