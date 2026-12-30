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

package ice

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/blevesearch/vellum"
	segment "github.com/vcaesar/bluge_segment_api"

	"github.com/vcaesar/ice/compress"
)

var errCVSInjected = errors.New("cvs: injected fault")

// cvsFaultReaderAt serves b, failing only its failAt-th read (from 0).
type cvsFaultReaderAt struct {
	b      []byte
	calls  int
	failAt int
}

func (r *cvsFaultReaderAt) ReadAt(p []byte, off int64) (int, error) {
	call := r.calls
	r.calls++
	if call == r.failAt {
		return 0, errCVSInjected
	}
	if off >= int64(len(r.b)) {
		return 0, io.EOF
	}
	n := copy(p, r.b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// cvsReaderData is a reader backed segment.Data over r, which only
// segment.NewDataFile builds; its unexported fields are set by reflection.
func cvsReaderData(t *testing.T, r io.ReaderAt, size int) *segment.Data {
	t.Helper()
	d := new(segment.Data)
	v := reflect.ValueOf(d).Elem()
	rf, sz := v.FieldByName("r"), v.FieldByName("sz")
	if !rf.IsValid() || rf.Type() != reflect.TypeFor[io.ReaderAt]() || !sz.IsValid() || sz.Kind() != reflect.Int {
		t.Skip("segment.Data layout changed, cannot inject read faults")
	}
	reflect.NewAt(rf.Type(), unsafe.Pointer(rf.UnsafeAddr())).Elem().Set(reflect.ValueOf(r))
	reflect.NewAt(sz.Type(), unsafe.Pointer(sz.UnsafeAddr())).Elem().SetInt(int64(size))
	return d
}

// cvsFailWriter fails its failAt-th write (from 0) and every later one.
type cvsFailWriter struct {
	n, failAt int
}

func (w *cvsFailWriter) Write(p []byte) (int, error) {
	w.n++
	if w.n > w.failAt {
		return 0, errCVSInjected
	}
	return len(p), nil
}

// cvsWriteFaults runs write against writers failing from their k-th write
// on, k = 0, 1, ..., checking each run that hits the fault fails, and
// returns the number of writes of the first clean run.
func cvsWriteFaults(t *testing.T, write func(w io.Writer) error) int {
	t.Helper()
	for k := 0; k < 100; k++ {
		fw := &cvsFailWriter{failAt: k}
		err := write(fw)
		if fw.n <= k {
			if err != nil {
				t.Fatalf("clean run of %d writes: %v", fw.n, err)
			}
			return k
		}
		if !errors.Is(err, errCVSInjected) {
			t.Fatalf("write %d failed, got err %v", k, err)
		}
	}
	t.Fatal("no clean run")
	return 0
}

// cvsReadFaults loads b through readers failing their k-th read after the
// load, k = 0, 1, ..., and runs op on each segment, checking every run that
// hits the fault fails; it returns how many did.
func cvsReadFaults(t *testing.T, b []byte, op func(s *Segment) error) int {
	t.Helper()
	for k := 0; k < 1000; k++ {
		r := &cvsFaultReaderAt{b: b, failAt: -1}
		s, err := load(cvsReaderData(t, r, len(b)), DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		r.failAt = r.calls + k
		err = op(s)
		if r.calls <= r.failAt {
			if err != nil {
				t.Fatalf("clean run: %v", err)
			}
			return k
		}
		if err == nil {
			t.Fatalf("read %d after load failed, op passed", k)
		}
	}
	t.Fatal("no clean run")
	return 0
}

// cvsKindsSegment builds n documents holding a doc value field of every
// kind: _id (stored), price (numeric, a second value for even documents),
// tag (ordinal, from 40 documents) and body (chunked terms). Prices i/2 pair documents, so
// their terms have postings lists.
func cvsKindsSegment(t *testing.T, n int) *Segment {
	t.Helper()
	var docs []segment.Document
	for i := range n {
		d := &numericDoc{fields: []segment.Field{
			NewFakeField("_id", fmt.Sprintf("id%03d", i), true, false, true),
			NewFakeNumericField("price", int64(i/2)),
			NewFakeField("tag", []string{"red", "blue"}[i%2], true, false, true),
			NewFakeField("body", fmt.Sprintf("w%d x%d", i, i*7919), true, true, true),
		}}
		if i%2 == 0 {
			d.fields = append(d.fields, NewFakeNumericField("price", int64(-i-1)))
		}
		docs = append(docs, d)
	}
	seg, _, err := newWithChunkMode(docs, encodeNorm, defaultChunkMode, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	s := seg.(*Segment)
	// with few documents ordinals do not pay for tag
	if n >= 40 && (len(s.fieldNumCols) != 1 || len(s.fieldOrdCols) != 1 || len(s.fieldStoredDvs) != 1 || len(s.fieldDvReaders) != 1) {
		t.Fatalf("want one field of each doc value kind, got num %d ord %d stored %d terms %d",
			len(s.fieldNumCols), len(s.fieldOrdCols), len(s.fieldStoredDvs), len(s.fieldDvReaders))
	}
	return s
}

func cvsBytes(t *testing.T, s *Segment) []byte {
	t.Helper()
	var buf bytes.Buffer
	if _, err := s.WriteTo(&buf, nil); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func cvsFieldID(t *testing.T, s *Segment, field string) uint16 {
	t.Helper()
	id, ok := s.fieldsMap[field]
	if !ok {
		t.Fatalf("no field %s", field)
	}
	return id - 1
}

// cvsNumSegment is a segment over data whose only field, n, has the
// numeric column col and no dictionary.
func cvsNumSegment(data []byte, numDocs uint64, col *numericColumn) *Segment {
	col.field = "n"
	return &Segment{
		data:         segment.NewDataBytes(data),
		footer:       &footer{version: Version, numDocs: numDocs},
		fieldsMap:    map[string]uint16{"n": 1},
		fieldsInv:    []string{"n"},
		dictLocs:     []uint64{0},
		fieldNumCols: map[uint16]*numericColumn{0: col},
		fieldFSTs:    map[uint16]*vellum.FST{},
	}
}

type cvsTerm struct{ field, term string }

func (c cvsTerm) Field() string { return c.field }
func (c cvsTerm) Term() []byte  { return []byte(c.term) }

func TestCVS_SegmentAccessors(t *testing.T) {
	b := cvsBytes(t, cvsKindsSegment(t, 40))
	seg, err := Load(segment.NewDataBytes(b))
	if err != nil {
		t.Fatal(err)
	}
	s := seg.(*Segment)
	if s.Type() != Type || s.Version() != Version {
		t.Fatalf("type %q version %d", s.Type(), s.Version())
	}
	if s.NumDocs() != 40 || s.Count() != 40 {
		t.Fatalf("docs %d count %d", s.NumDocs(), s.Count())
	}
	if s.ChunkMode() != defaultChunkMode {
		t.Fatalf("chunk mode %d", s.ChunkMode())
	}
	if want := crc32.ChecksumIEEE(b[:len(b)-crcWidth]); s.CRC() != want {
		t.Fatalf("crc %x, want %x", s.CRC(), want)
	}
	dataLen := uint64(len(b) - footerLen) // #nosec G115 -- a segment is longer than its footer.
	if s.StoredIndexOffset() == 0 || s.StoredIndexOffset() > s.FieldsIndexOffset() ||
		s.DocValueOffset() >= s.FieldsIndexOffset() || s.FieldsIndexOffset() >= dataLen {
		t.Fatalf("offsets stored %d dv %d fields %d of %d", s.StoredIndexOffset(),
			s.DocValueOffset(), s.FieldsIndexOffset(), dataLen)
	}
	lo, hi := s.Timestamp()
	if uint64(lo) != s.DocTimeMin() || uint64(hi) != s.DocTimeMax() { // #nosec G115 -- the same bits, as New.
		t.Fatalf("timestamp %d-%d, footer %d-%d", lo, hi, s.DocTimeMin(), s.DocTimeMax())
	}
	if lo, hi = (&Segment{}).Timestamp(); lo != 0 || hi != 0 {
		t.Fatalf("timestamp without footer %d-%d", lo, hi)
	}
}

func TestCVS_WriteToFaults(t *testing.T) {
	s := cvsKindsSegment(t, 4)
	want := int64(s.data.Len() + footerLen)
	if n := cvsWriteFaults(t, func(w io.Writer) error {
		n, err := s.WriteTo(w, nil)
		if err == nil && n != want {
			return fmt.Errorf("wrote %d, want %d", n, want)
		}
		return err
	}); n != 2 {
		t.Fatalf("WriteTo made %d writes, want 2", n)
	}
}

func TestCVS_DictionaryUnknownField(t *testing.T) {
	s := cvsKindsSegment(t, 4)
	d, err := s.Dictionary("nope")
	if err != nil || d != emptyDictionary {
		t.Fatalf("dictionary %v, %v", d, err)
	}
}

func TestCVS_LoadShortAndUnknownKind(t *testing.T) {
	if _, err := Load(segment.NewDataBytes(make([]byte, footerLen-1))); err == nil ||
		!strings.Contains(err.Error(), "less than footer len") {
		t.Fatalf("short data: %v", err)
	}
	b := cvsBytes(t, cvsKindsSegment(t, 4))
	s, err := load(segment.NewDataBytes(b), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	pos := s.DocValueOffset()
	if b[pos] >= 0x80 {
		t.Fatalf("kind of field 0 is not one byte: %x", b[pos])
	}
	b[pos] = 9
	if _, err = load(segment.NewDataBytes(b), DefaultOptions()); err == nil ||
		!strings.Contains(err.Error(), "unknown doc value kind 9") {
		t.Fatalf("unknown kind: %v", err)
	}
}

// TestCVS_LoadReadFaults fails each read of a load in turn: the footer,
// fields index, stored chunk offsets and every doc value kind.
func TestCVS_LoadReadFaults(t *testing.T) {
	mem := cvsKindsSegment(t, 40)
	b := cvsBytes(t, mem)
	for k := 0; ; k++ {
		if k > 1000 {
			t.Fatal("no clean load")
		}
		r := &cvsFaultReaderAt{b: b, failAt: k}
		s, err := load(cvsReaderData(t, r, len(b)), DefaultOptions())
		if r.calls > k {
			if err == nil {
				t.Fatalf("read %d failed, load passed", k)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if k < 30 {
			t.Fatalf("load made only %d reads", k)
		}
		if !reflect.DeepEqual(s.fieldsInv, mem.fieldsInv) || s.NumDocs() != mem.NumDocs() {
			t.Fatalf("loaded fields %v docs %d", s.fieldsInv, s.NumDocs())
		}
		return
	}
}

// TestCVS_QueryReadFaults fails each read of segment operations in turn.
func TestCVS_QueryReadFaults(t *testing.T) {
	b := cvsBytes(t, cvsKindsSegment(t, 40))
	fields := []string{"price", "tag", "_id", "body"}
	ops := map[string]func(s *Segment) error{
		"VisitDocumentValues": func(s *Segment) error {
			dvr, _ := s.DocumentValueReader(fields)
			got := 0
			for doc := range s.NumDocs() {
				if err := dvr.VisitDocumentValues(doc, func(string, []byte) { got++ }); err != nil {
					return err
				}
			}
			// 60 prices, 40 tags, 40 ids, 80 body terms
			if got != 220 {
				return fmt.Errorf("visited %d values", got)
			}
			return nil
		},
		"VisitDocumentNumbers": func(s *Segment) error {
			dvr, _ := s.DocumentValueReader([]string{"price"})
			var sum int64
			for doc := range s.NumDocs() {
				if err := dvr.(*DocumentValueReader).VisitDocumentNumbers(doc, nil,
					func(_ string, v int64) { sum += v }); err != nil {
					return err
				}
			}
			if sum != 380-400 { // sum of i/2 less sum of i+1 for even i
				return fmt.Errorf("price sum %d", sum)
			}
			return nil
		},
		"DocsMatchingTerms": func(s *Segment) error {
			bm, err := s.DocsMatchingTerms([]segment.Term{cvsTerm{"tag", "red"}, cvsTerm{"body", "w1"}})
			if err == nil && bm.GetCardinality() != 21 {
				return fmt.Errorf("matched %d docs", bm.GetCardinality())
			}
			return err
		},
		"NumericRange": func(s *Segment) error {
			bm, ok, err := s.NumericRange("price", 0, 1000)
			if err == nil && (!ok || bm.GetCardinality() != 40) {
				return fmt.Errorf("range ok %v matched %v", ok, bm)
			}
			return err
		},
		"iterateStoredDocValues": func(s *Segment) error {
			n := 0
			err := s.iterateStoredDocValues("_id", nil, func(uint64, []byte) error { n++; return nil })
			if err == nil && n != 40 {
				return fmt.Errorf("visited %d ids", n)
			}
			return err
		},
		"Dictionary": func(s *Segment) error {
			_, err := s.Dictionary("body")
			return err
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			if n := cvsReadFaults(t, b, op); n == 0 {
				t.Fatal("op made no reads")
			}
		})
	}
}

func TestCVS_DocStoredErrors(t *testing.T) {
	old := &Segment{data: segment.NewDataBytes([]byte{0}), footer: &footer{version: versionNoStoredIndex - 1, numDocs: 1}}
	if _, _, err := old.docStored(3, nil); err == nil || !strings.Contains(err.Error(), "out of bounds") {
		t.Fatalf("old version doc past end: %v", err)
	}

	chunk := func(records []byte, numDocs uint64) *Segment {
		comp, err := compress.Compress(nil, records)
		if err != nil {
			t.Fatal(err)
		}
		s := &Segment{data: segment.NewDataBytes(comp), footer: &footer{version: Version, numDocs: numDocs},
			storedFieldChunkOffsets: []uint64{0, uint64(len(comp))}}
		s.initStoredChunkCache(0)
		return s
	}
	// one record: no meta, the one byte x
	s := chunk([]byte{0, 1, 'x'}, 2)
	if _, data, err := s.docStored(0, nil); err != nil || string(data) != "x" {
		t.Fatalf("doc 0: %q, %v", data, err)
	}
	if _, _, err := s.docStored(1, nil); err == nil || !strings.Contains(err.Error(), "missing from its chunk") {
		t.Fatalf("doc 1: %v", err)
	}
	// a record whose meta length runs past the chunk
	s = chunk([]byte{5}, 1)
	if _, _, err := s.docStored(0, nil); err == nil {
		t.Fatal("corrupt record passed")
	}
}

func TestCVS_NumericBlockMetaDecode(t *testing.T) {
	tooMany := binary.AppendUvarint(nil, maxNumericBlockValues+1)
	cases := []struct {
		name    string
		index   []byte
		dataLen uint64
		shifted bool
		err     string
	}{
		{"empty", nil, 0, true, "invalid uvarint"},
		{"too many", tooMany, 0, true, "invalid count"},
		{"no offset", []byte{1}, 0, true, "invalid uvarint"},
		{"no dense", []byte{1, 0}, 0, true, io.ErrUnexpectedEOF.Error()},
		{"no min", []byte{1, 0, 1}, 0, true, "invalid varint"},
		{"no max", []byte{1, 0, 1, 0}, 0, true, "invalid varint"},
		{"no width", []byte{1, 0, 1, 0, 0}, 0, true, io.ErrUnexpectedEOF.Error()},
		{"no shift", []byte{1, 0, 1, 0, 0, 0}, 0, true, io.ErrUnexpectedEOF.Error()},
		{"min over max", []byte{1, 0, 1, 8, 4, 1, 0}, 8, true, "corrupt block metadata"},
		{"empty block", []byte{0}, 0, true, ""},
		{"shifted", []byte{1, 0, 1, 0, 0, 0, 0}, 0, true, ""},
		{"unshifted", []byte{1, 0, 0, 0, 0, 0}, 0, false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var m numericBlockMeta
			index := tc.index
			err := m.decode(&index, tc.dataLen, tc.shifted)
			if tc.err == "" {
				if err != nil || len(index) != 0 {
					t.Fatalf("err %v, %d bytes left", err, len(index))
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("err %v, want %q", err, tc.err)
			}
		})
	}
}

func TestCVS_LoadNumericColumnCorruptBlock(t *testing.T) {
	// one block whose count is not followed by its offset
	data := append([]byte{1}, make([]byte, numericColumnTrailerLen)...)
	binary.BigEndian.PutUint64(data[1+8:], 1)
	s := &Segment{data: segment.NewDataBytes(data), footer: &footer{version: Version}}
	if _, err := s.loadNumericColumn("n", 0, uint64(len(data))); err == nil ||
		!strings.Contains(err.Error(), "numeric column n block 0") {
		t.Fatalf("corrupt block: %v", err)
	}
}

func TestCVS_NumericCursorLoadBlockErrors(t *testing.T) {
	cases := []struct {
		name string
		data []byte
		meta numericBlockMeta
		end  uint64
		err  string
	}{
		{"offset past data", []byte{0}, numericBlockMeta{count: 1, offset: 5}, 1, "out of range"},
		{"bad doc delta", []byte{0x80}, numericBlockMeta{count: 1, width: widthByte}, 1, "invalid uvarint"},
		{"short values", []byte{0}, numericBlockMeta{count: 1, width: widthByte}, 1, io.ErrUnexpectedEOF.Error()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col := &numericColumn{dataEnd: tc.end, blocks: []numericBlockMeta{tc.meta}}
			s := cvsNumSegment(tc.data, 1, col)
			c := newNumericColumnCursor(col)
			if err := c.loadBlock(s, 0); err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("err %v, want %q", err, tc.err)
			}
			if c.block != math.MaxUint64 {
				t.Fatalf("failed block cached as %d", c.block)
			}
			ok, err := s.VisitNumericColumn("n", func(uint64, int64) error { return nil })
			if !ok || err == nil {
				t.Fatalf("visit ok %v err %v", ok, err)
			}
		})
	}

	s := cvsKindsSegment(t, 4)
	c := newNumericColumnCursor(s.fieldNumCols[cvsFieldID(t, s, "price")])
	if err := c.loadBlock(s, 99); err != nil || len(c.vals) != 0 || c.block != 99 {
		t.Fatalf("block past column: err %v vals %v block %d", err, c.vals, c.block)
	}
}

func TestCVS_NumericFieldLookups(t *testing.T) {
	s := cvsKindsSegment(t, 4)
	visit := func(uint64, int64) error { return nil }
	visitBlocks := func(uint64, []uint64, []int64) error { return nil }
	for _, field := range []string{"nope", "tag"} {
		if ok, err := s.VisitNumericColumn(field, visit); ok || err != nil {
			t.Fatalf("VisitNumericColumn(%s) ok %v err %v", field, ok, err)
		}
		if ok, err := s.VisitNumericBlocks(field, visitBlocks); ok || err != nil {
			t.Fatalf("VisitNumericBlocks(%s) ok %v err %v", field, ok, err)
		}
		if bm, ok, err := s.NumericRange(field, 0, 1); bm != nil || ok || err != nil {
			t.Fatalf("NumericRange(%s) %v ok %v err %v", field, bm, ok, err)
		}
	}
	var docs []uint64
	ok, err := s.VisitNumericBlocks("price", func(_ uint64, d []uint64, _ []int64) error {
		docs = append(docs, d...)
		return nil
	})
	if !ok || err != nil || !reflect.DeepEqual(docs, []uint64{0, 0, 1, 2, 2, 3}) {
		t.Fatalf("price blocks ok %v err %v docs %v", ok, err, docs)
	}
}

func TestCVS_NumericRangeCorruptBlocks(t *testing.T) {
	cases := []struct {
		name    string
		data    []byte
		numDocs uint64
		meta    numericBlockMeta
		err     string
	}{
		{"bad block", []byte{0x80}, 2, numericBlockMeta{count: 1, min: 5, max: 5}, "invalid uvarint"},
		{"doc past end", []byte{5}, 2, numericBlockMeta{count: 1, min: 5, max: 5}, "past 2 documents"},
		{"dense past end", []byte{0}, 2, numericBlockMeta{count: 3, dense: true, min: 1, max: 1}, "past 2 documents"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			col := &numericColumn{dataEnd: uint64(len(tc.data)), blocks: []numericBlockMeta{tc.meta}}
			col.indexed.Store(indexedYes)
			s := cvsNumSegment(tc.data, tc.numDocs, col)
			if _, ok, err := s.NumericRange("n", 0, 10); ok || err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("ok %v err %v, want %q", ok, err, tc.err)
			}
		})
	}
}

func TestCVS_ColumnIndexed(t *testing.T) {
	// an empty block, then a dense one: the column holds doc 1024, the
	// field's dictionary (none) no document
	col := &numericColumn{dataEnd: 1, blocks: []numericBlockMeta{{}, {count: 1, dense: true}}}
	s := cvsNumSegment([]byte{0}, 2*numericBlockSize, col)
	for range 2 {
		if bm, ok, err := s.NumericRange("n", 0, 0); bm != nil || ok || err != nil {
			t.Fatalf("unindexed column: %v ok %v err %v", bm, ok, err)
		}
	}
	if col.indexed.Load() != indexedNo {
		t.Fatalf("indexed state %d", col.indexed.Load())
	}

	col = &numericColumn{dataEnd: 1, blocks: []numericBlockMeta{{count: 1, min: 0, max: 0}}}
	s = cvsNumSegment([]byte{0x80}, 1, col)
	if _, ok, err := s.NumericRange("n", 0, 0); ok || err == nil {
		t.Fatalf("corrupt sparse block: ok %v err %v", ok, err)
	}

	s = cvsNumSegment([]byte{0}, 1, &numericColumn{})
	s.dictLocs[0] = 100
	if _, ok, err := s.NumericRange("n", 0, 0); ok || err == nil || !strings.Contains(err.Error(), "out of bounds") {
		t.Fatalf("bad dictionary: ok %v err %v", ok, err)
	}
}

func TestCVS_NumericColumnWriterFaults(t *testing.T) {
	var want []byte
	n := cvsWriteFaults(t, func(w io.Writer) error {
		col := newNumericColumnWriter(10)
		if err := col.Add(0, 5); err != nil {
			return err
		}
		if err := col.Add(3, 9); err != nil {
			return err
		}
		var buf bytes.Buffer
		m, err := col.Write(io.MultiWriter(w, &buf))
		if err == nil && m != buf.Len() {
			return fmt.Errorf("wrote %d of %d bytes", m, buf.Len())
		}
		want = buf.Bytes()
		return err
	})
	if n != 3 {
		t.Fatalf("Write made %d writes, want 3", n)
	}
	s := &Segment{data: segment.NewDataBytes(want), footer: &footer{version: Version}}
	col, err := s.loadNumericColumn("n", 0, uint64(len(want)))
	if err != nil || len(col.blocks) != 1 || col.blocks[0].count != 2 || col.blocks[0].dense {
		t.Fatalf("round trip %+v, %v", col, err)
	}
}

func TestCVS_EncodeStoredFieldValuesFaults(t *testing.T) {
	for k := range 3 {
		calls := 0
		encode := func(uint64) (int, error) {
			calls++
			if calls > k {
				return 0, errCVSInjected
			}
			return 1, nil
		}
		if _, _, err := encodeStoredFieldValues(1, [][]byte{[]byte("ab")}, 0, encode, nil); !errors.Is(err, errCVSInjected) {
			t.Fatalf("encoder failing call %d: %v", k, err)
		}
	}
	var meta []uint64
	encode := func(v uint64) (int, error) { meta = append(meta, v); return 1, nil }
	curr, data, err := encodeStoredFieldValues(2, [][]byte{[]byte("ab"), []byte("c")}, 4, encode, []byte("z"))
	if err != nil || curr != 7 || string(data) != "zabc" || !reflect.DeepEqual(meta, []uint64{2, 4, 2, 2, 6, 1}) {
		t.Fatalf("curr %d data %q meta %v err %v", curr, data, meta, err)
	}
}

func TestCVS_WritePostingsFaults(t *testing.T) {
	coder := func(vals ...uint64) *chunkedIntCoder {
		c := newChunkedIntCoder(1024, 10)
		for doc := range uint64(2) {
			if err := c.Add(doc, vals...); err != nil {
				t.Fatal(err)
			}
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		return c
	}
	n := cvsWriteFaults(t, func(w io.Writer) error {
		off := coder(3, 4)
		off.nonZero = true
		offset, err := writePostings(roaring.BitmapOf(0, 1), coder(1, 2), coder(5, 6), off, nil,
			newCountHashWriter(w), make([]byte, binary.MaxVarintLen64))
		if err == nil && offset == 0 {
			return errors.New("no postings offset")
		}
		return err
	})
	// two writes per chunked coder, the header, the documents' size and list
	if n != 9 {
		t.Fatalf("writePostings made %d writes, want 9", n)
	}
}

func TestCVS_WriteDocsAndRoaringFaults(t *testing.T) {
	big := roaring.New()
	big.AddRange(0, 5000)
	cases := []struct {
		name   string
		bm     *roaring.Bitmap
		writes int // the size, then the list or the roaring bitmap's header and containers
	}{
		{"list", roaring.BitmapOf(1, 5), 2},
		{"roaring", big, 3},
	}
	for _, tc := range cases {
		bm := tc.bm
		t.Run(tc.name, func(t *testing.T) {
			var scratch []byte
			if n := cvsWriteFaults(t, func(w io.Writer) error { return writeDocs(w, bm, &scratch) }); n != tc.writes {
				t.Fatalf("writeDocs made %d writes, want %d", n, tc.writes)
			}
			buf := make([]byte, binary.MaxVarintLen64)
			if n := cvsWriteFaults(t, func(w io.Writer) error {
				var out bytes.Buffer
				tw, err := writeRoaringWithLen(bm, io.MultiWriter(w, &out), buf)
				if err == nil && tw != out.Len() {
					return fmt.Errorf("wrote %d of %d bytes", tw, out.Len())
				}
				return err
			}); n != 2 {
				t.Fatalf("writeRoaringWithLen made %d writes, want 2", n)
			}
		})
	}
}

func TestCVS_PersistFieldsFaults(t *testing.T) {
	fieldsInv := []string{"a", "bb"}
	docs, freqs := map[uint16]uint64{0: 3, 1: 4}, map[uint16]uint64{0: 5, 1: 6}
	n := cvsWriteFaults(t, func(w io.Writer) error {
		var out bytes.Buffer
		rv, err := persistFields(fieldsInv, docs, freqs, newCountHashWriter(io.MultiWriter(w, &out)), []uint64{0, 7})
		if err == nil && rv != uint64(out.Len()-2*fileAddrWidth) { // #nosec G115 -- the index follows the fields.
			return fmt.Errorf("fields index at %d of %d bytes", rv, out.Len())
		}
		return err
	})
	// per field: dict loc and name length, name, docs and freqs; then the index
	if n != 12 {
		t.Fatalf("persistFields made %d writes, want 12", n)
	}
}

func TestCVS_PersistFooterFaults(t *testing.T) {
	f := &footer{numDocs: 3, storedIndexOffset: 11, fieldsIndexOffset: 22, docValueOffset: 33,
		chunkMode: 1024, docTimeMin: 44, docTimeMax: 55, version: Version}
	var out bytes.Buffer
	if n := cvsWriteFaults(t, func(w io.Writer) error {
		out.Reset()
		return persistFooter(f, io.MultiWriter(w, &out))
	}); n != 9 {
		t.Fatalf("persistFooter made %d writes, want 9", n)
	}
	b := out.Bytes()
	got, err := parseFooter(segment.NewDataBytes(b))
	if err != nil {
		t.Fatal(err)
	}
	want := *f
	want.crc = crc32.ChecksumIEEE(b[:footerLen-crcWidth])
	if *got != want {
		t.Fatalf("footer %+v, want %+v", *got, want)
	}
	// parseFooter rejects versions it cannot read
	binary.BigEndian.PutUint32(b[footerLen-crcWidth-verWidth:], Version+1)
	if _, err = parseFooter(segment.NewDataBytes(b)); err == nil {
		t.Fatal("future version accepted")
	}
}

func TestCVS_TermDvWriterErrors(t *testing.T) {
	newWriter := func() *termDvWriter {
		w, err := newTermDvWriter(2)
		if err != nil {
			t.Fatal(err)
		}
		for doc, term := range []string{"a", "b"} {
			if err = w.Add(uint64(doc), append([]byte(term), termSeparator)); err != nil {
				t.Fatal(err)
			}
		}
		return w
	}
	var out bytes.Buffer
	kind, start, end, err := newWriter().Write(newCountHashWriter(&out))
	// #nosec G115 -- bytes.Buffer.Len() is nonnegative.
	if err != nil || kind != dvKindTerms && kind != dvKindOrdinal || start != 0 || end != uint64(out.Len()) {
		t.Fatalf("kind %d range %d-%d of %d, err %v", kind, start, end, out.Len(), err)
	}
	if _, _, _, err = newWriter().Write(newCountHashWriter(&cvsFailWriter{})); !errors.Is(err, errCVSInjected) {
		t.Fatalf("failing writer: %v", err)
	}
	w := newWriter()
	w.docs[1] = numericBlockSize // past the column's one block
	if _, _, _, err = w.Write(newCountHashWriter(&out)); err == nil || !strings.Contains(err.Error(), "beyond") {
		t.Fatalf("ordinal past numDocs: %v", err)
	}
}

// cvsOrdinalBytes is the ordinal doc values of docs 0 and 1 holding terms
// a and b.
func cvsOrdinalBytes(t *testing.T) []byte {
	t.Helper()
	w := &termDvWriter{numDocs: 2, ids: map[string]uint16{"a": 0, "b": 1}, terms: []string{"a", "b"},
		docs: []uint32{0, 1}, vals: []uint16{0, 1}}
	var out bytes.Buffer
	if err := w.writeOrdinals(&out); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestCVS_LoadOrdinalColumnCorrupt(t *testing.T) {
	valid := cvsOrdinalBytes(t)
	trailer := len(valid) - ordinalTrailerLen
	colLen := binary.BigEndian.Uint64(valid[trailer:])
	cases := []struct {
		name            string
		colLen, nTerms  uint64
		start, endTrunc uint64
		err             string
	}{
		{"valid", colLen, 2, 0, 0, ""},
		{"short range", colLen, 2, uint64(len(valid)) - 4, 0, "invalid ordinal doc value range"},
		{"column too long", 1 << 40, 2, 0, 0, "invalid ordinal doc values"},
		{"column too short", 3, 2, 0, 0, "invalid numeric column range"},
		{"missing term", colLen, 3, 0, 0, "invalid ordinal doc value term"},
		{"ordinal past terms", colLen, 1, 0, 0, "ordinal out of range"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := bytes.Clone(valid)
			binary.BigEndian.PutUint64(b[trailer:], tc.colLen)
			binary.BigEndian.PutUint64(b[trailer+8:], tc.nTerms)
			s := &Segment{data: segment.NewDataBytes(b), footer: &footer{version: Version}}
			ords, err := s.loadOrdinalColumn("f", tc.start, uint64(len(b)))
			if tc.err == "" {
				if err != nil || len(ords.terms) != 2 || string(ords.terms[1]) != "b" {
					t.Fatalf("terms %v err %v", ords, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("err %v, want %q", err, tc.err)
			}
		})
	}
}

func TestCVS_DocValueVisitorErrors(t *testing.T) {
	s := cvsKindsSegment(t, 40)
	stop := func(uint64, []byte) error { return errCVSInjected }
	if err := s.fieldOrdCols[cvsFieldID(t, s, "tag")].iterate(s, stop); !errors.Is(err, errCVSInjected) {
		t.Fatalf("ordinal iterate: %v", err)
	}
	if err := s.fieldDvReaders[cvsFieldID(t, s, "body")].iterateAllDocValues(s, stop); !errors.Is(err, errCVSInjected) {
		t.Fatalf("terms iterate: %v", err)
	}
	if err := s.iterateStoredDocValues("_id", nil, stop); !errors.Is(err, errCVSInjected) {
		t.Fatalf("stored iterate: %v", err)
	}
	var got []string
	err := s.visitStoredDocValue(&visitDocumentCtx{}, 3, "tag", func(_ string, v []byte) { got = append(got, string(v)) })
	if err != nil || !reflect.DeepEqual(got, []string{"blue"}) {
		t.Fatalf("stored tag of doc 3: %v, %v", got, err)
	}
}

func TestCVS_StoredDocValueCheck(t *testing.T) {
	var v storedDocValue
	v.check(NewFakeField("_id", "a", true, false, true))
	if !v.ok() {
		t.Fatal("single stored term rejected")
	}
	v.check(&FakeNumericField{FakeField: &FakeField{N: "_id", V: []byte("1"), S: true, DV: true}, num: 1})
	if v.ok() || !v.bad {
		t.Fatal("numeric field accepted")
	}
	v.check(NewFakeField("_id", "b", true, false, true))
	if v.ok() {
		t.Fatal("rejection undone")
	}
}

func TestCVS_DocValueReaderCorruptChunks(t *testing.T) {
	ab, err := compress.Compress(nil, []byte("ab"))
	if err != nil {
		t.Fatal(err)
	}
	garbage := []byte{0xff, 0xff, 0xff}
	cases := []struct {
		name   string
		data   []byte
		offset uint64
		err    string
	}{
		{"chunk past data", []byte{0}, 1 << 20, "out of range"},
		{"bad compression", append([]byte{1, 0, 3}, garbage...), 6, ""},
		{"offset past data", append([]byte{1, 0, 10}, ab...), uint64(3 + len(ab)), "exceeds uncompressed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &Segment{data: segment.NewDataBytes(tc.data), footer: &footer{version: Version}}
			di := &docValueReader{field: "f", chunkOffsets: []uint64{tc.offset}}
			err := di.iterateAllDocValues(s, func(uint64, []byte) error { return nil })
			if err == nil || !strings.Contains(err.Error(), tc.err) {
				t.Fatalf("err %v, want %q", err, tc.err)
			}
		})
	}
	di := &docValueReader{field: "f", curChunkHeader: []metaData{{DocDvOffset: 3}}, curChunkData: garbage}
	if err := di.visitDocValues(0, func(string, []byte) {}); err == nil {
		t.Fatal("corrupt chunk decompressed")
	}
}
