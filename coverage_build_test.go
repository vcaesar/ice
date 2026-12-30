//  Copyright (c) 2026 The Ice Authors.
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
	"errors"
	"fmt"
	"io"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/blevesearch/vellum"
	segment "github.com/vcaesar/bluge_segment_api"
)

var errCVB = errors.New("cvb: injected write failure")

// cvbFailWriter discards what it is written and fails its failAt-th Write
// (1-based) and every later one; with closeCh set it closes closeCh at the
// failAt-th Write instead of failing. failAt 0 never fails.
type cvbFailWriter struct {
	calls, failAt int
	closeCh       chan struct{}
}

func (w *cvbFailWriter) Write(p []byte) (int, error) {
	w.calls++
	if w.failAt == 0 || w.calls < w.failAt {
		return len(p), nil
	}
	if w.closeCh != nil {
		if w.calls == w.failAt {
			close(w.closeCh)
		}
		return len(p), nil
	}
	return 0, errCVB
}

// cvbDoc keeps typed fields (numeric, custom lengths) in EachField.
type cvbDoc []segment.Field

func (d cvbDoc) Analyze()         {}
func (d cvbDoc) Timestamp() int64 { return 0 }
func (d cvbDoc) EachField(vf segment.VisitField) {
	for _, f := range d {
		vf(f)
	}
}

// cvbLenField overrides the field length FakeField derives from its terms.
type cvbLenField struct {
	*FakeField
	n int
}

func (f cvbLenField) Length() int { return f.n }

// cvbSetVersion writes segments as ver until the test ends.
func cvbSetVersion(t *testing.T, ver uint32) {
	prev := writeVersion
	writeVersion = ver
	t.Cleanup(func() { writeVersion = prev })
}

// cvbSetParallel makes batches of two or more documents take the parallel paths,
// with several procs whatever GOMAXPROCS the tests run with.
func cvbSetParallel(t *testing.T) {
	prev, prevProcs := parallelPostingsMinDocs, runtime.GOMAXPROCS(4)
	parallelPostingsMinDocs = 2
	t.Cleanup(func() { parallelPostingsMinDocs = prev; runtime.GOMAXPROCS(prevProcs) })
}

// cvbDocs returns n documents with stored, located, term doc valued,
// composite and price fields; price is a numeric column when numeric, else
// term doc values; repeat adds a field repeated within each document.
func cvbDocs(prefix string, n int, numeric, repeat bool) []segment.Document {
	tags := []string{"red", "green", "blue"}
	docs := make([]segment.Document, 0, n)
	for i := range n {
		d := cvbDoc{
			NewFakeField("_id", fmt.Sprintf("%s%03d", prefix, i), true, false, false),
			NewFakeField("body", fmt.Sprintf("alpha beta w%d alpha", i), true, true, true),
			fakeTermField("tag", []byte(tags[i%len(tags)])),
			&FakeField{N: "_all", T: []*FakeTerm{{T: "alpha", F: 1,
				L: []*FakeLocation{{F: "body", P: 1, S: 0, E: 5}}}}},
		}
		if numeric {
			d = append(d, NewFakeNumericField("price", int64(i)))
		} else {
			d = append(d, fakeTermField("price", prefixCodedInt64(int64(i))))
		}
		if repeat {
			d = append(d, NewFakeField("rep", "x y", true, true, false),
				NewFakeField("rep", "y z", true, true, false))
		}
		docs = append(docs, d)
	}
	return docs
}

func cvbNew(t *testing.T, docs []segment.Document) *Segment {
	t.Helper()
	seg, _, err := newWithChunkMode(docs, encodeNorm, defaultChunkMode, DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	return seg.(*Segment)
}

func cvbBitmap(docs ...uint32) *roaring.Bitmap {
	if len(docs) == 0 {
		return nil
	}
	return roaring.BitmapOf(docs...)
}

// cvbSweep runs op once to count its writes, then once failing each write,
// and once closing closeCh at each write: every failure must surface as
// errCVB, every closure as segment.ErrClosed or a completed run.
func cvbSweep(t *testing.T, op func(w io.Writer, closeCh chan struct{}) error) {
	t.Helper()
	probe := &cvbFailWriter{}
	if err := op(probe, nil); err != nil {
		t.Fatalf("clean run: %v", err)
	}
	if probe.calls == 0 {
		t.Fatal("op wrote nothing")
	}
	closed := 0
	for k := 1; k <= probe.calls; k++ {
		if err := op(&cvbFailWriter{failAt: k}, nil); !errors.Is(err, errCVB) {
			t.Fatalf("write %d of %d failed with %v, want errCVB", k, probe.calls, err)
		}
		ch := make(chan struct{})
		err := op(&cvbFailWriter{failAt: k, closeCh: ch}, ch)
		switch {
		case errors.Is(err, segment.ErrClosed):
			closed++
		case err != nil:
			t.Fatalf("close at write %d: %v", k, err)
		}
	}
	if closed == 0 {
		t.Fatal("closing mid-run never stopped it")
	}
}

func cvbMergeOp(segs []*Segment, drops []*roaring.Bitmap, chunkMode uint32) func(io.Writer, chan struct{}) error {
	return func(w io.Writer, closeCh chan struct{}) error {
		_, _, err := mergeSegmentBasesWriter(segs, drops, w, chunkMode, closeCh)
		return err
	}
}

// cvbMergeCases are merges reaching the copy and remap stored paths,
// numeric and mixed numeric/term doc values, and a numeric field another
// segment indexes without doc values.
func cvbMergeCases(t *testing.T) map[string]func(io.Writer, chan struct{}) error {
	a1 := cvbNew(t, cvbDocs("a", 5, true, true))
	a2 := cvbNew(t, cvbDocs("b", 4, true, true))
	terms := cvbNew(t, cvbDocs("c", 4, false, false))
	plain := cvbNew(t, []segment.Document{cvbDoc{
		NewFakeField("_id", "p0", true, false, false),
		&FakeField{N: "price", T: []*FakeTerm{{T: string(prefixCodedInt64(7)), F: 1}}},
	}})
	return map[string]func(io.Writer, chan struct{}) error{
		"copy":     cvbMergeOp([]*Segment{a1, a2}, []*roaring.Bitmap{nil, nil}, defaultChunkMode),
		"mixed":    cvbMergeOp([]*Segment{a1, terms}, []*roaring.Bitmap{cvbBitmap(1, 3), cvbBitmap(0)}, defaultChunkMode),
		"numPlain": cvbMergeOp([]*Segment{plain, a1}, []*roaring.Bitmap{nil, cvbBitmap(2)}, legacyChunkMode),
	}
}

func TestCVB_MergeWriteFailures(t *testing.T) {
	for name, op := range cvbMergeCases(t) {
		t.Run(name, func(t *testing.T) { cvbSweep(t, op) })
	}
}

func TestCVB_MergeWriteFailuresLegacy(t *testing.T) {
	cvbSetVersion(t, versionS2Chunks)
	for name, op := range cvbMergeCases(t) {
		t.Run(name, func(t *testing.T) { cvbSweep(t, op) })
	}
}

func TestCVB_MergeLegacyTermDocValues(t *testing.T) {
	cvbSetVersion(t, versionS2Chunks)
	a := cvbNew(t, cvbDocs("a", 3, false, false))
	b := cvbNew(t, cvbDocs("b", 2, false, false))
	var buf bytes.Buffer
	_, _, err := mergeSegmentBasesWriter([]*Segment{a, b}, []*roaring.Bitmap{cvbBitmap(0), nil}, &buf, defaultChunkMode, nil)
	if err != nil {
		t.Fatal(err)
	}
	seg, err := Load(segment.NewDataBytes(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	s := seg.(*Segment)
	if s.Count() != 4 || s.footer.version != versionS2Chunks {
		t.Fatalf("count %d version %d", s.Count(), s.footer.version)
	}
	if got := dvKindOf(s, "price"); got != "terms" {
		t.Fatalf("price doc values %s, want terms", got)
	}
}

func TestCVB_MergeChunkModeInvalid(t *testing.T) {
	a := cvbNew(t, cvbDocs("a", 3, true, false))
	_, _, err := mergeSegmentBasesWriter([]*Segment{a}, []*roaring.Bitmap{nil}, io.Discard, 2000, nil)
	if err == nil || !strings.Contains(err.Error(), "unknown chunk mode") {
		t.Fatalf("err %v, want unknown chunk mode", err)
	}
}

func TestCVB_MergeClosedUpFront(t *testing.T) {
	a := cvbNew(t, cvbDocs("a", 2, true, false))
	ch := make(chan struct{})
	close(ch)
	w := &cvbFailWriter{}
	_, _, err := mergeSegmentBasesWriter([]*Segment{a}, []*roaring.Bitmap{nil}, w, defaultChunkMode, ch)
	if !errors.Is(err, segment.ErrClosed) || w.calls != 0 {
		t.Fatalf("err %v after %d writes", err, w.calls)
	}
}

func TestCVB_MergeDropCountExceeds(t *testing.T) {
	a := cvbNew(t, cvbDocs("a", 2, true, false))
	_, _, err := mergeSegmentBasesWriter([]*Segment{a}, []*roaring.Bitmap{cvbBitmap(0, 1, 2)}, io.Discard, defaultChunkMode, nil)
	if err == nil {
		t.Fatal("dropping more documents than the segment holds merged")
	}
}

func TestCVB_MergeTooManyFields(t *testing.T) {
	half := math.MaxUint16/2 + 1
	segs := make([]*Segment, 2)
	for i := range segs {
		fields := make([]string, half)
		for j := range fields {
			fields[j] = fmt.Sprintf("f%d_%d", i, j)
		}
		segs[i] = &Segment{fieldsInv: fields, footer: &footer{}}
	}
	_, _, err := mergeSegmentBasesWriter(segs, []*roaring.Bitmap{nil, nil}, io.Discard, defaultChunkMode, nil)
	if err == nil {
		t.Fatal("merged more fields than uint16 field IDs hold")
	}
}

// cvbOtherSegment is a segment.Segment of another implementation.
type cvbOtherSegment struct{ segment.Segment }

func TestCVB_MergeForeignSegmentPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("merging a foreign segment did not panic")
		}
	}()
	m := Merge([]segment.Segment{cvbOtherSegment{}}, []*roaring.Bitmap{nil}, 64)
	_, _ = m.WriteTo(io.Discard, nil)
}

func TestCVB_MergerWriteTo(t *testing.T) {
	a := cvbNew(t, cvbDocs("a", 3, true, false))
	b := cvbNew(t, cvbDocs("b", 2, true, false))
	segs := []segment.Segment{a, b}
	drops := []*roaring.Bitmap{cvbBitmap(1), nil}

	var buf bytes.Buffer
	m := Merge(segs, drops, 1<<10)
	n, err := m.WriteTo(&buf, nil)
	if err != nil || n != int64(buf.Len()) {
		t.Fatalf("n %d of %d bytes, err %v", n, buf.Len(), err)
	}
	want := [][]uint64{{0, docDropped, 1}, {2, 3}}
	if got := m.(*Merger).DocumentNumbers(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("doc numbers %v, want %v", got, want)
	}
	seg, err := Load(segment.NewDataBytes(buf.Bytes()))
	if err != nil || seg.Count() != 4 {
		t.Fatalf("merged segment: %v", err)
	}

	// a buffer holding the whole segment fails on Flush, a small one while merging
	for _, size := range []int{1 << 20, 16} {
		m := Merge(segs, drops, size)
		if _, err := m.WriteTo(&cvbFailWriter{failAt: 1}, nil); !errors.Is(err, errCVB) {
			t.Fatalf("buffer %d: err %v, want errCVB", size, err)
		}
	}
}

func TestCVB_MergeEmptyStoredSegment(t *testing.T) {
	empty := cvbNew(t, nil)
	ids := cvbNew(t, []segment.Document{cvbDoc{NewFakeField("_id", "x", true, false, false)}})
	var buf bytes.Buffer
	nums, _, err := mergeSegmentBasesWriter([]*Segment{empty, ids}, []*roaring.Bitmap{nil, nil}, &buf, defaultChunkMode, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(nums) != 2 || len(nums[0]) != 0 || fmt.Sprint(nums[1]) != "[0]" {
		t.Fatalf("doc numbers %v", nums)
	}
	seg, err := Load(segment.NewDataBytes(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	var id string
	if err := seg.VisitStoredFields(0, func(_ string, value []byte) bool {
		id = string(value)
		return true
	}); err != nil || id != "x" {
		t.Fatalf("stored _id %q, err %v", id, err)
	}
}

func TestCVB_AllNumericColumnsSkipsAbsentField(t *testing.T) {
	a := cvbNew(t, cvbDocs("a", 2, true, false))
	other := cvbNew(t, []segment.Document{cvbDoc{NewFakeField("_id", "x", true, false, false)}})
	if !allNumericColumns([]*Segment{other, a}, "price") {
		t.Fatal("a segment without the field kept price from being numeric")
	}
	if allNumericColumns([]*Segment{other}, "price") {
		t.Fatal("no segment holds price, yet numeric")
	}
}

// cvbConvert runs New's convert writing to w.
func cvbConvert(docs []segment.Document, w io.Writer, chunkMode uint32, beforePlace func() error) error {
	s := &interim{}
	s.initVisitors()
	s.normCalc, s.results, s.chunkMode, s.w = encodeNorm, docs, chunkMode, newCountHashWriter(w)
	s.beforePlace = beforePlace
	f, _, _, err := s.convert()
	if err != nil {
		return err
	}
	// the fields index, an address per field, is written last
	want := uint64(s.w.Count() - len(s.FieldsInv)*fileAddrWidth) // #nosec G115 -- the index is within the output.
	if f.fieldsIndexOffset != want {
		return fmt.Errorf("fields index at %d, want %d", f.fieldsIndexOffset, want)
	}
	return nil
}

// cvbSweepWrites is cvbSweep without the closure runs.
func cvbSweepWrites(t *testing.T, op func(io.Writer) error) {
	t.Helper()
	probe := &cvbFailWriter{}
	if err := op(probe); err != nil {
		t.Fatalf("clean run: %v", err)
	}
	for k := 1; k <= probe.calls; k++ {
		if err := op(&cvbFailWriter{failAt: k}); !errors.Is(err, errCVB) {
			t.Fatalf("write %d of %d failed with %v, want errCVB", k, probe.calls, err)
		}
	}
}

func TestCVB_NewWriteFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ver      uint32
		parallel bool
		repeat   bool
	}{
		{"serial", Version, false, true},
		{"parallel", Version, true, false},
		{"legacy", versionS2Chunks, false, true},
		{"legacyParallel", versionS2Chunks, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cvbSetVersion(t, tc.ver)
			if tc.parallel {
				cvbSetParallel(t)
			}
			docs := cvbDocs("d", 6, true, tc.repeat)
			docs = append(docs, cvbDocs("t", 3, false, tc.repeat)...)
			cvbSweepWrites(t, func(w io.Writer) error {
				return cvbConvert(docs, w, defaultChunkMode, nil)
			})
		})
	}
}

func TestCVB_NewBeforePlaceError(t *testing.T) {
	docs := cvbDocs("d", 3, true, false)
	err := cvbConvert(docs, io.Discard, defaultChunkMode, func() error { return errCVB })
	if !errors.Is(err, errCVB) {
		t.Fatalf("err %v, want errCVB", err)
	}
}

func TestCVB_NewChunkModeInvalid(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		t.Run(fmt.Sprint(parallel), func(t *testing.T) {
			if parallel {
				cvbSetParallel(t)
			}
			_, _, err := newWithChunkMode(cvbDocs("d", 3, true, false), encodeNorm, 2000, DefaultOptions())
			if err == nil || !strings.Contains(err.Error(), "unknown chunk mode") {
				t.Fatalf("err %v, want unknown chunk mode", err)
			}
		})
	}
}

func cvbBuilderStored(docs []segment.Document, w io.Writer) error {
	b := NewBuilder(encodeNorm)
	for _, d := range docs {
		if err := b.Add(d); err != nil {
			return err
		}
	}
	order, gid := b.fieldOrder()
	var br bytes.Buffer
	s := b.newInterim(order, &br)
	s.w = newCountHashWriter(w)
	_, _, err := b.writeStored(s, gid)
	return err
}

func TestCVB_BuilderStoredWriteFailures(t *testing.T) {
	for _, ver := range []uint32{Version, versionS2Chunks} {
		t.Run(fmt.Sprint(ver), func(t *testing.T) {
			cvbSetVersion(t, ver)
			docs := cvbDocs("d", 5, true, true)
			cvbSweepWrites(t, func(w io.Writer) error { return cvbBuilderStored(docs, w) })
		})
	}
}

func TestCVB_BuilderLegacyMatchesNew(t *testing.T) {
	cvbSetVersion(t, versionS2Chunks)
	docs := cvbDocs("d", 6, true, true)
	if !bytes.Equal(builderBytes(t, docs), newBytes(t, docs)) {
		t.Fatal("version 8 Builder segment differs from New's")
	}
}

// cvbIDDocs returns n documents with a stored _id and a stored value, more
// than a stored-field chunk holds when n exceeds 128.
func cvbIDDocs(prefix string, n int) []segment.Document {
	docs := make([]segment.Document, 0, n)
	for i := range n {
		docs = append(docs, cvbDoc{
			NewFakeField("_id", fmt.Sprintf("%s%04d", prefix, i), true, false, false),
			NewFakeField("v", fmt.Sprintf("value %d", i), true, false, false),
		})
	}
	return docs
}

// TestCVB_FullChunkWriteFailures fails and closes merges, New and Build as
// full stored-field chunks are flushed, between segments and documents.
func TestCVB_FullChunkWriteFailures(t *testing.T) {
	docs := cvbIDDocs("a", 130)
	a, b := cvbNew(t, docs), cvbNew(t, cvbIDDocs("b", 130))
	t.Run("mergeCopy", func(t *testing.T) {
		cvbSweep(t, cvbMergeOp([]*Segment{a, b}, []*roaring.Bitmap{nil, nil}, defaultChunkMode))
	})
	t.Run("mergeRemap", func(t *testing.T) {
		cvbSweep(t, cvbMergeOp([]*Segment{a, b}, []*roaring.Bitmap{cvbBitmap(3), cvbBitmap(0)}, defaultChunkMode))
	})
	t.Run("new", func(t *testing.T) {
		cvbSweepWrites(t, func(w io.Writer) error { return cvbConvert(docs, w, defaultChunkMode, nil) })
	})
	t.Run("builder", func(t *testing.T) {
		cvbSweepWrites(t, func(w io.Writer) error { return cvbBuilderStored(docs, w) })
	})
}

// cvbBroken returns a fresh merge input whose in-memory state mutate breaks.
func cvbBroken(t *testing.T, numeric bool, mutate func(s *Segment)) *Segment {
	t.Helper()
	s := cvbNew(t, cvbDocs("x", 32, numeric, false))
	mutate(s)
	return s
}

func cvbFieldID(s *Segment, field string) uint16 { return s.fieldsMap[field] - 1 }

// TestCVB_MergeCorruptInputs merges segments whose dictionaries, stored
// fields, postings and doc values point outside their data: each merge
// must fail rather than write a segment.
func TestCVB_MergeCorruptInputs(t *testing.T) {
	var fstBuf bytes.Buffer
	fb, err := vellum.New(&fstBuf, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = fb.Insert([]byte("alpha"), 1<<40); err != nil {
		t.Fatal(err)
	}
	if err = fb.Close(); err != nil {
		t.Fatal(err)
	}
	badFST, err := vellum.Load(fstBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	pastEnd := func(s *Segment) uint64 { return uint64(s.data.Len()) + 64 } // #nosec G115 -- a small length.

	for _, tc := range []struct {
		name    string
		numeric bool
		drops   bool
		other   bool // merge with a term doc valued price
		mutate  func(s *Segment)
	}{
		{"dictionary", true, false, false, func(s *Segment) { s.dictLocs[cvbFieldID(s, "body")] = pastEnd(s) }},
		{"postings", true, false, false, func(s *Segment) { s.fieldFSTs[cvbFieldID(s, "body")] = badFST }},
		{"storedCopy", true, false, false, func(s *Segment) { s.storedFieldChunkOffsets[1] = pastEnd(s) }},
		{"storedRemap", true, true, false, func(s *Segment) { s.storedFieldChunkOffsets[1] = pastEnd(s) }},
		{"numeric", true, false, false, func(s *Segment) { s.fieldNumCols[cvbFieldID(s, "price")].dataLoc = pastEnd(s) }},
		{"numericAsTerms", true, false, true, func(s *Segment) { s.fieldNumCols[cvbFieldID(s, "price")].dataLoc = pastEnd(s) }},
		{"ordinal", false, false, false, func(s *Segment) { s.fieldOrdCols[cvbFieldID(s, "tag")].terms = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			segs := []*Segment{cvbBroken(t, tc.numeric, tc.mutate)}
			drops := []*roaring.Bitmap{nil}
			if tc.drops {
				drops[0] = cvbBitmap(1)
			}
			if tc.other {
				segs, drops = append(segs, cvbNew(t, cvbDocs("o", 2, false, false))), append(drops, nil)
			}
			w := &cvbFailWriter{}
			if _, _, err := mergeSegmentBasesWriter(segs, drops, w, defaultChunkMode, nil); err == nil {
				t.Fatalf("merged a corrupt segment into %d writes", w.calls)
			}
		})
	}
}

func TestCVB_NewInvalidDocuments(t *testing.T) {
	neg := func(name string) *FakeField {
		return &FakeField{N: name, T: []*FakeTerm{{T: "bad", F: -1}, {T: "ok", F: 1}}}
	}
	negLoc := func(name string) *FakeField {
		return &FakeField{N: name, T: []*FakeTerm{{T: "t", F: 2,
			L: []*FakeLocation{{P: -1}, {P: 2, S: 1, E: 2}}}}}
	}
	id := func(v string) *FakeField { return NewFakeField("_id", v, true, false, false) }
	for _, tc := range []struct {
		name     string
		parallel bool
		doc      func(i int) segment.Document
		want     string
	}{
		{"negFreq", false, func(i int) segment.Document { return cvbDoc{id(fmt.Sprint(i)), neg("a"), neg("b")} },
			"negative term frequency"},
		{"negLoc", false, func(i int) segment.Document { return cvbDoc{id(fmt.Sprint(i)), negLoc("a")} },
			"negative term location"},
		{"rollupNegFreq", false, func(i int) segment.Document { return cvbDoc{id(fmt.Sprint(i)), neg("a"), neg("a")} },
			"negative term frequency"},
		{"rollupNegLoc", false, func(i int) segment.Document { return cvbDoc{id(fmt.Sprint(i)), negLoc("a"), negLoc("a")} },
			"negative term location"},
		{"parallelNegLength", true, func(i int) segment.Document {
			return cvbDoc{id(fmt.Sprint(i)), cvbLenField{NewFakeField("a", "x", false, false, false), -1}}
		}, "negative field length"},
		{"parallelNegFreq", true, func(i int) segment.Document { return cvbDoc{id(fmt.Sprint(i)), neg("a")} },
			"negative term frequency"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.parallel {
				cvbSetParallel(t)
			}
			docs := []segment.Document{tc.doc(0), tc.doc(1)}
			_, _, err := newWithChunkMode(docs, encodeNorm, defaultChunkMode, DefaultOptions())
			if err == nil || err.Error() != tc.want {
				t.Fatalf("err %v, want %s", err, tc.want)
			}
		})
	}
}

// TestCVB_NewRollupLocations checks that a repeated field's term merges the
// locations of every value, as the Builder does, and that two stored _id
// values keep _id from being stored doc values.
func TestCVB_NewRollupLocations(t *testing.T) {
	docs := []segment.Document{cvbDoc{
		NewFakeField("_id", "a", true, false, false),
		NewFakeField("_id", "b", true, false, false),
		NewFakeField("f", "x y", true, true, false),
		NewFakeField("f", "x z", true, true, false),
	}}
	if !bytes.Equal(builderBytes(t, docs), newBytes(t, docs)) {
		t.Fatal("Builder and New differ on a repeated field")
	}
	s := cvbNew(t, docs)
	if got := dvKindOf(s, "_id"); got == "stored" {
		t.Fatal("two _id values were kept as stored doc values")
	}
	var locs []plainLoc
	for _, p := range locPostings(t, s, "f", "x") {
		locs = append(locs, p.locs...)
	}
	if len(locs) != 2 || locs[0].pos != 1 || locs[1].pos != 1 {
		t.Fatalf("x locations %+v, want one per value", locs)
	}
}

// cvbFullInterim returns an interim holding as many fields as uint16 IDs
// allow, so defining one more fails.
func cvbFullInterim() *interim {
	s := &interim{FieldsMap: map[string]uint16{_idFieldName: 1}, FieldsInv: make([]string, math.MaxUint16)}
	s.FieldsInv[0] = _idFieldName
	s.initVisitors()
	return s
}

func TestCVB_NewTooManyFields(t *testing.T) {
	loc := &FakeLocation{F: "ghost", P: 1}

	s := cvbFullInterim()
	p := &s.dictPrep
	p.dict = map[string]uint64{}
	p.term(&FakeTerm{T: "a", F: 1, L: []*FakeLocation{loc}})
	if p.err == nil {
		t.Fatal("counting a location naming a 65536th field passed")
	}

	s = cvbFullInterim()
	s.termVisitor.visitLoc(loc)
	if s.termVisitor.err == nil {
		t.Fatal("a location naming a 65536th field was recorded")
	}

	s = cvbFullInterim()
	s.Locs = make([][]interimLoc, 1)
	if err := s.appendRollupLocs(0, 0, []*tokenLocation{{FieldVal: "ghost", PositionVal: 1}}); err == nil {
		t.Fatal("a rolled up location naming a 65536th field was recorded")
	}
	if len(s.Locs[0]) != 0 {
		t.Fatalf("locations %v recorded after the error", s.Locs[0])
	}
}

func TestCVB_InitSegmentBaseBadDocValues(t *testing.T) {
	f := &footer{numDocs: 1, version: Version}
	_, err := initSegmentBase(nil, f, map[string]uint16{_idFieldName: 1}, []string{_idFieldName},
		map[uint16]uint64{}, map[uint16]uint64{}, []uint64{0}, nil, DefaultOptions())
	if err == nil {
		t.Fatal("loaded doc values from empty data")
	}
}

// cvbConverted returns the interim of a completed convert of docs.
func cvbConverted(t *testing.T, docs []segment.Document) *interim {
	t.Helper()
	s := &interim{}
	s.initVisitors()
	var buf bytes.Buffer
	s.normCalc, s.results, s.chunkMode, s.w = encodeNorm, docs, defaultChunkMode, newCountHashWriter(&buf)
	if _, _, _, err := s.convert(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestCVB_WriteFieldDocValuesErrors(t *testing.T) {
	s := cvbConverted(t, cvbDocs("d", 3, true, false))
	price, body := int(s.FieldsMap["price"]-1), int(s.FieldsMap["body"]-1)
	var nw *numericColumnWriter

	failing := newCountHashWriter(&cvbFailWriter{failAt: 1})
	if _, _, _, err := s.writeFieldDocValues(failing, price, nil, &nw); !errors.Is(err, errCVB) {
		t.Fatalf("numeric column write: %v", err)
	}

	vals := s.NumericValues[price]
	vals[0], vals[len(vals)-1] = vals[len(vals)-1], vals[0]
	if _, _, _, err := s.writeFieldDocValues(newCountHashWriter(io.Discard), price, nil, &nw); err == nil {
		t.Fatal("numeric values out of document order were written")
	}

	cvbSetVersion(t, versionS2Chunks)
	docTerms := make([][]byte, s.numDocs)
	for i := range docTerms {
		docTerms[i] = []byte{'t', termSeparator}
	}
	failing = newCountHashWriter(&cvbFailWriter{failAt: 1})
	if _, _, _, err := s.writeFieldDocValues(failing, body, docTerms, &nw); !errors.Is(err, errCVB) {
		t.Fatalf("content doc values write: %v", err)
	}
	kind, start, end, err := s.writeFieldDocValues(newCountHashWriter(io.Discard), body, docTerms, &nw)
	if err != nil || kind != dvKindTerms || end <= start {
		t.Fatalf("content doc values: kind %d [%d,%d) err %v", kind, start, end, err)
	}
}

func TestCVB_BuildFSTUnsortedTerms(t *testing.T) {
	s := cvbConverted(t, cvbDocs("d", 2, true, false))
	f := int(s.FieldsMap["tag"] - 1)
	s.DictKeys[f] = []string{"red", "green"}
	s.fieldDicts[f].terms = make([]termPostings, 2)
	if err := s.buildFST(s.dictWorkers[0], f); err == nil {
		t.Fatal("built an FST from unsorted terms")
	}
}

// cvbFillArena leaves a with no room for another block.
func cvbFillArena(a *termArena) {
	for len(a.pages) < maxArenaPages {
		a.pages = append(a.pages, nil)
	}
}

func TestCVB_TermArenaFull(t *testing.T) {
	var a termArena
	t1, ok := a.newTermStream()
	if !ok {
		t.Fatal("empty arena refused a term")
	}
	cvbFillArena(&a)
	if _, ok := a.newTermStream(); ok {
		t.Fatal("full arena started a term")
	}
	// the first block holds 12 bytes besides its link, more needs a block
	if !a.write(&t1, make([]byte, 12)) {
		t.Fatal("write within the first block failed")
	}
	if a.write(&t1, []byte{1}) {
		t.Fatal("full arena grew a term")
	}
	a.release()
	if a.pages != nil || a.size != 0 {
		t.Fatalf("released arena kept %d pages, %d bytes", len(a.pages), a.size)
	}
}

// cvbLocs returns a term of n locations, more than a term block holds.
func cvbLocs(term string, n int) *FakeTerm {
	ft := &FakeTerm{T: term, F: n}
	for i := range n {
		ft.L = append(ft.L, &FakeLocation{P: i + 1, S: 2 * i, E: 2*i + 1})
	}
	return ft
}

func TestCVB_BuilderArenaFull(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first segment.Document
		next  segment.Document
	}{
		// a new term needs a block
		{"newTerm", cvbDoc{NewFakeField("_id", "a", true, false, false)},
			cvbDoc{NewFakeField("_id", "b", true, false, false)}},
		// an existing term's posting outgrows its block
		{"grow", cvbDoc{&FakeField{N: "f", T: []*FakeTerm{{T: "t", F: 1}}}},
			cvbDoc{&FakeField{N: "f", T: []*FakeTerm{cvbLocs("t", 20)}}}},
		// as both, for a field repeated within the document
		{"rollNewTerm", cvbDoc{&FakeField{N: "f", T: []*FakeTerm{{T: "t", F: 1}}}},
			cvbDoc{&FakeField{N: "f", T: []*FakeTerm{{T: "u", F: 1}}}, &FakeField{N: "f", T: []*FakeTerm{{T: "u", F: 1}}}}},
		{"rollGrow", cvbDoc{&FakeField{N: "f", T: []*FakeTerm{{T: "t", F: 1}}}},
			cvbDoc{&FakeField{N: "f", T: []*FakeTerm{cvbLocs("t", 10)}}, &FakeField{N: "f", T: []*FakeTerm{cvbLocs("t", 10)}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBuilder(encodeNorm)
			if err := b.Add(tc.first); err != nil {
				t.Fatal(err)
			}
			cvbFillArena(&b.arena)
			if err := b.Add(tc.next); !errors.Is(err, errInterimRange) {
				t.Fatalf("err %v, want errInterimRange", err)
			}
			if b.Len() != 1 {
				t.Fatalf("Len %d after a failed Add", b.Len())
			}
			if err := b.Add(tc.first); !errors.Is(err, errInterimRange) {
				t.Fatalf("Add after the error: %v", err)
			}
			if _, _, err := b.Build(); !errors.Is(err, errInterimRange) {
				t.Fatalf("Build after the error: %v", err)
			}
		})
	}
}

func TestCVB_BuilderInvalidDocuments(t *testing.T) {
	other := func() *FakeField { return &FakeField{N: "o", T: []*FakeTerm{{T: "x", F: 1}}} }
	// variables, so that 32-bit targets compile; those skip the cases using them
	wide := uint64(1) << 32
	big, half := int(wide), int(wide/2) // #nosec G115 -- used only if int is 64-bit.
	for _, tc := range []struct {
		name string
		doc  segment.Document
		want error // nil: any error
	}{
		{"negLength", cvbDoc{cvbLenField{NewFakeField("a", "x", false, false, false), -1}, other()}, nil},
		{"negFreq", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: -1}, {T: "y", F: 1}}}, other()}, nil},
		{"bigFreq", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: big}}}}, errInterimRange},
		{"negLoc", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: 2,
			L: []*FakeLocation{{P: -1}, {P: 1}}}}}}, nil},
		{"bigLoc", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: 1,
			L: []*FakeLocation{{P: big}}}}}}, errInterimRange},
		{"rollNegFreq", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: 1}}},
			&FakeField{N: "a", T: []*FakeTerm{{T: "y", F: -1}, {T: "z", F: 1}}}}, nil},
		{"rollNegLoc", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: 1}}},
			&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: 2, L: []*FakeLocation{{P: -1}, {P: 1}}}}}}, nil},
		{"rollBigFreq", cvbDoc{&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: half}}},
			&FakeField{N: "a", T: []*FakeTerm{{T: "x", F: half}}}}, errInterimRange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.want != nil && strconv.IntSize == 32 {
				t.Skip("int cannot exceed uint32")
			}
			b := NewBuilder(encodeNorm)
			err := b.Add(tc.doc)
			if err == nil || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("err %v, want %v", err, tc.want)
			}
			if _, _, err = b.Build(); err == nil {
				t.Fatal("Build after a failed Add succeeded")
			}
			if _, _, err := New([]segment.Document{tc.doc}, encodeNorm); err == nil {
				t.Fatal("New accepted the document")
			}
		})
	}
}

func TestCVB_BuilderTooManyDocuments(t *testing.T) {
	if strconv.IntSize == 32 {
		t.Skip("int cannot exceed uint32")
	}
	b := NewBuilder(encodeNorm)
	count := uint64(math.MaxUint32) + 1
	b.numDocs = int(count) // #nosec G115 -- int is 64-bit here.
	if err := b.Add(cvbDoc{NewFakeField("_id", "a", true, false, false)}); err == nil {
		t.Fatal("added a document beyond uint32 document numbers")
	}
}

func TestCVB_BuilderTooManyFields(t *testing.T) {
	full := func() *Builder {
		b := NewBuilder(encodeNorm)
		for len(b.fields) < math.MaxUint16 {
			b.fields = append(b.fields, nil)
		}
		return b
	}
	b := full()
	err := b.Add(cvbDoc{&FakeField{N: "x"}, &FakeField{N: "y"}})
	if err == nil || err.Error() != "too many fields for uint16 field IDs" {
		t.Fatalf("new field: %v", err)
	}
	// a location naming a new field defines it too
	b = full()
	err = b.Add(cvbDoc{&FakeField{N: _idFieldName, T: []*FakeTerm{{T: "a", F: 1,
		L: []*FakeLocation{{F: "ghost", P: 1}}}}}})
	if err == nil || err.Error() != "too many fields for uint16 field IDs" {
		t.Fatalf("location field: %v", err)
	}
}

// TestCVB_BuilderBigNorms checks that fields of a length past the norm
// slice get the norms New computes.
func TestCVB_BuilderBigNorms(t *testing.T) {
	var docs []segment.Document
	for i, n := range []int{2000, 2000, 5000} {
		docs = append(docs, cvbDoc{
			NewFakeField("_id", fmt.Sprint(i), true, false, false),
			cvbLenField{NewFakeField("long", "a b", false, false, false), n},
			cvbLenField{NewFakeField("long2", "c", false, false, false), n},
		})
	}
	if !bytes.Equal(builderBytes(t, docs), newBytes(t, docs)) {
		t.Fatal("Builder and New differ on long fields")
	}
	b := NewBuilder(encodeNorm)
	for _, d := range docs {
		if err := b.Add(d); err != nil {
			t.Fatal(err)
		}
	}
	fb := b.fields[b.fieldIDs["long"]]
	if len(fb.bigNorms) != 2 || fb.norm(5000) != encodeNorm("long", 5000) {
		t.Fatalf("big norms %v", fb.bigNorms)
	}
}

// TestCVB_NewParallelFallbacks checks that batches the parallel counting
// pass hands back to the serial one, a field repeated within a document or
// a location naming an undefined field, write the Builder's segment.
func TestCVB_NewParallelFallbacks(t *testing.T) {
	cvbSetParallel(t)
	for name, last := range map[string]segment.Document{
		"repeated": cvbDoc{NewFakeField("_id", "z", true, false, false),
			NewFakeField("body", "r", true, true, false), NewFakeField("body", "s", true, true, false)},
		"ghost": cvbDoc{NewFakeField("_id", "z", true, false, false),
			&FakeField{N: "all", T: []*FakeTerm{{T: "g", F: 1, L: []*FakeLocation{{F: "ghost", P: 1, E: 1}}}}}},
	} {
		t.Run(name, func(t *testing.T) {
			docs := append(cvbDocs("d", 3, true, false), last)
			if !bytes.Equal(builderBytes(t, docs), newBytes(t, docs)) {
				t.Fatal("New's parallel fallback differs from the Builder")
			}
		})
	}
}

// TestCVB_CopyStoredChunkRecords checks that a full chunk is only copied
// compressed when its records are exactly a chunk's worth.
func TestCVB_CopyStoredChunkRecords(t *testing.T) {
	const n = int(defaultDocumentChunkSize)
	s := &Segment{footer: &footer{version: Version}}
	offsets := make([]uint64, n)
	empty := bytes.Repeat([]byte{0, 0}, n) // n records of no metadata and data
	coder := newChunkedDocumentCoder(uint64(defaultDocumentChunkSize), io.Discard)

	copied, err := s.copyStoredChunk(0, 0, offsets, nil, append(bytes.Clone(empty), 0, 0), coder)
	if copied || err != nil {
		t.Fatalf("chunk with an extra record: copied %v, err %v", copied, err)
	}
	if _, err := s.copyStoredChunk(0, 0, offsets, nil, []byte{0xff}, coder); err == nil {
		t.Fatal("copied a chunk with a truncated record")
	}
	if offsets[n-1] != uint64(2*(n-1)) {
		t.Fatalf("last record offset %d, want %d", offsets[n-1], 2*(n-1))
	}
}
