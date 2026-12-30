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
	"math"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/blevesearch/vellum"
	segment "github.com/vcaesar/bluge_segment_api"
)

// cvpOverflow is a uvarint memUvarintReader rejects as overflowing.
func cvpOverflow() []byte {
	return []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02}
}

func cvpRaw(b ...byte) []byte  { return append([]byte{chunkRaw}, b...) }
func cvpSlim(b ...byte) []byte { return append([]byte{chunkRaw | chunkSlim}, b...) }

func cvpCat(parts ...[]byte) []byte {
	var rv []byte
	for _, p := range parts {
		rv = append(rv, p...)
	}
	return rv
}

func cvpUvarint(v uint64) []byte { return binary.AppendUvarint(nil, v) }

// cvpStream appends a chunked int stream of chunks (each starting with its
// flag byte) to data and returns data and the stream offset; bounds adds
// zero freq/norm bounds per chunk.
func cvpStream(data []byte, bounds bool, chunks ...[]byte) (out []byte, off uint64) {
	off = uint64(len(data))
	data = binary.AppendUvarint(data, uint64(len(chunks)))
	end := 0
	for _, c := range chunks {
		end += len(c)
		data = binary.AppendUvarint(data, uint64(end))
	}
	if bounds {
		for range chunks {
			data = append(data, 0, 0)
		}
	}
	for _, c := range chunks {
		data = append(data, c...)
	}
	return data, off
}

func cvpSeg(ver uint32, data []byte) *Segment {
	return &Segment{
		data:      segment.NewDataBytes(data),
		footer:    &footer{version: ver, chunkMode: chunkModeV1, numDocs: 1024},
		fieldsInv: []string{"_id", "body"},
	}
}

type cvpSpec struct {
	ver          uint32
	docs, except []uint32
	chunkSize    uint64
	fn, loc, off [][]byte // nil: no stream
	locs, noFreq bool
}

// cvpIter returns an iterator over a hand-built postings list.
func cvpIter(t *testing.T, s *cvpSpec) *PostingsIterator {
	t.Helper()
	data := []byte{0xee} // a stream offset of 0 means none
	var fo, lo, oo uint64
	if s.fn != nil {
		data, fo = cvpStream(data, s.ver >= versionBlockBounds, s.fn...)
	}
	if s.loc != nil {
		data, lo = cvpStream(data, false, s.loc...)
	}
	if s.off != nil {
		data, oo = cvpStream(data, false, s.off...)
	}
	if s.chunkSize == 0 {
		s.chunkSize = 64
	}
	pl := &PostingsList{sb: cvpSeg(s.ver, data), freqOffset: fo, locOffset: lo, offOffset: oo,
		postings: roaring.BitmapOf(s.docs...), chunkSize: s.chunkSize, field: "body"}
	if s.except != nil {
		pl.except = roaring.BitmapOf(s.except...)
	}
	it, err := pl.iterator(!s.noFreq, !s.noFreq, s.locs, nil)
	if err != nil {
		t.Fatal(err)
	}
	return it
}

func cvpWantErr(t *testing.T, err error, sub string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), sub) {
		t.Fatalf("err %v, want one containing %q", err, sub)
	}
}

// cvpDict returns a dictionary over sb whose FST maps keys to vals.
func cvpDict(t *testing.T, sb *Segment, keys []string, vals []uint64) *Dictionary {
	t.Helper()
	return cvpDictFrom(t, sb, cvpFST(t, keys, vals))
}

func cvpFST(t *testing.T, keys []string, vals []uint64) []byte {
	t.Helper()
	var buf bytes.Buffer
	b, err := vellum.New(&buf, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, key := range keys {
		if err = b.Insert([]byte(key), vals[k]); err != nil {
			t.Fatal(err)
		}
	}
	if err = b.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func cvpDictFrom(t *testing.T, sb *Segment, data []byte) *Dictionary {
	t.Helper()
	fst, err := vellum.Load(data)
	if err != nil {
		t.Fatal(err)
	}
	r, err := fst.Reader()
	if err != nil {
		t.Fatal(err)
	}
	return &Dictionary{sb: sb, field: "body", fst: fst, fstReader: r}
}

type cvpPeekable struct{ roaring.IntPeekable }

type cvpFailItr struct{}

var errCvp = errors.New("cvp boom")

func (cvpFailItr) Current() (key []byte, val uint64) { return []byte("a"), 1 }
func (cvpFailItr) Next() error                       { return errCvp }
func (cvpFailItr) Seek([]byte) error                 { return nil }
func (cvpFailItr) Close() error                      { return nil }
func (cvpFailItr) Reset(*vellum.FST, []byte, []byte, vellum.Automaton) error {
	return nil
}

func TestCVP_GetChunkSizeUnknownMode(t *testing.T) {
	if _, err := getChunkSize(2000, 1, 1); err == nil {
		t.Fatal("unknown chunk mode accepted")
	}
	if cs, err := getChunkSize(chunkModeV1, 2048, 3000); err != nil || cs != 1000 {
		t.Fatalf("chunk size %d, %v", cs, err)
	}
}

func TestCVP_MemUvarintReaderBounds(t *testing.T) {
	r := &memUvarintReader{S: []byte{1}, C: 5}
	if r.Len() != 0 {
		t.Fatalf("Len %d past the end", r.Len())
	}
	r.Reset([]byte{1, 0x81})
	if err := r.skipUvarints(2); err == nil {
		t.Fatal("skipped past the end")
	}
	if r.C != 0 {
		t.Fatalf("failed skip moved C to %d", r.C)
	}
}

func TestCVP_EnumeratorNextError(t *testing.T) {
	e, err := newEnumerator([]vellum.Iterator{cvpFailItr{}})
	if err != nil {
		t.Fatal(err)
	}
	if k, _, v := e.Current(); string(k) != "a" || v != 1 {
		t.Fatalf("current %q %d", k, v)
	}
	if err := e.Next(); !errors.Is(err, errCvp) {
		t.Fatalf("Next err %v", err)
	}
}

func TestCVP_DenseOrMalformed(t *testing.T) {
	dense := make([]uint64, 2)
	runs := make([]byte, 8)
	binary.LittleEndian.PutUint32(runs, roaringCookieRuns|0xffff<<roaringCookieShift)
	noRuns := make([]byte, 8)
	binary.LittleEndian.PutUint32(noRuns, roaringCookieNoRuns)
	binary.LittleEndian.PutUint32(noRuns[4:], 10)
	for name, buf := range map[string][]byte{"short": {1, 2, 3, 4}, "runs header": runs, "containers": noRuns} {
		if orRoaringDense(dense, buf) {
			t.Fatalf("%s: malformed bitmap accepted", name)
		}
	}
	if _, ok := orRunsDense(dense, []byte{1}, 0, 0); ok {
		t.Fatal("truncated run container accepted")
	}
	if dense[0] != 0 || dense[1] != 0 {
		t.Fatalf("dense written: %x", dense)
	}

	d := &Dictionary{sb: cvpSeg(Version, []byte{0xee, 0x80, 0x80})}
	if _, _, err := d.postingsBytes(3); err == nil {
		t.Fatal("offset past the data accepted")
	}
	_, _, err := d.postingsBytes(1)
	cvpWantErr(t, err, "invalid segment varint")
}

func TestCVP_DictionaryEmptyAndAccessors(t *testing.T) {
	pl, err := emptyDictionary.PostingsList([]byte("x"), nil, nil)
	if err != nil || pl != emptyPostingsList {
		t.Fatalf("got %v, %v", pl, err)
	}
	prealloc := &PostingsList{postings: roaring.BitmapOf(3, 4)}
	pl, err = emptyDictionary.PostingsList([]byte("x"), nil, prealloc)
	if err != nil || pl != prealloc || pl.Count() != 0 || !prealloc.postings.IsEmpty() {
		t.Fatalf("prealloc not reset: %v, %v", pl, err)
	}
	if ok, err := emptyDictionary.Contains([]byte("x")); ok || err != nil {
		t.Fatalf("empty Contains %v, %v", ok, err)
	}
	if it := emptyDictionary.Iterator(nil, nil, nil); it != emptyDictionaryIterator {
		t.Fatal("empty dictionary iterator expected")
	}
	if e, err := emptyDictionaryIterator.Next(); e != nil || err != nil {
		t.Fatalf("empty Next %v, %v", e, err)
	}
	if err := emptyDictionaryIterator.Close(); err != nil {
		t.Fatal(err)
	}
	if ok, err := emptyDictionary.OrPostingsDense(nil, nil, nil, make([]uint64, 1)); !ok || err != nil {
		t.Fatalf("empty OrPostingsDense %v, %v", ok, err)
	}
	it := &DictionaryIterator{err: errCvp}
	if _, err := it.Next(); !errors.Is(err, errCvp) {
		t.Fatalf("Next err %v", err)
	}
	if (&DictEntry{term: "t", count: 7}).Count() != 7 {
		t.Fatal("DictEntry.Count")
	}
}

func TestCVP_DictionaryCustomFST(t *testing.T) {
	// "a": a 1-hit past a one word dense, "b": an offset past the data
	sb := cvpSeg(Version, []byte{0xee})
	d := cvpDict(t, sb, []string{"a", "b"}, []uint64{fSTValEncode1Hit(1000, 1), 1 << 20})
	if ok, err := d.Contains([]byte("a")); !ok || err != nil {
		t.Fatalf("Contains a %v, %v", ok, err)
	}
	if ok, err := d.Contains([]byte("z")); ok || err != nil {
		t.Fatalf("Contains z %v, %v", ok, err)
	}
	prealloc := &PostingsList{postings: roaring.BitmapOf(9)}
	pl, err := d.PostingsList([]byte("z"), nil, prealloc)
	if err != nil || pl != prealloc || pl.Count() != 0 {
		t.Fatalf("missing term: %v, %v", pl, err)
	}
	if _, err = d.PostingsList([]byte("b"), nil, nil); err == nil {
		t.Fatal("bad postings offset accepted")
	}

	itr := d.Iterator(nil, nil, nil)
	e, err := itr.Next()
	if err != nil || e.Term() != "a" || e.Count() != 1 {
		t.Fatalf("first entry %v, %v", e, err)
	}
	if _, err = itr.Next(); err == nil {
		t.Fatal("bad postings offset read")
	}
	if _, err2 := itr.Next(); err2 == nil || err2.Error() != err.Error() {
		t.Fatalf("error not sticky: %v", err2)
	}

	dense := make([]uint64, 1)
	ok, err := d.OrPostingsDense(nil, nil, []byte("b"), dense)
	if ok || err != nil {
		t.Fatalf("1-hit past dense: %v, %v", ok, err)
	}
	if _, err = d.OrPostingsDense(nil, []byte("b"), nil, dense); err == nil {
		t.Fatal("bad postings offset ORed")
	}

	// a header whose freq offset points before the data: postingsBytes
	// reads garbage the fast path rejects, then read fails
	data := cvpCat([]byte{0xee, 100, 0, 0, 8 << 1}, make([]byte, 8))
	d = cvpDict(t, cvpSeg(Version, data), []string{"c"}, []uint64{1})
	_, err = d.OrPostingsDense(nil, nil, nil, make([]uint64, 16))
	cvpWantErr(t, err, "freq offset out of range")
}

// An FST whose footer points its root past the data fails every lookup;
// the dictionary reports that rather than an empty result.
func TestCVP_DictionaryCorruptFST(t *testing.T) {
	data := cvpFST(t, []string{"a"}, []uint64{fSTValEncode1Hit(1, 1)})
	binary.LittleEndian.PutUint64(data[len(data)-8:], uint64(len(data)+100))
	d := cvpDictFrom(t, cvpSeg(Version, []byte{0xee}), data)

	_, err := d.PostingsList([]byte("a"), nil, nil)
	cvpWantErr(t, err, "vellum err")
	_, err = d.Iterator(nil, nil, nil).Next()
	cvpWantErr(t, err, "invalid address")
	ok, err := d.OrPostingsDense(nil, nil, nil, make([]uint64, 1))
	if ok {
		t.Fatal("corrupt FST ORed")
	}
	cvpWantErr(t, err, "invalid address")
}

func TestCVP_PostingsListReadErrors(t *testing.T) {
	bm, err := roaring.BitmapOf(1, 2).ToBytes()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		ver  uint32
		data []byte
		mode uint32
		want string
	}{
		{"freq offset", Version, []byte{0xee, 100}, chunkModeV1, "freq offset out of range"},
		{"offsets truncated", versionSplitOffsets, []byte{0xee, 0, 0}, chunkModeV1, "out of bounds"},
		{"offsets overflow", versionSplitOffsets, cvpCat([]byte{0xee, 1, 1}, cvpUvarint(math.MaxUint64-1)),
			chunkModeV1, "offsets offset overflow"},
		{"docs truncated", versionCompactPostings, []byte{0xee, 0, 0}, chunkModeV1, "out of bounds"},
		{"bad roaring", versionCompactPostings, cvpCat([]byte{0xee, 0, 0, 8}, make([]byte, 8)),
			chunkModeV1, "error loading roaring bitmap"},
		// #nosec G115 -- a tiny bitmap.
		{"chunk mode", versionCompactPostings, cvpCat([]byte{0xee, 0, 0, byte(len(bm))}, bm), 5000, "unknown chunk mode"},
	} {
		sb := cvpSeg(tc.ver, tc.data)
		sb.footer.chunkMode = tc.mode
		var pl PostingsList
		err := pl.read(1, &Dictionary{sb: sb, field: "body"})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}
	if _, err := (&Dictionary{sb: cvpSeg(Version, []byte{0xee})}).postingsListFromOffset(7, nil, nil); err == nil {
		t.Fatal("postingsListFromOffset past the data")
	}
}

func TestCVP_PostingsListAccessors(t *testing.T) {
	pl := &PostingsList{}
	base := pl.Size()
	if base != reflectStaticSizePostingsList+sizeOfPtr {
		t.Fatalf("size %d", base)
	}
	pl.except = roaring.BitmapOf(1, 2, 3)
	if pl.Size() <= base {
		t.Fatal("except bitmap not counted")
	}

	recv := roaring.New()
	(&PostingsList{}).OrInto(recv)
	(&PostingsList{postings: roaring.BitmapOf(4, 5)}).OrInto(recv)
	(&PostingsList{docNum1Hit: 9, normBits1Hit: 1}).OrInto(recv)
	if !recv.Equals(roaring.BitmapOf(4, 5, 9)) {
		t.Fatalf("OrInto %v", recv)
	}

	if it, err := (&PostingsList{}).Iterator(true, true, false, nil); err != nil || it != emptyPostingsIterator {
		t.Fatalf("empty list iterator %v, %v", it, err)
	}
	it, err := (&PostingsList{}).iterator(true, false, false, nil)
	if err != nil || it.ActualBM != nil {
		t.Fatalf("nil postings iterator %v, %v", it, err)
	}
	next, err := it.Next()
	if next != nil || err != nil {
		t.Fatalf("Next on nil postings %v, %v", next, err)
	}

	one := &PostingsList{docNum1Hit: 3, normBits1Hit: uint64(math.Float32bits(1))}
	pi, err := one.Iterator(true, true, false, emptyPostingsIterator)
	if err != nil || pi == emptyPostingsIterator {
		t.Fatalf("iterator from empty prealloc %v, %v", pi, err)
	}
	reused, err := one.Iterator(true, true, false, pi)
	if err != nil || reused != pi {
		t.Fatal("prealloc iterator not reused")
	}

	if (&PostingsIterator{}).Empty() {
		t.Fatal("Empty")
	}
	pit := &PostingsIterator{nextLocs: []Location{{field: "ab"}}}
	if got, want := pit.Size(), reflectStaticSizePostingsIterator+sizeOfPtr+reflectStaticSizePosting+
		reflectStaticSizeLocation+2; got != want {
		t.Fatalf("iterator size %d, want %d", got, want)
	}
	p := &Posting{locs: []segment.Location{&Location{field: "abc"}}}
	if got, want := p.Size(), reflectStaticSizePosting+reflectStaticSizeLocation+3; got != want {
		t.Fatalf("posting size %d, want %d", got, want)
	}
	p.SetNumber(42)
	if p.Number() != 42 {
		t.Fatal("SetNumber")
	}
}

func TestCVP_OneHitIterator(t *testing.T) {
	seg := buildSkipSegment(t, 50, chunkModeV1)
	d, err := seg.Dictionary("_id")
	if err != nil {
		t.Fatal(err)
	}
	pl, err := d.PostingsList([]byte("7"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	si, err := pl.Iterator(true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	it := si.(*PostingsIterator)
	if n, ok := it.DocNum1Hit(); !ok || n != 7 || it.Count() != 1 {
		t.Fatalf("DocNum1Hit %d %v count %d", n, ok, it.Count())
	}
	f, has, err := it.skipFreqNormReadHasLocs()
	if f != 1 || has || err != nil {
		t.Fatalf("1-hit skip %d %v %v", f, has, err)
	}
	if _, _, _, ok := it.BlockBound(7); ok {
		t.Fatal("1-hit block bound")
	}
	p, err := it.Advance(8)
	if p != nil || err != nil {
		t.Fatalf("Advance past 1-hit %v, %v", p, err)
	}
	if _, ok := it.DocNum1Hit(); ok {
		t.Fatal("1-hit not consumed")
	}

	si, err = pl.Iterator(true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	docs, freqs, norms := make([]uint64, 4), make([]int, 4), make([]float64, 4)
	n, err := si.(*PostingsIterator).NextBatch(docs, freqs, norms)
	if err != nil || n != 1 || docs[0] != 7 || freqs[0] != 1 {
		t.Fatalf("1-hit NextBatch %d %v %v", n, docs[:n], err)
	}
}

func TestCVP_NextBatchWithLocsMatchesNext(t *testing.T) {
	seg := buildSkipSegment(t, 300, chunkModeV1)
	d, err := seg.Dictionary("body")
	if err != nil {
		t.Fatal(err)
	}
	pl, err := d.PostingsList([]byte("t"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	locIt := func() *PostingsIterator {
		it, err := pl.Iterator(true, true, true, nil)
		if err != nil {
			t.Fatal(err)
		}
		return it.(*PostingsIterator)
	}
	want := allPostings(t, locIt())
	it := locIt()
	docs, freqs, norms := make([]uint64, 7), make([]int, 7), make([]float64, 7)
	var got []plainPosting
	for {
		n, err := it.NextBatch(docs, freqs, norms)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		for k := range n {
			got = append(got, plainPosting{docs[k], freqs[k], norms[k]})
		}
	}
	if len(want) == 0 || len(got) != len(want) {
		t.Fatalf("NextBatch read %d postings, Next %d", len(got), len(want))
	}
	for k := range want {
		if got[k] != want[k] {
			t.Fatalf("posting %d: %v, want %v", k, got[k], want[k])
		}
	}
	if it.ActualBitmap() != it.ActualBM || it.Count() != uint64(len(want)) {
		t.Fatal("ActualBitmap/Count")
	}
}

func TestCVP_BlockBoundAndSkipBlocks(t *testing.T) {
	seg := buildSkipSegment(t, 1000, 64)
	it := skipIterator(t, seg)
	maxFreq, _, end, ok := it.BlockBound(0)
	if !ok || maxFreq < 1 || end != 64 {
		t.Fatalf("BlockBound(0) %d %d %v", maxFreq, end, ok)
	}
	if _, _, _, ok := it.BlockBound(1 << 20); ok {
		t.Fatal("block bound past the chunks")
	}
	if skipped, err := it.SkipBlocks(func(int, float64) bool { return false }); err != nil ||
		skipped != it.Count() {
		t.Fatalf("skipped %d of %d, %v", skipped, it.Count(), err)
	}

	it = skipIterator(t, seg)
	it.freqNormReader.maxFreqs[0] = math.MaxInt32 + 1
	if skipped, err := it.SkipBlocks(func(int, float64) bool { return false }); err != nil || skipped != 0 {
		t.Fatalf("skipped %d with unusable bounds, %v", skipped, err)
	}
	if _, _, _, ok := (&PostingsIterator{}).BlockBound(0); ok {
		t.Fatal("block bound without freq/norm")
	}
}

func TestCVP_IteratorInitErrors(t *testing.T) {
	sb := cvpSeg(Version, []byte{0xee})
	pl := &PostingsList{sb: sb, freqOffset: 9, postings: roaring.BitmapOf(1), chunkSize: 64}
	if _, err := pl.iterator(true, true, false, nil); err == nil {
		t.Fatal("bad freq offset accepted")
	}
	pl.freqOffset, pl.locOffset = 0, 9
	if _, err := pl.iterator(false, false, true, nil); err == nil {
		t.Fatal("bad loc offset accepted")
	}
}

func TestCVP_ReadPostingErrors(t *testing.T) {
	v6 := versionCompactPostings
	ok := cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{0}, fn: [][]byte{cvpRaw(3, 0)},
		loc: [][]byte{cvpRaw(4, 1, 2, 0, 1)}, locs: true})
	p, err := ok.Next()
	if err != nil || p.Frequency() != 1 || len(p.Locations()) != 1 {
		t.Fatalf("valid posting %v, %v", p, err)
	}
	if l := p.Locations()[0]; l.Field() != "body" || l.Pos() != 1 || l.Start() != 0 || l.End() != 1 {
		t.Fatalf("location %+v", l)
	}

	for _, tc := range []struct {
		name    string
		fn, loc []byte
		want    string
	}{
		{"freq", cvpOverflow(), nil, "error reading frequency"},
		{"norm", cvpCat([]byte{2}, cvpOverflow()), nil, "error reading norm"},
		{"numLocsBytes", []byte{3, 0}, cvpOverflow(), "numLocsBytes"},
		{"too many locs", []byte{3, 0}, []byte{8, 1, 2, 0, 1, 1, 2, 0, 1}, "exceeds frequency"},
		{"field range", []byte{3, 0}, []byte{4, 9, 0, 0, 0}, "location field 9 out of range"},
		{"slow field", []byte{3, 0}, cvpCat([]byte{10}, cvpOverflow()), "error reading location field"},
		{"slow pos", []byte{3, 0}, cvpCat([]byte{11, 0}, cvpOverflow()), "error reading location pos"},
		{"slow start", []byte{3, 0}, cvpCat([]byte{12, 0, 0}, cvpOverflow()), "error reading location start"},
		{"slow end", []byte{3, 0}, cvpCat([]byte{13, 0, 0, 0}, cvpOverflow()), "error reading location end"},
	} {
		s := &cvpSpec{ver: v6, docs: []uint32{0}, fn: [][]byte{cvpRaw(tc.fn...)}, locs: tc.loc != nil}
		if tc.loc != nil {
			s.loc = [][]byte{cvpRaw(tc.loc...)}
		}
		_, err := cvpIter(t, s).Next()
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}
}

func TestCVP_AdvanceErrors(t *testing.T) {
	v6 := versionCompactPostings
	thirtyOne := make([]uint32, 41)
	for k := range thirtyOne {
		thirtyOne[k] = uint32(k)
	}
	for _, tc := range []struct {
		name string
		s    *cvpSpec
		to   uint64
		want string
	}{
		{"skipped entry", &cvpSpec{ver: v6, docs: []uint32{0, 1}, fn: [][]byte{cvpRaw(cvpOverflow()...)}},
			1, "error optimized currChunkNext"},
		{"skipped locs", &cvpSpec{ver: v6, docs: []uint32{0, 1}, fn: [][]byte{cvpRaw(3, 0, 3, 0)},
			loc: [][]byte{cvpRaw(cvpOverflow()...)}, locs: true}, 1, "numLocsBytes"},
		{"skipped locs length", &cvpSpec{ver: v6, docs: []uint32{0, 1}, fn: [][]byte{cvpRaw(3, 0, 3, 0)},
			loc: [][]byte{cvpRaw(50, 0)}, locs: true}, 1, "exceeds chunk"},
		{"no loc chunk", &cvpSpec{ver: v6, docs: []uint32{0}, fn: [][]byte{cvpRaw(2, 0)},
			loc: [][]byte{}, locs: true}, 0, "error loading chunk"},
		{"rank chunk", &cvpSpec{ver: v6, docs: []uint32{0, 100}, fn: [][]byte{cvpRaw(2, 0, 2, 0)}},
			100, "error loading chunk"},
		{"rank skip", &cvpSpec{ver: v6, docs: thirtyOne, fn: [][]byte{cvpRaw(2, 0)}}, 30, "skip past end"},
		{"rank skip locs", &cvpSpec{ver: v6, docs: thirtyOne, fn: [][]byte{cvpRaw(bytes.Repeat([]byte{3, 0}, 31)...)},
			loc: [][]byte{cvpRaw(cvpOverflow()...)}, locs: true}, 30, "error rank currChunkNext"},
		{"subset chunk", &cvpSpec{ver: v6, docs: []uint32{0, 70}, except: []uint32{0},
			fn: [][]byte{cvpRaw(2, 0, 2, 0)}}, 0, "error loading chunk"},
	} {
		_, err := cvpIter(t, tc.s).Advance(tc.to)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}

	// Next's sequential path seeking into a missing chunk
	it := cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{0, 1, 70}, except: []uint32{1}, fn: [][]byte{cvpRaw(2, 0, 2, 0)}})
	if p, err := it.Next(); err != nil || p.Number() != 0 {
		t.Fatalf("first posting %v, %v", p, err)
	}
	_, err := it.Next()
	cvpWantErr(t, err, "error loading chunk")

	it = cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{0}, fn: [][]byte{cvpRaw(2, 0)}})
	it.postings.chunkSize = 0
	_, err = it.Next()
	cvpWantErr(t, err, "invalid zero postings chunk size")
	cvpWantErr(t, it.currChunkNext(5), "error loading chunk")

	it = cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{1, 2}, noFreq: true})
	if p, err := it.Advance(2); err != nil || p.Number() != 2 {
		t.Fatalf("Advance(2) %v, %v", p, err)
	}
	it = cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{1, 2}, noFreq: true})
	if p, err := it.Advance(100); p != nil || err != nil {
		t.Fatalf("Advance past the end %v, %v", p, err)
	}
}

func TestCVP_NextBatchErrors(t *testing.T) {
	v6 := versionCompactPostings
	for _, tc := range []struct {
		name   string
		docs   []uint32
		except []uint32
		fn     []byte
		want   string
	}{
		{"subset chunk", []uint32{0, 70}, []uint32{0}, []byte{2, 0}, "error loading chunk"},
		{"subset freq", []uint32{0, 1}, []uint32{0}, cvpCat([]byte{2, 0}, cvpOverflow()), "error reading frequency"},
		{"subset norm", []uint32{0, 1}, []uint32{0}, cvpCat([]byte{2, 0, 2}, cvpOverflow()), "error reading norm"},
		{"subset norm bits", []uint32{0, 1}, []uint32{0}, cvpCat([]byte{2, 0, 2}, cvpUvarint(1<<33)),
			"exceed uint32"},
		{"clean chunk", []uint32{70}, nil, []byte{2, 0}, "error loading chunk"},
		{"clean freq", []uint32{0}, nil, cvpOverflow(), "error reading frequency"},
		{"clean norm", []uint32{0}, nil, cvpCat([]byte{2}, cvpOverflow()), "error reading norm"},
		{"clean norm bits", []uint32{0}, nil, cvpCat([]byte{2}, cvpUvarint(1<<33)), "exceed uint32"},
	} {
		it := cvpIter(t, &cvpSpec{ver: v6, docs: tc.docs, except: tc.except, fn: [][]byte{cvpRaw(tc.fn...)}})
		_, err := it.NextBatch(make([]uint64, 4), make([]int, 4), make([]float64, 4))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err %v, want %q", tc.name, err, tc.want)
		}
	}
}

func cvpPosBatch(it *PostingsIterator, size int) (n int, err error) {
	n, _, _, err = it.NextPosBatch(make([]uint64, size), make([]int, size), make([]float64, size), make([]int, size),
		make([]uint64, size), nil, nil)
	return n, err
}

func TestCVP_NextPosBatchErrors(t *testing.T) {
	v6 := versionCompactPostings
	for _, tc := range []struct {
		name    string
		docs    []uint32
		fn, loc []byte
		want    string
	}{
		{"seek", []uint32{0, 70}, []byte{2, 0}, nil, "error loading chunk"},
		{"freq", []uint32{0, 1}, []byte{2, 0, 0x80}, nil, "error reading frequency"},
		{"norm", []uint32{0, 1}, []byte{2, 0, 2, 0x80}, nil, "error reading norm"},
		{"numLocsBytes", []uint32{0, 1}, []byte{2, 0, 3, 0}, cvpOverflow(), "numLocsBytes"},
		{"slow field", []uint32{0, 1}, []byte{2, 0, 3, 0}, cvpCat([]byte{10}, cvpOverflow()),
			"error reading location field"},
		{"field range", []uint32{0, 1}, []byte{2, 0, 5, 0}, []byte{4, 9, 0, 0, 0}, "out of range"},
		{"int range", []uint32{0, 1}, []byte{2, 0, 5, 0}, []byte{4, 0, 1, 0, 0}, "int range"},
		// the run after the second posting stops at the third, invalid one
		{"run stop", []uint32{0, 1, 2}, []byte{3, 0, 3, 0, 3, 0},
			[]byte{4, 1, 2, 0, 1, 4, 1, 2, 0, 1, 4, 9, 2, 0, 1}, "invalid location"},
	} {
		s := &cvpSpec{ver: v6, docs: tc.docs, fn: [][]byte{cvpRaw(tc.fn...)}, locs: true}
		if tc.loc != nil {
			s.loc = [][]byte{cvpRaw(tc.loc...)}
		}
		n, err := cvpPosBatch(cvpIter(t, s), 4)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err %v, want %q", tc.name, err, tc.want)
		}
		// only the last posting is invalid
		if want := len(tc.docs) - 1; n != want {
			t.Fatalf("%s: read %d postings before the error, want %d", tc.name, n, want)
		}
	}

	it := cvpIter(t, &cvpSpec{ver: v6, docs: []uint32{0, 1, 2}, fn: [][]byte{cvpRaw(2, 0)}, locs: true})
	it.Actual = cvpPeekable{it.postings.postings.Iterator()}
	if n, _, _ := it.nextLocRun(3, nil, nil, nil, nil, nil, nil, nil, nil, true); n != 3 {
		t.Fatalf("nextLocRun read %d over a foreign iterator", n)
	}
	if n, _, _ := it.nextPosRun(3, nil, nil, nil, nil, nil, nil, nil, nil); n != 3 {
		t.Fatalf("nextPosRun read %d over a foreign iterator", n)
	}
}

func TestCVP_SplitOffsets(t *testing.T) {
	v7 := versionSplitOffsets
	spec := func(off ...byte) *cvpSpec {
		return &cvpSpec{ver: v7, docs: []uint32{0, 1}, fn: [][]byte{cvpRaw(2, 0, 3, 0)},
			loc: [][]byte{cvpRaw(2, 1, 2)}, off: [][]byte{cvpRaw(off...)}, locs: true}
	}
	size := 2
	docs, freqs, norms, ends := make([]uint64, size), make([]int, size), make([]float64, size), make([]int, size)
	n, fields, locs, err := cvpIter(t, spec(2, 2, 3)).NextLocBatch(docs, freqs, norms, ends, nil, nil)
	if err != nil || n != 2 || len(fields) != 1 || fields[0] != "body" {
		t.Fatalf("NextLocBatch %d %v %v", n, fields, err)
	}
	if locs[0] != 1 || locs[1] != 1 || locs[2] != 4 {
		t.Fatalf("locs %v, want [1 1 4]", locs)
	}

	n, _, _, err = cvpIter(t, spec(9)).NextLocBatch(docs, freqs, norms, ends, nil, nil)
	cvpWantErr(t, err, "location offsets record truncated")
	if n != 2 {
		t.Fatalf("read %d postings, want 2", n)
	}

	it := cvpIter(t, spec(4, 0, 1, 0, 1))
	cvpWantErr(t, it.LoadOffsets(0, []int{1, 2}), "triples")
	cvpWantErr(t, it.LoadOffsets(0, []int{5, 0, 0}), "do not match")
	it = cvpIter(t, spec(2, 0, 1))
	it.postings.offOffset = 1 << 40
	cvpWantErr(t, it.LoadOffsets(0, []int{5, 0, 0}), "out of range")

	v6 := cvpIter(t, &cvpSpec{ver: versionCompactPostings, docs: []uint32{0}, fn: [][]byte{cvpRaw(2, 0)}, locs: true})
	cvpWantErr(t, v6.LoadOffsets(0, []int{5, 0, 0}), "no separate")

	_, err = cvpIter(t, &cvpSpec{ver: v7, docs: []uint32{0}, fn: [][]byte{cvpRaw(3, 0)},
		loc: [][]byte{cvpRaw(0x80)}, locs: true}).Next()
	cvpWantErr(t, err, "error reading location numLocsBytes")
}

func TestCVP_SlimRecords(t *testing.T) {
	slimIt := func(fn []byte, loc []byte) *PostingsIterator {
		return cvpIter(t, &cvpSpec{ver: Version, docs: []uint32{0}, fn: [][]byte{cvpRaw(fn...)},
			loc: [][]byte{cvpSlim(loc...)}, locs: true})
	}
	p, err := slimIt([]byte{5, 0}, []byte{3, 2}).Next()
	if err != nil || len(p.Locations()) != 2 {
		t.Fatalf("slim posting %v, %v", p, err)
	}
	for k, want := range []int{3, 5} {
		if l := p.Locations()[k]; l.Pos() != want || l.Field() != "body" || l.Start() != 0 || l.End() != 0 {
			t.Fatalf("location %d: %+v", k, l)
		}
	}

	for _, tc := range []struct {
		name    string
		fn, loc []byte
	}{
		{"short", []byte{11, 0}, []byte{1}},
		{"overflow", []byte{5, 0}, cvpCat(cvpUvarint(math.MaxInt), []byte{1})},
		{"truncated", []byte{5, 0}, []byte{0x80, 0x01}},
	} {
		_, err := slimIt(tc.fn, tc.loc).Next()
		if err == nil || !strings.Contains(err.Error(), "location record truncated") {
			t.Fatalf("%s: err %v", tc.name, err)
		}
	}
}

func cvpOwnBatch(it *PostingsIterator, size int) (n int, docs []uint64, norms []float64, own bool, err error) {
	docs, norms = make([]uint64, size), make([]float64, size)
	n, _, own, err = it.NextOwnPosBatch(docs, make([]int, size), norms, make([]int, size), make([]int, size),
		make([]uint64, size))
	return n, docs, norms, own, err
}

func TestCVP_NextOwnPosBatch(t *testing.T) {
	own := func(docs []uint32, chunkSize uint64, fn []byte, loc []byte) *PostingsIterator {
		return cvpIter(t, &cvpSpec{ver: Version, docs: docs, chunkSize: chunkSize, fn: [][]byte{cvpRaw(fn...)},
			loc: [][]byte{cvpSlim(loc...)}, locs: true})
	}
	// a two byte norm takes the varint path
	n, docs, norms, ok, err := cvpOwnBatch(own([]uint32{0}, 0, []byte{3, 0x80, 0x01}, []byte{1}), 4)
	if err != nil || !ok || n != 1 || docs[0] != 0 || norms[0] != float64(math.Float32frombits(128)) {
		t.Fatalf("own batch %d %v %v %v", n, norms[:n], ok, err)
	}

	n, _, _, ok, err = cvpOwnBatch(own([]uint32{0}, 0, []byte{3, 0x80}, []byte{1}), 4)
	cvpWantErr(t, err, "error reading frequency or norm")
	if n != 0 || !ok {
		t.Fatalf("bad norm: read %d, own %v", n, ok)
	}

	n, _, _, ok, err = cvpOwnBatch(own([]uint32{70}, 0, []byte{2, 0}, nil), 4)
	cvpWantErr(t, err, "error loading chunk")
	if n != 0 || !ok {
		t.Fatalf("missing chunk: read %d, own %v", n, ok)
	}

	// a dense run broken by a bad entry stops after the good ones
	dense := make([]uint32, 20)
	for k := range dense {
		dense[k] = uint32(k)
	}
	it := own(dense, 20, cvpCat(bytes.Repeat([]byte{2, 0}, 5), []byte{3, 0x80}), nil)
	n, docs, _, _, err = cvpOwnBatch(it, 20)
	cvpWantErr(t, err, "error reading frequency or norm")
	if n != 5 || docs[4] != 4 {
		t.Fatalf("read %d postings %v before the bad one", n, docs[:n])
	}
	if next := it.Actual.PeekNext(); next != 5 {
		t.Fatalf("iterator at %d, want 5", next)
	}

	it = own([]uint32{0}, 0, []byte{2, 0}, nil)
	it.started, it.Actual = true, cvpPeekable{it.ActualBM.Iterator()}
	if n, _, _, ok, err = cvpOwnBatch(it, 4); n != 0 || ok || err != nil {
		t.Fatalf("foreign iterator %d %v %v", n, ok, err)
	}
}
