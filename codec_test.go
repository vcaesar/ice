// Copyright 2026 The AtomAI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package ice

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/minio/minlz"
	segment "github.com/vcaesar/bluge_segment_api"

	"github.com/vcaesar/ice/compress"
)

// TestStoredChunkOverMinLZLimit stores a document larger than a minlz block.
func TestStoredChunkOverMinLZLimit(t *testing.T) {
	useCompression(t, compress.MINLZ)
	pattern := []byte("a large stored value ")
	big := bytes.Repeat(pattern, minlz.MaxBlockSize/len(pattern)+1)
	seg := buildSegment(t, []segment.Document{&FakeDocument{
		NewFakeField("_id", "1", true, false, true),
		{N: "body", V: big, S: true},
	}}, Version)
	var found bool
	err := seg.VisitStoredFields(0, func(field string, value []byte) bool {
		if field == "body" {
			found = bytes.Equal(value, big)
		}
		return true
	})
	if err != nil || !found {
		t.Fatalf("large stored value missing or different: %v", err)
	}
}

// BenchmarkSegmentCodec compares codecs on whole segments of the .go/.md
// files under ICE_SIZE_CORPUS (skipped when unset): build, merge of two segments,
// reading every stored document from a fresh segment, and segment size.
func BenchmarkSegmentCodec(b *testing.B) {
	dirs := os.Getenv("ICE_SIZE_CORPUS")
	if dirs == "" {
		b.Skip("ICE_SIZE_CORPUS not set")
	}
	docs, raw := sizeCorpus(b, filepath.SplitList(dirs))
	previous := compress.Algorithm
	b.Cleanup(func() { compress.Algorithm = previous })
	for _, name := range []string{"s2", "minlz"} {
		if err := compress.SetAlgorithm(name); err != nil {
			b.Fatal(err)
		}
		mem, _, err := New(docs, encodeNorm)
		if err != nil {
			b.Fatal(err)
		}
		var buf bytes.Buffer
		if _, err := mem.(*Segment).WriteTo(&buf, nil); err != nil {
			b.Fatal(err)
		}
		load := func(b *testing.B) *Segment {
			s, err := Load(segment.NewDataBytes(buf.Bytes()))
			if err != nil {
				b.Fatal(err)
			}
			return s.(*Segment)
		}
		run := func(op string, size int64, f func(*testing.B) error) {
			b.Run(op+"/"+name, func(b *testing.B) {
				b.SetBytes(size)
				b.ReportAllocs()
				for b.Loop() {
					if err := f(b); err != nil {
						b.Fatal(err)
					}
				}
				if op == "build" {
					b.ReportMetric(float64(buf.Len()), "segbytes")
				}
			})
		}
		run("build", int64(raw), func(*testing.B) error {
			_, _, err := New(docs, encodeNorm)
			return err
		})
		run("merge", 2*int64(raw), func(b *testing.B) error {
			// a dropped document makes the merge re-encode the stored chunks
			_, _, err := merge([]segment.Segment{load(b), load(b)}, []*roaring.Bitmap{roaring.BitmapOf(0), nil}, io.Discard, nil)
			return err
		})
		run("fetch", int64(raw), func(b *testing.B) error {
			s := load(b)
			for d := range s.Count() {
				if err := s.VisitStoredFields(d, func(string, []byte) bool { return true }); err != nil {
					return err
				}
			}
			return nil
		})
	}
}
