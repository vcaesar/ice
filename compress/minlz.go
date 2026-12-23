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
	"github.com/klauspost/compress/s2"
	"github.com/minio/minlz"
)

// MinLZCompressionLevel is the block compression level passed to minlz.Encode.
var MinLZCompressionLevel = minlz.LevelBalanced

// MinLZDecompress decompresses a minlz, s2 or snappy block. Minlz blocks
// start with a 0 byte, which only an empty s2 block does.
func MinLZDecompress(dst, src []byte) ([]byte, error) {
	if len(src) > 0 && src[0] != 0 {
		// on failure minlz.Decode below reports its own error
		if n, err := s2.DecodedLen(src); err == nil && n <= s2.MaxBlockSize && n/repeatRatio >= len(src) {
			if out, err := decodeRepeats(dst, src); err == nil {
				return out, nil
			}
		}
	}

	return minlz.Decode(dst, src)
}

// MinLZCompress compresses a block using minlz algorithm, or s2 when the
// block is over minlz.MaxBlockSize; MinLZDecompress reads both.
func MinLZCompress(dst, src []byte, level int) ([]byte, error) {
	if len(src) > minlz.MaxBlockSize {
		if len(src) > s2.MaxBlockSize {
			return nil, minlz.ErrTooLarge
		}
		// Validate the level even when bypassing minlz.Encode.
		if err := minlz.WriterLevel(level)(new(minlz.Writer)); err != nil {
			return nil, err
		}
		return S2Compress(dst, src)
	}

	return minlz.Encode(dst, src, level)
}
