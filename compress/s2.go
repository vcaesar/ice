/* Copyright 2022 Zinc Labs Inc. and Contributors
*
* Licensed under the Apache License, Version 2.0 (the "License");
* you may not use this file except in compliance with the License.
* You may obtain a copy of the License at
*
*     http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing, software
* distributed under the License is distributed on an "AS IS" BASIS,
* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
* See the License for the specific language governing permissions and
* limitations under the License.
 */

package compress

import (
	s2c "github.com/klauspost/compress/s2"
)

// S2Decompress decompresses a block using s2 algorithm.
func S2Decompress(dst, src []byte) ([]byte, error) {
	if n, err := s2c.DecodedLen(src); err == nil && n >= repeatRatio*len(src) {
		return decodeRepeats(dst, src)
	}
	return s2c.Decode(dst, src)
}

// S2Compress compresses a block using s2 algorithm.
func S2Compress(dst, src []byte) ([]byte, error) {
	//nolint:staticcheck // SA1019: the default until segments move off s2; see S2SnappyCompress.
	return s2c.EncodeBetter(dst, src), nil
}

// S2SnappyCompress is S2Compress without s2's deprecated encoders, and
// S2Decompress reads its blocks. Snappy is a subset of s2 whose copies stop
// at 64 bytes, so it folds long runs of them into s2 repeats.
func S2SnappyCompress(dst, src []byte) ([]byte, error) {
	if len(src) > s2c.MaxBlockSize {
		return nil, s2c.ErrTooLarge
	}
	if block := encodePeriodic(dst, src); block != nil {
		return block, nil
	}
	block := s2c.EncodeSnappyBetter(dst, src)
	const compactRatio = 8 // blocks this small are mostly copies
	if len(block) <= len(src)/compactRatio || len(block) < len(src) && hasLongCopies(block) {
		block = compactRepeats(block)
	}
	return block, nil
}
