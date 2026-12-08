// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

// Package vectorformat converts vectors between FP32 and the 16-bit formats,
// FP16 and BF16, used to persist vector data of an index.
//
// Each component is stored as a 16-bit pattern in little-endian byte order,
// 2 bytes per component. Rounding and validity rules are the ones used by the
// ENCODE_VECTOR and DECODE_VECTOR query functions, whose helpers are reused
// here so that indexing and query always produce the same bits:
//
//   - Encoding rounds to nearest, ties to even.
//   - A component that is NaN, ±Inf or too large for the format is invalid.
//     For FP16 that is any |x| >= 65,520, which would round to Inf; values
//     between 65,504 and 65,520 round down to 65,504.
//   - Decoding is lossless.
package vectorformat

import (
	"encoding/binary"
	"fmt"

	"github.com/couchbase/query/expression"
)

// elemSize is the number of bytes used to store one component.
const elemSize = 2

// EncodeFP16 converts src to FP16 and writes it to dst, which must be
// 2*len(src) bytes long. It returns false if any component is invalid for
// FP16, in which case dst is incomplete and must not be used.
func EncodeFP16(dst []byte, src []float32) bool {
	checkLen(dst, len(src))
	for i, f := range src {
		h, ok := expression.FP64ToFP16(float64(f))
		if !ok {
			return false
		}
		binary.LittleEndian.PutUint16(dst[i*elemSize:], h)
	}
	return true
}

// EncodeBF16 converts src to BF16 and writes it to dst, which must be
// 2*len(src) bytes long. It returns false if any component is invalid for
// BF16, in which case dst is incomplete and must not be used.
func EncodeBF16(dst []byte, src []float32) bool {
	checkLen(dst, len(src))
	for i, f := range src {
		h, ok := expression.FP64ToBF16(float64(f))
		if !ok {
			return false
		}
		binary.LittleEndian.PutUint16(dst[i*elemSize:], h)
	}
	return true
}

// DecodeFP16 converts the FP16 values in src, which must be 2*len(dst) bytes
// long, to FP32 and writes them to dst.
func DecodeFP16(dst []float32, src []byte) {
	checkLen(src, len(dst))
	for i := range dst {
		dst[i] = expression.FP16ToFP32(binary.LittleEndian.Uint16(src[i*elemSize:]))
	}
}

// DecodeBF16 converts the BF16 values in src, which must be 2*len(dst) bytes
// long, to FP32 and writes them to dst.
func DecodeBF16(dst []float32, src []byte) {
	checkLen(src, len(dst))
	for i := range dst {
		dst[i] = expression.BF16ToFP32(binary.LittleEndian.Uint16(src[i*elemSize:]))
	}
}

// checkLen panics if b does not hold exactly n components. A mismatch means
// the caller sized its buffer wrongly. Callers that read stored values must
// check the length themselves and report a mismatch as an error.
func checkLen(b []byte, n int) {
	if len(b) != n*elemSize {
		panic(fmt.Sprintf("vectorformat: buffer of %d bytes does not hold %d components", len(b), n))
	}
}
