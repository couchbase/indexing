// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package vectorformat

import (
	"bytes"
	"encoding/base64"
	"math"
	"math/rand"
	"testing"
)

type format struct {
	name   string
	encode func([]byte, []float32) bool
	decode func([]float32, []byte)
	expAll uint16 // exponent bits set: Inf or NaN
}

var formats = []format{
	{"fp16", EncodeFP16, DecodeFP16, 0x7c00},
	{"bf16", EncodeBF16, DecodeBF16, 0x7f80},
}

func TestEncodeByteLayout(t *testing.T) {
	tests := []struct {
		name   string
		encode func([]byte, []float32) bool
		in     float32
		want   []byte // little-endian
	}{
		{"fp16 zero", EncodeFP16, 0, []byte{0x00, 0x00}},
		{"fp16 negative zero", EncodeFP16, float32(math.Copysign(0, -1)), []byte{0x00, 0x80}},
		{"fp16 0.5", EncodeFP16, 0.5, []byte{0x00, 0x38}},
		{"fp16 1", EncodeFP16, 1, []byte{0x00, 0x3c}},
		{"fp16 -2", EncodeFP16, -2, []byte{0x00, 0xc0}},
		{"fp16 max", EncodeFP16, 65504, []byte{0xff, 0x7b}},
		{"fp16 smallest subnormal", EncodeFP16, 0x1p-24, []byte{0x01, 0x00}},
		{"fp16 smallest normal", EncodeFP16, 0x1p-14, []byte{0x00, 0x04}},
		{"bf16 0.5", EncodeBF16, 0.5, []byte{0x00, 0x3f}},
		{"bf16 1", EncodeBF16, 1, []byte{0x80, 0x3f}},
		{"bf16 -2", EncodeBF16, -2, []byte{0x00, 0xc0}},
		{"bf16 1e6", EncodeBF16, 1e6, []byte{0x74, 0x49}},
	}
	for _, tt := range tests {
		got := make([]byte, 2)
		if !tt.encode(got, []float32{tt.in}) {
			t.Errorf("%s: encode reported %v as invalid", tt.name, tt.in)
			continue
		}
		if !bytes.Equal(got, tt.want) {
			t.Errorf("%s: got % x, want % x", tt.name, got, tt.want)
		}
	}
}

// The example from the design document: base64 BF16 "AD8AwElASjw=" holds
// [0.5, -2.0, 3.140625, 0.0123291015625].
func TestBF16DesignExample(t *testing.T) {
	blob, err := base64.StdEncoding.DecodeString("AD8AwElASjw=")
	if err != nil {
		t.Fatal(err)
	}
	want := []float32{0.5, -2.0, 3.140625, 0.0123291015625}

	got := make([]float32, len(want))
	DecodeBF16(got, blob)
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("component %d: got %v, want %v", i, got[i], want[i])
		}
	}

	enc := make([]byte, len(blob))
	if !EncodeBF16(enc, got) || !bytes.Equal(enc, blob) {
		t.Errorf("re-encode: got % x, want % x", enc, blob)
	}
}

// Every finite 16-bit value must survive decode then encode unchanged.
func TestRoundTripAllValues(t *testing.T) {
	for _, f := range formats {
		var b [2]byte
		var v [1]float32
		var out [2]byte
		for h := 0; h <= math.MaxUint16; h++ {
			if uint16(h)&f.expAll == f.expAll {
				continue // Inf or NaN
			}
			b[0], b[1] = byte(h), byte(h>>8)
			f.decode(v[:], b[:])
			if !f.encode(out[:], v[:]) {
				t.Fatalf("%s %#04x: decoded value %v reported invalid", f.name, h, v[0])
			}
			if out != b {
				t.Fatalf("%s %#04x: round trip gave % x", f.name, h, out)
			}
		}
	}
}

func TestEncodeRounding(t *testing.T) {
	tests := []struct {
		name   string
		encode func([]byte, []float32) bool
		in     float32
		want   uint16
	}{
		// Ties go to the even neighbour.
		{"fp16 tie down", EncodeFP16, 1 + 0x1p-11, 0x3c00},
		{"fp16 tie up", EncodeFP16, 1 + 3*0x1p-11, 0x3c02},
		{"fp16 above tie", EncodeFP16, 1 + 0x1p-11 + 0x1p-20, 0x3c01},
		{"bf16 tie down", EncodeBF16, 1 + 0x1p-8, 0x3f80},
		{"bf16 tie up", EncodeBF16, 1 + 3*0x1p-8, 0x3f82},
		{"bf16 above tie", EncodeBF16, 1 + 0x1p-8 + 0x1p-20, 0x3f81},
		// Between 65,504 and 65,520, FP16 rounds down to 65,504.
		{"fp16 just above max", EncodeFP16, 65510, 0x7bff},
		{"fp16 below overflow", EncodeFP16, math.Nextafter32(65520, 0), 0x7bff},
		{"fp16 negative below overflow", EncodeFP16, -math.Nextafter32(65520, 0), 0xfbff},
		// Too small for the smallest subnormal rounds to zero.
		{"fp16 underflow", EncodeFP16, 0x1p-26, 0x0000},
		{"bf16 largest finite", EncodeBF16, math.Float32frombits(0x7f7f0000), 0x7f7f},
	}
	for _, tt := range tests {
		var b [2]byte
		if !tt.encode(b[:], []float32{tt.in}) {
			t.Errorf("%s: %v reported invalid", tt.name, tt.in)
			continue
		}
		if got := uint16(b[0]) | uint16(b[1])<<8; got != tt.want {
			t.Errorf("%s: %v encoded as %#04x, want %#04x", tt.name, tt.in, got, tt.want)
		}
	}
}

func TestEncodeInvalid(t *testing.T) {
	inf := float32(math.Inf(1))
	nan := float32(math.NaN())
	tests := []struct {
		name   string
		encode func([]byte, []float32) bool
		in     float32
	}{
		{"fp16 overflow", EncodeFP16, 65520},
		{"fp16 negative overflow", EncodeFP16, -65520},
		{"fp16 large", EncodeFP16, 1e10},
		{"fp16 +Inf", EncodeFP16, inf},
		{"fp16 -Inf", EncodeFP16, -inf},
		{"fp16 NaN", EncodeFP16, nan},
		{"bf16 FP32 max rounds to Inf", EncodeBF16, math.MaxFloat32},
		{"bf16 negative FP32 max", EncodeBF16, -math.MaxFloat32},
		{"bf16 +Inf", EncodeBF16, inf},
		{"bf16 -Inf", EncodeBF16, -inf},
		{"bf16 NaN", EncodeBF16, nan},
	}
	for _, tt := range tests {
		// The invalid component sits between valid ones.
		src := []float32{0.25, tt.in, 0.75}
		if tt.encode(make([]byte, 2*len(src)), src) {
			t.Errorf("%s: %v reported valid", tt.name, tt.in)
		}
	}
}

// Encoding a 16-bit-representable vector must be lossless, and encoding any
// other vector must stay within the format's rounding error.
func TestRoundTripVector(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	src := make([]float32, 768)
	for i := range src {
		src[i] = float32(rng.NormFloat64())
	}
	for _, f := range formats {
		// Half a unit in the last place: FP16 keeps 10 mantissa bits, BF16 keeps 7.
		// FP16 subnormals (below 2^-14) have a fixed absolute step of 2^-24 instead.
		maxRelErr, minNormal := 0x1p-11, 0x1p-14
		if f.name == "bf16" {
			maxRelErr, minNormal = 0x1p-8, 0x1p-126
		}
		enc := make([]byte, 2*len(src))
		if !f.encode(enc, src) {
			t.Fatalf("%s: encode reported a valid vector invalid", f.name)
		}
		dec := make([]float32, len(src))
		f.decode(dec, enc)
		for i := range src {
			if math.Abs(float64(src[i])) < minNormal {
				if absErr := math.Abs(float64(dec[i] - src[i])); absErr > 0x1p-25 {
					t.Fatalf("%s component %d: %v decoded as %v, absolute error %g",
						f.name, i, src[i], dec[i], absErr)
				}
				continue
			}
			if relErr := math.Abs(float64(dec[i]-src[i]) / float64(src[i])); relErr > maxRelErr {
				t.Fatalf("%s component %d: %v decoded as %v, relative error %g",
					f.name, i, src[i], dec[i], relErr)
			}
		}

		// The decoded vector is exactly representable, so a second pass is lossless.
		enc2 := make([]byte, len(enc))
		if !f.encode(enc2, dec) || !bytes.Equal(enc, enc2) {
			t.Fatalf("%s: second encode changed the bytes", f.name)
		}
	}
}

func TestEmptyVector(t *testing.T) {
	for _, f := range formats {
		if !f.encode(nil, nil) {
			t.Errorf("%s: empty vector reported invalid", f.name)
		}
		f.decode(nil, nil)
	}
}

func TestLengthMismatchPanics(t *testing.T) {
	expectPanic := func(name string, fn func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s: expected a panic", name)
			}
		}()
		fn()
	}
	for _, f := range formats {
		expectPanic(f.name+" encode short dst", func() { f.encode(make([]byte, 3), make([]float32, 2)) })
		expectPanic(f.name+" encode long dst", func() { f.encode(make([]byte, 6), make([]float32, 2)) })
		expectPanic(f.name+" decode short src", func() { f.decode(make([]float32, 2), make([]byte, 3)) })
		expectPanic(f.name+" decode long src", func() { f.decode(make([]float32, 2), make([]byte, 6)) })
	}
}

func benchmarkVector() []float32 {
	rng := rand.New(rand.NewSource(1))
	v := make([]float32, 768)
	for i := range v {
		v[i] = float32(rng.NormFloat64())
	}
	return v
}

func BenchmarkEncode768(b *testing.B) {
	src := benchmarkVector()
	dst := make([]byte, 2*len(src))
	for _, f := range formats {
		b.Run(f.name, func(b *testing.B) {
			b.SetBytes(int64(len(dst)))
			for i := 0; i < b.N; i++ {
				f.encode(dst, src)
			}
		})
	}
}

func BenchmarkDecode768(b *testing.B) {
	src := benchmarkVector()
	dst := make([]float32, len(src))
	for _, f := range formats {
		enc := make([]byte, 2*len(src))
		f.encode(enc, src)
		b.Run(f.name, func(b *testing.B) {
			b.SetBytes(int64(len(enc)))
			for i := 0; i < b.N; i++ {
				f.decode(dst, enc)
			}
		})
	}
}
