// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package protoutil

import (
	"testing"

	c "github.com/couchbase/indexing/secondary/common"
)

func TestConvertIndexDefnToProtobufVectorFormats(t *testing.T) {
	newDefn := func(persisted, centroid c.VectorStorageFormat) c.IndexDefn {
		return c.IndexDefn{
			DefnId:        1,
			Bucket:        "b",
			Name:          "idx",
			ExprType:      c.N1QL,
			SecExprs:      []string{"`emb`"},
			IsVectorIndex: true,
			HasVectorAttr: []bool{true},
			VectorMeta: &c.VectorMetadata{
				IsBhive:               true,
				Dimension:             4,
				Similarity:            c.L2,
				PersistFullVector:     true,
				Quantizer:             &c.VectorQuantizer{Type: c.SQ, SQRange: c.SQ_8BIT},
				PersistedVectorFormat: persisted,
				CentroidFormat:        centroid,
			},
		}
	}

	tests := []struct {
		name                    string
		persisted, centroid     c.VectorStorageFormat
		wantPersisted, wantCent string // "" means the field is not set
	}{
		{"fp32 index sends neither", "", "", "", ""},
		{"explicit fp32 sends neither", c.VECTOR_FORMAT_FP32, c.VECTOR_FORMAT_FP32, "", ""},
		{"fp16, centroids follow", c.VECTOR_FORMAT_FP16, "", "fp16", "fp16"},
		{"fp16 full vector, fp32 centroids", c.VECTOR_FORMAT_FP16, c.VECTOR_FORMAT_FP32, "fp16", ""},
		{"fp32 full vector, fp16 centroids", "", c.VECTOR_FORMAT_FP16, "", "fp16"},
		{"bf16", c.VECTOR_FORMAT_BF16, "", "bf16", "bf16"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defn := ConvertIndexDefnToProtobuf(newDefn(tt.persisted, tt.centroid))

			if got := (defn.PersistedVectorFormat != nil); got != (tt.wantPersisted != "") {
				t.Fatalf("persistedVectorFormat set = %v, want %q", got, tt.wantPersisted)
			}
			if got := defn.GetPersistedVectorFormat(); got != tt.wantPersisted {
				t.Fatalf("persistedVectorFormat = %q, want %q", got, tt.wantPersisted)
			}
			if got := (defn.CentroidFormat != nil); got != (tt.wantCent != "") {
				t.Fatalf("centroidFormat set = %v, want %q", got, tt.wantCent)
			}
			if got := defn.GetCentroidFormat(); got != tt.wantCent {
				t.Fatalf("centroidFormat = %q, want %q", got, tt.wantCent)
			}
		})
	}
}
