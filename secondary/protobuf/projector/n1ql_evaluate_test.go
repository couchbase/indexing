package protoProjector

import (
	"bytes"
	"compress/bzip2"
	"encoding/json"
	"fmt"
	"io/ioutil"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/couchbase/indexing/secondary/collatejson"
	"github.com/couchbase/indexing/secondary/common"
	qexpr "github.com/couchbase/query/expression"
	qvalue "github.com/couchbase/query/value"
	"github.com/golang/protobuf/proto"
)

// TODO:
//  1. add benchmark for different size of documents (small, medium, large)
//     and complex expressions.

var testdata = "../../tests/testdata"
var usersBzip2 = filepath.Join(testdata, "users.json.bz2")
var projectsBzip2 = filepath.Join(testdata, "projects.json.bz2")
var buf = make([]byte, 0, 10000)
var ieStats IndexEvaluatorStats

var doc150 = []byte(`{ "type": "user", "first-name": "Daniel", "last-name": "Fred", "age": 32, "emailid": "Daniel@gmail.com", "city": "Kathmandu", "gender": "female" }`)
var doc2000 = []byte(
	`{"age": 63, "city": "Kathmandu",
"obbligato":{"age": 38, 
"evaporable":{"age": 46, 
"Holothuridea":[[{"age": 50, 
"limeade":[{"age": 42, 
"Doug":null,"Zabian":4.280574703284054}],"whitefishery":54.124022995116874,"drochuil":[true,{"age": 45, 
"trophosphere":"dreamsiness","unwired":"inspirator","parochialist":null},["spoonmaking"],false,{"age": 16, 
"retractile":{"age": 51, 
"panatrophy":[null,[10.579402365014104,[[{"age": 18, 
"Charonian":"subspontaneous"}]],{"age": 32, 
"pock":"Aviculidae","piezoelectricity":[[null],"decision"],"triverbal":false,"Irvingesque":false,"Nheengatu":68.94658039778236,"Phororhacidae":"matins","euhemerism":[66.43333771445981,null],"sinful":[{"age": 47, 
"nonsilicated":{"age": 68, 
"taccada":60.329671903440165},"Hibernicism":{"age": 37, 
"integrable":{"age": 69, 
"stringiness":null,"accoy":65.22961374836026}},"transportable":{"age": 35, 
"scuppler":[43.57496753628395,88.19284469483115]},"orbitary":65.5529496197739,"tithonometer":"encomia","beater":[["haulmy",null],"misnavigation",[{"age": 41, 
"abrasive":{"age": 19, 
"bromeliaceous":"concause","gutte":null,"underborn":false},"prejudger":{"age": 76, 
"pagrus":"Oreodontidae","compromission": 20 },"chrysophilist":null,"biloculine":36.858326074373885,"unjesting":false,"annaline":{"age": 64, 
"monotype":{"age": 59, 
"reposefulness":66.99562477978547},"dipeptid":50.929176372173465},"nauther":[["conine"]]}],false]},"causer"]}],41.69318326741408,"unhumanness"]},"teaselwort":false},{"age": 74, 
"restrip":null,"eustachium":"unliable"},60.61783258512191],"disilicid":[[{"age": 25, 
"devitrify":true}],"interferant",43.34210006781631],"ligroine":{"age": 39, 
"championship":{"age": 25, 
"ebenaceous":"agalite","creatable":false}}},76.3274439158485]],"Cocceianism":null,"intercurrence":"pyribole"},"blissless":null,"indevoutly":16.193431336869093,"Labidura":{"age": 60, 
"horizontalize":57.07719697617387,"monotropaceous":true},"unalone":3.4689803154751875}}`)

func init() {
	fnames := []string{usersBzip2, projectsBzip2}

	for _, fname := range fnames {
		var ds []interface{}

		if f, err := os.Open(fname); err != nil {
			panic(err)
		} else {
			r := bzip2.NewReader(f)
			if data, err := ioutil.ReadAll(r); err != nil {
				panic(err)
			} else if err = json.Unmarshal(data, &ds); err != nil {
				panic(err)
			}
			f.Close()
		}
	}
}

func TestN1QLTransform150(t *testing.T) {
	cExprs, err := CompileN1QLExpression([]string{`city`, `age`})
	if err != nil {
		t.Fatal(err)
	}
	docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue(doc150, true))
	context := qexpr.NewIndexContext()
	secKey, _, err := N1QLTransform([]byte("docid"), docval, context, cExprs, 0, buf, &ieStats, false)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(secKey, encodeJSON(`["Kathmandu",32]`)) {
		t.Fatalf("evaluation failed %v", decodeCollateJSON(secKey))
	}
}

func TestN1QLTransform2000(t *testing.T) {
	cExprs, err := CompileN1QLExpression([]string{`city`, `age`})
	if err != nil {
		t.Fatal(err)
	}
	docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue(doc2000, true))
	context := qexpr.NewIndexContext()
	secKey, _, err := N1QLTransform([]byte("docid"), docval, context, cExprs, 0, buf, &ieStats, false)
	if err != nil {
		t.Fatal(err)
	}

	if !bytes.Equal(secKey, encodeJSON(`["Kathmandu",63]`)) {
		t.Fatalf("evaluation failed %v", decodeCollateJSON(secKey))
	}
}

func TestInvalidDocs(t *testing.T) {
	cExprs, err := CompileN1QLExpression([]string{`city`, `age`})
	if err != nil {
		t.Fatal(err)
	}
	expr := cExprs[0].(qexpr.Expression)
	context := qexpr.NewIndexContext()

	jsons := [][]byte{
		[]byte("nn"), []byte("10.ABCD"), []byte("[,,"), []byte("{:,"),
	}
	for _, json := range jsons {
		docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue(json, true))
		scalar, vector, err := expr.EvaluateForIndex(docval, context)
		t.Logf("scalar:%v vector:%v error:%v", scalar, vector, err)
	}
}

func TestValidAndInvalidVectors(t *testing.T) {

	dimension := 8
	validVectors := []qvalue.Value{
		qvalue.NewValue([]interface{}{1, 2, 3, 4, 5, 6, 7, 8}),
		qvalue.NewValue([]interface{}{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 0.0}),
		qvalue.NewValue([]interface{}{0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0}),
		qvalue.NewValue([]interface{}{math.MaxFloat32, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0 - math.MaxFloat32}),
		qvalue.NewValue([]interface{}{math.MaxFloat32, 2, 3, 4, 5, 6, 7, 0 - math.MaxFloat32}),
	}

	for _, vector := range validVectors {
		fmt.Printf("Validating vector: %v, dimension: %v\n", vector, dimension)
		_, err := validateVector(vector, dimension, false, false, false)

		if err != nil {
			t.Fatalf("Error observed while validating vector: %v, err: %v", vector, err)
		}
	}

	invalidVectors := []qvalue.Value{
		qvalue.NewValue([]interface{}{1.0, 2.0}),                                           // Dimensionality validation - less dimensions
		qvalue.NewValue([]interface{}{1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0}),        // Dimensionality validation - more dimensions
		qvalue.NewValue([]interface{}{math.MaxFloat64, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}), // Range of values
		qvalue.NewValue([]interface{}{0 - math.MaxFloat64, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}),
		qvalue.NewValue([]interface{}{"a", 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}),                                    // heterogenous data - string values
		qvalue.NewValue([]interface{}{map[string]interface{}{"name": "test"}, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0}), // Sub-document
		qvalue.NewValue('a'), // non-array data
	}

	for _, vector := range invalidVectors {
		fmt.Printf("Validating vector: %v, dimension: %v\n", vector, dimension)
		_, err := validateVector(vector, dimension, false, false, false)

		if err == nil {
			t.Fatalf("Error was not observed while validating vector: %v. Expected non-nil error", vector)
		}
	}

}

func BenchmarkCompileN1QLExpression(b *testing.B) {
	for i := 0; i < b.N; i++ {
		CompileN1QLExpression([]string{`age`})
	}
}

func BenchmarkN1QLTransform150(b *testing.B) {
	cExprs, _ := CompileN1QLExpression([]string{`age`})
	docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue(doc150, true))
	context := qexpr.NewIndexContext()
	for i := 0; i < b.N; i++ {
		N1QLTransform([]byte("docid"), docval, context, cExprs, 0, buf, &ieStats, false)
	}
}

func BenchmarkN1QLTransform2000(b *testing.B) {
	cExprs, _ := CompileN1QLExpression([]string{`age`})
	docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue(doc2000, true))
	context := qexpr.NewIndexContext()
	for i := 0; i < b.N; i++ {
		N1QLTransform([]byte("docid"), docval, context, cExprs, 0, buf, &ieStats, false)
	}
}

func BenchmarkAnnotatedValue(b *testing.B) {
	for i := 0; i < b.N; i++ {
		qvalue.NewAnnotatedValue(doc2000)
	}
}

func BenchmarkParsedValue(b *testing.B) {
	for i := 0; i < b.N; i++ {
		qvalue.NewAnnotatedValue(qvalue.NewParsedValue(doc2000, true))
	}
}

func encodeJSON(s string) []byte {
	codec := collatejson.NewCodec(16)
	out, _ := codec.Encode([]byte(s), make([]byte, 0, 10000))
	return out
}

func decodeCollateJSON(bs []byte) string {
	codec := collatejson.NewCodec(16)
	out, _ := codec.Decode(bs, make([]byte, 0, 10000))
	return string(out)
}

func TestSortSparseByIndices(t *testing.T) {
	tests := []struct {
		name            string
		indices         []uint32
		values          []float32
		expectedIndices []uint32
		expectedValues  []float32
	}{
		{
			name:            "already sorted",
			indices:         []uint32{1, 2, 3},
			values:          []float32{0.1, 0.2, 0.3},
			expectedIndices: []uint32{1, 2, 3},
			expectedValues:  []float32{0.1, 0.2, 0.3},
		},
		{
			name:            "reverse order",
			indices:         []uint32{3, 2, 1},
			values:          []float32{0.3, 0.2, 0.1},
			expectedIndices: []uint32{1, 2, 3},
			expectedValues:  []float32{0.1, 0.2, 0.3},
		},
		{
			name:            "random order",
			indices:         []uint32{5, 1, 3, 2, 4},
			values:          []float32{0.5, 0.1, 0.3, 0.2, 0.4},
			expectedIndices: []uint32{1, 2, 3, 4, 5},
			expectedValues:  []float32{0.1, 0.2, 0.3, 0.4, 0.5},
		},
		{
			name:            "single element",
			indices:         []uint32{42},
			values:          []float32{1.5},
			expectedIndices: []uint32{42},
			expectedValues:  []float32{1.5},
		},
		{
			name:            "empty slices",
			indices:         []uint32{},
			values:          []float32{},
			expectedIndices: []uint32{},
			expectedValues:  []float32{},
		},
		{
			name:            "large indices",
			indices:         []uint32{1000000, 100, 500000},
			values:          []float32{1.0, 0.1, 0.5},
			expectedIndices: []uint32{100, 500000, 1000000},
			expectedValues:  []float32{0.1, 0.5, 1.0},
		},
		{
			name:            "two elements swapped",
			indices:         []uint32{200, 100},
			values:          []float32{2.0, 1.0},
			expectedIndices: []uint32{100, 200},
			expectedValues:  []float32{1.0, 2.0},
		},
		{
			name:            "duplicate values different indices",
			indices:         []uint32{30, 10, 20},
			values:          []float32{0.5, 0.5, 0.5},
			expectedIndices: []uint32{10, 20, 30},
			expectedValues:  []float32{0.5, 0.5, 0.5},
		},
		{
			name:            "negative values",
			indices:         []uint32{3, 1, 2},
			values:          []float32{-0.3, -0.1, -0.2},
			expectedIndices: []uint32{1, 2, 3},
			expectedValues:  []float32{-0.1, -0.2, -0.3},
		},
		{
			name:            "mixed positive negative values",
			indices:         []uint32{50, 10, 30, 20, 40},
			values:          []float32{-5.0, 1.0, -3.0, 2.0, -4.0},
			expectedIndices: []uint32{10, 20, 30, 40, 50},
			expectedValues:  []float32{1.0, 2.0, -3.0, -4.0, -5.0},
		},
		{
			name:            "zero index included",
			indices:         []uint32{5, 0, 3},
			values:          []float32{0.5, 0.0, 0.3},
			expectedIndices: []uint32{0, 3, 5},
			expectedValues:  []float32{0.0, 0.3, 0.5},
		},
		{
			name:            "max uint32 index",
			indices:         []uint32{math.MaxUint32, 0, math.MaxUint32 - 1},
			values:          []float32{3.0, 1.0, 2.0},
			expectedIndices: []uint32{0, math.MaxUint32 - 1, math.MaxUint32},
			expectedValues:  []float32{1.0, 2.0, 3.0},
		},
		{
			name:            "sparse high-dimensional indices",
			indices:         []uint32{999999, 1, 500000, 250000, 750000},
			values:          []float32{5.0, 1.0, 3.0, 2.0, 4.0},
			expectedIndices: []uint32{1, 250000, 500000, 750000, 999999},
			expectedValues:  []float32{1.0, 2.0, 3.0, 4.0, 5.0},
		},
		{
			name:            "special float values",
			indices:         []uint32{3, 1, 2},
			values:          []float32{math.MaxFloat32, -math.MaxFloat32, 0.0},
			expectedIndices: []uint32{1, 2, 3},
			expectedValues:  []float32{-math.MaxFloat32, 0.0, math.MaxFloat32},
		},
		{
			name:            "very small float values",
			indices:         []uint32{3, 1, 2},
			values:          []float32{1e-38, 1e-37, 1e-39},
			expectedIndices: []uint32{1, 2, 3},
			expectedValues:  []float32{1e-37, 1e-39, 1e-38},
		},
		{
			name:            "nearly sorted with one swap needed",
			indices:         []uint32{1, 3, 2, 4, 5},
			values:          []float32{0.1, 0.3, 0.2, 0.4, 0.5},
			expectedIndices: []uint32{1, 2, 3, 4, 5},
			expectedValues:  []float32{0.1, 0.2, 0.3, 0.4, 0.5},
		},
		{
			name:            "interleaved pattern",
			indices:         []uint32{9, 1, 7, 3, 5},
			values:          []float32{0.9, 0.1, 0.7, 0.3, 0.5},
			expectedIndices: []uint32{1, 3, 5, 7, 9},
			expectedValues:  []float32{0.1, 0.3, 0.5, 0.7, 0.9},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sortSparseByIndices(tc.indices, tc.values)

			if len(tc.indices) != len(tc.expectedIndices) {
				t.Fatalf("indices length mismatch: got %d, expected %d", len(tc.indices), len(tc.expectedIndices))
			}

			for i := range tc.indices {
				if tc.indices[i] != tc.expectedIndices[i] {
					t.Errorf("indices[%d] = %d, expected %d", i, tc.indices[i], tc.expectedIndices[i])
				}
				if tc.values[i] != tc.expectedValues[i] {
					t.Errorf("values[%d] = %f, expected %f", i, tc.values[i], tc.expectedValues[i])
				}
			}
		})
	}
}

func TestValidateSparseVectorDimBounds(t *testing.T) {
	// A sparse vector is [[indices...], [values...]]
	mkSparse := func(indices []interface{}, values []interface{}) qvalue.Value {
		return qvalue.NewValue([]interface{}{indices, values})
	}

	tests := []struct {
		name        string
		vector      qvalue.Value
		expectedErr error
	}{
		{
			name:        "dim at max is accepted",
			vector:      mkSparse([]interface{}{0, common.MaxSparseVectorDim}, []interface{}{0.5, 0.5}),
			expectedErr: nil,
		},
		{
			name:        "dim one past max is rejected",
			vector:      mkSparse([]interface{}{0, common.MaxSparseVectorDim + 1}, []interface{}{0.5, 0.5}),
			expectedErr: ErrSparseDimOutOfBounds,
		},
		{
			// The dimension from MB-73406's panic report.
			name:        "dim from panic report is rejected",
			vector:      mkSparse([]interface{}{86353}, []interface{}{0.5}),
			expectedErr: ErrSparseDimOutOfBounds,
		},
		{
			name:        "negative dim still reports out of bounds",
			vector:      mkSparse([]interface{}{-1}, []interface{}{0.5}),
			expectedErr: ErrDataOutOfBounds,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := validateSparseVector(test.vector)
			if err != test.expectedErr {
				t.Fatalf("validateSparseVector(%v) err = %v, expected %v",
					test.vector, err, test.expectedErr)
			}
		})
	}
}

// The dim overflow must land in its own stat rather than falling through
// updateErrCount's switch, which would drop the rejection silently.
func TestSparseDimOutOfBoundsStat(t *testing.T) {
	var stats IndexEvaluatorStats
	stats.Init()

	stats.updateErrCount(ErrSparseDimOutOfBounds)

	errs := stats.GetVectorErrs()
	if got := errs["sparse_dim_out_of_bounds"]; got != 1 {
		t.Fatalf("sparse_dim_out_of_bounds = %v, expected 1. Full stats: %v", got, errs)
	}
}

func TestFitsFP16(t *testing.T) {
	tests := []struct {
		in   float32
		fits bool
	}{
		{0, true},
		{1e-8, true}, // rounds to zero
		{65504, true},
		{65519.99, true}, // rounds down to 65,504
		{-65519.99, true},
		{65520, false}, // rounds to Inf
		{-65520, false},
		{float32(65519.9999), false}, // 65,520 once converted to float32
		{1e6, false},
		{math.MaxFloat32, false},
		{float32(math.Inf(1)), false},
		{float32(math.NaN()), false},
	}
	for _, tt := range tests {
		if got := fitsFP16(tt.in); got != tt.fits {
			t.Errorf("fitsFP16(%v) = %v, want %v", tt.in, got, tt.fits)
		}
	}
}

func TestNeedsRangeCheck(t *testing.T) {
	tests := []struct {
		name                string
		format              common.VectorStorageFormat
		isCosine            bool
		persisted, centroid string
		want                bool
	}{
		{"fp16: fp32 (fields unset)", common.VECTOR_FORMAT_FP16, false, "", "", false},
		{"fp16: persisted fp16, centroids follow", common.VECTOR_FORMAT_FP16, false, "fp16", "fp16", true},
		{"fp16: persisted fp16, centroids fp32", common.VECTOR_FORMAT_FP16, false, "fp16", "", true},
		{"fp16: persisted fp32, centroids fp16", common.VECTOR_FORMAT_FP16, false, "", "fp16", true},
		{"fp16: persisted bf16, centroids fp16", common.VECTOR_FORMAT_FP16, false, "bf16", "fp16", true},
		{"fp16: bf16 only", common.VECTOR_FORMAT_FP16, false, "bf16", "bf16", false},
		{"fp16: cosine", common.VECTOR_FORMAT_FP16, true, "fp16", "fp16", false},
		{"bf16: persisted bf16", common.VECTOR_FORMAT_BF16, false, "bf16", "bf16", true},
		{"bf16: centroids bf16", common.VECTOR_FORMAT_BF16, false, "fp16", "bf16", true},
		{"bf16: fp16 only", common.VECTOR_FORMAT_BF16, false, "fp16", "fp16", false},
		{"bf16: cosine", common.VECTOR_FORMAT_BF16, true, "bf16", "bf16", false},
	}
	for _, tt := range tests {
		if got := needsRangeCheck(tt.format, tt.isCosine, tt.persisted, tt.centroid); got != tt.want {
			t.Errorf("%s: needsRangeCheck = %v, want %v", tt.name, got, tt.want)
		}
	}
}

func TestFitsBF16(t *testing.T) {
	tests := []struct {
		in   float32
		fits bool
	}{
		{0, true},
		{1e-44, true}, // rounds to zero
		{70000, true}, // too large for FP16, fine for BF16
		{1e38, true},
		{3.396177326406364e38, true},  // largest float32 that rounds to a finite BF16
		{3.39617752923046e38, false},  // first float32 that rounds to Inf
		{-3.39617752923046e38, false}, // negative
		{math.MaxFloat32, false},
		{float32(math.Inf(1)), false},
		{float32(math.NaN()), false},
	}
	for _, tt := range tests {
		if got := fitsBF16(tt.in); got != tt.fits {
			t.Errorf("fitsBF16(%v) = %v, want %v", tt.in, got, tt.fits)
		}
	}
}

func TestValidateVectorBF16Range(t *testing.T) {
	tests := []struct {
		name           string
		value          float64
		checkBF16Range bool
		wantErr        error
	}{
		{"too large for FP16 is fine", 70000, true, nil},
		{"largest fitting value", 3.396177326406364e38, true, nil},
		{"rounds to Inf", 3.39617752923046e38, true, ErrBF16OutOfRange},
		{"FP32 max", math.MaxFloat32, true, ErrBF16OutOfRange},
		{"negative FP32 max", -math.MaxFloat32, true, ErrBF16OutOfRange},
		{"FP32 max without check", math.MaxFloat32, false, nil},
		{"beyond float32 is still out of bounds", math.MaxFloat64, true, ErrDataOutOfBounds},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vector := qvalue.NewValue([]interface{}{0.5, tt.value, 0.25})
			_, err := validateVector(vector, 3, false, false, tt.checkBF16Range)
			if err != tt.wantErr {
				t.Fatalf("validateVector(%v) err = %v, want %v", tt.value, err, tt.wantErr)
			}
		})
	}
}

func TestBF16OutOfRangeStat(t *testing.T) {
	var stats IndexEvaluatorStats
	stats.Init()

	stats.updateErrCount(ErrBF16OutOfRange)

	errs := stats.GetVectorErrs()
	if got := errs["bf16_out_of_range"]; got != 1 {
		t.Fatalf("bf16_out_of_range = %v, expected 1. Full stats: %v", got, errs)
	}
}

// NewIndexEvaluator sets at most one range check: FP16 when either format is
// fp16 (it is the stricter limit), otherwise BF16 when either format is bf16.
func TestNewIndexEvaluatorRangeChecks(t *testing.T) {
	tests := []struct {
		name                string
		isCosine            bool
		persisted, centroid string
		wantFP16, wantBF16  bool
	}{
		{"fp32 (fields unset)", false, "", "", false, false},
		{"fp16", false, "fp16", "fp16", true, false},
		{"bf16", false, "bf16", "bf16", false, true},
		{"bf16 full vector, fp16 centroids", false, "bf16", "fp16", true, false},
		{"fp16 full vector, bf16 centroids", false, "fp16", "bf16", true, false},
		{"bf16 full vector, fp32 centroids", false, "bf16", "", false, true},
		{"cosine bf16", true, "bf16", "bf16", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defn := &IndexDefn{
				DefnID:          proto.Uint64(1),
				Bucket:          proto.String("b"),
				IsPrimary:       proto.Bool(false),
				Name:            proto.String("idx"),
				Using:           StorageType_memory_optimized.Enum(),
				ExprType:        ExprType_N1QL.Enum(),
				SecExpressions:  []string{"`emb`"},
				PartitionScheme: PartitionScheme_SINGLE.Enum(),
				HasVectorAttr:   []bool{true},
				Dimension:       proto.Uint64(4),
				IsCosine:        proto.Bool(tt.isCosine),
			}
			if tt.persisted != "" {
				defn.PersistedVectorFormat = proto.String(tt.persisted)
			}
			if tt.centroid != "" {
				defn.CentroidFormat = proto.String(tt.centroid)
			}
			inst := &IndexInst{InstId: proto.Uint64(7), State: IndexState_IndexActive.Enum(), Definition: defn}

			ie, err := NewIndexEvaluator(inst, FeedVersion_cheshireCat, "b")
			if err != nil {
				t.Fatal(err)
			}
			if ie.checkFP16Range != tt.wantFP16 || ie.checkBF16Range != tt.wantBF16 {
				t.Fatalf("checkFP16Range %v checkBF16Range %v, want %v %v",
					ie.checkFP16Range, ie.checkBF16Range, tt.wantFP16, tt.wantBF16)
			}
		})
	}
}

func TestValidateVectorFP16Range(t *testing.T) {
	tests := []struct {
		name           string
		value          float64
		checkFP16Range bool
		wantErr        error
	}{
		{"largest FP16 value", 65504, true, nil},
		{"rounds down to 65,504", 65519.99, true, nil},
		{"negative, rounds down", -65519.99, true, nil},
		{"overflows to Inf", 65520, true, ErrFP16OutOfRange},
		{"negative overflow", -65520, true, ErrFP16OutOfRange},
		{"float32 rounds up to 65,520", 65519.9999, true, ErrFP16OutOfRange},
		{"large value", 1e6, true, ErrFP16OutOfRange},
		{"tiny value rounds to zero", 1e-8, true, nil},
		{"large value without check", 1e6, false, nil},
		{"beyond float32 is still out of bounds", math.MaxFloat64, true, ErrDataOutOfBounds},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// The out-of-range value sits between valid ones.
			vector := qvalue.NewValue([]interface{}{0.5, tt.value, 0.25})
			vec, err := validateVector(vector, 3, false, tt.checkFP16Range, false)
			if err != tt.wantErr {
				t.Fatalf("validateVector(%v) err = %v, want %v", tt.value, err, tt.wantErr)
			}
			if err == nil && vec[1] != float32(tt.value) {
				t.Fatalf("validateVector(%v) stored %v, want %v", tt.value, vec[1], float32(tt.value))
			}
		})
	}
}

func TestGetValidVectorsFromArrayFP16(t *testing.T) {
	vectors := qvalue.Values{
		qvalue.NewValue([]interface{}{1.0, 2.0}),
		qvalue.NewValue([]interface{}{1.0, 70000.0}),
		qvalue.NewValue([]interface{}{3.0, 4.0}),
	}
	vecs, vals := getValidVectorsFromArray(vectors, 2, false, true, false, false)
	if len(vecs) != 2 || len(vals) != 2 {
		t.Fatalf("got %v vectors and %v values, want 2 and 2", len(vecs), len(vals))
	}
	if vecs[0][1] != 2 || vecs[1][1] != 4 {
		t.Fatalf("unexpected vectors kept: %v", vecs)
	}

	vecs, _ = getValidVectorsFromArray(vectors, 2, false, false, false, false)
	if len(vecs) != 3 {
		t.Fatalf("without the check got %v vectors, want 3", len(vecs))
	}
}

func TestFP16OutOfRangeStat(t *testing.T) {
	var stats IndexEvaluatorStats
	stats.Init()

	stats.updateErrCount(ErrFP16OutOfRange)

	errs := stats.GetVectorErrs()
	if got := errs["fp16_out_of_range"]; got != 1 {
		t.Fatalf("fp16_out_of_range = %v, expected 1. Full stats: %v", got, errs)
	}
}

// An out-of-range vector follows the existing invalid-vector rules: as the
// leading key the document is not indexed, otherwise the vector is indexed
// as NULL. Both are counted in fp16_out_of_range.
func TestFP16OutOfRangeLeadingAndNonLeadingKey(t *testing.T) {
	newEvaluator := func(t *testing.T, exprs []string, vectorPos int) *IndexEvaluator {
		cExprs, err := CompileN1QLExpression(exprs)
		if err != nil {
			t.Fatal(err)
		}
		stats := &IndexEvaluatorStats{}
		stats.Init()
		return &IndexEvaluator{
			skExprs:        cExprs,
			stats:          stats,
			arrayPos:       -1,
			isVectorIndex:  true,
			vectorPos:      vectorPos,
			dimension:      2,
			checkFP16Range: true,
		}
	}
	transform := func(t *testing.T, ie *IndexEvaluator, doc string) ([]byte, [][]float32) {
		docval := qvalue.NewAnnotatedValue(qvalue.NewParsedValue([]byte(doc), true))
		key, _, vectors, _, err := N1QLTransformForVectorIndex([]byte("docid"), docval,
			qexpr.NewIndexContext(), make([]byte, 0, 1024), ie)
		if err != nil {
			t.Fatal(err)
		}
		return key, vectors
	}
	inRange := `{"city": "Pune", "emb": [65504, 1]}`
	outOfRange := `{"city": "Pune", "emb": [65520, 1]}`

	t.Run("leading key", func(t *testing.T) {
		ie := newEvaluator(t, []string{"emb"}, 0)

		if key, vectors := transform(t, ie, inRange); key == nil || len(vectors) != 1 || vectors[0] == nil {
			t.Fatalf("in-range vector: key %v, vectors %v; want the vector indexed", key, vectors)
		}
		if key, vectors := transform(t, ie, outOfRange); key != nil || vectors != nil {
			t.Fatalf("out-of-range vector: key %v, vectors %v; want the document skipped", key, vectors)
		}
		if got := ie.stats.GetVectorErrs()["fp16_out_of_range"]; got != 1 {
			t.Fatalf("fp16_out_of_range = %v, want 1", got)
		}
	})

	t.Run("non-leading key", func(t *testing.T) {
		ie := newEvaluator(t, []string{"city", "emb"}, 1)

		key, vectors := transform(t, ie, outOfRange)
		if key == nil {
			t.Fatalf("out-of-range vector: document skipped, want it indexed with a NULL vector")
		}
		if len(vectors) != 1 || vectors[0] != nil {
			t.Fatalf("out-of-range vector: vectors %v, want a single nil vector", vectors)
		}
		if got := ie.stats.GetVectorErrs()["fp16_out_of_range"]; got != 1 {
			t.Fatalf("fp16_out_of_range = %v, want 1", got)
		}
	})
}
