package protoProjector

import (
	"errors"
	"fmt"
	math "math"
	"slices"
	"sort"
	"time"

	"github.com/couchbase/indexing/secondary/collatejson"
	"github.com/couchbase/indexing/secondary/common"
	"github.com/couchbase/indexing/secondary/logging"

	qexpr "github.com/couchbase/query/expression"
	"github.com/couchbase/query/value"

	qparser "github.com/couchbase/query/expression/parser"

	qvalue "github.com/couchbase/query/value"
)

var ErrInvalidVectorType = errors.New("The value of a VECTOR expression is expected to be an array of floats. Found non-array type")
var ErrInvalidVectorDimension = errors.New("Length of VECTOR in incoming document is different from the expected dimension")
var ErrHeterogenousVectorData = errors.New("All entries of a vector are expected to be floating point numbers. Found other data types")
var ErrDataOutOfBounds = errors.New("Value of the vector exceeds float32 range")
var ErrZeroVectorForCosine = errors.New("Zero vector for cosine distance")
var ErrFP16OutOfRange = errors.New("Value of the vector exceeds fp16 range (|x| >= 65520)")
var ErrBF16OutOfRange = errors.New("Value of the vector exceeds bf16 range (|x| >= 3.3961775e38)")
var ErrZeroSparseVector = errors.New("Zero sparse vector")
var ErrInvalidSparseVector = errors.New("Invalid sparse vector")
var ErrDuplicateIndicesSparseVector = errors.New("Sparse vector contains duplicate indices")
var ErrSparseDimOutOfBounds = fmt.Errorf("Sparse vector contains a dimension index greater than the maximum supported value of %v", common.MaxSparseVectorDim)

func getVectorStatStr(err error) string {
	switch err {
	case ErrInvalidVectorType:
		return "invalid_vec_type"
	case ErrInvalidVectorDimension:
		return "invalid_vec_dim"
	case ErrHeterogenousVectorData:
		return "heterogenous_vec_data"
	case ErrDataOutOfBounds:
		return "data_out_of_bounds"
	case ErrZeroVectorForCosine:
		return "zero_vector_for_cosine"
	case ErrFP16OutOfRange:
		return "fp16_out_of_range"
	case ErrBF16OutOfRange:
		return "bf16_out_of_range"
	case ErrInvalidSparseVector:
		return "invalid_sparse_vec"
	case ErrZeroSparseVector:
		return "zero_sparse_vec"
	case ErrDuplicateIndicesSparseVector:
		return "duplicate_indices_sparse_vec"
	case ErrSparseDimOutOfBounds:
		return "sparse_dim_out_of_bounds"
	}
	return err.Error()
}

// countN1qlTransformErr records a document that N1QLTransform declined to
// produce a key for because of a failure -- an EvaluateForIndex error, a nil
// scalar/array, or a collatejson encoding error. It is deliberately NOT called
// on the by-design paths (MISSING leading key, empty/missing leading array),
// which are expected and common.
//
// stats can be nil (some callers pass nil), so the check is mandatory.
func countN1qlTransformErr(stats *IndexEvaluatorStats) {
	if stats != nil {
		stats.ErrN1qlTransform.Add(1)
	}
}

// CompileN1QLExpression will take expressions defined in N1QL's DDL statement
// and compile them for evaluation.
func CompileN1QLExpression(expressions []string) ([]interface{}, error) {
	cExprs := make([]interface{}, 0, len(expressions))
	for _, expr := range expressions {
		cExpr, err := qparser.Parse(expr)
		if err != nil {
			arg1 := logging.TagUD(expr)
			logging.Errorf("CompileN1QLExpression() %v: %v\n", arg1, err)
			return nil, err
		}
		cExprs = append(cExprs, cExpr)
	}
	return cExprs, nil
}

var missing = qvalue.NewValue(string(collatejson.MissingLiteral))
var dummy_centroid = common.GenDummyCentroidId()

// N1QLTransform will use compiled list of expression from N1QL's DDL
// statement and evaluate a document using them to return a secondary
// key as JSON object.
func N1QLTransform(
	docid []byte, docval qvalue.AnnotatedValue, context qexpr.Context,
	cExprs []interface{}, numFlattenKeys int, encodeBuf []byte,
	stats *IndexEvaluatorStats, indexMissingLeadingKey bool) ([]byte,
	[]byte, error) {

	arrValue := make([]interface{}, 0, len(cExprs))
	isLeadingKey := !indexMissingLeadingKey
	for _, cExpr := range cExprs {
		expr := cExpr.(qexpr.Expression)
		start := time.Now()
		scalar, array, err := expr.EvaluateForIndex(docval, context)
		elapsed := time.Since(start)
		if stats != nil {
			stats.add(elapsed)
		}
		if err != nil {
			exprstr := qexpr.NewStringer().Visit(expr)
			fmsg := "EvaluateForIndex(%q) for docid %v, err: %v skip document"
			arg1 := logging.TagUD(exprstr)
			arg2 := logging.TagUD(string(docid))
			logging.Errorf(fmsg, arg1, arg2, err)
			countN1qlTransformErr(stats)
			return nil, nil, nil
		}
		isArray, _, isFlattened := expr.IsArrayIndexKey()
		if isArray == false {
			if scalar == nil { //nil is ERROR condition
				exprstr := qexpr.NewStringer().Visit(expr)
				fmsg := "EvaluateForIndex(%q) scalar=nil, skip document %v"
				arg1 := logging.TagUD(exprstr)
				arg2 := logging.TagUD(string(docid))
				logging.Errorf(fmsg, arg1, arg2)
				countN1qlTransformErr(stats)
				return nil, nil, nil
			}
			key := scalar
			if key.Type() == qvalue.MISSING && isLeadingKey {
				return nil, nil, nil
			} else if key.Type() == qvalue.MISSING {
				arrValue = append(arrValue, key)
				continue
			}
			isLeadingKey = false
			arrValue = append(arrValue, key)
		} else {
			if array == nil { //nil is ERROR condition
				exprstr := qexpr.NewStringer().Visit(expr)
				fmsg := "EvaluateForIndex(%q) array=nil, skip document %v"
				arg1 := logging.TagUD(exprstr)
				arg2 := logging.TagUD(string(docid))
				logging.Errorf(fmsg, arg1, arg2)
				countN1qlTransformErr(stats)
				return nil, nil, nil
			}
			if isLeadingKey {
				//if array is leading key and empty, skip indexing the entry
				if isArrayEmpty(array) {
					return nil, nil, nil
				}
				//if array is leading key and missing, skip indexing the entry
				if isArrayMissing(array) {
					return nil, nil, nil
				}

				if isFlattened {
					array = explodeArrayEntries(array, numFlattenKeys, isLeadingKey)
					if len(array) == 0 {
						return nil, nil, nil
					}
				}
			} else {
				if isFlattened {
					if isArrayEmpty(array) { // Populate "missing" for all keys
						array = populateValueForFlattenKeys(numFlattenKeys, missing)
					} else {
						array = explodeArrayEntries(array, numFlattenKeys, isLeadingKey)
					}
				} else {
					//if array is non-leading key and empty, treat it as missing
					if isArrayEmpty(array) {
						array = []qvalue.Value{missing}
					}
				}
			}

			isLeadingKey = false

			arrValue = append(arrValue, qvalue.NewValue([]qvalue.Value(array)))
		}
	}

	if len(cExprs) == 1 && len(arrValue) == 1 && docid == nil {
		// used for partition-key evaluation and where predicate.
		// Marshal partition-key and where as a basic JSON data-type.
		out, err := qvalue.NewValue(arrValue[0]).MarshalJSON()
		return out, nil, err

	} else if len(arrValue) > 0 {
		// The shape of the secondary key looks like,
		//     [expr1] - for simple key
		//     [expr1, expr2] - for composite key

		// in case we need to append docid to skeys, it is applicable
		// only when docid is not `nil`
		//if docid != nil {
		//    arrValue = append(arrValue, qvalue.NewValue(string(docid)))
		//}
		if encodeBuf != nil {
			out, newBuf, err := CollateJSONEncode(qvalue.NewValue(arrValue), encodeBuf)
			if err != nil {
				fmsg := "N1QLTransform[%v<-%v] CollateJSONEncode: index field for docid: %s (err: %v), instId: %v skip document"
				arg := logging.TagUD(docid)
				logging.Errorf(fmsg, stats.KeyspaceId, stats.Topic, arg, err, stats.InstId)
				countN1qlTransformErr(stats)
				return nil, newBuf, nil
			}
			return out, newBuf, err // return as collated JSON array
		}
		secKey := qvalue.NewValue(make([]interface{}, len(arrValue)))
		for i, key := range arrValue {
			secKey.SetIndex(i, key)
		}
		out, err := secKey.MarshalJSON()
		return out, nil, err // return as JSON array
	}
	return nil, nil, nil
}

func logError(fmsg string, expr qexpr.Expression, docid []byte, err error) {
	exprstr := qexpr.NewStringer().Visit(expr)
	arg1 := logging.TagUD(exprstr)
	arg2 := logging.TagUD(string(docid))
	logging.Errorf(fmsg, arg1, arg2, err)
}

// N1QLTransformForVectorIndex is same as N1QLTransform except that
// it does some additional checks for VECTOR indexes
func N1QLTransformForVectorIndex(
	docid []byte, docval qvalue.AnnotatedValue, context qexpr.Context,
	encodeBuf []byte, ie *IndexEvaluator) ([]byte, []byte, [][]float32, []int32, error) {

	cExprs, stats, numFlattenKeys := ie.skExprs, ie.stats, ie.numFlattenKeys

	arrValue := make([]interface{}, 0, len(cExprs))
	isLeadingKey := !ie.indexMissingLeadingKey || (ie.vectorPos == 0)

	keyPos := 0
	var vectors [][]float32

	for _, cExpr := range cExprs {
		expr := cExpr.(qexpr.Expression)
		start := time.Now()
		scalar, array, err := expr.EvaluateForIndex(docval, context)
		elapsed := time.Since(start)
		if stats != nil {
			stats.add(elapsed)
		}
		if err != nil {
			logError("EvaluateForIndex(%q) for docid %v, err: %v skip document", expr, docid, err)
			countN1qlTransformErr(stats)
			return nil, nil, nil, nil, nil
		}
		isArray, _, isFlattened := expr.IsArrayIndexKey()
		if isArray == false {
			if scalar == nil { //nil is ERROR condition
				logError("EvaluateForIndex(%q) scalar=nil, skip document %v", expr, docid, nil)
				countN1qlTransformErr(stats)
				return nil, nil, nil, nil, nil
			}
			key := scalar
			var vector []float32

			if key.Type() == qvalue.MISSING && isLeadingKey {
				return nil, nil, nil, nil, nil
			} else if key.Type() == qvalue.MISSING { // Missing and non-leading
				if keyPos == ie.vectorPos {
					vectors = append(vectors, nil) // index nil vector
				}
				arrValue = append(arrValue, key)
			} else {

				// Process vector entries. vectorPos will be >= 0 only when
				// a vector attribute has been defined for an expression. For
				// an expression with VECTOR attribute, we follow the below rules:
				//
				// a. If VECTOR entry is MISSING/NULL and it is leading key, the
				//    document will not be indexed
				// b. If VECTOR entry is MISSING/NULL and it is non-leading key,
				//    we index MISSING/NULL for the VECTOR entry
				// c. If the VECTOR entry is an invalid and it is leading key,
				//    the document will not be indexed
				// d. If the VECTOR entry is invalid and it is non-leading key,
				//    the VECTOR entry will be indexed as NULL
				if keyPos == ie.vectorPos {
					if ie.skExprsAttrs.IsSparseAttrAtPos(keyPos) {
						vector, err = validateSparseVector(key)
					} else {
						vector, err = validateVector(key, ie.dimension, ie.isCosine, ie.checkFP16Range, ie.checkBF16Range)
					}

					if err != nil { // invalid vector entry
						ie.stats.updateErrCount(err)
						if isLeadingKey { // Leading and invalid vector will not be indexed
							return nil, nil, nil, nil, nil
						} else {
							vectors = append(vectors, nil)
							arrValue = append(arrValue, qvalue.NULL_VALUE) // Invalid vectors will be indexed NULL
						}
					} else { // valid vector
						vectors = append(vectors, vector)
						arrValue = append(arrValue, dummy_centroid)
					}
				} else {
					arrValue = append(arrValue, key)
				}
			}
			isLeadingKey = false
		} else {
			// [VECTOR_TODO]: Add support for array expressions with VECTOR attribute
			if array == nil { //nil is ERROR condition
				logError("EvaluateForIndex(%q) array=nil, skip document %v", expr, docid, nil)
				countN1qlTransformErr(stats)
				return nil, nil, nil, nil, nil
			}

			if isLeadingKey {
				//if array is leading key and empty, skip indexing the entry
				if isArrayEmpty(array) {
					return nil, nil, nil, nil, nil
				}
				//if array is leading key and missing, skip indexing the entry
				if isArrayMissing(array) {
					return nil, nil, nil, nil, nil
				}

				if isFlattened {
					array = explodeArrayEntries(array, numFlattenKeys, isLeadingKey)
					if len(array) == 0 {
						return nil, nil, nil, nil, nil
					}
				} else if keyPos == ie.vectorPos { // array of vectors
					isSparseVector := ie.skExprsAttrs.IsSparseAttrAtPos(keyPos)
					vectors, array = getValidVectorsFromArray(array, ie.dimension, ie.isCosine, ie.checkFP16Range, ie.checkBF16Range, isSparseVector)
					if len(array) == 0 {
						return nil, nil, nil, nil, nil
					}
				}

			} else {
				if isFlattened {
					if isArrayEmpty(array) { // Populate "missing" for all keys
						array = populateValueForFlattenKeys(numFlattenKeys, missing)
					} else {
						array = explodeArrayEntries(array, numFlattenKeys, isLeadingKey)
					}
				} else {
					//if array is non-leading key and empty, treat it as missing
					if isArrayEmpty(array) {
						if keyPos == ie.vectorPos {
							return nil, nil, nil, nil, nil
						}
						array = []qvalue.Value{missing}
					} else if keyPos == ie.vectorPos {
						if isArrayMissing(array) {
							return nil, nil, nil, nil, nil
						}

						isSparseVector := ie.skExprsAttrs.IsSparseAttrAtPos(keyPos)
						vectors, array = getValidVectorsFromArray(array, ie.dimension, ie.isCosine, ie.checkFP16Range, ie.checkBF16Range, isSparseVector)
						if len(array) == 0 {
							return nil, nil, nil, nil, nil
						}
					}
				}
			}

			isLeadingKey = false

			arrValue = append(arrValue, qvalue.NewValue([]qvalue.Value(array)))
		}

		if isArray && isFlattened {
			keyPos += ie.numFlattenKeys
		} else {
			keyPos++
		}
	}

	if len(cExprs) == 1 && len(arrValue) == 1 && docid == nil {
		// used for partition-key evaluation and where predicate.
		// Marshal partition-key and where as a basic JSON data-type.
		out, err := qvalue.NewValue(arrValue[0]).MarshalJSON()
		return out, nil, nil, nil, err

	} else if len(arrValue) > 0 {
		// The shape of the secondary key looks like,
		//     [expr1] - for simple key
		//     [expr1, expr2] - for composite key

		// in case we need to append docid to skeys, it is applicable
		// only when docid is not `nil`
		//if docid != nil {
		//    arrValue = append(arrValue, qvalue.NewValue(string(docid)))
		//}
		if encodeBuf != nil {
			out, newBuf, centroidPos, err := CollateJSONEncode2(qvalue.NewValue(arrValue), encodeBuf, ie.vectorPos)
			if err != nil {
				fmsg := "N1QLTransformForVectorIndex[%v<-%v] CollateJSONEncode2: index field for docid: %s (err: %v), instId: %v skip document"
				arg := logging.TagUD(docid)
				logging.Errorf(fmsg, stats.KeyspaceId, stats.Topic, arg, err, stats.InstId)
				countN1qlTransformErr(stats)
				return nil, newBuf, nil, centroidPos, nil
			}
			return out, newBuf, vectors, centroidPos, err // return as collated JSON array
		}
		secKey := qvalue.NewValue(make([]interface{}, len(arrValue)))
		for i, key := range arrValue {
			secKey.SetIndex(i, key)
		}
		out, err := secKey.MarshalJSON()
		return out, nil, vectors, nil, err // return as JSON array
	}
	return nil, nil, nil, nil, nil
}

// EvaluateForIndex will cache the evaluated values for a document. Therefore, it is
// not advisable to populate array directly. E.g., if array[i] is [null] and if we
// explode array[i] for numFlattenKeys = 2, then array[i] would become [[null, null]].
// When an index with numFlattenKeys = 3 has to be evalated, query can use the cached
// array and it returns [[null, null]] instead of [null]. This would lead to incorrect
// results as the check array[i].Type() == qvalue.NULL would fail. Hence, do not directly
// override array
func explodeArrayEntries(array qvalue.Values, numFlattenKeys int, isLeadingKey bool) qvalue.Values {
	var newValues []qvalue.Value

	for i := range array {
		if array[i].Type() == qvalue.NULL {
			newValues = append(newValues, populateValueForFlattenKeys(numFlattenKeys, qvalue.NULL_VALUE)[0])
		} else if array[i].Type() == qvalue.MISSING {
			if isLeadingKey { // Skip indexing missing leading key
				continue
			}
			newValues = append(newValues, populateValueForFlattenKeys(numFlattenKeys, qvalue.MISSING_VALUE)[0])
		} else {
			leadingVal, ok := array[i].Index(0)
			if isLeadingKey && ok && leadingVal.Type() == qvalue.MISSING { // Skip indexing missing leading key
				continue
			}
			newValues = append(newValues, array[i])
		}
	}

	return newValues
}

func populateValueForFlattenKeys(numFlattenKeys int, value qvalue.Value) []qvalue.Value {
	flattenKeyVals := make(qvalue.Values, numFlattenKeys)
	for i := 0; i < numFlattenKeys; i++ {
		flattenKeyVals[i] = value
	}
	array := []qvalue.Value{qvalue.NewValue(flattenKeyVals)}
	return array
}

// For flattened array index, if the array is the leading expression
// in the index, filter all the values where the first key in
// the expression is MISSING. E.g., for the expression
// "distinct array flatten_keys(v.name, v.age, v.email) for v in friends"
// [[test 10 abcd@abcd.com] [MISSING 11 efgh@abcd.com]], the second
// entry in the array i.e. [MISSING 11 efgh@abcd.com] will be filtered from
// the result and only [test 10 abcd@abcd.com] is returned to the user
func filterArrayForMissingEntries(array qvalue.Values) qvalue.Values {
	index := 0 // Index is a monotonically increasing counter
	end := len(array)
	for index < end {
		if array[index] == nil {
			break
		}
		leadingVal, ok := array[index].Index(0)
		if ok && leadingVal.Type() == qvalue.MISSING {
			array[index] = array[end-1] // Swap with last element of the slice and set last element to nil
			array[end-1] = nil
			end--
		} else {
			index++
		}
	}
	return array[0:end]
}

func CollateJSONEncode(val qvalue.Value, encodeBuf []byte) ([]byte, []byte, error) {
	codec := collatejson.NewCodec(16)
	encoded, err := codec.EncodeN1QLValue(val, encodeBuf[:0])

	if err != nil && err.Error() == collatejson.ErrorOutputLen.Error() {
		valBytes, e1 := val.MarshalJSON()
		if e1 != nil {
			return append([]byte(nil), encoded...), nil, err
		}
		newBuf := make([]byte, 0, len(valBytes)*3)
		enc, e2 := codec.EncodeN1QLValue(val, newBuf)
		return append([]byte(nil), enc...), newBuf, e2
	}
	return append([]byte(nil), encoded...), nil, err
}

func CollateJSONEncode2(val qvalue.Value, encodeBuf []byte, fieldPos int) ([]byte, []byte, []int32, error) {
	codec := collatejson.NewCodec(16)
	codec.SetFieldPos(fieldPos)
	encoded, err := codec.EncodeN1QLValue(val, encodeBuf[:0])

	if err != nil && err.Error() == collatejson.ErrorOutputLen.Error() {
		valBytes, e1 := val.MarshalJSON()
		if e1 != nil {
			return append([]byte(nil), encoded...), nil, codec.GetEncodedPos(), err
		}
		newBuf := make([]byte, 0, len(valBytes)*3)
		enc, e2 := codec.EncodeN1QLValue(val, newBuf)
		return append([]byte(nil), enc...), newBuf, codec.GetEncodedPos(), e2
	}
	return append([]byte(nil), encoded...), nil, codec.GetEncodedPos(), err
}

func isArrayEmpty(array qvalue.Values) bool {
	return (len(array) == 0)
}

func isArrayMissing(array qvalue.Values) bool {
	return (len(array) == 1 && array[0].Type() == qvalue.MISSING)
}

func isArrayNull(array qvalue.Values) bool {
	return (len(array) == 1 && array[0].Type() == qvalue.NULL)
}

func validateSparseVector(vector qvalue.Value) ([]float32, error) {
	if vector.Type() != qvalue.ARRAY {
		return nil, ErrInvalidSparseVector
	}

	indices := make([]uint32, 0)
	values := make([]float32, 0)

	rawIndices, ok := vector.Index(0)
	if !ok {
		return nil, ErrInvalidSparseVector
	}
	rawValues, ok := vector.Index(1)
	if !ok {
		return nil, ErrInvalidSparseVector
	}

	if rawIndices.Type() != qvalue.ARRAY || rawValues.Type() != qvalue.ARRAY {
		return nil, ErrInvalidSparseVector
	}

	// Get indices
	for i := 0; ; i++ {
		v, ok := rawIndices.Index(i)
		if !ok {
			break
		}
		if v.Type() != qvalue.NUMBER {
			return nil, ErrInvalidSparseVector
		}
		vi := value.AsNumberValue(v).Float64()
		if vi < 0 {
			return nil, ErrDataOutOfBounds
		}
		// The storage layer encodes dims as uint16, so a document carrying a
		// larger index cannot be indexed at all. Reject it here, with the rest
		// of the sparse validation, rather than letting it reach the slice
		// where the quantizer's error path is fatal to the indexer.
		if vi > float64(common.MaxSparseVectorDim) {
			return nil, ErrSparseDimOutOfBounds
		}
		indices = append(indices, uint32(vi))
	}

	// Get values
	for i := 0; ; i++ {
		v, ok := rawValues.Index(i)
		if !ok {
			break
		}
		if v.Type() != qvalue.NUMBER {
			return nil, ErrInvalidSparseVector
		}
		vf := value.AsNumberValue(v).Float64()
		if vf < -math.MaxFloat32 || vf > math.MaxFloat32 {
			return nil, ErrDataOutOfBounds
		}
		values = append(values, float32(vf))
	}

	// Check if all values are zero and return nil if so
	allZero := true
	for _, v := range values {
		if v != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return nil, ErrZeroSparseVector
	}

	// Check if length of indices and values is same
	if len(indices) != len(values) {
		return nil, ErrInvalidSparseVector
	}

	// Sorts the indices slice in ascending order while keeping each value paired with its
	// corresponding index (values are reordered alongside indices).
	sortSparseByIndices(indices, values)

	// Merge indices and values into a single float32 array
	// Format will be [N, index0, index1, ....., indexN-1, value0, value1, ....., valueN-1]
	// Store N and indices as numeric float32 values
	n := len(indices)
	res := make([]float32, 2*n+1)
	res[0] = float32(n)
	for i := 0; i < n; i++ {
		if i < n-1 && indices[i] == indices[i+1] {
			return nil, ErrDuplicateIndicesSparseVector
		}
		res[i+1] = float32(indices[i])
		res[n+i+1] = values[i]
	}
	return res, nil
}

// fitsFP16 reports whether f can be stored as FP16 (IEEE 754 binary16, round
// to nearest, ties to even) without becoming ±Inf, that is |f| < 65,520. It
// uses the query helper behind ENCODE_VECTOR(..., "fp16"), so both apply the
// same rule.
func fitsFP16(f float32) bool {
	_, ok := qexpr.FP64ToFP16(float64(f))
	return ok
}

// fitsBF16 is the same for BF16: |f| < 3.3961775e38, the top 0.2% of the
// float32 range being the only values that become ±Inf.
func fitsBF16(f float32) bool {
	_, ok := qexpr.FP64ToBF16(float64(f))
	return ok
}

// validateVector checks a dense vector and returns it as float32. When
// checkFP16Range (checkBF16Range) is set, a vector with a value that FP16
// (BF16) cannot hold is rejected with ErrFP16OutOfRange (ErrBF16OutOfRange).
func validateVector(vector qvalue.Value, dimension int,
	isCosine, checkFP16Range, checkBF16Range bool) ([]float32, error) {
	if vector.Type() != qvalue.ARRAY {
		return nil, ErrInvalidVectorType
	}

	// [VECTOR_TODO]: Instead of allocating []float32 everytime, n1QL evalate can use a sync.Pool
	// object or a local buffer of []float32 to prevent the re-allocation everytime
	res := make([]float32, dimension)

	nonZeroCount := 0
	for i := 0; ; i++ {
		v, ok := vector.Index(i)
		if !ok || i >= dimension {
			if !ok && i == dimension {
				if isCosine && nonZeroCount == 0 {
					return nil, ErrZeroVectorForCosine
				}
				return res, nil
			} else {
				return nil, ErrInvalidVectorDimension
			}
		} else {
			if v.Type() != value.NUMBER {
				return nil, ErrHeterogenousVectorData
			}
			vf := value.AsNumberValue(v).Float64()
			if vf < -math.MaxFloat32 || vf > math.MaxFloat32 {
				return nil, ErrDataOutOfBounds
			}
			f := (float32)(vf)
			// Check the float32 value: it is what the indexer stores, and the
			// conversion can round a value just below the limit up to it.
			if checkFP16Range && !fitsFP16(f) {
				return nil, ErrFP16OutOfRange
			}
			if checkBF16Range && !fitsBF16(f) {
				return nil, ErrBF16OutOfRange
			}
			if vf != 0 {
				nonZeroCount++
			}
			res[i] = f
		}
	}
	return res, nil
}

func getValidVectorsFromArray(vectors qvalue.Values, dimension int,
	isCosine, checkFP16Range, checkBF16Range, isSparseVector bool) ([][]float32, []qvalue.Value) {
	var outVec [][]float32
	var outVal []qvalue.Value
	for i := range vectors {
		var vec []float32
		var err error
		if isSparseVector {
			vec, err = validateSparseVector(vectors[i])
		} else {
			vec, err = validateVector(vectors[i], dimension, isCosine, checkFP16Range, checkBF16Range)
		}
		if err != nil {
			// If vector is missing/null, then skip indexing the document
			continue
		} else {
			outVec = append(outVec, vec)
			outVal = append(outVal, qvalue.NewValue(dummy_centroid))
		}
	}
	return outVec, outVal
}

type sortByIndices struct {
	indices []uint32
	values  []float32
}

func (p sortByIndices) Len() int {
	return len(p.indices)
}

func (p sortByIndices) Less(i, j int) bool {
	return p.indices[i] < p.indices[j]
}

func (p sortByIndices) Swap(i, j int) {
	p.indices[i], p.indices[j] = p.indices[j], p.indices[i]
	p.values[i], p.values[j] = p.values[j], p.values[i]
}

// Sorts the indices slice in ascending order while keeping each value paired with its
// corresponding index (values are reordered alongside indices).
// It updates the underlying array passed to the function itself.
func sortSparseByIndices(indices []uint32, values []float32) {
	if slices.IsSorted(indices) {
		return
	}
	sort.Sort(sortByIndices{indices, values})
}
