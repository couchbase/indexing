// Copyright 2014-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package common

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/couchbase/indexing/secondary/logging"
)

type IndexKey []byte

type IndexerId string

const INDEXER_ID_NIL = IndexerId("")

// SecondaryKey is secondary-key in the shape of - [ val1, val2, ..., valN ]
// where value can be any golang data-type that can be serialized into JSON.
// simple-key shall be shaped as [ val ]
type SecondaryKey []interface{}

type Unbounded int

const (
	MinUnbounded Unbounded = -1
	MaxUnbounded           = 1
)

// IndexStatistics captures statistics for a range or a single key.
type IndexStatistics interface {
	Count() (int64, error)
	MinKey() (SecondaryKey, error)
	MaxKey() (SecondaryKey, error)
	DistinctCount() (int64, error)
	Bins() ([]IndexStatistics, error)
}

type IndexDefnId uint64
type IndexInstId uint64
type ShardId uint64
type PartnShardIdMap map[PartitionId][]ShardId

type ExprType string

const (
	JavaScript ExprType = "JavaScript"
	N1QL                = "N1QL"
)

type PartitionScheme string

const (
	KEY    PartitionScheme = "KEY"
	HASH                   = "HASH"
	RANGE                  = "RANGE"
	TEST                   = "TEST"
	SINGLE                 = "SINGLE"
)

type HashScheme int

const (
	CRC32 HashScheme = iota
)

func (s HashScheme) String() string {

	switch s {
	case CRC32:
		return "CRC32"
	}

	return "HASH_SCHEME_UNKNOWN"
}

type IndexState int

const (
	//Create Index Processed
	INDEX_STATE_CREATED IndexState = iota
	// Index is stream is ready
	INDEX_STATE_READY
	//Initial Build In Progress
	INDEX_STATE_INITIAL
	//Catchup In Progress
	INDEX_STATE_CATCHUP
	//Maitenance Stream
	INDEX_STATE_ACTIVE
	//Drop Index Processed
	INDEX_STATE_DELETED
	//Error State: not a persistent state -- but used in function return value
	INDEX_STATE_ERROR
	// Nil State (used for no-op / invalid) -- not a persistent state
	INDEX_STATE_NIL
	// Scheduled state: used for the indexes scheduled for creation.
	// Not a persistent state.
	INDEX_STATE_SCHEDULED
	// Recovered state: used for shard rebalance. Index data is recovered
	// from disk and index is waiting for build command
	INDEX_STATE_RECOVERED
)

func (s IndexState) String() string {

	switch s {
	case INDEX_STATE_CREATED:
		return "INDEX_STATE_CREATED"
	case INDEX_STATE_READY:
		return "INDEX_STATE_READY"
	case INDEX_STATE_INITIAL:
		return "INDEX_STATE_INITIAL"
	case INDEX_STATE_CATCHUP:
		return "INDEX_STATE_CATCHUP"
	case INDEX_STATE_ACTIVE:
		return "INDEX_STATE_ACTIVE"
	case INDEX_STATE_DELETED:
		return "INDEX_STATE_DELETED"
	case INDEX_STATE_ERROR:
		return "INDEX_STATE_ERROR"
	case INDEX_STATE_SCHEDULED:
		return "INDEX_STATE_SCHEDULED"
	case INDEX_STATE_RECOVERED:
		return "INDEX_STATE_RECOVERED"
	default:
		return "INDEX_STATE_UNKNOWN"
	}
}

type IndexerState int

const (
	//Active(processing mutation and scan)
	INDEXER_ACTIVE IndexerState = iota
	//Paused(not processing mutation/scan)
	INDEXER_PAUSED_MOI
	INDEXER_PREPARE_UNPAUSE_MOI
	//Initial Bootstrap
	INDEXER_BOOTSTRAP
)

func (s IndexerState) String() string {

	switch s {
	case INDEXER_ACTIVE:
		return "Active"
	case INDEXER_PAUSED_MOI:
		return "Paused"
	case INDEXER_PREPARE_UNPAUSE_MOI:
		return "PrepareUnpause"
	case INDEXER_BOOTSTRAP:
		return "Warmup"
	default:
		return "Invalid"
	}
}

// Consistency definition for index-scan queries.
type Consistency byte

const (
	// AnyConsistency indexer would return the most current
	// data available at the moment.
	AnyConsistency Consistency = iota + 1

	// SessionConsistency indexer would query the latest timestamp
	// from each KV node. It will ensure that the scan result is at
	// least as recent as the KV timestamp. In other words, this
	// option ensures the query result is at least as recent as what
	// the user session has observed so far.
	SessionConsistency

	// QueryConsistency indexer would accept a timestamp vector,
	// and make sure to return a stable data-set that is atleast as
	// recent as the timestamp-vector.
	QueryConsistency

	// SessionConsistencyStrict indexer would query the latest timestamp with
	// vbseqbos and vbuuids from each KV node. It will ensure that the
	// scan result is at least as recent as the KV timestamp. In other words,
	// this option ensures the query result is at least as recent as what
	// the user session has observed so far. Note that this consistency option
	// internal to indexer and not used in clients
	SessionConsistencyStrict
)

func (cons Consistency) String() string {
	switch cons {
	case AnyConsistency:
		return "ANY_CONSISTENCY"
	case SessionConsistency:
		return "SESSION_CONSISTENCY"
	case QueryConsistency:
		return "QUERY_CONSISTENCY"
	case SessionConsistencyStrict:
		return "SESSION_CONSISTENCY_STRICT"
	default:
		return "UNKNOWN_CONSISTENCY"
	}
}

type TrainingPhase byte

const (
	TRAINING_NOT_STARTED TrainingPhase = iota
	TRAINING_IN_PROGRESS
	TRAINING_COMPLETED
)

func (tp TrainingPhase) String() string {
	switch tp {
	case TRAINING_NOT_STARTED:
		return "TRAINING_NOT_STARTED"
	case TRAINING_IN_PROGRESS:
		return "TRAINING_IN_PROGRESS"
	case TRAINING_COMPLETED:
		return "TRAINING_COMPLETED"
	default:
		return "UNKNOWN_TRAINING_PHASE"
	}
}

type SecExprAttr uint32

// Note:
// * Keep these in sync with IkAttributes in query/datastore/index.go
// * Unit test TestIkAttributesMatchSecExprAttr should be updated to reflect the changes.
// IK_DESC IkAttributes = 1 << iota
// IK_MISSING
// IK_DENSE_VECTOR
// IK_SPARSE_VECTOR
// IK_MULTI_VECTOR
// IK_VECTOR  IkAttributes = IK_DENSE_VECTOR
// IK_VECTORS IkAttributes = (IK_DENSE_VECTOR | IK_SPARSE_VECTOR | IK_MULTI_VECTOR)
// IK_NONE    IkAttributes = 0x00
const (
	SEC_EXPR_ATTR_DESC SecExprAttr = 1 << iota // 1
	SEC_EXPR_ATTR_MISSING
	SEC_EXPR_ATTR_DENSE_VECTOR
	SEC_EXPR_ATTR_SPARSE_VECTOR
	SEC_EXPR_ATTR_MULTI_VECTOR
	SEC_EXPR_ATTR_VECTOR  SecExprAttr = SEC_EXPR_ATTR_DENSE_VECTOR
	SEC_EXPR_ATTR_VECTORS SecExprAttr = SEC_EXPR_ATTR_DENSE_VECTOR | SEC_EXPR_ATTR_SPARSE_VECTOR | SEC_EXPR_ATTR_MULTI_VECTOR
	SEC_EXPR_ATTR_NONE    SecExprAttr = 0x00
)

func (attr SecExprAttr) IsSparseVector() bool {
	return attr&SEC_EXPR_ATTR_SPARSE_VECTOR != 0
}

// SecExprAttrsArray is a named slice type for SecExprAttr that provides bounds-safe access methods.
// This is important for upgrade scenarios the SecExpressionsAttrs metadata field was introduced
// later (e.g. non-sparse, non-vector indexes pre 8.5.0)
type SecExprAttrsArray []SecExprAttr

// IsSparseAttrAtPos returns true only if the slice has been populated for the given key position
// AND the attribute at that position has the SPARSE_VECTOR bit set.
// Safely returns false when keyPos is out of range (including when the slice is empty for older
// indexes).
func (s SecExprAttrsArray) IsSparseAttrAtPos(keyPos int) bool {
	if keyPos < 0 || keyPos >= len(s) {
		return false
	}
	return s[keyPos].IsSparseVector()
}

// PopulateSecExprsAttrs derives the per key SecExprsAttrs bitmap from the
// independent Desc, HasVectorAttr and IndexMissingLeadingKey fields.
//
// SecExprsAttrs is added in 8.5.0. A definition that predates it, or one sent by
// a client that predates it, carries the key attributes only in the independent
// fields and would otherwise be seen as attribute less by every consumer of the
// bitmap. It is a no-op for a definition that already carries the bitmap.
func (idx *IndexDefn) PopulateSecExprsAttrs() {

	if len(idx.SecExprs) == 0 || len(idx.SecExprsAttrs) != 0 {
		return
	}

	attrs := make(SecExprAttrsArray, len(idx.SecExprs))
	for i := range idx.SecExprs {
		if i < len(idx.Desc) && idx.Desc[i] {
			attrs[i] |= SEC_EXPR_ATTR_DESC
		}
		if i < len(idx.HasVectorAttr) && idx.HasVectorAttr[i] {
			// Sparse and multi vectors are introduced along with SecExprsAttrs
			// in 8.5.0. A vector key on an older definition is a dense vector.
			attrs[i] |= SEC_EXPR_ATTR_DENSE_VECTOR
		}
	}

	// Only the leading key is tracked for MISSING on older definitions
	if idx.IndexMissingLeadingKey {
		attrs[0] |= SEC_EXPR_ATTR_MISSING
	}

	idx.SecExprsAttrs = attrs
}

// UnmarshalJSON gives every definition built from bytes a consistent
// SecExprsAttrs, whether it comes from recovered metadata or from an incoming
// DDL request, so that a caller need not know how its definition was decoded.
// It covers the definitions nested inside LocalIndexMetadata, IndexInst and the
// DDL tokens as well, none of which go through UnmarshallIndexDefn.
func (idx *IndexDefn) UnmarshalJSON(data []byte) error {

	// alias sheds the method set and avoids recursing into this function
	type indexDefn IndexDefn

	if err := json.Unmarshal(data, (*indexDefn)(idx)); err != nil {
		return err
	}

	idx.PopulateSecExprsAttrs()

	return nil
}

// IndexDefn represents the index definition as specified
// during CREATE INDEX
type IndexDefn struct {
	// Index Definition
	DefnId          IndexDefnId     `json:"defnId,omitempty"`
	Name            string          `json:"name,omitempty"`
	Using           IndexType       `json:"using,omitempty"`
	Bucket          string          `json:"bucket,omitempty"`
	BucketUUID      string          `json:"bucketUUID,omitempty"`
	IsPrimary       bool            `json:"isPrimary,omitempty"`
	SecExprs        []string        `json:"secExprs,omitempty"`
	ExprType        ExprType        `json:"exprType,omitempty"`
	PartitionScheme PartitionScheme `json:"partitionScheme,omitempty"`
	//PartitionKey is obsolete
	PartitionKey           string     `json:"partitionKey,omitempty"`
	WhereExpr              string     `json:"where,omitempty"`
	Desc                   []bool     `json:"desc,omitempty"`
	HasVectorAttr          []bool     `json:"hasVectorAttr,omitempty"`
	Deferred               bool       `json:"deferred,omitempty"`
	Immutable              bool       `json:"immutable,omitempty"`
	Nodes                  []string   `json:"nodes,omitempty"`
	IsArrayIndex           bool       `json:"isArrayIndex,omitempty"`
	IsArrayFlattened       bool       `json:"isArrayFlattened,omitempty"`
	NumReplica             uint32     `json:"numReplica,omitempty"`
	PartitionKeys          []string   `json:"partitionKeys,omitempty"`
	RetainDeletedXATTR     bool       `json:"retainDeletedXATTR,omitempty"`
	HashScheme             HashScheme `json:"hashScheme,omitempty"`
	NumReplica2            Counter    `json:"NumReplica2,omitempty"`
	Scope                  string     `json:"Scope,omitempty"`
	Collection             string     `json:"Collection,omitempty"`
	ScopeId                string     `json:"ScopeId,omitempty"`
	CollectionId           string     `json:"CollectionId,omitempty"`
	HasArrItemsCount       bool       `json:"hasArrItemsCount,omitempty"`
	IndexMissingLeadingKey bool       `json:"indexMissingLeadingKey,omitempty"`
	IsPartnKeyDocId        bool       `json:"isPartnKeyDocId,omitempty"`

	// Sizing info
	NumDoc        uint64  `json:"numDoc,omitempty"`
	SecKeySize    uint64  `json:"secKeySize,omitempty"`
	DocKeySize    uint64  `json:"docKeySize,omitempty"`
	ArrSize       uint64  `json:"arrSize,omitempty"`
	ResidentRatio float64 `json:"residentRatio,omitempty"`

	// transient field (not part of index metadata)
	// These fields are used for create index during DDL, rebalance, or restore
	InstVersion int         `json:"instanceVersion,omitempty"`
	ReplicaId   int         `json:"replicaId,omitempty"`
	InstId      IndexInstId `json:"instanceId,omitempty"`

	// Partitions contains either the IDs of all partitions in the
	// index, or in the case of a rebalance only that subset of IDs
	// of the specific partitions being moved by the current TransferToken.
	Partitions []PartitionId `json:"partitions,omitempty"`

	Versions      []int       `json:"versions,omitempty"`
	NumPartitions uint32      `json:"numPartitions,omitempty"`
	RealInstId    IndexInstId `json:"realInstId,omitempty"`

	// This variable captures the instance state at rebalance.
	// Used for shard rebalance so that indexer can decide whether
	// to recover index as deferred index or non-deferred index.
	//
	// Use "Deferred" flag alone is not sufficient for this purpose
	// as this flag can be true for indexes created with
	// "defer_build":true but the index can be built later.
	// If this variable is in INDEX_STATE_CREATED or INDEX_STATE_READY,
	// indexer would recover the index as INDEX_STATE_READY.
	// Otherwise, index would recover as INDEX_STATE_RECOVERED
	InstStateAtRebal IndexState `json:"instStateAtRebal,omitempty"`

	// As each partition of an index can go to different shard, track the
	// shardIds for each partition
	ShardIdsForDest map[PartitionId][]ShardId `json:"shardIdsForDest,omitempty"`

	// The value of this field is decided by planner at the time
	// of creating the index. The same value will be persisted in
	// index meta.
	// As each partition can go to different shard, the key to the map
	// is the partition and the value represents the alternate shardIds
	// for main and back index shards
	AlternateShardIds map[PartitionId][]string `json:"alternateShardIds,omitempty"`

	// For flattened array indexes, this field captures the unexploded version
	// of the secExprs
	UnexplodedSecExprs []string `json:"unexplodedSecExprs,omitempty"`

	// Pre-built expression statement which can be used in getIndexStatus
	// to avoid processing every time
	ExprStmt string `json:"exprStmt,omitempty"`

	// Include expressions are tracked separately from vector metadata
	// as a normal index can also be created with include columns. Such
	// a support does not exist at the time of writing this patch but
	// it can be added in future
	Include []string `json:"include,omitempty"`

	IsVectorIndex bool            `json:"isVectorIndex,omitempty"`
	VectorMeta    *VectorMetadata `json:"vectorMeta,omitempty"`

	// Populated at create time by the query client and, when absent, derived from
	// Desc/HasVectorAttr/IndexMissingLeadingKey on decode. See PopulateSecExprsAttrs.
	SecExprsAttrs SecExprAttrsArray `json:"secExprsAttrs,omitempty"`
}

// IndexInst is an instance of an Index(aka replica)
type IndexInst struct {
	InstId         IndexInstId
	Defn           IndexDefn
	State          IndexState
	RState         RebalanceState
	Stream         StreamId
	Pc             PartitionContainer
	Error          string
	BuildTs        []uint64
	Version        int
	ReplicaId      int
	Scheduled      bool
	StorageMode    string
	OldStorageMode string
	RealInstId     IndexInstId

	// Number of centroids that are required for training.
	// If Nlist is specified as a part of index definition,
	// it will be used directly. Otherwise, indexer will compute
	// it based on the number of items in the collection at the
	// time of index build. As each index instance can see different
	// items count depending on when the replica is being built, the
	// "Nlist" variable is tracked per index instance, for each partition
	// and not per definition
	Nlist map[PartitionId]int

	TrainingPhase TrainingPhase // Set to true once training is completed

	//per partition status of bhive index graph build
	BhiveGraphStatus map[PartitionId]bool
}

// IndexInstMap is a map from IndexInstanceId to IndexInstance
type IndexInstMap map[IndexInstId]IndexInst

// IndexInstList is a list of IndexInstances
type IndexInstList []IndexInst

func (idx IndexDefn) String() string {
	var str strings.Builder
	secExprs, _, _, _, _ := GetUnexplodedExprs(idx.SecExprs, idx.Desc, idx.HasVectorAttr, idx.SecExprsAttrs)
	fmt.Fprintf(&str, "DefnId: %v ", idx.DefnId)
	fmt.Fprintf(&str, "Name: %v ", idx.Name)
	fmt.Fprintf(&str, "Using: %v ", idx.Using)
	fmt.Fprintf(&str, "Bucket: %v ", idx.Bucket)
	fmt.Fprintf(&str, "Scope/Id: %v/%v ", idx.Scope, idx.ScopeId)
	fmt.Fprintf(&str, "Collection/Id: %v/%v ", idx.Collection, idx.CollectionId)
	fmt.Fprintf(&str, "IsPrimary: %v ", idx.IsPrimary)
	fmt.Fprintf(&str, "NumReplica: %v ", idx.GetNumReplica())
	fmt.Fprintf(&str, "InstVersion: %v ", idx.InstVersion)
	fmt.Fprintf(&str, "\n\t\tSecExprs: %v ", logging.TagUD(secExprs))
	fmt.Fprintf(&str, "\n\t\tSecExprsAttrs: %v ", idx.SecExprsAttrs) // Print exploded attributes
	fmt.Fprintf(&str, "\n\t\tDesc: %v", idx.Desc)
	fmt.Fprintf(&str, "\n\t\tHasVectorAttr: %v", idx.HasVectorAttr)
	fmt.Fprintf(&str, "\n\t\tIndexMissingLeadingKey: %v", idx.IndexMissingLeadingKey)
	fmt.Fprintf(&str, "\n\t\tIsPartnKeyDocId: %v", idx.IsPartnKeyDocId)
	fmt.Fprintf(&str, "\n\t\tPartitionScheme: %v ", idx.PartitionScheme)
	fmt.Fprintf(&str, "\n\t\tHashScheme: %v ", idx.HashScheme.String())
	fmt.Fprintf(&str, "\n\t\tDeferred: %v ", idx.Deferred)
	fmt.Fprintf(&str, "PartitionKeys: %v ", idx.PartitionKeys)
	fmt.Fprintf(&str, "WhereExpr: %v ", logging.TagUD(idx.WhereExpr))
	fmt.Fprintf(&str, "RetainDeletedXATTR: %v ", idx.RetainDeletedXATTR)
	fmt.Fprintf(&str, "\n\t\tAlternateShardIds: %v ", idx.AlternateShardIds)
	fmt.Fprintf(&str, "Include: %v ", idx.Include)
	fmt.Fprintf(&str, "IsVectorIndex: %v ", idx.IsVectorIndex)
	if idx.IsVectorIndex {
		fmt.Fprintf(&str, "\n\t\tVectorMeta: %v ", idx.VectorMeta)
	}
	return str.String()

}

// This function makes a copy of index definition, excluding any transient
// field.  It is a shallow copy (e.g. does not clone field 'Nodes').
func (idx IndexDefn) Clone() *IndexDefn {
	clone := &IndexDefn{
		DefnId:                 idx.DefnId,
		Name:                   idx.Name,
		Using:                  idx.Using,
		Bucket:                 idx.Bucket,
		BucketUUID:             idx.BucketUUID,
		Scope:                  idx.Scope,
		ScopeId:                idx.ScopeId,
		Collection:             idx.Collection,
		CollectionId:           idx.CollectionId,
		IsPrimary:              idx.IsPrimary,
		SecExprs:               idx.SecExprs,
		SecExprsAttrs:          idx.SecExprsAttrs,
		Desc:                   idx.Desc,
		HasVectorAttr:          idx.HasVectorAttr,
		ExprType:               idx.ExprType,
		PartitionScheme:        idx.PartitionScheme,
		PartitionKeys:          idx.PartitionKeys,
		HashScheme:             idx.HashScheme,
		WhereExpr:              idx.WhereExpr,
		Deferred:               idx.Deferred,
		Immutable:              idx.Immutable,
		Nodes:                  idx.Nodes,
		IsArrayIndex:           idx.IsArrayIndex,
		IsArrayFlattened:       idx.IsArrayFlattened,
		NumReplica:             idx.NumReplica,
		RetainDeletedXATTR:     idx.RetainDeletedXATTR,
		NumDoc:                 idx.NumDoc,
		SecKeySize:             idx.SecKeySize,
		DocKeySize:             idx.DocKeySize,
		ArrSize:                idx.ArrSize,
		NumReplica2:            idx.NumReplica2,
		HasArrItemsCount:       idx.HasArrItemsCount,
		IndexMissingLeadingKey: idx.IndexMissingLeadingKey,
		IsPartnKeyDocId:        idx.IsPartnKeyDocId,
		UnexplodedSecExprs:     idx.UnexplodedSecExprs,
		ExprStmt:               idx.ExprStmt,
		Include:                idx.Include,
		IsVectorIndex:          idx.IsVectorIndex,
		VectorMeta:             idx.VectorMeta.Clone(),
	}

	clone.ShardIdsForDest = make(map[PartitionId][]ShardId)
	for k, v := range idx.ShardIdsForDest {
		clone.ShardIdsForDest[k] = v
	}

	clone.AlternateShardIds = make(map[PartitionId][]string)
	for k, v := range idx.AlternateShardIds {
		clone.AlternateShardIds[k] = v
	}

	return clone
}

func (idx *IndexDefn) HasDescending() bool {

	if idx.Desc != nil {
		for _, d := range idx.Desc {
			if d {
				return true
			}
		}
	}
	return false

}

func (idx *IndexDefn) HasSparseVector() bool {
	for _, attr := range idx.SecExprsAttrs {
		if attr.IsSparseVector() {
			return true
		}
	}
	return false
}

func (idx *IndexDefn) GetNumReplica() int {

	numReplica, hasValue := idx.NumReplica2.Value()
	if !hasValue {
		return int(idx.NumReplica)
	}

	return int(numReplica)
}

// This function will set the default scope and collection name if empty.
// This function can be used for handling upgrade of objects creaed in
// pre-collection era.
func (idx *IndexDefn) SetCollectionDefaults() {
	if idx.Scope == "" {
		idx.Scope = DEFAULT_SCOPE
		idx.ScopeId = DEFAULT_SCOPE_ID
	}

	if idx.Collection == "" {
		idx.Collection = DEFAULT_COLLECTION
		idx.CollectionId = DEFAULT_COLLECTION_ID
	}
}

func (idx *IndexDefn) IndexOnCollection() bool {
	// Empty scope OR collection name is not expected. Assume that the index
	// definition is not upgraded yet.
	if idx.Scope == "" || idx.Collection == "" {
		return false
	}

	if idx.Scope == DEFAULT_SCOPE && idx.Collection == DEFAULT_COLLECTION {
		return false
	}

	return true
}

func (idx *IndexDefn) KeyspaceId(streamId StreamId) string {

	//index created pre CC will have empty scope/collection
	if idx.Scope == "" && idx.Collection == "" {
		return idx.Bucket
	}

	if streamId == INIT_STREAM {
		//for default scope/collection, always use bucket as keyspaceId for
		//backward compatibility
		if idx.Scope == DEFAULT_SCOPE && idx.Collection == DEFAULT_COLLECTION {
			return idx.Bucket
		} else {
			return strings.Join([]string{idx.Bucket, idx.Scope, idx.Collection}, ":")
		}
	} else {
		return idx.Bucket
	}

}

func (idxDefn *IndexDefn) FullyQualifiedName() string {
	if idxDefn.Scope == "" && idxDefn.Collection == "" {
		return strings.Join([]string{idxDefn.Bucket, idxDefn.Name}, ":")
	} else {
		return strings.Join([]string{idxDefn.Bucket, idxDefn.Scope, idxDefn.Collection, idxDefn.Name}, ":")
	}
}

func (defn *IndexDefn) GetVectorKeyPosExploded() (vectorPos int) {
	for posn, isVectorKey := range defn.HasVectorAttr {
		if isVectorKey {
			return posn
		}
	}
	return -1
}

func (defn *IndexDefn) IsBhive() bool {
	if defn.IsVectorIndex && defn.VectorMeta != nil && defn.VectorMeta.IsBhive == true {
		return true
	}
	return false
}

func (defn *IndexDefn) NonBhiveVectorIndex() bool {
	if defn.IsVectorIndex && defn.VectorMeta != nil && defn.VectorMeta.IsBhive == false {
		return true
	}
	return false
}

func (defn *IndexDefn) IsComposite() bool {
	if defn.IsVectorIndex && defn.VectorMeta != nil && defn.VectorMeta.IsCompositeIndex == true {
		return true
	}
	return false
}

func (idx IndexInst) IsProxy() bool {
	return idx.RealInstId != 0
}

// If pendingBuild and !PendingDelete, then instance state will be set to initial (shard rebalance)
// and active (dcp rebalance) by planner
func (idx *IndexInst) IsPendingBuild() bool {
	return (idx.Defn.InstStateAtRebal == INDEX_STATE_CREATED ||
		idx.Defn.InstStateAtRebal == INDEX_STATE_READY) &&
		(idx.State == INDEX_STATE_INITIAL || idx.State == INDEX_STATE_ACTIVE)
}

func (idx IndexInst) String() string {

	str := "\n"
	str += fmt.Sprintf("\tInstId: %v\n", idx.InstId)
	str += fmt.Sprintf("\tDefn: %v\n", idx.Defn)
	str += fmt.Sprintf("\tState: %v\n", idx.State)
	str += fmt.Sprintf("\tRState: %v\n", idx.RState)
	str += fmt.Sprintf("\tStream: %v\n", idx.Stream)
	str += fmt.Sprintf("\tVersion: %v\n", idx.Version)
	str += fmt.Sprintf("\tReplicaId: %v\n", idx.ReplicaId)
	if idx.RealInstId != 0 {
		str += fmt.Sprintf("\tRealInstId: %v\n", idx.RealInstId)
	}
	str += fmt.Sprintf("\tPartitionContainer: %v", idx.Pc)
	if idx.Defn.IsVectorIndex {
		str += fmt.Sprintf("\n\tTrainingPhase: %v\n", idx.TrainingPhase)
		str += fmt.Sprintf("\tError: %v\n", idx.Error)
	}
	return str

}

func (idx IndexInst) DisplayName() string {

	return FormatIndexInstDisplayName(idx.Defn.Name, idx.ReplicaId)
}

func FormatIndexInstDisplayName(name string, replicaId int) string {

	return FormatIndexPartnDisplayName(name, replicaId, 0, false)
}

func FormatIndexPartnDisplayName(name string, replicaId int, partitionId int, isPartition bool) string {

	if isPartition {
		name = fmt.Sprintf("%v %v", name, partitionId)
	}

	if replicaId != 0 {
		return fmt.Sprintf("%v (replica %v)", name, replicaId)
	}

	return name
}

// StreamId represents the possible logical mutation streams (IDs defined below).
type StreamId uint16

// Logical stream types (StreamId values)
const (
	NIL_STREAM StreamId = iota // must be first (for loops)
	MAINT_STREAM
	CATCHUP_STREAM
	INIT_STREAM
	ALL_STREAMS // a dummy; must be last (for loops)
)

func (s StreamId) String() string {

	switch s {
	case MAINT_STREAM:
		return "MAINT_STREAM"
	case CATCHUP_STREAM:
		return "CATCHUP_STREAM"
	case INIT_STREAM:
		return "INIT_STREAM"
	case NIL_STREAM:
		return "NIL_STREAM"
	default:
		return "INVALID_STREAM"
	}
}

func GetStreamId(stream string) StreamId {
	switch stream {
	case "MAINT_STREAM":
		return MAINT_STREAM
	case "INIT_STREAM":
		return INIT_STREAM
	case "NIL_STREAM":
		return NIL_STREAM
	case "CATCHUP_STREAM":
		return CATCHUP_STREAM
	default:
		return ALL_STREAMS
	}
}

// RebalanceState (or "RState") gives the state of an *index instance*, NOT the state of rebalance,
// which may not even be going on. Instances whose RebalanceState is something *other than*
// REBAL_ACTIVE are currently involved in a rebalance.
type RebalanceState int

const (
	REBAL_ACTIVE         RebalanceState = iota // 0 = instance is active (normal state); rebalance is NOT manipulating this inst
	REBAL_PENDING                              // rebalance instance move not yet complete
	REBAL_NIL                                  // rebalance action canceled but instance not returned to active state
	REBAL_MERGED                               // instance is a proxy that has already been merged to the real instance
	REBAL_PENDING_DELETE                       // tombstone for deleted partition
)

func (s RebalanceState) String() string {

	switch s {
	case REBAL_ACTIVE:
		return "RebalActive"
	case REBAL_PENDING:
		return "RebalPending"
	case REBAL_MERGED:
		return "Merged"
	case REBAL_PENDING_DELETE:
		return "PendingDelete"
	default:
		return "Invalid"
	}
}

func (idx IndexInstMap) String() string {

	str := "\n"
	for i, index := range idx {
		str += fmt.Sprintf("\tInstanceId: %v ", i)
		str += fmt.Sprintf("Name: %v ", index.Defn.Name)
		str += fmt.Sprintf("Keyspace: %v:%v:%v ", index.Defn.Bucket,
			index.Defn.Scope, index.Defn.Collection)
		str += fmt.Sprintf("State: %v ", index.State)
		if index.Defn.IsVectorIndex {
			str += fmt.Sprintf("TrainingPhase: %v ", index.TrainingPhase)
		}
		str += fmt.Sprintf("Stream: %v ", index.Stream)
		str += fmt.Sprintf("RState: %v ", index.RState)
		str += fmt.Sprintf("Version: %v ", index.Version)
		str += fmt.Sprintf("ReplicaId: %v ", index.ReplicaId)
		if index.RealInstId != 0 {
			str += fmt.Sprintf("RealInstId: %v ", index.RealInstId)
		}
		str += "\n"
	}
	return str

}

func (idx IndexInstList) String() string {

	str := "\n"
	for _, index := range idx {
		str += fmt.Sprintf("\tInstanceId: %v ", index.InstId)
		str += fmt.Sprintf("Name: %v ", index.Defn.Name)
		str += fmt.Sprintf("Keyspace: %v:%v:%v ", index.Defn.Bucket,
			index.Defn.Scope, index.Defn.Collection)
		str += fmt.Sprintf("State: %v ", index.State)
		str += fmt.Sprintf("Stream: %v ", index.Stream)
		str += fmt.Sprintf("RState: %v ", index.RState)
		str += fmt.Sprintf("Version: %v ", index.Version)
		str += fmt.Sprintf("ReplicaId: %v ", index.ReplicaId)
		if index.RealInstId != 0 {
			str += fmt.Sprintf("RealInstId: %v ", index.RealInstId)
		}
		str += "\n"
	}
	return str

}

func CopyIndexInstMap(inMap IndexInstMap) IndexInstMap {

	outMap := make(IndexInstMap)
	for k, v := range inMap {
		vv := v
		vv.Pc = v.Pc.Clone()

		vv.Nlist = make(map[PartitionId]int)
		for partnId, nlist := range v.Nlist {
			vv.Nlist[partnId] = nlist
		}

		vv.BhiveGraphStatus = make(map[PartitionId]bool)
		for partnId, status := range v.BhiveGraphStatus {
			vv.BhiveGraphStatus[partnId] = status
		}

		outMap[k] = vv
	}
	return outMap
}

func CopyIndexInstList(inList []IndexInst) []IndexInst {
	outList := make([]IndexInst, len(inList))
	for i, v := range inList {
		vv := v
		if v.Pc != nil {
			vv.Pc = v.Pc.Clone()
		}

		vv.Nlist = make(map[PartitionId]int)
		for partnId, nlist := range v.Nlist {
			vv.Nlist[partnId] = nlist
		}

		vv.BhiveGraphStatus = make(map[PartitionId]bool)
		for partnId, status := range v.BhiveGraphStatus {
			vv.BhiveGraphStatus[partnId] = status
		}

		outList[i] = vv
	}
	return outList
}

// Create a copy of IndexInstMap by fixing Immutable flag
// in each instance's IndexDefn
func CopyIndexInstMap2(inMap IndexInstMap) IndexInstMap {

	outMap := make(IndexInstMap)
	for k, v := range inMap {
		vv := v
		vv.Pc = v.Pc.Clone()
		vv.Defn.Immutable = GetImmutableFlag(v.Defn)

		vv.Nlist = make(map[PartitionId]int)
		for partnId, nlist := range v.Nlist {
			vv.Nlist[partnId] = nlist
		}

		vv.BhiveGraphStatus = make(map[PartitionId]bool)
		for partnId, status := range v.BhiveGraphStatus {
			vv.BhiveGraphStatus[partnId] = status
		}

		outMap[k] = vv
	}
	return outMap
}

func (inst IndexInst) IsTrained() bool {
	return inst.TrainingPhase == TRAINING_COMPLETED
}

func GetImmutableFlag(defn IndexDefn) bool {
	immutable := IsPartitioned(defn.PartitionScheme)
	if len(defn.WhereExpr) > 0 {
		immutable = false
	}
	return immutable
}

func MarshallIndexDefn(defn *IndexDefn) ([]byte, error) {

	buf, err := json.Marshal(&defn)
	if err != nil {
		return nil, err
	}

	return buf, nil
}

func UnmarshallIndexDefn(data []byte) (*IndexDefn, error) {

	defn := new(IndexDefn)
	if err := json.Unmarshal(data, defn); err != nil {
		return nil, err
	}

	return defn, nil
}

func MarshallIndexInst(inst *IndexInst) ([]byte, error) {

	buf, err := json.Marshal(&inst)
	if err != nil {
		return nil, err
	}

	return buf, nil
}

func UnmarshallIndexInst(data []byte) (*IndexInst, error) {

	inst := new(IndexInst)
	if err := json.Unmarshal(data, inst); err != nil {
		return nil, err
	}

	return inst, nil
}

func NewIndexDefnId() (IndexDefnId, error) {
	uuid, err := NewUUID()
	if err != nil {
		return IndexDefnId(0), err
	}

	return IndexDefnId(uuid.Uint64()), nil
}

func NewIndexInstId() (IndexInstId, error) {
	uuid, err := NewUUID()
	if err != nil {
		return IndexInstId(0), err
	}

	return IndexInstId(uuid.Uint64()), nil
}

func IsPartitioned(scheme PartitionScheme) bool {
	return len(scheme) != 0 && scheme != SINGLE
}

// IndexSnapType represents the snapshot type
// created in indexer storage
type IndexSnapType uint16

const (
	NO_SNAP IndexSnapType = iota
	DISK_SNAP
	INMEM_SNAP
	FORCE_COMMIT
	NO_SNAP_OSO
	INMEM_SNAP_OSO
	DISK_SNAP_OSO
	FORCE_COMMIT_MERGE
	// Commit forced to create recovery points for bhive indexes only. Other
	// indexes of the keyspace are not committed by it.
	FORCE_COMMIT_BHIVE
)

func (s IndexSnapType) String() string {

	switch s {
	case NO_SNAP:
		return "NO_SNAP"
	case DISK_SNAP:
		return "DISK_SNAP"
	case INMEM_SNAP:
		return "INMEM_SNAP"
	case FORCE_COMMIT:
		return "FORCE_COMMIT"
	case NO_SNAP_OSO:
		return "NO_SNAP_OSO"
	case INMEM_SNAP_OSO:
		return "INMEM_SNAP_OSO"
	case DISK_SNAP_OSO:
		return "DISK_SNAP_OSO"
	case FORCE_COMMIT_MERGE:
		return "FORCE_COMMIT_MERGE"
	case FORCE_COMMIT_BHIVE:
		return "FORCE_COMMIT_BHIVE"
	default:
		return "INVALID_SNAP_TYPE"
	}

}

// NOTE: This type needs to be in sync with smStrMap
type IndexType string

const (
	ForestDB        = "forestdb"
	MemDB           = "memdb"
	MemoryOptimized = "memory_optimized"
	PlasmaDB        = "plasma"
)

func IsValidIndexType(t string) bool {
	switch strings.ToLower(t) {
	case ForestDB, MemDB, MemoryOptimized, PlasmaDB:
		return true
	}

	return false
}

func IsEquivalentIndex(d1, d2 *IndexDefn) bool {

	if d1.Bucket != d2.Bucket ||
		d1.Scope != d2.Scope ||
		d1.Collection != d2.Collection ||
		d1.IsPrimary != d2.IsPrimary ||
		d1.ExprType != d2.ExprType ||
		d1.PartitionScheme != d2.PartitionScheme ||
		d1.HashScheme != d2.HashScheme ||
		d1.WhereExpr != d2.WhereExpr ||
		d1.RetainDeletedXATTR != d2.RetainDeletedXATTR {

		return false
	}

	if len(d1.SecExprs) != len(d2.SecExprs) {
		return false
	}

	for i, s1 := range d1.SecExprs {
		if s1 != d2.SecExprs[i] {
			return false
		}
	}

	if len(d1.SecExprsAttrs) != len(d2.SecExprsAttrs) {
		return false
	}

	for i, s1 := range d1.SecExprsAttrs {
		if s1 != d2.SecExprsAttrs[i] {
			return false
		}
	}

	if len(d1.PartitionKeys) != len(d2.PartitionKeys) {
		return false
	}

	for i, s1 := range d1.PartitionKeys {
		if s1 != d2.PartitionKeys[i] {
			return false
		}
	}

	if len(d1.Desc) != len(d2.Desc) {
		return false
	}

	for i, b1 := range d1.Desc {
		if b1 != d2.Desc[i] {
			return false
		}
	}

	// Indexes are not considered equivalent if they treat indexing of missing
	// leading key differently
	if d1.IndexMissingLeadingKey != d2.IndexMissingLeadingKey {
		return false
	}

	if d1.IsVectorIndex != d2.IsVectorIndex {
		return false
	} else if d1.IsVectorIndex {
		// test if vector meta and include columns both match
		return d1.VectorMeta.IsEquivalent(d2.VectorMeta) &&
			areIncludeColumnsEqual(d1.Include, d2.Include)
	}

	return true
}

func areIncludeColumnsEqual(cols1, cols2 []string) bool {
	if len(cols1) != len(cols2) {
		return false
	}
	var col1map = make(map[string]bool, len(cols1))
	for _, col1 := range cols1 {
		col1map[col1] = true
	}
	for _, col2 := range cols2 {
		if !col1map[col2] {
			return false
		}
	}
	return true
}

// IndexerError - Runtime Error between indexer and other modules
type IndexerErrCode int

const (
	TransientError IndexerErrCode = iota
	IndexNotExist
	InvalidBucket
	IndexerInRecovery
	IndexBuildInProgress
	IndexerNotActive
	RebalanceInProgress
	IndexAlreadyExist
	DropIndexInProgress
	IndexInvalidState
	BucketEphemeral
	MaxParallelCollectionBuilds
	BucketEphemeralStd
	ShardRebalanceNotInProgress
	PauseResumeInProgress
)

type IndexerError struct {
	Reason string
	Code   IndexerErrCode
}

func (e *IndexerError) Error() string {
	return e.Reason
}

func (e *IndexerError) ErrCode() IndexerErrCode {
	return e.Code
}

//MetadataRequestContext - communication context between manager and indexer
//Currently used by manager.MetadataNotifier interface

type DDLRequestSource byte

const (
	DDLRequestSourceUser DDLRequestSource = iota
	DDLRequestSourceRebalance
	DDLRequestSourceShardRebalance
	DDLRequestSourceResume
)

type MetadataRequestContext struct {
	ReqSource DDLRequestSource
}

func NewRebalanceRequestContext() *MetadataRequestContext {
	return &MetadataRequestContext{ReqSource: DDLRequestSourceRebalance}
}

func NewUserRequestContext() *MetadataRequestContext {
	return &MetadataRequestContext{ReqSource: DDLRequestSourceUser}
}

func NewShardRebalanceRequestContext() *MetadataRequestContext {
	return &MetadataRequestContext{ReqSource: DDLRequestSourceShardRebalance}
}

func NewResumeRequestContext() *MetadataRequestContext {
	return &MetadataRequestContext{ReqSource: DDLRequestSourceResume}
}

// Format of the data encoding, when it is being transferred over the wire
// from indexer to GsiClient during scan
type DataEncodingFormat uint32

const (
	DATA_ENC_JSON DataEncodingFormat = iota
	DATA_ENC_COLLATEJSON
)

var ErrUnexpectedDataEncFmt = errors.New("Unexpected data encoding format")

type VectorSimilarity string

const (
	EUCLIDEAN_SQUARED VectorSimilarity = "EUCLIDEAN_SQUARED"
	EUCLIDEAN                          = "EUCLIDEAN" // Treated same as EUCLIDEAN_SQUARED internally
	L2_SQUARED                         = "L2_SQUARED"
	L2                                 = "L2" // Treated same as L2_SQUARED internally
	COSINE                             = "COSINE"
	DOT                                = "DOT"
)

var DEFAULT_VECTOR_SIMILARITY = "L2_SQUARED"
var DEFAULT_SPARSE_VECTOR_SIMILARITY = "DOT"

// DEFAULT_SPARSEJL_DIM is the SparseJL reduced dimension used for sparse
// vectors when the index definition does not specify one.
const DEFAULT_SPARSEJL_DIM = 2048

// VectorStorageFormat is the encoding used to persist vector data of an
// index: the full vector kept for rerank, or the IVF centroids in the codebook.
type VectorStorageFormat string

const (
	VECTOR_FORMAT_FP32 VectorStorageFormat = "fp32"
	VECTOR_FORMAT_FP16 VectorStorageFormat = "fp16"
	VECTOR_FORMAT_BF16 VectorStorageFormat = "bf16"
)

// ElemSize returns the number of bytes used to store one vector component.
func (f VectorStorageFormat) ElemSize() int {
	switch f {
	case VECTOR_FORMAT_FP16, VECTOR_FORMAT_BF16:
		return 2
	default:
		return 4
	}
}

type VectorMetadata struct {
	IsCompositeIndex  bool             `json:"isCompositeIndex,omitempty"`
	IsBhive           bool             `json:"isBhive,omitempty"`
	Dimension         int              `json:"dimension,omitempty"`
	Similarity        VectorSimilarity `json:"similarity,omitempty"`
	Nprobes           int              `json:"nprobes,omitempty"`
	TrainList         int              `json:"trainlist,omitempty"`
	PersistFullVector bool             `json:"persistFullVector,omitempty"`

	// PersistedVectorFormat is left empty for fp32 so that definitions of fp32
	// indexes are unchanged. CentroidFormat is set only when centroid_format is
	// specified; otherwise centroids follow DefaultCentroidFormat(). Use the Get*
	// accessors to read them.
	PersistedVectorFormat VectorStorageFormat `json:"persistedVectorFormat,omitempty"`
	CentroidFormat        VectorStorageFormat `json:"centroidFormat,omitempty"`

	TrainListWait bool `json:"trainListWait,omitempty"`

	Quantizer *VectorQuantizer `json:"quantizer,omitempty"`

	SparseJLDimension int `json:"sparseJLDimension,omitempty"`

	// SparseMaxTerms caps the number of non-zero dims stored per sparse
	// document vector for this index (top-N by |value|). 0 means unset:
	// fall back to indexer.vector.sparse.maxNNZ (composite) or
	// indexer.bhive.vector.pruneMaxDims (bhive).
	SparseMaxTerms int `json:"sparseMaxTerms,omitempty"`
}

func (v *VectorMetadata) Clone() *VectorMetadata {
	if v == nil {
		return nil
	}

	newMeta := &VectorMetadata{
		IsCompositeIndex:  v.IsCompositeIndex,
		IsBhive:           v.IsBhive,
		Dimension:         v.Dimension,
		Similarity:        v.Similarity,
		Nprobes:           v.Nprobes,
		TrainList:         v.TrainList,
		PersistFullVector: v.PersistFullVector,
		TrainListWait:     v.TrainListWait,
		Quantizer:         v.Quantizer.Clone(),
		SparseJLDimension: v.SparseJLDimension,
		SparseMaxTerms:    v.SparseMaxTerms,

		PersistedVectorFormat: v.PersistedVectorFormat,
		CentroidFormat:        v.CentroidFormat,
	}

	return newMeta
}

func (v *VectorMetadata) IsEquivalent(u *VectorMetadata) bool {
	if v.IsCompositeIndex != u.IsCompositeIndex {
		return false
	}

	if v.IsBhive != u.IsBhive {
		return false
	}

	if v.Dimension != u.Dimension {
		return false
	}

	if v.Similarity != u.Similarity {
		return false
	}

	// For sparse vector indexes, sparseJLDimension must match
	// Both being 0 means both use default (equivalent)
	// Different values (including one 0 and one explicit) are NOT equivalent
	if v.SparseJLDimension != u.SparseJLDimension {
		return false
	}

	// Data pruning changes what is stored, so indexes with different
	// per-index caps are not equivalent (0 = config default).
	if v.SparseMaxTerms != u.SparseMaxTerms {
		return false
	}

	// Persisted formats change what is stored, so indexes with different
	// formats are not equivalent (unset = fp32).
	if v.GetPersistedVectorFormat() != u.GetPersistedVectorFormat() ||
		v.GetCentroidFormat() != u.GetCentroidFormat() {
		return false
	}

	return v.Quantizer.IsEquivalent(u.Quantizer)
}

// GetSparseJLDimension returns the effective SparseJL reduced dimension used
// to build the sparse codebook. It is only meaningful for sparse vectors, as
// they carry no declared dimension in the index definition.
func (v *VectorMetadata) GetSparseJLDimension() int {
	if v == nil || v.SparseJLDimension <= 0 {
		return DEFAULT_SPARSEJL_DIM
	}
	return v.SparseJLDimension
}

// GetSparseMaxTerms returns the per-index cap on stored sparse dims when the
// index definition sets one, otherwise defaultVal (the indexer config value).
func (v *VectorMetadata) GetSparseMaxTerms(defaultVal int) int {
	if v == nil || v.SparseMaxTerms <= 0 {
		return defaultVal
	}
	return v.SparseMaxTerms
}

func (v *VectorMetadata) WaitForTrainList() bool {
	if v == nil {
		return false
	}

	return v.TrainListWait
}

// GetPersistedVectorFormat returns the format of the full vector persisted for
// rerank. Indexes created without persisted_vector_format use fp32.
func (v *VectorMetadata) GetPersistedVectorFormat() VectorStorageFormat {
	if v == nil || v.PersistedVectorFormat == "" {
		return VECTOR_FORMAT_FP32
	}
	return v.PersistedVectorFormat
}

// GetCentroidFormat returns the format of the IVF centroids in the codebook.
// Indexes created without centroid_format use DefaultCentroidFormat().
func (v *VectorMetadata) GetCentroidFormat() VectorStorageFormat {
	if v == nil || v.CentroidFormat == "" {
		return v.DefaultCentroidFormat()
	}
	return v.CentroidFormat
}

// DefaultCentroidFormat returns the centroid format used when centroid_format is
// not specified: it follows persisted_vector_format for every quantizer.
func (v *VectorMetadata) DefaultCentroidFormat() VectorStorageFormat {
	return v.GetPersistedVectorFormat()
}

func (v *VectorMetadata) String() string {
	if v == nil {
		return ""
	}

	return fmt.Sprintf("CompositeVector: %v, BHIVE: %v, Dimension: %v, Similarity: %v, Quantizer: %v, nprobes: %v, trainListWait: %v, "+
		"persistedVectorFormat: %v, centroidFormat: %v",
		v.IsCompositeIndex, v.IsBhive, v.Dimension, v.Similarity, v.Quantizer.String(), v.Nprobes, v.TrainListWait,
		v.GetPersistedVectorFormat(), v.GetCentroidFormat())
}

// GetTrainListSize returns the effective minimum number of training items required for this
// vector index given the current items count in the keyspace. If TrainList is explicitly
// configured, it is returned as-is. Otherwise the minimum centroids are derived from
// itemsCount and the quantizer settings (Nlist / PQ Nbits).
func (v *VectorMetadata) GetTrainListSize(itemsCount uint64) uint64 {
	if v == nil {
		return 0
	}
	if v.TrainList != 0 {
		return uint64(v.TrainList)
	}
	minCentroids := v.Quantizer.ComputeNlist(itemsCount, v.IsBhive)
	if v.Quantizer != nil && v.Quantizer.Type == PQ {
		minCentroids = max(1<<v.Quantizer.Nbits, minCentroids)
	}
	return uint64(minCentroids)
}

type SparseVector struct {
	Indices []uint32
	Values  []float32
}

// MaxSparseVectorDim is the largest dimension index a sparse vector may
// carry. The storage layer encodes dims as uint16 in the quantized sparse
// wire format (bhive's sparseQuantMaxDim, the source of truth for this
// value); it is mirrored here because the projector cannot import bhive,
// which is EE-only.
//
// The cap is applied unconditionally when a document is validated. It is
// deliberately not conditioned on the storage engine or on
// indexer.vector.sparse.quantizeStorage: that setting is node-local and
// mutable, so it cannot back a dimension-range guarantee.
const MaxSparseVectorDim = 65535

// ConciseSparseVector is a sparse vector in concise float32 format:
// [float32(N), float32(idx1), ..., float32(idxN), val1, ..., valN]
// N and indices are stored as plain float32 casts of their integer values.
// Values are stored as plain float32.
type ConciseSparseVector []float32

// NNZ returns the number of non-zero elements in the sparse vector.
func (v ConciseSparseVector) NNZ() int {
	if len(v) == 0 {
		return 0
	}
	return int(v[0])
}

// Size returns the number of float32 elements occupied by this sparse vector
// (= 1 + 2*NNZ). Returns 0 if the slice is too short.
func (v ConciseSparseVector) Size() int {
	nnz := v.NNZ()
	if len(v) < 1+2*nnz {
		return 0
	}
	return 1 + 2*nnz
}

// Indices returns the sparse vector's non-zero indices.
func (v ConciseSparseVector) Indices() []uint32 {
	nnz := v.NNZ()
	if len(v) < 1+2*nnz {
		return nil
	}
	indices := make([]uint32, nnz)
	for i := 0; i < nnz; i++ {
		indices[i] = uint32(v[1+i])
	}
	return indices
}

// Values returns the sparse vector's non-zero values as a zero-copy slice.
func (v ConciseSparseVector) Values() []float32 {
	nnz := v.NNZ()
	if len(v) < 1+2*nnz {
		return nil
	}
	return []float32(v[1+nnz:])
}

// TruncateConciseTopN returns a concise sparse vector restricted to the
// maxNNZ entries with the largest absolute value (SPLADE-style top-N pruning).
// The relative sort order of the kept dim indices is preserved so the result
// remains a valid concise vector for downstream merge-based scoring.
//
// If maxNNZ <= 0 or the input already has <= maxNNZ entries, in is returned
// unchanged and truncated is false. Otherwise the truncated vector is written
// into buf (grown if needed) and (buf, true) is returned. Callers that cache
// buf across calls should reassign it from the returned slice when truncated
// is true.
func TruncateConciseTopN(in []float32, maxNNZ int, buf []float32) (out []float32, truncated bool) {
	if maxNNZ <= 0 || len(in) == 0 {
		return in, false
	}
	nnz := int(in[0])
	if nnz <= maxNNZ || len(in) < 1+2*nnz {
		return in, false
	}

	values := in[1+nnz : 1+2*nnz]

	// Pick the top-maxNNZ positions by |value|. Stable tiebreak by original
	// position keeps the truncation deterministic for identical inputs.
	pos := make([]int, nnz)
	for i := range pos {
		pos[i] = i
	}
	sort.SliceStable(pos, func(a, b int) bool {
		va, vb := values[pos[a]], values[pos[b]]
		if va < 0 {
			va = -va
		}
		if vb < 0 {
			vb = -vb
		}
		return va > vb
	})
	pos = pos[:maxNNZ]
	// Restore ascending order of original positions so kept dims stay sorted.
	sort.Ints(pos)

	outLen := 1 + 2*maxNNZ
	if cap(buf) < outLen {
		buf = make([]float32, outLen)
	} else {
		buf = buf[:outLen]
	}
	buf[0] = float32(maxNNZ)
	for i, p := range pos {
		buf[1+i] = in[1+p]            // dim index
		buf[1+maxNNZ+i] = in[1+nnz+p] // value
	}
	return buf, true
}

// PruneConciseByThreshold drops entries whose |value| is strictly less than
// minAbsWeight. The dim sort order of surviving entries is preserved.
//
// Returns (in, false) when minAbsWeight <= 0, when no entry falls below the
// threshold, or when every entry would be dropped (callers don't want to store
// an empty vector that would break centroid assignment downstream). Otherwise
// buf is grown if needed, the pruned vector is written there, and (buf, true)
// is returned.
func PruneConciseByThreshold(in []float32, minAbsWeight float32, buf []float32) (out []float32, pruned bool) {
	if minAbsWeight <= 0 || len(in) == 0 {
		return in, false
	}
	nnz := int(in[0])
	if nnz == 0 || len(in) < 1+2*nnz {
		return in, false
	}

	values := in[1+nnz : 1+2*nnz]

	keepCount := 0
	for _, v := range values {
		if v < 0 {
			v = -v
		}
		if v >= minAbsWeight {
			keepCount++
		}
	}
	if keepCount == nnz {
		return in, false
	}
	if keepCount == 0 {
		// All entries below threshold. Falling back to the original avoids
		// emitting an empty vector that would skew centroid assignment.
		return in, false
	}

	outLen := 1 + 2*keepCount
	if cap(buf) < outLen {
		buf = make([]float32, outLen)
	} else {
		buf = buf[:outLen]
	}
	buf[0] = float32(keepCount)

	j := 0
	for k := 0; k < nnz; k++ {
		v := values[k]
		absv := v
		if absv < 0 {
			absv = -absv
		}
		if absv >= minAbsWeight {
			buf[1+j] = in[1+k] // dim index
			buf[1+keepCount+j] = v
			j++
		}
	}
	return buf, true
}
