// Copyright 2026-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included
// in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
// in that file, in accordance with the Business Source License, use of this
// software will be governed by the Apache License, Version 2.0, included in
// the file licenses/APL2.txt.

package indexer

import (
	"fmt"
	"strings"
	"testing"

	"github.com/couchbase/indexing/secondary/common"
)

// metricFamily returns the metric name a line belongs to.
func metricFamily(line string) string {
	if strings.HasPrefix(line, "# HELP ") || strings.HasPrefix(line, "# TYPE ") {
		return strings.Fields(line)[2]
	}
	return strings.FieldsFunc(line, func(r rune) bool { return r == '{' || r == ' ' })[0]
}

func TestPrometheusMetricsGroupedByName(t *testing.T) {
	// Three indexes on one keyspace; idx0 is a vector index, so it also
	// reports the codebook metrics.
	is := &IndexerStats{}
	is.Init()

	const numIndexes = 3
	for i := 0; i < numIndexes; i++ {
		s := is.addIndexStats(common.IndexInstId(i+1), "b1", "s1", "c1",
			fmt.Sprintf("idx%d", i), 0, false, false, i == 0, false, false)
		s.dispName = s.name
	}
	// A partitioned index, so index_partn_items_count has several samples.
	is.indexes[common.IndexInstId(2)].addPartition(common.PartitionId(1))
	is.indexes[common.IndexInstId(2)].addPartition(common.PartitionId(2))
	// Two diverging replica partitions, so index_partn_is_diverging_replica
	// has several samples.
	is.divergingReplicaIndexesMap.Set(map[string]interface{}{
		"b1:s1:c1:idx1:1": true,
		"b1:s1:c1:idx1:2": true,
	})

	out := string(is.populateHighCardinalityMetrics(nil))
	lines := strings.Split(strings.TrimSuffix(out, "\n"), "\n")

	// Every metric must be one contiguous block, with at most one HELP and
	// exactly one TYPE line, both before its samples.
	done := make(map[string]bool)
	help := make(map[string]int)
	typ := make(map[string]int)
	samples := make(map[string]int)
	cur := ""
	for _, l := range lines {
		f := metricFamily(l)
		if f != cur {
			if done[f] {
				t.Fatalf("metric %v is split into more than one block", f)
			}
			if cur != "" {
				done[cur] = true
			}
			cur = f
		}
		switch {
		case strings.HasPrefix(l, "# HELP "):
			help[f]++
			if samples[f] > 0 {
				t.Errorf("HELP for %v after its samples", f)
			}
		case strings.HasPrefix(l, "# TYPE "):
			typ[f]++
			if samples[f] > 0 {
				t.Errorf("TYPE for %v after its samples", f)
			}
		default:
			samples[f]++
		}
	}

	// Check the header counts for every metric seen.
	for f, n := range samples {
		if typ[f] != 1 {
			t.Errorf("metric %v has %d TYPE lines, want 1", f, typ[f])
		}
		if help[f] > 1 {
			t.Errorf("metric %v has %d HELP lines, want at most 1", f, help[f])
		}
		if _, ok := metricsHelpText[f]; ok && help[f] != 1 {
			t.Errorf("metric %v has help text but %d HELP lines", f, help[f])
		}
		if n == 0 {
			t.Errorf("metric %v has no samples", f)
		}
	}

	// Samples from all indexes and partitions end up in the same block.
	checks := map[string]int{
		"index_raw_data_size":              numIndexes,
		"index_items_count":                numIndexes,
		"index_codebook_mem_usage":         1, // vector index only
		"index_partn_items_count":          2,
		"index_partn_is_diverging_replica": 2,
	}
	for f, want := range checks {
		if samples[f] != want {
			t.Errorf("metric %v has %d samples, want %d", f, samples[f], want)
		}
	}
	if help["index_raw_data_size"] != 1 {
		t.Errorf("index_raw_data_size has no HELP line")
	}
}
