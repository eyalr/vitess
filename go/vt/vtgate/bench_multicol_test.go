/*
Copyright 2019 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vtgate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/vt/discovery"
	"vitess.io/vitess/go/vt/key"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vttablet/sandboxconn"
)

const benchmarkMultiColVSchema = `{
	"sharded": true,
	"vindexes": {
		"multi": {
			"type": "multicol",
			"params": {"column_count": "2", "column_bytes": "1,7", "column_vindex": "xxhash,xxhash"}
		}
	},
	"tables": {
		"multi_table": {"column_vindexes": [{"name": "multi", "columns": ["a", "b"]}]}
	}
}`

// BenchmarkMultiColIN measures VTGate execution, including dispatch and result
// aggregation, using in-process sandbox tablets.
func BenchmarkMultiColIN(b *testing.B) {
	const aligned = "-10-20-30-40-50-60-70-80-90-a0-b0-c0-d0-e0-f0-"
	const misaligned = "-10-20-30-40-50-60-70-807f-90-a0-b0-c0-d0-e0-f0-"
	for _, tc := range []struct {
		name       string
		spec       string
		left       int
		right      int
		correlated bool
	}{
		{"aligned_2048x256", aligned, 2048, 256, false},
		{"aligned_64x32", aligned, 64, 32, false},
		{"small_4x4", aligned, 4, 4, false},
		{"misaligned_64x32", misaligned, 64, 32, false},
		{"correlated_64", aligned, 64, 0, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := b.Context()
			const cell = "aa"
			const keyspace = "TestMultiCol"
			ks := createSandbox(keyspace)
			ks.VSchema = benchmarkMultiColVSchema
			ks.ShardSpec = tc.spec
			b.Cleanup(func() {
				sandboxMu.Lock()
				defer sandboxMu.Unlock()
				delete(ksToSandbox, keyspace)
			})
			serv := newSandboxForCells(ctx, []string{cell})
			hc := discovery.NewFakeHealthCheck(nil)
			refs, err := getAllShards(tc.spec)
			require.NoError(b, err)
			tablets := make([]*sandboxconn.SandboxConn, 0, len(refs))
			for _, kr := range refs {
				shard := key.KeyRangeString(kr)
				tablets = append(tablets, hc.AddTestTablet(cell, shard, 1, keyspace, shard, topodatapb.TabletType_PRIMARY, true, 1, nil))
			}
			resolver := newTestResolver(ctx, hc, serv, cell)
			executor := NewExecutor(ctx, vtenv.NewTestEnv(), serv, cell, resolver, createExecutorConfig(), false, DefaultPlanCache(), nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
			executor.SetQueryLogger(streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize))
			b.Cleanup(executor.Close)
			session := executorcontext.NewSafeSession(&vtgatepb.Session{TargetString: keyspace + "@primary", Autocommit: true})
			left := make([]sqltypes.Value, tc.left)
			right := make([]sqltypes.Value, tc.right)
			for i := range left {
				left[i] = sqltypes.NewInt64(int64(10000 + i))
			}
			for i := range right {
				right[i] = sqltypes.NewInt64(int64(i))
			}
			query := "select a, b from multi_table where a in ::left_vals and b in ::right_vals"
			bindVars, err := sqltypes.BuildBindVariables(map[string]any{"left_vals": left, "right_vals": right})
			require.NoError(b, err)
			if tc.correlated {
				query = "select a, b from multi_table where (a, b) in ::pairs"
				pairs := make([]*querypb.Value, len(left))
				for i, first := range left {
					pairs[i] = sqltypes.TupleToProto([]sqltypes.Value{first, sqltypes.NewInt64(int64(i))})
				}
				bindVars = map[string]*querypb.BindVariable{"pairs": {Type: querypb.Type_TUPLE, Values: pairs}}
			}
			execute := func() {
				_, err := executor.Execute(ctx, nil, "Execute", session, query, bindVars, false)
				if err != nil {
					b.Fatal(err)
				}
			}
			execute()
			var shardCount, leftCount int
			for _, tablet := range tablets {
				for _, req := range tablet.GetQueries() {
					shardCount++
					if !tc.correlated {
						require.Contains(b, req.BindVariables, "__vals0")
						require.Contains(b, req.BindVariables, "__vals1")
						leftCount += len(req.BindVariables["__vals0"].Values)
						if tc.spec == aligned {
							require.Len(b, req.BindVariables["__vals1"].Values, tc.right)
						}
					}
				}
				tablet.ClearQueries()
				tablet.ClearOptions()
			}
			require.Positive(b, shardCount)
			if !tc.correlated && tc.spec == aligned {
				require.Equal(b, tc.left, leftCount)
			}
			b.ReportAllocs()
			for b.Loop() {
				execute()
				for _, tablet := range tablets {
					tablet.ClearQueries()
					tablet.ClearOptions()
					tablet.ExecuteReservedIDs = nil
				}
			}
			b.ReportMetric(float64(shardCount), "shards/op")
			pairCount := tc.left
			if !tc.correlated {
				pairCount *= tc.right
			}
			b.ReportMetric(float64(pairCount), "logical-pairs/op")
		})
	}
}
