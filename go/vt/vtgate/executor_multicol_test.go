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
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/cache/theine"
	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/streamlog"
	"vitess.io/vitess/go/test/utils"
	"vitess.io/vitess/go/vt/discovery"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	vschemapb "vitess.io/vitess/go/vt/proto/vschema"
	vtgatepb "vitess.io/vitess/go/vt/proto/vtgate"
	"vitess.io/vitess/go/vt/vtenv"
	"vitess.io/vitess/go/vt/vtgate/engine"
	"vitess.io/vitess/go/vt/vtgate/executorcontext"
	"vitess.io/vitess/go/vt/vtgate/logstats"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type multiColExecutorTopo struct {
	*sandboxTopo
	vschema *vschemapb.SrvVSchema
}

func (s *multiColExecutorTopo) WatchSrvVSchema(_ context.Context, _ string, callback func(*vschemapb.SrvVSchema, error) bool) {
	callback(s.vschema, nil)
}

func TestExecutorFactorizedMultiColINReplicaMove(t *testing.T) {
	const source = "TestMultiColSource"
	const target = "TestMultiColTarget"
	const cell = "aa"
	const vschema = `{
		"sharded": true,
		"vindexes": {"multi": {
			"type": "multicol",
			"params": {"column_count": "2", "column_bytes": "2,6", "column_vindex": "numeric,numeric"}
		}},
		"tables": {"multi_table": {"column_vindexes": [{"name": "multi", "columns": ["a", "b"]}]}}
	}`

	var left, leftLower, leftBoundary []sqltypes.Value
	var right, rightLow, rightHigh []sqltypes.Value
	for i := range uint64(8) {
		lower := sqltypes.NewUint64(0x1233000000000000 + i)
		boundary := sqltypes.NewUint64(0x1234000000000000 + i)
		lowerSuffix := sqltypes.NewUint64(i)
		upperSuffix := sqltypes.NewUint64(0x8000000000000000 + i)
		left = append(left, boundary, lower)
		leftLower = append(leftLower, lower)
		leftBoundary = append(leftBoundary, boundary)
		right = append(right, upperSuffix, lowerSuffix)
		rightLow = append(rightLow, lowerSuffix)
		rightHigh = append(rightHigh, upperSuffix)
	}
	for _, tc := range []struct {
		name        string
		boundary    string
		lowShardA   []sqltypes.Value
		lowShardB   []sqltypes.Value
		movedShardB []sqltypes.Value
	}{
		{"aligned", "1234", leftLower, right, right},
		// The first prefix reaches the lower shard only with low suffixes.
		// High suffixes appear in that shard's projection at the next prefix.
		{"splits prefix", "123480", left, append(rightLow, rightHigh...), rightHigh},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			lowerShard, upperShard := "-"+tc.boundary, tc.boundary+"-"
			for _, keyspace := range []string{source, target} {
				sandbox := createSandbox(keyspace)
				sandbox.VSchema = vschema
				sandbox.ShardSpec = "-" + tc.boundary + "-"
			}
			t.Cleanup(func() {
				sandboxMu.Lock()
				defer sandboxMu.Unlock()
				delete(ksToSandbox, source)
				delete(ksToSandbox, target)
			})
			srvVSchema := getSandboxSrvVSchema()
			srvVSchema.ShardRoutingRules = &vschemapb.ShardRoutingRules{
				Rules: []*vschemapb.ShardRoutingRule{{FromKeyspace: source, ToKeyspace: target, Shard: upperShard}},
			}
			serv := &multiColExecutorTopo{sandboxTopo: newSandboxForCells(ctx, []string{cell}), vschema: srvVSchema}
			hc := discovery.NewFakeHealthCheck(nil)
			lower := hc.AddTestTablet(cell, "lower", 1, source, lowerShard, topodatapb.TabletType_REPLICA, true, 1, nil)
			oldUpper := hc.AddTestTablet(cell, "old-upper", 1, source, upperShard, topodatapb.TabletType_REPLICA, true, 1, nil)
			movedUpper := hc.AddTestTablet(cell, "moved-upper", 1, target, upperShard, topodatapb.TabletType_REPLICA, true, 1, nil)

			plans := theine.NewStore[PlanCacheKey, *engine.Plan](queryPlanCacheMemory, false)
			executor := NewExecutor(ctx, vtenv.NewTestEnv(), serv, cell, newTestResolver(ctx, hc, serv, cell), createExecutorConfig(), false, plans, nil, querypb.ExecuteOptions_Gen4, NewDynamicViperConfig())
			executor.vConfig.EnableShardRouting = true
			executor.SetQueryLogger(streamlog.New[*logstats.LogStats]("VTGate", queryLogBufferSize))
			t.Cleanup(executor.Close)
			session := executorcontext.NewSafeSession(&vtgatepb.Session{TargetString: source + "@replica", Autocommit: true})

			bindVars, err := sqltypes.BuildBindVariables(map[string]any{"left_vals": left, "right_vals": right})
			require.NoError(t, err)
			const sql = "select a, b from multi_table where a in ::left_vals and b in ::right_vals"
			_, err = executor.Execute(ctx, nil, "Execute", session, sql, bindVars, false)
			require.NoError(t, err)

			// Confirm the real executor uses its multi-column IN route for
			// the two 16-value lists and the two-byte prefix.
			var plan *engine.Plan
			executor.ForEachPlan(func(cached *engine.Plan) bool {
				plan = cached
				return false
			})
			require.NotNil(t, plan)
			route, ok := plan.Instructions.(*engine.Route)
			require.True(t, ok, "instructions are %T", plan.Instructions)
			require.Equal(t, engine.IN, route.Opcode)
			vindex, ok := route.Vindex.(*vindexes.MultiCol)
			require.True(t, ok, "vindex is %T", route.Vindex)
			width, _, _ := vindex.TwoColumnHashPrefix()
			require.Equal(t, 2, width)

			require.Empty(t, oldUpper.GetQueries())
			lowerQueries, movedQueries := lower.GetQueries(), movedUpper.GetQueries()
			require.Len(t, lowerQueries, 1)
			require.Len(t, movedQueries, 1)
			for _, item := range []struct {
				query *querypb.BoundQuery
				a, b  []sqltypes.Value
			}{
				{lowerQueries[0], tc.lowShardA, tc.lowShardB},
				{movedQueries[0], leftBoundary, tc.movedShardB},
			} {
				want, err := sqltypes.BuildBindVariables(map[string]any{"__vals0": item.a, "__vals1": item.b})
				require.NoError(t, err)
				require.Contains(t, item.query.Sql, "::__vals0")
				require.Contains(t, item.query.Sql, "::__vals1")
				utils.MustMatch(t, want["__vals0"], item.query.BindVariables["__vals0"])
				utils.MustMatch(t, want["__vals1"], item.query.BindVariables["__vals1"])
			}
		})
	}
}
