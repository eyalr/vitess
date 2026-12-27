/*
Copyright 2022 The Vitess Authors.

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

package engine

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtgate/evalengine"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

type multiColTestTopo struct {
	srvtopo.Server
	refs  []*topodatapb.ShardReference
	reads int
}

func (t *multiColTestTopo) GetSrvKeyspace(context.Context, string, string) (*topodatapb.SrvKeyspace, error) {
	t.reads++
	return &topodatapb.SrvKeyspace{Partitions: []*topodatapb.SrvKeyspace_KeyspacePartition{{
		ServedType:      topodatapb.TabletType_PRIMARY,
		ShardReferences: t.refs,
	}}}, nil
}

type expandedMultiColTestCursor struct {
	noopVCursor
	resolver *srvtopo.Resolver
	rowCount int
}

func (c *expandedMultiColTestCursor) ResolveDestinationsMultiCol(ctx context.Context, ks string, ids [][]sqltypes.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][][]sqltypes.Value, error) {
	c.rowCount = len(ids)
	return c.resolver.ResolveDestinationsMultiCol(ctx, ks, topodatapb.TabletType_PRIMARY, ids, destinations)
}

type factorizedMultiColTestCursor struct {
	*expandedMultiColTestCursor
}

func (c *factorizedMultiColTestCursor) GetMultiColSnapshot(ctx context.Context, ks string) (srvtopo.MultiColSnapshot, bool, error) {
	snapshot, err := c.resolver.GetMultiColSnapshot(ctx, ks, topodatapb.TabletType_PRIMARY)
	return snapshot, true, err
}

func (c *factorizedMultiColTestCursor) ResolveDestinationsMultiColFromSnapshot(snapshot srvtopo.MultiColSnapshot, ids [][]sqltypes.Value, destinations []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][][]sqltypes.Value, error) {
	c.rowCount = len(ids)
	return snapshot.Resolve(ids, destinations)
}

func TestFactorizedMultiColIN(t *testing.T) {
	left := make([]sqltypes.Value, 24)
	right := make([]sqltypes.Value, 19)
	for i := range left {
		left[i] = sqltypes.NewInt64(int64(i % 16))
	}
	for i := range right {
		right[i] = sqltypes.NewInt64(int64(i % 13))
	}
	// Force a first fragment exactly at a boundary and preserve distinct
	// typed values that have identical byte representations and hashes.
	left[0] = sqltypes.NewUint64(0x8000000000000000)
	left[1] = sqltypes.NewUint64(4)
	right[0] = sqltypes.NewUint64(3)
	invalidRight := append([]sqltypes.Value{sqltypes.NewVarChar("invalid"), sqltypes.NULL}, right...)
	invalidLeft := append([]sqltypes.Value{sqltypes.NULL, sqltypes.NewVarChar("invalid")}, left...)
	allInvalid := make([]sqltypes.Value, len(left))
	for i := range allInvalid {
		allInvalid[i] = invalidLeft[i%2]
	}
	aligned := []*topodatapb.ShardReference{
		{Name: "first", KeyRange: &topodatapb.KeyRange{End: []byte{0x80, 0x00}}},
		{Name: "second", KeyRange: &topodatapb.KeyRange{Start: []byte{0x80}, End: []byte{0xff}}},
		{Name: "last", KeyRange: &topodatapb.KeyRange{Start: []byte{0xff, 0x00}}},
	}

	const expanded = -1
	for _, tc := range []struct {
		name        string
		hashes      string
		refs        []*topodatapb.ShardReference
		left, right []sqltypes.Value
		rows        int
	}{
		{"numeric with normalized boundaries", "numeric,hash", aligned, left, right, len(left)},
		{"xxhash with typed duplicates and hashable NULL", "xxhash,xxhash", aligned, invalidLeft, invalidRight, len(invalidLeft)},
		{"complete shard", "hash,hash", []*topodatapb.ShardReference{{Name: "0"}}, left, right, len(left)},
		{"invalid second hashes", "numeric,hash", aligned, left, invalidRight, len(left)},
		{"invalid first hashes", "numeric,hash", aligned, invalidLeft, right, len(left)},
		{"invalid hashes in both columns", "numeric,hash", aligned, invalidLeft, invalidRight, len(left)},
		{"invalid first hashes and hashable second column NULL", "numeric,xxhash", aligned, invalidLeft, invalidRight, len(left)},
		{"all first hashes invalid", "numeric,hash", aligned, allInvalid, right, 0},
		{"all second hashes invalid", "numeric,hash", aligned, left, allInvalid, 0},
		{"all hashes invalid", "numeric,hash", aligned, allInvalid, allInvalid, 0},
		{"small list", "numeric,hash", aligned, left[:2], right, expanded},
		{"unsupported builtin column hash", "binary,hash", aligned, left, right, expanded},
		{"unordered", "numeric,hash", []*topodatapb.ShardReference{aligned[2], aligned[0], aligned[1]}, left, right, expanded},
		{"gap", "numeric,hash", []*topodatapb.ShardReference{aligned[0], aligned[2]}, left, right, expanded},
		{"overlapping", "numeric,hash", []*topodatapb.ShardReference{aligned[0], {Name: "other"}}, left, right, expanded},
		{"duplicate shard name", "numeric,hash", []*topodatapb.ShardReference{
			aligned[0],
			{Name: aligned[0].Name, KeyRange: &topodatapb.KeyRange{Start: []byte{0x80}}},
		}, left, right, expanded},
		{"splits a prefix", "numeric,hash", []*topodatapb.ShardReference{
			{Name: "first", KeyRange: &topodatapb.KeyRange{End: []byte{0x80, 0x37}}},
			{Name: "last", KeyRange: &topodatapb.KeyRange{Start: []byte{0x80, 0x37}}},
		}, left, right, expanded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vin, err := vindexes.CreateVindex("multicol", "test", map[string]string{
				"column_count": "2", "column_bytes": "1,7", "column_vindex": tc.hashes,
			})
			require.NoError(t, err)
			topo := &multiColTestTopo{refs: tc.refs}
			fallback := &expandedMultiColTestCursor{resolver: srvtopo.NewResolver(topo, nil, "test")}
			candidate := &factorizedMultiColTestCursor{&expandedMultiColTestCursor{resolver: fallback.resolver}}
			rp := &RoutingParameters{
				Opcode:   IN,
				Keyspace: &vindexes.Keyspace{Name: "test", Sharded: true},
				Vindex:   vin,
				Values: []evalengine.Expr{
					evalengine.NewBindVarTuple("left", fallback.ConnCollation()),
					evalengine.NewBindVarTuple("right", fallback.ConnCollation()),
				},
			}
			bindVars, err := sqltypes.BuildBindVariables(map[string]any{"left": tc.left, "right": tc.right})
			require.NoError(t, err)
			wantShards, wantValues, wantErr := rp.findRoute(t.Context(), fallback, bindVars)
			require.Equal(t, 1, topo.reads)
			gotShards, gotValues, gotErr := rp.findRoute(t.Context(), candidate, bindVars)
			require.Equal(t, 2, topo.reads)
			if wantErr != nil {
				require.EqualError(t, gotErr, wantErr.Error())
			} else {
				require.NoError(t, gotErr)
				require.Equal(t, wantShards, gotShards)
				require.Equal(t, wantValues, gotValues)
			}
			require.Equal(t, len(tc.left)*len(tc.right), fallback.rowCount)
			wantRows := tc.rows
			if wantRows == expanded {
				wantRows = fallback.rowCount
			}
			require.Equal(t, wantRows, candidate.rowCount)
		})
	}
}
