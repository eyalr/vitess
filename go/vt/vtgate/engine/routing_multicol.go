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
	"sort"

	"vitess.io/vitess/go/sqltypes"
	"vitess.io/vitess/go/vt/key"
	querypb "vitess.io/vitess/go/vt/proto/query"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"
	"vitess.io/vitess/go/vt/srvtopo"
	"vitess.io/vitess/go/vt/vtgate/vindexes"
)

// Keep the existing routing path when either list is small enough that
// checking the serving partition and factoring the values may cost more.
const minFactorizedINListSize = 16

func (rp *RoutingParameters) tryFactorizedMultiColIN(ctx context.Context, vcursor VCursor, columns [][]sqltypes.Value) ([]*srvtopo.ResolvedShard, [][][]*querypb.Value, bool, error) {
	vin, ok := rp.Vindex.(*vindexes.MultiCol)
	if !ok {
		return nil, nil, false, nil
	}
	width, leftHash, rightHash := vin.TwoColumnHashPrefix()
	if width == 0 {
		return nil, nil, false, nil
	}
	resolver, ok := vcursor.(interface {
		GetMultiColSnapshot(context.Context, string) (srvtopo.MultiColSnapshot, bool, error)
		ResolveDestinationsMultiColFromSnapshot(srvtopo.MultiColSnapshot, [][]sqltypes.Value, []key.ShardDestination) ([]*srvtopo.ResolvedShard, [][][]sqltypes.Value, error)
	})
	if !ok {
		return nil, nil, false, nil
	}

	snapshot, ok, err := resolver.GetMultiColSnapshot(ctx, rp.Keyspace.Name)
	if err != nil {
		return nil, nil, true, err
	}
	if !ok {
		return nil, nil, false, nil
	}

	var rows [][]sqltypes.Value
	var destinations []key.ShardDestination
	var secondColumn []*querypb.Value
	refs := snapshot.Shards()
	aligned := isPrefixPartition(refs, width)
	if aligned {
		rows, destinations, secondColumn = factorMultiColValues(columns[0], columns[1], width, leftHash, rightHash, refs)
	} else {
		rows = expandMultiColValues(columns)
		destinations, err = vin.Map(ctx, vcursor, rows)
		if err != nil {
			return nil, nil, true, err
		}
	}
	shards, shardValues, err := resolver.ResolveDestinationsMultiColFromSnapshot(snapshot, rows, destinations)
	if err != nil {
		return nil, nil, true, err
	}
	if !aligned {
		return shards, buildMultiColumnVindexValues(shardValues), true, nil
	}

	// The resolver returns one-column rows in input order on this path.
	values := make([][][]*querypb.Value, len(shardValues))
	for i, shardRows := range shardValues {
		firstColumn := newMultiColProjection(len(shardRows))
		for _, row := range shardRows {
			firstColumn.add(row[0])
		}
		values[i] = [][]*querypb.Value{firstColumn.values, secondColumn}
	}
	return shards, values, true, nil
}

// isPrefixPartition checks that the shard references partition the full key
// space in order and that no normalized boundary can split a first fragment.
func isPrefixPartition(refs []*topodatapb.ShardReference, width int) bool {
	if len(refs) == 0 {
		return false
	}
	var previousEnd []byte
	for i, ref := range refs {
		if ref == nil || ref.Name == "" {
			return false
		}
		start := key.Normalize(ref.KeyRange.GetStart())
		end := key.Normalize(ref.KeyRange.GetEnd())
		if !key.Equal(previousEnd, start) || len(end) > width {
			return false
		}
		if i == len(refs)-1 {
			if len(end) != 0 {
				return false
			}
			break
		}
		if len(end) == 0 || key.Compare(start, end) >= 0 {
			return false
		}
		previousEnd = end
	}

	// Most unsupported partitions can be rejected without allocating a map.
	seen := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		if _, exists := seen[ref.Name]; exists {
			return false
		}
		seen[ref.Name] = struct{}{}
	}
	return true
}

type multiColProjection struct {
	seen   map[string]struct{}
	values []*querypb.Value
}

func newMultiColProjection(size int) multiColProjection {
	return multiColProjection{
		seen:   make(map[string]struct{}, size),
		values: make([]*querypb.Value, 0, size),
	}
}

func (p *multiColProjection) add(value sqltypes.Value) {
	id := value.String()
	if _, ok := p.seen[id]; !ok {
		p.seen[id] = struct{}{}
		p.values = append(p.values, sqltypes.ValueToProto(value))
	}
}

func factorMultiColValues(first, second []sqltypes.Value, width int, leftHash, rightHash vindexes.Hashing, refs []*topodatapb.ShardReference) ([][]sqltypes.Value, []key.ShardDestination, []*querypb.Value) {
	// A hash error makes every pair containing that value a DestinationNone.
	// Form the second projection first so an entirely invalid list sends
	// no rows, regardless of the first list.
	projection := newMultiColProjection(len(second))
	for _, value := range second {
		if _, err := rightHash.Hash(value); err != nil {
			continue
		}
		projection.add(value)
	}
	if len(projection.values) == 0 {
		return nil, nil, nil
	}

	// With aligned boundaries, every valid second value goes to the same
	// shard for a given first value. Keep one row per first value in input
	// order, then attach the same second projection to each touched shard.
	rows := make([][]sqltypes.Value, 0, len(first))
	destinations := make([]key.ShardDestination, 0, len(first))
	for i, value := range first {
		hash, err := leftHash.Hash(value)
		if err != nil {
			continue
		}
		prefix := hash[:width]
		shard := sort.Search(len(refs)-1, func(j int) bool {
			return key.Compare(prefix, refs[j].KeyRange.End) < 0
		})
		rows = append(rows, first[i:i+1])
		destinations = append(destinations, key.DestinationShard(refs[shard].Name))
	}
	return rows, destinations, projection.values
}
