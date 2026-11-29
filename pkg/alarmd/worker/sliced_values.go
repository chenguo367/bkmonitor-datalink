// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package worker

import (
	"context"
	"errors"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/inputslice"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

const (
	// inputSliceValuesLimit is how many values of each dimension a cold
	// start's listing asks for, L (015 C2 section 4.9, (d)): the provider's
	// own limit, which it lowers anything larger asked to without a word, so
	// that a list past L-2 - the provider's answers come L or L-1 long when
	// cut short - is one cut short, and a count is all that tells it.
	inputSliceValuesLimit = 10_000
	// inputSliceValuesBudget is how long a listing may take: the cold start
	// waits for it before its first read. Past it the Query Group is cut by
	// the fixed alphabet as before; how long listings take is read off
	// worker_input_slice_values_seconds, and a longer budget waits on that.
	inputSliceValuesBudget = 2 * time.Second
)

// listedCut is the Cut a Query Group at its cold start - its read whole the
// provider timed out, no value of it ever delivered, its first dimension cut
// by the fixed alphabet otherwise - starts in from the values its
// dimensions hold as its provider lists them (015 C2 section 4.9, (d)):
// past a dimension of one value, at the common prefix of the first that
// tells values apart (inputslice.ValuesCut). Asked within
// inputSliceValuesBudget, and said (StageInputSliceValuesListed), once a
// cold start: the Slot after it is cut on the root its tree was split by
// (root_split), whatever the listing came to, and asks nothing. Each
// dimension is judged on its own, the provider cutting each list short at its
// limit on its own: listed within the limit less two it is whole, past it cut
// short, its values unknown; a dimension listed empty beside one that is not
// is one no series holds a value of, as one of one value. A listing of
// dimensions whole or cut short cuts as inputslice.ValuesCut says - past the
// dimensions of one value, the first whole at its values' common prefix or
// the first cut short at its root; one empty, failed or out of time is no
// answer, and false. The values are a
// shape only: whatever they leave out is in the split's rest, and the slices
// read whole are what proves the read complete.
func (coordinator *SlotExecutionCoordinator) listedCut(ctx context.Context, request execution.SlotExecutionRequest, dimensions []string) (inputslice.Cut, bool) {
	lister, ok := coordinator.ports.Query.(execution.DimensionValuesSource)
	if !ok {
		return inputslice.Cut{}, false
	}
	started := time.Now()
	values, err := lister.DimensionValues(ctx, execution.QueryExecutionRequest{Contract: request.Contract,
		Operation: request.Operation, AttemptNo: request.AttemptNo}, dimensions, inputSliceValuesLimit, inputSliceValuesBudget)
	took := time.Since(started)
	outcome, whole, cutShort := listingOutcome(values, err)
	var cut inputslice.Cut
	cutBy := observability.InputSliceValuesCutFixed
	if outcome == observability.InputSliceValuesComplete || outcome == observability.InputSliceValuesTruncated {
		if listed, ok := inputslice.ValuesCut(dimensions, whole, cutShort); ok {
			cut, cutBy = listed, observability.InputSliceValuesCutListed
		}
	}
	coordinator.emitObservation(ctx, observability.Observation{
		Component: observability.ComponentAccess, Stage: observability.StageInputSliceValuesListed,
		Result: observability.ResultSuccess, Operation: observability.Operation(request.Operation),
		ReasonCode:       observability.ReasonNone,
		InputSliceValues: &observability.InputSliceValuesFacts{Outcome: outcome, Cut: cutBy, Seconds: took.Seconds()},
	})
	return cut, !cut.IsZero()
}

// listingOutcome is how a listing came out (observability.InputSliceValuesOutcomes),
// and its dimensions listed whole and cut short: its budget passing first,
// timeout - the source bounds it on its queries' clock; another error, failed; no dimension listed a value, empty; one
// listed past the limit less two, truncated, that dimension cut short and the
// others whole; complete otherwise.
func listingOutcome(values map[string][]string, err error) (string, map[string][]string, map[string]bool) {
	switch {
	case err != nil && errors.Is(err, context.DeadlineExceeded):
		return observability.InputSliceValuesTimeout, nil, nil
	case err != nil:
		return observability.InputSliceValuesFailed, nil, nil
	}
	whole, cutShort := make(map[string][]string, len(values)), map[string]bool{}
	listed := false
	for dimension, held := range values {
		listed = listed || len(held) > 0
		if len(held) > inputSliceValuesLimit-2 {
			cutShort[dimension] = true
			continue
		}
		whole[dimension] = held
	}
	switch {
	case !listed:
		return observability.InputSliceValuesEmpty, nil, nil
	case len(cutShort) > 0:
		return observability.InputSliceValuesTruncated, whole, cutShort
	}
	return observability.InputSliceValuesComplete, whole, cutShort
}
