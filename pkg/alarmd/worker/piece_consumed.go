// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package worker

import "github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"

// sourcesFact is what the Slot says of its Plans' sources as it completes
// (016 B9 6.1): every Plan its frozen activation names sources for, and of
// its due Plans those that took up what their sources gave them
// (execution.GapGuardSnapshot.PieceSources) - at once where the sources gave
// nothing to carry or the Plan's own marker was newer, and only once this
// round stated its own marker where they gave it a hole, the hole then under
// its own name. A Plan the round changed or withheld consumed nothing. Nil
// where the Slot's frozen Plans named no sourced set: it says nothing, and
// Progress keeps what it had.
func (apply *slotApply) sourcesFact() *execution.SlotSourcesFact {
	if apply.header.Sourced == nil {
		return nil
	}
	sourced := make(map[execution.PlanKey]execution.EvaluationTime, len(apply.header.Sourced.Plans))
	for _, plan := range apply.header.Sourced.Plans {
		sourced[plan.Plan] = plan.From
	}
	fact := &execution.SlotSourcesFact{Sourced: append([]execution.PlanSourcesFrom{}, apply.header.Sourced.Plans...),
		Consumed: []execution.PlanSourcesFrom{}}
	for _, due := range apply.header.DuePlans {
		snapshot, found := apply.loadedGaps.Find(due.GapIdentity())
		taken := snapshot.PieceSources
		if !found || taken == nil || apply.changed(due) {
			continue
		}
		if _, withheld := apply.withheldNoData[due.Identity]; withheld {
			continue
		}
		if _, stated := apply.gapStated[due.Identity]; taken.Held && !stated {
			continue
		}
		// Named Sourced at the same cutover, or not said: what the Slot says
		// is held to that shape, and a Plan the frozen activation does not
		// name is not one to have consumed.
		if from, named := sourced[due.Key()]; !named || from != taken.From {
			continue
		}
		fact.Consumed = append(fact.Consumed, execution.PlanSourcesFrom{Plan: due.Key(), From: taken.From})
	}
	execution.SortPlanSourcesFrom(fact.Consumed)
	return fact
}

// noteGapStated records that plan stated a marker of its own this attempt.
func (apply *slotApply) noteGapStated(plan execution.PlanIdentity) {
	if apply.gapStated == nil {
		apply.gapStated = make(map[execution.PlanIdentity]struct{})
	}
	apply.gapStated[plan] = struct{}{}
}
