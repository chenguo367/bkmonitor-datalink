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
	"reflect"
	"testing"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

// What a Slot says of its Plans' sources as it completes: every Plan its frozen activation names sources for, and of
// its due Plans those that took up what their sources gave them - a Plan whose sources gave it nothing to carry, or
// whose own marker was newer, at once; a Plan that took up a hole only once this round wrote its own marker, the hole
// under its own name. A Plan the round changed or withheld consumed nothing, nor did one not taken up; a Slot whose
// frozen Plans named no sourced set says nothing.
func TestASlotSaysWhichOfItsPlansConsumedTheirSources(t *testing.T) {
	plan := func(strategy string) execution.PlanIdentity {
		return execution.PlanIdentity{TenantID: "tenant", BusinessID: "2", StrategyID: strategy}
	}
	piece := execution.SeriesHashShard(1, 4)
	sources := &execution.ShardSourceLevels{Levels: [][]execution.ShardSource{{{QueryGroup: "before"}}}, Since: 5, From: 600}
	due := func(strategy string) execution.DuePlan {
		return execution.DuePlan{Identity: plan(strategy), Shard: piece, StateGeneration: "generation", ShardSources: sources}
	}
	held := &execution.PieceSourcesTaken{From: 600, Held: true}
	clean := &execution.PieceSourcesTaken{From: 600}
	duePlans := []execution.DuePlan{due("1"), due("2"), due("3"), due("4"), due("5"), due("6")}
	taken := map[string]*execution.PieceSourcesTaken{"1": held, "2": clean, "3": held, "4": clean, "5": clean, "6": nil}
	var gaps execution.GapLoadResult
	var sourced []execution.PlanSourcesFrom
	for _, due := range duePlans {
		gaps.Items = append(gaps.Items, execution.GapGuardSnapshot{Identity: due.GapIdentity(), Status: execution.GapMissing,
			PieceSources: taken[due.Identity.StrategyID]})
		sourced = append(sourced, execution.PlanSourcesFrom{Plan: due.Key(), From: 600})
	}
	notDue := execution.PlanSourcesFrom{Plan: execution.PlanKeyOf(plan("9"), piece), From: 300}
	sourced = append(sourced, notDue)
	apply := &slotApply{
		header:         execution.InternalExecutionHeader{DuePlans: duePlans, Sourced: &execution.PlansSourced{Plans: sourced}},
		loadedGaps:     gaps,
		changedPlans:   map[execution.PlanKey]struct{}{duePlans[3].Key(): {}},
		withheldNoData: map[execution.PlanIdentity]struct{}{plan("5"): {}},
		gapStated:      map[execution.PlanIdentity]struct{}{plan("1"): {}},
	}
	got := apply.sourcesFact()
	want := []execution.PlanSourcesFrom{{Plan: duePlans[0].Key(), From: 600}, {Plan: duePlans[1].Key(), From: 600}}
	if got == nil || !reflect.DeepEqual(got.Sourced, sourced) || !reflect.DeepEqual(got.Consumed, want) {
		t.Fatalf("the Slot says %+v, want sourced %+v and consumed %+v", got, sourced, want)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("what the Slot says is out of shape: %v", err)
	}
	apply.header.Sourced = nil
	if said := apply.sourcesFact(); said != nil {
		t.Fatalf("a Slot whose frozen Plans named no sourced set says %+v, want nothing", said)
	}
}
