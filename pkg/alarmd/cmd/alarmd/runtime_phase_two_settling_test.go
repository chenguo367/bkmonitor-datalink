// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package main

import (
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// The heartbeat's load carries, beside the long-period peaks, the peaks of
// the Query Groups this Worker has held for less than their period, from
// the first ask that found each on its roster: a minutely one taken thirty
// seconds ago is settling, one held a minute is not, and the ones the
// long-period part counts - longer than the window, or not yet known - are
// not counted again. A Query Group let go and taken back is held from again.
func TestTheWorkerLoadCarriesTheQueryGroupsItHasHeldLessThanAPeriod(t *testing.T) {
	cfg := validGoAccessRuntimeConfig()
	cfg.PhaseTwo.Coordinator.MaxRetainedBytes = 1 << 30
	now := time.Unix(10_000, 0)
	costs := newWorkerCostSource(periodCensus{peaks: []observability.CostRetainedPeak{
		{QueryGroupKey: "old", RetainedBytesPeak: 1, Interval: time.Minute},
		{QueryGroupKey: "new", RetainedBytesPeak: 10, Interval: time.Minute},
		{QueryGroupKey: "five", RetainedBytesPeak: 100, Interval: 5 * time.Minute},
		{QueryGroupKey: "hourly", RetainedBytesPeak: 1000, Interval: time.Hour},
		{QueryGroupKey: "unknown", RetainedBytesPeak: 10000},
	}}, nil, func() time.Time { return now })
	roster := []execution.QueryGroupIdentity{"old"}
	costs.boundByOwned(func() []execution.QueryGroupIdentity { return roster })
	costs.Costs()
	now = now.Add(2 * time.Minute)
	roster = []execution.QueryGroupIdentity{"old", "new", "five", "hourly", "unknown"}
	costs.Costs()
	bundle := &phaseTwoWorkerBundle{dependencies: phaseTwoWorkerBundleDependencies{Config: cfg}, workerCosts: costs,
		capacity: func() *fleet.Capacity { return &fleet.Capacity{PermitBudget: 4} }}
	bundle.retained = func() (uint64, time.Duration, uint64) { return 300, 40 * time.Minute, 672 << 20 }

	settling := func() uint64 {
		load := bundle.loadFacts()
		if load == nil || load.RetainedHigh == nil || load.RetainedHigh.SettlingBytes == nil {
			t.Fatalf("load %+v carries no settling bytes", load)
		}
		return *load.RetainedHigh.SettlingBytes
	}
	now = now.Add(30 * time.Second)
	if got := settling(); got != 10+100 {
		t.Fatalf("thirty seconds after taking them: settling %d, want the minutely and the five-minute ones", got)
	}
	now = now.Add(31 * time.Second)
	if got := settling(); got != 100 {
		t.Fatalf("past a minute: settling %d, want the five-minute one alone", got)
	}
	now = now.Add(5 * time.Minute)
	if got := settling(); got != 0 {
		t.Fatalf("past five minutes: settling %d, want none", got)
	}
	roster = []execution.QueryGroupIdentity{"old"}
	costs.Costs()
	roster = []execution.QueryGroupIdentity{"old", "new"}
	costs.Costs()
	if got := settling(); got != 10 {
		t.Fatalf("let go and taken back: settling %d, want the minutely one again", got)
	}
}
