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
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/controlplane"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/ownership"
)

// A worker's registration names the realtime topics it reads failing to decode, as its runtime says them (016 section
// 5.6); a worker whose runtime says none names none.
func TestAWorkersRegistrationNamesTheTopicsItReadsFailingToDecode(t *testing.T) {
	since := time.Unix(1_800_000_000, 0).UTC()
	failing := []ownership.RealtimeDecodeFailing{{Cluster: "kafka-inner", Topic: "inner_system_cpu", Reason: "schema_unsupported", Since: since}}
	var said []ownership.RealtimeDecodeFailing
	owner := &fakePhaseTwoOwnership{}
	bundle, err := newPhaseTwoWorkerBundle(phaseTwoWorkerBundleDependencies{
		Config: validGoAccessRuntimeConfig(), Health: newPhaseTwoApplicationHealth(), Control: &fakePhaseTwoControl{}, Ownership: owner,
		Observer: observability.NopObserver{}, Now: time.Now,
		RealtimeDecodeFailing: func() []ownership.RealtimeDecodeFailing { return said },
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := bundle.register(context.Background(), ownership.WorkerStarting); err != nil {
		t.Fatal(err)
	}
	if got := owner.lastRegistration(t).RealtimeDecodeFailing; len(got) != 0 {
		t.Fatalf("a runtime saying none: the registration names %+v", got)
	}
	said = failing
	if err := bundle.register(context.Background(), ownership.WorkerStarting); err != nil {
		t.Fatal(err)
	}
	if got := owner.lastRegistration(t).RealtimeDecodeFailing; !reflect.DeepEqual(got, failing) {
		t.Fatalf("the registration names %+v, want the runtime's %+v", got, failing)
	}
}

// A source round's realtime admission holds the topics the ready workers report failing to decode, the workers'
// reports of a topic together; a topic no longer reported - its items polled, no worker reads it - stays held until
// its hold ends. Each decision is told to the metrics, and the page lists the topics held with their hold.
func TestASourceRoundHoldsTheTopicsTheReadyWorkersReportFailingToDecode(t *testing.T) {
	clock := time.Unix(1_800_000_000, 0).UTC()
	since := clock.Add(-2 * time.Minute)
	report := func(worker string) ownership.WorkerRegistration {
		return ownership.WorkerRegistration{WorkerID: worker, Capabilities: []string{ownership.CapabilityRealtimeInput},
			RealtimeDecodeFailing: []ownership.RealtimeDecodeFailing{{Cluster: "kafka-inner", Topic: "inner_system_cpu",
				Reason: "schema_unsupported", Since: since}}}
	}
	var told []int
	var begun []controlplane.RealtimeDecodeHold
	gate := &readyWorkersGate{now: func() time.Time { return clock },
		observeDecodeHolds: func(started []controlplane.RealtimeDecodeHold, held int) {
			begun, told = append(begun, started...), append(told, held)
		}}
	gate.record([]ownership.WorkerRegistration{report("worker-b"), report("worker-a")})
	key := controlplane.RealtimeTopicKey{Cluster: "kafka-inner", Topic: "inner_system_cpu"}
	got := gate.realtimeInput(context.Background())
	if hold, held := got.DecodeFailing[key]; !held || !reflect.DeepEqual(hold.Workers, []string{"worker-a", "worker-b"}) ||
		hold.Reason != "schema_unsupported" || !hold.Since.Equal(since) || !hold.Until.Equal(clock.Add(controlplane.RealtimeDecodeHoldFirst)) {
		t.Fatalf("admission %+v, want the topic held for the first hold, reported by both workers", got)
	}
	if len(begun) != 1 || !reflect.DeepEqual(told, []int{1}) {
		t.Fatalf("told the metrics %d begun, %v held; want one begun, one held", len(begun), told)
	}
	clock = clock.Add(time.Minute)
	gate.record([]ownership.WorkerRegistration{{WorkerID: "worker-a", Capabilities: []string{ownership.CapabilityRealtimeInput}}})
	if got := gate.realtimeInput(context.Background()); len(got.DecodeFailing) != 1 {
		t.Fatalf("no longer reported within its hold: %+v, want it still held", got.DecodeFailing)
	}
	facts := gate.decodeFailingFacts()
	if len(facts) != 1 || facts[0].Topic != "inner_system_cpu" || facts[0].HoldSeconds != controlplane.RealtimeDecodeHoldFirst.Seconds() ||
		!facts[0].Until.Equal(clock.Add(-time.Minute).Add(controlplane.RealtimeDecodeHoldFirst)) || facts[0].Retries != 0 || facts[0].LetBackAt != nil {
		t.Fatalf("the page lists %+v, want the topic, its hold and when it ends", facts)
	}
}
