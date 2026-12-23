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
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// brokerAwayError is a write no broker acknowledged, as the Kafka sink's error
// says it: retried.
type brokerAwayError struct{ retryablePhaseTwoEventError }

func (*brokerAwayError) OutputFailureKind() string { return observability.OutputFailureAckUnknown }

// brokerTooOldError is a batch refused for the brokers' version, as the Kafka
// sink's error says it: for good.
type brokerTooOldError struct{}

func (*brokerTooOldError) Error() string {
	return "the brokers accept no Produce version that carries headers"
}
func (*brokerTooOldError) OutputRejectionReason() string { return contract.ReasonOutputClientRejected }
func (*brokerTooOldError) OutputFailureKind() string     { return observability.OutputFailureBrokerTooOld }

// slotBatch is a Slot's batch of one strategy.
type slotBatch struct {
	slot     int64
	strategy string
}

// sinkAsked is what the sink was asked to write: of each batch refused last
// time it was tried, how many of its events are messages, and how often it was
// tried.
type sinkAsked struct {
	refused map[slotBatch]int64
	tries   map[slotBatch]int
}

func newSinkAsked() *sinkAsked {
	return &sinkAsked{refused: map[slotBatch]int64{}, tries: map[slotBatch]int{}}
}

func (asked *sinkAsked) note(slot int64, events []contract.TriggerEventV1, written bool) {
	batch := slotBatch{slot: slot, strategy: events[0].PlanRef.StrategyID}
	if delete(asked.refused, batch); written {
		return
	}
	for _, event := range events {
		if contract.EventHasMessage(event.WireFormat, event.EventKind) {
			asked.refused[batch]++
		}
	}
	asked.tries[batch]++
}

// neverWritten is the events of the batches refused to the last.
func (asked *sinkAsked) neverWritten() int64 {
	total := int64(0)
	for _, events := range asked.refused {
		total += events
	}
	return total
}

// withoutSlots is the events said that are of none of the Slots.
func withoutSlots(said []string, slots map[int64]int) []string {
	return slices.DeleteFunc(slices.Clone(said), func(event string) bool {
		for slot := range slots {
			if strings.HasPrefix(event, fmt.Sprintf("slot %d ", slot)) {
				return true
			}
		}
		return false
	})
}

// withoutCounts is the events said up to how many points each level counted.
func withoutCounts(said []string) []string {
	cut := make([]string, 0, len(said))
	for _, event := range said {
		of, _, _ := strings.Cut(event, " levels ")
		cut = append(cut, of)
	}
	return cut
}

// Where the alerts decided while the output is away go. Back within the replay
// window, every one of them is written, once and as it would have been: the
// rounds waited. Away for longer, the rounds given up lose theirs, which are
// counted, and every round after writes its own - so an alert still true is
// sent when the output is back, once its points suffice without those of the
// rounds given up, and one that began and ended meanwhile is not.
// A refusal for the brokers' version is never waited for: each round's are
// lost at once, until the brokers are upgraded.
func TestAlertsDecidedWhileTheOutputIsAway(t *testing.T) {
	const away, end = int64(2), int64(14)
	// The alert of Slot 2 ends with it; the one of Slot 4 lasts to the end.
	burst := func(slot int64) float64 {
		if slot == away || slot >= 4 {
			return aboveThreshold
		}
		return belowThreshold
	}
	want, _ := outageRun{end: end}.run(t, burst)
	for name, tc := range map[string]struct {
		back  int64
		err   error
		cause string
		// lost is the Slots whose events are never written, by how many: the
		// alert of 1001 at each Slot over the threshold, and of 1003 from Slot 5.
		lost map[int64]int
	}{
		"back within the replay window": {back: 4, err: &brokerAwayError{retryablePhaseTwoEventError{errOutageSink}}, cause: "ack_unknown"},
		"back after it": {back: 9, err: &brokerAwayError{retryablePhaseTwoEventError{errOutageSink}}, cause: "ack_unknown",
			lost: map[int64]int{2: 1, 4: 1, 5: 2, 6: 2}},
		"brokers upgraded": {back: 6, err: &brokerTooOldError{}, cause: "broker_too_old",
			lost: map[int64]int{2: 1, 4: 1, 5: 2}},
	} {
		t.Run(name, func(t *testing.T) {
			asked := newSinkAsked()
			var after []fleet.OutputUnwrittenFacts
			var lost map[string]uint64
			got, _ := outageRun{last: 1, end: end, away: tc.err, back: tc.back, asked: asked.note, ended: func(holder *workerOfTwo) {
				after, lost = holder.bundle.fleetTracker.OutputUnwritten(), holder.bundle.fleetTracker.OutputLost()
				for group := range holder.holds() {
					t.Logf("endings of %s: %v", group, holder.slotEndings(group))
				}
			}}.run(t, burst)
			if len(asked.tries) == 0 {
				t.Fatal("no batch was refused: the case tests nothing")
			}
			t.Logf("refused by Slot %v; never written %v; lost %v", asked.tries, asked.refused, lost)
			events := 0
			for _, of := range tc.lost {
				events += of
			}
			if never := asked.neverWritten(); never != int64(events) || lost[tc.cause] != uint64(events) {
				t.Errorf("the sink was left without %d events and %v are counted lost, want %d of %s", never, lost, events, tc.cause)
			}
			if len(after) != 0 {
				t.Errorf("unwritten = %+v after the output is back, want none", after)
			}
			// What is written is what is without an outage, less those Slots.
			// The points of those Slots are in no later round's count, so there
			// an event is compared by what it is of, not by how many it counted.
			want, missing := want, map[int64]int{}
			if events > 0 {
				got, want = withoutCounts(got), withoutCounts(want)
			}
			for _, event := range want {
				if !slices.Contains(got, event) {
					var slot int64
					if _, err := fmt.Sscanf(event, "slot %d ", &slot); err != nil {
						t.Fatal(err)
					}
					missing[slot]++
				}
			}
			t.Logf("Slots without their events: %v", missing)
			if remaining := withoutSlots(want, missing); !reflect.DeepEqual(got, remaining) {
				t.Fatalf("the events:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(remaining, "\n"))
			}
			if len(missing)+len(tc.lost) != 0 && !reflect.DeepEqual(missing, tc.lost) {
				t.Errorf("Slots without their events %v, want %v", missing, tc.lost)
			}
		})
	}
}

// A round the query service did not answer is judged in the round that is
// answered next, and again in each after it while its alerts cannot be written:
// the round it is judged in may be given up, and it is then asked for once more.
// However often it was, what is counted lost is what the sink never took. The
// output away to the end, only the last rounds wait: those before them are past
// being asked for, whenever it is back.
func TestTheAlertsOfAMissedRoundAreCountedLostOnlyWhenNothingAsksForThemAgain(t *testing.T) {
	for back, end := range map[int64]int64{5: 20, 9: 20, 16: 20, 33: 32} {
		t.Run(fmt.Sprintf("back at Slot %d", back), func(t *testing.T) {
			asked := newSinkAsked()
			var after []fleet.OutputUnwrittenFacts
			var lost map[string]uint64
			outageRun{last: outageFirst, end: end, away: &brokerAwayError{retryablePhaseTwoEventError{errOutageSink}}, back: back, asked: asked.note,
				ended: func(holder *workerOfTwo) {
					after, lost = holder.bundle.fleetTracker.OutputUnwritten(), holder.bundle.fleetTracker.OutputLost()
				}}.run(t, func(slot int64) float64 {
				if slot == outageFirst || slot > outageFirst+1 {
					return aboveThreshold
				}
				return belowThreshold
			})
			missed := 0
			for batch, tries := range asked.tries {
				if batch.slot == outageFirst {
					missed += tries
				}
			}
			t.Logf("refused by Slot %v; never written %v; lost %v", asked.tries, asked.refused, lost)
			if missed == 0 {
				t.Fatal("no alert of the missed round was refused: the case tests nothing")
			}
			waits := int64(0)
			for _, facts := range after {
				waits += facts.Held
			}
			if never := asked.neverWritten(); int64(lost["ack_unknown"])+waits != never {
				t.Errorf("%v are counted lost and %d waiting, want the %d the sink never took", lost, waits, never)
			}
			if back > end {
				if lost["ack_unknown"] == 0 {
					t.Error("none counted lost while the output is away, though the first rounds are past being asked for")
				}
				return
			}
			if len(after) != 0 {
				t.Errorf("unwritten = %+v after the output is back, want none", after)
			}
		})
	}
}

// What the replica cannot write, and whether it needs brokers that carry the
// standard event, are in what it publishes: the page is read from there.
func TestAReplicaPublishesWhatItCannotWrite(t *testing.T) {
	at := time.Unix(10_000, 0)
	clock := &dueIndexClock{at: at}
	tracker := fleet.NewTracker(nil, "replica-1", clock.now)
	trace := observability.TraceFields{QueryGroupKey: "qg", EvaluationTime: 60, StrategyID: "41", BusinessID: "2"}
	tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentEvaluation,
		Stage: observability.StageEvaluationCompleted, OutputWireFormat: contract.WireFormatStandardRawEvent, Trace: trace})
	tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentOutput,
		Stage: observability.StageEventACKed, Err: errOutageSink, OutputFailureKind: observability.OutputFailureAckUnknown, OutputUnwritten: 2,
		OutputEventKinds: observability.OutputEventKindCounts{{Format: contract.WireFormatStandardRawEvent, EventKind: contract.TriggerEventAbnormal}: 2}, Trace: trace})
	publisher := fleetPublisher{tracker: tracker, replica: "replica-1", now: clock.now,
		owned: func() []execution.QueryGroupIdentity { return []execution.QueryGroupIdentity{"qg"} }}
	snapshot := publisher.snapshot(context.Background())
	if len(snapshot.OutputUnwritten) != 1 || snapshot.OutputUnwritten[0].Held != 2 || !snapshot.PublishesStandard {
		t.Fatalf("snapshot: unwritten %+v, publishes standard %t; want the 2 events waiting, and yes", snapshot.OutputUnwritten, snapshot.PublishesStandard)
	}
}

// The output still away: the replica says what waits and what is lost, since
// when and of which strategies, and stays ready with the reason beside it - not
// ready, no replica would hold a Query Group and none would write again.
func TestAReplicaWhoseAlertsCannotBeWrittenIsDegradedAndReady(t *testing.T) {
	const end = int64(9)
	asked := newSinkAsked()
	outageRun{last: 1, end: end, back: end + 1, away: &brokerAwayError{retryablePhaseTwoEventError{errOutageSink}}, asked: asked.note,
		ended: func(holder *workerOfTwo) {
			bundle := holder.bundle
			facts := bundle.fleetTracker.OutputUnwritten()
			if len(facts) != 1 || facts[0].Cause != "ack_unknown" || facts[0].Objects != 1 || facts[0].Text == "" {
				t.Fatalf("unwritten = %+v, want the one object under ack_unknown with the brokers' words", facts)
			}
			total := asked.neverWritten()
			if facts[0].Lost == 0 || facts[0].Held+facts[0].Lost != total {
				t.Fatalf("%d held and %d lost, want the %d events the sink was asked to write, some lost by now (%v)",
					facts[0].Held, facts[0].Lost, total, asked.refused)
			}
			ofCause := map[string]string{"cause": "ack_unknown"}
			if held, lost := counterValue(t, holder.recorder, "alarmd_output_unwritten_events", ofCause),
				counterValue(t, holder.recorder, "alarmd_output_events_lost_total", ofCause); held != float64(facts[0].Held) || lost != float64(facts[0].Lost) {
				t.Fatalf("the metrics read %v waiting and %v lost, want %d and %d", held, lost, facts[0].Held, facts[0].Lost)
			}
			if bundle.askOutputAgain == nil {
				t.Fatal("nothing asks the output again for its brokers' version")
			}
			bundle.updateReadiness()
			health := bundle.dependencies.Health.HealthSnapshot()
			if !health.Ready || health.State != observability.HealthDegraded || !slices.Contains(health.Reasons, phaseTwoOutputSinkReason) {
				t.Fatalf("health = %+v, want ready and degraded for %s", health, phaseTwoOutputSinkReason)
			}
		}}.run(t, abnormalAt(2, 3, 4, 5, 6, 7, 8, 9))
}

// The readiness reason names what is to be looked at: the brokers' version, the
// Redis the compatible event needs, or Kafka, and nothing in particular when
// the failure said nothing.
func TestTheReasonAlertsAreNotWrittenFor(t *testing.T) {
	want := map[string]string{
		"ack_unknown":    "KAFKA_UNAVAILABLE",
		"broker_refused": "KAFKA_UNAVAILABLE",
		"broker_too_old": "OUTPUT_CLIENT_REJECTED",
		"snapshot_store": "REDIS_UNAVAILABLE",
		"sink_not_open":  "KAFKA_UNAVAILABLE",
		"unknown":        "OUTPUT_ACK_UNKNOWN",
	}
	got := map[string]string{}
	for _, cause := range fleet.OutputUnwrittenCauses {
		got[cause] = string(unwrittenReason(cause))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reasons = %v, want %v", got, want)
	}
}
