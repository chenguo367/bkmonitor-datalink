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
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// One slice of a Query Group stays unanswered for rounds in a row: each is
// missed, and the slice answered in every one of them asks for none of them
// again - it was judged at each - while the other has every one to ask for
// once it is answered. What an attempt that was not committed judged is known
// to the one after it, and what it gave up is asked for again: the slice is
// past it only once the round is committed. The round that ends them lets go
// of all of it.
func TestASliceIsAskedForNoRoundItWasJudgedAt(t *testing.T) {
	const minute, first = execution.EvaluationTime(60), execution.EvaluationTime(1_700_000_040)
	at := func(round int) execution.EvaluationTime { return first + execution.EvaluationTime(round)*minute }
	requestOf := func(round, from int) execution.SlotExecutionRequest {
		request := execution.SlotExecutionRequest{}
		request.Contract.Slot = execution.SlotIdentity{QueryGroup: "group", EvaluationTime: at(round)}
		if from < round {
			request.Reask = &execution.Reask{First: at(from), Last: at(round - 1), Total: uint64(round - from)}
			for missed := from; missed < round; missed++ {
				one := execution.SlotExecutionRequest{}
				one.Contract.Slot = execution.SlotIdentity{QueryGroup: "group", EvaluationTime: at(missed)}
				request.Reask.Rounds = append(request.Reask.Rounds, one)
			}
		}
		return request
	}
	unanswered := execution.SlotCompletion{Primary: &execution.PrimaryInputFact{Completeness: execution.CompletenessUnavailable}}
	missedRound := execution.MissedRoundsMove{Transient: true, PartJudged: true}
	var done missedDone
	for round := 0; round < 4; round++ {
		request := requestOf(round, 0)
		if request.Reask != nil {
			if outcomes, left := done.of(request, "answered"); len(left) != 0 {
				t.Fatalf("round %d: the slice judged at each round before is asked for %v of them, known %v", round, left, outcomes)
			}
			if _, left := done.of(request, "unanswered"); len(left) != round {
				t.Fatalf("round %d: the slice never answered is asked for %v, want all %d", round, left, round)
			}
		}
		failure := &roundFailure{}
		failure.noteJudged("answered")
		done.commit(request, unanswered, missedRound, failure)
	}

	// The fourth round's first attempt has the other slice answered and
	// asks: no time for the oldest, judged at the rest. It is not committed.
	request := requestOf(4, 0)
	asked := []execution.ReaskOutcome{execution.ReaskNoTime, execution.ReaskReasked, execution.ReaskReasked, execution.ReaskReasked}
	done.keepJudged(request, "unanswered", asked)
	if outcomes, left := done.of(request, "unanswered"); !reflect.DeepEqual(left, []int{0}) || !reflect.DeepEqual(outcomes[1:], asked[1:]) {
		t.Fatalf("the attempt after: %v, asked for %v again, want the oldest alone", outcomes, left)
	}
	// Its second attempt has no time for the oldest either, and is missed by
	// a third slice: the slice is past the oldest now.
	failure := &roundFailure{asked: &missedRounds{outcomes: make([]execution.ReaskOutcome, 4), slices: map[string][]execution.ReaskOutcome{}}}
	failure.asked.note("unanswered", asked)
	failure.noteJudged("unanswered")
	done.commit(request, unanswered, missedRound, failure)
	if outcomes, left := done.of(requestOf(5, 0), "unanswered"); len(left) != 0 || !reflect.DeepEqual(outcomes[:4], asked) {
		t.Fatalf("the round after: %v, asked for %v, want %v known and none", outcomes, left, asked)
	}
	// The same, with the oldest two given up before it: what is known of
	// those goes, the rest and the round itself stay.
	given := missedRound
	given.GivenUpBefore, given.GivenUpRounds = at(2), 2
	done.commit(request, unanswered, given, failure)
	if _, left := done.of(requestOf(5, 0), "unanswered"); !reflect.DeepEqual(left, []int{0, 1}) {
		t.Fatalf("after two rounds were given up the slice is asked for %v, want those two alone", left)
	}
	if outcomes, left := done.of(requestOf(5, 2), "answered"); !reflect.DeepEqual(left, []int{2}) {
		t.Fatalf("the slice not answered in the round is asked for %v (known %v), want that round alone", left, outcomes)
	}

	done.commit(requestOf(5, 2), execution.SlotCompletion{Primary: &execution.PrimaryInputFact{Completeness: execution.CompletenessFull}},
		execution.MissedRoundsMove{}, &roundFailure{})
	if len(done.byGroup) != 0 {
		t.Fatalf("after the round that ended them: %v", done.byGroup)
	}
}

// An attempt that ended as a missed round's events were not written had its
// query answered: its line says it waits for missed rounds, not that a query
// failed on something unknown, and the attempt counts as one whose output
// failed, as it does for the round's own events. One that ended as a missed
// round's judgment failed counts under the step it failed in.
func TestAnAttemptHeldByAMissedRoundSaysWhatItWaitsFor(t *testing.T) {
	var got observability.Observation
	coordinator := &SlotExecutionCoordinator{ports: Ports{Observer: observability.ObserverFunc(func(_ context.Context, o observability.Observation) {
		got = observability.NormalizeObservation(o)
	})}}
	for _, step := range []string{execution.SlotNotCommittedOutputFailed, execution.SlotNotCommittedApplyFailed} {
		held := &missedRoundHeldError{slot: 60, err: inSlotStep(step, errors.New("not now"))}
		coordinator.observeQueryFailure(context.Background(), execution.OperationNormal, time.Now(), "stream_complete", held)
		if got.ReasonCode != observability.ReasonMissedRoundsHeld {
			t.Fatalf("%s: reason %q, want %q", step, got.ReasonCode, observability.ReasonMissedRoundsHeld)
		}
		err := inSlotStep(execution.SlotNotCommittedCompleteFailed, fmt.Errorf("alarmd worker: complete Slot: %w", held))
		if counted := notCommittedReason(execution.FinalizationQueryRequired, execution.SlotExecutionResult{}, err); counted != step {
			t.Fatalf("counted as %q, want %q", counted, step)
		}
	}
}

// A round whose missed ones could not be planned for a reason that passes is
// not judged past them on its first attempt; on its second, or for a reason
// that stays, it is, and they are given up. Each says why, once for a round
// whose slices all come to it.
func TestARoundWaitsOnceForMissedRoundsNotPlanned(t *testing.T) {
	for _, test := range []struct {
		why     string
		attempt uint32
		held    bool
	}{
		{execution.ReaskNotPlannedReadFailed, 1, true}, {execution.ReaskNotPlannedReadFailed, 2, false},
		{execution.ReaskNotPlannedOwnershipChanged, 1, true}, {execution.ReaskNotPlannedOwnershipChanged, 2, false},
		{execution.ReaskNotPlannedContractDrift, 1, false}, {execution.ReaskNotPlannedNoPlanner, 1, false},
	} {
		var lines []observability.Observation
		coordinator := &SlotExecutionCoordinator{ports: Ports{Observer: observability.ObserverFunc(func(_ context.Context, o observability.Observation) {
			lines = append(lines, observability.NormalizeObservation(o))
		})}}
		request := execution.SlotExecutionRequest{Operation: execution.OperationNormal, AttemptNo: test.attempt,
			Reask: &execution.Reask{First: 60, Last: 60, Total: 3, NotPlanned: test.why, PlanFailure: "i/o timeout"}}
		stream := &streamedExecution{slotStream: &slotStream{coordinator: coordinator, request: request}}
		answered := execution.QueryExecutionCompletion{PhysicalQueries: []execution.PhysicalQueryCompletion{{
			Completeness: execution.CompletenessFull, Range: &execution.PhysicalQueryRange{Primary: true}}}}
		for range 2 {
			err := stream.judgeMissedRounds(context.Background(), answered)
			var held *missedRoundHeldError
			if errors.As(err, &held) != test.held || !test.held && err != nil {
				t.Fatalf("%s, attempt %d: %v, want the round held %t", test.why, test.attempt, err, test.held)
			}
		}
		reason := observability.ReasonMissedRoundsGivenUp
		if test.held {
			reason = observability.ReasonMissedRoundsHeld
		}
		if len(lines) != 1 || lines[0].ReasonCode != reason || lines[0].MissedRoundsRead == nil ||
			lines[0].MissedRoundsRead.Failure != test.why+": i/o timeout" || !reflect.DeepEqual(lines[0].MissedRoundsRead.Outcomes, []string{"plan_failed:3"}) {
			t.Fatalf("%s, attempt %d: lines %+v, want one of the three rounds saying why", test.why, test.attempt, lines)
		}
	}
	unanswered := &streamedExecution{slotStream: &slotStream{coordinator: &SlotExecutionCoordinator{}, request: execution.SlotExecutionRequest{AttemptNo: 1,
		Reask: &execution.Reask{First: 60, Last: 60, Total: 3, NotPlanned: execution.ReaskNotPlannedReadFailed}}}}
	if err := unanswered.judgeMissedRounds(context.Background(), execution.QueryExecutionCompletion{}); err != nil {
		t.Fatalf("a round not answered itself: %v, want it to leave them", err)
	}
}
