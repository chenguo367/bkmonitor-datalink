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

// A missed round judged without its history is told apart from one judged with
// it, in every slice, and counted once with the round's commit: by the attempt
// that judged it, by the one after that found it judged already, and by none
// when a slice of it was given up. The page is told how much later the round
// asking was for them.
func TestAMissedRoundJudgedWithoutItsHistoryIsCountedOnceByTheCommit(t *testing.T) {
	const first = execution.EvaluationTime(1_700_000_040)
	request := execution.SlotExecutionRequest{Reask: &execution.Reask{First: first, Last: first + 180, Total: 4}}
	request.Contract.Slot = execution.SlotIdentity{QueryGroup: "group", EvaluationTime: first + 240}
	for round := 0; round < 4; round++ {
		one := execution.SlotExecutionRequest{}
		one.Contract.Slot = execution.SlotIdentity{QueryGroup: "group", EvaluationTime: first + execution.EvaluationTime(round*60)}
		request.Reask.Rounds = append(request.Reask.Rounds, one)
	}
	slices := map[string][]execution.ReaskOutcome{
		"one":   {execution.ReaskReasked, reaskedWithoutInput, execution.ReaskReasked, reaskedWithoutInput},
		"other": {execution.ReaskReasked, execution.ReaskReasked, reaskedWithoutInput, execution.ReaskNoTime},
	}
	want := execution.ReaskSummary{First: first, Last: first + 180, WithoutInput: 2, Outcomes: []execution.ReaskOutcomeCount{
		{Outcome: execution.ReaskReasked, Rounds: 3}, {Outcome: execution.ReaskNoTime, Rounds: 1}}}
	answered := execution.SlotCompletion{Primary: &execution.PrimaryInputFact{Completeness: execution.CompletenessFull}}
	coordinator := &SlotExecutionCoordinator{}
	for _, order := range [][]string{{"one", "other"}, {"other", "one"}} {
		// The first attempt judged them and was not committed; what the second
		// finds judged already it does not ask for, and what the first gave up
		// it gives up again.
		var done missedDone
		for attempt := 1; attempt <= 2; attempt++ {
			missed := coordinator.missedRoundsFor(context.Background(), request)
			for _, slice := range order {
				outcomes, left := done.of(request, slice)
				if wanted := map[int]int{1: 4, 2: map[string]int{"one": 0, "other": 1}[slice]}[attempt]; len(left) != wanted {
					t.Fatalf("attempt %d: slice %s is asked for %v, want %d rounds", attempt, slice, left, wanted)
				}
				for _, index := range left {
					outcomes[index] = slices[slice][index]
				}
				missed.begin()
				done.keepJudged(request, slice, outcomes)
				missed.note(slice, outcomes)
				time.Sleep(3 * time.Millisecond) // fixed-wait: how long a slice asks, which is what is measured
				missed.end()
			}
			got := missedRoundsMove(context.WithValue(context.Background(), roundFailureKey{}, &roundFailure{asked: missed}), request, answered).Summary
			if got == nil || got.LateMillis < 6 || got.LateMillis > 1000 {
				t.Fatalf("attempt %d, %v: the summary is %+v, want it to say the round was some 6 ms late", attempt, order, got)
			}
			got.LateMillis = 0
			if !reflect.DeepEqual(*got, want) {
				t.Errorf("attempt %d, %v: the summary is %+v, want %+v", attempt, order, *got, want)
			}
			if err := got.Validate(); err != nil {
				t.Errorf("attempt %d, %v: %v", attempt, order, err)
			}
		}
	}
}

// Slices asking side by side are one wait of the round's.
func TestSlicesAskingSideBySideAreOneWait(t *testing.T) {
	missed := &missedRounds{}
	began := time.Now()
	missed.begin()
	time.Sleep(20 * time.Millisecond) // fixed-wait: how long one slice asks, which is what is measured
	missed.begin()
	time.Sleep(20 * time.Millisecond) // fixed-wait: how long two ask side by side
	missed.end()
	if missed.late != 0 {
		t.Fatalf("%s late with a slice still asking", missed.late)
	}
	missed.end()
	if took := time.Since(began); missed.late < 40*time.Millisecond || missed.late > took {
		t.Fatalf("two slices that asked for %s between them made the round %s late", took, missed.late)
	}
}

// A process that has judged no round yet does not take judging one for
// nothing: the time of its missed rounds would be asked away.
func TestARoundsTimeIsNotNothingBeforeOneIsMeasured(t *testing.T) {
	tail := time.Duration(0)
	coordinator := &SlotExecutionCoordinator{ports: Ports{PostQueryTail: func(execution.QueryGroupIdentity) time.Duration { return tail }}}
	missed := &missedRounds{coordinator: coordinator}
	if got := missed.roundTime(); got != time.Second {
		t.Errorf("before any is measured a round takes %s, want a second", got)
	}
	tail = 40 * time.Millisecond
	if got := missed.roundTime(); got != tail {
		t.Errorf("with 40 ms measured a round takes %s", got)
	}
	coordinator.ports.PostQueryTail = nil
	if got := missed.roundTime(); got != time.Second {
		t.Errorf("with nothing to measure by a round takes %s, want a second", got)
	}
}

// What the missed rounds are estimated from is told apart: the primary's own
// time and series, which decide how many are asked for, and the slowest and
// the largest answered, which the history may be. A query not answered is no measure of either, and is
// named.
func TestTheRoundsOwnAnswersAreToldApart(t *testing.T) {
	query := func(digest string, primary bool, completeness execution.Completeness, millis, series uint64) execution.PhysicalQueryCompletion {
		return execution.PhysicalQueryCompletion{PhysicalQuery: execution.PhysicalQueryDigest(digest), Completeness: completeness,
			Range: &execution.PhysicalQueryRange{Primary: primary}, Stats: execution.ProviderStats{QueryMillis: millis, Series: series}}
	}
	late := query("last week", false, execution.CompletenessUnavailable, 30_000, 0)
	got := ownAnswersOf(execution.QueryExecutionCompletion{PhysicalQueries: []execution.PhysicalQueryCompletion{
		query("now", true, execution.CompletenessFull, 40, 7), query("yesterday", false, execution.CompletenessPartial, 9_000, 12), late}})
	want := ownAnswers{primary: true, primaryMillis: 40, primarySeries: 7, slowest: 9_000, series: 12, unanswered: []execution.PhysicalQueryCompletion{late}, without: true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the round's answers are %+v, want %+v", got, want)
	}
	// Refused by the storage and answered from its settled points: the round
	// has it, and the storage is no more to be asked for the missed rounds'.
	settled := query("last week", false, execution.CompletenessFull, 30_000, 7)
	settled.RouteFacts.HistoryStore = &execution.HistoryStoreFact{Points: 1}
	got = ownAnswersOf(execution.QueryExecutionCompletion{PhysicalQueries: []execution.PhysicalQueryCompletion{
		query("now", true, execution.CompletenessFull, 40, 7), settled}})
	if want := (ownAnswers{primary: true, primaryMillis: 40, primarySeries: 7, slowest: 40, series: 7, unanswered: []execution.PhysicalQueryCompletion{settled}}); !reflect.DeepEqual(got, want) {
		t.Errorf("with a history answered from the store the round's answers are %+v, want %+v", got, want)
	}
	if got := ownAnswersOf(execution.QueryExecutionCompletion{PhysicalQueries: []execution.PhysicalQueryCompletion{
		query("now", true, execution.CompletenessUnavailable, 30_000, 0), query("yesterday", false, execution.CompletenessFull, 10, 1)}}); got.primary {
		t.Error("a round whose primary was not answered is taken for answered by its history")
	}
	// A realtime period the query service did not answer for holds what its stream carried (016 B17): no missed round is
	// asked for of a service that is not answering. One it answered short is of one that is.
	for again, want := range map[execution.AskAgain]bool{execution.AskAgainUnanswered: false, execution.AskAgainShort: true} {
		held := query("now", true, execution.CompletenessPartial, 0, 3)
		held.RouteFacts.AskAgain = again
		if got := ownAnswersOf(execution.QueryExecutionCompletion{PhysicalQueries: []execution.PhysicalQueryCompletion{held}}); got.primary != want {
			t.Errorf("a period to be asked for again, %s, is answered: %t, want %t", again, got.primary, want)
		}
	}
}
