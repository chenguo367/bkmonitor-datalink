// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package fleet

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// unwrittenRounds drives a tracker through the observations a round of a Query
// Group makes, as the coordinator and the executor make them.
type unwrittenRounds struct {
	t       *testing.T
	at      *clock
	tracker *Tracker
}

func newUnwrittenRounds(t *testing.T) *unwrittenRounds {
	at := &clock{at: now}
	return &unwrittenRounds{t: t, at: at, tracker: newTracker(t, at)}
}

// write is one batch of a strategy: events anomalies of format, not written
// when kind says why. as shapes it into another than a Slot's own.
func (rounds *unwrittenRounds) write(queryGroup string, slot int64, strategy, format string, events int64, kind, text string,
	as ...func(*observability.Observation)) {
	observation := observability.Observation{Component: observability.ComponentOutput, Stage: observability.StageEventACKed,
		Result:           observability.ResultSuccess,
		OutputEventKinds: observability.OutputEventKindCounts{{Format: format, EventKind: contract.TriggerEventAbnormal}: events},
		OutputWrite:      &observability.OutputWriteFacts{Published: events},
		Trace:            observability.TraceFields{QueryGroupKey: queryGroup, EvaluationTime: slot, StrategyID: strategy, BusinessID: "2"}}
	if kind != "" {
		observation.Result, observation.ReasonCode, observation.Err = observability.ResultFailed, "OUTPUT_ACK_UNKNOWN", errors.New(text)
		observation.OutputFailureKind, observation.OutputUnwritten = kind, events
	}
	for _, shape := range as {
		shape(&observation)
	}
	rounds.tracker.Observe(context.Background(), observation)
}

// keptForLater is a write whose events a record keeps past the Slot; supplement
// one of a supplement, whose events are sent again as retry says.
func keptForLater(observation *observability.Observation) {
	observation.OutputRetry = observability.OutputRetriedLater
}

func supplement(retry string) func(*observability.Observation) {
	return func(observation *observability.Observation) {
		observation.Operation, observation.OutputRetry = observability.OperationSupplement, retry
	}
}

// evaluate is a strategy's evaluation line, which says the format its events
// are published as.
func (rounds *unwrittenRounds) evaluate(queryGroup string, slot int64, strategy, format string) {
	rounds.tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentEvaluation,
		Stage: observability.StageEvaluationCompleted, Result: observability.ResultSuccess, OutputWireFormat: format,
		Trace: observability.TraceFields{QueryGroupKey: queryGroup, EvaluationTime: slot, StrategyID: strategy, BusinessID: "2"}})
}

// counts is what is held and lost for the one cause there is, and lost in all.
func (rounds *unwrittenRounds) counts(when string, held, lost int64, total uint64) {
	rounds.t.Helper()
	facts, ever := rounds.tracker.OutputUnwritten(), uint64(0)
	for _, events := range rounds.tracker.OutputLost() {
		ever += events
	}
	if len(facts) != 1 || facts[0].Held != held || facts[0].Lost != lost || ever != total {
		rounds.t.Fatalf("%s: unwritten = %+v and %d lost in all, want one cause with %d held and %d lost, %d in all", when, facts, ever, held, lost, total)
	}
}

// complete is the Slot's Progress committed as kind, with no round missed.
func (rounds *unwrittenRounds) complete(queryGroup string, slot int64, kind string) {
	rounds.completeMissing(queryGroup, slot, kind, 0)
}

// completeMissing is the Slot's Progress committed as kind, the record then
// saying the rounds from missedFrom on are to be asked for again.
func (rounds *unwrittenRounds) completeMissing(queryGroup string, slot int64, kind string, missedFrom int64) {
	rounds.tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentProgress,
		Stage: observability.StageProgressCommitted, Result: observability.ResultSuccess, ProgressCompletionKind: kind, ProgressMissedFrom: missedFrom,
		Trace: observability.TraceFields{QueryGroupKey: queryGroup, EvaluationTime: slot}})
}

// end is the attempt over.
func (rounds *unwrittenRounds) end(queryGroup string, slot int64) {
	rounds.tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentScheduler,
		Stage: observability.StageSlotCompleted, Result: observability.ResultSuccess, ExecuteOutcome: "success",
		Trace: observability.TraceFields{QueryGroupKey: queryGroup, EvaluationTime: slot}})
}

func (rounds *unwrittenRounds) want(when string, want ...OutputUnwrittenFacts) {
	rounds.t.Helper()
	got := rounds.tracker.OutputUnwritten()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !reflect.DeepEqual(got, want) {
		rounds.t.Fatalf("%s: unwritten = %+v\nwant %+v", when, got, want)
	}
}

const (
	standardEvent   = contract.WireFormatStandardRawEvent
	compatibleEvent = contract.WireFormatPythonCompatible
	brokersGone     = "client has run out of available brokers"
)

// A round whose write fails is done again: its events are waiting, the same
// ones however often it is tried, and gone once a try writes them.
func TestEventsOfARoundStillTriedAreHeldOnceAndGoWhenWritten(t *testing.T) {
	rounds, first := newUnwrittenRounds(t), now
	for try := 0; try < 3; try++ {
		rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
		rounds.write("qg-1", 60, "42", standardEvent, 2, "ack_unknown", brokersGone)
		rounds.end("qg-1", 60)
		rounds.want(fmt.Sprintf("after try %d", try+1), OutputUnwrittenFacts{Cause: "ack_unknown", Objects: 1, Held: 7, Since: first,
			LastAt: rounds.at.at, Text: brokersGone, Format: standardEvent, StrategiesTotal: 2,
			Strategies: []StrategyRef{{StrategyID: "41", BusinessID: "2"}, {StrategyID: "42", BusinessID: "2"}}})
		rounds.at.at = rounds.at.at.Add(time.Minute)
	}
	rounds.write("qg-1", 60, "41", standardEvent, 5, "", "")
	rounds.write("qg-1", 60, "42", standardEvent, 2, "", "")
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	rounds.want("written")
	if lost := rounds.tracker.OutputLost(); lost["ack_unknown"] != 0 {
		t.Fatalf("lost = %v, want none: all of them were written", lost)
	}
}

// The events of a round that is over are lost, by whichever way it ended: given
// up on its own or in a range, or completed by the name of the refusal. The
// failure keeps its start over the rounds after, and ends with one written.
func TestEventsOfARoundThatIsOverAreLost(t *testing.T) {
	over := map[string]func(rounds *unwrittenRounds, slot int64){
		"given up": func(rounds *unwrittenRounds, slot int64) {
			rounds.end("qg-1", slot)
			rounds.complete("qg-1", slot, "GAP_SKIPPED")
			rounds.end("qg-1", slot)
		},
		"given up past its recovery": func(rounds *unwrittenRounds, slot int64) {
			rounds.end("qg-1", slot)
			rounds.complete("qg-1", slot, "SNAPSHOT_UNAVAILABLE")
		},
		"given up in a range": func(rounds *unwrittenRounds, slot int64) {
			rounds.end("qg-1", slot)
			rounds.tracker.Observe(context.Background(), observability.Observation{Component: observability.ComponentScheduler,
				Stage: observability.StageExpiredRangeReturned, ExpiredRange: &observability.ExpiredRangeFacts{Kind: "GAP_SKIPPED",
					Result: "committed", FirstSlot: slot, LastSlot: slot, CommittedSlots: 1},
				Trace: observability.TraceFields{QueryGroupKey: "qg-1", EvaluationTime: slot}})
		},
		"completed by the refusal": func(rounds *unwrittenRounds, slot int64) {
			rounds.complete("qg-1", slot, "FULL_COMPLETED")
			rounds.end("qg-1", slot)
		},
	}
	for name, end := range over {
		t.Run(name, func(t *testing.T) {
			rounds, first := newUnwrittenRounds(t), now
			for round := int64(1); round <= 3; round++ {
				rounds.write("qg-1", 60*round, "41", standardEvent, 5, "broker_too_old", "no headers")
				end(rounds, 60*round)
				rounds.want(fmt.Sprintf("round %d over", round), OutputUnwrittenFacts{Cause: "broker_too_old", Objects: 1, Lost: 5 * round,
					Since: first, LastAt: rounds.at.at, Text: "no headers", Format: standardEvent, StrategiesTotal: 1,
					Strategies: []StrategyRef{{StrategyID: "41", BusinessID: "2"}}})
				rounds.at.at = rounds.at.at.Add(time.Minute)
			}
			rounds.write("qg-1", 240, "41", standardEvent, 1, "", "")
			rounds.complete("qg-1", 240, "FULL_COMPLETED")
			rounds.end("qg-1", 240)
			rounds.want("written")
			if lost := rounds.tracker.OutputLost(); !reflect.DeepEqual(lost, map[string]uint64{"broker_too_old": 15}) {
				t.Fatalf("lost = %v, want the 15 of three rounds, kept after the output is back", lost)
			}
		})
	}
}

// A try that decides again with nothing to write leaves nothing waiting and
// loses nothing.
func TestARoundDecidedAgainWithNothingToWriteLosesNothing(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
	rounds.end("qg-1", 60)
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	if got := rounds.tracker.OutputUnwritten(); len(got) != 1 || got[0].Held != 0 || got[0].Lost != 0 {
		t.Fatalf("unwritten = %+v, want the failure with nothing held or lost", got)
	}
}

// The end of an alert whose series is gone stays in its index until it is taken:
// not written, it waits past its Slot, however the Slot ends, and is lost by
// none of them. The Slot's own events beside it are.
func TestAnEndKeptByItsIndexIsNeverLost(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	for round := int64(1); round <= 3; round++ {
		rounds.write("qg-1", 60*round, "41", standardEvent, 2, "ack_unknown", brokersGone, keptForLater)
		rounds.complete("qg-1", 60*round, "FULL_COMPLETED")
		rounds.end("qg-1", 60*round)
		rounds.counts(fmt.Sprintf("round %d over", round), 2, 0, 0)
	}
	rounds.write("qg-1", 240, "41", standardEvent, 5, "broker_too_old", "no headers")
	rounds.write("qg-1", 240, "41", standardEvent, 2, "broker_too_old", "no headers", keptForLater)
	rounds.complete("qg-1", 240, "FULL_COMPLETED")
	rounds.end("qg-1", 240)
	rounds.counts("a round with events of its own", 2, 5, 5)
	rounds.complete("qg-1", 300, "GAP_SKIPPED")
	rounds.end("qg-1", 300)
	rounds.counts("a round given up", 2, 5, 5)
	rounds.write("qg-1", 360, "41", standardEvent, 2, "", "")
	rounds.complete("qg-1", 360, "FULL_COMPLETED")
	rounds.end("qg-1", 360)
	rounds.want("taken")
}

// A supplement is no round of its object, and its events are alerts all the
// same. Nothing supplements a late series twice: its events are lost with the
// write, and what the object's round waits to write goes on waiting. A missed
// round's are the attempts' of the round it is judged in.
func TestTheEventsOfASupplementAreAccountedFor(t *testing.T) {
	t.Run("a late series'", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		rounds.write("qg-1", 60, "41", standardEvent, 3, "ack_unknown", brokersGone, supplement(observability.OutputRetriedNever))
		rounds.counts("before any round of the object", 0, 3, 3)
		rounds.write("qg-1", 120, "41", standardEvent, 5, "ack_unknown", brokersGone)
		rounds.end("qg-1", 120)
		rounds.write("qg-1", 60, "41", standardEvent, 2, "ack_unknown", brokersGone, supplement(observability.OutputRetriedNever))
		rounds.counts("beside a round waiting", 5, 5, 5)
		rounds.complete("qg-1", 120, "GAP_SKIPPED")
		rounds.counts("the round given up", 0, 10, 10)
	})
	t.Run("a missed round's", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		for try := 1; try <= 3; try++ {
			rounds.write("qg-1", 60, "41", standardEvent, 3, "ack_unknown", brokersGone, supplement(observability.OutputRetriedBySlot))
			rounds.end("qg-1", 180)
			rounds.counts(fmt.Sprintf("after try %d", try), 3, 0, 0)
		}
		rounds.write("qg-1", 60, "41", standardEvent, 3, "", "", supplement(""))
		rounds.complete("qg-1", 180, "FULL_COMPLETED")
		rounds.end("qg-1", 180)
		rounds.want("written with the round")
	})
	// The record of the missed rounds outlives the round they are judged in, and
	// a round given up joins them: each is asked for again in the next one, so
	// its events are lost when the record lets go of it, once, and not before.
	t.Run("a missed round's, past the round it is judged in", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		bySlot := supplement(observability.OutputRetriedBySlot)
		for round := int64(3); round <= 5; round++ {
			for missed := int64(2); missed < round; missed++ {
				rounds.write("qg-1", 60*missed, "41", standardEvent, 1, "ack_unknown", brokersGone, bySlot)
			}
			rounds.write("qg-1", 60*round, "41", standardEvent, 1, "ack_unknown", brokersGone)
			rounds.end("qg-1", 60*round)
			rounds.completeMissing("qg-1", 60*round, "GAP_SKIPPED", 120)
			rounds.end("qg-1", 60*round)
			rounds.counts(fmt.Sprintf("round %d given up", round), round-1, 0, 0)
		}
		// Two of the four are too old by now.
		rounds.completeMissing("qg-1", 360, "GAP_SKIPPED", 240)
		rounds.end("qg-1", 360)
		rounds.counts("the oldest let go of", 2, 2, 2)
		rounds.write("qg-1", 240, "41", standardEvent, 1, "", "", supplement(""))
		rounds.write("qg-1", 300, "41", standardEvent, 1, "", "", supplement(""))
		rounds.write("qg-1", 420, "41", standardEvent, 1, "", "")
		rounds.complete("qg-1", 420, "FULL_COMPLETED")
		rounds.end("qg-1", 420)
		rounds.want("the rest written")
		if lost := rounds.tracker.OutputLost(); !reflect.DeepEqual(lost, map[string]uint64{"ack_unknown": 2}) {
			t.Fatalf("lost = %v, want the 2 let go of", lost)
		}
	})
	t.Run("a missed round's, given up while it waits", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		rounds.write("qg-1", 60, "41", standardEvent, 3, "ack_unknown", brokersGone, supplement(observability.OutputRetriedBySlot))
		rounds.end("qg-1", 180)
		rounds.complete("qg-1", 180, "FULL_COMPLETED")
		rounds.end("qg-1", 180)
		rounds.counts("the round completed without it", 0, 3, 3)
	})
	// Refused for good, they are still decided and refused again by each attempt
	// of the round they are judged in, until something else lets it complete.
	t.Run("a missed round's, waited for and then refused for good", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		rounds.write("qg-1", 60, "41", standardEvent, 3, "ack_unknown", brokersGone, supplement(observability.OutputRetriedBySlot))
		rounds.end("qg-1", 180)
		for try := 2; try <= 4; try++ {
			rounds.write("qg-1", 60, "41", standardEvent, 3, "broker_too_old", "no headers", supplement(observability.OutputRetriedBySlot))
			rounds.end("qg-1", 180)
			rounds.counts(fmt.Sprintf("after try %d", try), 3, 0, 0)
		}
		rounds.write("qg-1", 60, "41", standardEvent, 3, "broker_too_old", "no headers", supplement(observability.OutputRetriedBySlot))
		rounds.complete("qg-1", 180, "FULL_COMPLETED")
		rounds.end("qg-1", 180)
		rounds.counts("counted once", 0, 3, 3)
	})
	// The record lets go of none while the output is away, and the round that is
	// answered once it is back asks for the last ten: the others wait for nothing.
	t.Run("missed rounds', more than are ever asked for again", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		for round := int64(1); round <= 13; round++ {
			rounds.write("qg-1", 60*round, "41", standardEvent, 2, "ack_unknown", brokersGone)
			rounds.write("qg-1", 60*round, "42", standardEvent, 1, "ack_unknown", brokersGone)
			rounds.end("qg-1", 60*round)
			rounds.completeMissing("qg-1", 60*round, "GAP_SKIPPED", 60)
			rounds.end("qg-1", 60*round)
			waits := min(round, 10)
			rounds.counts(fmt.Sprintf("round %d given up", round), 3*waits, 3*(round-waits), uint64(3*(round-waits)))
		}
	})
	// An attempt decided the round and could not write; the next was not answered
	// its data, so the round completes missed and is asked for again.
	for _, written := range []bool{true, false} {
		t.Run(fmt.Sprintf("a round's own, missed at its second attempt, then written %t", written), func(t *testing.T) {
			rounds := newUnwrittenRounds(t)
			rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
			rounds.end("qg-1", 60)
			rounds.completeMissing("qg-1", 60, "COMPLETED_WITH_UNAVAILABLE", 60)
			rounds.end("qg-1", 60)
			rounds.counts("completed missed", 5, 0, 0)
			if written {
				rounds.write("qg-1", 60, "41", standardEvent, 5, "", "", supplement(""))
			}
			rounds.complete("qg-1", 120, "FULL_COMPLETED")
			rounds.end("qg-1", 120)
			if written {
				rounds.want("judged late")
				return
			}
			rounds.counts("let go of", 0, 5, 5)
		})
	}
	t.Run("a late series' of an object that writes nothing", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		rounds.write("qg-1", 60, "41", standardEvent, 3, "ack_unknown", brokersGone, supplement(observability.OutputRetriedNever))
		rounds.complete("qg-1", 120, "FULL_COMPLETED")
		rounds.end("qg-1", 120)
		rounds.at.at = rounds.at.at.Add(time.Minute)
		rounds.write("qg-2", 120, "51", standardEvent, 1, "", "")
		rounds.want("the output is back")
	})
	t.Run("written, for another object", func(t *testing.T) {
		rounds := newUnwrittenRounds(t)
		rounds.write("qg-1", 60, "41", standardEvent, 1, "ack_unknown", brokersGone)
		rounds.complete("qg-1", 60, "FULL_COMPLETED")
		rounds.end("qg-1", 60)
		rounds.complete("qg-1", 120, "FULL_COMPLETED")
		rounds.end("qg-1", 120)
		rounds.at.at = rounds.at.at.Add(time.Minute)
		rounds.write("qg-2", 60, "51", standardEvent, 1, "", "", supplement(""))
		rounds.want("the output is back")
	})
}

// An attempt that ended for something else before it wrote leaves what waited
// waiting; one that wrote but did not complete its Slot does not end the
// failure, since another strategy's events may not have been reached.
func TestAnAttemptEndedForSomethingElseLeavesWhatWaited(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
	rounds.end("qg-1", 60)
	rounds.end("qg-1", 60)
	rounds.counts("ended before a write", 5, 0, 0)
	rounds.write("qg-1", 60, "42", standardEvent, 1, "", "")
	rounds.end("qg-1", 60)
	rounds.counts("ended after one strategy's write", 5, 0, 0)
	rounds.complete("qg-1", 60, "GAP_SKIPPED")
	rounds.counts("given up", 0, 5, 5)
}

// A Slot a newer configuration replaced before it was over leaves no line of its
// own: the next one that is over says its events are nobody's.
func TestTheEventsOfASlotReplacedAreLostWithTheNext(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
	rounds.end("qg-1", 60)
	rounds.write("qg-1", 120, "41", standardEvent, 2, "", "")
	rounds.complete("qg-1", 120, "FULL_COMPLETED")
	rounds.end("qg-1", 120)
	if lost := rounds.tracker.OutputLost(); !reflect.DeepEqual(lost, map[string]uint64{"ack_unknown": 5}) {
		t.Fatalf("lost = %v, want the 5 of the Slot replaced", lost)
	}
}

// An ended alert waits beside its strategy's own alerts, which are written
// first: an attempt that failed at those never came to it.
func TestAnEndNotComeToGoesOnWaiting(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 1, "ack_unknown", brokersGone, keptForLater)
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	rounds.write("qg-1", 120, "41", standardEvent, 5, "ack_unknown", brokersGone)
	rounds.end("qg-1", 120)
	rounds.counts("the round's own failed first", 6, 0, 0)
}

// A strategy deleted, or moved to another object, leaves its failure to nobody:
// it ends once the object went on without it for as long as any is evaluated
// at, and not while it is only not due.
func TestAFailureOfAStrategyThatIsGoneEnds(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 1, "broker_refused", "not authorized", keptForLater)
	rounds.write("qg-1", 60, "41", standardEvent, 1, "broker_refused", "not authorized")
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	for hour := int64(1); hour <= 25; hour++ {
		rounds.at.at = now.Add(time.Duration(hour) * time.Hour)
		rounds.evaluate("qg-1", 60+3600*hour, "51", compatibleEvent)
		rounds.complete("qg-1", 60+3600*hour, "COMPLETED_WITH_TERMINAL")
		rounds.end("qg-1", 60+3600*hour)
		if got := rounds.tracker.OutputUnwritten(); (len(got) == 0) != (hour == 25) {
			t.Fatalf("%d hours on: unwritten = %+v, want it to end past a day", hour, got)
		}
	}
}

// The two formats of an object go to two topics, each with its own failure: one
// written ends its own and not the other's, and each loses by its own cause.
func TestTheFormatsOfAnObjectFailOnTheirOwn(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 3, "broker_too_old", "no headers")
	rounds.write("qg-1", 60, "51", compatibleEvent, 4, "snapshot_store", "dial tcp: refused")
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	causes := func() (causes []string) {
		for _, facts := range rounds.tracker.OutputUnwritten() {
			causes = append(causes, fmt.Sprintf("%s %d objects %d lost %s", facts.Cause, facts.Objects, facts.Lost, facts.Format))
		}
		return causes
	}
	both := []string{"broker_too_old 1 objects 3 lost standard_raw_event", "snapshot_store 1 objects 4 lost python_compatible"}
	if got := causes(); !reflect.DeepEqual(got, both) {
		t.Fatalf("unwritten = %v, want %v", got, both)
	}
	rounds.write("qg-1", 120, "51", compatibleEvent, 1, "", "")
	rounds.complete("qg-1", 120, "FULL_COMPLETED")
	rounds.end("qg-1", 120)
	if got := causes(); !reflect.DeepEqual(got, both[:1]) {
		t.Fatalf("with the compatible events written: %v, want %v", got, both[:1])
	}
	// The strategies published the compatible way from here on write no more
	// standard events, and nobody else's would end the failure.
	rounds.evaluate("qg-1", 180, "41", compatibleEvent)
	rounds.want("its strategy is published another way")
	if lost := rounds.tracker.OutputLost(); !reflect.DeepEqual(lost, map[string]uint64{"broker_too_old": 3, "snapshot_store": 4}) {
		t.Fatalf("lost = %v, want 3 for the brokers and 4 for the store", lost)
	}
}

// A batch written but for an event refused for what is in it was written: the
// output is back.
func TestABatchWrittenButForARefusedEventEndsTheFailure(t *testing.T) {
	for name, test := range map[string]struct {
		refused int64
		ends    bool
	}{"one of ten refused": {refused: 1, ends: true}, "all refused": {refused: 10}} {
		t.Run(name, func(t *testing.T) {
			rounds := newUnwrittenRounds(t)
			rounds.write("qg-1", 60, "41", standardEvent, 5, "ack_unknown", brokersGone)
			rounds.end("qg-1", 60)
			rounds.write("qg-1", 60, "41", standardEvent, 10, "client_rejected", "message too large",
				func(observation *observability.Observation) { observation.OutputUnwritten = test.refused })
			rounds.complete("qg-1", 60, "COMPLETED_WITH_TERMINAL")
			rounds.end("qg-1", 60)
			if got := rounds.tracker.OutputUnwritten(); (len(got) == 0) != test.ends {
				t.Fatalf("unwritten = %+v, want the failure ended: %v", got, test.ends)
			}
		})
	}
}

// An object that went on with nothing to write says nothing of the output:
// the failure stands until events of the same format are written, any
// object's. Another format is another topic, and says nothing either.
func TestAFailureStandsUntilItsFormatIsWrittenAgain(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 1, "broker_refused", "not authorized")
	rounds.complete("qg-1", 60, "FULL_COMPLETED")
	rounds.end("qg-1", 60)
	later := func() { rounds.at.at = rounds.at.at.Add(10 * time.Minute) }
	standing := func(when string, want int) {
		t.Helper()
		if got := StandingUnwritten(rounds.tracker.OutputUnwritten(), rounds.at.at); len(got) != want {
			t.Fatalf("%s: standing = %+v, want %d", when, got, want)
		}
	}
	later()
	rounds.complete("qg-1", 120, "FULL_COMPLETED")
	rounds.end("qg-1", 120)
	standing("the object goes on without events", 1)
	rounds.write("qg-2", 120, "51", compatibleEvent, 1, "", "")
	rounds.end("qg-2", 120)
	standing("another format is written", 1)
	rounds.write("qg-2", 180, "51", standardEvent, 1, "", "")
	rounds.end("qg-2", 180)
	standing("its own format is written", 0)
	// The next failure is dated from itself.
	later()
	rounds.write("qg-1", 240, "41", standardEvent, 1, "broker_refused", "not authorized")
	if got := rounds.tracker.OutputUnwritten(); len(got) != 1 || !got[0].Since.Equal(rounds.at.at) {
		t.Fatalf("unwritten = %+v, want a failure since %s", got, rounds.at.at)
	}
}

// One partition of the topic without its broker: an alert is always written to
// the same one, so its object fails round after round while the others' go
// out, and theirs do not end its failure or date it anew.
func TestAnObjectThatAloneCannotWriteStandsBesideTheOthers(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	for round := int64(1); round <= 6; round++ {
		rounds.write("qg-1", 60*round, "41", standardEvent, 1, "ack_unknown", "leader not available")
		rounds.end("qg-1", 60*round)
		rounds.write("qg-2", 60*round, "51", standardEvent, 1, "", "")
		rounds.complete("qg-2", 60*round, "FULL_COMPLETED")
		rounds.end("qg-2", 60*round)
		rounds.complete("qg-1", 60*round, "GAP_SKIPPED")
		rounds.at.at = rounds.at.at.Add(time.Minute)
	}
	got := StandingUnwritten(rounds.tracker.OutputUnwritten(), rounds.at.at)
	if len(got) != 1 || got[0].Objects != 1 || got[0].Lost != 6 || !got[0].Since.Equal(now) {
		t.Fatalf("standing = %+v, want qg-1 alone, 6 lost since %s", got, now)
	}
}

// Objects one cause stops at different times are one standing, as old as the
// first of them and saying what the latest was told.
func TestACauseIsAsOldAsTheFirstObjectItStopped(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	for minute, queryGroup := range []string{"qg-1", "qg-2", "qg-3"} {
		rounds.at.at = now.Add(time.Duration(minute) * time.Minute)
		rounds.write(queryGroup, 60, "4"+queryGroup[3:], standardEvent, 2, "ack_unknown", "said to "+queryGroup)
		rounds.end(queryGroup, 60)
	}
	rounds.want("three objects, a minute apart", OutputUnwrittenFacts{Cause: "ack_unknown", Objects: 3, Held: 6,
		Since: now, LastAt: now.Add(2 * time.Minute), Text: "said to qg-3", Format: standardEvent,
		Strategies:      []StrategyRef{{StrategyID: "41", BusinessID: "2"}, {StrategyID: "42", BusinessID: "2"}, {StrategyID: "43", BusinessID: "2"}},
		StrategiesTotal: 3})
}

// What is not the output's is not here: an event refused for what is in it,
// which its strategy's row and output_events_rejected_total say; a batch with
// nothing to send; and an object handed to another replica, which writes its
// round's events itself.
func TestWhatIsNotTheOutputsFailureIsNotUnwritten(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.write("qg-1", 60, "41", standardEvent, 1, "client_rejected", "message too large")
	rounds.want("refused for its content")
	rounds.write("qg-1", 60, "41", standardEvent, 0, "sink_not_open", "output sink is not open")
	rounds.want("nothing to send")
	rounds.write("qg-1", 60, "41", standardEvent, 1, "ack_unknown", brokersGone)
	rounds.end("qg-1", 60)
	rounds.tracker.Forget(map[string]struct{}{})
	rounds.want("handed over")
	if lost := rounds.tracker.OutputLost(); len(lost) != 0 {
		t.Fatalf("lost = %v, want none", lost)
	}
}

// Whether a replica needs brokers that carry the standard event is read from
// the strategies it evaluates.
func TestAReplicaPublishesStandardOnceItEvaluatesSuchAStrategy(t *testing.T) {
	rounds := newUnwrittenRounds(t)
	rounds.evaluate("qg-1", 60, "41", compatibleEvent)
	if rounds.tracker.PublishesStandard() {
		t.Fatal("publishes standard events with every strategy published the compatible way")
	}
	rounds.evaluate("qg-1", 60, "42", standardEvent)
	if !rounds.tracker.PublishesStandard() || (*Tracker)(nil).PublishesStandard() {
		t.Fatal("does not say it publishes standard events, or a process without a tracker does")
	}
}

// The replica says it after three minutes, once whatever the causes, with the
// cause, how many wait and how many are lost, of which strategies and since
// when; and the deployment is degraded for it.
func TestEventsUnwrittenForThreeMinutesAreAStanding(t *testing.T) {
	ref := func(ids ...string) (refs []StrategyRef) {
		for _, id := range ids {
			refs = append(refs, StrategyRef{StrategyID: id, BusinessID: "2"})
		}
		return refs
	}
	refused := OutputUnwrittenFacts{Cause: "broker_refused", Objects: 3, Held: 4, Lost: 30, Since: now.Add(-12 * time.Minute), LastAt: now,
		Text: "The client is not authorized to access this topic", Format: standardEvent, Strategies: ref("41", "42"), StrategiesTotal: 7}
	recent := OutputUnwrittenFacts{Cause: "snapshot_store", Objects: 1, Held: 2, Since: now.Add(-179 * time.Second), LastAt: now,
		Text: "dial tcp: refused", Format: compatibleEvent, Strategies: ref("51"), StrategiesTotal: 1}
	older := recent
	older.Since = now.Add(-3 * time.Minute)
	for name, test := range map[string]struct {
		facts []OutputUnwrittenFacts
		says  []string
		not   string
		age   float64
	}{
		"nothing":               {},
		"for under the minutes": {facts: []OutputUnwrittenFacts{recent}},
		"one of the two": {facts: []OutputUnwrittenFacts{refused, recent}, age: 720, not: "snapshot_store",
			says: []string{"broker_refused", "4 events waiting", "30 lost", "since 2", "(12m0s)", "3 query groups", "strategies 41, 42 and 5 more", "not authorized"}},
		"both": {facts: []OutputUnwrittenFacts{refused, older}, age: 720, says: []string{"broker_refused", "snapshot_store", "2 events waiting to be written and 0 lost"}},
	} {
		t.Run(name, func(t *testing.T) {
			snapshots := healthySnapshots()
			snapshots[1].OutputUnwritten = test.facts
			view := Aggregate(Expectation{QueryGroups: 949, Known: true}, snapshots, replicas(), now, freshness)
			var found []Degradation
			for _, degradation := range view.Degradations {
				if degradation.Kind == DegradationOutputUnwritten {
					found = append(found, degradation)
				}
			}
			if len(test.says) == 0 {
				if len(found) != 0 || view.Health != HealthHealthy {
					t.Fatalf("health %s, standing = %+v, want none", view.Health, found)
				}
				return
			}
			if view.Health != HealthDegraded || len(found) != 1 || found[0].Replica != "pod-b" || found[0].AgeSeconds == nil || *found[0].AgeSeconds != test.age {
				t.Fatalf("health %s, standing = %+v, want one of pod-b, %v seconds old", view.Health, found, test.age)
			}
			for _, words := range test.says {
				if !strings.Contains(found[0].Text, words) {
					t.Errorf("text %q does not say %q", found[0].Text, words)
				}
			}
			if test.not != "" && strings.Contains(found[0].Text, test.not) {
				t.Errorf("text %q says %q, not three minutes old", found[0].Text, test.not)
			}
		})
	}
}

// Brokers that cannot carry the standard event are a problem where strategies
// are published so, before one of their alerts is lost; where all are published
// the compatible way they are none, whatever their version.
func TestBrokersTooOldAreAStandingOnlyWhereStrategiesNeedMore(t *testing.T) {
	for name, test := range map[string]struct {
		protocol   string
		revisioned int
		headers    bool
		elsewhere  bool
		want       bool
	}{
		"strategies to publish so":       {protocol: "auto", revisioned: 3, want: true},
		"none of them on these replicas": {protocol: "auto", revisioned: 3, elsewhere: true},
		"none, all compatible":           {protocol: "auto"},
		"published compatible by choice": {protocol: "legacy", revisioned: 3},
		"brokers new enough":             {protocol: "auto", revisioned: 3, headers: true},
	} {
		t.Run(name, func(t *testing.T) {
			snapshots := healthySnapshots()
			for index := range snapshots {
				entry := outputEntry(true, 1, "")
				negotiated, headers := "0.10.2.0", test.headers
				entry.NegotiatedVersion, entry.HeadersSupported = negotiated, &headers
				entry.Checks = []EndpointCheck{{Name: EndpointCheckRecordHeaders, OK: headers,
					Detail: "192.0.2.1:9092 accepts Produce v0..v2; record headers need Produce v3 (0.11.0.0)"}}
				snapshots[index].Dependencies = []Endpoint{entry}
				snapshots[index].OutputProtocol = &OutputProtocolFacts{Configured: test.protocol}
				snapshots[index].PublishesStandard = !test.elsewhere
			}
			snapshots[0].Source = &SourceFacts{Plans: 9, RevisionedPlans: test.revisioned, PlansKnown: true}
			view := Aggregate(Expectation{QueryGroups: 949, Known: true}, snapshots, replicas(), now, freshness)
			var found []Degradation
			for _, degradation := range view.Degradations {
				if degradation.Kind == DegradationOutputBrokerTooOld {
					found = append(found, degradation)
				}
			}
			if !test.want {
				if len(found) != 0 {
					t.Fatalf("standing = %+v, want none", found)
				}
				return
			}
			if len(found) != len(snapshots) || view.Health != HealthDegraded {
				t.Fatalf("health %s, standing = %+v, want one a replica", view.Health, found)
			}
			for _, words := range []string{"3 of 9 strategies", "192.0.2.1:9092", "0.11.0.0"} {
				if !strings.Contains(found[0].Text, words) {
					t.Errorf("text %q does not say %q", found[0].Text, words)
				}
			}
		})
	}
}
