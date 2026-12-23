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
	"cmp"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	model "github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// Events this replica decided and cannot write, for a reason that is the
// output's and not the event's: a broker down, an account refused, a topic
// that is not there, a disk full, brokers too old for the standard event.
//
// Each such object already has a row that says its last round's failure. What
// no row says is the deployment's side of it: how many alerts are not going
// out, since when, and how many never will. An event the sink refuses for what
// is in it (client_rejected) is not here: it is its strategy's, on its row and
// counted by output_events_rejected_total, and the others go out.

// OutputUnwrittenStanding is how long events must have gone unwritten before
// the replica says so: a partition changing leader, or a broker restarted, is
// over before.
const OutputUnwrittenStanding = 3 * time.Minute

// outputUnwrittenNamed is how many strategies a cause names.
const outputUnwrittenNamed = 8

// OutputUnwrittenCauses is what an unwritten event's cause can be, the
// metrics' label set: every kind of output failure that is not the event's.
var OutputUnwrittenCauses = slices.DeleteFunc(slices.Clone(observability.OutputFailureKinds),
	func(kind string) bool { return kind == observability.OutputFailureClientRejected })

// OutputUnwrittenFacts is what a replica cannot write for one cause. Held is
// the events still to be tried: they go out if the output is back in time.
// Lost is the events nothing tries again: they never do, and an alert still
// true is decided again by a later round. Since is the first of the failures
// that have not passed; Text what the latest said, and Format the wire format
// it was of.
type OutputUnwrittenFacts struct {
	Cause      string        `json:"cause"`
	Objects    int           `json:"objects"`
	Held       int64         `json:"held"`
	Lost       int64         `json:"lost"`
	Since      time.Time     `json:"since"`
	LastAt     time.Time     `json:"last_at"`
	Text       string        `json:"text,omitempty"`
	Format     string        `json:"format,omitempty"`
	Strategies []StrategyRef `json:"strategies,omitempty"`
	// StrategiesTotal is how many strategies there are of those named.
	StrategiesTotal int `json:"strategies_total"`
}

// unwrittenOutput is one object's failure to write its events of one wire
// format, from the first write that failed until its rounds write them again.
// Each format is written to its own topic, so one says nothing of another.
type unwrittenOutput struct {
	since, failedAt time.Time
	kind, text      string
	// strategies is those the failures were of, and when each last failed or was
	// evaluated; evaluatedAt is when any of the object was.
	strategies  map[StrategyRef]time.Time
	evaluatedAt time.Time
	// waiting is the events to be tried again, by what they are of; lost those
	// nothing tries again.
	waiting map[unwrittenOf]int64
	lost    int64
	// The attempt under way: what its writes left, and whether one failed, one
	// was acknowledged, and how its Slot ended.
	left          map[unwrittenOf]int64
	failed, wrote bool
	ended         slotEnd
	// movedOn says a round since the failure completed with nothing left
	// unwritten. It may have had nothing to write, so alone it does not say the
	// output is back.
	movedOn bool
}

// unwrittenOf is what an event waits with: the round it is of, which is asked
// again until its Slot is over and, a missed round, for as long as the record
// says so - zero for one a record that outlives every round keeps
// (observability.OutputRetriedLater).
type unwrittenOf struct {
	slot     int64
	strategy StrategyRef
}

// slotEnd is how a Slot ended: not yet, given up with what it had to write
// unwritten, or completed.
type slotEnd int

const (
	slotEndNone slotEnd = iota
	slotEndGivenUp
	slotEndCompleted
)

// outputStrategyGone is how long a strategy goes without an evaluation, its
// object's others evaluated, before it is taken for deleted, disabled or edited
// onto another object. One evaluated less often than that says its failure
// again at its next round.
const outputStrategyGone = 24 * time.Hour

// noteOutputFailed records a write that failed as failure says. Called with
// the lock held.
func (tracker *Tracker) noteOutputFailed(state *queryGroupState, failure FailureRef, observation observability.Observation, trace observability.TraceFields, at time.Time) {
	kind := failure.Kind
	if kind == "" {
		kind = observability.OutputFailureUnknown
	}
	format := messageFormat(observation)
	if kind == observability.OutputFailureClientRejected {
		// Refused for what is in it, and the rest of the batch written.
		if observation.OutputUnwritten < messagesOf(observation) {
			tracker.noteOutputWritten(state, observation, trace, at)
		}
		return
	}
	if observation.OutputUnwritten == 0 {
		return
	}
	unwritten := state.unwritten[format]
	if unwritten == nil || tracker.passed(format, unwritten) {
		if state.unwritten == nil {
			state.unwritten = map[string]*unwrittenOutput{}
		}
		unwritten = &unwrittenOutput{since: at, strategies: map[StrategyRef]time.Time{},
			waiting: map[unwrittenOf]int64{}, left: map[unwrittenOf]int64{}}
		state.unwritten[format] = unwritten
	}
	unwritten.movedOn = false
	unwritten.failedAt, unwritten.kind, unwritten.text = at, kind, failure.Text
	of := unwrittenOf{slot: trace.EvaluationTime, strategy: StrategyRef{StrategyID: trace.StrategyID, BusinessID: trace.BusinessID}}
	unwritten.strategies[of.strategy] = at
	switch observation.OutputRetry {
	case observability.OutputRetriedNever:
		unwritten.settle(of, observation.OutputUnwritten)
		tracker.loseUnwritten(unwritten, observation.OutputUnwritten)
		return
	case observability.OutputRetriedLater:
		of.slot = 0
	}
	unwritten.failed = true
	unwritten.left[of] += observation.OutputUnwritten
}

// noteOutputWritten records a write the broker acknowledged; state is nil for an
// object not tracked. Called with the lock held.
func (tracker *Tracker) noteOutputWritten(state *queryGroupState, observation observability.Observation, trace observability.TraceFields, at time.Time) {
	format := writtenFormat(observation)
	if format == "" {
		return
	}
	tracker.outputWrittenAt[format] = at
	if state == nil {
		return
	}
	if unwritten := state.unwritten[format]; unwritten != nil {
		unwritten.wrote = true
		unwritten.settle(unwrittenOf{slot: trace.EvaluationTime,
			strategy: StrategyRef{StrategyID: trace.StrategyID, BusinessID: trace.BusinessID}}, messagesOf(observation))
	}
}

// settle takes events that wait no more out of those waiting.
func (unwritten *unwrittenOutput) settle(of unwrittenOf, events int64) {
	if unwritten.waiting[of] -= events; unwritten.waiting[of] <= 0 {
		delete(unwritten.waiting, of)
	}
}

// noteSupplementOutput follows the one thing of a supplement that is not the
// lookback's to count: whether its events were written. It is no attempt of
// the object's Slot, unless its events are left to one. Called with the lock
// held.
func (tracker *Tracker) noteSupplementOutput(queryGroup string, trace observability.TraceFields, observation observability.Observation) {
	if observation.Stage != observability.StageEventACKed {
		return
	}
	at := tracker.now()
	if observation.Err == nil {
		tracker.noteOutputWritten(tracker.groups[queryGroup], observation, trace, at)
		return
	}
	if state := tracker.trackedGroup(queryGroup, at); state != nil {
		tracker.noteOutputFailed(state, outputFailureRef(observation, trace.EvaluationTime, at), observation, trace, at)
	}
}

// messageFormat is the wire format of the batch's events that are messages:
// one, a batch being one Plan's. Empty when none is.
func messageFormat(observation observability.Observation) string {
	for key, events := range observation.OutputEventKinds {
		if events > 0 && contract.EventHasMessage(key.Format, key.EventKind) {
			return key.Format
		}
	}
	return ""
}

// writtenFormat is the wire format of what an acknowledged batch wrote, empty
// when it wrote nothing.
func writtenFormat(observation observability.Observation) string {
	if write := observation.OutputWrite; write != nil && write.Published == 0 {
		return ""
	}
	return messageFormat(observation)
}

// messagesOf is how many of the batch's events are messages.
func messagesOf(observation observability.Observation) int64 {
	messages := int64(0)
	for key, events := range observation.OutputEventKinds {
		if contract.EventHasMessage(key.Format, key.EventKind) {
			messages += events
		}
	}
	return messages
}

// notePublished takes a strategy evaluated as published in format out of the
// failures of any other: it writes no more of those, and with nobody left who
// does nothing would ever end them. Called with the lock held.
func (state *queryGroupState) notePublished(strategy StrategyRef, format string, at time.Time) {
	for of, unwritten := range state.unwritten {
		unwritten.evaluatedAt = at
		if of != format {
			unwritten.without(strategy)
		} else if _, found := unwritten.strategies[strategy]; found {
			unwritten.strategies[strategy] = at
		}
		if unwritten.nobodys() {
			delete(state.unwritten, of)
		}
	}
}

// without takes out a strategy that writes no more events of the format. Those
// of its rounds still asked again stay; its ends another format writes, or
// another object.
func (unwritten *unwrittenOutput) without(strategy StrategyRef) {
	delete(unwritten.strategies, strategy)
	delete(unwritten.waiting, unwrittenOf{strategy: strategy})
}

// nobodys is whether no strategy is left that could write the format again.
func (unwritten *unwrittenOutput) nobodys() bool {
	return len(unwritten.strategies)+len(unwritten.waiting)+len(unwritten.left) == 0
}

// noteUnwrittenRound follows the attempts and the Slots an object's unwritten
// events are of. What an attempt left waits in place of what it had found
// waiting, and what it did not come to - ended for another failure - goes on
// waiting. A Slot over loses the events of every round not asked again, but
// those of its own it completed without: decided again, there were none -
// unless it is itself among the missed, its data not read this time. An
// attempt that completed its Slot, wrote and left nothing ends the failure.
// Called with the lock held.
func (tracker *Tracker) noteUnwrittenRound(state *queryGroupState, observation observability.Observation, slot int64) {
	ended := slotEndNone
	if facts := observation.ExpiredRange; facts != nil && facts.Result == "committed" && facts.CommittedSlots > 0 {
		ended = slotEndGivenUp
	}
	switch observation.ProgressCompletionKind {
	case "":
	case "GAP_SKIPPED", snapshotUnavailableCompletion:
		ended = slotEndGivenUp
	default:
		ended = slotEndCompleted
	}
	for format, unwritten := range state.unwritten {
		if ended != slotEndNone {
			unwritten.ended = ended
			tracker.loseRoundsOver(unwritten, slot, observation.ProgressMissedFrom)
		}
		if observation.Stage != observability.StageSlotCompleted {
			continue
		}
		unwritten.leave()
		if unwritten.ended == slotEndCompleted {
			unwritten.dropGone()
			unwritten.movedOn = !unwritten.failed && len(unwritten.waiting) == 0
			if unwritten.movedOn && unwritten.wrote || unwritten.nobodys() {
				delete(state.unwritten, format)
				continue
			}
		}
		unwritten.failed, unwritten.wrote, unwritten.ended = false, false, slotEndNone
	}
}

// leave has what the attempt left wait in place of what waited.
func (unwritten *unwrittenOutput) leave() {
	maps.Copy(unwritten.waiting, unwritten.left)
	clear(unwritten.left)
}

// loseRoundsOver loses what waits of the rounds nothing asks again once slot is
// over: missedFrom is the first of those the record says are to be, zero for
// none.
func (tracker *Tracker) loseRoundsOver(unwritten *unwrittenOutput, slot, missedFrom int64) {
	missed := missedFrom != 0 && slot >= missedFrom
	for of := range unwritten.waiting {
		if unwritten.ended == slotEndCompleted && (of.slot == slot && !missed || of.slot == 0 && !unwritten.failed) {
			// Decided again: what of it is still to be written is what was left.
			// Or an end that was taken.
			delete(unwritten.waiting, of)
		}
	}
	unwritten.leave()
	missedFrom = unwritten.askedFrom(missedFrom)
	for of, events := range unwritten.waiting {
		if of.slot == 0 || missedFrom != 0 && of.slot >= missedFrom {
			continue
		}
		delete(unwritten.waiting, of)
		tracker.loseUnwritten(unwritten, events)
	}
}

// askedFrom is the first of the missed rounds from missedFrom on that could
// still be asked for: the record keeps them all until a round is answered and
// its events written, which asks for the last ReaskMaxRounds of them at most.
func (unwritten *unwrittenOutput) askedFrom(missedFrom int64) int64 {
	if missedFrom == 0 {
		return 0
	}
	var rounds []int64
	for of := range unwritten.waiting {
		if of.slot >= missedFrom {
			rounds = append(rounds, of.slot)
		}
	}
	slices.Sort(rounds)
	if rounds = slices.Compact(rounds); len(rounds) > model.ReaskMaxRounds {
		return rounds[len(rounds)-model.ReaskMaxRounds]
	}
	return missedFrom
}

// dropGone takes out the strategies that are not the object's any more: it goes
// on without them, and they would hold the failure for good.
func (unwritten *unwrittenOutput) dropGone() {
	for strategy, seen := range unwritten.strategies {
		if unwritten.evaluatedAt.Sub(seen) > outputStrategyGone {
			unwritten.without(strategy)
		}
	}
}

// loseUnwritten counts events as lost: nothing tries them again.
func (tracker *Tracker) loseUnwritten(unwritten *unwrittenOutput, events int64) {
	unwritten.lost += events
	tracker.outputLost[unwritten.kind] += uint64(events)
}

// passed is whether the failure of an object that went on without anything to
// write is over: another object's events of its format were written since.
func (tracker *Tracker) passed(format string, unwritten *unwrittenOutput) bool {
	return unwritten.movedOn && tracker.outputWrittenAt[format].After(unwritten.failedAt)
}

// OutputUnwritten is what this replica cannot write now, by cause; empty when
// everything it decides goes out.
func (tracker *Tracker) OutputUnwritten() []OutputUnwrittenFacts {
	if tracker == nil {
		return nil
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	byCause, strategies := map[string]*OutputUnwrittenFacts{}, map[string]map[StrategyRef]struct{}{}
	for _, state := range tracker.groups {
		counted := map[string]bool{}
		for format, unwritten := range state.unwritten {
			if tracker.passed(format, unwritten) {
				delete(state.unwritten, format)
				continue
			}
			facts := byCause[unwritten.kind]
			if facts == nil {
				facts = &OutputUnwrittenFacts{Cause: unwritten.kind, Since: unwritten.since}
				byCause[unwritten.kind], strategies[unwritten.kind] = facts, map[StrategyRef]struct{}{}
			}
			if !counted[unwritten.kind] {
				counted[unwritten.kind] = true
				facts.Objects++
			}
			// An attempt under way has yet to say all it leaves.
			for of, events := range unwritten.waiting {
				facts.Held += max(events, unwritten.left[of])
			}
			for of, events := range unwritten.left {
				if _, found := unwritten.waiting[of]; !found {
					facts.Held += events
				}
			}
			facts.Lost += unwritten.lost
			if unwritten.since.Before(facts.Since) {
				facts.Since = unwritten.since
			}
			if unwritten.failedAt.After(facts.LastAt) {
				facts.LastAt, facts.Text, facts.Format = unwritten.failedAt, unwritten.text, format
			}
			for strategy := range unwritten.strategies {
				strategies[unwritten.kind][strategy] = struct{}{}
			}
		}
	}
	var out []OutputUnwrittenFacts
	for _, cause := range OutputUnwrittenCauses {
		if facts := byCause[cause]; facts != nil {
			named := slices.SortedFunc(maps.Keys(strategies[cause]), func(left, right StrategyRef) int {
				return cmp.Or(cmp.Compare(left.StrategyID, right.StrategyID), cmp.Compare(left.BusinessID, right.BusinessID))
			})
			facts.StrategiesTotal = len(named)
			facts.Strategies = named[:min(len(named), outputUnwrittenNamed)]
			out = append(out, *facts)
		}
	}
	return out
}

// PublishesStandard is whether this replica has evaluated a strategy whose
// alerts are published as the standard raw event, which Kafka before 0.11
// cannot carry.
func (tracker *Tracker) PublishesStandard() bool {
	return tracker != nil && tracker.publishesStandard.Load()
}

// OutputLost is the events lost to an output that could not be written, by
// cause, since the process started.
func (tracker *Tracker) OutputLost() map[string]uint64 {
	if tracker == nil {
		return nil
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	lost := make(map[string]uint64, len(tracker.outputLost))
	for cause, events := range tracker.outputLost {
		lost[cause] = events
	}
	return lost
}

// StandingUnwritten is the causes that have lasted OutputUnwrittenStanding at
// at.
func StandingUnwritten(facts []OutputUnwrittenFacts, at time.Time) []OutputUnwrittenFacts {
	var standing []OutputUnwrittenFacts
	for _, cause := range facts {
		if at.Sub(cause.Since) >= OutputUnwrittenStanding {
			standing = append(standing, cause)
		}
	}
	return standing
}

// outputUnwrittenDegradations is the standing of a replica that decides events
// and cannot write them: one, whatever the causes, so a count of replicas by
// kind stays one.
func outputUnwrittenDegradations(replica string, facts []OutputUnwrittenFacts, now time.Time) []Degradation {
	standing := StandingUnwritten(facts, now)
	if len(standing) == 0 {
		return nil
	}
	oldest := 0.0
	said := make([]string, 0, len(standing))
	for _, cause := range standing {
		age := now.Sub(cause.Since).Seconds()
		oldest = max(oldest, age)
		named := make([]string, 0, len(cause.Strategies))
		for _, strategy := range cause.Strategies {
			named = append(named, strategy.StrategyID)
		}
		text := fmt.Sprintf("%s (%s): %d events waiting to be written and %d lost since %s (%s), of %d query groups, strategies %s",
			cause.Cause, cause.Format, cause.Held, cause.Lost, cause.Since.UTC().Format(time.RFC3339), ageWords(age), cause.Objects,
			strings.Join(named, ", "))
		if more := cause.StrategiesTotal - len(named); more > 0 {
			text += fmt.Sprintf(" and %d more", more)
		}
		if cause.Text != "" {
			text += ": " + cause.Text
		}
		said = append(said, text)
	}
	return []Degradation{{Kind: DegradationOutputUnwritten, Replica: replica, Stage: "output", Text: strings.Join(said, "; "), AgeSeconds: &oldest}}
}

// brokerTooOldDegradations is a standing for each replica that evaluates
// strategies published as the standard raw event and whose brokers cannot carry
// it: said before the first of their alerts is lost, and until the replica finds
// them upgraded. A deployment that publishes every strategy the compatible way
// needs nothing of its brokers and has none.
func brokerTooOldDegradations(view *View, publishStandard map[string]bool) []Degradation {
	path := OutputPathOf(view)
	if path.Reason != OutputPathProtocolUnsupportedByBroker || path.RevisionedPlans == 0 {
		return nil
	}
	var out []Degradation
	for _, replica := range view.PerReplica {
		output := endpointByRole(replica.Dependencies, EndpointOutputKafka)
		if !publishStandard[replica.Replica] || !brokerCappedHeaders(output) {
			continue
		}
		out = append(out, Degradation{Kind: DegradationOutputBrokerTooOld, Replica: replica.Replica, Stage: "output",
			Text: fmt.Sprintf("the alerts of %d of %d strategies cannot be written: %s", path.RevisionedPlans, path.Plans,
				checkDetail(output, EndpointCheckRecordHeaders))})
	}
	return out
}
