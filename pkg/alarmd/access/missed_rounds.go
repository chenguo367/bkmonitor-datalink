// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package access

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

// MissedReadPermit waits until at most until for a permit of the process's
// query budget for a read of missed rounds, and returns what gives it back;
// context.DeadlineExceeded when none came by then.
type MissedReadPermit func(ctx context.Context, until time.Time) (func(), error)

// missedRound is one of the rounds a read asks for: its queries as the round
// planned them, and the share of the answer each came back with.
type missedRound struct {
	index    int
	at       execution.EvaluationTime
	contract execution.FrozenExecutionContractRef
	frozen   FrozenPlan
	queries  []PlannedQuery
	shares   map[execution.PhysicalQueryDigest]*missedShare
	// dropped is why the round is no longer read, empty while it is.
	dropped execution.ReaskOutcome
}

// missedQuery is one query of the rounds': the same query at each round's own
// time, asked for once over the ranges of all of them.
type missedQuery struct {
	primary bool
	rounds  []*missedRound
	specs   []PlannedQuery
}

// missedQueryKey is what makes queries of two rounds one: the query, and
// where its range lies from the round.
type missedQueryKey struct {
	revision   execution.QueryRevision
	start, end int64
}

// ReadMissedRounds asks for the rounds of request again, each by the queries
// it planned itself, the same query of several rounds sent once from the
// first one's start to the last one's end and its answer split between them
// (execution.EarlierReads).
//
// Rounds it cannot read together, or not in the time or the room there is,
// are given up from the oldest, each by why. What is read is a read as the
// lookback's kept one is: the round's supplement runs on it.
func (source *Source) ReadMissedRounds(ctx context.Context, request execution.MissedReadRequest) execution.MissedRead {
	read := &missedReading{source: source, request: request, outcomes: make([]execution.ReaskOutcome, len(request.Rounds)), started: source.now()}
	read.run(ctx)
	return read.result()
}

type missedReading struct {
	source   *Source
	request  execution.MissedReadRequest
	outcomes []execution.ReaskOutcome
	started  time.Time
	rounds   []*missedRound

	mu sync.Mutex
	// held is what the rounds' shares and the client's own hold take of the
	// room.
	held uint64

	facts execution.MissedRead
}

func (read *missedReading) run(ctx context.Context) {
	for index, contractRef := range read.request.Rounds {
		round, outcome := read.source.planMissedRound(ctx, contractRef)
		if outcome != "" {
			read.outcomes[index] = outcome
			continue
		}
		round.index = index
		read.rounds = append(read.rounds, round)
	}
	if len(read.rounds) == 0 {
		return
	}
	shape, together := read.shape()
	if !together {
		read.keepNewest(1, execution.ReaskNotCombinable)
	}
	if shape.GroupCap > 0 {
		// A longer range holds the groups of all of it, and what is past the
		// cap is not said: kept under it by what one round has.
		most := (shape.GroupCap - 1) / max(read.request.AnsweredSeries, 1)
		read.keepNewest(int(min(max(most, 1), math.MaxInt32)), execution.ReaskNearGroupCap)
	}
	for len(read.rounds) > 1 && read.crossesSwitchover(ctx) {
		read.keepNewest(len(read.rounds)-1, execution.ReaskSaltSwitchover)
	}
	read.keepNewest(read.fitting(), execution.ReaskNoTime)
	if len(read.rounds) == 0 {
		return
	}
	read.ask(ctx)
}

// planMissedRound is a round as it planned itself when it ran, or why it is
// not one to ask for.
func (source *Source) planMissedRound(ctx context.Context, contractRef execution.FrozenExecutionContractRef) (*missedRound, execution.ReaskOutcome) {
	frozen, err := source.plans.ResolveFrozenPlan(ctx, contractRef)
	if err != nil {
		return nil, execution.ReaskPlanFailed
	}
	frozen.Skips = source.planSkips(ctx, contractRef, frozen, false)
	prepared, err := prepare(contractRef, frozen, source.config.MinReadyDelay, false, source.config.LiveReserve)
	if err != nil {
		return nil, execution.ReaskPlanFailed
	}
	round := &missedRound{at: contractRef.Slot.EvaluationTime, contract: contractRef, frozen: frozen,
		shares: map[execution.PhysicalQueryDigest]*missedShare{}}
	primary, salted := false, false
	for _, query := range prepared.Queries {
		for _, reason := range query.SkipReasons {
			salted = salted || execution.SkippedForSaltSwitchover(reason)
		}
		if len(query.Requirements) == 0 {
			continue
		}
		if query.Spec.PlanFacts.Provider == execution.ProviderRealtime {
			// Read from the period it was pushed in, and there once.
			return nil, execution.ReaskNotTransient
		}
		if execution.ReadsQueryTime(query.Spec.PlanFacts) {
			return nil, execution.ReaskReadsQueryTime
		}
		primary = primary || queryRange(query).Primary
		round.queries = append(round.queries, query)
	}
	switch {
	case primary:
		return round, ""
	case salted:
		return nil, execution.ReaskSaltSwitchover
	}
	return nil, execution.ReaskNotTransient
}

// combined is the rounds' queries, each once, the primary first.
func (read *missedReading) combined() []*missedQuery {
	var queries []*missedQuery
	byKey := map[missedQueryKey]*missedQuery{}
	for _, round := range read.rounds {
		for _, query := range round.queries {
			key := missedQueryKey{revision: query.Spec.PlanFacts.QueryRevision,
				start: query.Spec.ProviderRange.Start - int64(round.at), end: query.Spec.ProviderRange.End - int64(round.at)}
			same := byKey[key]
			if same == nil {
				same = &missedQuery{primary: queryRange(query).Primary}
				byKey[key] = same
				queries = append(queries, same)
			}
			same.rounds, same.specs = append(same.rounds, round), append(same.specs, query)
		}
	}
	slices.SortStableFunc(queries, func(one, other *missedQuery) int {
		switch {
		case one.primary == other.primary:
			return 0
		case one.primary:
			return -1
		}
		return 1
	})
	return queries
}

// shape is how asking for the rounds together changes their queries' answers
// - the lowest cap of them - and false when one of them cannot be.
func (read *missedReading) shape() (execution.EarlierShape, bool) {
	together := execution.EarlierShape{}
	for _, query := range read.combined() {
		shape, may := query.shape()
		if !may {
			return execution.EarlierShape{}, len(read.rounds) == 1
		}
		if shape.GroupCap > 0 && (together.GroupCap == 0 || shape.GroupCap < together.GroupCap) {
			together.GroupCap = shape.GroupCap
		}
	}
	return together, true
}

// shape is the query's (execution.ShapeAskedFromEarlier), false too when a
// round's range starts a part of a step from another's.
func (query *missedQuery) shape() (execution.EarlierShape, bool) {
	last := query.specs[len(query.specs)-1].Spec
	shape, may := execution.ShapeAskedFromEarlier(last.PlanFacts)
	if !may {
		return execution.EarlierShape{}, false
	}
	step := last.PlanFacts.RequestStepMillis()
	for _, earlier := range query.specs[:len(query.specs)-1] {
		if back := (last.ProviderRange.Start - earlier.Spec.ProviderRange.Start) * 1000; step <= 0 || back%step != 0 {
			return execution.EarlierShape{}, false
		}
	}
	return shape, true
}

// keepNewest gives up the oldest rounds past the newest most, for outcome.
func (read *missedReading) keepNewest(most int, outcome execution.ReaskOutcome) {
	for len(read.rounds) > max(most, 0) {
		read.outcomes[read.rounds[0].index] = outcome
		read.rounds = read.rounds[1:]
	}
}

// crossesSwitchover is whether a read from the first round's range to the
// last one's skips a Plan the last round alone does not: a table's salt
// switchover lies between them.
func (read *missedReading) crossesSwitchover(ctx context.Context) bool {
	first, last := read.rounds[0], read.rounds[len(read.rounds)-1]
	whole := last.frozen
	whole.Requirements = append([]execution.DataRequirement(nil), last.frozen.Requirements...)
	for index := range whole.Requirements {
		whole.Requirements[index].ProviderLeadSeconds += int64(last.at - first.at)
	}
	for plan := range read.source.planSkips(ctx, last.contract, whole, false) {
		if _, own := last.frozen.Skips[plan]; !own {
			return true
		}
	}
	return false
}

// taking is how long asking for the newest rounds takes: what the round
// answered just took for its own range, by how much longer theirs is
// together.
func (read *missedReading) taking(rounds int) time.Duration {
	longest := 1.0
	oldest := read.rounds[len(read.rounds)-rounds].at
	for _, query := range read.combined() {
		last := query.specs[len(query.specs)-1].Spec.ProviderRange
		start := last.Start
		for index, spec := range query.specs {
			if query.rounds[index].at >= oldest {
				start = min(start, spec.Spec.ProviderRange.Start)
			}
		}
		if own := last.End - last.Start; own > 0 {
			longest = max(longest, float64(last.End-start)/float64(own))
		}
	}
	return time.Duration(float64(read.request.AnsweredMillis)*longest) * time.Millisecond
}

// limit is when a read of so many rounds is to be back by: each still to be
// judged after it, and no longer than MissedReadMost.
func (read *missedReading) limit(rounds int) time.Time {
	limit := read.request.Until.Add(-time.Duration(rounds) * read.request.RoundTime)
	if most := read.started.Add(execution.MissedReadMost); most.Before(limit) {
		return most
	}
	return limit
}

// fitting is how many of the newest rounds can be asked for and judged in the
// time left.
func (read *missedReading) fitting() int {
	now := read.source.now()
	for rounds := len(read.rounds); rounds > 0; rounds-- {
		if limit := read.limit(rounds); limit.After(now) && !now.Add(read.taking(rounds)).After(limit) {
			return rounds
		}
	}
	return 0
}

// ask sends the rounds' queries and keeps what they are answered with.
func (read *missedReading) ask(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The first permit is waited for until not one round would fit any more;
	// what the wait cost is given up from the oldest.
	release, err := read.permit(ctx, read.limit(1).Add(-read.taking(1)))
	if err != nil {
		read.keepNewest(0, execution.ReaskBusy)
		return
	}
	if read.keepNewest(read.fitting(), execution.ReaskBusy); len(read.rounds) == 0 {
		release()
		return
	}
	limit := read.limit(len(read.rounds))
	var running sync.WaitGroup
	for index, query := range read.combined() {
		if index > 0 {
			if release, err = read.permit(ctx, limit); err != nil {
				if query.primary {
					read.drop(read.rounds, execution.ReaskBusy)
					cancel()
				}
				break
			}
		}
		attempt, sink := read.attempt(query, limit)
		read.facts.Queries++
		running.Add(1)
		// This query's own permit: release is the next one's by the time the
		// query is sent.
		go func(release func()) {
			defer running.Done()
			read.send(ctx, attempt, sink, release)
		}(release)
	}
	running.Wait()
}

func (read *missedReading) permit(ctx context.Context, until time.Time) (func(), error) {
	if read.source.config.MissedReadPermit == nil {
		return func() {}, nil
	}
	asked := read.source.now()
	release, err := read.source.config.MissedReadPermit(ctx, until)
	read.facts.Waited += read.source.now().Sub(asked)
	return release, err
}

// attempt is the query sent for its rounds, and what takes its answer.
func (read *missedReading) attempt(query *missedQuery, limit time.Time) (execution.QueryAttempt, *missedSink) {
	sink := &missedSink{read: read, rounds: query.rounds}
	read.mu.Lock()
	defer read.mu.Unlock()
	for index, round := range query.rounds {
		share := &missedShare{}
		round.shares[query.specs[index].Spec.Digest] = share
		sink.shares = append(sink.shares, share)
	}
	last := query.specs[len(query.specs)-1]
	attempt := execution.QueryAttempt{Spec: last.Spec, Slot: query.rounds[len(query.rounds)-1].contract.Slot,
		Operation: execution.OperationNormal, AttemptNo: read.request.AttemptNo, DeadlineUnixMilli: limit.UnixMilli(),
		BudgetStartUnixMilli: read.started.UnixMilli(), Strategies: queryStrategies(last), Slice: read.request.Slice}
	if len(query.specs) > 1 {
		shape, _ := query.shape()
		attempt.Earlier = &execution.EarlierReads{Shape: shape}
		for _, earlier := range query.specs[:len(query.specs)-1] {
			attempt.Earlier.Reads = append(attempt.Earlier.Reads, earlier.Spec)
		}
	}
	return attempt, sink
}

func (read *missedReading) send(ctx context.Context, attempt execution.QueryAttempt, sink *missedSink, release func()) {
	completion, err := execution.ProviderCompletion{}, attempt.Validate()
	if err != nil {
		release()
	} else {
		completion, err = read.source.executeWithPermit(ctx, attempt, sink, missedPermit{release: release})
	}
	if err == nil && !trustedProviderCompletion(attempt.Spec.Digest, completion) {
		err = errors.New("alarmd access: provider returned an untrusted completion of a missed round")
	}
	read.mu.Lock()
	defer read.mu.Unlock()
	if err == nil {
		sink.shares[len(sink.shares)-1].complete(completion)
	}
	read.facts.Took = max(read.facts.Took, time.Duration(completion.Stats.QueryMillis)*time.Millisecond)
	for index := len(completion.RouteFacts.Attempts) - 1; index >= 0 && read.facts.TraceID == ""; index-- {
		if facts := completion.RouteFacts.Attempts[index].Request; facts != nil {
			read.facts.TraceID = facts.TraceID
		}
	}
	if failure := queryFailureOf(completion, err); failure != "" && read.facts.Failure == "" &&
		!errors.Is(err, errMissedNoRoom) && !errors.Is(err, context.Canceled) {
		read.facts.Failure = failure
	}
}

// missedPermit is a missed read's permit as a query's: no recovery's.
type missedPermit struct{ release func() }

func (missedPermit) RecoveryPermit() *execution.RecoveryPermit { return nil }
func (permit missedPermit) Release()                           { permit.release() }

// drop gives up rounds not given up yet.
func (read *missedReading) drop(rounds []*missedRound, outcome execution.ReaskOutcome) {
	read.mu.Lock()
	defer read.mu.Unlock()
	for _, round := range rounds {
		if round.dropped == "" {
			read.dropLocked(round, outcome)
		}
	}
}

func (read *missedReading) dropLocked(round *missedRound, outcome execution.ReaskOutcome) {
	round.dropped = outcome
	for _, share := range round.shares {
		read.give(share.bytes)
		share.batches, share.bytes = nil, 0
	}
}

func (read *missedReading) give(bytes uint64) {
	if bytes == 0 {
		return
	}
	read.held -= bytes
	if read.request.Room != nil {
		read.request.Room.Give(bytes)
	}
}

// errMissedNoRoom ends a read whose every round was given up for the memory.
var errMissedNoRoom = errors.New("alarmd access: no room for a missed round's answer")

// takeLocked takes bytes of the room, giving up the oldest rounds for them.
func (read *missedReading) takeLocked(bytes uint64) error {
	for read.request.Room != nil && !read.request.Room.Take(bytes) {
		var oldest *missedRound
		for _, round := range read.rounds {
			if round.dropped == "" {
				oldest = round
				break
			}
		}
		if oldest == nil {
			return errMissedNoRoom
		}
		read.dropLocked(oldest, execution.ReaskNoRoom)
	}
	read.held += bytes
	return nil
}

// missedShare is a round's share of one query's answer.
type missedShare struct {
	batches    []execution.ProviderSeriesBatch
	bytes      uint64
	completion execution.ProviderCompletion
	completed  bool
}

func (share *missedShare) complete(completion execution.ProviderCompletion) {
	share.completion, share.completed = completion, true
}

// missedSink takes the answer of a query sent for rounds: the last one's own,
// and each earlier one's share.
type missedSink struct {
	read   *missedReading
	rounds []*missedRound
	shares []*missedShare
}

var (
	_ execution.EarlierSinks          = (*missedSink)(nil)
	_ execution.RetainedBytesReserver = (*missedSink)(nil)
)

func (sink *missedSink) ConsumeProviderSeries(_ context.Context, batch execution.ProviderSeriesBatch) error {
	return sink.keep(len(sink.rounds)-1, batch)
}

func (sink *missedSink) EarlierSink(round int) execution.EarlierSink {
	return missedEarlierSink{sink: sink, round: round}
}

func (sink *missedSink) keep(round int, batch execution.ProviderSeriesBatch) error {
	sink.read.mu.Lock()
	defer sink.read.mu.Unlock()
	if sink.rounds[round].dropped != "" || batch.Dataset == nil {
		return sink.wantedLocked()
	}
	bytes := batch.Dataset.RetainedBytes()
	if err := sink.read.takeLocked(bytes); err != nil {
		return err
	}
	if sink.rounds[round].dropped != "" {
		// Given up to make the room this batch of its own took.
		sink.read.give(bytes)
		return sink.wantedLocked()
	}
	share := sink.shares[round]
	share.batches, share.bytes = append(share.batches, batch), share.bytes+bytes
	return nil
}

// wantedLocked ends the query once none of its rounds is wanted.
func (sink *missedSink) wantedLocked() error {
	for _, round := range sink.rounds {
		if round.dropped == "" {
			return nil
		}
	}
	return errMissedNoRoom
}

func (sink *missedSink) ReserveRetainedBytes(_ context.Context, bytes uint64) error {
	sink.read.mu.Lock()
	defer sink.read.mu.Unlock()
	return sink.read.takeLocked(bytes)
}

func (sink *missedSink) ReleaseRetainedBytes(bytes uint64) {
	sink.read.mu.Lock()
	defer sink.read.mu.Unlock()
	sink.read.give(bytes)
}

type missedEarlierSink struct {
	sink  *missedSink
	round int
}

func (earlier missedEarlierSink) BeginEarlier() {
	read := earlier.sink.read
	read.mu.Lock()
	defer read.mu.Unlock()
	share := earlier.sink.shares[earlier.round]
	read.give(share.bytes)
	*share = missedShare{}
}

func (earlier missedEarlierSink) ConsumeProviderSeries(_ context.Context, batch execution.ProviderSeriesBatch) error {
	return earlier.sink.keep(earlier.round, batch)
}

func (earlier missedEarlierSink) CompleteEarlier(completion execution.ProviderCompletion) {
	earlier.sink.read.mu.Lock()
	defer earlier.sink.read.mu.Unlock()
	earlier.sink.shares[earlier.round].complete(completion)
}

// result is what became of each round. One is read when its primary was
// answered whole; another input of its that was not is unavailable to it, as
// it is to a round whose own read of it failed.
func (read *missedReading) result() execution.MissedRead {
	read.mu.Lock()
	defer read.mu.Unlock()
	facts := read.facts
	facts.Rounds = make([]execution.MissedRoundRead, len(read.outcomes))
	for index, outcome := range read.outcomes {
		facts.Rounds[index].Outcome = outcome
	}
	for _, round := range read.rounds {
		outcome, without := round.dropped, false
		for _, query := range round.queries {
			share := round.shares[query.Spec.Digest]
			switch {
			case outcome != "":
			case share != nil && share.completed && share.completion.Completeness == execution.CompletenessFull:
			case !queryRange(query).Primary:
				read.unansweredLocked(round, query.Spec.Digest)
				without = true
			case share == nil || !share.completed || share.completion.Completeness == execution.CompletenessUnavailable:
				outcome = execution.ReaskAskFailed
			default:
				outcome = execution.ReaskPartial
			}
		}
		if outcome != "" {
			if round.dropped == "" {
				read.dropLocked(round, outcome)
			}
			facts.Rounds[round.index].Outcome = outcome
			continue
		}
		facts.Rounds[round.index] = execution.MissedRoundRead{Read: &missedRead{reading: read, round: round}, WithoutInput: without, Release: func() {
			read.mu.Lock()
			defer read.mu.Unlock()
			read.dropLocked(round, execution.ReaskReasked)
		}}
	}
	return facts
}

// unansweredLocked makes a query of the round's one that was not answered:
// nothing of it is kept, and it completes so.
func (read *missedReading) unansweredLocked(round *missedRound, digest execution.PhysicalQueryDigest) {
	completion := execution.ProviderCompletion{Ref: execution.ProviderResultRef(fmt.Sprintf("%s:missed:%d", digest, read.request.AttemptNo)),
		PhysicalQuery: digest, Completeness: execution.CompletenessUnavailable, DataState: execution.DataStateUnknown}
	if share := round.shares[digest]; share != nil {
		read.give(share.bytes)
		if share.completed && share.completion.Completeness == execution.CompletenessUnavailable {
			// Why: its attempts.
			completion.RouteFacts = share.completion.RouteFacts
		}
	}
	round.shares[digest] = &missedShare{completion: completion, completed: true}
}

// missedRead is a missed round's kept read (execution.KeptRead).
type missedRead struct {
	reading *missedReading
	round   *missedRound
}

func (read *missedRead) Keeps(digest execution.PhysicalQueryDigest) bool {
	return read.round.shares[digest] != nil
}

// Replay delivers a query's kept series. The room a series takes is given
// back as it is handed on, for the supplement takes its own.
func (read *missedRead) Replay(ctx context.Context, spec execution.PhysicalQuerySpec, sink execution.ProviderSeriesSink) (execution.ProviderCompletion, error) {
	share := read.round.shares[spec.Digest]
	if share == nil {
		return execution.ProviderCompletion{}, fmt.Errorf("alarmd access: a missed round's read does not hold query %s", spec.Digest)
	}
	for len(share.batches) > 0 {
		batch := share.batches[0]
		share.batches[0] = execution.ProviderSeriesBatch{}
		share.batches = share.batches[1:]
		bytes := min(batch.Dataset.RetainedBytes(), share.bytes)
		share.bytes -= bytes
		read.reading.mu.Lock()
		read.reading.give(bytes)
		read.reading.mu.Unlock()
		if err := sink.ConsumeProviderSeries(ctx, batch); err != nil {
			return execution.ProviderCompletion{}, err
		}
	}
	return share.completion, nil
}
