// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package uq

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

const (
	// partsSideBySide is how many parts of a query are read at once at most,
	// as many as a Slot's slices are.
	partsSideBySide = 4
	// partsNoOlderThan is how long before now a query's window may end for it
	// to be read in parts: a storage refuses points of a day ago to a tenth
	// of the series it answers current ones of, and a comparison's history
	// is answered from its settled points.
	partsNoOlderThan = time.Hour
	// partValuesListed is how many values of a dimension a cut is made by, and
	// partValuesWithin how long they are listed for.
	partValuesListed = 10_000
	partValuesWithin = 20 * time.Second
	// partsReadLater is the least a later read of a query read in parts is
	// given: as many parts as there may be, two at once.
	partsReadLater = 2 * time.Minute
	// partsKeptUnread is how long a query's cut is kept with nobody reading it.
	partsKeptUnread = 24 * time.Hour
)

// PartPermit is a permit of one more part read beside a query's first. Yield is
// closed when a query waits for it.
type PartPermit interface {
	Yield() <-chan struct{}
	Release()
}

// PartsRead is one query read in parts: how many it was to be read in and were,
// how many of them again, and the result of each request sent for one.
type PartsRead struct {
	Of, Read, Again int
	Results         []string
	// Most is set on one refused in as many parts as a query is read in.
	Most bool
}

// partsReading is what a client reads queries in parts by.
type partsReading struct {
	permit  func() (PartPermit, bool)
	observe func(PartsRead)

	mu   sync.Mutex
	cuts map[execution.QueryRevision]*partsCut
}

// partListings is the listings of values under way, for the tests to wait for
// (AwaitPartValuesForTest).
var partListings sync.WaitGroup

// partsCut is the parts one query is read in from its next read on. It is
// learnt from what the formal read of the query's own points is refused, and
// kept in memory alone: another process learns it by one refused read.
type partsCut struct {
	of    execution.HighestInParts
	parts []queryPart
	// most is set once a part refused is cut no smaller. That part is read
	// first then, and no other after it is refused: they would not have the
	// query answered.
	most bool
	// values is the listed values of the dimension cut on, none until they
	// are listed or where they cannot be.
	values []string
	// listing is set while they are.
	listing bool
	used    time.Time
	// last is how the formal read of each Query Group's round last went.
	last map[execution.QueryGroupIdentity]PartsReading
}

// PartsReading is how a Query Group's query is read in parts now, and how its
// last round's was: ReadAt is zero before one, NotRead the part not answered,
// AtMost set where that one was refused and is cut no smaller.
type PartsReading struct {
	Of      int
	ReadAt  time.Time
	Took    time.Duration
	NotRead string
	AtMost  bool
}

// PartsReadings is every Query Group whose query this process reads in parts.
func (client *Client) PartsReadings() map[execution.QueryGroupIdentity]PartsReading {
	readings := map[execution.QueryGroupIdentity]PartsReading{}
	if client == nil || client.parts == nil {
		return readings
	}
	client.parts.mu.Lock()
	defer client.parts.mu.Unlock()
	for _, cut := range client.parts.cuts {
		for queryGroup, reading := range cut.last {
			reading.Of = len(cut.parts)
			readings[queryGroup] = reading
		}
	}
	return readings
}

// note keeps how attempt's read in parts went.
func (reading *partsReading) note(attempt queryIdentity, fact execution.QueryPartsFact, now time.Time, took time.Duration) {
	if !attempt.Primary {
		return
	}
	reading.mu.Lock()
	defer reading.mu.Unlock()
	if cut := reading.cuts[attempt.Spec.PlanFacts.QueryRevision]; cut != nil {
		cut.last[attempt.QueryGroup] = PartsReading{ReadAt: now, Took: took, NotRead: fact.Failed, AtMost: fact.Most}
	}
}

// WithParts has a query a storage refuses for its samples read in parts from
// the next time on, where its answer can be made of them (HighestInPartsOf).
// permit is one more query permit when one is free and nobody waits for it,
// nil for never; observe hears each query read in parts.
func (client *Client) WithParts(permit func() (PartPermit, bool), observe func(PartsRead)) *Client {
	if client != nil {
		client.parts = &partsReading{permit: permit, observe: observe, cuts: map[execution.QueryRevision]*partsCut{}}
	}
	return client
}

// InParts is how many parts the query of facts is read in now, zero for one
// read whole.
func (client *Client) InParts(facts execution.QueryPlanFacts) int {
	if client == nil || client.parts == nil {
		return 0
	}
	client.parts.mu.Lock()
	defer client.parts.mu.Unlock()
	if cut := client.parts.cuts[facts.QueryRevision]; cut != nil {
		return len(cut.parts)
	}
	return 0
}

// LeastForLater is the least time a later read of facts' query needs, zero for
// one read whole. A round's own read has its deadline, a later one what its
// reader gives it.
func (client *Client) LeastForLater(facts execution.QueryPlanFacts) time.Duration {
	if client.InParts(facts) == 0 {
		return 0
	}
	return partsReadLater
}

// partsOfWindow is whether attempt's window is one a query is read in parts for
// (partsNoOlderThan).
func (client *Client) partsOfWindow(attempt queryIdentity) bool {
	return client.now().Unix()-attempt.Spec.LogicalWindow.End <= int64(partsNoOlderThan/time.Second)
}

// cutOf is what attempt is read in parts by; false reads it whole.
func (client *Client) cutOf(attempt queryIdentity) (partsCut, bool) {
	if client.parts == nil || !attempt.Slice.IsZero() || !client.partsOfWindow(attempt) {
		return partsCut{}, false
	}
	client.parts.mu.Lock()
	defer client.parts.mu.Unlock()
	cut := client.parts.cuts[attempt.Spec.PlanFacts.QueryRevision]
	if cut == nil {
		return partsCut{}, false
	}
	cut.used = client.now()
	return partsCut{of: cut.of, parts: slices.Clone(cut.parts), most: cut.most}, true
}

// refusedForSamples is whether completion is of a read a storage refused for
// the samples it takes.
func refusedForSamples(completion execution.ProviderCompletion) bool {
	return completion.Completeness == execution.CompletenessUnavailable && slices.ContainsFunc(completion.RouteFacts.Attempts, func(attempt execution.RouteAttemptFact) bool {
		return attempt.Rejection != nil && attempt.Rejection.Class == execution.RejectionClassVMSampleLimit
	})
}

// learn has the query of attempt, refused whole, read in parts from now on, and
// says whether it will be. The parts are by digit until the values are listed.
func (client *Client) learn(attempt queryIdentity) bool {
	facts := attempt.Spec.PlanFacts
	if client.parts == nil || !attempt.Primary || !attempt.Slice.IsZero() || !client.partsOfWindow(attempt) || carriesAPMApp(attempt.Spec) {
		return false
	}
	of, can := execution.HighestInPartsOf(facts)
	if !can {
		return false
	}
	reading, now := client.parts, client.now()
	reading.mu.Lock()
	defer reading.mu.Unlock()
	for revision, cut := range reading.cuts {
		if now.Sub(cut.used) > partsKeptUnread {
			delete(reading.cuts, revision)
		}
	}
	if cut := reading.cuts[facts.QueryRevision]; cut != nil {
		if _, known := cut.last[attempt.QueryGroup]; !known {
			cut.last[attempt.QueryGroup] = PartsReading{}
		}
		return true
	}
	cut := &partsCut{of: of, parts: queryPart{dimension: of.Dimensions[0]}.cut(nil, partsMost), used: now,
		last: map[execution.QueryGroupIdentity]PartsReading{attempt.QueryGroup: {}}}
	reading.cuts[facts.QueryRevision] = cut
	client.listValues(attempt.Spec, cut)
	return true
}

// listValues lists the values cut is made by, beside the rounds, and has the
// query cut by them once they are there: whatever it was cut into without them
// was a guess. The reading's lock is held.
func (client *Client) listValues(spec execution.PhysicalQuerySpec, cut *partsCut) {
	if cut.values != nil || cut.listing {
		return
	}
	cut.listing = true
	reading := client.parts
	partListings.Add(1)
	go func() {
		defer partListings.Done()
		ctx, cancel := context.WithTimeout(context.Background(), partValuesWithin)
		defer cancel()
		values, err := client.DimensionValues(ctx, spec, cut.of.Dimensions, partValuesListed, 0)
		dimension := partDimension(cut.of.Dimensions, values)
		reading.mu.Lock()
		defer reading.mu.Unlock()
		cut.listing = false
		if err == nil && len(values[dimension]) > 0 {
			cut.values, cut.parts, cut.most = values[dimension], queryPart{dimension: dimension}.cut(values[dimension], partsMost), false
		}
	}()
}

// cutAgain has refused, the parts a round was refused by themselves, read in
// parts of their own from now on, and says whether any will be: a query is read
// in partsMost at most, and they share alike what is left of that, the first of
// them where there are not two for each. Where the values could not be listed
// they are asked for once more.
func (client *Client) cutAgain(attempt queryIdentity, refused []queryPart) bool {
	if !attempt.Primary {
		return false
	}
	client.parts.mu.Lock()
	defer client.parts.mu.Unlock()
	cut := client.parts.cuts[attempt.Spec.PlanFacts.QueryRevision]
	if cut == nil {
		return false
	}
	listing := cut.listing
	client.listValues(attempt.Spec, cut)
	refused = slices.DeleteFunc(slices.Clone(refused), func(part queryPart) bool { return !slices.ContainsFunc(cut.parts, part.same) })
	if len(refused) == 0 {
		// Cut otherwise since: listed, or by another read of the query.
		return true
	}
	left := partsMost - len(cut.parts)
	refused = refused[:min(len(refused), max(1, left/2))]
	var parts []queryPart
	for _, part := range cut.parts {
		if slices.ContainsFunc(refused, part.same) {
			parts = append(parts, part.cut(cut.values, 1+left/len(refused))...)
		} else {
			parts = append(parts, part)
		}
	}
	if len(parts) == len(cut.parts) {
		cut.most = true
		cut.parts = slices.Insert(slices.DeleteFunc(cut.parts, refused[0].same), 0, refused[0])
		return listing
	}
	cut.parts, cut.most = parts, false
	return true
}

func (part queryPart) same(other queryPart) bool {
	return part.dimension == other.dimension && slices.Equal(part.ends, other.ends) && slices.EqualFunc(part.but, other.but, slices.Equal)
}

var errPartsUnread = errors.New("alarmd access uq: a query's parts were not all read")

// String names part as an operator may look for it: channel ends in [3], or
// has none of the others' ends.
func (part queryPart) String() string {
	slice := part.slice()
	said := part.dimension
	for index, condition := range slice.Conditions {
		if index > 0 {
			said += " and"
		}
		if condition.Negated {
			said += " not"
		}
		said += " " + condition.Pattern
	}
	return said
}

// discardedSeries is the sink of a part's request, whose series are gathered
// (partRequest) and not handed on.
type discardedSeries struct{}

func (discardedSeries) ConsumeProviderSeries(context.Context, execution.ProviderSeriesBatch) error {
	return errPartsUnread
}

// partRequest is a query's request for one of its parts: the ranked series
// alone, before the metric merge, gathered as the storage answers them rather
// than handed on.
type partRequest struct {
	slice   execution.InputSlice
	merge   string
	queries []execution.QueryClause
	started time.Time
	hold    func(context.Context, uint64) error

	series     []partSeries
	held       uint64
	status     *responseStatus
	partial    *bool
	tables     []string
	receivedAt int64
}

func (part *partRequest) take(ctx context.Context, series responseSeries, encodedBytes uint64) error {
	read, err := readPartSeries(series, encodedBytes, part.queries)
	if err != nil {
		return err
	}
	if err := part.hold(ctx, encodedBytes); err != nil {
		return err
	}
	part.held += encodedBytes
	part.series = append(part.series, read)
	return nil
}

// partsRun is one read of a query in parts.
type partsRun struct {
	client  *Client
	caller  context.Context
	attempt queryIdentity
	cut     partsCut
	merge   *highestMerge
	hold    func(context.Context, uint64) error
	release func(uint64)
	started time.Time
	stop    context.CancelFunc

	mu      sync.Mutex
	next    int
	reading int
	slowest time.Duration
	answers []*partRequest
	stats   execution.ProviderStats
	fact    execution.QueryPartsFact
	results []string
	// failed is the part the query is not answered for, the first one, and
	// ended set once none is read after it. refused are the parts refused for
	// their samples, which end no other's read: all there are, are cut for the
	// next round.
	failed  *partFailure
	ended   bool
	refused []queryPart
	held    uint64
	running sync.WaitGroup
}

// partFailure is what became of the part a query was not answered for.
type partFailure struct {
	part       queryPart
	completion execution.ProviderCompletion
	err        error
}

// executeInParts reads attempt a part at a time, some side by side, and hands
// on the one answer they make. A part that is not answered leaves the query
// without one: the highest of the others are not the highest of all. One not
// answered for a reason of the moment is read once more, while there is time.
// Those after one refused for its samples are read all the same, to know which
// of them are refused too, as long as it can be cut.
func (client *Client) executeInParts(callerCtx, ctx context.Context, attempt queryIdentity, cut partsCut, sink execution.ProviderSeriesSink) (execution.ProviderCompletion, error) {
	partsCtx, stop := context.WithCancel(ctx)
	defer stop()
	run := &partsRun{client: client, caller: callerCtx, attempt: attempt, cut: cut, started: client.now(), stop: stop,
		merge: newHighestMerge(cut.of, attempt.Spec.PlanFacts.QueryList), fact: execution.QueryPartsFact{Of: len(cut.parts)}}
	run.hold, run.release = func(context.Context, uint64) error { return nil }, func(uint64) {}
	if reserver, reserves := sink.(execution.RetainedBytesReserver); reserves {
		run.hold, run.release = reserver.ReserveRetainedBytes, reserver.ReleaseRetainedBytes
	}
	run.reading = 1
	run.lane(partsCtx, nil)
	run.running.Wait()
	defer func() { run.release(run.held) }()
	completion, err := run.answer(ctx, sink)
	client.parts.note(attempt, run.fact, client.now(), client.now().Sub(run.started))
	if client.parts.observe != nil {
		client.parts.observe(PartsRead{Of: run.fact.Of, Read: run.fact.Read, Again: run.fact.Again, Results: run.results, Most: run.fact.Most})
	}
	return completion, err
}

// lane reads one part after another, until none is left or one is not
// answered, or with a permit of its own until a query waits for it.
func (run *partsRun) lane(ctx context.Context, permit PartPermit) {
	for {
		if permit != nil {
			select {
			case <-permit.Yield():
				run.end()
				return
			default:
			}
		} else {
			run.widen(ctx)
		}
		index, some := run.take()
		if !some {
			run.end()
			return
		}
		run.read(ctx, index)
	}
}

// widen has more parts read beside this one, on the permits free now.
func (run *partsRun) widen(ctx context.Context) {
	for run.client.parts.permit != nil {
		run.mu.Lock()
		more := !run.ended && run.reading < min(partsSideBySide, len(run.cut.parts)-run.next)
		run.mu.Unlock()
		if !more {
			return
		}
		permit, free := run.client.parts.permit()
		if !free {
			return
		}
		run.mu.Lock()
		run.reading++
		run.fact.SideBySide = max(run.fact.SideBySide, run.reading)
		run.mu.Unlock()
		run.running.Add(1)
		go func() {
			defer run.running.Done()
			defer permit.Release()
			run.lane(ctx, permit)
		}()
	}
}

func (run *partsRun) take() (int, bool) {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.ended || run.next == len(run.cut.parts) {
		return 0, false
	}
	run.next++
	return run.next - 1, true
}

func (run *partsRun) end() {
	run.mu.Lock()
	defer run.mu.Unlock()
	run.reading--
}

func (run *partsRun) read(ctx context.Context, index int) {
	part := run.cut.parts[index]
	for again := false; ; again = true {
		started := run.client.now()
		request := &partRequest{slice: part.slice(), merge: run.cut.of.Reference, queries: run.attempt.Spec.PlanFacts.QueryList, started: run.started, hold: run.hold}
		attempt := run.attempt
		attempt.Part = request
		completion, err := run.client.executeRequest(run.caller, ctx, attempt, discardedSeries{}, nil)
		took := run.client.now().Sub(started)
		if err == nil && completion.Completeness != execution.CompletenessUnavailable {
			run.answered(request, completion, took)
			return
		}
		run.release(request.held)
		if run.notAnswered(ctx, part, completion, err, again) {
			return
		}
	}
}

func (run *partsRun) answered(request *partRequest, completion execution.ProviderCompletion, took time.Duration) {
	run.mu.Lock()
	defer run.mu.Unlock()
	run.answers, run.held = append(run.answers, request), run.held+request.held
	run.fact.Read++
	run.results = append(run.results, PartAnswered)
	run.slowest = max(run.slowest, took)
	run.stats.Bytes += completion.Stats.Bytes
	run.stats.DecodeMillis += completion.Stats.DecodeMillis
	run.stats.BodyMillis += completion.Stats.BodyMillis
	run.stats.BodyMicros += completion.Stats.BodyMicros
}

// notAnswered is whether that is what the part comes to, and the query with it;
// false has the part read again. It ends the reads of the other parts, unless
// the part is refused for its samples in a round that can cut it.
func (run *partsRun) notAnswered(ctx context.Context, part queryPart, completion execution.ProviderCompletion, err error, again bool) bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	if run.ended {
		// By the part not answered before it.
		return true
	}
	result, transient := partResult(completion, err)
	run.results = append(run.results, result)
	left := time.Duration(1)
	if deadline, bounded := ctx.Deadline(); bounded {
		left = time.Until(deadline)
	}
	if transient && !again && ctx.Err() == nil && left > run.slowest {
		run.fact.Again++
		return false
	}
	if run.failed == nil {
		run.failed = &partFailure{part: part, completion: completion, err: err}
		run.fact.Failed = part.String()
	}
	if result == PartRefused {
		run.refused = append(run.refused, part)
		if run.attempt.Primary && !run.cut.most {
			return true
		}
	}
	run.ended = true
	run.stop()
	return true
}

// Results of one request for a part.
const (
	PartAnswered  = "answered"
	PartTransient = "transient"
	PartRefused   = "sample_limit"
	PartFailed    = "failed"
)

// PartResults is every one of them.
var PartResults = []string{PartAnswered, PartTransient, PartRefused, PartFailed}

func partResult(completion execution.ProviderCompletion, err error) (result string, transient bool) {
	switch {
	case err != nil:
		transient = execution.TransientFailure(err)
	case refusedForSamples(completion):
		return PartRefused, false
	default:
		transient = slices.ContainsFunc(completion.RouteFacts.Attempts, execution.TransientAttempt)
	}
	if transient {
		return PartTransient, true
	}
	return PartFailed, false
}

// answer is what the query comes to, once no part is being read.
func (run *partsRun) answer(ctx context.Context, sink execution.ProviderSeriesSink) (execution.ProviderCompletion, error) {
	client, attempt := run.client, run.attempt
	if failed := run.failed; failed != nil {
		completion := failed.completion
		if failed.err != nil {
			return completion, fmt.Errorf("part %s: %w", failed.part, failed.err)
		}
		if refusedForSamples(completion) {
			completion.RouteFacts.Attempts[0].AskedOtherwise = client.cutAgain(attempt, run.refused)
			run.fact.Most = attempt.Primary && !completion.RouteFacts.Attempts[0].AskedOtherwise
		}
		completion.RouteFacts.Parts = &run.fact
		completion.Stats.QueryMillis = uint64(client.now().Sub(run.started).Milliseconds())
		return completion, nil
	}
	if run.fact.Read < len(run.cut.parts) {
		// No part failed and one was not read: the read was ended.
		return execution.ProviderCompletion{}, errors.Join(ctx.Err(), run.caller.Err(), errPartsUnread)
	}
	session := client.newSeriesDecoder(attempt, sink, nil)
	session.framed = true
	var status *responseStatus
	var partial *bool
	var tables []string
	for _, part := range run.answers {
		run.merge.add(part.series)
		session.receivedAt = max(session.receivedAt, part.receivedAt)
		if part.status != nil && (status == nil || status.Code == "") {
			status = part.status
		}
		if part.partial != nil && (partial == nil || *part.partial) {
			partial = part.partial
		}
		for _, table := range part.tables {
			if !slices.Contains(tables, table) {
				tables = append(tables, table)
			}
		}
	}
	// What is handed on is charged by the sink as its own.
	run.release(run.held)
	run.held = 0
	var completion execution.ProviderCompletion
	err := run.merge.whole(func(series responseSeries, bytes uint64) error { return session.accept(ctx, series, bytes) })
	if err == nil {
		completion, err = session.finish(ctx, status, partial, tables)
	}
	session.limitCompletion(&completion, &err)
	if errors.Is(err, errPartsInfinite) {
		completion, err = client.unavailableCompletion(attempt, execution.ReasonCode(contract.ReasonQueryUnavailable), execution.ResponseRouteDetail(execution.ResponseFailureInfiniteValue)), nil
	}
	if err != nil {
		return execution.ProviderCompletion{}, err
	}
	completion.RouteFacts.Parts = &run.fact
	completion.Stats.Bytes, completion.Stats.Answered = run.stats.Bytes, true
	completion.Stats.DecodeMillis += run.stats.DecodeMillis
	completion.Stats.BodyMillis, completion.Stats.BodyMicros = run.stats.BodyMillis, run.stats.BodyMicros
	completion.Stats.QueryMillis = uint64(client.now().Sub(run.started).Milliseconds())
	completion.Stats.WaitMillis = completion.Stats.QueryMillis - min(completion.Stats.QueryMillis, completion.Stats.DecodeMillis)
	return completion, nil
}

// beganAt is when what attempt is a request of began: a part's query was
// started before the part was.
func (attempt queryIdentity) beganAt(started time.Time) time.Time {
	if attempt.Part != nil {
		return attempt.Part.started
	}
	return started
}
