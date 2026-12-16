// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package controlplane

import (
	"context"
	"sort"
	"strconv"
)

// ReasonDepartedMark is the reason of a REMOVED that the writer's departure
// mark ended the removal grace with (BuildRequest.DepartedMarks).
const ReasonDepartedMark = "DEPARTED_MARK"

// StrategyRemoval is one strategy a round's Catalog took out, and what took
// it out: the writer's departure mark, the end of the removal grace, or the
// writer's statement that it holds the last good document.
type StrategyRemoval struct {
	StrategyID string
	Cause      string
}

const (
	// RemovalCauseDepartedMark: the writer marked the strategy disabled or
	// deleted, no earlier than the last listing it left (DEPARTED_MARK).
	RemovalCauseDepartedMark = "departed_mark"
	// RemovalCauseGraceExpired: absent for the whole AbsenceGracePeriod.
	RemovalCauseGraceExpired = "grace_expired"
	// RemovalCauseWriterStatement: absent from a list the writer states it
	// holds the last good document for.
	RemovalCauseWriterStatement = "writer_statement"
)

// StrategyRemovalCauses is the closed set of StrategyRemoval.Cause.
func StrategyRemovalCauses() []string {
	return []string{RemovalCauseDepartedMark, RemovalCauseGraceExpired, RemovalCauseWriterStatement}
}

const (
	// DepartedMarkRemoved: a mark that ends the strategy's grace.
	DepartedMarkRemoved = "removed"
	// DepartedMarkNone: the writer holds no mark for the strategy.
	DepartedMarkNone = "none"
	// DepartedMarkStale: a mark written before the last listing the
	// strategy left - an earlier departure it came back from.
	DepartedMarkStale = "stale"
	// DepartedMarkUnlisted: a mark, but the listing the strategy left is not
	// known (ObjectDisposition.ListedUnder is zero), so nothing tells this
	// departure from an earlier one.
	DepartedMarkUnlisted = "unlisted"
	// DepartedMarkInvalid: a mark that does not decode under the contract.
	DepartedMarkInvalid = "invalid"
	// DepartedMarkReadFailed: the read of the marks failed.
	DepartedMarkReadFailed = "read_failed"
)

// DepartedMarkLookupResults is the closed set of what a lookup of an absent
// strategy's departure mark came to. All but removed leave the strategy to
// its grace.
func DepartedMarkLookupResults() []string {
	return []string{DepartedMarkRemoved, DepartedMarkNone, DepartedMarkStale, DepartedMarkUnlisted,
		DepartedMarkInvalid, DepartedMarkReadFailed}
}

// departedMarkEndsGrace is the rule: a mark that the strategy was disabled
// or deleted, written no earlier than the change signal of the last
// observation that listed it. Not knowing the listing is not knowing which
// departure the mark is about, and the grace runs.
//
// The comparison is the second guard against a mark left over from an
// earlier departure the strategy came back from, not the first. The first
// is the writer's: bk-monitor's cache manager deletes the mark of every
// strategy it lists, in the same transaction as the list, on its
// incremental and full refreshes alike, so a listed strategy holds no mark
// to be left over. The comparison catches what that misses only when the
// change signal moved between the departure and the listing again, and the
// full refresh lists strategies without moving it.
//
// Both moments are written by the writer, possibly by two of its processes
// and so read off two clocks. They are compared across neighbouring
// refresh rounds, a minute or more apart: a skew wider than that reads a
// fresh mark as stale, which is the grace, the side that removes nothing
// early.
func departedMarkEndsGrace(mark DepartedMark, listedUnder int64) bool {
	return listedUnder > 0 && (mark.State == "disabled" || mark.State == "deleted") && mark.DepartedAt.Unix() >= listedUnder
}

// departedMarkResult is what a lookup of one absent strategy came to, by
// departedMarkEndsGrace.
func departedMarkResult(mark DepartedMark, found bool, listedUnder int64) string {
	switch {
	case !found:
		return DepartedMarkNone
	case listedUnder <= 0:
		return DepartedMarkUnlisted
	case departedMarkEndsGrace(mark, listedUnder):
		return DepartedMarkRemoved
	default:
		return DepartedMarkStale
	}
}

// departedMarkDetail is the evidence a DEPARTED_MARK removal carries, in the
// audit and on the line that names the removal.
func departedMarkDetail(mark DepartedMark, listedUnder int64) string {
	return "state=" + mark.State + " departed_at=" + strconv.FormatInt(mark.DepartedAt.Unix(), 10) +
		" listed_under=" + strconv.FormatInt(listedUnder, 10)
}

// indexListedUnder is the listing each strategy under grace left, from the
// published audit's PENDING_REMOVAL dispositions. One without it is left
// out, and the strategy reads as not known.
func indexListedUnder(dispositions []ObjectDisposition) map[string]int64 {
	result := make(map[string]int64)
	for _, disposition := range dispositions {
		if disposition.Scope == "STRATEGY" && disposition.Disposition == DispositionPendingRemoval &&
			disposition.SourceID != "" && disposition.ListedUnder > 0 {
			result[disposition.SourceID] = disposition.ListedUnder
		}
	}
	return result
}

// pendingRemovals is the strategies a Catalog keeps under the grace, with
// the listing each left (zero when not known).
func pendingRemovals(dispositions []ObjectDisposition) map[string]int64 {
	result := map[string]int64{}
	for _, disposition := range dispositions {
		if disposition.Scope == "STRATEGY" && disposition.Disposition == DispositionPendingRemoval && disposition.SourceID != "" {
			result[disposition.SourceID] = disposition.ListedUnder
		}
	}
	return result
}

// absences is the strategies of the last good publication this observation
// does not list, with the listing each left: the one its PENDING_REMOVAL
// carries when it is under the grace already, the reconciler's own memory
// of the observation before (listedUnder) when it is newly absent.
func absences(lastGood *PublishedSnapshot, cycle observedCycle, previous []ObjectDisposition, listedUnder map[string]int64) map[string]int64 {
	result := map[string]int64{}
	if lastGood == nil {
		return result
	}
	observed := make(map[string]struct{}, len(cycle.strategies))
	for _, strategy := range cycle.strategies {
		observed[strategy.SourceID] = struct{}{}
	}
	graced := indexAbsentSince(previous)
	carried := indexListedUnder(previous)
	for _, group := range lastGood.QueryGroups {
		for _, plan := range group.Plans {
			sourceID := plan.Identity.StrategyID
			if _, found := observed[sourceID]; found {
				continue
			}
			if _, under := graced[sourceID]; under {
				result[sourceID] = carried[sourceID]
			} else {
				result[sourceID] = listedUnder[sourceID]
			}
		}
	}
	return result
}

// departedMarkRound is what one round asked of the writer's marks: which
// strategies, what it found, and what each lookup came to.
type departedMarkRound struct {
	asked   map[string]bool
	marks   map[string]DepartedMark
	lookups map[string]int
}

// endsAnyGrace is whether a mark this round read ends the grace of one of
// these strategies, by the listing each left.
func (round *departedMarkRound) endsAnyGrace(listed map[string]int64) bool {
	for sourceID, under := range listed {
		if mark, found := round.marks[sourceID]; found && departedMarkEndsGrace(mark, under) {
			return true
		}
	}
	return false
}

// read asks the source for the marks of the absent strategies not asked
// for yet this round: one call for all of them, none when there are none or
// the source keeps no marks. A failed read leaves them without marks - the
// grace - and is counted, as is a mark that does not decode.
func (round *departedMarkRound) read(ctx context.Context, source StrategySource, listed map[string]int64) {
	marker, ok := source.(DepartedMarkSource)
	if !ok {
		return
	}
	ids := make([]string, 0, len(listed))
	for sourceID := range listed {
		if !round.asked[sourceID] {
			ids = append(ids, sourceID)
		}
	}
	if len(ids) == 0 {
		return
	}
	sort.Strings(ids)
	if round.asked == nil {
		round.asked, round.marks, round.lookups = map[string]bool{}, map[string]DepartedMark{}, map[string]int{}
	}
	for _, sourceID := range ids {
		round.asked[sourceID] = true
	}
	marks, invalid, err := marker.DepartedMarksOf(ctx, ids)
	if err != nil {
		round.lookups[DepartedMarkReadFailed] += len(ids)
		return
	}
	refused := make(map[string]bool, len(invalid))
	for _, sourceID := range invalid {
		refused[sourceID] = true
	}
	for _, sourceID := range ids {
		mark, found := marks[sourceID]
		if refused[sourceID] {
			round.lookups[DepartedMarkInvalid]++
			continue
		}
		round.lookups[departedMarkResult(mark, found, listed[sourceID])]++
		if found {
			round.marks[sourceID] = mark
		}
	}
}

// noteUnlisted remembers, for each strategy the observation before listed
// and this one does not, the change signal of the observation before: the
// listing it left (ObjectDisposition.ListedUnder). A strategy this one lists
// is forgotten, so a later absence is measured from its own listing. Called
// on a round that read the source; the entries stay until a round succeeds,
// when the Catalog it published carries them on its dispositions.
func (reconciler *SourceReconciler) noteUnlisted(previous *sourceRoundMemory, cycle observedCycle) {
	listed := make(map[string]struct{}, len(cycle.ids))
	for _, id := range cycle.ids {
		listed[id] = struct{}{}
		delete(reconciler.listedUnder, id)
	}
	if previous == nil || !previous.signal.Present || previous.signal.WrittenAt.Unix() <= 0 {
		return
	}
	at := previous.signal.WrittenAt.Unix()
	for _, id := range previous.cycle.ids {
		if _, still := listed[id]; still {
			continue
		}
		if _, known := reconciler.listedUnder[id]; known {
			continue
		}
		if reconciler.listedUnder == nil {
			reconciler.listedUnder = map[string]int64{}
		}
		reconciler.listedUnder[id] = at
	}
}
