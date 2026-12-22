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
	"fmt"
	"maps"
	"strings"
	"time"
)

// RealtimeStandingReports is how many reports in a row a worker's realtime
// input stays behind, or a group of it refused, before it is a standing of
// the replica (016 B8 section 5): one report is a moment, three are a state.
const RealtimeStandingReports = 3

// RealtimeRefusedListed is how many of the groups refused that long a report
// names; the count says how many there are.
const RealtimeRefusedListed = 10

// RealtimeWorkerFacts is a worker's realtime input as it published (016 B8
// section 5): its holdings - held, not settled yet by the step each is tried
// again at, reading no realtime input, refused by detail - and its shared
// readers' lag, the partitions furthest behind and how many partitions the
// client closed by itself since the process started. LaggingReports is how
// many reports in a row the lag has been past the clock's limit a period
// closes by (realtimeperiod.ClockLag), and RefusedStanding the groups
// refused that many reports in a row or more, at most RealtimeRefusedListed
// of RefusedStandingCount.
type RealtimeWorkerFacts struct {
	Held                 int                    `json:"held"`
	Starting             int                    `json:"starting,omitempty"`
	Waiting              map[string]int         `json:"waiting,omitempty"`
	NotRealtime          int                    `json:"not_realtime,omitempty"`
	Refused              map[string]int         `json:"refused,omitempty"`
	LagMessages          int64                  `json:"lag_messages"`
	LagSeconds           float64                `json:"lag_seconds"`
	ClockLagSeconds      float64                `json:"clock_lag_seconds"`
	Lagging              []RealtimePartitionLag `json:"lagging,omitempty"`
	PartitionsClosed     uint64                 `json:"partitions_closed,omitempty"`
	LaggingReports       int                    `json:"lagging_reports,omitempty"`
	RefusedStanding      []RealtimeRefusedGroup `json:"refused_standing,omitempty"`
	RefusedStandingCount int                    `json:"refused_standing_count,omitempty"`
	// Stalls is, by topic, where the stream fell short of its groups' periods (016 B13 section 8): the groups stalled
	// now and since when, and the periods of the last RealtimeStallWindow judged on the aggregation link or not judged,
	// at most RealtimeStallsListed topics of StallsCount, the stalled ones first.
	Stalls      []RealtimeTopicStall `json:"stalls,omitempty"`
	StallsCount int                  `json:"stalls_count,omitempty"`
	// IdentityMismatches is the tables whose series the stream and the aggregation link name differently, confirmed
	// (016 B14): at most RealtimeIdentityMismatchesListed of IdentityMismatchesCount.
	IdentityMismatches      []RealtimeIdentityMismatch `json:"identity_mismatches,omitempty"`
	IdentityMismatchesCount int                        `json:"identity_mismatches_count,omitempty"`
	// ScopeRejected is the groups held whose space filter turned points away since this process held them (016
	// B15), the most first: at most RealtimeScopeRejectedListed of ScopeRejectedCount. A group whose points carried
	// the labels of no group of the filter whole is listed before every other, by how many.
	ScopeRejected      []RealtimeScopeRejected `json:"scope_rejected,omitempty"`
	ScopeRejectedCount int                     `json:"scope_rejected_count,omitempty"`
}

// RealtimeScopeRejectedListed is how many groups a worker's scope rejections name; the count says how many.
const RealtimeScopeRejectedListed = 10

// RealtimeScopeRejected is a realtime Query Group whose space filter turned points away: how many, and how many of
// them carried the labels of no group of the filter whole - the stream not carrying what the route filters on.
type RealtimeScopeRejected struct {
	QueryGroup   string `json:"query_group"`
	Points       uint64 `json:"points"`
	LabelMissing uint64 `json:"label_missing,omitempty"`
}

// RealtimeIdentityMismatchesListed is how many tables a worker's identity mismatches name; the count says how many.
const RealtimeIdentityMismatchesListed = 10

// RealtimeIdentityMismatch is a table of a worker's realtime input whose series the stream and the aggregation link
// name differently, confirmed: the side that holds labels the other does not (vm_extra, realtime_extra, or empty for
// both), the labels, and the period it was confirmed on, in Unix seconds.
type RealtimeIdentityMismatch struct {
	TenantID      string   `json:"tenant_id"`
	ResultTableID string   `json:"result_table_id"`
	Side          string   `json:"side,omitempty"`
	Names         []string `json:"names"`
	SinceUnix     int64    `json:"since"`
}

// RealtimeStallWindow is how far back a worker's stall facts count a topic's periods.
const RealtimeStallWindow = 10 * time.Minute

// RealtimeStallsListed is how many topics a worker's stall facts name; the count says how many there are.
const RealtimeStallsListed = 10

// RealtimeTopicStall is one topic of a worker's realtime input whose stream fell short of a period of a group in the
// last RealtimeStallWindow: StalledGroups of its groups stalled now, since SinceUnix - the first stalled period of the
// one stalled longest, in Unix seconds - and of its periods in the window, JudgedOnVM judged on the aggregation link
// and Unjudged read PARTIAL for the link not answering.
type RealtimeTopicStall struct {
	Topic         string `json:"topic"`
	StalledGroups int    `json:"stalled_groups,omitempty"`
	SinceUnix     int64  `json:"since,omitempty"`
	JudgedOnVM    int    `json:"judged_on_vm"`
	Unjudged      int    `json:"unjudged,omitempty"`
}

// RealtimePartitionLag is how far one partition of a shared reader is behind.
type RealtimePartitionLag struct {
	Topic     string  `json:"topic"`
	Partition int32   `json:"partition"`
	Messages  int64   `json:"messages"`
	Seconds   float64 `json:"seconds"`
}

// RealtimeRefusedGroup is a group refused, by the detail its Slots are read by.
type RealtimeRefusedGroup struct {
	QueryGroup string `json:"query_group"`
	Detail     string `json:"detail"`
	Reports    int    `json:"reports"`
}

// CopyRealtimeWorkerFacts copies facts, so a later read cannot alias the
// snapshot's.
func CopyRealtimeWorkerFacts(facts *RealtimeWorkerFacts) *RealtimeWorkerFacts {
	if facts == nil {
		return nil
	}
	copied := *facts
	copied.Waiting = maps.Clone(facts.Waiting)
	copied.Refused = maps.Clone(facts.Refused)
	copied.Lagging = append([]RealtimePartitionLag(nil), facts.Lagging...)
	copied.RefusedStanding = append([]RealtimeRefusedGroup(nil), facts.RefusedStanding...)
	copied.Stalls = append([]RealtimeTopicStall(nil), facts.Stalls...)
	copied.IdentityMismatches = append([]RealtimeIdentityMismatch(nil), facts.IdentityMismatches...)
	return &copied
}

// realtimeDegradations are the standings a replica's realtime input is: its
// readers behind past the clock's limit RealtimeStandingReports reports in a
// row, every period of theirs closing by the clock and read PARTIAL; a group
// refused that long, its Slots read unavailable by their detail.
func realtimeDegradations(replica string, facts *RealtimeWorkerFacts) []Degradation {
	if facts == nil {
		return nil
	}
	var out []Degradation
	if facts.LaggingReports >= RealtimeStandingReports {
		text := fmt.Sprintf("behind %.0f s and %d messages, past the %.0f s a period closes by the clock after, %d reports in a row",
			facts.LagSeconds, facts.LagMessages, facts.ClockLagSeconds, facts.LaggingReports)
		for index, partition := range facts.Lagging {
			if index == 0 {
				text += "; furthest behind:"
			}
			text += fmt.Sprintf(" %s/%d (%.0f s, %d messages)", partition.Topic, partition.Partition, partition.Seconds, partition.Messages)
		}
		out = append(out, Degradation{Kind: DegradationRealtimeLagging, Replica: replica, Text: text})
	}
	if facts.RefusedStandingCount > 0 {
		named := make([]string, 0, len(facts.RefusedStanding))
		for _, group := range facts.RefusedStanding {
			named = append(named, fmt.Sprintf("%s (%s, %d reports)", group.QueryGroup, group.Detail, group.Reports))
		}
		text := fmt.Sprintf("%d groups refused %d reports in a row or more: %s", facts.RefusedStandingCount,
			RealtimeStandingReports, strings.Join(named, ", "))
		if more := facts.RefusedStandingCount - len(facts.RefusedStanding); more > 0 {
			text += fmt.Sprintf(" and %d more", more)
		}
		out = append(out, Degradation{Kind: DegradationRealtimeHoldRefused, Replica: replica, Text: text})
	}
	var stalled []string
	for _, topic := range facts.Stalls {
		if topic.StalledGroups == 0 {
			continue
		}
		stalled = append(stalled, fmt.Sprintf("%s: %d groups since %s, in the last %.0f min %d periods judged on the aggregation link and %d not judged",
			topic.Topic, topic.StalledGroups, time.Unix(topic.SinceUnix, 0).UTC().Format(time.RFC3339), RealtimeStallWindow.Minutes(),
			topic.JudgedOnVM, topic.Unjudged))
	}
	if len(stalled) > 0 {
		text := "the stream falls short of the periods of " + strings.Join(stalled, "; ")
		if more := facts.StallsCount - len(facts.Stalls); more > 0 {
			text += fmt.Sprintf("; and %d more topics", more)
		}
		out = append(out, Degradation{Kind: DegradationRealtimeStalled, Replica: replica, Text: text})
	}
	if facts.IdentityMismatchesCount > 0 {
		named := make([]string, 0, len(facts.IdentityMismatches))
		for _, table := range facts.IdentityMismatches {
			named = append(named, fmt.Sprintf("%s (%s, %s)", table.ResultTableID, sideWords(table.Side), strings.Join(table.Names, ",")))
		}
		text := "the stream and the aggregation link name the series of " + strings.Join(named, "; ") +
			" differently: the polled and the realtime read would open an alert of one series under two identities"
		if more := facts.IdentityMismatchesCount - len(facts.IdentityMismatches); more > 0 {
			text += fmt.Sprintf("; and %d more tables", more)
		}
		out = append(out, Degradation{Kind: DegradationRealtimeIdentityMismatch, Replica: replica, Text: text})
	}
	return out
}

// sideWords says which side holds the labels the other does not.
func sideWords(side string) string {
	switch side {
	case "vm_extra":
		return "the aggregation link holds"
	case "realtime_extra":
		return "the stream holds"
	}
	return "each side holds some"
}
