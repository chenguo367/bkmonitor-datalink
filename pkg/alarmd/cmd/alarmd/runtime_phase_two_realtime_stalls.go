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
	"sort"
	"sync"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/realtimeperiod"
)

// realtimeStalls is where a worker's realtime stream falls short of its groups' periods (016 B13 section 8), so a
// stall reads at once: a line as a group's stall begins and one as it ends (realtimeperiod's SourceConfig.ObserveStall),
// and, for each fleet publish, by topic, the groups stalled now and since when and the periods of the last
// fleet.RealtimeStallWindow judged on the aggregation link and not judged. A group is stalled from the first period
// its stream fell short of to the first it did not.
type realtimeStalls struct {
	lines realtimeLines
	now   func() time.Time

	mu     sync.Mutex
	groups map[execution.QueryGroupIdentity]*groupStall
	// recent is the stalled periods heard, oldest first, kept for the window.
	recent []stalledPeriod
}

// groupStall is a group stalled now: its topic, its first stalled period, and how its stalled periods came out.
type groupStall struct {
	topic      string
	since      int64
	judgedOnVM int
	unjudged   int
}

// stalledPeriod is one period a group's stream fell short of.
type stalledPeriod struct {
	topic  string
	start  int64
	judged bool
}

func newRealtimeStalls(lines realtimeLines, now func() time.Time) *realtimeStalls {
	return &realtimeStalls{lines: lines, now: now, groups: map[execution.QueryGroupIdentity]*groupStall{}}
}

// observe hears a period concluded, and writes the line of a stall begun or ended by it.
func (stalls *realtimeStalls) observe(facts realtimeperiod.StallFacts) {
	stalled := facts.Stalled()
	judged := facts.Result == realtimeperiod.VMReadJudged
	stalls.mu.Lock()
	group := stalls.groups[facts.QueryGroup]
	var entered bool
	var left *groupStall
	switch {
	case stalled:
		stalls.recent = append(stalls.recent, stalledPeriod{topic: facts.Topic, start: facts.PeriodStart, judged: judged})
		if group == nil {
			group = &groupStall{topic: facts.Topic, since: facts.PeriodStart}
			stalls.groups[facts.QueryGroup], entered = group, true
		}
		if judged {
			group.judgedOnVM++
		} else {
			group.unjudged++
		}
	case group != nil:
		delete(stalls.groups, facts.QueryGroup)
		left = group
	}
	stalls.pruneLocked()
	stalls.mu.Unlock()
	if entered {
		// Why it was read, what it was judged on, and - read and not answered whole - why not.
		detail := facts.Trigger + "/" + facts.Result
		if facts.Failure != "" {
			detail += "/" + facts.Failure
		}
		stalls.lines.write(facts.QueryGroup, observability.StageRealtimeStallEntered, observability.ResultDegraded,
			observability.ReasonRealtimeStalled, nil, observability.RealtimeHoldingFacts{Topic: facts.Topic,
				PeriodStartUnixMilli: facts.PeriodStart * 1000, Detail: detail})
	}
	if left != nil {
		stalls.lines.write(facts.QueryGroup, observability.StageRealtimeStallLeft, observability.ResultSuccess, "", nil,
			observability.RealtimeHoldingFacts{Topic: facts.Topic, PeriodStartUnixMilli: facts.PeriodStart * 1000,
				SinceUnixMilli: left.since * 1000, JudgedOnVM: left.judgedOnVM, Unjudged: left.unjudged})
	}
	// A read for the stream looking short that was not judged on the link is its own line: its count alone says
	// neither the group nor the period. A seed read after a take-over says nothing of the stream.
	if facts.Trigger != "" && facts.Trigger != realtimeperiod.VMReadTriggerTakeOver &&
		(facts.Result == realtimeperiod.VMReadRealtimeKept || facts.Result == realtimeperiod.VMReadAbsent) {
		stalls.lines.write(facts.QueryGroup, observability.StageRealtimeVMReadConcluded, observability.ResultSuccess, "", nil,
			observability.RealtimeHoldingFacts{Topic: facts.Topic, PeriodStartUnixMilli: facts.PeriodStart * 1000,
				Detail: facts.Trigger + "/" + facts.Result})
	}
}

// pruneLocked lets go of the stalled periods past the window.
func (stalls *realtimeStalls) pruneLocked() {
	from := stalls.now().Add(-fleet.RealtimeStallWindow).Unix()
	kept := 0
	for kept < len(stalls.recent) && stalls.recent[kept].start < from {
		kept++
	}
	stalls.recent = stalls.recent[kept:]
}

// forget lets go of a group the worker let go of: it is no longer stalled here, and no line says it left.
func (stalls *realtimeStalls) forget(queryGroup execution.QueryGroupIdentity) {
	if stalls == nil {
		return
	}
	stalls.mu.Lock()
	defer stalls.mu.Unlock()
	delete(stalls.groups, queryGroup)
}

// facts is the stalls by topic for a fleet publish: each topic with a group stalled now or a stalled period in the
// window, the stalled ones first - the most groups, then the longest stalled - then by name, at most
// fleet.RealtimeStallsListed, and how many there are.
func (stalls *realtimeStalls) facts() ([]fleet.RealtimeTopicStall, int) {
	if stalls == nil {
		return nil, 0
	}
	stalls.mu.Lock()
	defer stalls.mu.Unlock()
	stalls.pruneLocked()
	byTopic := map[string]*fleet.RealtimeTopicStall{}
	topic := func(name string) *fleet.RealtimeTopicStall {
		if byTopic[name] == nil {
			byTopic[name] = &fleet.RealtimeTopicStall{Topic: name}
		}
		return byTopic[name]
	}
	for _, group := range stalls.groups {
		entry := topic(group.topic)
		entry.StalledGroups++
		if entry.SinceUnix == 0 || group.since < entry.SinceUnix {
			entry.SinceUnix = group.since
		}
	}
	for _, period := range stalls.recent {
		entry := topic(period.topic)
		if period.judged {
			entry.JudgedOnVM++
		} else {
			entry.Unjudged++
		}
	}
	out := make([]fleet.RealtimeTopicStall, 0, len(byTopic))
	for _, entry := range byTopic {
		out = append(out, *entry)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StalledGroups != out[j].StalledGroups {
			return out[i].StalledGroups > out[j].StalledGroups
		}
		if out[i].SinceUnix != out[j].SinceUnix {
			return out[i].SinceUnix < out[j].SinceUnix
		}
		return out[i].Topic < out[j].Topic
	})
	return out[:min(len(out), fleet.RealtimeStallsListed)], len(out)
}
