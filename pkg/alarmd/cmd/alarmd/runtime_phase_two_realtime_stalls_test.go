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
	"reflect"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/realtimeperiod"
)

// A stall reads at once (016 B13 section 8): one line as a group's stream first falls short of a period - its topic,
// the period, why it was read and what it came to - and one as it is whole again, with since when and how its stalled
// periods came out; nothing on the periods between, nor on a group never stalled. A seed read failing after a take-over
// says nothing of the stream and is no stall. Each fleet publish reads, by topic, the groups stalled now and since when,
// and the stalled periods of the last ten minutes, judged on the aggregation link or not; past the window a topic whole
// again is gone.
func TestAStallIsALineAsItBeginsAndEndsAndItsTopicIsOnEachPublish(t *testing.T) {
	var written []observability.Observation
	now := time.Unix(1_800_000_000, 0)
	stalls := newRealtimeStalls(realtimeLines{workerID: "worker-1",
		observer: observability.ObserverFunc(func(_ context.Context, observation observability.Observation) {
			written = append(written, observation)
		})}, func() time.Time { return now })
	period := func(group string, k int64, trigger, result string) realtimeperiod.StallFacts {
		return realtimeperiod.StallFacts{QueryGroup: execution.QueryGroupIdentity("qg-" + group), Topic: "topic-1", PeriodStart: 1_799_999_400 + 60*k,
			Trigger: trigger, Result: result}
	}
	stalls.observe(period("a", 0, "", ""))
	stalls.observe(period("a", 1, realtimeperiod.VMReadTriggerTakeOver, realtimeperiod.VMReadFailed))
	stalls.observe(period("b", 1, realtimeperiod.VMReadTriggerTakeOver, realtimeperiod.VMReadRealtimeKept))
	if len(written) != 0 {
		t.Fatalf("lines %+v of periods the stream was whole for, want none", written)
	}
	stalls.observe(period("a", 2, realtimeperiod.VMReadTriggerSeriesDrop, realtimeperiod.VMReadJudged))
	stalls.observe(period("a", 3, realtimeperiod.VMReadTriggerTopicSilent, realtimeperiod.VMReadFailed))
	stalls.observe(period("a", 4, realtimeperiod.VMReadTriggerTopicSilent, realtimeperiod.VMReadJudged))
	if len(written) != 1 {
		t.Fatalf("%d lines through the stall, want the one as it began", len(written))
	}
	entered := written[0]
	if entered.Stage != observability.StageRealtimeStallEntered || entered.Result != observability.ResultDegraded ||
		entered.ReasonCode != observability.ReasonRealtimeStalled || entered.Trace.QueryGroupKey != "qg-a" ||
		entered.Realtime.Topic != "topic-1" || entered.Realtime.PeriodStartUnixMilli != (1_799_999_400+120)*1000 ||
		entered.Realtime.Detail != "series_drop/vm_judged" {
		t.Fatalf("entered line %+v %+v", entered, entered.Realtime)
	}
	topics, count := stalls.facts()
	want := []fleet.RealtimeTopicStall{{Topic: "topic-1", StalledGroups: 1, SinceUnix: 1_799_999_400 + 120, JudgedOnVM: 2, Unjudged: 1}}
	if count != 1 || !reflect.DeepEqual(topics, want) {
		t.Fatalf("topics %+v (%d), want %+v", topics, count, want)
	}
	stalls.observe(period("a", 5, "", ""))
	if len(written) != 2 {
		t.Fatalf("%d lines, want the one as the stream was whole again", len(written))
	}
	left := written[1]
	if left.Stage != observability.StageRealtimeStallLeft || left.Result != observability.ResultSuccess ||
		left.Realtime.PeriodStartUnixMilli != (1_799_999_400+300)*1000 || left.Realtime.SinceUnixMilli != (1_799_999_400+120)*1000 ||
		left.Realtime.JudgedOnVM != 2 || left.Realtime.Unjudged != 1 {
		t.Fatalf("left line %+v %+v", left, left.Realtime)
	}
	if topics, _ := stalls.facts(); len(topics) != 1 || topics[0].StalledGroups != 0 || topics[0].JudgedOnVM != 2 {
		t.Fatalf("topics after it ended %+v, want its periods of the window and no group stalled", topics)
	}
	now = now.Add(fleet.RealtimeStallWindow)
	if topics, count := stalls.facts(); count != 0 || len(topics) != 0 {
		t.Fatalf("topics past the window %+v (%d), want none", topics, count)
	}
	stalls.observe(period("b", 15, realtimeperiod.VMReadTriggerSeriesDrop, realtimeperiod.VMReadJudged))
	stalls.forget("qg-b")
	if topics, _ := stalls.facts(); len(topics) != 1 || topics[0].StalledGroups != 0 {
		t.Fatalf("topics after its stalled group was let go of %+v, want no group stalled", topics)
	}
}

// A period read from the aggregation link for its stream looking short that is not judged on the link - the stream's
// records kept, or the link holding none of it - is a line each, with its group, topic, period and why it was read and
// what it came to, so that a count of either reads back to them. A period judged on the link writes the stall's lines
// and no other, a period not read writes none, and a seed read after a take-over says nothing of the stream.
func TestAReadNotJudgedOnTheLinkIsALineEach(t *testing.T) {
	var written []observability.Observation
	stalls := newRealtimeStalls(realtimeLines{workerID: "worker-1",
		observer: observability.ObserverFunc(func(_ context.Context, observation observability.Observation) {
			written = append(written, observation)
		})}, func() time.Time { return time.Unix(1_800_000_000, 0) })
	period := func(group string, k int64, trigger, result string) realtimeperiod.StallFacts {
		return realtimeperiod.StallFacts{QueryGroup: execution.QueryGroupIdentity("qg-" + group), Topic: "topic-" + group,
			PeriodStart: 1_799_999_400 + 60*k, Trigger: trigger, Result: result}
	}
	stalls.observe(period("a", 0, "", ""))
	stalls.observe(period("a", 1, realtimeperiod.VMReadTriggerTakeOver, realtimeperiod.VMReadRealtimeKept))
	stalls.observe(period("a", 2, realtimeperiod.VMReadTriggerTakeOver, realtimeperiod.VMReadAbsent))
	if len(written) != 0 {
		t.Fatalf("lines %+v of a period not read and of seed reads, want none", written)
	}
	stalls.observe(period("a", 3, realtimeperiod.VMReadTriggerTopicSilent, realtimeperiod.VMReadRealtimeKept))
	stalls.observe(period("b", 3, realtimeperiod.VMReadTriggerSeriesDrop, realtimeperiod.VMReadAbsent))
	stalls.observe(period("c", 3, realtimeperiod.VMReadTriggerPhaseNotOK, realtimeperiod.VMReadRealtimeKept))
	if len(written) != 3 {
		t.Fatalf("%d lines, want one for each read not judged on the link", len(written))
	}
	for index, want := range []struct{ group, detail string }{
		{"a", "topic_silent/realtime_kept"}, {"b", "series_drop/vm_absent"}, {"c", "phase_not_ok/realtime_kept"},
	} {
		line := written[index]
		if line.Stage != observability.StageRealtimeVMReadConcluded || line.Result != observability.ResultSuccess ||
			line.Trace.QueryGroupKey != "qg-"+want.group || line.Realtime.Topic != "topic-"+want.group ||
			line.Realtime.PeriodStartUnixMilli != (1_799_999_400+180)*1000 || line.Realtime.Detail != want.detail {
			t.Fatalf("line %d %+v %+v, want %s %s", index, line, line.Realtime, want.group, want.detail)
		}
	}
	// Judged on the link: the stall's line as it begins, and no line of this kind.
	stalls.observe(period("d", 4, realtimeperiod.VMReadTriggerTopicSilent, realtimeperiod.VMReadJudged))
	stalls.observe(period("d", 5, realtimeperiod.VMReadTriggerTopicSilent, realtimeperiod.VMReadJudged))
	if len(written) != 4 || written[3].Stage != observability.StageRealtimeStallEntered {
		t.Fatalf("lines after periods judged on the link: %d, the last %+v; want the stall's line alone", len(written), written[len(written)-1])
	}
}

// A read of the aggregation link that did not answer whole (VMReadFailed) is no concluded-read line (016 B13 section 8):
// read for the stream looking short or its channel not healthy, the period was judged on nothing and read PARTIAL, a
// stall, and the stall's line says so as it begins, with why it was read, that it failed and why; a seed read after a
// take-over that failed says nothing of the stream and writes no line of either kind.
func TestAReadThatDidNotAnswerWholeIsTheStallsLineAndNoConcludedLine(t *testing.T) {
	var written []observability.Observation
	stalls := newRealtimeStalls(realtimeLines{workerID: "worker-1",
		observer: observability.ObserverFunc(func(_ context.Context, observation observability.Observation) {
			written = append(written, observation)
		})}, func() time.Time { return time.Unix(1_800_000_000, 0) })
	failed := func(group string, k int64, trigger string) realtimeperiod.StallFacts {
		return realtimeperiod.StallFacts{QueryGroup: execution.QueryGroupIdentity("qg-" + group), Topic: "topic-" + group,
			PeriodStart: 1_799_999_400 + 60*k, Trigger: trigger, Result: realtimeperiod.VMReadFailed,
			Failure: realtimeperiod.VMReadFailureUnavailable}
	}
	stalls.observe(failed("a", 1, realtimeperiod.VMReadTriggerTakeOver))
	if len(written) != 0 {
		t.Fatalf("lines %+v of a seed read that failed, want none", written)
	}
	triggers := []string{realtimeperiod.VMReadTriggerPhaseNotOK, realtimeperiod.VMReadTriggerTopicSilent,
		realtimeperiod.VMReadTriggerSeriesDrop}
	for index, trigger := range triggers {
		stalls.observe(failed(string(rune('b'+index)), 2, trigger))
	}
	if len(written) != len(triggers) {
		t.Fatalf("%d lines %+v, want the stall's line alone for each failed read", len(written), written)
	}
	for index, line := range written {
		group := string(rune('b' + index))
		if line.Stage != observability.StageRealtimeStallEntered || line.Trace.QueryGroupKey != "qg-"+group ||
			line.Realtime.Detail != triggers[index]+"/"+realtimeperiod.VMReadFailed+"/"+realtimeperiod.VMReadFailureUnavailable {
			t.Fatalf("line %d %+v %+v, want qg-%s's stall as it begins, %s read and failed", index, line, line.Realtime, group,
				triggers[index])
		}
	}
}
