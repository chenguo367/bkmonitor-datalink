// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package fleet

import (
	"fmt"
	"strings"
	"time"

	model "github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

// DiagnosisMissedRounds is what an object's persisted progress says of the
// rounds its query service did not answer: the ones waiting to be judged
// late, and how the last ones accounted for ended. A round given up is one
// whose points nobody judges: an alert it held was not sent.
type DiagnosisMissedRounds struct {
	// WaitingFrom is the first round waiting, an evaluation time in seconds,
	// and Waiting how many wait; zero when none does.
	WaitingFrom int64  `json:"waiting_from,omitempty"`
	Waiting     uint64 `json:"waiting,omitempty"`
	// From and To are the first and the last round accounted for, Judged how
	// many of them were judged late, and GivenUp the others by why
	// (alarmd_missed_rounds_total's outcomes). Zero when none was yet.
	From    int64             `json:"from,omitempty"`
	To      int64             `json:"to,omitempty"`
	Judged  uint64            `json:"judged,omitempty"`
	GivenUp map[string]uint64 `json:"given_up,omitempty"`
	// WithoutInput is how many of the Judged were without the history their
	// comparison is with, and LateMillis how much later the round that asked
	// for them was judged itself.
	WithoutInput uint64 `json:"without_input,omitempty"`
	LateMillis   int64  `json:"late_ms,omitempty"`
	Line         string `json:"line"`
}

// missedRoundWords is why a round was given up, as the page says it.
var missedRoundWords = map[model.ReaskOutcome]string{
	model.ReaskTooMany:          "超过一次能补的轮数",
	model.ReaskContractExpired:  "超过保留期",
	model.ReaskConfigChanged:    "中间改过策略或查询",
	model.ReaskNoTime:           "这一轮剩下的时间不够",
	model.ReaskBusy:             "一直没等到查询许可",
	model.ReaskAskFailed:        "补问失败",
	model.ReaskNoRoom:           "内存放不下",
	model.ReaskNearGroupCap:     "分组数接近上限，没有合着问",
	model.ReaskNotCombinable:    "这种查询几轮不能合着问",
	model.ReaskReadsQueryTime:   "查询用了 now()，事后问不到当时的值",
	model.ReaskSaltSwitchover:   "跨过加盐切换点",
	model.ReaskPartial:          "补问只回来一部分",
	model.ReaskNotTransient:     "失败原因重试没用",
	model.ReaskPlanFailed:       "没能规划出来",
	model.ReaskSupplementFailed: "补判执行出错",
}

// diagnosisMissedRounds is nil for an object no round of was missed.
func diagnosisMissedRounds(waiting *model.MissedRounds, last *model.ReaskSummary) *DiagnosisMissedRounds {
	if waiting == nil && last == nil {
		return nil
	}
	missed := &DiagnosisMissedRounds{}
	var lines []string
	if waiting != nil {
		missed.WaitingFrom, missed.Waiting = int64(waiting.From), waiting.Rounds
		lines = append(lines, fmt.Sprintf("%s 起 %d 轮没查到数据，等查询恢复后补判", missedRoundTime(missed.WaitingFrom), missed.Waiting))
	}
	if last != nil {
		missed.From, missed.To = int64(last.First), int64(last.Last)
		var total, givenUp uint64
		var why []string
		for _, counted := range last.Outcomes {
			total += counted.Rounds
			if counted.Outcome == model.ReaskReasked {
				missed.Judged = counted.Rounds
				continue
			}
			if missed.GivenUp == nil {
				missed.GivenUp = map[string]uint64{}
			}
			missed.GivenUp[string(counted.Outcome)] = counted.Rounds
			givenUp += counted.Rounds
			why = append(why, fmt.Sprintf("%s %d 轮", missedRoundWords[counted.Outcome], counted.Rounds))
		}
		line := fmt.Sprintf("%s 到 %s 有 %d 轮没查到数据，已补判 %d 轮", missedRoundTime(missed.From), missedRoundTime(missed.To), total, missed.Judged)
		if missed.WithoutInput = last.WithoutInput; missed.WithoutInput > 0 {
			line += fmt.Sprintf("（其中 %d 轮没拿到用来对比的历史数据，要对比历史的算法没有判）", missed.WithoutInput)
		}
		if givenUp > 0 {
			line += fmt.Sprintf("，放弃 %d 轮：%s", givenUp, strings.Join(why, "、"))
		}
		if missed.LateMillis = last.LateMillis; missed.LateMillis >= time.Second.Milliseconds() {
			line += fmt.Sprintf("，补判它们的那一轮因此晚了 %.1f 秒", float64(missed.LateMillis)/1000)
		}
		lines = append(lines, line)
	}
	missed.Line = strings.Join(lines, "；")
	return missed
}

func missedRoundTime(evaluation int64) string {
	return time.Unix(evaluation, 0).UTC().Format("2006-01-02 15:04Z")
}
