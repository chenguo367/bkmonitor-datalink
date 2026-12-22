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
	"context"
	"encoding/json"
	"testing"

	model "github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
)

// A strategy whose rounds an outage lost says so where it is read: how many
// wait to be judged late, how many were, and how many nobody judges, by why.
func TestADiagnosisSaysWhatBecameOfTheRoundsAnOutageLost(t *testing.T) {
	const at = 1790150400 // 2026-09-23 08:00Z
	counted := func(outcome model.ReaskOutcome, rounds uint64) model.ReaskOutcomeCount {
		return model.ReaskOutcomeCount{Outcome: outcome, Rounds: rounds}
	}
	for _, test := range []struct {
		name  string
		facts ProgressFacts
		want  string
	}{
		{"none missed", ProgressFacts{}, `null`},
		{"waiting", ProgressFacts{Missed: &model.MissedRounds{From: at, Rounds: 3}},
			`{"waiting_from":1790150400,"waiting":3,"line":"2026-09-23 08:00Z 起 3 轮没查到数据，等查询恢复后补判"}`},
		{"judged late", ProgressFacts{LastReask: &model.ReaskSummary{First: at, Last: at + 120,
			Outcomes: []model.ReaskOutcomeCount{counted(model.ReaskReasked, 3)}}},
			`{"from":1790150400,"to":1790150520,"judged":3,"line":"2026-09-23 08:00Z 到 2026-09-23 08:02Z 有 3 轮没查到数据，已补判 3 轮"}`},
		{"judged late without the history", ProgressFacts{LastReask: &model.ReaskSummary{First: at, Last: at + 120, WithoutInput: 2, LateMillis: 28_932,
			Outcomes: []model.ReaskOutcomeCount{counted(model.ReaskReasked, 2), counted(model.ReaskNoTime, 1)}}},
			`{"from":1790150400,"to":1790150520,"judged":2,"given_up":{"no_time":1},"without_input":2,"late_ms":28932,` +
				`"line":"2026-09-23 08:00Z 到 2026-09-23 08:02Z 有 3 轮没查到数据，已补判 2 轮（其中 2 轮没拿到用来对比的历史数据，要对比历史的算法没有判），放弃 1 轮：这一轮剩下的时间不够 1 轮，补判它们的那一轮因此晚了 28.9 秒"}`},
		{"judged late at once", ProgressFacts{LastReask: &model.ReaskSummary{First: at, Last: at, LateMillis: 40,
			Outcomes: []model.ReaskOutcomeCount{counted(model.ReaskReasked, 1)}}},
			`{"from":1790150400,"to":1790150400,"judged":1,"late_ms":40,"line":"2026-09-23 08:00Z 到 2026-09-23 08:00Z 有 1 轮没查到数据，已补判 1 轮"}`},
		{"given up, and a new outage on", ProgressFacts{Missed: &model.MissedRounds{From: at + 600, Rounds: 1},
			LastReask: &model.ReaskSummary{First: at, Last: at + 180, Outcomes: []model.ReaskOutcomeCount{
				counted(model.ReaskReasked, 1), counted(model.ReaskTooMany, 2), counted(model.ReaskContractExpired, 1)}}},
			`{"waiting_from":1790151000,"waiting":1,"from":1790150400,"to":1790150580,"judged":1,"given_up":{"contract_expired":1,"too_many":2},` +
				`"line":"2026-09-23 08:10Z 起 1 轮没查到数据，等查询恢复后补判；2026-09-23 08:00Z 到 2026-09-23 08:03Z 有 4 轮没查到数据，已补判 1 轮，放弃 3 轮：超过一次能补的轮数 2 轮、超过保留期 1 轮"}`},
	} {
		rig := newDiagnosisRig(t, diagnosisFacts(), func(context.Context, []string) (map[string]ProgressFacts, map[string]string, error) {
			return map[string]ProgressFacts{"qg-4101-a": test.facts}, nil, nil
		})
		rig.universe = []string{"4103"}
		got, err := json.Marshal(rig.page(t, "", 0).Strategies[0].Plans[0].MissedRounds)
		if err != nil || string(got) != test.want {
			t.Errorf("%s: missed_rounds is %s, %v; want %s", test.name, got, err, test.want)
		}
	}
}

// Every reason a round is given up for has the page's words.
func TestEveryReasonARoundIsGivenUpForHasWords(t *testing.T) {
	for _, outcome := range model.ReaskOutcomes {
		if (missedRoundWords[outcome] == "") != (outcome == model.ReaskReasked) {
			t.Errorf("outcome %q: words %q", outcome, missedRoundWords[outcome])
		}
	}
	if len(missedRoundWords) != len(model.ReaskOutcomes)-1 {
		t.Errorf("%d reasons have words, %d exist", len(missedRoundWords), len(model.ReaskOutcomes)-1)
	}
}
