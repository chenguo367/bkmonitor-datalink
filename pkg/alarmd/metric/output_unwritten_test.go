// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package metric

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
)

// What a replica cannot write is read as it stands at the scrape: how many
// events wait, for how long, and how many were lost, each by its cause; every
// other cause reads nought, and all do in a process with no account of it.
func TestWhatCannotBeWrittenIsReadByItsCause(t *testing.T) {
	read := func(recorder *Recorder) map[string]float64 {
		t.Helper()
		families, err := recorder.Gatherer().Gather()
		if err != nil {
			t.Fatal(err)
		}
		values, series := map[string]float64{}, 0
		for _, family := range families {
			var name string
			if _, err := fmt.Sscanf(family.GetName(), metricSubsystem+"_output_%s", &name); err != nil ||
				name != "unwritten_events" && name != "unwritten_seconds" && name != "events_lost_total" {
				continue
			}
			for _, one := range family.GetMetric() {
				series++
				if value := one.GetGauge().GetValue() + one.GetCounter().GetValue(); value != 0 {
					values[name+" "+one.GetLabel()[0].GetValue()] = value
				}
			}
		}
		if series != 3*len(fleet.OutputUnwrittenCauses) {
			t.Fatalf("%d series, want each of the three for each of the %d causes", series, len(fleet.OutputUnwrittenCauses))
		}
		return values
	}
	recorder := NewRecorder(BuildInfo{})
	if values := read(recorder); len(values) != 0 {
		t.Fatalf("without a source: %v, want nought", values)
	}
	at := time.Unix(1_700_000_000, 0)
	recorder.SetOutputUnwrittenSource(func() []fleet.OutputUnwrittenFacts {
		return []fleet.OutputUnwrittenFacts{
			{Cause: observability.OutputFailureAckUnknown, Held: 7, Since: at.Add(-200 * time.Second)},
			{Cause: observability.OutputFailureBrokerTooOld, Lost: 4, Since: at.Add(-20 * time.Second)},
		}
	}, func() map[string]uint64 { return map[string]uint64{observability.OutputFailureBrokerTooOld: 9} }, func() time.Time { return at })
	want := map[string]float64{
		"unwritten_events ack_unknown":     7,
		"unwritten_seconds ack_unknown":    200,
		"unwritten_seconds broker_too_old": 20,
		"events_lost_total broker_too_old": 9,
	}
	if values := read(recorder); !reflect.DeepEqual(values, want) {
		t.Fatalf("read %v, want %v", values, want)
	}
}
