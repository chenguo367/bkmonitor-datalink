// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package realtimeruntime_test

import (
	"fmt"
	"testing"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/realtimeinput"
)

// BenchmarkAPointRouted is one point handed over and filed for a group of Plans reading its metric, as a partition's
// handle runs it: projected; for each Plan, its conditions passed, its dimensions read, its series enriched and admitted
// - its host in the CMDB cache - and filed, judged by the Plan's detection. A thousand series, their points in one open
// period, a fifth of them crossing. Three shapes: three Plans reading the point's metric, one, and none - the point of a
// metric no Plan reads, which most of a topic's points are (016 section 9: some 200 of 6800 values a second referenced).
// It says what a point costs against the rate the specification infers. Its time is a timing item, read on the timing
// host under its lock (016 B10); what it allocates a point is not, and reads anywhere.
func BenchmarkAPointRouted(b *testing.B) {
	for _, shape := range []struct {
		name   string
		plans  int
		metric string
	}{{"three_plans", 3, "cpu_usage"}, {"one_plan", 1, "cpu_usage"}, {"no_plan_reads_it", 1, "disk_usage"}} {
		b.Run(shape.name, func(b *testing.B) {
			r := newRig(b, 0)
			r.quiet = true
			const series = 1000
			for index := range series {
				r.cmdb.learn(fmt.Sprintf("h%d", index), host{})
			}
			items := make([]item, 0, shape.plans)
			for index := range shape.plans {
				items = append(items, item{strategyID: fmt.Sprintf("%d", 1001+index), metric: "cpu_usage"})
			}
			r.set("gb", next, delay, facts(b, input("tb"), nil), items...)
			r.runtime.Held("gb", 1)
			r.heldOnce("gb")
			read := r.mustReader("tb")
			rows := make([]realtimeinput.Row, series)
			for index := range rows {
				value := 10.0
				if index%5 == 0 {
					value = 80
				}
				rows[index] = row(shape.metric, value, start+int64(index%60), labels(fmt.Sprintf("h%d", index)))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for index := 0; index < b.N; index++ {
				read.deliver(rows[index%series])
			}
		})
	}
}
