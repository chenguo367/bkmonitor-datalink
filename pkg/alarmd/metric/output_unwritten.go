// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package metric

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/fleet"
)

// outputUnwrittenCollector reads at scrape time what the replica decided and
// cannot write, and what it lost so (fleet.Tracker.OutputUnwritten,
// OutputLost).
type outputUnwrittenCollector struct {
	mu        sync.Mutex
	unwritten func() []fleet.OutputUnwrittenFacts
	lost      func() map[string]uint64
	now       func() time.Time

	events, seconds, lostTotal *prometheus.Desc
}

func newOutputUnwrittenCollector() *outputUnwrittenCollector {
	desc := func(name, help string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName("", metricSubsystem, name), help, []string{"cause"}, nil)
	}
	return &outputUnwrittenCollector{
		events: desc("output_unwritten_events",
			"Alert events decided, not known to be written and still to be tried, by the latest failure's cause. ack_unknown: a "+
				"broker was asked and did not say it took them, one down among them, so some may have arrived; broker_refused: it "+
				"answered no, an account without the right to the topic; broker_too_old: no broker protocol for the standard event, "+
				"lost at once but for the ends alarmd keeps until they are taken and the rounds it judges late, their query having "+
				"failed; snapshot_store: the Redis the compatible event "+
				"needs; sink_not_open: no broker reached yet; unknown: none of these, a batch put off because the lease had too little "+
				"left among them. They are written if the output is back while their round is tried. An event refused for what is in it "+
				"is counted by output_events_rejected_total instead."),
		seconds: desc("output_unwritten_seconds",
			"How long this replica has had events it cannot write, by the latest failure's cause; 0 when it has none. Alert on this "+
				"above 180, from another monitoring system: alarmd's own alert about it would not be written either. It stays up "+
				"while an object goes on without events and nobody's are written, since nothing says the output is back."),
		lostTotal: desc("output_events_lost_total",
			"Alert events not known to be written that nothing tries again, their round over before the output was back, by the "+
				"failure's cause. An alert still true is decided and written again by a later round; one that began and ended "+
				"meanwhile is not. Rounds given up without being run, while an earlier one waited to be written, decided nothing and "+
				"are not counted here: replay_expired_total has them. Neither is what waited on a replica that restarted or handed "+
				"the object over, unless its next owner writes it."),
	}
}

// SetOutputUnwrittenSource binds the collector to the tracker's account.
func (r *Recorder) SetOutputUnwrittenSource(unwritten func() []fleet.OutputUnwrittenFacts, lost func() map[string]uint64, now func() time.Time) {
	if r == nil || r.phaseTwo.outputUnwritten == nil {
		return
	}
	collector := r.phaseTwo.outputUnwritten
	collector.mu.Lock()
	defer collector.mu.Unlock()
	collector.unwritten, collector.lost, collector.now = unwritten, lost, now
}

func (c *outputUnwrittenCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.events
	ch <- c.seconds
	ch <- c.lostTotal
}

func (c *outputUnwrittenCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	unwritten, lost, now := c.unwritten, c.lost, c.now
	c.mu.Unlock()
	events, seconds, counts := map[string]int64{}, map[string]float64{}, map[string]uint64{}
	if unwritten != nil && lost != nil && now != nil {
		for _, facts := range unwritten() {
			events[facts.Cause], seconds[facts.Cause] = facts.Held, max(now().Sub(facts.Since).Seconds(), 0)
		}
		counts = lost()
	}
	for _, cause := range fleet.OutputUnwrittenCauses {
		ch <- prometheus.MustNewConstMetric(c.events, prometheus.GaugeValue, float64(events[cause]), cause)
		ch <- prometheus.MustNewConstMetric(c.seconds, prometheus.GaugeValue, seconds[cause], cause)
		ch <- prometheus.MustNewConstMetric(c.lostTotal, prometheus.CounterValue, float64(counts[cause]), cause)
	}
}
