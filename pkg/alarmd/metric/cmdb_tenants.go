// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License.

package metric

import (
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// CMDBIndexUsable is the state of an index that can be decided on.
	CMDBIndexUsable = "usable"
	// MaxCMDBTenantSeries bounds the tenants with series of their own; the
	// rest are counted by state in cmdb_tenant_indexes like every other.
	MaxCMDBTenantSeries = 100
)

// CMDBTenantIndexStates are the states a tenant's index is counted by.
var CMDBTenantIndexStates = []string{CMDBIndexUsable, "never_loaded", "index_stale", "index_empty"}

// CMDBTenantReading is one tenant's CMDB index as its health reads.
type CMDBTenantReading struct {
	Tenant       string
	State        string
	Hosts        int
	PublishedAge time.Duration
}

// cmdbTenantCollector reads every tenant's index at scrape time, so a
// tenant's state changes whole and one let go of leaves no series behind.
type cmdbTenantCollector struct {
	mu           sync.Mutex
	source       func() []CMDBTenantReading
	indexes      *prometheus.Desc
	degraded     *prometheus.Desc
	hosts        *prometheus.Desc
	publishedAge *prometheus.Desc
}

func newCMDBTenantCollector() *cmdbTenantCollector {
	name := func(suffix string) string { return prometheus.BuildFQName("", metricSubsystem, suffix) }
	return &cmdbTenantCollector{
		indexes: prometheus.NewDesc(name("cmdb_tenant_indexes"),
			"Tenants whose CMDB host index this process holds, by its state: usable, never_loaded, index_stale (past "+
				"its bound) or index_empty. A tenant without hosts is index_empty and harms nothing while nothing asks "+
				"for one; an index something needed - a target over hosts, a record that names a host, the hosts a "+
				"no-data Plan tracks - is the CMDB_INDEX_UNUSABLE degradation, also when CMDB holds no host of that "+
				"tenant while its data names some: an index that lost its hosts looks the same.", []string{"state"}, nil),
		degraded: prometheus.NewDesc(name("cmdb_tenant_index_degraded"),
			"1 while a tenant's CMDB host index cannot be decided on, 0 while it can, by tenant: the default tenant's "+
				"is also cmdb_host_index_degraded, by reason. At most 100 tenants, the default first, then those that "+
				"cannot be decided on.", []string{"bk_tenant_id"}, nil),
		hosts: prometheus.NewDesc(name("cmdb_tenant_index_hosts"),
			"Hosts in a tenant's in-memory CMDB index, by tenant; the tenants of cmdb_tenant_index_degraded.",
			[]string{"bk_tenant_id"}, nil),
		publishedAge: prometheus.NewDesc(name("cmdb_tenant_index_published_age_seconds"),
			"Since the writer published what is held of a tenant's CMDB index, by tenant; 0 where the writer does not "+
				"say. The tenants of cmdb_tenant_index_degraded.", []string{"bk_tenant_id"}, nil),
	}
}

// SetCMDBTenantSource binds the collector to the tenants' indexes, the
// default tenant's first.
func (r *Recorder) SetCMDBTenantSource(source func() []CMDBTenantReading) {
	if r == nil || r.phaseTwo.cmdbTenants == nil {
		return
	}
	r.phaseTwo.cmdbTenants.mu.Lock()
	r.phaseTwo.cmdbTenants.source = source
	r.phaseTwo.cmdbTenants.mu.Unlock()
}

func (c *cmdbTenantCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range []*prometheus.Desc{c.indexes, c.degraded, c.hosts, c.publishedAge} {
		ch <- desc
	}
}

func (c *cmdbTenantCollector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	source := c.source
	c.mu.Unlock()
	var readings []CMDBTenantReading
	if source != nil {
		readings = source()
	}
	states := map[string]int{}
	for _, reading := range readings {
		states[reading.State]++
	}
	for _, state := range CMDBTenantIndexStates {
		ch <- prometheus.MustNewConstMetric(c.indexes, prometheus.GaugeValue, float64(states[state]), state)
	}
	written := 0
	for _, usable := range []bool{false, true} {
		for index, reading := range readings {
			// The default tenant's in the first pass whatever its state.
			if first := index == 0 || reading.State != CMDBIndexUsable; first == usable || written == MaxCMDBTenantSeries {
				continue
			}
			written++
			degraded := 1.0
			if reading.State == CMDBIndexUsable {
				degraded = 0
			}
			ch <- prometheus.MustNewConstMetric(c.degraded, prometheus.GaugeValue, degraded, reading.Tenant)
			ch <- prometheus.MustNewConstMetric(c.hosts, prometheus.GaugeValue, float64(reading.Hosts), reading.Tenant)
			ch <- prometheus.MustNewConstMetric(c.publishedAge, prometheus.GaugeValue, reading.PublishedAge.Seconds(), reading.Tenant)
		}
	}
}
