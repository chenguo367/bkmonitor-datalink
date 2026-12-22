// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License.

package metric

import (
	"fmt"
	"testing"
	"time"
)

// Every tenant is counted by its state, and the default tenant and those that
// cannot be decided on have series of their own before the rest.
func TestCMDBTenantsReadTheirIndexesAtScrape(t *testing.T) {
	recorder := NewRecorder(BuildInfo{})
	readings := []CMDBTenantReading{{Tenant: "default", State: CMDBIndexUsable, Hosts: 9}}
	for index := 0; index < MaxCMDBTenantSeries; index++ {
		readings = append(readings, CMDBTenantReading{Tenant: fmt.Sprintf("t%d", index), State: CMDBIndexUsable, Hosts: 1})
	}
	readings = append(readings, CMDBTenantReading{Tenant: "down", State: "index_stale", Hosts: 4, PublishedAge: time.Hour})
	recorder.SetCMDBTenantSource(func() []CMDBTenantReading { return readings })
	read := func(family string) map[string]float64 {
		values := map[string]float64{}
		for _, sample := range gatherFamily(t, recorder, family) {
			values[sample.GetLabel()[0].GetValue()] = sample.GetGauge().GetValue()
		}
		return values
	}
	if states := read("alarmd_cmdb_tenant_indexes"); len(states) != len(CMDBTenantIndexStates) ||
		states[CMDBIndexUsable] != MaxCMDBTenantSeries+1 || states["index_stale"] != 1 {
		t.Fatalf("states = %v", states)
	}
	degraded, hosts := read("alarmd_cmdb_tenant_index_degraded"), read("alarmd_cmdb_tenant_index_hosts")
	if zero, listed := degraded["default"]; len(degraded) != MaxCMDBTenantSeries || !listed || zero != 0 || degraded["down"] != 1 {
		t.Fatalf("degraded = %v, want 100 with the default at 0 and down at 1", degraded)
	}
	if hosts["default"] != 9 || hosts["down"] != 4 || read("alarmd_cmdb_tenant_index_published_age_seconds")["down"] != 3600 {
		t.Fatalf("hosts = %v", hosts)
	}
}
