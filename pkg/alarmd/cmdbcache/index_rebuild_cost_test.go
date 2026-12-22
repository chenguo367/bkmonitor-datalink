// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2025 Tencent. All rights reserved.
// Licensed under the MIT License.

package cmdbcache

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/internal/redistest"
)

// rebuildCostHostsEnv names how many hosts the cost of a rebuild is measured at: a measurement run by hand, for the
// sizing table, skipped without it.
const rebuildCostHostsEnv = "ALARMD_CMDB_REBUILD_HOSTS"

// rebuildCostRecord is one host record of the writer's shape and a middling size: its links name three nodes each.
func rebuildCostRecord(host int) string {
	var record strings.Builder
	fmt.Fprintf(&record, `{"bk_host_id":%d,"bk_host_innerip":"10.%d.%d.%d","bk_cloud_id":0,"bk_biz_id":%d,"bk_state":"运营中[需告警]",`+
		`"bk_agent_id":"0200000000%012d","bk_host_name":"host-%d","bk_os_name":"linux centos","bk_isp_name":"1","bk_province_name":"440000",`+
		`"operator":["admin","operator"],"bk_bak_operator":["admin"],"model_id":"host","model_inst_id":"%d","topo_link":{`,
		1000000+host, host>>16&255, host>>8&255, host&255, 2+host%200, host, host, 1000000+host)
	for link := 0; link < 2; link++ {
		module := host%12000 + link*12000
		if link > 0 {
			record.WriteString(",")
		}
		fmt.Fprintf(&record, `"module|%d":[{"bk_inst_id":%d,"bk_inst_name":"module-%d","bk_obj_id":"module","bk_obj_name":"模块"},`+
			`{"bk_inst_id":%d,"bk_inst_name":"set-%d","bk_obj_id":"set","bk_obj_name":"集群"},`+
			`{"bk_inst_id":%d,"bk_inst_name":"biz-%d","bk_obj_id":"biz","bk_obj_name":"业务"}]`,
			module, module, module, module%2100, module%2100, 2+host%200, 2+host%200)
	}
	record.WriteString("}}")
	return record.String()
}

func processCPU(t *testing.T) time.Duration {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// What a rebuild costs on one P: its time and CPU, the heap at its highest beside the index it replaces, and what a
// Redis round trip of another goroutine takes meanwhile.
func TestWhatARebuildCosts(t *testing.T) {
	hosts, _ := strconv.Atoi(os.Getenv(rebuildCostHostsEnv))
	if hosts <= 0 {
		t.Skip(rebuildCostHostsEnv + " is not set")
	}
	const prefix = "bk_monitorv3.ce"
	ctx := context.Background()
	options := &redis.Options{Addr: redistest.Start(t).Addr, ReadTimeout: time.Minute}
	client, probe := redis.NewClient(options), redis.NewClient(options)
	defer client.Close()
	defer probe.Close()
	pipe, size := client.Pipeline(), 0
	for host := 0; host < hosts; host++ {
		record := rebuildCostRecord(host)
		size += len(record)
		pipe.HSet(ctx, prefix+".cache.cmdb.host", strconv.Itoa(1000000+host), record,
			fmt.Sprintf("10.%d.%d.%d|0", host>>16&255, host>>8&255, host&255), record)
		if host%1000 == 999 || host == hosts-1 {
			if _, err := pipe.Exec(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
	client.Set(ctx, prefix+"."+hostTopoPublishedField, time.Now().Unix(), 0)
	reader, err := NewReader(client, prefix)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GOMAXPROCS(1)
	latency := func(during func()) string {
		stop, done := make(chan struct{}), make(chan struct{})
		var took []time.Duration
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				probe.Ping(ctx)
				took = append(took, time.Since(start))
				time.Sleep(5 * time.Millisecond) // fixed-wait: the interval the round trips are sampled at
			}
		}()
		during()
		close(stop)
		<-done
		sort.Slice(took, func(i, j int) bool { return took[i] < took[j] })
		at := func(p int) time.Duration { return took[(len(took)-1)*p/100].Round(10 * time.Microsecond) }
		return fmt.Sprintf("round trips %d: p50 %s p95 %s p99 %s max %s", len(took), at(50), at(95), at(99), at(100))
	}
	heap := func() uint64 {
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	t.Logf("%d hosts, %d bytes a record; idle %s", hosts, size/hosts, latency(func() {
		time.Sleep(2 * time.Second) // fixed-wait: the idle window the round trips are sampled over
	}))
	empty := heap()
	var held *Index
	for _, load := range []string{"first load", "rebuild", "rebuild"} {
		var index *Index
		var wall, cpu time.Duration
		highest := uint64(0)
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				case <-time.After(50 * time.Millisecond): // fixed-wait: the interval the heap is sampled at
					var stats runtime.MemStats
					runtime.ReadMemStats(&stats)
					highest = max(highest, stats.HeapInuse)
				}
			}
		}()
		trips := latency(func() {
			start, before := time.Now(), processCPU(t)
			if index, err = reader.Load(ctx, time.Now()); err != nil {
				t.Fatal(err)
			}
			wall, cpu = time.Since(start), processCPU(t)-before
		})
		close(stop)
		<-done
		held = index
		if held.Hosts() != hosts {
			t.Fatalf("the index holds %d hosts, want %d", held.Hosts(), hosts)
		}
		t.Logf("%s: %s, CPU %s, heap highest %d MiB, index %d MiB; %s", load, wall.Round(time.Millisecond),
			cpu.Round(time.Millisecond), highest>>20, (heap()-empty)>>20, trips)
	}
	runtime.KeepAlive(held)
}
