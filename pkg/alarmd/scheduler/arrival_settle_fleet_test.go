// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License.

package scheduler

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/ownership"
)

// A fleet run second by second over the ledger, as a deployment's rounds
// run it: a Leader round every 5 s over the registrations as last renewed,
// each Worker renewing every 10 s and reporting a Query Group it took on
// the heartbeat after that Query Group's first Slot there. The shape is a
// deployment's (2,883 Query Groups of a 1-minute period; peaks p50 13 KB,
// p90 469 KB, p99 20 MB, the largest 314 MB; pools of 1 GiB), and a
// Worker's high-water is 0.3 of the peaks of the Query Groups it has run,
// about what the deployment's two Workers read (0.29-0.44 of their pool
// over peak sums of 1.0-1.45 of it).
const (
	fleetSimPool     = uint64(1) << 30
	fleetSimPeriod   = time.Minute
	fleetSimRound    = 5 * time.Second
	fleetSimRenew    = 10 * time.Second
	fleetSimHighPart = 0.3
	// fleetSimStable is how long the ready set must have been unchanged
	// before a round publishes moves: the lease and two reconcile rounds,
	// which on the deployment held the first moves 100 s after the start.
	fleetSimStable = 100 * time.Second
)

func fleetSimPeaks() []uint64 {
	sizes := make([]uint64, 0, 2883)
	for index := 0; index < 2600; index++ {
		sizes = append(sizes, 13_000)
	}
	for index := 0; index < 230; index++ {
		sizes = append(sizes, 480_000)
	}
	for index := 0; index < 45; index++ {
		sizes = append(sizes, 20<<20)
	}
	for _, megabytes := range []uint64{314, 280, 250, 200, 180, 150, 120, 100} {
		sizes = append(sizes, megabytes<<20)
	}
	// Spread over the identities, so a round's candidates in identity order
	// mix the sizes as a deployment's do.
	peaks := make([]uint64, len(sizes))
	for index, size := range sizes {
		peaks[(index*7919)%len(sizes)] = size
	}
	return peaks
}

type fleetSim struct {
	t        *testing.T
	now      time.Time
	ledger   *CostLedger
	router   *Router
	owners   map[execution.QueryGroupIdentity]string
	peak     map[execution.QueryGroupIdentity]uint64
	phase    map[execution.QueryGroupIdentity]time.Duration
	takenAt  map[execution.QueryGroupIdentity]time.Time
	reported map[string]map[execution.QueryGroupIdentity]bool
	pending  map[execution.QueryGroupIdentity]time.Time
	regs     map[string]ownership.WorkerRegistration
	workers  []string
	settling bool
}

func newFleetSim(t *testing.T, workers []string, settling bool) *fleetSim {
	sim := &fleetSim{t: t, now: time.Unix(1_700_000_000, 0), router: NewRouter(nil),
		owners: map[execution.QueryGroupIdentity]string{}, peak: map[execution.QueryGroupIdentity]uint64{},
		phase: map[execution.QueryGroupIdentity]time.Duration{}, takenAt: map[execution.QueryGroupIdentity]time.Time{},
		reported: map[string]map[execution.QueryGroupIdentity]bool{}, pending: map[execution.QueryGroupIdentity]time.Time{},
		regs: map[string]ownership.WorkerRegistration{}, workers: workers, settling: settling}
	sim.ledger = NewCostLedger(func() time.Time { return sim.now })
	for _, worker := range workers {
		sim.reported[worker] = map[execution.QueryGroupIdentity]bool{}
	}
	for index, peak := range fleetSimPeaks() {
		queryGroup := execution.QueryGroupIdentity(fmt.Sprintf("qg-%04d", index))
		sim.peak[queryGroup] = peak
		sim.phase[queryGroup] = time.Duration((index*37)%60) * time.Second
	}
	return sim
}

// take gives a Query Group to a Worker now: it runs at its next phase and
// is reported on the Worker's heartbeat after.
func (sim *fleetSim) take(queryGroup execution.QueryGroupIdentity, worker string) {
	sim.owners[queryGroup], sim.takenAt[queryGroup] = worker, sim.now
	second := time.Duration(sim.now.Unix()%60) * time.Second
	run := sim.now.Add((sim.phase[queryGroup]-second+fleetSimPeriod)%fleetSimPeriod + time.Second)
	sim.pending[queryGroup] = run.Truncate(fleetSimRenew).Add(fleetSimRenew)
}

func (sim *fleetSim) report(queryGroup execution.QueryGroupIdentity) {
	worker := sim.owners[queryGroup]
	sim.ledger.Record(worker, []QueryGroupCostReport{{QueryGroup: queryGroup, RetainedBytesPeak: sim.peak[queryGroup]}})
	sim.reported[worker][queryGroup] = true
	delete(sim.pending, queryGroup)
}

func (sim *fleetSim) renew(worker string) {
	var high, settling uint64
	for queryGroup := range sim.reported[worker] {
		high += sim.peak[queryGroup]
		if sim.owners[queryGroup] == worker && sim.now.Sub(sim.takenAt[queryGroup]) < fleetSimPeriod {
			settling += sim.peak[queryGroup]
		}
	}
	registration := occupancyWorker(worker, fleetSimPool, uint64(float64(high)*fleetSimHighPart), 0, sim.now.Add(time.Minute))
	if sim.settling {
		registration.Load.RetainedHigh.SettlingBytes = &settling
	}
	sim.regs[worker] = registration
}

func (sim *fleetSim) registrations() []ownership.WorkerRegistration {
	registrations := make([]ownership.WorkerRegistration, 0, len(sim.workers))
	for _, worker := range sim.workers {
		if registration, registered := sim.regs[worker]; registered {
			registrations = append(registrations, registration)
		}
	}
	return registrations
}

// run steps the fleet second by second for up to limit and returns how
// long the count correction took to bring the spread within its stop, and
// the last round's plan.
func (sim *fleetSim) run(limit time.Duration) (time.Duration, RebalancePlan) {
	start := sim.now
	var plan RebalancePlan
	for elapsed := time.Duration(0); elapsed <= limit; elapsed += time.Second {
		sim.now = start.Add(elapsed)
		due := make([]execution.QueryGroupIdentity, 0)
		for queryGroup, at := range sim.pending {
			if !at.After(sim.now) {
				due = append(due, queryGroup)
			}
		}
		sort.Slice(due, func(left, right int) bool { return due[left] < due[right] })
		for _, queryGroup := range due {
			sim.report(queryGroup)
		}
		for index, worker := range sim.workers {
			if (elapsed-time.Duration(index)*3*time.Second)%fleetSimRenew == 0 {
				sim.renew(worker)
			}
		}
		if elapsed%fleetSimRound != 0 {
			continue
		}
		workers := sim.registrations()
		readings := sim.ledger.ReadingsAt(sim.owners, workers, sim.now)
		plan = sim.router.PlanRebalanceWithin(sim.owners, workers, readings, sim.now, -1)
		if elapsed < fleetSimStable {
			sim.ledger.Retain(sim.owners)
			continue
		}
		if plan.ReadyWorkers == len(sim.workers) && plan.Target > 0 &&
			(plan.MostOwned-plan.LeastOwned)*100 <= plan.Target*rebalanceStopSpreadPercent {
			return elapsed, plan
		}
		for _, move := range plan.Moves {
			sim.take(move.QueryGroup, move.To)
		}
		sim.ledger.Retain(sim.owners)
	}
	return -1, plan
}

// scaleOut is two Workers that have run their halves for hours under a
// Leader term as old, and a third Worker joining now. layout seeds which
// half each Query Group is in: which Workers the largest are on is what
// decides how far a count move gets before a landing does not fit.
func scaleOut(t *testing.T, settling bool, layout int64) *fleetSim {
	sim := newFleetSim(t, []string{"a", "b", "c"}, settling)
	records := map[execution.QueryGroupIdentity]ownership.AssignmentRecord{}
	queryGroups := make([]execution.QueryGroupIdentity, 0, len(sim.peak))
	for queryGroup := range sim.peak {
		queryGroups = append(queryGroups, queryGroup)
	}
	sort.Slice(queryGroups, func(left, right int) bool { return queryGroups[left] < queryGroups[right] })
	rand.New(rand.NewSource(layout)).Shuffle(len(queryGroups), func(left, right int) {
		queryGroups[left], queryGroups[right] = queryGroups[right], queryGroups[left]
	})
	for index, queryGroup := range queryGroups {
		worker := []string{"a", "b"}[index%2]
		sim.owners[queryGroup], sim.takenAt[queryGroup] = worker, sim.now.Add(-3*time.Hour)
		sim.ledger.Record(worker, []QueryGroupCostReport{{QueryGroup: queryGroup, RetainedBytesPeak: sim.peak[queryGroup]}})
		sim.reported[worker][queryGroup] = true
		records[queryGroup] = ownership.AssignmentRecord{QueryGroup: queryGroup, DesiredWorkerID: worker, AssignedAt: sim.now.Add(-3 * time.Hour)}
	}
	sim.ledger.Lead(1)
	sim.ledger.Settle(records)
	sim.ledger.Retain(sim.owners)
	sim.now = sim.now.Add(2 * time.Hour)
	sim.ledger.Retain(sim.owners)
	return sim
}

// restart is a new Leader and both Workers starting at once on the
// deployment's split (1,485 and 1,398): every Query Group is landing on
// its holder from the record, and none has run yet.
func restart(t *testing.T, settling bool) *fleetSim {
	sim := newFleetSim(t, []string{"a", "b"}, settling)
	records := map[execution.QueryGroupIdentity]ownership.AssignmentRecord{}
	queryGroups := make([]execution.QueryGroupIdentity, 0, len(sim.peak))
	for queryGroup := range sim.peak {
		queryGroups = append(queryGroups, queryGroup)
	}
	sort.Slice(queryGroups, func(left, right int) bool { return queryGroups[left] < queryGroups[right] })
	for index, queryGroup := range queryGroups {
		worker := "a"
		if index >= 1485 {
			worker = "b"
		}
		sim.take(queryGroup, worker)
		records[queryGroup] = ownership.AssignmentRecord{QueryGroup: queryGroup, DesiredWorkerID: worker, AssignedAt: sim.now}
	}
	sim.ledger.Lead(1)
	sim.ledger.Settle(records)
	return sim
}

// A new Leader and both Workers starting at once, as a deployment rolls
// them: every Query Group lands on its holder from the record and counts at
// its peak, both Workers read over the line, and no count move fits. Once a
// holder has reported a Query Group and written a registration since, the
// landing settles to what its peak is past the report - nothing here - and
// the count correction moves within a few minutes: the stable window, the
// rounds the batch takes, a period for the reports and a renewal. A Worker
// of an earlier build reports no settling bytes, and the same fleet waits
// out the hour, as the deployment did (62 minutes, 015 startup rebalance).
func TestARestartedFleetRebalancesInMinutesOnceItsLandingsSettle(t *testing.T) {
	t.Parallel()
	took, plan := restart(t, true).run(70 * time.Minute)
	if took < 0 || took > 3*time.Minute {
		t.Fatalf("settling: took %v, owned %v, refused %v; want within 3 minutes", took, plan.Owned, plan.Refused)
	}
	took, plan = restart(t, false).run(70 * time.Minute)
	if took < InFlightWindow-5*time.Minute {
		t.Fatalf("earlier build: took %v, owned %v; want the hour waited out, the behaviour the settling replaces", took, plan.Owned)
	}
}

// A Worker joining a fleet that has run for hours gets its share of the
// count within a few minutes once its landings settle, however the Query
// Groups lie on the two it joins: the stable window, the rounds the batch
// takes, a period for the reports and a renewal, and where a round's
// landings must settle before the next fits, a period more (2m20s in eleven
// of the layouts below, 3m in one). Without the settling it depends on the
// layout: the count correction skips a Query Group that does not fit and
// moves the next, but the joining Worker's landings count at their peaks
// for the hour, and where enough of the largest come first in a round's
// candidates it is over the line before it has its share, and waits out
// the hour (one of the twelve below took 62 minutes). Each layout's time
// without the settling is logged, not asserted.
func TestAScaledOutFleetRebalancesInMinutesOnceItsLandingsSettle(t *testing.T) {
	t.Parallel()
	for layout := int64(1); layout <= 12; layout++ {
		took, plan := scaleOut(t, true, layout).run(70 * time.Minute)
		if took < 0 || took > 4*time.Minute || plan.Owned["c"]*100 < plan.Target*(100-rebalanceStopSpreadPercent) {
			t.Fatalf("layout %d: took %v, owned %v, target %d; want c at its share within 4 minutes", layout, took, plan.Owned, plan.Target)
		}
		before, _ := scaleOut(t, false, layout).run(70 * time.Minute)
		t.Logf("layout %d: %v settling, %v without", layout, took, before)
	}
}
