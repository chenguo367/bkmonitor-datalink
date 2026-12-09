// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License.

package scheduler

import (
	"testing"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/ownership"
)

// settleRig is a Leader term an hour and more old over two Workers, a and
// b, each with a pool of 10,000: every Query Group has run where it is, and
// nothing is landing. move then sends one of a's to b.
type settleRig struct {
	now    time.Time
	ledger *CostLedger
	owners map[execution.QueryGroupIdentity]string
}

func newSettleRig(t *testing.T) *settleRig {
	t.Helper()
	rig := &settleRig{now: time.Unix(1_700_000_000, 0), owners: map[execution.QueryGroupIdentity]string{"q": "a", "a-1": "a", "b-1": "b"}}
	rig.ledger = NewCostLedger(func() time.Time { return rig.now })
	rig.ledger.Record("a", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 100}, {QueryGroup: "a-1", RetainedBytesPeak: 10}})
	rig.ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "b-1", RetainedBytesPeak: 10}})
	rig.ledger.Lead(1)
	records := map[execution.QueryGroupIdentity]ownership.AssignmentRecord{}
	for queryGroup, owner := range rig.owners {
		records[queryGroup] = ownership.AssignmentRecord{QueryGroup: queryGroup, DesiredWorkerID: owner, AssignedAt: rig.now.Add(-3 * time.Hour)}
	}
	rig.ledger.Settle(records)
	rig.ledger.Retain(rig.owners)
	rig.now = rig.now.Add(InFlightWindow + time.Minute)
	rig.ledger.Retain(rig.owners)
	return rig
}

// move sends q from a to b, as a round's final owners retained.
func (rig *settleRig) move() {
	rig.owners["q"] = "b"
	rig.ledger.Retain(rig.owners)
}

// registration is a Worker's registration renewed with expires as its
// stamp, a high-water of high and settling bytes as it reports them (nil:
// a Worker of an earlier build).
func settleWorker(id string, expires time.Time, high uint64, settling *uint64) ownership.WorkerRegistration {
	worker := occupancyWorker(id, 10_000, high, 0, expires)
	worker.Load.RetainedHigh.SettlingBytes = settling
	return worker
}

func bytesOf(value uint64) *uint64 { return &value }

// b's occupancy and its parts, read for a round at at over b's registration.
func (rig *settleRig) occupancy(t *testing.T, b ownership.WorkerRegistration, at time.Time) (uint64, OccupancyParts) {
	t.Helper()
	a := settleWorker("a", at.Add(time.Hour), 500, bytesOf(0))
	readings := rig.ledger.ReadingsAt(rig.owners, []ownership.WorkerRegistration{a, b}, at)
	return readings.Occupancy["b"], readings.Parts["b"]
}

// A landing, in order: counted at its full peak before b reports it, and
// after b reports it until b writes a registration after the report; from
// that registration, while b has held it less than a period, at b's own
// report in b's settling bytes and the rest of its peak as landing - its
// peak in all; past the period, at what its peak is past b's report, b's
// high-water holding the rest; past the hour, not at all.
func TestALandingSettlesOnTheHoldersNextRegistrationAndKeepsWhatItsPeakIsPast(t *testing.T) {
	rig := newSettleRig(t)
	rig.move()
	start := rig.now
	expires := start.Add(time.Minute)
	b := settleWorker("b", expires, 300, bytesOf(0))

	rig.now = start.Add(5 * time.Second)
	if occupancy, part := rig.occupancy(t, b, rig.now); occupancy != 300+100 || part.ArrivingBytes != 100 || part.Settled != 0 {
		t.Fatalf("before b reports it: occupancy %d parts %+v, want the full 100 landing", occupancy, part)
	}

	// b reports it at 60, below the 100 a read; the registration the round
	// reads is b's earlier one, which may have been written before the
	// report: the landing takes its stamp and stays in full.
	rig.now = start.Add(20 * time.Second)
	rig.ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 60}})
	rig.now = start.Add(25 * time.Second)
	if occupancy, part := rig.occupancy(t, b, rig.now); occupancy != 300+100 || part.ArrivingBytes != 100 {
		t.Fatalf("reported, no newer registration: occupancy %d parts %+v, want the full 100 still", occupancy, part)
	}
	// The same registration read again settles nothing, and a registration
	// carrying b's report already only adds to it: more, never less.
	rig.now = start.Add(30 * time.Second)
	early := settleWorker("b", expires, 300, bytesOf(60))
	if occupancy, part := rig.occupancy(t, early, rig.now); occupancy != 300+60+100 || part.ArrivingBytes != 100 {
		t.Fatalf("the same stamp again: occupancy %d parts %+v, want the full 100 beside b's 60", occupancy, part)
	}

	// b renews: the registration was written after the report, and b has
	// held q less than its period, so q is in b's settling bytes at 60.
	expires = expires.Add(10 * time.Second)
	b = settleWorker("b", expires, 300, bytesOf(60))
	rig.now = start.Add(35 * time.Second)
	if occupancy, part := rig.occupancy(t, b, rig.now); occupancy != 300+60+40 || part.ArrivingBytes != 40 || part.Settled != 1 {
		t.Fatalf("settled within the period: occupancy %d parts %+v, want b's 60 settling and 40 landing, 100 in all", occupancy, part)
	}

	// Past the period: b's high-water has q's runs, and only the 40 its
	// peak is past b's report stays.
	expires = expires.Add(time.Minute)
	b = settleWorker("b", expires, 360, bytesOf(0))
	rig.now = start.Add(2 * time.Minute)
	if occupancy, part := rig.occupancy(t, b, rig.now); occupancy != 360+40 || part.ArrivingBytes != 40 {
		t.Fatalf("past the period: occupancy %d parts %+v, want the high-water and the 40", occupancy, part)
	}

	// The hour out, the round's owners retained: nothing is landing.
	rig.now = start.Add(InFlightWindow + time.Second)
	rig.ledger.Retain(rig.owners)
	b = settleWorker("b", rig.now.Add(time.Minute), 360, bytesOf(0))
	if occupancy, part := rig.occupancy(t, b, rig.now); occupancy != 360 || part.ArrivingBytes != 0 || part.Arriving != 0 {
		t.Fatalf("the hour out: occupancy %d parts %+v, want the high-water alone", occupancy, part)
	}
}

// A report the Leader received after the round's workers were listed is
// not settled against that round's registration: the stamp is taken by a
// round that listed them after the report, and only a registration newer
// than that one settles it.
func TestAReportAfterTheListingWaitsForTheNextRoundsStamp(t *testing.T) {
	rig := newSettleRig(t)
	rig.move()
	start := rig.now
	rig.now = start.Add(20 * time.Second)
	rig.ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 60}})
	listed := start.Add(15 * time.Second)
	first := settleWorker("b", start.Add(time.Minute), 300, bytesOf(60))
	if _, part := rig.occupancy(t, first, listed); part.ArrivingBytes != 100 {
		t.Fatalf("listed before the report: parts %+v, want the full 100", part)
	}
	second := settleWorker("b", start.Add(70*time.Second), 300, bytesOf(60))
	rig.now = start.Add(25 * time.Second)
	if _, part := rig.occupancy(t, second, rig.now); part.ArrivingBytes != 100 || part.Settled != 0 {
		t.Fatalf("the first round after the report takes the stamp: parts %+v, want the full 100", part)
	}
	third := settleWorker("b", start.Add(80*time.Second), 300, bytesOf(60))
	rig.now = start.Add(35 * time.Second)
	if _, part := rig.occupancy(t, third, rig.now); part.ArrivingBytes != 40 || part.Settled != 1 {
		t.Fatalf("a newer registration: parts %+v, want 40 past b's report", part)
	}
}

// A Worker of an earlier build reports no settling bytes: its landings
// count in full for the hour, whatever it reports and renews.
func TestALandingOnAWorkerThatReportsNoSettlingCountsInFullForTheHour(t *testing.T) {
	rig := newSettleRig(t)
	rig.move()
	start := rig.now
	rig.now = start.Add(20 * time.Second)
	rig.ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 60}})
	for step := 1; step <= 6; step++ {
		rig.now = start.Add(time.Duration(step) * 10 * time.Minute)
		old := settleWorker("b", rig.now.Add(time.Minute), 300, nil)
		if occupancy, part := rig.occupancy(t, old, rig.now.Add(-time.Second)); occupancy != 300+100 || part.ArrivingBytes != 100 {
			t.Fatalf("%v in: occupancy %d parts %+v, want the full 100", rig.now.Sub(start), occupancy, part)
		}
	}
}

// A holder that reports the Query Group at or above the peak it landed at
// leaves nothing of the landing once settled.
func TestALandingTheHolderReportsAtItsPeakOrMoreSettlesToNothing(t *testing.T) {
	rig := newSettleRig(t)
	rig.move()
	start := rig.now
	rig.now = start.Add(20 * time.Second)
	rig.ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 150}})
	rig.now = start.Add(25 * time.Second)
	rig.occupancy(t, settleWorker("b", start.Add(time.Minute), 300, bytesOf(150)), rig.now)
	rig.now = start.Add(35 * time.Second)
	if occupancy, part := rig.occupancy(t, settleWorker("b", start.Add(70*time.Second), 300, bytesOf(150)), rig.now); occupancy != 300+150 ||
		part.ArrivingBytes != 0 || part.Settled != 1 {
		t.Fatalf("reported at 150 over a landing of 100: occupancy %d parts %+v, want b's own 150 and nothing landing", occupancy, part)
	}
}

// A new term rebuilds a landing from its record with the holder's reading
// as its peak - the previous holder is not on the record - and it settles
// the same way: here to nothing, the reading being the holder's own.
func TestARebuiltLandingTakesTheHoldersReadingAndSettles(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	ledger := NewCostLedger(func() time.Time { return now })
	owners := map[execution.QueryGroupIdentity]string{"q": "b"}
	ledger.Record("b", []QueryGroupCostReport{{QueryGroup: "q", RetainedBytesPeak: 80}})
	ledger.Lead(2)
	ledger.Settle(map[execution.QueryGroupIdentity]ownership.AssignmentRecord{
		"q": {QueryGroup: "q", DesiredWorkerID: "b", AssignedAt: now.Add(-10 * time.Minute)},
	})
	now = now.Add(5 * time.Second)
	read := func(expires time.Time) OccupancyParts {
		return ledger.ReadingsAt(owners, []ownership.WorkerRegistration{settleWorker("b", expires, 300, bytesOf(0))}, now).Parts["b"]
	}
	if part := read(now.Add(time.Minute)); part.ArrivingBytes != 80 {
		t.Fatalf("rebuilt: parts %+v, want the holder's 80 landing", part)
	}
	now = now.Add(10 * time.Second)
	if part := read(now.Add(time.Minute)); part.ArrivingBytes != 0 || part.Settled != 1 {
		t.Fatalf("after a newer registration: parts %+v, want nothing past the holder's own reading", part)
	}
}
