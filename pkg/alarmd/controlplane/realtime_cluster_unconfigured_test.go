// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package controlplane_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/controlplane"
)

// readyWith is the admission of ready workers all reading realtime input, each naming the clusters given, one of nil
// from before clusters were named.
func readyWith(clusters ...[]string) controlplane.RealtimeInputAdmission {
	admission := controlplane.RealtimeInputAdmission{Admitted: true, Known: true, BasereportAdmitted: true}
	for index, named := range clusters {
		if named != nil {
			admission.Clusters = append(admission.Clusters, controlplane.RealtimeClustersReport{
				Worker: "worker-" + string(rune('a'+index)), Clusters: named})
		}
	}
	return admission
}

// notesOf are the details of the latest round's notes for reason.
func (rig *noneReadyRig) notesOf(reason string) []string {
	rig.t.Helper()
	audit, err := rig.repository.LoadLatestAudit(rig.ctx)
	if err != nil {
		rig.t.Fatal(err)
	}
	var details []string
	for _, disposition := range audit.Dispositions {
		if disposition.Reason == reason {
			details = append(details, disposition.Detail)
		}
	}
	return details
}

// An item whose channel is on a Kafka cluster some ready worker is not configured with is polled, saying which cluster
// and which workers: such a worker would hold no reader for it. One naming no clusters - of a release before they were
// named - holds nothing up.
func TestAnItemOnAClusterAReadyWorkerIsNotConfiguredWithIsPolled(t *testing.T) {
	inner, other := []string{"kafka-inner", "kafka-other"}, []string{"kafka-other"}
	for name, test := range map[string]struct {
		admission controlplane.RealtimeInputAdmission
		detail    string
	}{
		"every worker has it":            {readyWith(inner, inner), ""},
		"no worker names its clusters":   {readyWith(nil, nil), ""},
		"one has it, one names none":     {readyWith(inner, nil), ""},
		"one has it, one does not":       {readyWith(inner, other), "kafka cluster kafka-inner is not configured on workers: worker-b"},
		"none has it, one names none":    {readyWith(other, nil, other), "kafka cluster kafka-inner is not configured on any worker that names its clusters"},
		"a name that only begins as its": {readyWith([]string{"kafka-inner-2"}, inner), "kafka cluster kafka-inner is not configured on workers: worker-a"},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newNoneReadyRig(t)
			rig.admission = test.admission
			groups, _ := rig.settled(rig.reconciler)
			var want []string
			if test.detail != "" {
				want = []string{test.detail}
			}
			if got := rig.notesOf(controlplane.ReasonRealtimeClusterUnconfigured); readInProcess(groups) != (test.detail == "") ||
				!reflect.DeepEqual(got, want) {
				t.Fatalf("read in process %t, says %q; want %q", readInProcess(groups), got, want)
			}
		})
	}
}

// A round is built anew for the clusters its workers name only where that may change what it says: not for a worker
// replaced by its like, nor one more of them; for a cluster any gains or loses, and for which worker it is that lacks one.
func TestAWorkerReplacedByItsLikeBuildsNoRoundAnew(t *testing.T) {
	inner, other := []string{"kafka-inner", "kafka-other"}, []string{"kafka-other"}
	named := func(workers map[string][]string) string {
		admission := controlplane.RealtimeInputAdmission{Admitted: true, Known: true}
		for _, worker := range []string{"a", "b", "c"} {
			if clusters, ready := workers[worker]; ready {
				admission.Clusters = append(admission.Clusters, controlplane.RealtimeClustersReport{Worker: worker, Clusters: clusters})
			}
		}
		return controlplane.RealtimeInput{Admission: admission}.KeyForTest()
	}
	whole := named(map[string][]string{"a": inner, "b": inner})
	for name, test := range map[string]struct {
		workers map[string][]string
		anew    bool
	}{
		"one replaced":              {map[string][]string{"a": inner, "c": inner}, false},
		"one more":                  {map[string][]string{"a": inner, "b": inner, "c": inner}, false},
		"one loses a cluster":       {map[string][]string{"a": inner, "b": other}, true},
		"every one loses a cluster": {map[string][]string{"a": other, "b": other}, true},
	} {
		if got := named(test.workers); (got != whole) != test.anew {
			t.Errorf("%s: the round's key is %q after %q, want it another: %t", name, got, whole, test.anew)
		}
	}
	if named(map[string][]string{"a": inner, "b": other}) == named(map[string][]string{"a": other, "b": inner}) {
		t.Error("the round's key is the same whichever worker lacks the cluster, which its note names")
	}
}

// Workers replaced one at a time move an item between its two reads at most once, whichever way they are configured,
// and a moment with none of them ready moves it not at all: each move rewrites its Query Groups.
func TestWorkersReplacedOneAtATimeSwitchAnItemAtMostOnce(t *testing.T) {
	inner, other := []string{"kafka-inner", "kafka-other"}, []string{"kafka-other"}
	nobody := controlplane.RealtimeInputAdmission{}
	for name, test := range map[string]struct {
		rounds          []controlplane.RealtimeInputAdmission
		from, to        bool
		publishedAtMost int
	}{
		"the cluster added": {[]controlplane.RealtimeInputAdmission{readyWith(other, other, other), readyWith(inner, other, other), nobody,
			readyWith(inner, inner, other), readyWith(inner, inner), readyWith(inner, inner, inner)}, false, true, 1},
		"from a release naming none, the cluster never configured": {[]controlplane.RealtimeInputAdmission{readyWith(nil, nil, nil),
			readyWith(other, nil, nil), nobody, readyWith(other, other, nil), readyWith(other, other, other)}, true, false, 1},
		"from a release naming none, the cluster configured all along": {[]controlplane.RealtimeInputAdmission{readyWith(nil, nil, nil),
			readyWith(inner, nil, nil), nobody, readyWith(inner, inner, nil), readyWith(inner, inner, inner)}, true, true, 0},
		"back to a release naming none, the cluster configured": {[]controlplane.RealtimeInputAdmission{readyWith(inner, inner, inner),
			readyWith(nil, inner, inner), nobody, readyWith(nil, nil, inner), readyWith(nil, nil, nil)}, true, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newNoneReadyRig(t)
			rig.admission = test.rounds[0]
			groups, _ := rig.settled(rig.reconciler)
			if readInProcess(groups) != test.from {
				t.Fatalf("before: read in process %t, want %t", readInProcess(groups), test.from)
			}
			switches := 0
			for _, admission := range test.rounds[1:] {
				rig.admission = admission
				after, _ := rig.settled(rig.reconciler)
				if !reflect.DeepEqual(after, groups) {
					switches++
				}
				groups = after
			}
			if switches > test.publishedAtMost || readInProcess(groups) != test.to {
				t.Fatalf("%d changes of the Query Groups, read in process %t after; want at most %d and %t", switches,
					readInProcess(groups), test.publishedAtMost, test.to)
			}
		})
	}
}

// A Leader whose first rounds cannot read the channel records publishes what was published: that they are not read says
// nothing of what they hold. Its rounds that read them find nothing to change, and records that are gone - read, and
// none - have the item polled as before.
func TestANewLeaderNotYetReadingTheChannelRecordsKeepsWhatWasPublished(t *testing.T) {
	rig := newNoneReadyRig(t)
	rig.admission = readyWith([]string{"kafka-inner"})
	groups, _ := rig.settled(rig.reconciler)
	if !readInProcess(groups) {
		t.Fatal("fixture: polled, want it read in process")
	}
	next := rig.nextLeader()
	records := rig.input
	configure := func(edit func(*controlplane.RealtimeInput)) {
		if err := next.ConfigureRealtimeInput(func(ctx context.Context) controlplane.RealtimeInput {
			input := records(ctx)
			input.Admission = rig.admission
			edit(&input)
			return input
		}); err != nil {
			t.Fatal(err)
		}
	}
	unread := func(input *controlplane.RealtimeInput) { input.Channels, input.ChannelsUnread = nil, true }
	for _, step := range []struct {
		name      string
		admission controlplane.RealtimeInputAdmission
		edit      func(*controlplane.RealtimeInput)
	}{
		{"the records not read", rig.admission, unread},
		{"nor a worker ready", controlplane.RealtimeInputAdmission{}, unread},
		{"the records read", rig.admission, func(*controlplane.RealtimeInput) {}},
	} {
		rig.admission = step.admission
		configure(step.edit)
		if kept, published := rig.settled(next); published != 0 || !reflect.DeepEqual(kept, groups) {
			t.Fatalf("%s: %d publications, read in process %t; want the Query Groups as they were", step.name, published, readInProcess(kept))
		}
	}
	configure(func(input *controlplane.RealtimeInput) { input.Channels = nil })
	if gone, published := rig.settled(next); readInProcess(gone) || published != 1 {
		t.Fatalf("the records gone: read in process %t after %d publications, want it polled after one", readInProcess(gone), published)
	}
	// Published polled, an item stays so while they are not read, and says what it waits for.
	next = rig.nextLeader()
	configure(unread)
	if polled, _ := rig.settled(next); readInProcess(polled) {
		t.Fatal("published polled, the records not read: read in process")
	}
	if got := rig.notesOf(controlplane.ReasonRealtimeChannelAbsent); !reflect.DeepEqual(got, []string{"the channel records are not read yet"}) {
		t.Fatalf("it says %q, want that the records are not read yet", got)
	}
}
