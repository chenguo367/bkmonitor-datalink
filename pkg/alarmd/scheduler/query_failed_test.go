// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Every attempt at a Slot after one that ended for a reason a later read may
// answer says so, the one that gives it up among them; the next Slot's do
// not. An attempt that failed for anything else says nothing.
func TestARequestSaysAnAttemptAtItsSlotFailedAQuery(t *testing.T) {
	for _, test := range []struct {
		name string
		errs []error
		want []bool
	}{
		{"timed out, then failed another way", []error{context.DeadlineExceeded, errors.New("other")}, []bool{false, true, true, false}},
		{"failed another way", []error{errors.New("other"), errors.New("other")}, []bool{false, false, false, false}},
	} {
		clock := newMutableClock(time.Unix(102, 0))
		runner, executor, _ := newShareRunner(t, clock, test.errs...)
		for range test.want {
			_, _, _ = runner.RunOne(context.Background())
			clock.Advance(testRecoveryLimits().RetryMaxDelay)
		}
		if len(executor.requests) != len(test.want) {
			t.Fatalf("%s: %d attempts, want %d", test.name, len(executor.requests), len(test.want))
		}
		for index, request := range executor.requests {
			if request.QueryFailed != test.want[index] {
				t.Errorf("%s: attempt %d says %t, want %t", test.name, index+1, request.QueryFailed, test.want[index])
			}
		}
	}
}
