// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package main

import (
	"context"
	"sync"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/controlplane"
)

// realtimeInputRound is what each source round reads of the realtime input
// (016 section 5.4): the channel records, read with the strategies from the
// strategy cache, and the admission. The admission is the capability gate's
// (016 section 7), which reads the workers' declarations and is not wired
// yet, so every round leaves it closed and reads every REAL_TIME item polled,
// noted with why.
//
// A read that fails, or a hash of a schema this build does not read, keeps
// the records the last good read returned rather than reading every table as
// having none: one failed read would otherwise move every item that is read
// in process back to being polled for a round. A hash that is gone is no
// records.
type realtimeInputRound struct {
	reader controlplane.RealtimeChannelsHashReader
	prefix string

	mu       sync.Mutex
	channels map[controlplane.RealtimeChannelKey]controlplane.RealtimeChannel
}

func newRealtimeInputRound(reader controlplane.RealtimeChannelsHashReader, prefix string) *realtimeInputRound {
	return &realtimeInputRound{reader: reader, prefix: prefix}
}

func (round *realtimeInputRound) read(ctx context.Context) controlplane.RealtimeInput {
	read, err := controlplane.ReadRealtimeChannels(ctx, round.reader, round.prefix)
	round.mu.Lock()
	defer round.mu.Unlock()
	switch {
	case err == nil && read.Result == controlplane.RealtimeChannelsOK:
		round.channels = read.Channels
	case err == nil && read.Result == controlplane.RealtimeChannelsAbsent:
		round.channels = nil
	}
	return controlplane.RealtimeInput{Channels: round.channels}
}
