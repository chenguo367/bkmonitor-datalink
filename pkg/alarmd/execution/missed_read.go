// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package execution

import (
	"context"
	"time"
)

// KeptRead is a later read of one Slot's frozen physical queries, kept for a
// supplement of the Slot: the series of each query that the supplement is
// to evaluate, as the provider delivered them.
//
// It is what a supplement runs on instead of a query. The supplement is
// decided from the same read that found its series late, so the query
// service is asked once for both, and the read is replayed through the same
// series admission a first read goes through.
type KeptRead interface {
	// Replay delivers the kept series of one physical query, in the order
	// they were read, and returns the query's completion restated for what
	// it delivered: its delivery accumulated over those series alone, or
	// empty when it kept none. An error means the query was not kept.
	Replay(ctx context.Context, spec PhysicalQuerySpec, sink ProviderSeriesSink) (ProviderCompletion, error)
	// Keeps says whether the read holds the physical query of digest.
	Keeps(digest PhysicalQueryDigest) bool
}

type keptReadKey struct{}

// WithKeptRead gives a supplement execution the read it runs on.
func WithKeptRead(ctx context.Context, read KeptRead) context.Context {
	return context.WithValue(ctx, keptReadKey{}, read)
}

// KeptReadOf is the read WithKeptRead gave ctx, if any.
func KeptReadOf(ctx context.Context) (KeptRead, bool) {
	read, found := ctx.Value(keptReadKey{}).(KeptRead)
	return read, found && read != nil
}

// MissedReadMost is how long a round waits for the read of its missed ones at
// most, their permits' wait included: how late its own alerts are for it.
const MissedReadMost = 30 * time.Second

// MissedRoundReader asks a round's missed rounds again (018): one read of the
// round's own queries over the ranges of all of them, split between them.
type MissedRoundReader interface {
	// ReadMissedRounds reads request's rounds and returns what became of
	// each, in their order. It never fails the round it is asked for: a
	// round it could not read says why by its outcome.
	ReadMissedRounds(ctx context.Context, request MissedReadRequest) MissedRead
}

// MissedReadRequest is the missed rounds a round answered asks for again
// before it is judged.
type MissedReadRequest struct {
	// Contract is the round answered, and AttemptNo its attempt.
	Contract  FrozenExecutionContractRef
	AttemptNo uint32
	// Slice is the slice of the Query Group's series the round's read was of.
	Slice InputSlice
	// Rounds is the missed rounds, oldest first.
	Rounds []FrozenExecutionContractRef
	// AnsweredMillis is how long the slowest of the round's own queries took,
	// and AnsweredSeries the most series one of them was answered with: what
	// the time and the size of asking for the missed ones are estimated from.
	AnsweredMillis uint64
	AnsweredSeries uint64
	// Until is when the last of the missed rounds has to be judged by, and
	// RoundTime what judging one of them takes: the read is to be back that
	// long before Until for each round it asks for, and within MissedReadMost.
	Until     time.Time
	RoundTime time.Duration
	// Room takes the memory what is read holds; nil takes none.
	Room MissedReadRoom
}

// MissedReadRoom is the memory missed rounds' answers may hold beside the
// round they are asked for with.
type MissedReadRoom interface {
	// Take holds bytes more, and is false, holding none, when they do not fit.
	Take(bytes uint64) bool
	// Give gives bytes taken back.
	Give(bytes uint64)
}

// MissedRead is what asking for missed rounds came to.
type MissedRead struct {
	// Rounds is what became of each round asked for, in the request's order.
	Rounds []MissedRoundRead
	// Queries is how many physical queries were sent, Waited how long they
	// waited for a permit and Took how long the slowest ran.
	Queries int
	Waited  time.Duration
	Took    time.Duration
	// Failure is what a query failed for, empty when none did, and TraceID
	// the trace a query was sent under, for the provider's own record of it.
	Failure string
	TraceID string
}

// MissedRoundRead is one missed round's: the read its supplement runs on, or
// the outcome that ends it without one.
type MissedRoundRead struct {
	Read    KeptRead
	Outcome ReaskOutcome
	// WithoutInput says an input other than the primary was not read: the
	// round is judged without it, as a round is whose own read of it failed.
	WithoutInput bool
	// Release gives back what the read still holds of the room, whatever of
	// it was replayed; nil without a read.
	Release func()
}
