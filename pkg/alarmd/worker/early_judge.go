// Tencent is pleased to support the open source community by making
// 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
// Copyright (C) 2017-2026 Tencent. All rights reserved.
// Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at http://opensource.org/licenses/MIT
// Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
// an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/access"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/contract"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/evaluation"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/execution"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/observability"
	"github.com/TencentBlueKing/bkmonitor-datalink/pkg/alarmd/realtimeperiod"
)

// EarlyEvaluator judges a series' record early on the request its period's
// Slot evaluates it by (evaluation.Evaluator's JudgeEarly).
type EarlyEvaluator interface {
	JudgeEarly(ctx context.Context, request execution.EvaluationRequest, open []int64) (evaluation.EarlyJudgement, error)
}

// EarlyDelivery delivers an early point as its period's Slot is delivered
// the period (realtimeperiod.Source's DeliverEarly).
type EarlyDelivery interface {
	DeliverEarly(ctx context.Context, contractRef execution.FrozenExecutionContractRef, frozen access.FrozenPlan,
		point realtimeperiod.EarlyPoint, consumer execution.QueryExecutionConsumer) (execution.QueryExecutionCompletion, error)
}

// EarlyFrozenPlans is the Slot that reads a group's period starting at
// periodStart, as its Runner would freeze it now: its evaluation time,
// contract and frozen Plan (realtimeperiod.FrozenPlanOfPeriod over the
// group's Runner). realtimeperiod.ErrPeriodSlotMoved when the Slot moved
// between the two reads of it.
type EarlyFrozenPlans func(ctx context.Context, queryGroup execution.QueryGroupIdentity, periodStart int64) (
	execution.EvaluationTime, execution.FrozenExecutionContractRef, access.FrozenPlan, error)

// EarlyJudgeConfig is what an early judge judges by: the evaluator, the
// delivery of a point, the Slot of its period, and the clock its effective
// time is decided at.
type EarlyJudgeConfig struct {
	Evaluator   EarlyEvaluator
	Delivery    EarlyDelivery
	FrozenPlans EarlyFrozenPlans
	// Now is the decision's clock; zero is time.Now.
	Now func() time.Time
}

// EarlyJudge judges a realtime point's record early on the request its
// period's Slot evaluates the series by (016 B5 4b): the point delivered as
// the Slot is delivered the period, its inputs built, its State and the
// group's markers read, its activation judged and its effective time
// decided by the code the Slot's stream builds, reads and decides by. It
// writes nothing: State and markers are read without a witness.
type EarlyJudge struct {
	coordinator *SlotExecutionCoordinator
	config      EarlyJudgeConfig

	mu sync.Mutex
	// frozen is the Slot of each group's period, read once a period: kept
	// while the period is the group's latest asked of, let go of as a later
	// one is.
	frozen map[execution.QueryGroupIdentity]earlyPeriodSlot
}

// earlyPeriodSlot is the Slot that reads one period of a group.
type earlyPeriodSlot struct {
	start    int64
	contract execution.FrozenExecutionContractRef
	plan     access.FrozenPlan
}

var _ realtimeperiod.EarlyJudge = (*EarlyJudge)(nil)

// NewEarlyJudge is coordinator's early judge: its ports are the ones the
// judgement reads by.
func NewEarlyJudge(coordinator *SlotExecutionCoordinator, config EarlyJudgeConfig) (*EarlyJudge, error) {
	if coordinator == nil || config.Evaluator == nil || config.Delivery == nil || config.FrozenPlans == nil {
		return nil, errors.New("alarmd worker: an early judge judges by its coordinator, evaluator, delivery and frozen Plans")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	return &EarlyJudge{coordinator: coordinator, config: config, frozen: make(map[execution.QueryGroupIdentity]earlyPeriodSlot)}, nil
}

// earlyNotWritten is a verdict writing nothing, for reason.
func earlyNotWritten(reason string) realtimeperiod.EarlyVerdict {
	return realtimeperiod.EarlyVerdict{NotWritten: reason}
}

// JudgeEarly judges request's point. A Plan the period's Slot is not frozen
// with as the point was judged - another revision of its Levels' detection,
// not due, or the Slot moved - is plan_revised; an activation the Slot would
// write nothing under, or no event, activation_not_settled; a State that
// cannot be read, state_unread; a series the delivery admits no record of,
// not_admitted; one the Slot applied already, slot_applied; a result that
// turns on an open period, deferred_open_period. Anything else that cannot
// be judged is an error.
func (judge *EarlyJudge) JudgeEarly(ctx context.Context, request realtimeperiod.EarlyRequest) (realtimeperiod.EarlyVerdict, error) {
	point := request.Point
	slot, err := judge.periodSlot(ctx, point.QueryGroup, point.PeriodStart)
	if errors.Is(err, realtimeperiod.ErrPeriodSlotMoved) {
		return earlyNotWritten(observability.RealtimeEarlyPlanRevised), nil
	}
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	read := &earlyRead{judge: judge, plan: point.Plan, series: execution.SeriesIdentityDigest(request.Record.DimensionIdentity.Digest)}
	completion, err := judge.config.Delivery.DeliverEarly(ctx, slot.contract, slot.plan, point, read)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	header := read.header
	due, found := duePlanOf(header.DuePlans, point.Plan)
	if !found {
		return earlyNotWritten(observability.RealtimeEarlyPlanRevised), nil
	}
	revision, err := realtimeperiod.HeldRevision(due.CompiledPlan)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	if revision != point.Held.Revision {
		return earlyNotWritten(observability.RealtimeEarlyPlanRevised), nil
	}
	// No record of the series admitted - access leaves out a record its
	// targets or groups as resolved now do not take, and the period's Slot
	// writes nothing for it either. Its inputs would be built from the
	// completion's EMPTY templates alone, as a series absent from the
	// period's.
	if len(read.streamed) == 0 {
		return earlyNotWritten(observability.RealtimeEarlyNotAdmitted), nil
	}
	evaluationTime := header.Contract.Slot.EvaluationTime
	physical := classifiedPhysicalCompletions(completion.PhysicalQueries)
	completionBindings, err := checkedCompletionBindings(&read.prepared, evaluationTime, physical, completion.CompletionBindings, nil)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	reader := seriesInputReader{prepared: &read.prepared, streamed: read.streamed, evaluation: evaluationTime, attemptNo: read.attemptNo}
	// Its streamed bindings whole against a query read short of whole are
	// not an exact set: the builder refuses them, the Slot having made them
	// PARTIAL as it settled them (complete).
	inputs, err := reader.seriesInputs(due, read.series, physical, completionBindings, completion.PhysicalQueries)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	var bindings []execution.NamedInputBinding
	for _, input := range inputs {
		bindings = append(bindings, input.Inputs...)
	}
	if len(inputs) == 0 || len(primaryIncompleteIn(bindings)) != 0 {
		return realtimeperiod.EarlyVerdict{}, errors.New("alarmd worker: an early point's inputs are not whole")
	}
	ports := judge.coordinator.ports
	settled, err := judge.activationSettled(ctx, header, due)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	if !settled.settled {
		return earlyNotWritten(observability.RealtimeEarlyActivationNotSettled), nil
	}
	item, err := seriesStateItem(header.Contract, due, read.series, false)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	stateRequest := execution.StatePreflightRequest{Contract: header.Contract, Items: []execution.StatePreflightItem{item}, Unwitnessed: true}
	loaded, err := ports.State.LoadRuntime(ctx, stateRequest)
	if err == nil {
		loaded, err = execution.ClassifyStatePreflight(stateRequest, loaded)
	}
	if err != nil || len(loaded.Items) != 1 || loaded.Items[0].Status == execution.StateRetryableIO ||
		loaded.Items[0].Status == execution.StateDeterministicInvalid {
		return earlyNotWritten(observability.RealtimeEarlyStateUnread), nil
	}
	view, _ := carryHistory(due, loaded.Items[0])
	if execution.SupersededBy(view.PersistedApplyVersion, item.ApplyVersion) || view.VersionComparison == execution.ApplyVersionEqual {
		// The period's Slot applied the series already, and wrote its event.
		return earlyNotWritten(observability.RealtimeEarlySlotApplied), nil
	}
	// Prepared as the Slot's stream prepares them as it begins, and judged
	// again at the decision as it judges them for each series.
	decision := judge.config.Now().Unix()
	effective, err := PrepareEffectiveTimeFacts(ctx, header, ports.EffectiveTime, decision)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, fmt.Errorf("alarmd worker: prepare an early point's EffectiveTime facts: %w", err)
	}
	evaluationHeader, _, err := seriesEvaluationHeader(ctx, header, ports.EffectiveTime, effective, decision,
		[]execution.StatePreflightItem{item}, inputs[0].Kind)
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	for _, binding := range bindings {
		if binding.Dataset != nil {
			if _, err := binding.Dataset.MaterializeRecordIDs(); err != nil {
				return realtimeperiod.EarlyVerdict{}, fmt.Errorf("alarmd worker: derive an early point's record ids: %w", err)
			}
		}
	}
	evaluated := seriesRequest(evaluationHeader, inputs, execution.StatePreflightResult{Items: []execution.RuntimeStateView{view}},
		settled.gaps, read.hostOverlay, primaryNamedOutputs(completionNamedOutputs(completion), inputs))
	judged, err := judge.config.Evaluator.JudgeEarly(ctx, evaluated, openNotCommitted(request.Open, view))
	if err != nil {
		return realtimeperiod.EarlyVerdict{}, err
	}
	switch judged.Result {
	case evaluation.EarlyAbnormal:
		event, err := earlyAbnormalEvent(judged.Plan)
		if err != nil {
			return realtimeperiod.EarlyVerdict{}, err
		}
		return realtimeperiod.EarlyVerdict{Event: &event}, nil
	case evaluation.EarlyDeferredOpenPeriod:
		return earlyNotWritten(observability.RealtimeEarlyDeferredOpenPeriod), nil
	case evaluation.EarlyNotAbnormal:
		return earlyNotWritten(observability.RealtimeEarlyNotAbnormal), nil
	default:
		return realtimeperiod.EarlyVerdict{}, fmt.Errorf("alarmd worker: an early judgement came to %q", judged.Result)
	}
}

// periodSlot is the Slot that reads the group's period starting at start:
// read once a period, the group's latest asked of kept.
func (judge *EarlyJudge) periodSlot(ctx context.Context, queryGroup execution.QueryGroupIdentity, start int64) (earlyPeriodSlot, error) {
	judge.mu.Lock()
	slot, kept := judge.frozen[queryGroup]
	judge.mu.Unlock()
	if kept && slot.start == start {
		return slot, nil
	}
	_, contractRef, frozen, err := judge.config.FrozenPlans(ctx, queryGroup, start)
	if err != nil {
		return earlyPeriodSlot{}, err
	}
	slot = earlyPeriodSlot{start: start, contract: contractRef, plan: frozen}
	judge.mu.Lock()
	if kept := judge.frozen[queryGroup]; kept.start <= start {
		judge.frozen[queryGroup] = slot
	}
	judge.mu.Unlock()
	return slot, nil
}

// earlySettlement is whether a Plan's activation lets its Slot write it and
// its events, with the group's markers it was judged against.
type earlySettlement struct {
	settled bool
	gaps    execution.GapLoadResult
}

// activationSettled judges due's activation as the Slot does before it
// writes (readSlotActivations, judgeForced): an activation moved from the
// one frozen writes nothing; one forcing the Plan to warm up, short of its
// marker, writes no event. No forced Plan is judged first-seen: that reads
// the State of every series of the Plan (firstSeenPrepass), which one point
// cannot; a Plan the Slot would judge first-seen only goes without its
// early event, and none is written wrongly. The markers are the group's,
// read without a witness, as the Slot's stream reads them (loadGaps).
func (judge *EarlyJudge) activationSettled(ctx context.Context, header execution.InternalExecutionHeader,
	due execution.DuePlan) (earlySettlement, error) {
	plans := []execution.DuePlan{due}
	activations, err := judge.coordinator.loadActivations(ctx, duePlanActivationRequest(header.Contract, plans))
	if err != nil {
		return earlySettlement{}, err
	}
	changed, _ := changedDuePlanActivations(plans, activations)
	if len(changed) != 0 {
		return earlySettlement{}, nil
	}
	items, err := gapPreflightForHeader(header)
	if err != nil {
		return earlySettlement{}, err
	}
	gapRequest := execution.GapLoadRequest{Contract: header.Contract, Items: items}
	gaps, err := judge.coordinator.ports.GapGuard.LoadGaps(ctx, gapRequest)
	if err == nil {
		err = execution.ValidateGapLoad(gapRequest, gaps)
	}
	if err != nil {
		return earlySettlement{}, err
	}
	forced := unsatisfiedForcedWarmingActivations(activations, gaps, changed)
	if still, _ := firstSeenActivations(forced, gaps, nil); len(still.Facts) != 0 {
		return earlySettlement{}, nil
	}
	return earlySettlement{settled: true, gaps: gaps}, nil
}

// duePlanOf is the due Plan of identity among plans.
func duePlanOf(plans []execution.DuePlan, identity execution.PlanIdentity) (execution.DuePlan, bool) {
	for _, due := range plans {
		if due.Identity == identity {
			return due, true
		}
	}
	return execution.DuePlan{}, false
}

// completionNamedOutputs is a completion's named-output tables by query, as
// the Slot keeps them (complete).
func completionNamedOutputs(completion execution.QueryExecutionCompletion) map[execution.PhysicalQueryDigest]*execution.NamedOutputRecords {
	var tables map[execution.PhysicalQueryDigest]*execution.NamedOutputRecords
	for _, query := range completion.PhysicalQueries {
		if query.NamedOutputs != nil {
			if tables == nil {
				tables = make(map[execution.PhysicalQueryDigest]*execution.NamedOutputRecords)
			}
			tables[query.PhysicalQuery] = query.NamedOutputs
		}
	}
	return tables
}

// openNotCommitted is open less the periods the series' State holds a
// point of: committed since the writer asked.
func openNotCommitted(open []int64, view execution.RuntimeStateView) []int64 {
	var still []int64
	for _, start := range open {
		committed := false
		for _, point := range view.History {
			committed = committed || point.SourceTime == start
		}
		if !committed {
			still = append(still, start)
		}
	}
	return still
}

// earlyAbnormalEvent is the one ABNORMAL event an early judgement wrote.
func earlyAbnormalEvent(plan execution.PlanEvaluationResult) (contract.TriggerEventV1, error) {
	var found []contract.TriggerEventV1
	for _, state := range plan.StateResults {
		for _, event := range state.Events {
			if event.EventKind == contract.TriggerEventAbnormal {
				found = append(found, event)
			}
		}
	}
	if len(found) != 1 {
		return contract.TriggerEventV1{}, fmt.Errorf("alarmd worker: an early judgement wrote %d ABNORMAL events", len(found))
	}
	return found[0], nil
}

// earlyRead is the delivery of an early point, as the Slot's stream takes
// its period's (Begin, ConsumeSeries): the header and its named-input
// index, its Plans' targets and groups resolved, and the bindings of the
// point's series streamed.
type earlyRead struct {
	judge       *EarlyJudge
	plan        execution.PlanIdentity
	series      execution.SeriesIdentityDigest
	began       bool
	header      execution.InternalExecutionHeader
	prepared    preparedNamedInputIndex
	targets     execution.TargetMemberships
	scopeGroups execution.ScopeGroupMemberships
	streamed    map[streamedInputKey]streamedInput
	attemptNo   uint32
	hostOverlay map[string]json.RawMessage
}

func (read *earlyRead) Begin(ctx context.Context, header execution.InternalExecutionHeader) error {
	if read.began {
		return errors.New("alarmd worker: an early point's delivery began more than once")
	}
	prepared, err := namedInputIndexOf(header)
	if err != nil {
		return err
	}
	ports := read.judge.coordinator.ports
	read.began, read.header, read.prepared = true, header, prepared
	read.targets = targetMemberships(resolvedTargetPlans(ctx, ports.Targets, header, nil))
	read.scopeGroups = resolvedScopeGroups(ctx, ports.ScopeGroups, header, nil)
	read.streamed = make(map[streamedInputKey]streamedInput)
	return nil
}

func (read *earlyRead) ConsumeSeries(_ context.Context, batch execution.SeriesExecutionBatch) error {
	if !read.began {
		return errors.New("alarmd worker: an early point's series came before its delivery began")
	}
	series, err := validSeriesBatch(&read.prepared, read.header.Contract.Slot.EvaluationTime, batch)
	if err != nil {
		return fmt.Errorf("alarmd worker: invalid series batch: %w", err)
	}
	if series != read.series {
		return nil
	}
	for _, binding := range batch.Inputs {
		key := streamedInputKey{consumer: binding.Consumer, series: series, requirement: binding.RequirementID}
		if _, duplicate := read.streamed[key]; duplicate {
			return errors.New("alarmd worker: an early point's series repeats a named input")
		}
		shared := binding
		read.streamed[key] = streamedInput{shared: &shared, dataset: binding.Dataset, view: binding.View}
		read.attemptNo = binding.Provenance.AttemptNo
		if binding.Consumer.Plan == read.plan &&
			(binding.Role == execution.InputRolePrimary || binding.Role == execution.InputRoleMultiDetectInput) {
			if overlay := batch.HostOverlays[read.plan]; overlay != nil {
				read.hostOverlay = overlay
			}
		}
	}
	return nil
}

func (read *earlyRead) ResolvedTargets() execution.TargetMemberships { return read.targets }

func (read *earlyRead) ResolvedScopeGroups() execution.ScopeGroupMemberships { return read.scopeGroups }
