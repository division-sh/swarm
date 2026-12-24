package serveapp

import (
	"context"
	"errors"
	"fmt"
	"log"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/packs"
	runtimechanneldelivery "github.com/division-sh/swarm/internal/runtime/channeldelivery"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/publicingress"
	"github.com/google/uuid"
)

type channelDraftChoiceDispositionStore struct {
	runtimechanneldelivery.Store
	previewError error
	disposition  runtimechanneldelivery.ActionDisposition
	teaching     bool
}

func (s *channelDraftChoiceDispositionStore) PreviewChosenChannelInputDraftText(context.Context, operatorchannel.InboundAction, time.Time) (runtimechanneldelivery.InputDraftCandidate, runtimechanneldelivery.PendingText, decisioncard.InputFieldProgress, string, error) {
	return runtimechanneldelivery.InputDraftCandidate{}, runtimechanneldelivery.PendingText{}, decisioncard.InputFieldProgress{}, "", s.previewError
}

func (s *channelDraftChoiceDispositionStore) SettleUnappliedChannelAction(_ context.Context, _ operatorchannel.InboundAction, disposition runtimechanneldelivery.ActionDisposition) error {
	s.disposition = disposition
	return nil
}

func (s *channelDraftChoiceDispositionStore) PlanChannelActionResponse(context.Context, operatorchannel.InboundAction, runtimechanneldelivery.ResolvedAction, string) (string, error) {
	s.teaching = true
	return "teaching", nil
}

func TestChannelDraftChoiceDispositionPreservesOwnerErrors(t *testing.T) {
	storageFailure := errors.New("selected-store unavailable")
	for _, test := range []struct {
		name            string
		err             error
		stale, teaching bool
	}{
		{"completed_or_expired", fmt.Errorf("chosen draft unavailable: %w", decisioncard.ErrDraftNotAuthority), true, false},
		{"invalid_answer", decisioncard.ErrInvalidInput, false, true},
		{"storage_failure", storageFailure, false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := &channelDraftChoiceDispositionStore{previewError: test.err}
			d := &serveChannelDeliveryDispatcher{store: store}
			err := d.processDraftChoice(context.Background(), runtimechanneldelivery.PendingAction{}, runtimechanneldelivery.ResolvedAction{})
			if test.stale && (err != nil || store.disposition != runtimechanneldelivery.ActionStale) {
				t.Fatalf("obsolete choice not settled stale: %v/%s", err, store.disposition)
			}
			if store.teaching != test.teaching || !test.stale && store.disposition != "" {
				t.Fatal("choice classification changed its owner disposition")
			}
			if test.name == "storage_failure" && !errors.Is(err, storageFailure) {
				t.Fatal("storage failure was swallowed as staleness")
			}
		})
	}
}

type channelDeliveryWorkerCards struct {
	decisioncard.Store
	changes []decisioncard.Change
}

func (channelDeliveryWorkerCards) ListDecisionCards(_ context.Context, opts decisioncard.ListOptions) ([]decisioncard.ListItem, string, error) {
	switch {
	case opts.Status == decisioncard.StatusPending && opts.Cursor == "":
		return []decisioncard.ListItem{{CardID: "pending-a"}}, "next", nil
	case opts.Status == decisioncard.StatusPending && opts.Cursor == "next":
		return []decisioncard.ListItem{{CardID: "pending-b"}}, "", nil
	case opts.Status == "deferred" && opts.Cursor == "":
		return []decisioncard.ListItem{{CardID: "deferred-c"}}, "", nil
	default:
		panic("unexpected card page")
	}
}

func (c channelDeliveryWorkerCards) ListDecisionCardChanges(_ context.Context, opts decisioncard.SubscriptionOptions) ([]decisioncard.Change, error) {
	var out []decisioncard.Change
	for _, change := range c.changes {
		if change.Sequence > opts.After {
			out = append(out, change)
			if len(out) == opts.Limit {
				break
			}
		}
	}
	return out, nil
}

type channelDeliveryWorkerStore struct {
	runtimechanneldelivery.Store
	planned         []string
	changeCursor    int64
	changed         []string
	failOnSequence  int64
	freezeFailure   string
	freezes         []string
	readReceipts    []string
	currentOverride *runtimechanneldelivery.Candidate
	absent          bool
}

func (s *channelDeliveryWorkerStore) PlanOpenChannelCard(_ context.Context, cardID string) (bool, error) {
	s.planned = append(s.planned, cardID)
	return true, nil
}

func (s *channelDeliveryWorkerStore) CurrentChannelCardChangeCursor(context.Context) (int64, bool, error) {
	return s.changeCursor, true, nil
}

func (s *channelDeliveryWorkerStore) PlanChangedChannelCard(_ context.Context, sequence int64, cardID string) error {
	if sequence == s.failOnSequence {
		return fmt.Errorf("injected selected-store failure")
	}
	s.changeCursor = sequence
	s.changed = append(s.changed, cardID)
	return nil
}

func (*channelDeliveryWorkerStore) CurrentChannelDeliveryActivationID(context.Context) (string, bool, error) {
	return "activation", true, nil
}

func (*channelDeliveryWorkerStore) CurrentChannelDeliveryParent(context.Context) (channelnative.TransportParent, bool, error) {
	return channelnative.TransportParent{Kind: channelnative.TransportRuntimeActivation, ID: uuid.NewString(), Revision: 1}, true, nil
}

func (*channelDeliveryWorkerStore) ListCurrentChannelDeliveryPlans(context.Context, string, int) ([]runtimechanneldelivery.Candidate, error) {
	return []runtimechanneldelivery.Candidate{
		{DeliveryID: "sent", State: "sent", CurrentRenderID: "render", CurrentReceiptID: "receipt"},
		{DeliveryID: "uncertain", State: "uncertain"},
		{DeliveryID: "editing", State: "rendered", CurrentRenderID: "render", CurrentReceiptID: "receipt"},
	}, nil
}

func (s *channelDeliveryWorkerStore) FreezeAndPersistChannelRender(_ context.Context, deliveryID string, _ packs.PresentationBounds) (runtimechanneldelivery.PreparedRender, error) {
	s.freezes = append(s.freezes, deliveryID)
	if deliveryID == s.freezeFailure {
		return runtimechanneldelivery.PreparedRender{}, fmt.Errorf("injected plan-local failure")
	}
	return runtimechanneldelivery.PreparedRender{DeliveryID: deliveryID, RenderID: "render"}, nil
}

func (s *channelDeliveryWorkerStore) GetCurrentChannelDeliveryPlan(_ context.Context, deliveryID string) (runtimechanneldelivery.Candidate, bool, error) {
	if s.absent {
		return runtimechanneldelivery.Candidate{}, false, nil
	}
	if s.currentOverride != nil {
		return *s.currentOverride, true, nil
	}
	plans, _ := s.ListCurrentChannelDeliveryPlans(context.Background(), "", 200)
	for _, plan := range plans {
		if plan.DeliveryID == deliveryID {
			return plan, true, nil
		}
	}
	return runtimechanneldelivery.Candidate{}, false, nil
}

func TestChannelDeliveryWorkerRechecksResponsibilityBeforeRender(t *testing.T) {
	for _, cut := range []string{"source_lost", "accepted_work", "uncertain", "retired"} {
		t.Run(cut, func(t *testing.T) {
			selected := &channelDeliveryWorkerStore{absent: cut == "source_lost"}
			if cut == "accepted_work" {
				selected.currentOverride = &runtimechanneldelivery.Candidate{DeliveryID: "stale", State: "rendered", RecoveryPending: true}
			} else if cut == "uncertain" || cut == "retired" {
				selected.currentOverride = &runtimechanneldelivery.Candidate{DeliveryID: "stale", State: cut, CurrentReceiptID: "receipt"}
			}
			d := &serveChannelDeliveryDispatcher{store: selected}
			if preparation, dispatch := d.reconcileDelivery(context.Background(), runtimechanneldelivery.Candidate{DeliveryID: "stale", State: "planned"}, false); preparation != nil || dispatch != nil {
				t.Fatal(errors.Join(preparation, dispatch))
			}
			if len(selected.freezes) != 0 || len(selected.readReceipts) != 0 {
				t.Fatal("stale or recovery-owned candidate reached render/dispatch")
			}
		})
	}
}

func (s *channelDeliveryWorkerStore) GetCurrentChannelSentReceipt(_ context.Context, deliveryID, operationID string) (runtimechanneldelivery.SentReceipt, bool, error) {
	s.readReceipts = append(s.readReceipts, deliveryID)
	return runtimechanneldelivery.SentReceipt{DeliveryID: deliveryID, OperationID: operationID, RenderID: "render", DeliveryReference: map[string]any{"id": 1}}, true, nil
}

func TestChannelDeliveryReconciliationPlansOpenCardsButRejectsUncompiledBounds(t *testing.T) {
	selected := &channelDeliveryWorkerStore{}
	d := &serveChannelDeliveryDispatcher{store: selected, cards: channelDeliveryWorkerCards{}}
	if err := d.reconcileDeliveries(context.Background(), false); err == nil || !strings.Contains(err.Error(), "binding owners are unavailable") {
		t.Fatalf("render admitted without its compiled bounds owner: %v", err)
	}
	want := []string{"pending-a", "pending-b", "deferred-c"}
	if !reflect.DeepEqual(selected.planned, want) {
		t.Fatalf("planned cards = %v, want %v", selected.planned, want)
	}
	if len(selected.freezes) != 0 || len(selected.readReceipts) != 0 {
		t.Fatal("uncompiled plan reached rendering or delivery")
	}
}

func TestChannelDeliveryReconciliationContinuesAfterPlanLocalAdmissionFailure(t *testing.T) {
	selected := &channelDeliveryWorkerStore{}
	d := &serveChannelDeliveryDispatcher{store: selected, cards: channelDeliveryWorkerCards{}}
	err := d.reconcileDeliveries(context.Background(), false)
	if err == nil || !strings.Contains(err.Error(), "select channel delivery sent presentation bounds") ||
		!strings.Contains(err.Error(), "select channel delivery editing presentation bounds") {
		t.Fatalf("one plan's admission failure starved another: %v", err)
	}
	if len(selected.freezes) != 0 || len(selected.readReceipts) != 0 {
		t.Fatal("uncompiled plan reached rendering or delivery")
	}
}

func TestChannelDeliveryReconciliationFinalDoesNotFreezeWithoutCurrentReceiver(t *testing.T) {
	binding := operatorchannel.Binding{Revision: 1, ProofID: uuid.NewString(), ProofRevision: 1}
	identity := operatorchannel.Operation{OperationID: uuid.NewString(), Revision: 1}
	selected := channelonboarding.Result{Binding: &binding, IdentityOperation: &identity,
		Operation: channelonboarding.Operation{OperationID: uuid.NewString(), Revision: 1, Posture: channelonboarding.ActivationWebhookRegistration}}
	parent := deploymentParent(selected)
	if err := parent.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale_parent=%t", stale), func(t *testing.T) {
			store := &channelDeliveryWorkerStore{currentOverride: &runtimechanneldelivery.Candidate{
				DeliveryID: "selected-response", SourceKind: "response", RequestParent: parent, State: "planned",
				BindingRevision: binding.Revision,
				Audience:        runtimechanneldelivery.Audience{InterfaceKey: binding.Interface.Key()},
			}}
			d := &serveChannelDeliveryDispatcher{
				store: store, ingress: publicingress.NewReadinessOwner(true), now: time.Now,
				deployment: &serveDeploymentTransport{read: func(context.Context, channelnative.TransportParent) (channelonboarding.Result, packs.OutboundBindingPlan, error) {
					if stale {
						return channelonboarding.Result{}, packs.OutboundBindingPlan{}, channelonboarding.ErrRevisionConflict
					}
					return selected, packs.OutboundBindingPlan{}, nil
				}},
			}
			preparation, dispatch := d.reconcileDelivery(t.Context(), *store.currentOverride, true)
			if dispatch != nil || preparation == nil || len(store.freezes) != 0 {
				t.Fatalf("ineligible response reached freeze/dispatch: %v/%v freezes=%v", preparation, dispatch, store.freezes)
			}
			if stale && !errors.Is(preparation, channelonboarding.ErrRevisionConflict) ||
				!stale && !strings.Contains(preparation.Error(), "physical registration is not exact-current") {
				t.Fatalf("did not reach exact selection refusal: %v", preparation)
			}
		})
	}
}

type channelDeliveryPreparationFailureStore struct {
	channelDeliveryWorkerStore
	scanFailure error
	planFailure error
}

func (s *channelDeliveryPreparationFailureStore) GetCurrentChannelDeliveryPlan(ctx context.Context, id string) (runtimechanneldelivery.Candidate, bool, error) {
	if id == "unreadable" {
		return runtimechanneldelivery.Candidate{}, false, s.planFailure
	}
	return s.channelDeliveryWorkerStore.GetCurrentChannelDeliveryPlan(ctx, id)
}

func (s *channelDeliveryPreparationFailureStore) ListCurrentChannelDeliveryPlans(_ context.Context, cursor string, limit int) ([]runtimechanneldelivery.Candidate, error) {
	if cursor != "" {
		return nil, s.scanFailure
	}
	plans := make([]runtimechanneldelivery.Candidate, limit)
	plans[0] = runtimechanneldelivery.Candidate{DeliveryID: "sent"}
	plans[1].DeliveryID = "unreadable"
	plans[limit-1].DeliveryID = "next"
	return plans, nil
}

func TestChannelDeliveryReconciliationFinalLogsPreparationButReturnsScanFailure(t *testing.T) {
	var notes lockedBuffer
	prior := log.Writer()
	log.SetOutput(&notes)
	t.Cleanup(func() { log.SetOutput(prior) })
	failure := errors.New("independent scan failure")
	planFailure := errors.New("presentation bounds")
	store := &channelDeliveryPreparationFailureStore{scanFailure: failure, planFailure: planFailure}
	d := &serveChannelDeliveryDispatcher{store: store, cards: channelDeliveryWorkerCards{}}
	err := d.reconcileDeliveries(t.Context(), true)
	if !errors.Is(err, failure) || !errors.Is(err, planFailure) || strings.Contains(err.Error(), "select channel delivery sent presentation bounds") {
		t.Fatalf("final result did not separate candidate preparation and scan: %v", err)
	}
	if !strings.Contains(notes.String(), "channel delivery reconciliation: select channel delivery sent presentation bounds") {
		t.Fatalf("original preparation failure was not reported: %s", notes.String())
	}
}

func TestChannelDeliveryChangeCursorResumesAfterPlanningFailure(t *testing.T) {
	selected := &channelDeliveryWorkerStore{failOnSequence: 2}
	d := &serveChannelDeliveryDispatcher{store: selected, cards: channelDeliveryWorkerCards{changes: []decisioncard.Change{
		{Sequence: 1, CardID: "first"}, {Sequence: 2, CardID: "second"},
	}}}
	if err := d.reconcileCardChanges(context.Background()); err == nil {
		t.Fatal("second change failure was ignored")
	}
	if selected.changeCursor != 1 || !reflect.DeepEqual(selected.changed, []string{"first"}) {
		t.Fatalf("committed progress after failure = cursor %d, cards %v", selected.changeCursor, selected.changed)
	}
	selected.failOnSequence = 0
	if err := d.reconcileCardChanges(context.Background()); err != nil {
		t.Fatal(err)
	}
	if selected.changeCursor != 2 || !reflect.DeepEqual(selected.changed, []string{"first", "second"}) {
		t.Fatalf("resumed progress = cursor %d, cards %v", selected.changeCursor, selected.changed)
	}
}

func TestChannelDeliveryChangeCursorCrossesPageBoundaryAndResumes(t *testing.T) {
	changes := make([]decisioncard.Change, 205)
	for i := range changes {
		changes[i] = decisioncard.Change{Sequence: int64(i + 1), CardID: fmt.Sprintf("card-%d", i+1)}
	}
	selected := &channelDeliveryWorkerStore{failOnSequence: 201}
	d := &serveChannelDeliveryDispatcher{store: selected, cards: channelDeliveryWorkerCards{changes: changes}}
	if err := d.reconcileCardChanges(context.Background()); err == nil {
		t.Fatal("failure at the second page was ignored")
	}
	if selected.changeCursor != 200 || len(selected.changed) != 200 {
		t.Fatalf("first committed page = cursor %d, planned %d", selected.changeCursor, len(selected.changed))
	}
	selected.failOnSequence = 0
	if err := d.reconcileCardChanges(context.Background()); err != nil {
		t.Fatal(err)
	}
	if selected.changeCursor != 205 || len(selected.changed) != 205 || selected.changed[200] != "card-201" {
		t.Fatalf("resumed second page = cursor %d, planned %d", selected.changeCursor, len(selected.changed))
	}
}

type rejectedChannelActionStore struct {
	runtimechanneldelivery.Store
	pending []runtimechanneldelivery.PendingAction
	settled []runtimechanneldelivery.ActionDisposition
}

func (s *rejectedChannelActionStore) ListPendingChannelInputs(context.Context, runtimechanneldelivery.PendingInputPosition, int) (runtimechanneldelivery.PendingInputPage, error) {
	return runtimechanneldelivery.PendingInputPage{Actions: s.pending}, nil
}

func (*rejectedChannelActionStore) ResolveChannelActionFact(context.Context, operatorchannel.ActionFact) (runtimechanneldelivery.ResolvedAction, bool, error) {
	return runtimechanneldelivery.ResolvedAction{}, false, nil
}

func (s *rejectedChannelActionStore) SettleUnappliedChannelAction(_ context.Context, _ operatorchannel.InboundAction, disposition runtimechanneldelivery.ActionDisposition) error {
	s.settled = append(s.settled, disposition)
	return nil
}

func TestChannelActionWorkerRejectsUnresolvedIntentWithoutMutation(t *testing.T) {
	store := &rejectedChannelActionStore{pending: []runtimechanneldelivery.PendingAction{{
		PublicationID: uuid.NewString(), ReceivedAt: time.Now().UTC(),
	}}}
	d := &serveChannelDeliveryDispatcher{store: store, cards: channelDeliveryWorkerCards{}}
	if err := d.reconcileChannelInputs(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(store.settled, []runtimechanneldelivery.ActionDisposition{runtimechanneldelivery.ActionRejected}) {
		t.Fatalf("unresolved callback dispositions = %v", store.settled)
	}
}
