package pipeline

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/division-sh/swarm/internal/channelonboarding"
	"github.com/division-sh/swarm/internal/events"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/division-sh/swarm/internal/runtime/plangeneration"
	"github.com/division-sh/swarm/internal/runtime/replycontext"
	"github.com/google/uuid"
)

func activityRecoveryContentForTest(t *testing.T) (events.Event, ActivityAttemptRecord, string) {
	t.Helper()
	bundle := "bundle-v2:sha256:" + strings.Repeat("a", 64)
	intent := NonIdempotentActivityIntentForTest(uuid.NewString(), uuid.NewString(), uuid.NewString())
	intent.BundleHash, intent.WorkflowVersion = bundle, "recovery-content-v1"
	request, err := activityRequestEmitIntentFromAdmittedSource(intent)
	if err != nil {
		t.Fatal(err)
	}
	record := activityAttemptStartRecord(intent, activityInputHash(intent.Input))
	record.StartedAt = time.Date(2026, 10, 16, 0, 0, 0, 123456000, time.UTC)
	record.ExecutionBinding = processbinding.ActivityExecutionBinding{Version: processbinding.ActivityExecutionBindingVersion, GrantID: uuid.NewString(), StateVersion: 3}
	return request.Event, record, bundle
}

func TestDisplacedActivityResultPreservesOriginalIdentityWithoutPublication(t *testing.T) {
	request, started, bundle := activityRecoveryContentForTest(t)
	terminal, err := DisplacedHTTPActivityResult(request, started, bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateActivityAttemptExecutionIdentity(terminal, started); err != nil {
		t.Fatal(err)
	}
	if terminal.Status != ActivityAttemptStatusUncertain || terminal.Failure == nil || terminal.Failure.Detail.Code != "activity_provider_outcome_uncertain" ||
		terminal.CompletedAt != nil || terminal.StartedAt != started.StartedAt || terminal.ExecutionBinding != started.ExecutionBinding {
		t.Fatalf("recovery preparation changed native attribution/time or lost uncertainty: %+v", terminal)
	}
	if !reflect.DeepEqual(started.ResultPayload, map[string]any(nil)) || started.Status != ActivityAttemptStatusStarted {
		t.Fatal("recovery preparation changed the input record")
	}
	completed := started.StartedAt.Add(time.Second)
	terminal.CompletedAt = &completed
	for range 3 {
		replayed, err := DisplacedHTTPActivityResult(request, terminal, bundle)
		if err != nil || !reflect.DeepEqual(replayed, terminal) {
			t.Fatalf("exact terminal recovery changed durable result: %+v %v", replayed, err)
		}
	}
}

func TestDisplacedActivityResultRefusesForeignAndIncompleteEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ActivityAttemptRecord)
	}{
		{"request", func(r *ActivityAttemptRecord) { r.RequestEventID = uuid.NewString() }},
		{"run", func(r *ActivityAttemptRecord) { r.RunID = uuid.NewString() }},
		{"mode", func(r *ActivityAttemptRecord) { r.ExecutionMode = "mock" }},
		{"source", func(r *ActivityAttemptRecord) { r.SourceEventID = uuid.NewString() }},
		{"parent", func(r *ActivityAttemptRecord) { r.ParentEventID = uuid.NewString() }},
		{"entity", func(r *ActivityAttemptRecord) { r.EntityID = uuid.NewString() }},
		{"instance", func(r *ActivityAttemptRecord) { r.FlowInstance = "other" }},
		{"input", func(r *ActivityAttemptRecord) { r.InputHash = "other" }},
		{"reply", func(r *ActivityAttemptRecord) { r.ReplyContextID = uuid.NewString() }},
		{"native_attempt", func(r *ActivityAttemptRecord) { r.Attempt = 2 }},
		{"legacy_binding", func(r *ActivityAttemptRecord) { r.ExecutionBinding = processbinding.ActivityExecutionBinding{} }},
		{"start_time", func(r *ActivityAttemptRecord) { r.StartedAt = time.Time{} }},
		{"started_with_result", func(r *ActivityAttemptRecord) { r.ResultEventID = uuid.NewString() }},
		{"started_with_payload", func(r *ActivityAttemptRecord) { r.ResultPayload = map[string]any{} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, record, bundle := activityRecoveryContentForTest(t)
			tc.change(&record)
			if _, err := DisplacedHTTPActivityResult(request, record, bundle); err == nil {
				t.Fatal("inexact recovery evidence produced a result")
			}
		})
	}
	request, record, _ := activityRecoveryContentForTest(t)
	for _, bundle := range []string{"", "bundle-v2:sha256:" + strings.Repeat("b", 64)} {
		if _, err := DisplacedHTTPActivityResult(request, record, bundle); err == nil {
			t.Fatal("recovery accepted foreign source evidence")
		}
	}
}

func TestDisplacedActivityResultRestoresExactRetainedReply(t *testing.T) {
	request, started, bundle := activityRecoveryContentForTest(t)
	reply := replycontext.Record{
		ID: uuid.NewString(), RunID: request.RunID(), RequestEventID: request.ParentEventID(), SourceRequestEventID: request.ParentEventID(),
		RequesterFlowID: ".", RequestOutputPin: "request", ReplyInputPin: "reply", ProviderFlowID: "provider", ProviderInputPin: "request", ProviderOutputPin: "reply",
		Origin: request.RoutingSource().Route(), OriginLife: 1, RequestCorrelationID: request.ParentEventID(),
	}
	started.ReplyContextID = reply.ID
	recovered := RecoveredHTTPActivity{ActivityAttemptRecord: started, Request: request, OriginBundleHash: bundle, Reply: &reply}
	terminal, err := recovered.PrepareResult()
	if err != nil || terminal.Status != ActivityAttemptStatusUncertain || terminal.ReplyContextID != reply.ID || !request.DeliveryContext().Empty() {
		t.Fatalf("exact reply was not restored from the journal without changing the event: %+v %v", terminal, err)
	}
	foreign := reply
	foreign.RunID = uuid.NewString()
	wrongID := reply
	wrongID.ID = uuid.NewString()
	for _, candidate := range []*replycontext.Record{nil, &foreign, &wrongID} {
		recovered.Reply = candidate
		if _, err := recovered.PrepareResult(); err == nil {
			t.Fatalf("missing or foreign reply authorized recovery: %+v", candidate)
		}
	}
}

func TestDisplacedActivityResultRefusesChangedTerminalEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*ActivityAttemptRecord)
	}{
		{"event", func(r *ActivityAttemptRecord) { r.ResultEventID = uuid.NewString() }},
		{"type", func(r *ActivityAttemptRecord) { r.ResultEventType = "other" }},
		{"missing_time", func(r *ActivityAttemptRecord) { r.CompletedAt = nil }},
		{"early_time", func(r *ActivityAttemptRecord) { early := r.StartedAt.Add(-time.Second); r.CompletedAt = &early }},
		{"payload", func(r *ActivityAttemptRecord) { r.ResultPayload = map[string]any{"activity_id": "different"} }},
		{"failure", func(r *ActivityAttemptRecord) { r.Failure = nil }},
		{"status", func(r *ActivityAttemptRecord) { r.Status = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, record, bundle := activityRecoveryContentForTest(t)
			terminal, err := DisplacedHTTPActivityResult(request, record, bundle)
			if err != nil {
				t.Fatal(err)
			}
			completed := record.StartedAt.Add(time.Second)
			terminal.CompletedAt = &completed
			tc.change(&terminal)
			if _, err := DisplacedHTTPActivityResult(request, terminal, bundle); err == nil {
				t.Fatal("changed terminal evidence was reused")
			}
		})
	}
}

func TestDisplacedActivityResultRequiresLiveApprovedRequest(t *testing.T) {
	request, record, bundle := activityRecoveryContentForTest(t)
	recovered := RecoveredHTTPActivity{ActivityAttemptRecord: record, Request: request, OriginBundleHash: bundle, Approval: &ActivityRecoveryApproval{request: request}}
	if _, err := recovered.PrepareResult(); err != nil {
		t.Fatal(err)
	}
	intent, err := activityIntentFromRequestEvent(request)
	if err != nil {
		t.Fatal(err)
	}
	intent.ExecutionMode = "mock"
	foreign, err := activityRequestEmitIntentFromAdmittedSource(intent)
	if err != nil {
		t.Fatal(err)
	}
	recovered.Approval = &ActivityRecoveryApproval{request: foreign.Event}
	if _, err := recovered.PrepareResult(); err == nil {
		t.Fatal("mock approval request authorized a live activity outcome")
	}
}

func TestDisplacedActivityResultOrdinarySourcePins(t *testing.T) {
	request, started, bundle := activityRecoveryContentForTest(t)
	base, err := activityIntentFromRequestEvent(request)
	if err != nil {
		t.Fatal(err)
	}
	generation, err := plangeneration.FromCanonicalValue(map[string]any{"test": "native-recovery-pin"})
	if err != nil {
		t.Fatal(err)
	}
	activation, err := channelonboarding.NewChannelActivationPublication(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, bundle, version string
		native, changedParent bool
		want                  bool
	}{
		{name: "both_present", bundle: bundle, version: base.WorkflowVersion, want: true},
		{name: "ordinary_both_absent", want: true},
		{name: "bundle_only", bundle: bundle},
		{name: "version_only", version: base.WorkflowVersion},
		{name: "different_bundle", bundle: "bundle-v2:sha256:" + strings.Repeat("b", 64), version: base.WorkflowVersion},
		{name: "native_both_absent", native: true},
		{name: "native_both_present", native: true, bundle: bundle, version: base.WorkflowVersion, want: true},
		{name: "noncanonical_parent_without_pins", changedParent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent := base
			intent.BundleHash, intent.WorkflowVersion = tc.bundle, tc.version
			if tc.native {
				intent.Tool = runtimecontracts.PrivateChannelActivityPrefix + "ops.deliver.test"
				intent.PlanGeneration, intent.ChannelActivationGeneration = generation, activation.Generation()
			}
			parent := intent.SourceEventID
			if tc.changedParent {
				parent = uuid.NewString()
			}
			exact, err := activityRequestEmitIntentWithParent(intent, parent)
			if err != nil {
				t.Fatal(err)
			}
			record := activityAttemptStartRecord(intent, activityInputHash(intent.Input))
			record.StartedAt, record.ExecutionBinding = started.StartedAt, started.ExecutionBinding
			got, err := DisplacedHTTPActivityResult(exact.Event, record, bundle)
			if (err == nil) != tc.want || tc.want && got.Status != ActivityAttemptStatusUncertain {
				t.Fatalf("recovery status=%q err=%v, want accepted=%t", got.Status, err, tc.want)
			}
		})
	}
}

func TestDisplacedActivityResultReusesKnownTerminalOutcomes(t *testing.T) {
	request, record, bundle := activityRecoveryContentForTest(t)
	intent, err := activityIntentFromRequestEvent(request)
	if err != nil {
		t.Fatal(err)
	}
	completed := record.StartedAt.Add(time.Second)
	for _, success := range []bool{false, true} {
		terminal := record
		resultType := intent.FailureEvent
		if success {
			resultType = intent.SuccessEvent
		}
		publication, err := admitActivityPublication(intent, resultType)
		if err != nil {
			t.Fatal(err)
		}
		if success {
			terminal = terminal.withTerminal(ActivityAttemptStatusSucceeded, publication.eventID, string(publication.eventType), activitySuccessPayload(intent, map[string]any{"business": "original"}), nil)
		} else {
			cause := runtimefailures.New(runtimefailures.ClassDependencyUnavailable, "provider_unavailable", "activity-runtime", "http_response", nil)
			failure := runtimefailures.Normalize(cause, "activity-runtime", "http_response")
			terminal = terminal.withTerminal(ActivityAttemptStatusFailed, publication.eventID, string(publication.eventType), activityFailurePayload(intent, cause), &failure)
		}
		terminal.CompletedAt = &completed
		replayed, err := DisplacedHTTPActivityResult(request, terminal, bundle)
		if err != nil || !reflect.DeepEqual(replayed, terminal) {
			t.Fatalf("known outcome changed into uncertainty: %+v %v", replayed, err)
		}
	}
}
