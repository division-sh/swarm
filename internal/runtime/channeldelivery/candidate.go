package channeldelivery

import (
	"context"
	"github.com/division-sh/swarm/internal/packs"
	"time"

	"github.com/division-sh/swarm/internal/apiidempotency"
	"github.com/division-sh/swarm/internal/operatorchannel"
	"github.com/division-sh/swarm/internal/runtime/channelnative"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
)

// Candidate is a selected-store projection for one current destination.
// Dispatch must still acquire current activation and effect authority.
type Candidate struct {
	DeliveryID          string
	SourceKind          string
	SourceID            string
	RequestActivationID string
	RequestParent       channelnative.TransportParent
	BindingRevision     int64
	Audience            Audience
	State               string
	CurrentRenderID     string
	CurrentReceiptID    string
	RecoveryPending     bool
}

type PreparedRender struct {
	RenderID   string
	DeliveryID string
	Frozen     Frozen
	Actions    []Action
}

type SentReceipt struct {
	OperationID       string
	DeliveryID        string
	RenderID          string
	DeliveryReference any
}

type Action struct {
	Token                    string
	Kind                     string
	Verdict                  string
	DraftID                  string
	CardID                   string
	TextPublicationID        string
	RecoveryDeliveryID       string
	ParentReceiptOperationID string
	Label                    string
}

type ResolvedAction struct {
	Parent             channelnative.TransportParent
	Action             Action
	DeliveryID         string
	RenderID           string
	RenderHash         string
	ReceiptOperationID string
	SourceKind         string
	SourceID           string
	PrincipalID        string
	BindingRevision    int64
	ActivationID       string
	ActivationRevision int64
	CurrentRender      bool
	SupersededVerdict  bool
}

func (a ResolvedAction) TargetCardID() string {
	if a.SourceKind == "card" {
		return a.SourceID
	}
	if a.SourceKind == "response" && (a.Action.Kind == "cancel_input" || a.Action.Kind == "skip_input") {
		return a.Action.CardID
	}
	return ""
}

type CardActionDemand struct {
	CardID             string
	PrincipalID        string
	Method             string
	Verdict            string
	DraftID            string
	ReceiptOperationID string
	RenderHash         string
}

type PendingAction struct {
	PublicationID string
	Fact          operatorchannel.InboundAction
	ReceivedAt    time.Time
}

type PendingText struct {
	PublicationID string
	Fact          operatorchannel.InboundText
	ReceivedAt    time.Time
}

type PendingInputPosition struct {
	ReceivedAt    time.Time
	PublicationID string
}

func (p PendingInputPosition) After(other PendingInputPosition) bool {
	return p.ReceivedAt.After(other.ReceivedAt) || p.ReceivedAt.Equal(other.ReceivedAt) && p.PublicationID > other.PublicationID
}

type PendingInputPage struct {
	Actions []PendingAction
	Texts   []PendingText
}

type ResolvedText struct {
	Parent          channelnative.TransportParent
	PrincipalID     string
	InterfaceKey    string
	BindingRevision int64
}

type InputDraftCandidate struct {
	DraftID            string
	CardID             string
	Verdict            string
	ReceiptOperationID string
}

type ResolvedInboxEntry struct {
	Parent            channelnative.TransportParent
	Kind              InboxEntryKind
	PrincipalID       string
	InterfaceKey      string
	BindingRevision   int64
	ActivationID      string
	SettingID         string
	ResourceSlotID    string
	SettingGeneration int64
	EntryReference    string
}

type InboxEntryKind string

const (
	InboxEntryTextReply     InboxEntryKind = "text_reply"
	InboxEntryNative        InboxEntryKind = "native"
	TextReplyInboxReference                = "inbox"
)

type InboxEntryDisposition string

const (
	InboxEntryAccepted    InboxEntryDisposition = "accepted"
	InboxEntryRejected    InboxEntryDisposition = "rejected"
	InboxEntryUnavailable InboxEntryDisposition = "unavailable"
)

type ActionDisposition string

type ControlPageMode string

const (
	ControlPageEdit      ControlPageMode = "edit"
	ControlPageFreshCopy ControlPageMode = "fresh_copy"
)

const (
	ActionApplied      ActionDisposition = "applied"
	ActionInputStarted ActionDisposition = "input_started"
	ActionStale        ActionDisposition = "stale"
	ActionRejected     ActionDisposition = "rejected"
	ActionUnsupported  ActionDisposition = "unsupported"
)

func (d ActionDisposition) Valid() bool {
	switch d {
	case ActionApplied, ActionInputStarted, ActionStale, ActionRejected, ActionUnsupported:
		return true
	default:
		return false
	}
}

type Store interface {
	SubscribeChannelReconciliation(context.Context) (*ReconcileSubscription, error)
	NotifyChannelPublication() error
	CurrentChannelDeliveryActivationID(context.Context) (string, bool, error)
	CurrentChannelDeliveryParent(context.Context) (channelnative.TransportParent, bool, error)
	AdmitDeploymentChannelInput(context.Context, DeploymentInput) (bool, error)
	LoadDeploymentChannelInputReceipt(context.Context, string, string) (DeploymentInputReceipt, bool, error)
	CurrentChannelCardChangeCursor(context.Context) (int64, bool, error)
	PlanChangedChannelCard(context.Context, int64, string) error
	ListCurrentChannelDeliveryPlans(context.Context, string, int) ([]Candidate, error)
	GetCurrentChannelDeliveryPlan(context.Context, string) (Candidate, bool, error)
	GetCurrentChannelSentReceipt(context.Context, string, string) (SentReceipt, bool, error)
	PlanOpenChannelCard(context.Context, string) (bool, error)
	FreezeAndPersistChannelRender(context.Context, string, packs.PresentationBounds) (PreparedRender, error)
	AdvanceChannelActionPage(context.Context, operatorchannel.InboundAction, ResolvedAction, ControlPageMode) error
	ResolveChannelActionFact(context.Context, operatorchannel.ActionFact) (ResolvedAction, bool, error)
	AdmitChannelReplyAction(context.Context, operatorchannel.InboundText) (PendingAction, bool, error)
	ListPendingChannelActions(context.Context, PendingInputPosition, int) ([]PendingAction, error)
	SettleUnappliedChannelAction(context.Context, operatorchannel.InboundAction, ActionDisposition) error
	SettleUnsupportedChannelText(context.Context, operatorchannel.InboundText) error
	RejectUnboundChannelText(context.Context, operatorchannel.InboundText) error
	ListPendingChannelTexts(context.Context, PendingInputPosition, int) ([]PendingText, error)
	ListPendingChannelInputs(context.Context, PendingInputPosition, int) (PendingInputPage, error)
	ResolveCurrentChannelText(context.Context, operatorchannel.InboundText) (ResolvedText, bool, error)
	ListCurrentChannelInputDrafts(context.Context, operatorchannel.InboundText, time.Time, string, int) ([]InputDraftCandidate, string, error)
	PreviewCurrentChannelInputDraftText(context.Context, operatorchannel.InboundText, time.Time, string) (decisioncard.InputFieldProgress, string, error)
	AdvancePartialChannelInputDraftText(context.Context, operatorchannel.InboundText, time.Time, string) (decisioncard.InputFieldProgress, error)
	PreviewChosenChannelInputDraftText(context.Context, operatorchannel.InboundAction, time.Time) (InputDraftCandidate, PendingText, decisioncard.InputFieldProgress, string, error)
	AdvancePartialChosenChannelInputDraftText(context.Context, operatorchannel.InboundAction, time.Time) (decisioncard.InputFieldProgress, error)
	PreviewChannelInputSkip(context.Context, operatorchannel.InboundAction, time.Time) (ResolvedAction, decisioncard.InputFieldProgress, decisioncard.InputDraft, error)
	AdvancePartialChannelInputSkip(context.Context, operatorchannel.InboundAction, time.Time) (decisioncard.InputFieldProgress, error)
	ResolveCurrentInboxEntry(context.Context, operatorchannel.InboundText) (ResolvedInboxEntry, bool, error)
	RejectInboxEntry(context.Context, operatorchannel.InboundText) error
	PlanInboxResponse(context.Context, operatorchannel.InboundText, ResolvedInboxEntry, string) (string, error)
	PlanChannelTextResponse(context.Context, operatorchannel.InboundText, string, string) (string, error)
	PlanChannelDraftChooser(context.Context, operatorchannel.InboundText, time.Time) (string, error)
	PlanChannelActionResponse(context.Context, operatorchannel.InboundAction, ResolvedAction, string) (string, error)
	PlanManualChannelResend(context.Context, operatorchannel.InboundAction, ResolvedAction) (string, error)
	AcknowledgeChannelNotice(context.Context, apiidempotency.Request, operatorchannel.InboundAction) (apiidempotency.Completion, bool, error)
}
