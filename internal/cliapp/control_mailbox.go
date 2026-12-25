package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	"github.com/division-sh/swarm/internal/runtime/decisioncard"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/spf13/cobra"
)

type mailboxProjection struct {
	Kind         string                      `json:"kind"`
	Notice       *mailboxItem                `json:"notice,omitempty"`
	DecisionCard *mailboxDecisionCardSummary `json:"decision_card,omitempty"`
	Effect       *mailboxEffectState         `json:"effect,omitempty"`
}

type mailboxDetailProjection struct {
	Kind         string               `json:"kind"`
	Notice       *mailboxNoticeDetail `json:"notice,omitempty"`
	DecisionCard *mailboxDecisionCard `json:"decision_card,omitempty"`
	Effect       *mailboxEffectState  `json:"effect,omitempty"`
	rawCard      json.RawMessage
}

type mailboxItem struct {
	MailboxID      string         `json:"mailbox_id"`
	Type           string         `json:"type"`
	Status         string         `json:"status"`
	Priority       string         `json:"priority"`
	SourceEventID  string         `json:"source_event_id"`
	SourceFlow     string         `json:"source_flow"`
	SourceEntityID string         `json:"source_entity_id,omitempty"`
	Payload        map[string]any `json:"payload"`
	CreatedAt      string         `json:"created_at"`
}

type mailboxNoticeDetail struct {
	Item    mailboxItem    `json:"item"`
	Payload map[string]any `json:"payload"`
}

type mailboxDecisionCardSummary struct {
	CardID        string                    `json:"card_id"`
	RunID         string                    `json:"run_id"`
	AnchorKind    string                    `json:"anchor_kind"`
	Anchor        mailboxDecisionCardAnchor `json:"anchor"`
	Scope         mailboxDecisionCardScope  `json:"scope"`
	Decision      string                    `json:"decision,omitempty"`
	Category      string                    `json:"category,omitempty"`
	Title         string                    `json:"title"`
	Status        string                    `json:"status"`
	DeferredUntil string                    `json:"deferred_until,omitempty"`
	CreatedAt     string                    `json:"created_at"`
	UpdatedAt     string                    `json:"updated_at"`
}

type mailboxDecisionCardScope struct {
	Kind         string `json:"kind"`
	FlowInstance string `json:"flow_instance,omitempty"`
	EntityID     string `json:"entity_id,omitempty"`
}

type mailboxDecisionCardAnchor struct {
	FlowInstance      string                   `json:"flow_instance,omitempty"`
	FlowID            string                   `json:"flow_id,omitempty"`
	EntityID          string                   `json:"entity_id,omitempty"`
	Stage             string                   `json:"stage,omitempty"`
	StageActivationID string                   `json:"stage_activation_id,omitempty"`
	RequesterAgentID  string                   `json:"requester_agent_id,omitempty"`
	OperationID       string                   `json:"operation_id,omitempty"`
	Category          string                   `json:"category,omitempty"`
	RequestEventID    string                   `json:"request_event_id,omitempty"`
	ActivityID        string                   `json:"activity_id,omitempty"`
	Decision          string                   `json:"decision,omitempty"`
	Scope             mailboxDecisionCardScope `json:"scope,omitempty"`
}

type mailboxEffectState struct {
	ContinuationState string `json:"continuation_state"`
	DispatchState     string `json:"dispatch_state"`
	DispatchReason    string `json:"dispatch_reason"`
	RequestEventID    string `json:"request_event_id"`
	ActivityID        string `json:"activity_id"`
}

type mailboxDecisionCard struct {
	mailboxDecisionCardSummary
	CardContentHash  string         `json:"card_content_hash"`
	Snapshot         map[string]any `json:"snapshot"`
	Verdict          string         `json:"verdict,omitempty"`
	Fields           map[string]any `json:"fields,omitempty"`
	DecidedAt        string         `json:"decided_at,omitempty"`
	SupersededReason string         `json:"superseded_reason,omitempty"`
}

type mailboxListResult struct {
	Items                      []mailboxProjection `json:"items"`
	NextCursor                 string              `json:"next_cursor,omitempty"`
	UnreadInformationalNotices int                 `json:"unread_informational_notices"`
}

type mailboxMutationResult struct {
	OK                  bool   `json:"ok"`
	CardID              string `json:"card_id"`
	Status              string `json:"status"`
	ChangeID            int64  `json:"change_id"`
	IdempotencyReplayed *bool  `json:"idempotency_replayed"`
}

type mailboxListCommandOptions struct {
	apiOptions rootCommandOptions
	status     string
	all        bool
	runID      string
	entityID   string
	itemType   string
	priority   string
	limit      int
	limitSet   bool
	cursor     string
}

type mailboxDeferCommandOptions struct {
	apiOptions     rootCommandOptions
	until          string
	idempotencyKey string
}

type mailboxDecideCommandOptions struct {
	apiOptions     rootCommandOptions
	output         cliOutputOptions
	inputs         []string
	idempotencyKey string
}

func newControlCommand(opts rootCommandOptions) *cobra.Command {
	cmd := &cobra.Command{Use: "control", Short: "Pause, continue, stop, or reset runs (operator actions).", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() }}
	cmd.AddCommand(newControlPauseCommand(opts), newControlContinueCommand(opts), newControlStopCommand(opts), newControlNukeCommand(opts))
	return cmd
}

func newMailboxCommand(opts rootCommandOptions) *cobra.Command {
	cmd := &cobra.Command{Use: "mailbox", Short: "Inspect notices and typed decision cards.", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return cmd.Help() }}
	cmd.AddCommand(newMailboxListCommand(opts), newMailboxViewCommand(opts), newMailboxDeferCommand(opts), newMailboxDecideCommand(opts))
	return cmd
}
func newMailboxListCommand(opts rootCommandOptions) *cobra.Command {
	listOpts := mailboxListCommandOptions{apiOptions: opts, status: "pending"}
	cmd := &cobra.Command{Use: "list", Short: "List mailbox notices and decision cards.", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		listOpts.limitSet = cmd.Flags().Changed("limit")
		return runMailboxListCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), listOpts)
	}}
	cmd.Flags().StringVar(&listOpts.status, "status", listOpts.status, "Mailbox status")
	cmd.Flags().BoolVar(&listOpts.all, "all", false, "List all mailbox statuses")
	cmd.Flags().StringVar(&listOpts.runID, "run-id", "", "Filter to one run")
	cmd.Flags().StringVar(&listOpts.entityID, "entity-id", "", "Filter to one entity")
	cmd.Flags().StringVar(&listOpts.itemType, "type", "", "Filter notice type")
	cmd.Flags().StringVar(&listOpts.priority, "priority", "", "Filter notice priority")
	cmd.Flags().IntVar(&listOpts.limit, "limit", 0, "Page size from 1 to 200")
	cmd.Flags().StringVar(&listOpts.cursor, "cursor", "", "Continuation cursor")
	bindCLIAPIConnectionFlags(cmd, &listOpts.apiOptions)
	return cmd
}

func newMailboxViewCommand(opts rootCommandOptions) *cobra.Command {
	apiOpts := opts
	cmd := &cobra.Command{Use: "view <mailbox-id>", Short: "View one notice or decision card.", Args: argcount.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		return runMailboxViewCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), apiOpts, args[0])
	}}
	argcount.SetDiscoveryHint(cmd, "List mailbox ids with `swarm mailbox list`.")
	bindCLIAPIConnectionFlags(cmd, &apiOpts)
	return cmd
}

func newMailboxDeferCommand(opts rootCommandOptions) *cobra.Command {
	actionOpts := mailboxDeferCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{Use: "defer <card-id>", Short: "Defer a pending decision card.", Args: argcount.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		return runMailboxDeferCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), actionOpts, args[0])
	}}
	argcount.SetDiscoveryHint(cmd, "List decision card ids with `swarm mailbox list`.")
	cmd.Flags().StringVar(&actionOpts.until, "until", "", "Required RFC3339 timestamp")
	cmd.Flags().StringVar(&actionOpts.idempotencyKey, "idempotency-key", "", "Optional idempotency key")
	_ = cmd.Flags().MarkHidden("idempotency-key")
	bindCLIAPIConnectionFlagsWithClass(cmd, &actionOpts.apiOptions, cliAPICommandClassMutating, "swarm mailbox defer")
	return cmd
}

func newMailboxDecideCommand(opts rootCommandOptions) *cobra.Command {
	actionOpts := mailboxDecideCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{Use: "decide <card-id> <option>", Short: "Answer a decision card with an authored option.", Args: argcount.ExactArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
		return runMailboxDecideCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), actionOpts, args[0], args[1])
	}}
	argcount.SetDiscoveryHint(cmd, "Find card ids and option tokens with `swarm mailbox list` and `swarm mailbox view <card-id>`.")
	cmd.Flags().StringArrayVar(&actionOpts.inputs, "input", nil, "Declared option input as key=value (repeatable)")
	cmd.Flags().StringVar(&actionOpts.idempotencyKey, "idempotency-key", "", "Optional idempotency key")
	_ = cmd.Flags().MarkHidden("idempotency-key")
	bindCLIAPIConnectionFlagsWithClass(cmd, &actionOpts.apiOptions, cliAPICommandClassMutating, "swarm mailbox decide")
	bindCLIOutputFlags(cmd, &actionOpts.output)
	return cmd
}

func runMailboxListCommand(ctx context.Context, out, errOut io.Writer, opts mailboxListCommandOptions) error {
	params, err := opts.params()
	if err != nil {
		return returnCLIValidationError(errOut, err)
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxListAPIErrorClassifier())
	}
	var result mailboxListResult
	if err := client.call(ctx, "mailbox.list", params, &result); err != nil {
		return returnCLIAPIError(errOut, err, mailboxListAPIErrorClassifier())
	}
	if err := validateMailboxListResult(result); err != nil {
		return returnCLIAPIError(errOut, err, mailboxListAPIErrorClassifier())
	}
	var details []mailboxDetailProjection
	for _, item := range result.Items {
		if item.Kind == "decision_card" {
			detail, err := readMailboxDetail(ctx, client, item.DecisionCard.CardID)
			if err != nil {
				return returnCLIAPIError(errOut, err, mailboxReadAPIErrorClassifier())
			}
			details = append(details, detail)
		}
	}
	writeMailboxListResult(out, result)
	for _, detail := range details {
		writeMailboxDetailResult(out, detail)
	}
	return nil
}

func runMailboxViewCommand(ctx context.Context, out, errOut io.Writer, opts rootCommandOptions, id string) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return returnCLIValidationError(errOut, fmt.Errorf("mailbox id is required"))
	}
	client, err := newCLIAPIClient(opts)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxReadAPIErrorClassifier())
	}
	result, err := readMailboxDetail(ctx, client, id)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxReadAPIErrorClassifier())
	}
	writeMailboxDetailResult(out, result)
	return nil
}

func readMailboxDetail(ctx context.Context, client *cliAPIClient, id string) (mailboxDetailProjection, error) {
	var result mailboxDetailProjection
	var raw json.RawMessage
	if err := client.call(ctx, "mailbox.get", map[string]any{"mailbox_id": id}, &raw); err != nil {
		return result, err
	}
	if err := canonicaljson.DecodeInto(raw, &result); err != nil {
		return result, err
	}
	// Map projections erase whole-valued numeric kinds; retain the admitted card.
	var recorded struct {
		Card json.RawMessage `json:"decision_card"`
	}
	if err := json.Unmarshal(raw, &recorded); err != nil {
		return result, err
	}
	result.rawCard = recorded.Card
	if err := validateMailboxDetailResult(result); err != nil {
		return result, err
	}
	if result.DecisionCard != nil && result.DecisionCard.CardID != id {
		return result, fmt.Errorf("mailbox.get returned a different card")
	}
	return result, nil
}

func runMailboxDecideCommand(ctx context.Context, out, errOut io.Writer, opts mailboxDecideCommandOptions, cardID, option string) error {
	if strings.TrimSpace(cardID) == "" || strings.TrimSpace(option) == "" {
		return returnCLIValidationError(errOut, fmt.Errorf("card id and option are required"))
	}
	if err := opts.output.validate(); err != nil {
		return returnCLIValidationError(errOut, err)
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxDecisionAPIErrorClassifier())
	}
	detail, err := readMailboxDetail(ctx, client, cardID)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxDecisionAPIErrorClassifier())
	}
	card := detail.DecisionCard
	if card == nil {
		return returnCLIValidationError(errOut, fmt.Errorf("%s is a notice, not a decision card", cardID))
	}
	if card.Status == "decided" {
		return renderMailboxDecideResult(out, errOut, opts.output, detail.rawCard, fmt.Sprintf("already decided: %s at %s", card.Verdict, card.DecidedAt), cardID)
	}
	fields, err := mailboxDecisionInputs(*card, option, opts.inputs)
	if err != nil {
		return returnCLIValidationError(errOut, err)
	}
	params := map[string]any{"verdict": option, "fields": fields.Interface()}
	if opts.idempotencyKey != "" {
		params["idempotency_key"] = opts.idempotencyKey
	}
	result, err := callMailboxDecide(ctx, client, cardID, card.CardContentHash, params)
	var rpcErr *jsonRPCError
	if errors.As(err, &rpcErr) {
		switch applicationErrorCode(rpcErr.Data) {
		case "MAILBOX_STALE_CARD":
			err = fmt.Errorf("the card changed, view it again with `swarm mailbox view %s`: %w", cardID, err)
		case "MAILBOX_ALREADY_DECIDED":
			current, readErr := readMailboxDetail(ctx, client, cardID)
			if readErr == nil && current.DecisionCard != nil && current.DecisionCard.Status == "decided" {
				return renderMailboxDecideResult(out, errOut, opts.output, current.rawCard, fmt.Sprintf("already decided: %s at %s", current.DecisionCard.Verdict, current.DecisionCard.DecidedAt), cardID)
			}
		}
	}
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxDecisionAPIErrorClassifier())
	}
	if result.Status != "decided" {
		return returnCLIAPIError(errOut, fmt.Errorf("decision not committed: card status %s", result.Status), mailboxDecisionAPIErrorClassifier())
	}
	return renderMailboxDecideResult(out, errOut, opts.output, result, fmt.Sprintf("Decided: %s (card %s)", option, cardID), cardID)
}

func renderMailboxDecideResult(out, errOut io.Writer, opts cliOutputOptions, result any, line, cardID string) error {
	return renderCLIOutput(out, errOut, opts, result, func(w io.Writer) { writeCLITitle(w, line) }, func() ([]string, error) { return []string{cardID}, nil })
}

// The public verb and scenario runner share the exact mutation request/response path.
func callMailboxDecide(ctx context.Context, client *cliAPIClient, cardID, contentHash string, params map[string]any) (mailboxMutationResult, error) {
	params["card_id"], params["observed_content_hash"] = cardID, contentHash
	var result mailboxMutationResult
	if err := client.call(ctx, "mailbox.decide", params, &result); err != nil {
		return result, err
	}
	if !result.OK || result.CardID != cardID || result.ChangeID <= 0 || result.IdempotencyReplayed == nil {
		return result, fmt.Errorf("malformed mailbox.decide result")
	}
	return result, nil
}

func mailboxDecisionInputs(card mailboxDecisionCard, option string, inputs []string) (semanticvalue.Value, error) {
	raw, err := json.Marshal(card.Snapshot)
	if err != nil {
		return semanticvalue.Value{}, err
	}
	snapshot, err := decisioncard.DecodeSnapshot(raw)
	if err != nil {
		return semanticvalue.Value{}, err
	}
	outcome, ok := snapshot.Outcomes[option]
	if !ok {
		return semanticvalue.Value{}, fmt.Errorf("option %q is not authored; view the card's option tokens", option)
	}
	fields := semanticvalue.EmptyObject()
	for _, input := range inputs {
		name, text, ok := strings.Cut(input, "=")
		declaration, declared := outcome.Input[name]
		if !ok || !declared {
			return fields, fmt.Errorf("--input %q must be a declared key=value for option %s", input, option)
		}
		if _, duplicate := fields.Lookup(name); duplicate {
			return fields, fmt.Errorf("--input %s is repeated", name)
		}
		value, err := decisioncard.ParseInputFieldText(declaration.Type, text)
		if err != nil {
			return fields, fmt.Errorf("--input %s: %w", name, err)
		}
		fields, err = fields.With(name, value)
		if err != nil {
			return fields, err
		}
	}
	return fields, decisioncard.ValidateDecision(decisioncard.Card{Snapshot: snapshot}, option, fields)
}

func runMailboxDeferCommand(ctx context.Context, out, errOut io.Writer, opts mailboxDeferCommandOptions, cardID string) error {
	cardID = strings.TrimSpace(cardID)
	if cardID == "" {
		return returnCLIValidationError(errOut, fmt.Errorf("decision card id is required"))
	}
	until, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(opts.until))
	if err != nil {
		return returnCLIValidationError(errOut, fmt.Errorf("--until must be an RFC3339 timestamp: %w", err))
	}
	params := map[string]any{"card_id": cardID, "until": until.UTC().Format(time.RFC3339Nano)}
	if key := strings.TrimSpace(opts.idempotencyKey); key != "" {
		params["idempotency_key"] = key
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		return returnCLIAPIError(errOut, err, mailboxDecisionAPIErrorClassifier())
	}
	var result mailboxMutationResult
	if err := client.call(ctx, "mailbox.defer", params, &result); err != nil {
		return returnCLIAPIError(errOut, err, mailboxDecisionAPIErrorClassifier())
	}
	if !result.OK || result.CardID != cardID || result.Status != "pending" || result.ChangeID <= 0 || result.IdempotencyReplayed == nil {
		return returnCLIAPIError(errOut, fmt.Errorf("malformed mailbox.defer result"), mailboxDecisionAPIErrorClassifier())
	}
	fmt.Fprintf(out, "mailbox defer ok: card_id=%s status=%s change_id=%d idempotency_replayed=%t\n", result.CardID, result.Status, result.ChangeID, *result.IdempotencyReplayed)
	return nil
}

func mailboxListAPIErrorClassifier() cliAPIErrorClassifier { return cliAPIErrorClassifier{} }
func mailboxReadAPIErrorClassifier() cliAPIErrorClassifier {
	return cliAPIErrorClassifier{notFoundCodes: []string{"MAILBOX_NOT_FOUND"}}
}
func mailboxDecisionAPIErrorClassifier() cliAPIErrorClassifier {
	return cliAPIErrorClassifier{notFoundCodes: []string{"MAILBOX_NOT_FOUND"}, conflictCodes: []string{"MAILBOX_ALREADY_DECIDED", "MAILBOX_STALE_CARD", "MAILBOX_CARD_SUPERSEDED", "IDEMPOTENCY_CONFLICT"}}
}

func (o mailboxListCommandOptions) params() (map[string]any, error) {
	params := map[string]any{}
	if !o.all {
		status := strings.TrimSpace(strings.ToLower(o.status))
		if status == "" {
			status = "pending"
		}
		switch status {
		case "pending", "decided", "superseded", "expired", "deferred":
		default:
			return nil, fmt.Errorf("--status is invalid")
		}
		params["status"] = status
	}
	if value := strings.TrimSpace(o.runID); value != "" {
		params["run_id"] = value
	}
	if value := strings.TrimSpace(o.entityID); value != "" {
		params["entity_id"] = value
	}
	if value := strings.TrimSpace(o.itemType); value != "" {
		params["type"] = value
	}
	if value := strings.TrimSpace(o.priority); value != "" {
		params["priority"] = value
	}
	if (o.limitSet && o.limit <= 0) || o.limit > 200 {
		return nil, fmt.Errorf("--limit must be an integer from 1 to 200")
	}
	if o.limit > 0 {
		params["limit"] = o.limit
	}
	if value := strings.TrimSpace(o.cursor); value != "" {
		params["cursor"] = value
	}
	return params, nil
}

func validateMailboxListResult(result mailboxListResult) error {
	if result.Items == nil {
		return fmt.Errorf("malformed mailbox.list result: items is required")
	}
	if result.UnreadInformationalNotices < 0 {
		return fmt.Errorf("malformed mailbox.list result: unread_informational_notices must be non-negative")
	}
	for i, item := range result.Items {
		if err := validateMailboxProjection(item); err != nil {
			return fmt.Errorf("malformed mailbox.list result: items[%d]: %w", i, err)
		}
	}
	return nil
}

func validateMailboxProjection(item mailboxProjection) error {
	switch item.Kind {
	case "notice":
		if item.Notice == nil || strings.TrimSpace(item.Notice.MailboxID) == "" {
			return fmt.Errorf("notice is required")
		}
	case "decision_card":
		if item.DecisionCard == nil || strings.TrimSpace(item.DecisionCard.CardID) == "" {
			return fmt.Errorf("decision_card is required")
		}
		if err := validateMailboxDecisionCardAnchor(*item.DecisionCard); err != nil {
			return err
		}
		if item.DecisionCard.AnchorKind == string(decisioncard.AnchorKindProposedEffect) {
			if item.Effect == nil || item.Effect.RequestEventID == "" || item.Effect.ActivityID == "" || item.Effect.DispatchState == "" {
				return fmt.Errorf("proposed_effect dispatch state is required")
			}
		} else if item.Effect != nil {
			return fmt.Errorf("effect state is valid only for proposed_effect cards")
		}
	default:
		return fmt.Errorf("kind must be notice or decision_card")
	}
	return nil
}

func validateMailboxDecisionCardAnchor(card mailboxDecisionCardSummary) error {
	switch strings.TrimSpace(card.AnchorKind) {
	case string(decisioncard.AnchorKindStageGate):
		if card.Anchor.FlowInstance == "" || card.Anchor.EntityID == "" || card.Anchor.Stage == "" || card.Anchor.StageActivationID == "" || card.Decision == "" {
			return fmt.Errorf("stage_gate anchor detail is incomplete")
		}
		if card.Category != "" || card.Anchor.RequesterAgentID != "" || card.Anchor.OperationID != "" {
			return fmt.Errorf("stage_gate card carries human_task selector fields")
		}
	case string(decisioncard.AnchorKindHumanTask):
		if card.Anchor.RequesterAgentID == "" || card.Anchor.OperationID == "" || card.Anchor.Category == "" || card.Category == "" {
			return fmt.Errorf("human_task anchor detail is incomplete")
		}
		if card.Category != card.Anchor.Category || card.Decision != "" || card.Anchor.Stage != "" || card.Anchor.StageActivationID != "" {
			return fmt.Errorf("human_task card carries conflicting anchor detail")
		}
	case string(decisioncard.AnchorKindProposedEffect):
		if card.Anchor.RequestEventID == "" || card.Anchor.ActivityID == "" || card.Anchor.Decision == "" || card.Decision == "" {
			return fmt.Errorf("proposed_effect anchor detail is incomplete")
		}
		if card.Decision != card.Anchor.Decision || card.Anchor.Stage != "" || card.Anchor.RequesterAgentID != "" {
			return fmt.Errorf("proposed_effect card carries conflicting anchor detail")
		}
	default:
		return fmt.Errorf("anchor_kind must be one of: %s", decisioncard.RegisteredAnchorKindDescription())
	}
	if card.Scope.Kind == "" {
		return fmt.Errorf("decision-card scope is required")
	}
	return nil
}

func validateMailboxDetailResult(result mailboxDetailProjection) error {
	switch result.Kind {
	case "notice":
		if result.Notice == nil || strings.TrimSpace(result.Notice.Item.MailboxID) == "" {
			return fmt.Errorf("malformed mailbox.get notice")
		}
	case "decision_card":
		if result.DecisionCard == nil || strings.TrimSpace(result.DecisionCard.CardID) == "" || strings.TrimSpace(result.DecisionCard.CardContentHash) == "" || result.DecisionCard.Snapshot == nil {
			return fmt.Errorf("malformed mailbox.get decision card")
		}
		if err := validateMailboxDecisionCardAnchor(result.DecisionCard.mailboxDecisionCardSummary); err != nil {
			return err
		}
		if result.DecisionCard.Status == "decided" && (result.DecisionCard.Verdict == "" || result.DecisionCard.DecidedAt == "") {
			return fmt.Errorf("malformed mailbox.get decided card: verdict and decided_at are required")
		}
		if result.DecisionCard.AnchorKind == string(decisioncard.AnchorKindProposedEffect) {
			if result.Effect == nil || result.Effect.RequestEventID == "" || result.Effect.ActivityID == "" || result.Effect.DispatchState == "" {
				return fmt.Errorf("malformed mailbox.get proposed_effect dispatch state")
			}
		} else if result.Effect != nil {
			return fmt.Errorf("mailbox.get effect state is valid only for proposed_effect cards")
		}
	default:
		return fmt.Errorf("malformed mailbox.get result: kind must be notice or decision_card")
	}
	return nil
}

func writeMailboxListResult(out io.Writer, result mailboxListResult) {
	if out == nil {
		return
	}
	fmt.Fprintf(out, "⚠ %d unread operator notices\n\n", result.UnreadInformationalNotices)
	rows := make([][]string, 0, len(result.Items))
	for _, projection := range result.Items {
		if projection.Kind == "notice" {
			item := projection.Notice
			rows = append(rows, []string{item.MailboxID, "notice", item.Status, item.Type, item.SourceFlow, item.CreatedAt})
			continue
		}
		card := projection.DecisionCard
		label, scope := mailboxDecisionCardListLabels(*card)
		rows = append(rows, []string{card.CardID, "decision_card", card.Status, label, scope, card.CreatedAt})
	}
	footers := []string{}
	if result.NextCursor != "" {
		footers = append(footers, "next_cursor="+result.NextCursor)
	}
	writeCLITable(out, cliTable{Columns: []cliTableColumn{{Header: "MAILBOX_ID", KeyColumn: true, IdentifierFamily: cliIdentifierFamilyMailbox}, {Header: "KIND"}, {Header: "STATUS"}, {Header: "TYPE/DECISION"}, {Header: "FLOW"}, {Header: "CREATED"}}, Rows: rows, EmptyMessage: "No mailbox items match the current filters.", FooterLines: footers})
}

func writeMailboxDetailResult(out io.Writer, result mailboxDetailProjection) {
	if out == nil {
		return
	}
	if result.Kind == "notice" {
		item := result.Notice.Item
		writeCLITitle(out, "Mailbox notice "+item.MailboxID)
		writeCLIFieldLine(out, cliDetailField{Key: "status", Value: item.Status}, cliDetailField{Key: "type", Value: item.Type}, cliDetailField{Key: "priority", Value: item.Priority})
		writeMailboxObject(out, "payload", result.Notice.Payload)
		return
	}
	card := result.DecisionCard
	writeCLITitle(out, "Decision card "+card.CardID)
	if card.Status == decisioncard.StatusSuperseded {
		fmt.Fprintln(out, decisioncard.SupersededMessage(card.SupersededReason))
	}
	writeCLIFieldLine(out, cliDetailField{Key: "status", Value: card.Status}, cliDetailField{Key: "anchor_kind", Value: card.AnchorKind}, cliDetailField{Key: "scope", Value: mailboxDecisionCardScopeLabel(card.Scope)})
	if card.AnchorKind == "stage_gate" {
		writeCLIFieldLine(out, cliDetailField{Key: "decision", Value: card.Decision}, cliDetailField{Key: "stage", Value: card.Anchor.Stage})
	} else if card.AnchorKind == "human_task" {
		writeCLIFieldLine(out, cliDetailField{Key: "category", Value: card.Category}, cliDetailField{Key: "requested_by", Value: card.Anchor.RequesterAgentID})
	} else {
		writeCLIFieldLine(out, cliDetailField{Key: "decision", Value: card.Decision}, cliDetailField{Key: "activity", Value: card.Anchor.ActivityID})
		writeCLIFieldLine(out, cliDetailField{Key: "authorization", Value: card.Status}, cliDetailField{Key: "dispatch", Value: result.Effect.DispatchState})
		fmt.Fprintf(out, "activity_request_id=%s\n", result.Effect.RequestEventID)
		if result.Effect.DispatchReason != "" {
			fmt.Fprintln(out, result.Effect.DispatchReason)
		}
	}
	fmt.Fprintf(out, "card_content_hash=%s\n", card.CardContentHash)
	question, _ := card.Snapshot["title"].(string)
	writeCLIFieldLine(out, cliDetailField{Key: "question", Value: question}, cliDetailField{Key: "run", Value: card.RunID}, cliDetailField{Key: "flow", Value: card.Anchor.FlowID}, cliDetailField{Key: "instance", Value: card.Scope.FlowInstance})
	if created, err := time.Parse(time.RFC3339Nano, card.CreatedAt); err == nil {
		writeCLIFieldLine(out, cliDetailField{Key: "age", Value: time.Since(created).Round(time.Second).String()})
	}
	writeMailboxOptions(out, card.Snapshot)
	writeMailboxObject(out, "snapshot", card.Snapshot)
}

func writeMailboxOptions(out io.Writer, snapshot map[string]any) {
	raw, err := json.Marshal(snapshot)
	if err != nil {
		return
	}
	decoded, err := decisioncard.DecodeSnapshot(raw)
	if err != nil {
		return
	}
	writeMailboxObject(out, "context", decoded.Context.Interface().(map[string]any))
	names := make([]string, 0, len(decoded.Outcomes))
	for name := range decoded.Outcomes {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		outcome := decoded.Outcomes[name]
		fmt.Fprintf(out, "Option: %s - %s\n", name, outcome.Label)
		for _, key := range outcome.InputOrder {
			input := outcome.Input[key]
			presence := "optional"
			if input.Required {
				presence = "required"
			}
			fmt.Fprintf(out, "  --input %s=<%s> (%s)\n", key, input.Type, presence)
		}
	}
}

func mailboxDecisionCardListLabels(card mailboxDecisionCardSummary) (string, string) {
	if card.AnchorKind == "stage_gate" {
		return "stage_gate:" + card.Decision, mailboxDecisionCardScopeLabel(card.Scope)
	}
	if card.AnchorKind == "human_task" {
		return "human_task:" + card.Category, mailboxDecisionCardScopeLabel(card.Scope)
	}
	return "proposed_effect:" + card.Decision, mailboxDecisionCardScopeLabel(card.Scope)
}

func mailboxDecisionCardScopeLabel(scope mailboxDecisionCardScope) string {
	switch scope.Kind {
	case "entity":
		return scope.FlowInstance + "/" + scope.EntityID
	case "flow":
		return scope.FlowInstance
	case "global":
		return "global"
	default:
		return ""
	}
}

func writeMailboxObject(out io.Writer, label string, value map[string]any) {
	raw, _ := json.Marshal(value)
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	fmt.Fprintf(out, "%s=%s\n", label, raw)
}
