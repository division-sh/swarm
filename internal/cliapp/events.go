package cliapp

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/events"
	runtimefailures "github.com/division-sh/swarm/internal/runtime/failures"
	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

const (
	eventObservationMethodList      = "event.list"
	eventObservationMethodGet       = "event.get"
	eventObservationMethodSubscribe = "event.subscribe"
	eventObservationExitValidation  = 2
	eventObservationExitRuntime     = 3
	eventObservationExitAuth        = 4
	eventObservationExitNotFound    = 5
	eventReplayMethod               = "event.replay"
	eventReplayExitValidation       = 2
	eventReplayExitRuntime          = 3
	eventReplayExitAuth             = 4
	eventReplayExitNotFound         = 5
	eventReplayExitConflict         = 6
)

type eventFilterOptions struct {
	runID            string
	entityID         string
	eventName        string
	deliveryStatus   string
	subscriberID     string
	subscriberType   string
	reasonCode       string
	hasDeadLetter    bool
	hasDeadLetterSet bool
}

type eventListCommandOptions struct {
	apiOptions rootCommandOptions
	filter     eventFilterOptions
	since      string
	until      string
	sinceSet   bool
	untilSet   bool
	reference  time.Time
	limit      int
	limitSet   bool
	cursor     string
}

type eventFollowCommandOptions struct {
	apiOptions  rootCommandOptions
	filter      eventFilterOptions
	replaySince string
}

type eventReplayCommandOptions struct {
	apiOptions     rootCommandOptions
	subscribers    []string
	idempotencyKey string
}

type eventListResult struct {
	Events     []eventFull `json:"events"`
	NextCursor string      `json:"next_cursor,omitempty"`
}

type eventFull struct {
	EventID                  string            `json:"event_id"`
	EventName                string            `json:"event_name"`
	ExecutionMode            string            `json:"execution_mode"`
	CreatedAt                string            `json:"created_at"`
	RunID                    string            `json:"run_id,omitempty"`
	EntityID                 string            `json:"entity_id,omitempty"`
	SourceEventID            string            `json:"source_event_id,omitempty"`
	OperatorReferenceEventID string            `json:"operator_reference_event_id,omitempty"`
	Source                   string            `json:"source"`
	ProducerType             string            `json:"producer_type"`
	Payload                  map[string]any    `json:"payload"`
	Deliveries               []eventDelivery   `json:"deliveries"`
	NoDelivery               *eventNoDelivery  `json:"no_delivery,omitempty"`
	DeadLetters              []eventDeadLetter `json:"dead_letters"`

	ConnectPlans []eventConnectPlanEvaluation `json:"-"`
}

type eventDelivery struct {
	DeliveryID     string                    `json:"delivery_id"`
	SubscriberType string                    `json:"subscriber_type"`
	SubscriberID   string                    `json:"subscriber_id"`
	Target         *eventDeliveryTarget      `json:"target"`
	Status         string                    `json:"status"`
	SessionID      string                    `json:"session_id,omitempty"`
	ReasonCode     string                    `json:"reason_code,omitempty"`
	Failure        *runtimefailures.Envelope `json:"failure,omitempty"`
	RetryCount     *int                      `json:"retry_count"`
	RetryScheduled *bool                     `json:"retry_scheduled"`
	Terminal       *bool                     `json:"terminal"`
	CreatedAt      string                    `json:"created_at,omitempty"`
	StartedAt      string                    `json:"started_at,omitempty"`
	FinishedAt     string                    `json:"finished_at,omitempty"`
	DeadLetters    []eventDeadLetter         `json:"dead_letters,omitempty"`
}

type eventDeliveryTarget struct {
	Kind         string `json:"kind,omitempty"`
	FlowID       string `json:"flow_id,omitempty"`
	FlowInstance string `json:"flow_instance,omitempty"`
	EntityID     string `json:"entity_id,omitempty"`
}

type eventNoDelivery struct {
	Reason string                       `json:"reason"`
	Plans  []eventConnectPlanEvaluation `json:"plans"`
}

type eventConnectPlanEvaluation struct {
	PlanSHA256 string                          `json:"plan_sha256"`
	Resolution string                          `json:"resolution"`
	Targets    []eventConnectPlanTarget        `json:"targets"`
	Candidates []eventConnectCandidateEvidence `json:"candidates"`
}

type eventConnectPlanTarget struct {
	FlowID       string `json:"flow_id,omitempty"`
	FlowInstance string `json:"flow_instance,omitempty"`
	EntityID     string `json:"entity_id,omitempty"`
}

type eventConnectCandidateEvidence struct {
	ReceiverSHA256 string `json:"receiver_sha256"`
	RecipientKind  string `json:"recipient_kind"`
	RecipientID    string `json:"recipient_id"`
	Path           string `json:"path,omitempty"`
	AgentIdentity  string `json:"agent_identity,omitempty"`
	Outcome        string `json:"outcome"`
}

func strictEventJSON(raw []byte, target any) error {
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values are not allowed")
		}
		return err
	}
	return nil
}

func (e *eventFull) UnmarshalJSON(raw []byte) error {
	type wire eventFull
	decoded := struct {
		*wire
		ConnectPlans json.RawMessage `json:"connect_plans"`
	}{wire: (*wire)(e)}
	if err := strictEventJSON(raw, &decoded); err != nil {
		return err
	}
	e.ConnectPlans = nil
	if decoded.ConnectPlans == nil {
		return nil
	}
	if err := strictEventJSON(decoded.ConnectPlans, &e.ConnectPlans); err != nil {
		return err
	}
	if e.ConnectPlans == nil {
		return fmt.Errorf("malformed %s: plans is required", "connect_plans")
	}
	return nil
}

func (d *eventDelivery) UnmarshalJSON(raw []byte) error {
	type wire eventDelivery
	return strictEventJSON(raw, (*wire)(d))
}

func (t *eventDeliveryTarget) UnmarshalJSON(raw []byte) error {
	type wire eventDeliveryTarget
	return strictEventJSON(raw, (*wire)(t))
}

func (d *eventNoDelivery) UnmarshalJSON(raw []byte) error {
	type wire eventNoDelivery
	return strictEventJSON(raw, (*wire)(d))
}

func (p *eventConnectPlanEvaluation) UnmarshalJSON(raw []byte) error {
	type wire eventConnectPlanEvaluation
	return strictEventJSON(raw, (*wire)(p))
}

func (t *eventConnectPlanTarget) UnmarshalJSON(raw []byte) error {
	type wire eventConnectPlanTarget
	return strictEventJSON(raw, (*wire)(t))
}

func (e *eventConnectCandidateEvidence) UnmarshalJSON(raw []byte) error {
	type wire eventConnectCandidateEvidence
	return strictEventJSON(raw, (*wire)(e))
}

type eventDeadLetter struct {
	DeadLetterID string                   `json:"dead_letter_id"`
	DeliveryID   string                   `json:"delivery_id,omitempty"`
	ClaimVersion int64                    `json:"claim_version,omitempty"`
	Failure      runtimefailures.Envelope `json:"failure"`
	RetryCount   *int                     `json:"retry_count"`
	ChainDepth   *int                     `json:"chain_depth"`
	CreatedAt    string                   `json:"created_at"`
	HandlerNode  string                   `json:"handler_node,omitempty"`
}

type eventSubscriptionResult struct {
	SubscriptionID string `json:"subscription_id"`
}

type eventReplayResult struct {
	EventID             string                `json:"event_id"`
	ReplayEventID       string                `json:"replay_event_id"`
	AuditEventID        string                `json:"audit_event_id"`
	SubscribersReplayed []string              `json:"subscribers_replayed"`
	OriginalDeliveries  []eventReplayDelivery `json:"original_deliveries"`
	NewDeliveries       []eventReplayDelivery `json:"new_deliveries"`
}

type eventReplayDelivery struct {
	DeliveryID       string                    `json:"delivery_id"`
	SubscriberID     string                    `json:"subscriber_id"`
	SessionID        string                    `json:"session_id,omitempty"`
	Status           string                    `json:"status"`
	ReasonCode       string                    `json:"reason_code,omitempty"`
	Failure          *runtimefailures.Envelope `json:"failure,omitempty"`
	Attempt          int                       `json:"attempt"`
	RetryCount       int                       `json:"retry_count"`
	RetryScheduled   bool                      `json:"retry_scheduled"`
	Terminal         bool                      `json:"terminal"`
	CreatedAt        string                    `json:"created_at,omitempty"`
	StartedAt        string                    `json:"started_at,omitempty"`
	FinishedAt       string                    `json:"finished_at,omitempty"`
	DeadLetters      []eventDeadLetter         `json:"dead_letters,omitempty"`
	SourceDeliveryID string                    `json:"source_delivery_id,omitempty"`
}

type eventSubscriptionNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  struct {
		Subscription string    `json:"subscription"`
		Result       eventFull `json:"result"`
	} `json:"params"`
}

type eventSubscription struct {
	conn           *websocket.Conn
	endpoint       string
	subscriptionID string
	events         chan eventFull
	errs           chan error
}

var eventObservationValidDeliveryStatuses = map[string]struct{}{
	"canceled":    {},
	"pending":     {},
	"in_progress": {},
	"delivered":   {},
	"failed":      {},
	"dead_letter": {},
}

var eventObservationValidSubscriberTypes = map[string]struct{}{
	"node":  {},
	"agent": {},
}

func newEventCommand(opts rootCommandOptions) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "event",
		Short: "Publish, list, follow, view, or replay events.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(
		newEventsListCommand(opts),
		newEventsFollowCommand(opts),
		newEventViewCommand(opts),
		newEventPublishCommand(opts),
		newEventReplayCommand(opts),
	)
	return cmd
}

func newEventsListCommand(opts rootCommandOptions) *cobra.Command {
	listOpts := eventListCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List events with filters.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			listOpts.filter.hasDeadLetterSet = cmd.Flags().Changed("has-dead-letter")
			listOpts.limitSet = cmd.Flags().Changed("limit")
			listOpts.sinceSet = cmd.Flags().Changed("since")
			listOpts.untilSet = cmd.Flags().Changed("until")
			listOpts.reference = cliReadWindowReference(listOpts.apiOptions.now)
			return runEventListCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), listOpts)
		},
	}
	bindEventFilterFlags(cmd, &listOpts.filter)
	cmd.Flags().StringVar(&listOpts.since, "since", "", "Optional RFC3339 or relative lower created_at bound")
	cmd.Flags().StringVar(&listOpts.until, "until", "", "Optional RFC3339 or relative upper created_at bound")
	cmd.Flags().IntVar(&listOpts.limit, "limit", 0, "Optional page size, 1-1000")
	cmd.Flags().StringVar(&listOpts.cursor, "cursor", "", "Optional pagination cursor")
	bindCLIAPIConnectionFlags(cmd, &listOpts.apiOptions)
	return cmd
}

func newEventsFollowCommand(opts rootCommandOptions) *cobra.Command {
	followOpts := eventFollowCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{
		Use:   "follow",
		Short: "Follow the live event stream.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			followOpts.filter.hasDeadLetterSet = cmd.Flags().Changed("has-dead-letter")
			return runEventFollowCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), followOpts)
		},
	}
	bindEventFilterFlags(cmd, &followOpts.filter)
	cmd.Flags().StringVar(&followOpts.replaySince, "replay-since", "", "Optional RFC3339 catch-up window start")
	bindCLIAPIConnectionFlags(cmd, &followOpts.apiOptions)
	return cmd
}

func newEventViewCommand(opts rootCommandOptions) *cobra.Command {
	apiOpts := opts
	cmd := &cobra.Command{
		Use:   "view <event-id>",
		Short: "View one event.",
		Args:  argcount.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runEventViewCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), apiOpts, args[0])
		},
	}
	argcount.SetDiscoveryHint(cmd, "List event ids with `swarm event list`.")
	bindCLIAPIConnectionFlags(cmd, &apiOpts)
	return cmd
}

const eventReplayUse = "replay <event-id>"

func newEventReplayCommand(opts rootCommandOptions) *cobra.Command {
	replayOpts := eventReplayCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{
		Use:   eventReplayUse,
		Short: "Replay one event.",
		Args:  argcount.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runEventReplayCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), args, replayOpts)
		},
	}
	argcount.SetDiscoveryHint(cmd, "List event ids with `swarm event list`.")
	cmd.Flags().StringArrayVar(&replayOpts.subscribers, "subscriber", nil, "Original agent subscriber to replay to; repeat to select a subset")
	cmd.Flags().StringVar(&replayOpts.idempotencyKey, "idempotency-key", "", "Optional idempotency key for safe retries (advanced)")
	_ = cmd.Flags().MarkHidden("idempotency-key")
	bindCLIAPIConnectionFlagsWithClass(cmd, &replayOpts.apiOptions, cliAPICommandClassMutating, "swarm event replay")
	return cmd
}

func bindEventFilterFlags(cmd *cobra.Command, opts *eventFilterOptions) {
	cmd.Flags().StringVar(&opts.runID, "run-id", "", "Filter by run id")
	cmd.Flags().StringVar(&opts.entityID, "entity-id", "", "Filter by entity id")
	cmd.Flags().StringVar(&opts.eventName, "event-name", "", "Filter by event name")
	cmd.Flags().StringVar(&opts.deliveryStatus, "delivery-status", "", "Filter by delivery status")
	cmd.Flags().StringVar(&opts.subscriberID, "subscriber-id", "", "Filter by subscriber id")
	cmd.Flags().StringVar(&opts.subscriberType, "subscriber-type", "", "Filter by subscriber type: node or agent")
	cmd.Flags().StringVar(&opts.reasonCode, "reason-code", "", "Filter by delivery/dead-letter reason code")
	cmd.Flags().BoolVar(&opts.hasDeadLetter, "has-dead-letter", false, "Filter by whether the event has dead letters")
}

func runEventListCommand(ctx context.Context, out, errOut io.Writer, opts eventListCommandOptions) error {
	params, err := opts.params()
	if err != nil {
		return returnCLIValidationError(errOut, err)
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	var result eventListResult
	if err := client.call(ctx, eventObservationMethodList, params, &result); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	if err := validateEventListResult(result); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationExitRuntime}
	}
	writeEventListResult(out, result)
	return nil
}

func runEventViewCommand(ctx context.Context, out, errOut io.Writer, opts rootCommandOptions, eventID string) error {
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		fmt.Fprintln(errOut, "event id is required")
		return commandExitError{code: eventObservationExitValidation}
	}
	client, err := newCLIAPIClient(opts)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	var result eventFull
	if err := client.call(ctx, eventObservationMethodGet, map[string]any{"event_id": eventID}, &result); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	if err := validateEventFull("event.get result", result); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationExitRuntime}
	}
	writeEventDetailResult(out, result)
	return nil
}

func runEventReplayCommand(ctx context.Context, out, errOut io.Writer, args []string, opts eventReplayCommandOptions) error {
	eventID, subscribers, err := validateEventReplayArgs(args, opts.subscribers)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventReplayExitValidation}
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventReplayErrorExitCode(err)}
	}
	var result eventReplayResult
	if err := client.call(ctx, eventReplayMethod, opts.params(eventID, subscribers), &result); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventReplayErrorExitCode(err)}
	}
	if err := validateEventReplayResult(result, eventID); err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventReplayExitRuntime}
	}
	writeEventReplayResult(out, result)
	return nil
}

func runEventFollowCommand(ctx context.Context, out, errOut io.Writer, opts eventFollowCommandOptions) error {
	params, err := opts.params()
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationExitValidation}
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	wsEndpoint, err := runCommandWebSocketEndpoint(client.endpoint)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	sub, err := subscribeEvents(ctx, wsEndpoint, client.token, params)
	if err != nil {
		writeCLIAPIError(errOut, err)
		return commandExitError{code: eventObservationErrorExitCode(err)}
	}
	defer sub.close()
	for {
		select {
		case <-ctx.Done():
			fmt.Fprintln(errOut, "detached from event stream")
			return commandExitError{code: 130}
		case event, ok := <-sub.events:
			if !ok {
				select {
				case err := <-sub.errs:
					if err != nil {
						writeCLIAPIError(errOut, err)
						return commandExitError{code: eventObservationErrorExitCode(err)}
					}
				default:
				}
				return nil
			}
			writeEventFollowEvent(out, event)
		case err := <-sub.errs:
			if err != nil {
				writeCLIAPIError(errOut, err)
				return commandExitError{code: eventObservationErrorExitCode(err)}
			}
		}
	}
}

func (opts eventListCommandOptions) params() (map[string]any, error) {
	params := map[string]any{}
	filter, err := opts.filter.params()
	if err != nil {
		return nil, err
	}
	params["filter"] = filter
	if cursor := strings.TrimSpace(opts.cursor); cursor != "" {
		params["cursor"] = cursor
	}
	if opts.limitSet {
		if opts.limit < 1 || opts.limit > 1000 {
			return nil, fmt.Errorf("--limit must be between 1 and 1000")
		}
		params["limit"] = opts.limit
	}
	window, err := resolveCLIReadWindow(cliReadWindowInput{
		Since:        cliReadWindowBoundInput{Value: opts.since, Set: opts.sinceSet},
		Until:        cliReadWindowBoundInput{Value: opts.until, Set: opts.untilSet},
		ReferenceUTC: opts.reference,
	})
	if err != nil {
		return nil, err
	}
	window.AddParams(params)
	return params, nil
}

func (opts eventFollowCommandOptions) params() (map[string]any, error) {
	params := map[string]any{}
	filter, err := opts.filter.params()
	if err != nil {
		return nil, err
	}
	params["filter"] = filter
	if replaySince := strings.TrimSpace(opts.replaySince); replaySince != "" {
		if err := validateRFC3339Flag("--replay-since", replaySince); err != nil {
			return nil, err
		}
		params["replay_since"] = replaySince
	}
	return params, nil
}

func validateEventReplayArgs(args []string, subscriberFlags []string) (string, []string, error) {
	if len(args) != 1 {
		return "", nil, argcount.NewDiagnosticFromUse("swarm event replay", "replay", eventReplayUse, args, argcount.Rule{Exact: 1}, "List event ids with `swarm event list`.")
	}
	eventID := strings.TrimSpace(args[0])
	if eventID == "" {
		return "", nil, fmt.Errorf("event id is required")
	}
	subscribers := make([]string, 0, len(subscriberFlags))
	for _, subscriber := range subscriberFlags {
		subscriber = strings.TrimSpace(subscriber)
		if subscriber == "" {
			return "", nil, fmt.Errorf("--subscriber must be a non-empty agent id")
		}
		subscribers = append(subscribers, subscriber)
	}
	return eventID, subscribers, nil
}

func (opts eventReplayCommandOptions) params(eventID string, subscribers []string) map[string]any {
	params := map[string]any{"event_id": eventID}
	if len(subscribers) > 0 {
		params["subscribers"] = subscribers
	}
	if key := strings.TrimSpace(opts.idempotencyKey); key != "" {
		params["idempotency_key"] = key
	}
	return params
}

func (opts eventFilterOptions) params() (map[string]any, error) {
	filter := map[string]any{}
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "run_id", value: opts.runID},
		{name: "entity_id", value: opts.entityID},
		{name: "event_name", value: opts.eventName},
		{name: "subscriber_id", value: opts.subscriberID},
		{name: "reason_code", value: opts.reasonCode},
	} {
		if value := strings.TrimSpace(field.value); value != "" {
			filter[field.name] = value
		}
	}
	if status := strings.ToLower(strings.TrimSpace(opts.deliveryStatus)); status != "" {
		if _, ok := eventObservationValidDeliveryStatuses[status]; !ok {
			return nil, fmt.Errorf("--delivery-status must be one of pending, in_progress, delivered, failed, dead_letter, canceled")
		}
		filter["delivery_status"] = status
	}
	if subscriberType := strings.ToLower(strings.TrimSpace(opts.subscriberType)); subscriberType != "" {
		if _, ok := eventObservationValidSubscriberTypes[subscriberType]; !ok {
			return nil, fmt.Errorf("--subscriber-type must be one of node, agent")
		}
		filter["subscriber_type"] = subscriberType
	}
	if opts.hasDeadLetterSet {
		filter["has_dead_letter"] = opts.hasDeadLetter
	}
	return filter, nil
}

func validateEventListResult(result eventListResult) error {
	if result.Events == nil {
		return fmt.Errorf("malformed event.list result: events is required")
	}
	for i, event := range result.Events {
		if err := validateEventFull(fmt.Sprintf("event.list result: events[%d]", i), event); err != nil {
			return err
		}
	}
	return nil
}

func validateEventFull(prefix string, event eventFull) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "event_id", value: event.EventID},
		{name: "event_name", value: event.EventName},
		{name: "execution_mode", value: event.ExecutionMode},
		{name: "created_at", value: event.CreatedAt},
		{name: "source", value: event.Source},
		{name: "producer_type", value: event.ProducerType},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("malformed %s: %s is required", prefix, field.name)
		}
	}
	if err := validateRequiredTimestamp(prefix+".created_at", event.CreatedAt); err != nil {
		return err
	}
	if event.ExecutionMode != "live" && event.ExecutionMode != "mock" {
		return fmt.Errorf("malformed %s: execution_mode must be live or mock", prefix)
	}
	if event.ProducerType != strings.TrimSpace(event.ProducerType) || !events.EventProducerType(event.ProducerType).Valid() {
		return fmt.Errorf("malformed %s: producer_type=%q is invalid", prefix, event.ProducerType)
	}
	if event.Payload == nil {
		return fmt.Errorf("malformed %s: payload is required", prefix)
	}
	if event.Deliveries == nil {
		return fmt.Errorf("malformed %s: deliveries is required", prefix)
	}
	if len(event.Deliveries) == 0 && event.NoDelivery == nil {
		return fmt.Errorf("malformed %s: no_delivery is required when deliveries is empty", prefix)
	}
	if len(event.Deliveries) > 0 && event.NoDelivery != nil {
		return fmt.Errorf("malformed %s: delivery and no_delivery arms are mutually exclusive", prefix)
	}
	if event.NoDelivery != nil {
		if err := validateEventNoDelivery(prefix+".no_delivery", *event.NoDelivery); err != nil {
			return err
		}
	}
	if event.ConnectPlans != nil {
		if err := validateEventConnectPlans(prefix+".connect_plans", event.ConnectPlans); err != nil {
			return err
		}
	}
	if event.DeadLetters == nil {
		return fmt.Errorf("malformed %s: dead_letters is required", prefix)
	}
	for i, delivery := range event.Deliveries {
		if err := validateEventDelivery(fmt.Sprintf("%s.deliveries[%d]", prefix, i), delivery); err != nil {
			return err
		}
	}
	for i, deadLetter := range event.DeadLetters {
		if err := validateEventDeadLetter(fmt.Sprintf("%s.dead_letters[%d]", prefix, i), deadLetter); err != nil {
			return err
		}
	}
	return nil
}

func validateEventDelivery(prefix string, delivery eventDelivery) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "delivery_id", value: delivery.DeliveryID},
		{name: "subscriber_type", value: delivery.SubscriberType},
		{name: "subscriber_id", value: delivery.SubscriberID},
		{name: "status", value: delivery.Status},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("malformed %s: %s is required", prefix, field.name)
		}
	}
	if _, ok := eventObservationValidSubscriberTypes[strings.TrimSpace(delivery.SubscriberType)]; !ok {
		return fmt.Errorf("malformed %s: subscriber_type=%q is not a valid SubscriberType", prefix, delivery.SubscriberType)
	}
	if _, ok := eventObservationValidDeliveryStatuses[strings.TrimSpace(delivery.Status)]; !ok {
		return fmt.Errorf("malformed %s: status=%q is not a valid DeliveryStatus", prefix, delivery.Status)
	}
	if delivery.Target == nil {
		return fmt.Errorf("malformed %s: target is required", prefix)
	}
	if err := validateEventDeliveryTarget(prefix+".target", delivery.SubscriberType == "node", *delivery.Target); err != nil {
		return err
	}
	if delivery.RetryCount == nil {
		return fmt.Errorf("malformed %s: retry_count is required", prefix)
	}
	if *delivery.RetryCount < 0 {
		return fmt.Errorf("malformed %s: retry_count must be >= 0", prefix)
	}
	if delivery.RetryScheduled == nil {
		return fmt.Errorf("malformed %s: retry_scheduled is required", prefix)
	}
	if delivery.Terminal == nil {
		return fmt.Errorf("malformed %s: terminal is required", prefix)
	}
	if err := validateEventDeliveryFailure(prefix, delivery.Status, delivery.Failure); err != nil {
		return err
	}
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "created_at", value: delivery.CreatedAt},
		{name: "started_at", value: delivery.StartedAt},
		{name: "finished_at", value: delivery.FinishedAt},
	} {
		if err := validateOptionalTimestamp(prefix+"."+field.name, field.value); err != nil {
			return err
		}
	}
	for i, deadLetter := range delivery.DeadLetters {
		if err := validateEventDeadLetter(fmt.Sprintf("%s.dead_letters[%d]", prefix, i), deadLetter); err != nil {
			return err
		}
	}
	return nil
}

func validateEventDeliveryTarget(prefix string, nodeRecipient bool, target eventDeliveryTarget) error {
	kind := strings.TrimSpace(target.Kind)
	flowID := strings.TrimSpace(target.FlowID)
	flowInstance := strings.TrimSpace(target.FlowInstance)
	entityID := strings.TrimSpace(target.EntityID)
	if kind == "" {
		if nodeRecipient || flowID != "" || flowInstance != "" || entityID != "" {
			return fmt.Errorf("malformed %s: kind is required for an owned target", prefix)
		}
		return nil
	}
	if flowID == "" || flowInstance == "" {
		return fmt.Errorf("malformed %s: flow_id and flow_instance are required", prefix)
	}
	switch kind {
	case "existing_entity", "materializing_entity":
		if entityID == "" {
			return fmt.Errorf("malformed %s: entity_id is required for %s", prefix, kind)
		}
	case "entityless_receiver":
		if entityID != "" {
			return fmt.Errorf("malformed %s: entity_id is forbidden for entityless_receiver", prefix)
		}
	default:
		return fmt.Errorf("malformed %s: kind=%q is invalid", prefix, kind)
	}
	return nil
}

func validateEventNoDelivery(prefix string, disposition eventNoDelivery) error {
	validReasons := map[string]struct{}{
		"matched_no_recipient": {}, "resolution_blocked": {}, "declared_consumer_no_plan": {}, "no_subscriber_by_design": {},
	}
	if _, ok := validReasons[disposition.Reason]; !ok {
		return fmt.Errorf("malformed %s: reason=%q is invalid", prefix, disposition.Reason)
	}
	if disposition.Plans == nil {
		return fmt.Errorf("malformed %s: plans is required", prefix)
	}
	return validateEventConnectPlans(prefix+".plans", disposition.Plans)
}

func validateEventConnectPlans(prefix string, plans []eventConnectPlanEvaluation) error {
	validResolutions := map[string]struct{}{
		"resolved": {}, "runtime_resolution_required": {}, "resolution_blocker": {}, "no_registration": {},
	}
	validOutcomes := map[string]struct{}{"accepted": {}, "pin_mismatch": {}, "path_mismatch": {}}
	seenPlans := map[string]struct{}{}
	for index, plan := range plans {
		planPrefix := fmt.Sprintf("%s[%d]", prefix, index)
		if !validSHA256(plan.PlanSHA256) {
			return fmt.Errorf("malformed %s: plan_sha256 is invalid", planPrefix)
		}
		if _, duplicate := seenPlans[plan.PlanSHA256]; duplicate {
			return fmt.Errorf("malformed %s: duplicate plan_sha256", planPrefix)
		}
		seenPlans[plan.PlanSHA256] = struct{}{}
		if _, ok := validResolutions[plan.Resolution]; !ok {
			return fmt.Errorf("malformed %s: resolution=%q is invalid", planPrefix, plan.Resolution)
		}
		if plan.Targets == nil || plan.Candidates == nil {
			return fmt.Errorf("malformed %s: targets and candidates are required", planPrefix)
		}
		switch plan.Resolution {
		case "resolved":
			if len(plan.Candidates) == 0 {
				return fmt.Errorf("malformed %s: resolved plan requires candidate outcomes", planPrefix)
			}
		case "runtime_resolution_required", "resolution_blocker", "no_registration":
			if len(plan.Candidates) != 0 {
				return fmt.Errorf("malformed %s: plan-level resolution %q cannot carry candidate outcomes", planPrefix, plan.Resolution)
			}
		}
		seenCandidates := map[string]string{}
		for candidateIndex, candidate := range plan.Candidates {
			candidatePrefix := fmt.Sprintf("%s.candidates[%d]", planPrefix, candidateIndex)
			if !validSHA256(candidate.ReceiverSHA256) || strings.TrimSpace(candidate.RecipientID) == "" {
				return fmt.Errorf("malformed %s: receiver and recipient identity are required", candidatePrefix)
			}
			if candidate.RecipientKind != "node" && candidate.RecipientKind != "agent" {
				return fmt.Errorf("malformed %s: recipient_kind=%q is invalid", candidatePrefix, candidate.RecipientKind)
			}
			if _, ok := validOutcomes[candidate.Outcome]; !ok {
				return fmt.Errorf("malformed %s: outcome=%q is invalid", candidatePrefix, candidate.Outcome)
			}
			if candidate.RecipientKind == "agent" && strings.TrimSpace(candidate.AgentIdentity) == "" {
				return fmt.Errorf("malformed %s: agent_identity is required for an agent candidate", candidatePrefix)
			}
			if candidate.RecipientKind == "node" && strings.TrimSpace(candidate.AgentIdentity) != "" {
				return fmt.Errorf("malformed %s: agent_identity is forbidden for a node candidate", candidatePrefix)
			}
			identity := strings.Join([]string{candidate.ReceiverSHA256, candidate.RecipientKind, candidate.RecipientID, candidate.Path, candidate.AgentIdentity}, "\x00")
			if previous, exists := seenCandidates[identity]; exists && previous != candidate.Outcome {
				return fmt.Errorf("malformed %s: candidate identity has conflicting outcomes", candidatePrefix)
			}
			seenCandidates[identity] = candidate.Outcome
		}
	}
	return nil
}

func validSHA256(raw string) bool {
	if len(raw) != 64 || raw != strings.ToLower(raw) {
		return false
	}
	decoded, err := hex.DecodeString(raw)
	return err == nil && len(decoded) == 32
}

func validateEventDeadLetter(prefix string, deadLetter eventDeadLetter) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "dead_letter_id", value: deadLetter.DeadLetterID},
		{name: "created_at", value: deadLetter.CreatedAt},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("malformed %s: %s is required", prefix, field.name)
		}
	}
	if err := runtimefailures.ValidateEnvelope(deadLetter.Failure); err != nil {
		return fmt.Errorf("malformed %s.failure: %w", prefix, err)
	}
	if deadLetter.RetryCount == nil {
		return fmt.Errorf("malformed %s: retry_count is required", prefix)
	}
	if *deadLetter.RetryCount < 0 {
		return fmt.Errorf("malformed %s: retry_count must be >= 0", prefix)
	}
	if deadLetter.ChainDepth == nil {
		return fmt.Errorf("malformed %s: chain_depth is required", prefix)
	}
	if *deadLetter.ChainDepth < 0 {
		return fmt.Errorf("malformed %s: chain_depth must be >= 0", prefix)
	}
	if err := validateRequiredTimestamp(prefix+".created_at", deadLetter.CreatedAt); err != nil {
		return err
	}
	return nil
}

func validateEventDeliveryFailure(prefix, status string, failure *runtimefailures.Envelope) error {
	requiresFailure := status == "failed" || status == "dead_letter"
	if requiresFailure && failure == nil {
		return fmt.Errorf("malformed %s: failure is required for status %s", prefix, status)
	}
	if !requiresFailure && failure != nil {
		return fmt.Errorf("malformed %s: failure is forbidden for status %s", prefix, status)
	}
	if failure != nil {
		if err := runtimefailures.ValidateEnvelope(*failure); err != nil {
			return fmt.Errorf("malformed %s.failure: %w", prefix, err)
		}
	}
	return nil
}

func validateEventReplayResult(result eventReplayResult, expectedEventID string) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "event_id", value: result.EventID},
		{name: "replay_event_id", value: result.ReplayEventID},
		{name: "audit_event_id", value: result.AuditEventID},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("malformed event.replay result: %s is required", field.name)
		}
	}
	if strings.TrimSpace(result.EventID) != expectedEventID {
		return fmt.Errorf("malformed event.replay result: event_id=%q, want %q", result.EventID, expectedEventID)
	}
	if result.SubscribersReplayed == nil {
		return fmt.Errorf("malformed event.replay result: subscribers_replayed is required")
	}
	if result.OriginalDeliveries == nil {
		return fmt.Errorf("malformed event.replay result: original_deliveries is required")
	}
	if result.NewDeliveries == nil {
		return fmt.Errorf("malformed event.replay result: new_deliveries is required")
	}
	for i, subscriber := range result.SubscribersReplayed {
		if strings.TrimSpace(subscriber) == "" {
			return fmt.Errorf("malformed event.replay result: subscribers_replayed[%d] is required", i)
		}
	}
	for i, delivery := range result.OriginalDeliveries {
		if err := validateEventReplayDelivery(fmt.Sprintf("original_deliveries[%d]", i), delivery, false); err != nil {
			return err
		}
	}
	for i, delivery := range result.NewDeliveries {
		if err := validateEventReplayDelivery(fmt.Sprintf("new_deliveries[%d]", i), delivery, true); err != nil {
			return err
		}
	}
	return nil
}

func validateEventReplayDelivery(field string, delivery eventReplayDelivery, requireSource bool) error {
	for _, part := range []struct {
		name  string
		value string
	}{
		{name: "delivery_id", value: delivery.DeliveryID},
		{name: "subscriber_id", value: delivery.SubscriberID},
		{name: "status", value: delivery.Status},
	} {
		if strings.TrimSpace(part.value) == "" {
			return fmt.Errorf("malformed event.replay result: %s.%s is required", field, part.name)
		}
	}
	if _, ok := eventObservationValidDeliveryStatuses[strings.TrimSpace(delivery.Status)]; !ok {
		return fmt.Errorf("malformed event.replay result: %s.status=%q is not a valid DeliveryStatus", field, delivery.Status)
	}
	if delivery.Attempt < 1 {
		return fmt.Errorf("malformed event.replay result: %s.attempt must be >= 1", field)
	}
	if delivery.RetryCount < 0 {
		return fmt.Errorf("malformed event.replay result: %s.retry_count must be >= 0", field)
	}
	if err := validateEventDeliveryFailure(field, delivery.Status, delivery.Failure); err != nil {
		return err
	}
	for i, deadLetter := range delivery.DeadLetters {
		if err := validateEventDeadLetter(fmt.Sprintf("%s.dead_letters[%d]", field, i), deadLetter); err != nil {
			return err
		}
	}
	if requireSource && strings.TrimSpace(delivery.SourceDeliveryID) == "" {
		return fmt.Errorf("malformed event.replay result: %s.source_delivery_id is required", field)
	}
	return nil
}

func subscribeEvents(ctx context.Context, wsEndpoint, token string, params map[string]any) (*eventSubscription, error) {
	header := http.Header{"Authorization": []string{"Bearer " + token}}
	conn, resp, err := websocket.DefaultDialer.DialContext(ctx, wsEndpoint, header)
	if err != nil {
		if resp != nil {
			return nil, cliAPIWebSocketHTTPError("runtime event stream", wsEndpoint, resp)
		}
		return nil, &cliAPITransportError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "dial", err: err}
	}
	requestID := "swarm-cli:" + eventObservationMethodSubscribe
	if err := conn.WriteJSON(jsonRPCRequest{
		JSONRPC: "2.0",
		ID:      requestID,
		Method:  eventObservationMethodSubscribe,
		Params:  params,
	}); err != nil {
		conn.Close()
		return nil, &cliAPITransportError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "subscription request", err: err}
	}
	var envelope jsonRPCResponse
	if err := cliAPIReadWebSocketJSON(conn, eventObservationMethodSubscribe, "runtime event stream", wsEndpoint, "subscription response", &envelope); err != nil {
		conn.Close()
		return nil, err
	}
	if envelope.JSONRPC != "2.0" {
		conn.Close()
		return nil, &cliAPIProtocolError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "subscription response", err: fmt.Errorf("jsonrpc=%q", envelope.JSONRPC)}
	}
	if id, ok := envelope.ID.(string); !ok || id != requestID {
		conn.Close()
		return nil, &cliAPIProtocolError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "subscription response", err: fmt.Errorf("id=%s, want %q", formatJSONRPCID(envelope.ID), requestID)}
	}
	if envelope.Error != nil {
		conn.Close()
		return nil, envelope.Error
	}
	var result eventSubscriptionResult
	if err := json.Unmarshal(envelope.Result, &result); err != nil {
		conn.Close()
		return nil, &cliAPIProtocolError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "subscription result", err: err}
	}
	if strings.TrimSpace(result.SubscriptionID) == "" {
		conn.Close()
		return nil, &cliAPIProtocolError{surface: "runtime event stream", endpoint: wsEndpoint, operation: "subscription result", err: fmt.Errorf("subscription_id is required")}
	}
	sub := &eventSubscription{
		conn:           conn,
		endpoint:       wsEndpoint,
		subscriptionID: result.SubscriptionID,
		events:         make(chan eventFull, 16),
		errs:           make(chan error, 1),
	}
	go sub.readLoop()
	return sub, nil
}

func (s *eventSubscription) readLoop() {
	defer close(s.events)
	for {
		var notification eventSubscriptionNotification
		if err := cliAPIReadWebSocketJSON(s.conn, eventObservationMethodSubscribe, "runtime event stream", s.endpoint, "notification read", &notification); err != nil {
			if cliAPIIsNormalWebSocketClose(err) {
				return
			}
			s.reportError(err)
			return
		}
		if notification.JSONRPC != "2.0" || notification.Method != "rpc.subscription" {
			s.reportError(&cliAPIProtocolError{surface: "runtime event stream", endpoint: s.endpoint, operation: "notification", err: fmt.Errorf("malformed event.subscribe notification")})
			return
		}
		if notification.Params.Subscription != s.subscriptionID {
			s.reportError(&cliAPIProtocolError{surface: "runtime event stream", endpoint: s.endpoint, operation: "notification", err: fmt.Errorf("subscription mismatch")})
			return
		}
		event := notification.Params.Result
		if err := validateEventFull("event.subscribe notification", event); err != nil {
			s.reportError(&cliAPIProtocolError{surface: "runtime event stream", endpoint: s.endpoint, operation: "notification", err: err})
			return
		}
		select {
		case s.events <- event:
		default:
			s.reportError(fmt.Errorf("event.subscribe notification queue overflow"))
			return
		}
	}
}

func (s *eventSubscription) reportError(err error) {
	select {
	case s.errs <- err:
	default:
	}
}

func (s *eventSubscription) close() {
	if s == nil || s.conn == nil {
		return
	}
	_ = s.conn.Close()
}

func writeEventListResult(out io.Writer, result eventListResult) {
	if out == nil {
		return
	}
	rows := make([][]string, 0, len(result.Events))
	for _, event := range result.Events {
		rows = append(rows, []string{
			event.CreatedAt,
			event.EventName,
			event.ExecutionMode,
			event.EventID,
			eventObservationDash(event.RunID),
			eventObservationDash(event.EntityID),
			fmt.Sprintf("%d", len(event.Deliveries)),
			fmt.Sprintf("%d", len(event.DeadLetters)),
		})
	}
	footers := []string{}
	if strings.TrimSpace(result.NextCursor) != "" {
		footers = append(footers, fmt.Sprintf("next_cursor=%s", result.NextCursor))
	}
	writeCLITable(out, cliTable{
		Columns: []cliTableColumn{
			{Header: "EVENT AT"},
			{Header: "EVENT"},
			{Header: "MODE"},
			{Header: "EVENT ID", KeyColumn: true, IdentifierFamily: cliIdentifierFamilyEvent},
			{Header: "RUN", IdentifierFamily: cliIdentifierFamilyRun},
			{Header: "ENTITY", IdentifierFamily: cliIdentifierFamilyEntity},
			{Header: "DELIVERIES"},
			{Header: "DEAD_LETTERS"},
		},
		Rows:         rows,
		EmptyMessage: "No events match the current filters. Publish one: swarm event publish <event>",
		FooterLines:  footers,
	})
}

func writeEventDetailResult(out io.Writer, event eventFull) {
	if out == nil {
		return
	}
	writeCLITitle(out, fmt.Sprintf("Event %s", event.EventID))
	writeCLIFieldLine(out,
		cliDetailField{Key: "event_name", Value: event.EventName},
		cliDetailField{Key: "execution_mode", Value: event.ExecutionMode},
		cliDetailField{Key: "created_at", Value: event.CreatedAt},
		cliDetailField{Key: "source", Value: event.Source},
		cliDetailField{Key: "producer_type", Value: event.ProducerType},
		cliDetailField{Key: "run_id", Value: eventObservationDash(event.RunID)},
		cliDetailField{Key: "entity_id", Value: eventObservationDash(event.EntityID)},
		cliDetailField{Key: "source_event_id", Value: eventObservationDash(event.SourceEventID)},
		cliDetailField{Key: "operator_reference_event_id", Value: eventObservationDash(event.OperatorReferenceEventID)},
	)
	writeCLIFieldLine(out, cliDetailField{Key: "payload", Value: eventObservationCompactJSON(event.Payload)})
	if len(event.Deliveries) == 0 {
		fmt.Fprintln(out, "deliveries: none")
	} else {
		fmt.Fprintln(out, "deliveries:")
		for _, delivery := range event.Deliveries {
			writeCLIFieldLine(out,
				cliDetailField{Key: "delivery_id", Value: delivery.DeliveryID},
				cliDetailField{Key: "subscriber", Value: delivery.SubscriberType + "/" + delivery.SubscriberID},
				cliDetailField{Key: "target.kind", Value: eventObservationDash(delivery.Target.Kind)},
				cliDetailField{Key: "target.flow_id", Value: eventObservationDash(delivery.Target.FlowID)},
				cliDetailField{Key: "target.flow_instance", Value: eventObservationDash(delivery.Target.FlowInstance)},
				cliDetailField{Key: "target.entity_id", Value: eventObservationDash(delivery.Target.EntityID)},
				cliDetailField{Key: "status", Value: formatCLIHumanCode(cliHumanCodeDeliveryStatus, delivery.Status)},
				cliDetailField{Key: "session_id", Value: eventObservationDash(delivery.SessionID)},
				cliDetailField{Key: "created_at", Value: eventObservationDash(delivery.CreatedAt)},
				cliDetailField{Key: "started_at", Value: eventObservationDash(delivery.StartedAt)},
				cliDetailField{Key: "finished_at", Value: eventObservationDash(delivery.FinishedAt)},
				cliDetailField{Key: "reason_code", Value: eventObservationDash(delivery.ReasonCode)},
				cliDetailField{Key: "failure", Value: eventObservationFailureSummary(delivery.Failure)},
				cliDetailField{Key: "retry_count", Value: fmt.Sprintf("%d", *delivery.RetryCount)},
				cliDetailField{Key: "retry_scheduled", Value: fmt.Sprintf("%t", *delivery.RetryScheduled)},
				cliDetailField{Key: "terminal", Value: fmt.Sprintf("%t", *delivery.Terminal)},
				cliDetailField{Key: "dead_letters", Value: fmt.Sprintf("%d", len(delivery.DeadLetters))},
			)
			for _, deadLetter := range delivery.DeadLetters {
				writeEventDeadLetterLine(out, "    delivery_dead_letter", deadLetter)
			}
		}
	}
	if event.NoDelivery != nil {
		writeCLIFieldLine(out, cliDetailField{Key: "no_delivery.reason", Value: event.NoDelivery.Reason})
		writeEventConnectPlans(out, "no_delivery.plans", event.NoDelivery.Plans)
	} else {
		writeEventConnectPlans(out, "connect_plans", event.ConnectPlans)
	}
	if len(event.DeadLetters) == 0 {
		fmt.Fprintln(out, "dead_letters: none")
	} else {
		fmt.Fprintln(out, "dead_letters:")
		for _, deadLetter := range event.DeadLetters {
			writeEventDeadLetterLine(out, "  dead_letter", deadLetter)
		}
	}
}

func writeEventConnectPlans(out io.Writer, prefix string, plans []eventConnectPlanEvaluation) {
	for index, plan := range plans {
		key := fmt.Sprintf("%s[%d]", prefix, index)
		writeCLIFieldLine(out,
			cliDetailField{Key: key + ".plan_sha256", Value: plan.PlanSHA256},
			cliDetailField{Key: key + ".resolution", Value: plan.Resolution},
			cliDetailField{Key: key + ".targets", Value: fmt.Sprintf("%d", len(plan.Targets))},
			cliDetailField{Key: key + ".candidates", Value: fmt.Sprintf("%d", len(plan.Candidates))},
		)
	}
}

func writeEventDeadLetterLine(out io.Writer, prefix string, deadLetter eventDeadLetter) {
	label := strings.TrimSpace(prefix)
	if label == "" {
		label = "dead_letter"
	}
	writeCLIFieldLine(out,
		cliDetailField{Key: label + ".dead_letter_id", Value: deadLetter.DeadLetterID},
		cliDetailField{Key: label + ".failure", Value: eventObservationFailureSummary(&deadLetter.Failure)},
		cliDetailField{Key: label + ".retry_count", Value: fmt.Sprintf("%d", *deadLetter.RetryCount)},
		cliDetailField{Key: label + ".chain_depth", Value: fmt.Sprintf("%d", *deadLetter.ChainDepth)},
		cliDetailField{Key: label + ".created_at", Value: deadLetter.CreatedAt},
		cliDetailField{Key: label + ".handler_node", Value: eventObservationDash(deadLetter.HandlerNode)},
	)
}

func writeEventFollowEvent(out io.Writer, event eventFull) {
	if out == nil {
		return
	}
	fields := []string{
		"event_id=" + event.EventID,
		"event_name=" + event.EventName,
		"execution_mode=" + event.ExecutionMode,
		"at=" + event.CreatedAt,
		"source=" + event.Source,
	}
	if event.RunID != "" {
		fields = append(fields, "run_id="+event.RunID)
	}
	if event.EntityID != "" {
		fields = append(fields, "entity_id="+event.EntityID)
	}
	if event.SourceEventID != "" {
		fields = append(fields, "source_event_id="+event.SourceEventID)
	}
	fields = append(fields,
		fmt.Sprintf("deliveries=%d", len(event.Deliveries)),
		fmt.Sprintf("dead_letters=%d", len(event.DeadLetters)),
	)
	fmt.Fprintf(out, "event %s\n", strings.Join(fields, " "))
}

func writeEventReplayResult(out io.Writer, result eventReplayResult) {
	if out == nil {
		return
	}
	fmt.Fprintf(out, "event replay ok: event_id=%s replay_event_id=%s audit_event_id=%s subscribers_replayed=%s original_deliveries=%d new_deliveries=%d\n",
		result.EventID,
		result.ReplayEventID,
		result.AuditEventID,
		strings.Join(result.SubscribersReplayed, ","),
		len(result.OriginalDeliveries),
		len(result.NewDeliveries),
	)
	for _, delivery := range result.OriginalDeliveries {
		fmt.Fprintf(out, "original_delivery delivery_id=%s subscriber_id=%s status=%s session_id=%s attempt=%d retry_count=%d retry_scheduled=%t terminal=%t reason_code=%s failure=%s dead_letters=%d\n",
			delivery.DeliveryID,
			delivery.SubscriberID,
			formatCLIHumanCode(cliHumanCodeDeliveryStatus, delivery.Status),
			eventObservationDash(delivery.SessionID),
			delivery.Attempt,
			delivery.RetryCount,
			delivery.RetryScheduled,
			delivery.Terminal,
			eventObservationDash(delivery.ReasonCode),
			eventObservationFailureSummary(delivery.Failure),
			len(delivery.DeadLetters),
		)
	}
	for _, delivery := range result.NewDeliveries {
		fmt.Fprintf(out, "new_delivery delivery_id=%s subscriber_id=%s status=%s session_id=%s attempt=%d retry_count=%d retry_scheduled=%t terminal=%t reason_code=%s failure=%s dead_letters=%d source_delivery_id=%s\n",
			delivery.DeliveryID,
			delivery.SubscriberID,
			formatCLIHumanCode(cliHumanCodeDeliveryStatus, delivery.Status),
			eventObservationDash(delivery.SessionID),
			delivery.Attempt,
			delivery.RetryCount,
			delivery.RetryScheduled,
			delivery.Terminal,
			eventObservationDash(delivery.ReasonCode),
			eventObservationFailureSummary(delivery.Failure),
			len(delivery.DeadLetters),
			delivery.SourceDeliveryID,
		)
	}
}

func eventObservationFailureSummary(failure *runtimefailures.Envelope) string {
	if failure == nil {
		return "-"
	}
	return string(failure.Class) + "/" + failure.Detail.Code
}

func eventObservationCompactJSON(value map[string]any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return "{}"
	}
	return string(raw)
}

func eventObservationDash(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "-"
	}
	return value
}

func eventObservationErrorExitCode(err error) int {
	return cliAPIErrorExitCode(err, cliAPIErrorClassifier{
		runtimeExit:   eventObservationExitRuntime,
		authExit:      eventObservationExitAuth,
		notFoundExit:  eventObservationExitNotFound,
		notFoundCodes: []string{"EVENT_NOT_FOUND"},
	})
}

func eventReplayErrorExitCode(err error) int {
	return cliAPIErrorExitCode(err, cliAPIErrorClassifier{
		runtimeExit:   eventReplayExitRuntime,
		authExit:      eventReplayExitAuth,
		notFoundExit:  eventReplayExitNotFound,
		conflictExit:  eventReplayExitConflict,
		notFoundCodes: []string{"EVENT_NOT_FOUND"},
		conflictCodes: []string{
			"EVENT_REPLAY_NO_DELIVERY_HISTORY",
			"EVENT_REPLAY_SUBSCRIBER_NOT_ORIGINAL",
			"EVENT_REPLAY_SUBSCRIBER_UNAVAILABLE",
			"EVENT_REPLAY_NOT_ELIGIBLE",
			"PAYLOAD_VALIDATION_FAILED",
			"IDEMPOTENCY_CONFLICT",
		},
	})
}
