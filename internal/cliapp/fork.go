package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptrace"
	"strings"
	"sync/atomic"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/durabledata"
	"github.com/division-sh/swarm/internal/runtime/runfork"
	"github.com/google/uuid"
	"github.com/spf13/cobra"
)

const (
	runForkMethod       = "run.fork"
	runForkCommandShape = "swarm run fork <source-run-id> [--source <directory>] [--at-start | --publication <publication-id>] [--pin <name@vN|ResourceVersionID>] [--idempotency-key <key>]"
)

type forkCommandOptions struct {
	apiOptions rootCommandOptions
	output     cliOutputOptions

	source         string
	atEvent        string
	publication    string
	atStart        bool
	idempotencyKey string
	pins           []string

	sourceSet         bool
	atEventSet        bool
	publicationSet    bool
	atStartSet        bool
	idempotencyKeySet bool
}

type runForkResult struct {
	MemoryNotice          string            `json:"memory_notice,omitempty"`
	InheritedMemoryNotice string            `json:"inherited_memory_notice,omitempty"`
	SourceLabel           string            `json:"source_label"`
	Owner                 string            `json:"owner"`
	SourceRunID           string            `json:"source_run_id"`
	SourceRunStatus       string            `json:"source_run_status"`
	SourceFrozen          *bool             `json:"source_frozen"`
	ForkRunID             string            `json:"fork_run_id"`
	ForkPointKind         string            `json:"fork_point_kind"`
	ForkRevision          int64             `json:"fork_revision"`
	ForkEventID           string            `json:"fork_event_id,omitempty"`
	ForkRunStatus         string            `json:"fork_run_status"`
	BundleHash            string            `json:"bundle_hash"`
	DataPins              []durabledata.Pin `json:"data_pins"`
}

func newForkCommand(opts rootCommandOptions) *cobra.Command {
	forkOpts := forkCommandOptions{apiOptions: opts}
	cmd := &cobra.Command{
		Use:     "fork <source-run-id>",
		Short:   "Branch a run to replay it with changed contracts or policy.",
		Example: "  swarm run fork <source-run-id> --at-start\n  swarm run fork <source-run-id> --at-event <event-id>",
		Long:    runForkCommandShape + "\n\nBranch a run to replay it with changed contracts or policy. --at-start selects the original committed start, before creating ingress. --at-start and --at-event are mutually exclusive; omitting both preserves the current latest-point selection.",
		Args:    argcount.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			forkOpts.sourceSet = cmd.Flags().Changed("source")
			forkOpts.atEventSet = cmd.Flags().Changed("at-event")
			forkOpts.publicationSet = cmd.Flags().Changed("publication")
			forkOpts.atStartSet = cmd.Flags().Changed("at-start")
			forkOpts.idempotencyKeySet = cmd.Flags().Changed("idempotency-key")
			if err := forkOpts.output.validate(); err != nil {
				return returnCLIValidationError(cmd.ErrOrStderr(), err)
			}
			return runForkCommand(cmd.Context(), cmd.OutOrStdout(), cmd.ErrOrStderr(), forkOpts, args[0])
		},
	}
	argcount.SetDiscoveryHint(cmd, "List run ids with `swarm run list`.")
	cmd.Flags().StringVar(&forkOpts.source, "source", "", "Select a target source directory already served into the selected store; defaults to the source run")
	cmd.Flags().StringVar(&forkOpts.atEvent, "at-event", "", "Fork at this source event id")
	cmd.Flags().StringVar(&forkOpts.publication, "publication", "", "Re-apply this source rows or event publication's inputs")
	cmd.Flags().BoolVar(&forkOpts.atStart, "at-start", false, "Fork at the original committed run start, before creating ingress; mutually exclusive with --at-event")
	cmd.Flags().StringArrayVar(&forkOpts.pins, "pin", nil, "Exact data version override: name@vN or name@ResourceVersionID (repeatable)")
	cmd.Flags().StringVar(&forkOpts.idempotencyKey, "idempotency-key", "", "Optional idempotency key for retry-safe fork creation")
	_ = cmd.Flags().MarkHidden("idempotency-key")
	bindCLIOutputFlags(cmd, &forkOpts.output)
	bindCLIAPIConnectionFlagsWithClass(cmd, &forkOpts.apiOptions, cliAPICommandClassMutating, "swarm run fork")
	return cmd
}

func runForkCommand(ctx context.Context, out, errOut io.Writer, opts forkCommandOptions, rawSourceRunID string) (finalErr error) {
	requestingFork := false
	defer func() { writeForkBeforeSendRefusal(errOut, finalErr, requestingFork) }()
	params, err := opts.params(rawSourceRunID)
	if err != nil {
		return returnCLIValidationError(errOut, err)
	}
	client, err := newCLIAPIClient(opts.apiOptions)
	if err != nil {
		return returnCLIAPIError(errOut, err, runForkAPIErrorClassifier())
	}
	if len(opts.pins) > 0 {
		bundleHash, _ := params["bundle_hash"].(string)
		if bundleHash == "" {
			sourceRunID, _ := params["source_run_id"].(string)
			run, err := runCommandGet(ctx, client, sourceRunID)
			if err != nil {
				return returnCLIAPIError(errOut, err, runForkAPIErrorClassifier())
			}
			if !cliBundleHashPattern.MatchString(run.BundleHash) {
				return returnCLIValidationError(errOut, fmt.Errorf("source run has no exact source identity"))
			}
			bundleHash = run.BundleHash
		}
		declarations, err := listDataDeclarations(ctx, client, bundleHash)
		if err != nil {
			return returnCLIAPIError(errOut, err, dataAPIErrorClassifier())
		}
		overrides := make([]any, 0, len(opts.pins))
		seen := make(map[string]struct{}, len(opts.pins))
		for _, raw := range opts.pins {
			name, versionSelector, err := splitDataVersionSelector(raw, false)
			if err != nil {
				return returnCLIValidationError(errOut, fmt.Errorf("--pin: %w", err))
			}
			declaration, err := resolveDataDeclarationFromList(bundleHash, name, declarations)
			if err != nil {
				return returnCLIValidationError(errOut, err)
			}
			if _, duplicate := seen[declaration.Declaration.Key()]; duplicate {
				return returnCLIValidationError(errOut, fmt.Errorf("--pin repeats data declaration %s", dataDeclarationLabel(declaration)))
			}
			version, err := resolveDataVersion(ctx, client, declaration.Declaration, versionSelector, false)
			if err != nil {
				return returnCLIAPIError(errOut, err, dataAPIErrorClassifier())
			}
			seen[declaration.Declaration.Key()] = struct{}{}
			overrides = append(overrides, map[string]any{"declaration": declaration.Declaration, "version_id": version.VersionID})
		}
		params["bundle_hash"] = bundleHash
		params["data_pin_overrides"] = overrides
	}
	var result runForkResult
	requestingFork = true
	if err := sendRunFork(ctx, client, params, &result, errOut); err != nil {
		return err
	}
	if err := validateRunForkResult(result); err != nil {
		return returnCLIAPIError(errOut, err, runForkAPIErrorClassifier())
	}
	return renderCLIOutput(out, errOut, opts.output, result, func(w io.Writer) {
		writeRunForkHuman(w, result, opts)
	}, func() ([]string, error) {
		return []string{result.ForkRunID}, nil
	})
}

func writeForkBeforeSendRefusal(out io.Writer, err error, requestingFork bool) {
	if err != nil && !requestingFork && out != nil {
		fmt.Fprintln(out, "No run was paused by this command.")
	}
}

func sendRunFork(ctx context.Context, client *cliAPIClient, params map[string]any, result *runForkResult, errOut io.Writer) error {
	var sent atomic.Bool
	requestCtx := httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{WroteHeaders: func() { sent.Store(true) }})
	if err := client.call(requestCtx, runForkMethod, params, result); err != nil {
		var transport *cliAPITransportError
		if sent.Load() && errors.As(err, &transport) {
			if errOut != nil {
				fmt.Fprintln(errOut, forkNoAnswer)
			}
			return commandExitError{code: cliAPIErrorExitCode(err, runForkAPIErrorClassifier())}
		}
		if writeForkRefusal(errOut, err) {
			return commandExitError{code: cliAPIErrorExitCode(err, runForkAPIErrorClassifier())}
		}
		return returnCLIAPIError(errOut, err, runForkAPIErrorClassifier())
	}
	return nil
}

const forkNoAnswer = "The command ended before Swarm answered. It isn't known whether the fork was made, and the run that receives your messages may be paused. `swarm run list` shows your runs and which of them are paused. A fork can still appear for a moment after this, so look again before you try once more."

func writeForkRefusal(out io.Writer, err error) bool {
	var rpc *jsonRPCError
	var data map[string]json.RawMessage
	var details map[string]json.RawMessage
	var remediation string
	if out == nil || !errors.As(err, &rpc) || json.Unmarshal(rpc.Data, &data) != nil ||
		json.Unmarshal(data["details"], &details) != nil || json.Unmarshal(details["remediation"], &remediation) != nil || remediation == "" {
		return false
	}
	// A retained diagnostic precedes the single state line. Restore its
	// ordinary CLI formatting, without repeating metadata for grouped reasons.
	if last := strings.LastIndex(remediation, "\n"); last >= 0 {
		reasons, state := remediation[:last], remediation[last+1:]
		if reasons == rpc.Message || strings.HasSuffix(reasons, "\n"+rpc.Message) {
			delete(details, "remediation")
			delete(details, "reasons")
			data["details"], _ = json.Marshal(details)
			original := *rpc
			original.Data, _ = json.Marshal(data)
			if prefix := strings.TrimSuffix(strings.TrimSuffix(reasons, rpc.Message), "\n"); prefix != "" {
				fmt.Fprintln(out, prefix)
			}
			writeCLIAPIError(out, &original)
			remediation = state
		}
	}
	fmt.Fprintln(out, remediation)
	return true
}

func (opts forkCommandOptions) params(rawSourceRunID string) (map[string]any, error) {
	sourceRunID, err := validateRunForkUUIDValue("source run id", rawSourceRunID)
	if err != nil {
		return nil, err
	}
	params := map[string]any{"source_run_id": sourceRunID}
	if opts.publication != "" || opts.publicationSet {
		if opts.atStart || opts.atStartSet || opts.atEvent != "" || opts.atEventSet {
			return nil, fmt.Errorf("--publication, --at-start and --at-event are mutually exclusive")
		}
		publication, err := validateRunForkUUIDValue("--publication id", opts.publication)
		if err != nil {
			return nil, err
		}
		params["publication_id"] = publication
	}
	if (opts.atStartSet || opts.atStart) && (opts.atEventSet || opts.atEvent != "") {
		return nil, fmt.Errorf("--at-start and --at-event are mutually exclusive")
	}
	if opts.atStart {
		params["at_start"] = true
	}

	if opts.sourceSet {
		sourceHash, err := admitCLIIdentitySource(opts.apiOptions.invocationRoot, opts.source)
		if err != nil {
			return nil, err
		}
		params["bundle_hash"] = sourceHash
	}

	forkEventID, err := optionalNonEmptyFlag("--at-event", opts.atEvent, opts.atEventSet)
	if err != nil {
		return nil, err
	}
	if forkEventID != "" {
		parsed, err := validateRunForkUUIDValue("--at-event", forkEventID)
		if err != nil {
			return nil, err
		}
		params["fork_event_id"] = parsed
	}

	idempotencyKey, err := optionalNonEmptyFlag("--idempotency-key", opts.idempotencyKey, opts.idempotencyKeySet)
	if err != nil {
		return nil, err
	}
	if idempotencyKey != "" {
		params["idempotency_key"] = idempotencyKey
	}
	return params, nil
}

func runForkAPIErrorClassifier() cliAPIErrorClassifier {
	return cliAPIErrorClassifier{
		notFoundCodes: []string{
			"RUN_NOT_FOUND",
			"EVENT_NOT_FOUND",
		},
		conflictCodes: []string{
			"IDEMPOTENCY_CONFLICT",
		},
	}
}

func validateRunForkUUIDValue(name, raw string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	parsed, err := uuid.Parse(value)
	if err != nil {
		return "", fmt.Errorf("%s must be a UUID", name)
	}
	return parsed.String(), nil
}

func validateRunForkResult(result runForkResult) error {
	for _, field := range []struct {
		name  string
		value string
	}{
		{name: "owner", value: result.Owner},
		{name: "source_run_id", value: result.SourceRunID},
		{name: "source_run_status", value: result.SourceRunStatus},
		{name: "fork_run_id", value: result.ForkRunID},
		{name: "fork_point_kind", value: result.ForkPointKind},
		{name: "fork_run_status", value: result.ForkRunStatus},
		{name: "bundle_hash", value: result.BundleHash},
	} {
		if strings.TrimSpace(field.value) == "" {
			return fmt.Errorf("malformed run.fork result: %s is required", field.name)
		}
	}
	if result.DataPins == nil {
		return fmt.Errorf("malformed run.fork result: data_pins is required")
	}
	for index, pin := range result.DataPins {
		if pin.RunID != result.ForkRunID || pin.Declaration.Validate() != nil || pin.SchemaDigest.Validate() != nil || pin.VersionID.Validate() != nil {
			return fmt.Errorf("malformed run.fork result: data_pins[%d] is contradictory", index)
		}
	}
	if result.SourceFrozen == nil {
		return fmt.Errorf("malformed run.fork result: source_frozen is required")
	}
	sourceStatus := strings.ToLower(strings.TrimSpace(result.SourceRunStatus))
	switch sourceStatus {
	case "running", "paused", "live", "completed", "failed", "cancelled":
	default:
		return fmt.Errorf("malformed run.fork result: source_run_status %q is invalid", result.SourceRunStatus)
	}
	if *result.SourceFrozen {
		return fmt.Errorf("malformed run.fork result: source_frozen=%t contradicts source_run_status %q", *result.SourceFrozen, result.SourceRunStatus)
	}
	if _, err := validateRunForkUUIDValue("source_run_id", result.SourceRunID); err != nil {
		return fmt.Errorf("malformed run.fork result: %w", err)
	}
	if _, err := validateRunForkUUIDValue("fork_run_id", result.ForkRunID); err != nil {
		return fmt.Errorf("malformed run.fork result: %w", err)
	}
	point := runfork.RunForkPoint{Kind: runfork.RunForkPointKind(result.ForkPointKind), Revision: result.ForkRevision, EventID: result.ForkEventID}
	if err := point.Validate(); err != nil {
		return fmt.Errorf("malformed run.fork result: fork point: %w", err)
	}
	if result.ForkEventID != "" {
		if _, err := validateRunForkUUIDValue("fork_event_id", result.ForkEventID); err != nil {
			return fmt.Errorf("malformed run.fork result: %w", err)
		}
	}
	if _, err := validateBundleHashArg("bundle_hash", result.BundleHash); err != nil {
		return fmt.Errorf("malformed run.fork result: %w", err)
	}
	return nil
}

func writeRunForkHuman(w io.Writer, result runForkResult, opts forkCommandOptions) {
	if w == nil {
		return
	}
	fmt.Fprintln(w, "Fork created")
	fmt.Fprintf(w, "source_run_id=%s fork_run_id=%s fork_point=%s@%d", result.SourceRunID, result.ForkRunID, result.ForkPointKind, result.ForkRevision)
	if result.ForkEventID != "" {
		fmt.Fprintf(w, " fork_event_id=%s", result.ForkEventID)
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "source_status=%s source_frozen=%t\n", formatCLIHumanCode(cliHumanCodeRunStatus, result.SourceRunStatus), *result.SourceFrozen)
	fmt.Fprintf(w, "status=%s source=%s\n", formatCLIHumanCode(cliHumanCodeRunStatus, result.ForkRunStatus), humanSourceIdentity(result.BundleHash, result.SourceLabel))
	fmt.Fprintf(w, "data_pins=%d\n", len(result.DataPins))
	fmt.Fprintf(w, "owner=%s\n", result.Owner)
	if result.InheritedMemoryNotice != "" {
		fmt.Fprintln(w, result.InheritedMemoryNotice)
	}
	point := runfork.RunForkPointKind(result.ForkPointKind)
	if point == runfork.RunForkPointRunStart {
		return
	}
	if result.MemoryNotice != "" {
		fmt.Fprintln(w, result.MemoryNotice)
	}
	earlier := opts.publicationSet || opts.publication != "" || point == runfork.RunForkPointEvent || point == runfork.RunForkPointDeploymentRevision
	const requester = "only if the agent that asked is still in the fork's files"
	notice := ""
	switch {
	case earlier:
		notice = "Tasks for a person and approvals came along only if Swarm could tell that they were open at that point"
		if opts.sourceSet {
			notice += "; tasks also " + requester
		}
	case opts.sourceSet:
		notice = "Tasks for a person came along " + requester
	default:
		return
	}
	fmt.Fprintf(w, "%s. To see all cards of the original: swarm mailbox list --all --run-id %s\n", notice, result.SourceRunID)
}
