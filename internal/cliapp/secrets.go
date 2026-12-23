package cliapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/division-sh/swarm/internal/cli/argcount"
	"github.com/division-sh/swarm/internal/runtime"
	runtimecredentials "github.com/division-sh/swarm/internal/runtime/credentials"
	runtimellm "github.com/division-sh/swarm/internal/runtime/llm"
	"github.com/division-sh/swarm/internal/runtime/semanticview"
	"github.com/spf13/cobra"
	"golang.org/x/term"
)

const credentialInventoryReadbackHint = "Credential presence here is inventory only; static provider/channel requirements use the file tier."

type secretsListOptions struct {
	asJSON  bool
	present bool
	source  string
}

type secretsCheckOptions struct {
	asJSON bool
}

type secretRecord struct {
	Key        string              `json:"key"`
	Source     string              `json:"source"`
	Writable   bool                `json:"writable"`
	Shadowed   bool                `json:"shadowed"`
	Present    bool                `json:"present"`
	UpdatedAt  string              `json:"updated_at"`
	RequiredBy []secretRequirement `json:"required_by"`
}

type secretRequirement struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

type secretsListResult struct {
	Secrets []secretRecord `json:"secrets"`
}

type secretsCheckResult struct {
	OK         bool                               `json:"ok"`
	Missing    []secretRecord                     `json:"missing"`
	NotChecked []runtime.UncheckedStandingAccount `json:"not_checked,omitempty"`
}

func newSecretsCommand(ctx context.Context, root InvocationRoot) *cobra.Command {
	repo := root.Path()
	cmd := &cobra.Command{
		Use:   "secrets",
		Short: "Manage local secrets used by tools and providers.",
		Example: `  swarm secrets set MY_API_KEY
  swarm secrets check    # verify required secrets are present`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(
		newSecretsSetCommand(ctx, repo),
		newSecretsListCommand(ctx, repo),
		newSecretsCheckCommand(ctx, repo),
		newSecretsRemoveCommand(ctx, repo),
	)
	return cmd
}

func newSecretsSetCommand(ctx context.Context, repo string) *cobra.Command {
	var stdin bool
	cmd := &cobra.Command{
		Use:   "set <key>",
		Short: "Store a secret in the local file tier.",
		Args: func(cmd *cobra.Command, args []string) error {
			if len(args) == 1 {
				return nil
			}
			if len(args) > 1 {
				return fmt.Errorf("secret values must be provided through hidden prompt or stdin, not argv")
			}
			return argcount.NewDiagnostic(cmd, args, argcount.Rule{Exact: 1})
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			value, err := readSecretValue(cmd.InOrStdin(), cmd.ErrOrStderr(), stdin)
			if err != nil {
				return returnCLIValidationError(cmd.ErrOrStderr(), err)
			}
			store, err := BuildCredentialStore()
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure credential store: %w", err))
			}
			key := strings.TrimSpace(args[0])
			if err := store.Set(ctx, key, value); err != nil {
				return returnSecretsStoreError(cmd.ErrOrStderr(), err)
			}
			desc, err := runtimecredentials.Describe(ctx, store, nil, key)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			record := secretRecordFromDescriptor(desc)
			fmt.Fprintf(cmd.OutOrStdout(), "secret set: key=%s source=%s writable=%s shadowed=%s present=%s\n",
				record.Key, dash(record.Source), yesNo(record.Writable), yesNo(record.Shadowed), yesNo(record.Present))
			fmt.Fprintln(cmd.OutOrStdout(), credentialInventoryReadbackHint)
			return nil
		},
	}
	cmd.Flags().BoolVar(&stdin, "stdin", false, "Read the secret value from stdin")
	return cmd
}

func newSecretsListCommand(ctx context.Context, repo string) *cobra.Command {
	opts := secretsListOptions{}
	cmd := &cobra.Command{
		Use:   "list",
		Short: "List local secret metadata without values.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.source = strings.TrimSpace(opts.source)
			if opts.source != "" && opts.source != runtimecredentials.SourceEnv && opts.source != runtimecredentials.SourceFile {
				return returnCLIValidationError(cmd.ErrOrStderr(), fmt.Errorf("--source must be env or file"))
			}
			store, err := BuildCredentialStore()
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure credential store: %w", err))
			}
			configPath, _ := rootConfigFlag(cmd)
			providerRequirements, err := loadSecretsProviderRequirements(RuntimeConfigLoadOptions{RepoRoot: repo, ExplicitPath: configPath})
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			providerStore, err := providerCredentialStoreForRequirements(providerRequirements)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure provider credential store: %w", err))
			}
			descriptors, err := listSecretsDescriptors(ctx, store, providerStore, nil, providerRequirements)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			records := filterSecretRecords(secretRecordsFromDescriptors(descriptors), opts)
			result := secretsListResult{Secrets: records}
			if opts.asJSON {
				return encodeSecretsJSON(cmd.OutOrStdout(), result)
			}
			writeSecretsTable(cmd.OutOrStdout(), records)
			return nil
		},
	}
	cmd.Flags().BoolVar(&opts.asJSON, "json", false, "Render successful output as one JSON document")
	cmd.Flags().BoolVar(&opts.present, "present", false, "Show present secrets")
	cmd.Flags().StringVar(&opts.source, "source", "", "Filter present secrets by effective source: env or file")
	return cmd
}

func newSecretsCheckCommand(ctx context.Context, repo string) *cobra.Command {
	opts := secretsCheckOptions{}
	cmd := &cobra.Command{
		Use:   "check",
		Short: "Validate required Swarm secrets are configured.",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			store, err := BuildCredentialStore()
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure credential store: %w", err))
			}
			configPath, _ := rootConfigFlag(cmd)
			providerRequirements, unchecked, err := loadSecretsCheckRequirements(ctx, repo, configPath)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			providerStore, err := providerCredentialStoreForRequirements(providerRequirements)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure provider credential store: %w", err))
			}
			descriptors, err := listSecretsDescriptors(ctx, store, providerStore, nil, providerRequirements)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			missing := missingSecretDescriptors(descriptors)
			records := secretRecordsFromDescriptors(missing)
			result := secretsCheckResult{OK: len(records) == 0, Missing: records, NotChecked: unchecked}
			if opts.asJSON {
				if err := encodeSecretsJSON(cmd.OutOrStdout(), result); err != nil {
					return err
				}
			} else {
				writeSecretsCheck(cmd.OutOrStdout(), result)
			}
			if !result.OK {
				return commandExitError{code: CLIExitRuntime}
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&opts.asJSON, "json", false, "Render successful output as one JSON document")
	return cmd
}

func writeSecretsCheck(out io.Writer, result secretsCheckResult) {
	if !result.OK {
		fmt.Fprintln(out, "missing required secrets:")
		writeSecretsTable(out, result.Missing)
	}
	for _, account := range result.NotChecked {
		fmt.Fprintf(out, "not checked: %s account at %s; its credentials belong to the connection, and swarm serve checks them at start\n", account.Provider, account.Folder)
	}
	if result.OK {
		if len(result.NotChecked) == 0 {
			fmt.Fprintln(out, "all configured secret requirements present")
		} else {
			fmt.Fprintln(out, "all checked secrets are present")
		}
	}
}

func newSecretsRemoveCommand(ctx context.Context, repo string) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "rm <key>",
		Aliases: []string{"remove"},
		Short:   "Remove a secret from the local file tier.",
		Args:    argcount.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			store, err := BuildCredentialStore()
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), fmt.Errorf("configure credential store: %w", err))
			}
			key := strings.TrimSpace(args[0])
			if err := store.Delete(ctx, key); err != nil {
				return returnSecretsStoreError(cmd.ErrOrStderr(), err)
			}
			desc, err := runtimecredentials.Describe(ctx, store, nil, key)
			if err != nil {
				return returnSecretsRuntimeError(cmd.ErrOrStderr(), err)
			}
			record := secretRecordFromDescriptor(desc)
			fmt.Fprintf(cmd.OutOrStdout(), "secret removed from file tier: key=%s source=%s writable=%s shadowed=%s present=%s\n",
				record.Key, dash(record.Source), yesNo(record.Writable), yesNo(record.Shadowed), yesNo(record.Present))
			fmt.Fprintln(cmd.OutOrStdout(), credentialInventoryReadbackHint)
			return nil
		},
	}
	argcount.SetDiscoveryHint(cmd, "List secret keys with `swarm secrets list`.")
	return cmd
}

func readSecretValue(in io.Reader, errOut io.Writer, forceStdin bool) (string, error) {
	if in == nil {
		in = bytes.NewReader(nil)
	}
	if !forceStdin {
		if file, ok := in.(interface {
			Fd() uintptr
		}); ok && term.IsTerminal(int(file.Fd())) {
			return readSecretValueFromTerminal(int(file.Fd()), errOut)
		}
	}
	raw, err := io.ReadAll(in)
	if err != nil {
		return "", fmt.Errorf("read secret from stdin: %w", err)
	}
	value := trimSecretInputTerminator(string(raw))
	if value == "" {
		return "", fmt.Errorf("secret value is required")
	}
	return value, nil
}

func readSecretValueFromTerminal(fd int, errOut io.Writer) (string, error) {
	if errOut != nil {
		fmt.Fprint(errOut, "Secret value: ")
	}
	first, err := term.ReadPassword(fd)
	if errOut != nil {
		fmt.Fprintln(errOut)
	}
	if err != nil {
		return "", fmt.Errorf("read secret: %w", err)
	}
	if errOut != nil {
		fmt.Fprint(errOut, "Confirm secret value: ")
	}
	second, err := term.ReadPassword(fd)
	if errOut != nil {
		fmt.Fprintln(errOut)
	}
	if err != nil {
		return "", fmt.Errorf("confirm secret: %w", err)
	}
	if !bytes.Equal(first, second) {
		return "", fmt.Errorf("secret values did not match")
	}
	value := string(first)
	if value == "" {
		return "", fmt.Errorf("secret value is required")
	}
	return value, nil
}

func trimSecretInputTerminator(value string) string {
	value = strings.TrimSuffix(value, "\n")
	value = strings.TrimSuffix(value, "\r")
	return value
}

func loadSecretsProviderRequirements(opts RuntimeConfigLoadOptions) (map[string][]runtimecredentials.Requirement, error) {
	configResult, err := LoadRuntimeConfigWithOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("load runtime config for provider secret requirements: %w", err)
	}
	return secretsProviderRequirements(configResult)
}

func secretsProviderRequirements(configResult RuntimeConfigLoadResult) (map[string][]runtimecredentials.Requirement, error) {
	requirements := map[string][]runtimecredentials.Requirement{}
	profile, err := configResult.Config.LLMBackendProfile()
	if err != nil {
		return nil, fmt.Errorf("resolve provider secret requirement: %w", err)
	}
	key := runtimellm.ProviderCredentialKey(profile)
	if !profile.Credential.Required || key == "" {
		return requirements, nil
	}
	requirements[key] = []runtimecredentials.Requirement{{Kind: "provider", Name: strings.TrimSpace(profile.ID)}}
	return requirements, nil
}

func providerCredentialStoreForRequirements(requirements map[string][]runtimecredentials.Requirement) (runtimecredentials.Store, error) {
	if len(requirements) == 0 {
		return nil, nil
	}
	return BuildProviderCredentialStore()
}

func listSecretsDescriptors(ctx context.Context, store, providerStore runtimecredentials.Store, source semanticview.Source, providerRequirements map[string][]runtimecredentials.Requirement) ([]runtimecredentials.Descriptor, error) {
	descriptors, err := runtimecredentials.ListDescriptors(ctx, store, source)
	if err != nil {
		return nil, err
	}
	return mergeProviderSecretDescriptors(ctx, descriptors, providerStore, providerRequirements)
}

func mergeProviderSecretDescriptors(ctx context.Context, descriptors []runtimecredentials.Descriptor, providerStore runtimecredentials.Store, providerRequirements map[string][]runtimecredentials.Requirement) ([]runtimecredentials.Descriptor, error) {
	if len(providerRequirements) == 0 {
		return descriptors, nil
	}
	byKey := make(map[string]runtimecredentials.Descriptor, len(descriptors)+len(providerRequirements))
	out := make([]runtimecredentials.Descriptor, 0, len(descriptors)+len(providerRequirements))
	for _, desc := range descriptors {
		byKey[strings.TrimSpace(desc.Key)] = desc
	}
	for key, requiredBy := range providerRequirements {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		desc, err := runtimecredentials.Describe(ctx, providerStore, nil, key)
		if err != nil {
			return nil, err
		}
		if existing, ok := byKey[key]; ok {
			if existing.Present == desc.Present && existing.Source == desc.Source && existing.SourceFact() == desc.SourceFact() {
				desc.RequiredBy = mergeCredentialRequirements(existing.RequiredBy, requiredBy)
			} else {
				out = append(out, existing)
				desc.RequiredBy = mergeCredentialRequirements(nil, requiredBy)
			}
		} else {
			desc.RequiredBy = mergeCredentialRequirements(nil, requiredBy)
		}
		byKey[key] = desc
	}
	for _, desc := range byKey {
		if strings.TrimSpace(desc.Key) == "" {
			continue
		}
		out = append(out, desc)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Key == out[j].Key {
			return out[i].Source < out[j].Source
		}
		return out[i].Key < out[j].Key
	})
	return out, nil
}

func mergeCredentialRequirements(left, right []runtimecredentials.Requirement) []runtimecredentials.Requirement {
	items := append(append([]runtimecredentials.Requirement{}, left...), right...)
	out := make([]runtimecredentials.Requirement, 0, len(items))
	seen := map[string]struct{}{}
	for _, item := range items {
		item.Kind = strings.TrimSpace(item.Kind)
		item.Name = strings.TrimSpace(item.Name)
		if item.Kind == "" || item.Name == "" {
			continue
		}
		key := item.Kind + "\x00" + item.Name
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, item)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind == out[j].Kind {
			return out[i].Name < out[j].Name
		}
		return out[i].Kind < out[j].Kind
	})
	return out
}

func missingSecretDescriptors(descriptors []runtimecredentials.Descriptor) []runtimecredentials.Descriptor {
	out := make([]runtimecredentials.Descriptor, 0)
	for _, desc := range descriptors {
		if desc.Present || len(desc.RequiredBy) == 0 {
			continue
		}
		out = append(out, desc)
	}
	return out
}

func secretRecordsFromDescriptors(descriptors []runtimecredentials.Descriptor) []secretRecord {
	records := make([]secretRecord, 0, len(descriptors))
	for _, desc := range descriptors {
		records = append(records, secretRecordFromDescriptor(desc))
	}
	sort.SliceStable(records, func(i, j int) bool {
		if records[i].Key == records[j].Key {
			return records[i].Source < records[j].Source
		}
		return records[i].Key < records[j].Key
	})
	return records
}

func secretRecordFromDescriptor(desc runtimecredentials.Descriptor) secretRecord {
	record := secretRecord{
		Key:        desc.Key,
		Source:     desc.Source,
		Writable:   desc.Writable,
		Shadowed:   desc.Shadowed,
		Present:    desc.Present,
		RequiredBy: []secretRequirement{},
	}
	if desc.UpdatedAt != nil && !desc.UpdatedAt.IsZero() {
		record.UpdatedAt = desc.UpdatedAt.UTC().Format(time.RFC3339)
	}
	for _, ref := range desc.RequiredBy {
		record.RequiredBy = append(record.RequiredBy, secretRequirement{Kind: ref.Kind, Name: ref.Name})
	}
	return record
}

func filterSecretRecords(records []secretRecord, opts secretsListOptions) []secretRecord {
	out := make([]secretRecord, 0, len(records))
	for _, record := range records {
		if opts.present && !record.Present {
			continue
		}
		if opts.source != "" && record.Source != opts.source {
			continue
		}
		out = append(out, record)
	}
	return out
}

func writeSecretsTable(out io.Writer, records []secretRecord) {
	if out == nil {
		return
	}
	rows := make([][]string, 0, len(records))
	for _, record := range records {
		rows = append(rows, []string{
			record.Key,
			dash(record.Source),
			yesNo(record.Writable),
			yesNo(record.Shadowed),
			yesNo(record.Present),
			dash(record.UpdatedAt),
			dash(formatSecretRequirements(record.RequiredBy)),
		})
	}
	writeCLITable(out, cliTable{
		Columns: []cliTableColumn{
			{Header: "KEY", KeyColumn: true},
			{Header: "SOURCE"},
			{Header: "WRITABLE"},
			{Header: "SHADOWED"},
			{Header: "PRESENT"},
			{Header: "UPDATED_AT"},
			{Header: "REQUIRED_BY"},
		},
		Rows:         rows,
		EmptyMessage: "No secrets match the current filters. Add one: swarm secrets set <key>",
	})
	fmt.Fprintln(out, credentialInventoryReadbackHint)
}

func formatSecretRequirements(items []secretRequirement) string {
	if len(items) == 0 {
		return ""
	}
	parts := make([]string, 0, len(items))
	for _, item := range items {
		item.Kind = strings.TrimSpace(item.Kind)
		item.Name = strings.TrimSpace(item.Name)
		if item.Kind == "" || item.Name == "" {
			continue
		}
		parts = append(parts, item.Kind+":"+item.Name)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func encodeSecretsJSON(out io.Writer, value any) error {
	if out == nil {
		return nil
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func yesNo(value bool) string {
	if value {
		return "yes"
	}
	return "no"
}

func dash(value string) string {
	if strings.TrimSpace(value) == "" {
		return "-"
	}
	return value
}

func returnSecretsRuntimeError(errOut io.Writer, err error) error {
	if errOut != nil {
		writeCLIAPIError(errOut, err)
	}
	return commandExitError{code: CLIExitRuntime}
}

func returnSecretsStoreError(errOut io.Writer, err error) error {
	if errors.Is(err, runtimecredentials.ErrStoreLocked) {
		if errOut != nil {
			writeCLIAPIError(errOut, err)
		}
		return commandExitError{code: cliExitConflict}
	}
	return returnSecretsRuntimeError(errOut, err)
}
