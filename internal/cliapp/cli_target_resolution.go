package cliapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type cliAPICommandClass string

const (
	cliAPICommandClassReadOnly         cliAPICommandClass = "read_only_inspection"
	cliAPICommandClassMutating         cliAPICommandClass = "mutating_runtime_state"
	cliAPICommandClassControl          cliAPICommandClass = "control_destructive"
	cliAPICommandClassTargetDiagnostic cliAPICommandClass = "target_diagnostic"
)

const cliAPISelectedContextSource = "selected context"

type cliAPITargetResolution struct {
	rpcEndpoint       string
	source            string
	contextName       string
	projectRoot       string
	invocationProject string
	descriptor        *localContextDescriptor
}

type cliProjectResolution struct {
	projectRoot          string
	canonicalProjectRoot string
}

func resolveCLIAPITarget(opts rootCommandOptions, cfg cliCommandConfig) (cliAPITargetResolution, error) {
	if opts.apiCommandClass != cliAPICommandClassTargetDiagnostic {
		if err := validateSwarmEnvSources(swarmEnvGuardContext{RepoRoot: opts.invocationRoot.Path(), RuntimeConfigPath: opts.unifiedConfigLoadOptions().ExplicitPath}); err != nil {
			return cliAPITargetResolution{}, err
		}
	}
	if endpoint := strings.TrimSpace(opts.apiRPCEndpointOverride); endpoint != "" {
		if opts.guardRunStartDefault {
			return resolveCLIAPIImplicitTarget(opts, cfg)
		}
		rpc, err := normalizeCLIAPIRPCEndpoint(endpoint, "internal API endpoint")
		return cliAPITargetResolution{rpcEndpoint: rpc, source: "internal API endpoint"}, err
	}
	if server := strings.TrimSpace(opts.apiServer); server != "" {
		rpc, err := cliAPIRPCEndpointFromServer(server, "--api-server")
		return cliAPITargetResolution{rpcEndpoint: rpc, source: "--api-server"}, err
	}
	if contextName := strings.TrimSpace(opts.contextName); contextName != "" {
		return resolveCLIAPIExplicitContextTarget(opts, cfg, contextName)
	}
	return resolveCLIAPIImplicitTarget(opts, cfg)
}

func resolveCLIAPIExplicitContextTarget(opts rootCommandOptions, cfg cliCommandConfig, contextName string) (cliAPITargetResolution, error) {
	registry, err := cliAPILocalContextRegistry(opts, cfg)
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	entry, err := registry.ReadDescriptor(contextName)
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	entry = validateLocalContextEntry(context.Background(), entry, cliRuntimeIdentityCaller{httpClient: opts.httpClient})
	if entry.Status != localContextStatusOK {
		return cliAPITargetResolution{}, cliAPIContextResolutionError("explicit context", entry)
	}
	return cliAPITargetFromDescriptor(entry, "--context")
}

func resolveCLIAPIImplicitTarget(opts rootCommandOptions, cfg cliCommandConfig) (cliAPITargetResolution, error) {
	registry, err := cliAPILocalContextRegistry(opts, cfg)
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	ctx := context.Background()
	caller := cliRuntimeIdentityCaller{httpClient: opts.httpClient}
	entries, listErr := registry.ListDescriptors()
	var projectTarget cliAPITargetResolution
	if listErr == nil {
		projectTarget, err = resolveCLIAPIProjectSelection(ctx, opts, cfg, caller, entries)
		if err != nil || projectTarget.rpcEndpoint != "" {
			return projectTarget, err
		}
	}
	if opts.guardRunStartDefault {
		return cliAPITargetResolution{rpcEndpoint: opts.apiRPCEndpointOverride, source: "internal API endpoint"}, nil
	}
	report, err := registry.inspectEntries(ctx, caller, entries, listErr)
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	if report.Current != nil {
		if report.Current.Status != localContextStatusOK {
			return cliAPITargetResolution{}, cliAPIContextResolutionError("selected context", *report.Current)
		}
		target, err := cliAPITargetFromDescriptor(*report.Current, cliAPISelectedContextSource)
		target.invocationProject = projectTarget.invocationProject
		return target, err
	}
	if report.Status != "" && report.Status != "empty" && report.Status != "no_current" && report.Status != localContextStatusOK {
		return cliAPITargetResolution{}, &cliAPIValidationError{message: fmt.Sprintf("local context registry is %s: %s", report.Status, report.Detail)}
	}
	return resolveCLIAPIConfigOrDefaultTarget(cfg)
}

func resolveCLIAPIProjectSelection(ctx context.Context, opts rootCommandOptions, cfg cliCommandConfig, caller runtimeIdentityCaller, entries []localContextEntry) (cliAPITargetResolution, error) {
	project, err := locateCLITargetProject(opts.invocationRoot, entries)
	if err != nil {
		return cliAPITargetResolution{}, &cliAPIValidationError{message: fmt.Sprintf("inspect project targeting: %v", err)}
	}
	if project.root == "" {
		return cliAPITargetResolution{}, nil
	}
	if project.registered && !opts.guardRunStartDefault {
		return resolveCLIAPIProjectTarget(project.root, projectContextEntries(ctx, project.root, caller, entries), false)
	}
	write := opts.guardRunStartDefault || opts.apiCommandClass == cliAPICommandClassMutating || opts.apiCommandClass == cliAPICommandClassControl
	ownRoot := project.root
	if !project.registered {
		live := liveCLIContextDescendants(ctx, opts.invocationRoot.Path(), caller, entries)
		if len(live) == 1 {
			if !opts.guardRunStartDefault {
				return cliAPITargetFromDescriptor(live[0], "project context")
			}
			ownRoot = filepath.Clean(live[0].Descriptor.ProjectRoot)
		} else if write && len(live) > 1 {
			return resolveCLIAPIProjectTarget(project.root, live, opts.guardRunStartDefault)
		}
	}
	if opts.guardRunStartDefault {
		return cliAPITargetResolution{}, refuseCLIAPIForeignListener(ctx, cliAPIListenerAddress(opts.apiRPCEndpointOverride), project.root, ownRoot, caller, entries, true)
	}
	if write {
		return resolveCLIAPIProjectFallback(ctx, cfg, project.root, caller, entries)
	}
	return cliAPITargetResolution{invocationProject: project.root}, nil
}

func resolveCLIAPIProjectTarget(root string, entries []localContextEntry, runStart bool) (cliAPITargetResolution, error) {
	var selected localContextEntry
	var live []string
	var findings []string
	for _, entry := range entries {
		if !filepath.IsAbs(entry.Descriptor.ProjectRoot) {
			continue
		}
		name := entry.Descriptor.Name
		findings = append(findings, fmt.Sprintf("%q=%s", name, entry.Status))
		if entry.Status == localContextStatusOK {
			selected = entry
			live = append(live, fmt.Sprintf("%q", name))
		}
	}
	if len(live) > 1 {
		choice := "--context"
		if runStart {
			choice = "--connect or --api-port"
		}
		return cliAPITargetResolution{}, &cliAPIValidationError{message: fmt.Sprintf(
			"multiple live project contexts for %q: %s; pass %s to choose one", root, strings.Join(live, ", "), choice)}
	}
	if len(live) == 1 && len(findings) == 1 {
		return cliAPITargetFromDescriptor(selected, "project context")
	}
	return cliAPITargetResolution{}, &cliAPIValidationError{message: fmt.Sprintf(
		"project context for %q is not usable (%s); start this project's server, run swarm context prune, or pass --context/--api-server explicitly", root, strings.Join(findings, ", "))}
}

func resolveCLIAPIConfigOrDefaultTarget(cfg cliCommandConfig) (cliAPITargetResolution, error) {
	if server := strings.TrimSpace(cfg.Connection.APIServer); server != "" {
		rpc, err := cliAPIRPCEndpointFromServer(server, cliAPIConfigServerSource)
		return cliAPITargetResolution{rpcEndpoint: rpc, source: cliAPIConfigServerSource}, err
	}
	rpc, err := cliAPIRPCEndpointFromServer(defaultCLIAPIServer, "built-in loopback default")
	return cliAPITargetResolution{rpcEndpoint: rpc, source: "built-in loopback default"}, err
}

func cliAPILocalContextRegistry(opts rootCommandOptions, cfg cliCommandConfig) (localContextRegistry, error) {
	swarmDir, err := resolveCLISwarmDirFromConfig(opts.invocationRoot, opts.swarmDirResolutionOptions(), cfg)
	if err != nil {
		return localContextRegistry{}, err
	}
	return newLocalContextRegistry(swarmDir.Path), nil
}

func cliAPITargetFromDescriptor(entry localContextEntry, source string) (cliAPITargetResolution, error) {
	rpc, err := cliAPIRPCEndpointFromServer(entry.Descriptor.APIServer, "descriptor api_server")
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	desc := entry.Descriptor
	return cliAPITargetResolution{
		rpcEndpoint: rpc,
		source:      source,
		contextName: desc.Name,
		projectRoot: desc.ProjectRoot,
		descriptor:  &desc,
	}, nil
}

func resolveCLIAPITokenForTarget(opts rootCommandOptions, cfg cliCommandConfig, target cliAPITargetResolution) (cliAPITokenResolution, error) {
	if err := validateSwarmEnvSources(swarmEnvGuardContext{RepoRoot: opts.invocationRoot.Path(), RuntimeConfigPath: opts.unifiedConfigLoadOptions().ExplicitPath}); err != nil {
		return cliAPITokenResolution{}, err
	}
	if tokenFile := strings.TrimSpace(opts.apiTokenFile); tokenFile != "" {
		return readCLIAPIExplicitTokenFile(opts.invocationRoot, tokenFile, "--api-token-file")
	}
	if target.descriptor == nil {
		return resolveCLIAPIToken(opts, cfg, target.rpcEndpoint)
	}
	token, err := localContextDescriptorToken(*target.descriptor, target.rpcEndpoint)
	if err != nil {
		return cliAPITokenResolution{}, err
	}
	return cliAPITokenResolution{token: token, tokenFile: target.descriptor.Auth.TokenFile, source: "context descriptor " + target.descriptor.Auth.Mode}, nil
}

func cliAPIContextResolutionError(prefix string, entry localContextEntry) error {
	name := strings.TrimSpace(entry.Descriptor.Name)
	if name == "" {
		name = "<unknown>"
	}
	detail := strings.TrimSpace(entry.Detail)
	if detail != "" {
		detail = ": " + detail
	}
	return &cliAPIValidationError{message: fmt.Sprintf("%s %s is not usable (%s)%s; run `swarm context prune` or pass --context/--api-server explicitly", prefix, name, entry.Status, detail)}
}

func localProjectContextName(canonicalProjectRoot string) string {
	base := filepath.Base(filepath.Clean(canonicalProjectRoot))
	base = sanitizeLocalContextNameComponent(base)
	if base == "" || base == "." || base == string(filepath.Separator) {
		base = "project"
	}
	sum := sha256.Sum256([]byte(filepath.Clean(canonicalProjectRoot)))
	return fmt.Sprintf("%s-%s", base, hex.EncodeToString(sum[:])[:12])
}

var localContextNameComponentRe = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

func sanitizeLocalContextNameComponent(raw string) string {
	out := localContextNameComponentRe.ReplaceAllString(strings.TrimSpace(raw), "-")
	out = strings.Trim(out, "-._")
	if out == "" {
		return ""
	}
	if len(out) > 40 {
		out = out[:40]
		out = strings.Trim(out, "-._")
	}
	return out
}

func localContextTimestamp() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}
