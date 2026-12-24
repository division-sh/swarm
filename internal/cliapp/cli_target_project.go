package cliapp

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

type cliAPITargetProject struct {
	root       string
	registered bool
}

func locateCLITargetProject(invocation InvocationRoot, entries []localContextEntry) (cliAPITargetProject, error) {
	if err := invocation.validate(); err != nil {
		return cliAPITargetProject{}, err
	}
	root := invocation.Path()
	registered := make(map[string]bool)
	for _, entry := range entries {
		path := filepath.Clean(entry.Descriptor.ProjectRoot)
		if filepath.IsAbs(path) {
			registered[path] = true
		}
	}
	if registered[root] {
		return cliAPITargetProject{root: root, registered: true}, nil
	}
	if hasConfig, err := cliProjectMarkerExists(filepath.Join(root, ".swarm", "swarm.yaml")); hasConfig || err != nil {
		return cliAPITargetProject{root: root}, err
	}
	for dir := root; ; dir = filepath.Dir(dir) {
		if registered[dir] {
			return cliAPITargetProject{root: dir, registered: true}, nil
		}
		if filepath.Dir(dir) == dir {
			break
		}
	}
	for dir := root; ; dir = filepath.Dir(dir) {
		if present, err := cliProjectMarkerExists(filepath.Join(dir, "manifest.yaml")); present || err != nil {
			return cliAPITargetProject{root: dir}, err
		}
		if filepath.Dir(dir) == dir {
			return cliAPITargetProject{}, nil
		}
	}
}

func cliProjectMarkerExists(path string) (bool, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return info.Mode().IsRegular(), nil
}

// Only registry entries can supply a descendant; do not walk the filesystem.
func liveCLIContextDescendants(ctx context.Context, root string, caller runtimeIdentityCaller, entries []localContextEntry) []localContextEntry {
	sep := string(filepath.Separator)
	prefix := strings.TrimSuffix(root, sep) + sep
	var live []localContextEntry
	for _, entry := range entries {
		path := filepath.Clean(entry.Descriptor.ProjectRoot)
		if path != root && strings.HasPrefix(path, prefix) && validateLocalContextEntry(ctx, entry, caller).Status == localContextStatusOK {
			live = append(live, entry)
		}
	}
	return live
}

func resolveCLIAPIProjectFallback(ctx context.Context, cfg cliCommandConfig, project string, caller runtimeIdentityCaller, entries []localContextEntry) (cliAPITargetResolution, error) {
	target, err := resolveCLIAPIConfigOrDefaultTarget(cfg)
	if err != nil {
		return cliAPITargetResolution{}, err
	}
	targetAddress := cliAPIListenerAddress(target.rpcEndpoint)
	if target.source == cliAPIConfigServerSource && !cliAPIListenerMatches(cfg.Serve.APIListenAddr, targetAddress) {
		return target, nil
	}
	if err := refuseCLIAPIForeignListener(ctx, targetAddress, project, project, caller, entries, false); err != nil {
		return cliAPITargetResolution{}, err
	}
	return target, nil
}

func refuseCLIAPIForeignListener(ctx context.Context, targetAddress, project, ownRoot string, caller runtimeIdentityCaller, entries []localContextEntry, runStart bool) error {
	for _, entry := range entries {
		desc := entry.Descriptor
		if entry.Status != localContextStatusOK || !filepath.IsAbs(desc.ProjectRoot) || filepath.Clean(desc.ProjectRoot) == ownRoot ||
			!cliAPIListenerMatches(cliAPIListenerAddress(desc.APIServer), targetAddress) {
			continue
		}
		if validateLocalContextEntry(ctx, entry, caller).Status == localContextStatusOK {
			choose := fmt.Sprintf("add --context %q or pass --api-server explicitly", desc.Name)
			if runStart {
				choose = "pass --connect or --api-port explicitly"
			}
			return &cliAPIValidationError{message: fmt.Sprintf(
				"This folder belongs to the project in %q, and no server was found for it from here. "+
					"Another project's server is running: %q at %s. The command wasn't sent. "+
					"Start this project's server, or type the command in the folder whose .swarm/swarm.yaml names it. "+
					"If you do mean the other server, %s. Use swarm context list to see other contexts.",
				project, desc.Name, cliTargetDisplayAddress(desc.APIServer), choose)}
		}
	}
	return nil
}

func cliAPIListenerAddress(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return ""
	}
	port := u.Port()
	if port == "" {
		switch u.Scheme {
		case "http":
			port = "80"
		case "https":
			port = "443"
		default:
			return ""
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}

func cliAPIListenerMatches(listener, target string) bool {
	listenerHost, listenerPort, listenerErr := net.SplitHostPort(strings.TrimSpace(listener))
	targetHost, targetPort, targetErr := net.SplitHostPort(target)
	if listenerErr != nil || targetErr != nil || listenerPort != targetPort {
		return false
	}
	if strings.EqualFold(listenerHost, targetHost) {
		return true
	}
	lip, tip := net.ParseIP(listenerHost), net.ParseIP(targetHost)
	if lip != nil && tip != nil && lip.Equal(tip) {
		return true
	}
	// A declared wildcard covers this loopback only in the same address family.
	return tip != nil && tip.IsLoopback() &&
		(listenerHost == "" || (lip != nil && lip.IsUnspecified() && (lip.To4() == nil) == (tip.To4() == nil)))
}

func cliTargetDisplayAddress(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "unavailable"
	}
	return u.Scheme + "://" + u.Host
}
