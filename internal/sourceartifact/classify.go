package sourceartifact

import (
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/packmodel"
	runtimepaths "github.com/division-sh/swarm/internal/runtime/core/paths"
)

var declarationFiles = map[string]struct{}{
	"schema.yaml": {}, "types.yaml": {}, "state.yaml": {}, "nodes.yaml": {},
	"events.yaml": {}, "agents.yaml": {}, "tools.yaml": {}, "policy.yaml": {}, "rules.yaml": {},
}

var resourceBranches = map[string]struct{}{
	"prompts": {}, "tests": {}, "data": {}, "mocks": {}, "modules": {}, "packs": {}, "docs": {},
}

var excludedDirectories = map[string]struct{}{
	".swarm": {}, ".git": {}, ".github": {},
}

var excludedFiles = map[string]struct{}{
	".gitignore": {}, ".gitattributes": {}, ".editorconfig": {}, ".DS_Store": {},
	"swarm.yaml": {}, "swarm.live.yaml": {}, "platform-spec.yaml": {},
}

var inertDocuments = map[string]struct{}{
	"README": {}, "README.md": {}, "LICENSE": {}, "LICENSE.md": {}, "NOTICE": {},
	"NOTICE.md": {}, "LICENSE.txt": {}, "LICENSE-MIT": {}, "LICENSE-APACHE": {},
}

func IsExcludedDirectory(name string) bool { _, ok := excludedDirectories[name]; return ok }
func IsExcludedFile(name string) bool      { _, ok := excludedFiles[name]; return ok }

func ValidateFlowSegment(segment string) error {
	return runtimepaths.ValidateFlowSegment(segment)
}

func validatePortableSegment(segment string) error {
	if len(segment) == 0 || len(segment) > MaxSegmentBytes || segment == "." || segment == ".." {
		return fmt.Errorf("segment %q must be 1..%d bytes and not dot syntax", segment, MaxSegmentBytes)
	}
	if isWindowsReserved(segment) {
		return fmt.Errorf("segment %q is a reserved portable basename", segment)
	}
	for index, char := range []byte(segment) {
		if char > 0x7f || !((char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || (index > 0 && (char == '.' || char == '_' || char == '-'))) {
			return fmt.Errorf("segment %q must match [A-Za-z0-9][A-Za-z0-9._-]*", segment)
		}
	}
	return nil
}

func isWindowsReserved(segment string) bool {
	return runtimepaths.IsReservedPortableBasename(segment)
}

func classifyLabel(label string) (Disposition, error) {
	segments := strings.Split(label, "/")
	for _, segment := range segments {
		if IsExcludedDirectory(segment) || IsExcludedFile(segment) {
			return 0, fmt.Errorf("excluded local/tooling path %q cannot appear in a source artifact", label)
		}
		if segment == "package.yaml" {
			return 0, fmt.Errorf("package.yaml is not an admitted source filename")
		}
		if segment == "flows" {
			return 0, fmt.Errorf("flows is not an admitted flow directory name")
		}
	}

	flowSegments, local, branch, err := splitLabelTopology(segments)
	if err != nil {
		return 0, err
	}
	for _, segment := range flowSegments {
		if err := ValidateFlowSegment(segment); err != nil {
			return 0, fmt.Errorf("source artifact label %q: %w", label, err)
		}
	}
	if branch != "" {
		if branch == "packs" && len(flowSegments) != 0 {
			return 0, fmt.Errorf("source artifact label %q uses packs/ below flow %q; packs/ is selected-root-only", label, strings.Join(flowSegments, "/"))
		}
		if branch == "docs" {
			return DispositionDocument, nil
		}
		return DispositionResource, nil
	}
	if local == "manifest.yaml" {
		return DispositionManifest, nil
	}
	if local == "entities.yaml" {
		return 0, fmt.Errorf("entities.yaml is retired; declare fields directly in state.yaml without an entity-name wrapper")
	}
	if _, body := packmodel.BodyRoleForFile(local); body {
		return DispositionResource, nil
	}
	if _, ok := declarationFiles[local]; ok {
		return DispositionDeclaration, nil
	}
	if _, ok := inertDocuments[local]; ok {
		return DispositionDocument, nil
	}
	return 0, fmt.Errorf("Swarm doesn't know the file %q; put notes in docs/, sample messages in tests/, and anything else outside this folder, or check the spelling of a name such as agents.yaml (unclassified source file %q)", label, label)
}

func splitLabelTopology(segments []string) (flowSegments []string, local, branch string, err error) {
	for index, segment := range segments {
		if _, ok := resourceBranches[segment]; ok {
			if index == len(segments)-1 {
				return nil, "", "", fmt.Errorf("typed resource branch %q contains no file", strings.Join(segments, "/"))
			}
			return append([]string(nil), segments[:index]...), segments[len(segments)-1], segment, nil
		}
	}
	if len(segments) == 0 {
		return nil, "", "", fmt.Errorf("empty source label")
	}
	return append([]string(nil), segments[:len(segments)-1]...), segments[len(segments)-1], "", nil
}

func buildFlowTree(entries []Entry, providers map[string]ProviderDirectory) (*FlowNode, error) {
	if _, providerRoot := providers["."]; providerRoot {
		return nil, nil
	}
	root := &FlowNode{flowPath: ".", declarations: map[string]string{}, resources: map[string][]string{}}
	nodes := map[string]*FlowNode{".": root}
	attachedProviders := make(map[string]bool, len(providers))
	for _, entry := range entries {
		segments := strings.Split(entry.label, "/")
		flowSegments, local, branch, err := splitLabelTopology(segments)
		if err != nil {
			return nil, err
		}
		provider, providerMember := providerForLabel(entry.label, providers)
		if providerMember {
			flowSegments = nil
			if provider.flowPath != "." {
				flowSegments = strings.Split(provider.flowPath, "/")
			}
		}
		current := ensureFlowPath(root, nodes, flowSegments)
		if providerMember {
			if !attachedProviders[provider.directory] {
				current.providers = append(current.providers, provider.directory)
				attachedProviders[provider.directory] = true
			}
			continue
		}
		attachFlowEntry(current, entry, local, branch)
	}
	if err := finishFlowTree(root, nodes); err != nil {
		return nil, err
	}
	return root, nil
}

func ensureFlowPath(root *FlowNode, nodes map[string]*FlowNode, segments []string) *FlowNode {
	current := root
	for index := range segments {
		flowPath := strings.Join(segments[:index+1], "/")
		next := nodes[flowPath]
		if next == nil {
			next = &FlowNode{flowPath: flowPath, declarations: map[string]string{}, resources: map[string][]string{}}
			nodes[flowPath] = next
			current.children = append(current.children, next)
		}
		current = next
	}
	return current
}

func attachFlowEntry(node *FlowNode, entry Entry, local, branch string) {
	switch entry.disposition {
	case DispositionDeclaration:
		node.declarations[local] = entry.label
	case DispositionManifest:
		node.manifest = entry.label
	case DispositionResource:
		node.resources[branch] = append(node.resources[branch], entry.label)
	case DispositionDocument:
		if branch == "docs" {
			node.resources[branch] = append(node.resources[branch], entry.label)
		} else {
			node.documents = append(node.documents, entry.label)
		}
	}
}

func finishFlowTree(root *FlowNode, nodes map[string]*FlowNode) error {
	for _, node := range nodes {
		sort.Slice(node.children, func(i, j int) bool { return node.children[i].flowPath < node.children[j].flowPath })
		for branch := range node.resources {
			sort.Strings(node.resources[branch])
		}
		sort.Strings(node.providers)
		sort.Strings(node.documents)
	}
	if !flowNodeLive(root) {
		if root.manifest != "" {
			return fmt.Errorf("directory . has a manifest and no body or flow files")
		}
		return fmt.Errorf("selected source root has no semantic declarations, typed resources, or live descendants")
	}
	for flowPath, node := range nodes {
		if flowPath != "." && !flowNodeLive(node) {
			if node.manifest != "" {
				return fmt.Errorf("directory %s has a manifest and no body or flow files", flowPath)
			}
			return fmt.Errorf("flow %q is empty; add local semantics/resources or remove the dead directory", flowPath)
		}
	}
	return nil
}

func flowNodeLive(node *FlowNode) bool {
	if node == nil {
		return false
	}
	if len(node.declarations) > 0 || len(node.resources) > 0 || len(node.providers) > 0 {
		return true
	}
	for _, child := range node.children {
		if flowNodeLive(child) {
			return true
		}
	}
	return false
}

func isAdmittedYAML(label string, disposition Disposition) bool {
	if disposition == DispositionDeclaration || disposition == DispositionManifest {
		return true
	}
	return disposition == DispositionResource && strings.HasSuffix(strings.ToLower(path.Base(label)), ".yaml")
}

func asciiFold(value string) string {
	raw := []byte(value)
	for index, char := range raw {
		if char >= 'A' && char <= 'Z' {
			raw[index] = char + ('a' - 'A')
		}
	}
	return string(raw)
}
