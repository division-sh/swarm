package semanticview

import (
	"fmt"
	"strings"

	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
)

type AgentMemoryProof struct {
	AgentID        string
	ContractSource runtimecontracts.ContractItemSource
	OwningFlowID   string
	FlowPath       string
	Line           int
}

func AgentMemoryProofForDeclaration(source Source, declaration AgentDeclaration) AgentMemoryProof {
	proof := AgentMemoryProof{
		AgentID:        strings.TrimSpace(declaration.LocalID),
		ContractSource: declaration.Source,
		OwningFlowID:   strings.TrimSpace(declaration.OwnerFlowID),
	}
	if source != nil && proof.OwningFlowID != "" {
		proof.FlowPath = strings.Trim(strings.TrimSpace(source.FlowPath(proof.OwningFlowID)), "/")
	}
	if bundle, ok := Bundle(source); ok && bundle != nil && bundle.SourceArtifact != nil {
		if root, ok := bundle.SourceArtifact.YAMLRoot(proof.ContractSource.File); ok {
			if value := yamlMappingValue(yamlMappingValue(yamlDocumentMapping(root), proof.AgentID), "memory"); value.Valid() {
				proof.Line = value.Line()
			}
		}
	}
	return proof
}

// Location names the authored line that enables the memory.
func (p AgentMemoryProof) Location() string {
	if p.Line == 0 {
		return p.ContractSource.File
	}
	return fmt.Sprintf("%s:%d", p.ContractSource.File, p.Line)
}
