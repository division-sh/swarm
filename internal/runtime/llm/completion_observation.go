package llm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimeeffects "github.com/division-sh/swarm/internal/runtime/effects"
)

type claudeCompletionResult struct {
	Model      json.RawMessage `json:"model"`
	ModelUsage json.RawMessage `json:"modelUsage"`
	Usage      json.RawMessage `json:"usage"`
	Cost       json.RawMessage `json:"total_cost_usd"`
	duplicates map[string]bool
}

// Each dimension is admitted separately: a malformed price cannot erase valid
// token totals, and missing tokens cannot erase an observed model or price.
func claudeCompletionUsageFromRaw(raw []byte) (runtimeeffects.CompletionUsage, error) {
	terminal, found, terminalErr := selectClaudeCompletionResult(raw)
	usage := unavailableCompletionUsage()
	if !found {
		return usage, fmt.Errorf("claude ResultMessage missing exact usage")
	}
	if terminalErr != nil {
		for _, dimension := range []struct{ source, name string }{
			{runtimeeffects.CompletionModelCLITerminal, "model"}, {"claude.result.usage", "tokens"}, {"claude.result.total_cost_usd", "cost"},
		} {
			completionObservationProblem(&usage.Evidence, dimension.source, dimension.name, "invalid")
		}
		return usage, terminalErr
	}
	modelErr := observeClaudeTerminalModel(&usage.Evidence, terminal.Model)
	contributorErr := observeClaudeContributors(&usage.Evidence, terminal.ModelUsage)
	tokenErr := observeClaudeTokens(&usage, terminal.Usage)
	cost, costErr := completionObservedCost(terminal.Cost)
	if terminal.duplicates["model"] {
		usage.Evidence.Models = removeCompletionObservationSource(usage.Evidence.Models, runtimeeffects.CompletionModelCLITerminal)
		completionObservationProblem(&usage.Evidence, runtimeeffects.CompletionModelCLITerminal, "model", "invalid")
		modelErr = fmt.Errorf("duplicate claude terminal model")
	}
	if terminal.duplicates["modelUsage"] {
		usage.Evidence.Models = removeCompletionObservationSource(usage.Evidence.Models, runtimeeffects.CompletionModelCLIUsage)
		completionObservationProblem(&usage.Evidence, runtimeeffects.CompletionModelCLIUsage, "model", "invalid")
		contributorErr = fmt.Errorf("duplicate claude modelUsage")
	}
	if terminal.duplicates["usage"] {
		evidence := usage.Evidence
		usage = runtimeeffects.CompletionUsage{Evidence: evidence, Exactness: runtimeeffects.CompletionUsageUnavailable}
		completionObservationProblem(&usage.Evidence, "claude.result.usage", "tokens", "invalid")
		tokenErr = fmt.Errorf("duplicate claude terminal usage")
	}
	if terminal.duplicates["total_cost_usd"] {
		cost, costErr = nil, fmt.Errorf("duplicate claude terminal cost")
	}
	if len(usage.Evidence.Models) == 0 && modelErr == nil && contributorErr == nil {
		completionObservationProblem(&usage.Evidence, runtimeeffects.CompletionModelCLITerminal, "model", "absent")
	}
	if costErr != nil {
		completionObservationProblem(&usage.Evidence, "claude.result.total_cost_usd", "cost", "invalid")
	}
	usage.ProviderReportedCostUSD = cost
	usage.Evidence = usage.Evidence.Canonical()
	usage.ResolvedModel = usage.Evidence.ResolvedModel()
	return usage.Clone(), errors.Join(modelErr, contributorErr, tokenErr, costErr)
}

// RawMessage framing keeps document-internal newlines and original Unicode
// bytes intact; only then can terminal selection and dimension admission run.
func selectClaudeCompletionResult(raw []byte) (claudeCompletionResult, bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	var terminal claudeCompletionResult
	var terminalErr error
	found := false
	for {
		start := decoder.InputOffset()
		var frame json.RawMessage
		frameErr := decoder.Decode(&frame)
		if frameErr == io.EOF {
			return terminal, found, terminalErr
		}
		if frameErr != nil {
			frame = raw[start:]
		}
		result, candidate, err := decodeClaudeCompletionResult(frame)
		if candidate {
			terminal, found, terminalErr = result, true, err
		}
		if frameErr != nil {
			// An incomplete frame cannot certify an older terminal's facts.
			return terminal, found, errors.Join(frameErr, err)
		}
	}
}

func removeCompletionObservationSource(models []runtimeeffects.CompletionModelObservation, source string) []runtimeeffects.CompletionModelObservation {
	result := models[:0]
	for _, model := range models {
		if model.Source != source {
			result = append(result, model)
		}
	}
	return result
}

func decodeClaudeCompletionResult(raw []byte) (claudeCompletionResult, bool, error) {
	entries, parseErr := completionObservationFieldList(raw)
	fields, duplicates, keyErr := completionObservationFieldMap(entries)
	candidate := false
	for _, entry := range entries {
		var kind string
		if entry.name == "type" && entry.err == nil && completionObservationDecode(entry.value, &kind) == nil && strings.ToLower(strings.TrimSpace(kind)) == "result" {
			candidate = true
		}
	}
	result := claudeCompletionResult{Model: fields["model"], ModelUsage: fields["modelUsage"], Usage: fields["usage"], Cost: fields["total_cost_usd"], duplicates: duplicates}
	if duplicates["type"] {
		parseErr = errors.Join(parseErr, fmt.Errorf("duplicate claude result type"))
	}
	return result, candidate, errors.Join(parseErr, keyErr)
}

func completionObservationProblem(evidence *runtimeeffects.CompletionEvidence, source, dimension, code string) {
	evidence.Problems = append(evidence.Problems, runtimeeffects.CompletionEvidenceProblem{Source: source, Dimension: dimension, Code: code})
}

func completionObservationDecode(raw []byte, target any) error {
	if _, err := canonicaljson.Decode(raw); err != nil {
		return err
	}
	return json.Unmarshal(raw, target)
}

// Response parsing may fail on one field while other dimensions remain valid.
// This projection preserves those facts without changing the execution verdict.
func apiCompletionUsageFromRaw(raw []byte, inputField, outputField string) runtimeeffects.CompletionUsage {
	return decodeAPICompletionUsage(raw, inputField, outputField, false)
}

func anthropicMessagesUsageFromRaw(raw []byte) runtimeeffects.CompletionUsage {
	return decodeAPICompletionUsage(raw, "input_tokens", "output_tokens", true)
}

func decodeAPICompletionUsage(raw []byte, inputField, outputField string, anthropic bool) runtimeeffects.CompletionUsage {
	usage := unavailableCompletionUsage()
	if len(raw) == 0 {
		return usage
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return usage
	}
	duplicates, err := completionDuplicateFields(raw)
	if err != nil {
		return usage
	}
	var model string
	if duplicates["model"] || completionObservationDecode(fields["model"], &model) != nil || strings.TrimSpace(model) == "" {
		code := "invalid"
		if len(fields["model"]) == 0 || bytes.Equal(bytes.TrimSpace(fields["model"]), []byte("null")) {
			code = "absent"
		}
		completionObservationProblem(&usage.Evidence, runtimeeffects.CompletionModelResponse, "model", code)
	} else {
		observeAPIModel(&usage, model)
	}
	usage.ResolvedModel = usage.Evidence.ResolvedModel()
	var tokens map[string]json.RawMessage
	if duplicates["usage"] || completionObservationDecode(fields["usage"], &tokens) != nil {
		completionObservationProblem(&usage.Evidence, "response.usage", "tokens", "invalid")
		return usage
	}
	var input, output *int64
	if completionObservationDecode(tokens[inputField], &input) != nil || completionObservationDecode(tokens[outputField], &output) != nil || input == nil || output == nil || *input < 0 || *output < 0 {
		completionObservationProblem(&usage.Evidence, "response.usage", "tokens", "invalid")
		return usage
	}
	if anthropic {
		total, read, written, ok := anthropicMessagesInput(tokens, *input)
		if !ok {
			completionObservationProblem(&usage.Evidence, "response.usage", "tokens", "invalid")
			return usage
		}
		input = &total
		usage.CacheReadInputTokens, usage.CacheCreationInputTokens = read, written
		if len(usage.Evidence.Models) == 1 {
			usage.Evidence.Models[0].CacheReadInputTokens = read
			usage.Evidence.Models[0].CacheCreationInputTokens = written
		}
	}
	usage.Exactness, usage.InputTokens, usage.OutputTokens = runtimeeffects.CompletionUsageExact, input, output
	usage.ResolvedModel = usage.Evidence.ResolvedModel()
	return usage.Clone()
}

// Anthropic separates cache tokens from input_tokens on the wire. Settlement
// and its price boundary use total processed input.
func anthropicMessagesInput(tokens map[string]json.RawMessage, total int64) (int64, *int64, *int64, bool) {
	var read, written *int64
	for _, field := range []struct {
		key string
		dst **int64
	}{{"cache_read_input_tokens", &read}, {"cache_creation_input_tokens", &written}} {
		if raw := tokens[field.key]; len(raw) != 0 {
			if err := completionObservationDecode(raw, field.dst); err != nil {
				return 0, nil, nil, false
			}
			if count := *field.dst; count != nil {
				if *count < 0 || *count > math.MaxInt64-total {
					return 0, nil, nil, false
				}
				total += *count
			}
		}
	}
	return total, read, written, true
}

func completionDuplicateFields(raw []byte) (map[string]bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("completion response must be an object")
	}
	seen, duplicates := map[string]bool{}, map[string]bool{}
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return nil, err
		}
		name, ok := key.(string)
		if !ok {
			return nil, fmt.Errorf("completion response field must be a string")
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return nil, err
		}
		duplicates[name] = duplicates[name] || seen[name]
		seen[name] = true
	}
	return duplicates, nil
}

func completionObservationFields(raw []byte) (map[string]json.RawMessage, map[string]bool, error) {
	entries, parseErr := completionObservationFieldList(raw)
	fields, duplicates, keyErr := completionObservationFieldMap(entries)
	return fields, duplicates, errors.Join(parseErr, keyErr)
}

type completionObservationField struct {
	name  string
	value json.RawMessage
	err   error
}

// Decoder offsets retain each exact key lexeme for strict Unicode admission.
// Values stay raw: an invalid dimension cannot hide a later valid type field
// or erase its independently valid siblings.
func completionObservationFieldList(raw []byte) ([]completionObservationField, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("completion fields require an object")
	}
	var fields []completionObservationField
	for decoder.More() {
		start := decoder.InputOffset()
		if _, err := decoder.Token(); err != nil {
			return fields, err
		}
		key := bytes.TrimSpace(raw[start:decoder.InputOffset()])
		key = bytes.TrimSpace(bytes.TrimPrefix(key, []byte{','}))
		var field completionObservationField
		field.err = completionObservationDecode(key, &field.name)
		if err := decoder.Decode(&field.value); err != nil {
			return fields, err
		}
		fields = append(fields, field)
	}
	if _, err := decoder.Token(); err != nil {
		return fields, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return fields, fmt.Errorf("trailing completion fields")
	}
	return fields, nil
}

func completionObservationFieldMap(entries []completionObservationField) (map[string]json.RawMessage, map[string]bool, error) {
	fields, duplicates := map[string]json.RawMessage{}, map[string]bool{}
	var errs []error
	for _, entry := range entries {
		if entry.err != nil {
			errs = append(errs, entry.err)
			continue
		}
		_, exists := fields[entry.name]
		duplicates[entry.name] = exists || duplicates[entry.name]
		fields[entry.name] = entry.value
	}
	return fields, duplicates, errors.Join(errs...)
}

func observeClaudeTerminalModel(evidence *runtimeeffects.CompletionEvidence, raw json.RawMessage) error {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	var model string
	if err := completionObservationDecode(raw, &model); err != nil {
		completionObservationProblem(evidence, runtimeeffects.CompletionModelCLITerminal, "model", "invalid")
		return fmt.Errorf("claude terminal model: %w", err)
	}
	if model == "" {
		return nil
	}
	if strings.TrimSpace(model) == "" {
		completionObservationProblem(evidence, runtimeeffects.CompletionModelCLITerminal, "model", "invalid")
		return fmt.Errorf("claude terminal model is blank")
	}
	evidence.Models = append(evidence.Models, runtimeeffects.CompletionModelObservation{Model: model, Source: runtimeeffects.CompletionModelCLITerminal})
	return nil
}

func observeClaudeContributors(evidence *runtimeeffects.CompletionEvidence, raw json.RawMessage) error {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	contributors, duplicates, err := completionObservationFields(raw)
	var errs []error
	if err != nil {
		completionObservationProblem(evidence, runtimeeffects.CompletionModelCLIUsage, "model", "invalid")
		errs = append(errs, fmt.Errorf("claude modelUsage: %w", err))
	}
	for model, raw := range contributors {
		if strings.TrimSpace(model) == "" || duplicates[model] {
			completionObservationProblem(evidence, runtimeeffects.CompletionModelCLIUsage, "model", "invalid")
			errs = append(errs, fmt.Errorf("claude modelUsage has a blank or contradictory label"))
			continue
		}
		observation, err := observeClaudeContributor(model, raw, evidence)
		evidence.Models = append(evidence.Models, observation)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func observeClaudeContributor(model string, raw json.RawMessage, evidence *runtimeeffects.CompletionEvidence) (runtimeeffects.CompletionModelObservation, error) {
	observation := runtimeeffects.CompletionModelObservation{Model: model, Source: runtimeeffects.CompletionModelCLIUsage}
	fields, duplicates, err := completionObservationFields(raw)
	if err != nil {
		completionObservationProblem(evidence, observation.Source, "tokens", "invalid")
		completionObservationProblem(evidence, observation.Source, "cost", "invalid")
		return observation, err
	}
	var errs []error
	for _, field := range []struct {
		name   string
		target **int64
	}{
		{"inputTokens", &observation.InputTokens}, {"outputTokens", &observation.OutputTokens},
		{"cacheReadInputTokens", &observation.CacheReadInputTokens}, {"cacheCreationInputTokens", &observation.CacheCreationInputTokens},
	} {
		value := fields[field.name]
		if len(value) == 0 {
			continue
		}
		var count *int64
		err := completionObservationDecode(value, &count)
		if duplicates[field.name] {
			err = fmt.Errorf("duplicate contributor %s", field.name)
		}
		if err == nil && count != nil && *count < 0 {
			err = fmt.Errorf("negative %s", field.name)
		}
		if err != nil {
			completionObservationProblem(evidence, observation.Source, "tokens", "invalid")
			errs = append(errs, err)
			continue
		}
		*field.target = count
	}
	cost, err := completionObservedCost(fields["costUSD"])
	if duplicates["costUSD"] {
		cost, err = nil, fmt.Errorf("duplicate contributor costUSD")
	}
	if err != nil {
		completionObservationProblem(evidence, observation.Source, "cost", "invalid")
	}
	observation.ProviderReportedCostUSD = cost
	return observation, errors.Join(append(errs, err)...)
}

func completionObservedCost(raw []byte) (*float64, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var cost *float64
	if err := completionObservationDecode(raw, &cost); err != nil {
		return nil, fmt.Errorf("invalid provider cost: %w", err)
	}
	if cost != nil && (*cost < 0 || math.IsNaN(*cost) || math.IsInf(*cost, 0)) {
		return nil, fmt.Errorf("provider cost must be finite and non-negative")
	}
	return cost, nil
}

func observeClaudeTokens(usage *runtimeeffects.CompletionUsage, raw []byte) error {
	candidate, err := decodeClaudeCompletionTokens(raw)
	code := "invalid"
	if err == nil && (candidate.InputTokens == nil || candidate.OutputTokens == nil) {
		err, code = fmt.Errorf("claude ResultMessage missing exact usage"), "absent"
	}
	if err == nil {
		if err = candidate.Validate(); err == nil {
			candidate.Evidence = usage.Evidence
			*usage = candidate
			return nil
		}
	}
	completionObservationProblem(&usage.Evidence, "claude.result.usage", "tokens", code)
	return err
}

func decodeClaudeCompletionTokens(raw []byte) (runtimeeffects.CompletionUsage, error) {
	candidate := runtimeeffects.CompletionUsage{Exactness: runtimeeffects.CompletionUsageExact}
	var fields, cache map[string]json.RawMessage
	if err := completionObservationDecode(raw, &fields); err != nil {
		return candidate, err
	}
	if value := fields["cache_creation"]; len(value) != 0 {
		if err := completionObservationDecode(value, &cache); err != nil {
			return candidate, err
		}
	}
	for _, field := range []struct {
		value  json.RawMessage
		target **int64
	}{
		{fields["input_tokens"], &candidate.InputTokens},
		{fields["output_tokens"], &candidate.OutputTokens},
		{fields["cache_read_input_tokens"], &candidate.CacheReadInputTokens},
		{fields["cache_creation_input_tokens"], &candidate.CacheCreationInputTokens},
		{cache["ephemeral_5m_input_tokens"], &candidate.CacheCreation5mInputTokens},
		{cache["ephemeral_1h_input_tokens"], &candidate.CacheCreation1hInputTokens},
	} {
		if len(field.value) == 0 {
			continue
		}
		if err := completionObservationDecode(field.value, field.target); err != nil {
			return candidate, err
		}
	}
	return candidate, nil
}
