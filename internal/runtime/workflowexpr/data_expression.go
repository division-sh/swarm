package workflowexpr

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strings"

	"github.com/division-sh/swarm/internal/events"
	"github.com/division-sh/swarm/internal/runtime/canonicaljson"
	runtimecontracts "github.com/division-sh/swarm/internal/runtime/contracts"
	"github.com/division-sh/swarm/internal/runtime/joinruntime"
	"github.com/division-sh/swarm/internal/runtime/semanticvalue"
	"github.com/google/cel-go/cel"
	celast "github.com/google/cel-go/common/ast"
	celtypes "github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

var (
	workflowExpressionPlatformEntityReferencePattern = regexp.MustCompile(`(^|[^a-zA-Z0-9_])instance\.([a-zA-Z_][a-zA-Z0-9_.]*)`)
	workflowExpressionLoopRootPattern                = regexp.MustCompile(`\bloop\.`)
)

type ValueContext struct {
	Entity         map[string]any
	PlatformEntity map[string]any
	Event          map[string]any
	Payload        map[string]any
	Policy         map[string]any
	Computed       map[string]any
	Accumulated    any
	FanOut         map[string]any
	Join           map[string]any
	Loop           map[string]any
	evaluation     *ValueEvaluation
}

// ValueEvaluation owns one sequential field evaluation over a raw JSON snapshot.
// Projection is deferred until the first Eval that passes expression-specific
// checks. Discard it after the current ordinal; expressions never retain it.
type ValueEvaluation struct {
	context    ValueContext
	activation map[string]any
}

// TryNewValueEvaluation snapshots closed raw JSON containers without admitting
// numbers. It returns nil for other carriers (including CEL containers and typed
// Go maps/slices); callers must retain ordinary per-field Eval for those inputs.
// This is an ownership optimization, not a new input-validation boundary.
func TryNewValueEvaluation(ctx ValueContext) *ValueEvaluation {
	seen := make(map[evaluationSnapshotVisit]bool)
	for _, root := range []*map[string]any{&ctx.Entity, &ctx.PlatformEntity, &ctx.Event, &ctx.Payload, &ctx.Policy, &ctx.Computed, &ctx.FanOut, &ctx.Join, &ctx.Loop} {
		value, ok := snapshotEvaluationValue(*root, seen)
		if !ok {
			return nil
		}
		*root = value.(map[string]any)
	}
	accumulated, ok := snapshotEvaluationValue(ctx.Accumulated, seen)
	if !ok {
		return nil
	}
	ctx.Accumulated = accumulated
	ctx.evaluation = nil
	return &ValueEvaluation{context: ctx}
}

func (e *ValueEvaluation) Eval(p *PreparedValueExpression) (ValueResult, error) {
	ctx := e.context
	ctx.evaluation = e
	return p.Eval(ctx)
}

type evaluationSnapshotVisit struct {
	kind reflect.Kind
	ptr  uintptr
}

// Copy raw JSON containers without normalizing numeric kinds or surfacing a
// projection error before the current field's missing-entity diagnostic.
func snapshotEvaluationValue(value any, seen map[evaluationSnapshotVisit]bool) (any, bool) {
	switch typed := value.(type) {
	case nil, bool, string, json.Number, int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64, float32, float64, semanticvalue.Value:
		return typed, true
	case map[string]any:
		if typed == nil {
			return typed, true
		}
		visit := evaluationSnapshotVisit{reflect.Map, reflect.ValueOf(typed).Pointer()}
		if seen[visit] {
			return nil, false
		}
		seen[visit] = true
		defer delete(seen, visit)
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			cloned, ok := snapshotEvaluationValue(item, seen)
			if !ok {
				return nil, false
			}
			out[key] = cloned
		}
		return out, true
	case []any:
		if typed == nil {
			return typed, true
		}
		visit := evaluationSnapshotVisit{reflect.Slice, reflect.ValueOf(typed).Pointer()}
		if seen[visit] {
			return nil, false
		}
		seen[visit] = true
		defer delete(seen, visit)
		out := make([]any, len(typed))
		for i, item := range typed {
			cloned, ok := snapshotEvaluationValue(item, seen)
			if !ok {
				return nil, false
			}
			out[i] = cloned
		}
		return out, true
	default:
		return nil, false
	}
}

type ValueExpressionOptions struct {
	AllowAgentEventContext bool
	DeclaredPolicy         map[string]any
	KnownPresence          []string
	AllowBareItem          bool
	ItemAlias              string
	AllowJoin              bool
	RequireBool            bool
	JoinResultType         runtimecontracts.CatalogTypeReference
	JoinContext            JoinContext
	EntityType             *runtimecontracts.ResolvedCatalogType
	PayloadType            *runtimecontracts.ResolvedCatalogType
	ItemType               *runtimecontracts.ResolvedCatalogType
	ResultType             *runtimecontracts.ResolvedCatalogType
	ResultOptional         bool
	StateWriteType         *runtimecontracts.ResolvedCatalogType
	AllowAccumulated       bool
}

// ValueResult preserves CEL optional absence without introducing null into the
// workflow value model. Omission-aware sinks consume Present; required sinks
// reject an absent result.
type ValueResult struct {
	value   any
	present bool
}

func (r ValueResult) Value() any    { return r.value }
func (r ValueResult) Present() bool { return r.present }

type JoinContext uint8

const (
	JoinContextArrival JoinContext = iota
	JoinContextFanOutDelivery
	JoinContextCountArrival
)

func ValidateValueExpression(expression string) error {
	return ValidateValueExpressionWithOptions(expression, ValueExpressionOptions{})
}

func ValidateValueExpressionWithOptions(expression string, opts ValueExpressionOptions) error {
	_, err := checkedValueExpression(expression, opts)
	return err
}

func checkedValueExpression(expression string, opts ValueExpressionOptions) (*cel.Ast, error) {
	compiled, _, err := prepareCheckedValueExpression(expression, opts)
	return compiled, err
}

func prepareCheckedValueExpression(expression string, opts ValueExpressionOptions) (*cel.Ast, cel.Program, error) {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return nil, nil, fmt.Errorf("workflow data expression is empty")
	}
	if err := validateAuthoredContextRoots(expression, opts); err != nil {
		return nil, nil, err
	}
	if expressionReferencesFanOutField(expression, "target") {
		return nil, nil, fmt.Errorf("fan_out.target is not a supported expression field")
	}
	if expressionReferencesFanOutField(expression, "identity") {
		return nil, nil, fmt.Errorf("fan_out.identity is not supported; use the declared fan_out identity expression directly through the item alias")
	}
	if expressionReferencesFanOutField(expression, "item") {
		return nil, nil, fmt.Errorf("fan_out.item is not a supported expression field")
	}
	if strings.TrimSpace(opts.ItemAlias) == "" && expressionReferencesFanOutField(expression, "index") {
		return nil, nil, fmt.Errorf("fan_out.index is only available inside fan_out.emit fields")
	}
	if !opts.AllowJoin && ExpressionReferencesRoot(expression, "join") {
		return nil, nil, fmt.Errorf("join.* is only available inside join completion and deadline outcomes")
	}
	if err := validateEventReferences(expression, opts.AllowAgentEventContext); err != nil {
		return nil, nil, err
	}
	if err := requireStructuralExpressionRoots(expression, opts); err != nil {
		return nil, nil, err
	}
	env, err := dataExpressionEnvForContext(opts)
	if err != nil {
		return nil, nil, err
	}
	compiled, err := compileValueExpression(env, RewriteLoopRoot(expression), opts)
	if err != nil {
		return nil, nil, err
	}
	// Optional absence and unreachable branches cannot exempt a program that CEL
	// cannot construct. Validation and execution share the exact numeric bindings.
	program, err := workflowProgram(env, compiled)
	if err != nil {
		return nil, nil, err
	}
	if opts.DeclaredPolicy != nil {
		if err := validateCheckedPolicyReferences(compiled, opts.DeclaredPolicy); err != nil {
			return nil, nil, err
		}
	}
	return compiled, program, nil
}

func compileValueExpression(env *cel.Env, expression string, opts ValueExpressionOptions) (*cel.Ast, error) {
	parsed, issues := env.Parse(expression)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	if opts.AllowJoin {
		if err := validateJoinAccesses(parsed, opts.JoinContext); err != nil {
			return nil, err
		}
	}
	compiled, issues := env.Check(parsed)
	if issues != nil && issues.Err() != nil {
		return nil, workflowExpressionCheckError(issues)
	}
	if err := validateLoopAccesses(compiled, opts); err != nil {
		return nil, err
	}
	typeChecked := compiled
	// Payload reads are structurally typed before this point. Other roots keep
	// their separately owned runtime value contracts until those grammars gain
	// exact types, so a dynamic result still receives the existing bool check at
	// evaluation.
	if opts.RequireBool && typeChecked.OutputType() != cel.BoolType && typeChecked.OutputType() != cel.DynType {
		return nil, fmt.Errorf("workflow expression must return bool, got %s", typeChecked.OutputType())
	}
	provider, err := newWorkflowStructuralTypeProvider(nil, opts)
	if err != nil {
		return nil, err
	}
	if err := validateWorkflowOptionalReads(typeChecked, provider); err != nil {
		return nil, err
	}
	if err := validateWorkflowNumericEvidence(typeChecked); err != nil {
		return nil, err
	}
	if err := validateWorkflowResultType(typeChecked, provider, opts); err != nil {
		return nil, err
	}
	return compiled, nil
}

func workflowExpressionCheckError(issues *cel.Issues) error {
	err := workflowNumericCheckError(issues.Err())
	for _, issue := range issues.Errors() {
		if strings.HasPrefix(issue.Message, "undeclared reference to ") {
			return fmt.Errorf("%w; expression slot: quote text or use a declared reference", err)
		}
	}
	return err
}

func validateJoinAccesses(compiled *cel.Ast, context JoinContext) error {
	if compiled == nil || compiled.NativeRep() == nil {
		return fmt.Errorf("workflow expression AST is unavailable")
	}
	allowed := make(map[string]struct{})
	if context == JoinContextFanOutDelivery {
		allowed["total"] = struct{}{}
		allowed["dispositions"] = struct{}{}
	} else {
		for _, field := range joinruntime.SupportedContextFields() {
			if context == JoinContextCountArrival && field == "missing" {
				continue
			}
			allowed[field] = struct{}{}
		}
	}
	root := celast.NavigateAST(compiled.NativeRep())
	var visit func(celast.NavigableExpr) error
	visit = func(expr celast.NavigableExpr) error {
		if context == JoinContextFanOutDelivery && expr.Kind() == celast.SelectKind {
			selection := expr.AsSelect()
			parent := selection.Operand()
			if parent.Kind() == celast.SelectKind {
				root := parent.AsSelect()
				operand := root.Operand()
				if operand.Kind() == celast.IdentKind && operand.AsIdent() == "join" && root.FieldName() == "dispositions" {
					switch strings.TrimSpace(selection.FieldName()) {
					case "succeeded", "dead_lettered", "no_route", "semantic_rejected", "canceled":
					default:
						return fmt.Errorf("unsupported join.dispositions.%s", selection.FieldName())
					}
				}
			}
		}
		if expr.Kind() == celast.IdentKind && expr.AsIdent() == "join" {
			parent, ok := expr.Parent()
			if !ok {
				return fmt.Errorf("join must be accessed as join.<field>")
			}
			switch parent.Kind() {
			case celast.SelectKind:
				selection := parent.AsSelect()
				if selection.Operand().ID() != expr.ID() {
					return fmt.Errorf("join must be accessed as join.<field>")
				}
				field := strings.TrimSpace(selection.FieldName())
				if _, ok := allowed[field]; !ok {
					return fmt.Errorf("unsupported join.%s", field)
				}
			case celast.CallKind:
				call := parent.AsCall()
				args := call.Args()
				if call.FunctionName() == "_[_]" && len(args) > 0 && args[0].ID() == expr.ID() {
					return fmt.Errorf("bracket access on join is unsupported; use join.<field>")
				}
				return fmt.Errorf("join must be accessed as join.<field>")
			default:
				return fmt.Errorf("join must be accessed as join.<field>")
			}
		}
		for _, child := range expr.Children() {
			if err := visit(child); err != nil {
				return err
			}
		}
		return nil
	}
	return visit(root)
}

func EvalValueExpression(expression string, ctx ValueContext) (any, error) {
	return EvalValueExpressionWithOptions(expression, ctx, ValueExpressionOptions{})
}

func EvalValueExpressionWithOptions(expression string, ctx ValueContext, opts ValueExpressionOptions) (any, error) {
	result, err := EvalValueResultWithOptions(expression, ctx, opts)
	if err != nil {
		return nil, err
	}
	if !result.Present() {
		return nil, fmt.Errorf("workflow expression produced absence for a non-omission-aware sink")
	}
	return result.Value(), nil
}

func EvalValueResultWithOptions(expression string, ctx ValueContext, opts ValueExpressionOptions) (ValueResult, error) {
	prepared, err := PrepareValueExpression(expression, opts)
	if err != nil {
		return ValueResult{}, err
	}
	return prepared.Eval(ctx)
}

// PreparedValueExpression retains only checked expression semantics. Ordinary
// Eval calls project fresh activations; an explicit ValueEvaluation may own one
// ordinal's projection, but the prepared expression retains no execution values.
type PreparedValueExpression struct {
	entityAccesses []entityExpressionAccess
	program        cel.Program
	allowBareItem  bool
	itemAlias      string
}

func PrepareValueExpression(expression string, opts ValueExpressionOptions) (*PreparedValueExpression, error) {
	normalized := strings.TrimSpace(expression)
	_, program, err := prepareCheckedValueExpression(normalized, opts)
	if err != nil {
		return nil, err
	}
	return &PreparedValueExpression{entityAccesses: entityExpressionAccesses(normalized), program: program, allowBareItem: opts.AllowBareItem, itemAlias: strings.TrimSpace(opts.ItemAlias)}, nil
}

func (p *PreparedValueExpression) Eval(ctx ValueContext) (ValueResult, error) {
	if p == nil || p.program == nil {
		return ValueResult{}, fmt.Errorf("workflow expression preparation is required")
	}
	if missing := missingEntityReferencesForAccesses(p.entityAccesses, ctx.Entity); len(missing) > 0 {
		return ValueResult{}, fmt.Errorf("entity field(s) unavailable in expression context: %s", strings.Join(missing, ", "))
	}
	var activationMap map[string]any
	if ctx.evaluation != nil {
		activationMap = ctx.evaluation.activation
	}
	if activationMap == nil {
		activation, err := ProjectCELValue(map[string]any{
			"state": ctx.Entity, "instance": ctx.PlatformEntity,
			"event": ctx.Event, "payload": ctx.Payload, "policy": ctx.Policy,
			"computed": ctx.Computed, "accumulated": ctx.Accumulated,
			"fan_out": ctx.FanOut, "join": ctx.Join, "_loop": ctx.Loop,
		})
		if err != nil {
			return ValueResult{}, err
		}
		activationMap = activation.(map[string]any)
		if ctx.evaluation != nil {
			ctx.evaluation.activation = activationMap
		}
	}
	if ctx.evaluation != nil {
		// Aliases belong to the individual program, not the shared activation.
		bindings := make(map[string]any, len(activationMap)+2)
		for key, value := range activationMap {
			bindings[key] = value
		}
		activationMap = bindings
	}
	fanOut, _ := activationMap["fan_out"].(map[string]any)
	if p.allowBareItem {
		activationMap["item"] = fanOut["item"]
	}
	if alias := p.itemAlias; alias != "" {
		activationMap[alias] = fanOut["item"]
	}
	out, _, err := p.program.Eval(activationMap)
	if err != nil {
		if zeroDivisor(out) {
			err = &ArithmeticFailure{err}
		}
		return ValueResult{}, err
	}
	return normalizeCELResult(out)
}

// ArithmeticFailure identifies a failed calculation, not a CEL preparation
// error, a missing binding, or an arbitrary error with the same message.
type ArithmeticFailure struct{ error }

func (e *ArithmeticFailure) Unwrap() error { return e.error }

// CEL keeps the zero-divisor errors private. Its Err.Is compares text, so
// compare the underlying identities returned by the integer operations instead.
var (
	divisionByZero = celtypes.Int(1).Divide(celtypes.IntZero).Value()
	modulusByZero  = celtypes.Int(1).Modulo(celtypes.IntZero).Value()
)

func zeroDivisor(value ref.Val) bool {
	failure, ok := value.(*celtypes.Err)
	return ok && (failure.Value() == divisionByZero || failure.Value() == modulusByZero)
}

func normalizeCELResult(value any) (ValueResult, error) {
	if optional, ok := value.(*celtypes.Optional); ok {
		if !optional.HasValue() {
			return ValueResult{}, nil
		}
		value = optional.GetValue()
	}
	projected, err := ProjectCELValue(value)
	if err != nil {
		if number, ok := value.(celtypes.Double); ok && (math.IsInf(float64(number), 0) || math.IsNaN(float64(number))) {
			err = &ArithmeticFailure{err}
		}
		return ValueResult{}, err
	}
	return ValueResult{value: projected, present: true}, nil
}

func ExpressionReferencesRoot(expression, root string) bool {
	expression = StripStringLiterals(strings.TrimSpace(expression))
	root = strings.TrimSpace(root)
	if expression == "" || root == "" {
		return false
	}
	for i := 0; i < len(expression); i++ {
		if !strings.HasPrefix(expression[i:], root) {
			continue
		}
		if i > 0 && isIdentifierPart(expression[i-1]) {
			continue
		}
		end := i + len(root)
		if end < len(expression) && isIdentifierPart(expression[end]) {
			continue
		}
		end = skipExpressionWhitespace(expression, end)
		if end < len(expression) && (expression[end] == '.' || expression[end] == '[') {
			return true
		}
	}
	return false
}

func ExpressionReferencesEntity(expression string) bool {
	return len(EntityReferences(expression)) > 0
}

func ExpressionReferencesFanOutFieldForValidation(expression, field string) bool {
	return expressionReferencesFanOutField(expression, field)
}

func expressionReferencesFanOutField(expression, field string) bool {
	expression = strings.TrimSpace(expression)
	field = strings.TrimSpace(field)
	if expression == "" || field == "" {
		return false
	}
	for i := 0; i < len(expression); i++ {
		switch expression[i] {
		case '\'', '"':
			next, ok := skipQuotedString(expression, i)
			if ok {
				i = next - 1
				continue
			}
		}
		if !strings.HasPrefix(expression[i:], "fan_out") {
			continue
		}
		if i > 0 && isIdentifierPart(expression[i-1]) {
			continue
		}
		pos := i + len("fan_out")
		if pos < len(expression) && isIdentifierPart(expression[pos]) {
			continue
		}
		pos = skipExpressionWhitespace(expression, pos)
		if pos >= len(expression) {
			continue
		}
		switch expression[pos] {
		case '.':
			pos = skipExpressionWhitespace(expression, pos+1)
			if strings.HasPrefix(expression[pos:], field) {
				end := pos + len(field)
				if end >= len(expression) || !isIdentifierPart(expression[end]) {
					return true
				}
			}
		case '[':
			pos = skipExpressionWhitespace(expression, pos+1)
			value, next, ok := readQuotedString(expression, pos)
			if !ok {
				continue
			}
			next = skipExpressionWhitespace(expression, next)
			if next < len(expression) && expression[next] == ']' && value == field {
				return true
			}
		}
	}
	return false
}

// RewriteLoopRoot preserves the public loop.* vocabulary while avoiding CEL's
// reserved loop keyword. It only rewrites outside string literals.
func RewriteLoopRoot(expression string) string {
	return rewriteOutsideStringLiterals(expression, func(segment string) string {
		return workflowExpressionLoopRootPattern.ReplaceAllString(segment, `_loop.`)
	})
}

func StripStringLiterals(expression string) string {
	if expression == "" {
		return ""
	}
	var out strings.Builder
	out.Grow(len(expression))
	inSingle := false
	inDouble := false
	escaped := false
	for i := 0; i < len(expression); i++ {
		ch := expression[i]
		if escaped {
			if inSingle || inDouble {
				out.WriteByte(' ')
			} else {
				out.WriteByte(ch)
			}
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			if inSingle || inDouble {
				out.WriteByte(' ')
			} else {
				out.WriteByte(ch)
			}
			continue
		}
		if ch == '"' && !inSingle {
			inDouble = !inDouble
			out.WriteByte(' ')
			continue
		}
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
			out.WriteByte(' ')
			continue
		}
		if inSingle || inDouble {
			out.WriteByte(' ')
			continue
		}
		out.WriteByte(ch)
	}
	return out.String()
}

func skipQuotedString(expression string, start int) (int, bool) {
	_, next, ok := readQuotedString(expression, start)
	return next, ok
}

func readQuotedString(expression string, start int) (string, int, bool) {
	if start < 0 || start >= len(expression) {
		return "", start, false
	}
	quote := expression[start]
	if quote != '\'' && quote != '"' {
		return "", start, false
	}
	var out strings.Builder
	escaped := false
	for i := start + 1; i < len(expression); i++ {
		ch := expression[i]
		if escaped {
			out.WriteByte(ch)
			escaped = false
			continue
		}
		if ch == '\\' {
			escaped = true
			continue
		}
		if ch == quote {
			return out.String(), i + 1, true
		}
		out.WriteByte(ch)
	}
	return "", len(expression), false
}

func skipExpressionWhitespace(expression string, pos int) int {
	for pos < len(expression) {
		switch expression[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

func isIdentifierPart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '_'
}

func isIdentifierStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		ch == '_'
}

func isRootReferenceStart(expression string, start int) bool {
	if start <= 0 {
		return true
	}
	for pos := start - 1; pos >= 0; pos-- {
		switch expression[pos] {
		case ' ', '\t', '\n', '\r':
			continue
		default:
			return !isIdentifierPart(expression[pos]) && expression[pos] != '.'
		}
	}
	return true
}

func PlatformEntityReferences(expression string) []string {
	expression = strings.TrimSpace(StripStringLiterals(expression))
	if expression == "" {
		return nil
	}
	matches := workflowExpressionPlatformEntityReferencePattern.FindAllStringSubmatch(expression, -1)
	out := make([]string, 0, len(matches))
	seen := map[string]struct{}{}
	for _, match := range matches {
		if len(match) < 3 {
			continue
		}
		ref := strings.TrimSpace(match[2])
		if ref == "" {
			continue
		}
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	return out
}

func EventReferences(expression string) []string {
	refs, _ := scanEventReferences(expression)
	return refs
}

func scanEventReferences(expression string) ([]string, []string) {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return nil, nil
	}
	out := []string{}
	invalid := []string{}
	seen := map[string]struct{}{}
	seenInvalid := map[string]struct{}{}
	addRef := func(ref string) {
		ref = strings.Trim(strings.TrimSpace(ref), ".")
		if ref == "" {
			return
		}
		if _, ok := seen[ref]; ok {
			return
		}
		seen[ref] = struct{}{}
		out = append(out, ref)
	}
	addInvalid := func(message string) {
		message = strings.TrimSpace(message)
		if message == "" {
			return
		}
		if _, ok := seenInvalid[message]; ok {
			return
		}
		seenInvalid[message] = struct{}{}
		invalid = append(invalid, message)
	}
	for pos := 0; pos < len(expression); {
		switch expression[pos] {
		case '\'', '"':
			next, ok := skipQuotedString(expression, pos)
			if ok {
				pos = next
				continue
			}
		}
		if !strings.HasPrefix(expression[pos:], events.EventContextRoot) {
			pos++
			continue
		}
		rootStart := pos
		rootEnd := pos + len(events.EventContextRoot)
		pos = rootEnd
		if !isRootReferenceStart(expression, rootStart) {
			continue
		}
		if rootEnd < len(expression) && isIdentifierPart(expression[rootEnd]) {
			continue
		}
		next := skipExpressionWhitespace(expression, rootEnd)
		if next >= len(expression) || (expression[next] != '.' && expression[next] != '[') {
			continue
		}
		ref, next, invalidMessage, ok := readEventReferenceAfterRoot(expression, next)
		if invalidMessage != "" {
			addInvalid(invalidMessage)
		}
		if ok {
			addRef(ref)
		}
		if next > pos {
			pos = next
		}
	}
	return out, invalid
}

func readEventReferenceAfterRoot(expression string, pos int) (string, int, string, bool) {
	segments := []string{}
	for {
		pos = skipExpressionWhitespace(expression, pos)
		if pos >= len(expression) {
			break
		}
		switch expression[pos] {
		case '.':
			pos = skipExpressionWhitespace(expression, pos+1)
			if pos >= len(expression) || !isIdentifierStart(expression[pos]) {
				return strings.Join(segments, "."), pos, "", len(segments) > 0
			}
			start := pos
			pos++
			for pos < len(expression) && isIdentifierPart(expression[pos]) {
				pos++
			}
			segments = append(segments, expression[start:pos])
		case '[':
			segment, next, invalid, ok := readEventBracketSegment(expression, pos)
			if invalid != "" {
				return "", next, invalid, false
			}
			if !ok {
				return strings.Join(segments, "."), next, "", len(segments) > 0
			}
			segments = append(segments, segment)
			pos = next
		default:
			return strings.Join(segments, "."), pos, "", len(segments) > 0
		}
	}
	return strings.Join(segments, "."), pos, "", len(segments) > 0
}

func readEventBracketSegment(expression string, pos int) (string, int, string, bool) {
	start := pos
	pos = skipExpressionWhitespace(expression, pos+1)
	if pos >= len(expression) {
		return "", len(expression), "event[...] field access is malformed", false
	}
	if expression[pos] != '\'' && expression[pos] != '"' {
		return "", skipBracketExpression(expression, start), "event[...] dynamic field access is unsupported on handler expression surfaces; use literal event field names so unsupported fields fail closed", false
	}
	value, next, ok := readQuotedString(expression, pos)
	if !ok {
		return "", len(expression), "event[...] field access is malformed", false
	}
	next = skipExpressionWhitespace(expression, next)
	if next >= len(expression) || expression[next] != ']' {
		return "", next, "event[...] field access is malformed", false
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return "", next + 1, `event[""] is not a supported handler event context field`, false
	}
	if strings.Contains(value, ".") {
		return "", next + 1, fmt.Sprintf("event[%q] is not a supported handler event context field; use dotted or nested bracket route fields instead", value), false
	}
	return value, next + 1, "", true
}

func skipBracketExpression(expression string, start int) int {
	if start < 0 || start >= len(expression) || expression[start] != '[' {
		return start
	}
	depth := 0
	for pos := start; pos < len(expression); pos++ {
		switch expression[pos] {
		case '\'', '"':
			next, ok := skipQuotedString(expression, pos)
			if ok {
				pos = next - 1
			}
		case '[':
			depth++
		case ']':
			depth--
			if depth <= 0 {
				return pos + 1
			}
		}
	}
	return len(expression)
}

func ValidateEventReferences(expression string) error {
	return validateEventReferences(expression, false)
}

func validateEventReferences(expression string, allowAgentContext bool) error {
	invalid := invalidEventReferences(expression, allowAgentContext)
	if len(invalid) == 0 {
		return nil
	}
	return fmt.Errorf("unsupported event context reference(s): %s", strings.Join(invalid, "; "))
}

func InvalidEventReferences(expression string) []string {
	return invalidEventReferences(expression, false)
}

func invalidEventReferences(expression string, allowAgentContext bool) []string {
	refs, invalid := scanEventReferences(expression)
	out := make([]string, 0, len(refs)+len(invalid))
	out = append(out, invalid...)
	for _, ref := range refs {
		if allowAgentContext && (ref == "at" || ref == "producer") {
			continue
		}
		if err := events.ValidateEventContextReference(ref); err != nil {
			out = append(out, err.Error())
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return out
}

func EntityReferenceField(ref string) string {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return ""
	}
	if idx := strings.IndexByte(ref, '.'); idx >= 0 {
		ref = ref[:idx]
	}
	return strings.TrimSpace(ref)
}

type CELProjectionError struct {
	Path        string
	Cause       error
	Remediation string
}

func (e *CELProjectionError) Error() string {
	if e == nil {
		return "workflow value projection failed"
	}
	message := fmt.Sprintf("workflow value projection failed at %s: %v", e.Path, e.Cause)
	if strings.TrimSpace(e.Remediation) != "" {
		message += "; " + strings.TrimSpace(e.Remediation)
	}
	return message
}

func (e *CELProjectionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// ProjectCELValue projects kind-bearing workflow carriers. Semantic values use
// ProjectSemanticValue instead of inferring execution intent from their Go DTO.
func ProjectCELValue(value any) (any, error) {
	return projectCELValue("$", value)
}

func projectCELValue(path string, value any) (any, error) {
	switch typed := value.(type) {
	case nil, bool, string:
		return typed, nil
	case celtypes.Null:
		return nil, nil
	case ref.Val:
		return projectCELValue(path, typed.Value())
	case []any:
		out := make([]any, 0, len(typed))
		for index, item := range typed {
			projected, err := projectCELValue(fmt.Sprintf("%s[%d]", path, index), item)
			if err != nil {
				return nil, err
			}
			out = append(out, projected)
		}
		return out, nil
	case []ref.Val:
		out := make([]any, 0, len(typed))
		for index, item := range typed {
			projected, err := projectCELValue(fmt.Sprintf("%s[%d]", path, index), item)
			if err != nil {
				return nil, err
			}
			out = append(out, projected)
		}
		return out, nil
	case map[ref.Val]ref.Val:
		return projectCELObject(path, typed)
	case map[string]any:
		out := make(map[string]any, len(typed))
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			item := typed[key]
			projected, err := projectCELValue(projectionChildPath(path, key), item)
			if err != nil {
				return nil, err
			}
			out[key] = projected
		}
		return out, nil
	case json.Number, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		number, err := canonicaljson.NormalizeRuntimeNumber(typed)
		if err != nil {
			return nil, projectionNumberError(path, err)
		}
		return number, nil
	case semanticvalue.Value:
		return projectSemanticValue(path, typed)
	default:
		return typed, nil
	}
}

func projectCELObject(path string, value map[ref.Val]ref.Val) (map[string]any, error) {
	out := make(map[string]any, len(value))
	for key, item := range value {
		projectedKey, err := projectCELValue(path+".<key>", key)
		if err != nil {
			return nil, err
		}
		name, ok := projectedKey.(string)
		if !ok {
			return nil, &CELProjectionError{Path: path + ".<key>", Cause: fmt.Errorf("object keys must be text, got %T", projectedKey)}
		}
		if _, exists := out[name]; exists {
			return nil, &CELProjectionError{Path: path + ".<key>", Cause: fmt.Errorf("duplicate object key %q", name)}
		}
		projected, err := projectCELValue(projectionChildPath(path, name), item)
		if err != nil {
			return nil, err
		}
		out[name] = projected
	}
	return out, nil
}

// ProjectSemanticValue gives admitted JSON values canonical execution kinds.
// Semantic numbers carry a value, not authored int/double intent.
func ProjectSemanticValue(value semanticvalue.Value) (any, error) {
	return projectSemanticValue("$", value)
}

func projectSemanticValue(path string, value semanticvalue.Value) (any, error) {
	switch value.Kind() {
	case semanticvalue.KindNumber:
		number, _ := value.Number()
		number, err := canonicaljson.NormalizeNumber(number)
		if err != nil {
			return nil, projectionNumberError(path, err)
		}
		if math.Trunc(number) == number {
			return int64(number), nil
		}
		return number, nil
	case semanticvalue.KindArray:
		out := make([]any, value.Len())
		for index := range out {
			item, _ := value.At(index)
			projected, err := projectSemanticValue(fmt.Sprintf("%s[%d]", path, index), item)
			if err != nil {
				return nil, err
			}
			out[index] = projected
		}
		return out, nil
	case semanticvalue.KindObject:
		out := make(map[string]any, value.Len())
		for _, member := range value.Members() {
			projected, err := projectSemanticValue(projectionChildPath(path, member.Name), member.Value)
			if err != nil {
				return nil, err
			}
			out[member.Name] = projected
		}
		return out, nil
	default:
		return value.Interface(), nil
	}
}

func projectionNumberError(path string, err error) error {
	projection := &CELProjectionError{Path: path, Cause: err}
	if semanticvalue.IsNumberError(err, semanticvalue.NumberOutsideSafeRange) {
		projection.Remediation = "declare the field as string when exact integers exceed the I-JSON safe range"
	}
	var admission *canonicaljson.AdmissionError
	if errors.As(err, &admission) && semanticvalue.IsNumberError(admission, semanticvalue.NumberOutsideSafeRange) {
		projection.Remediation = "declare the field as string when exact integers exceed the I-JSON safe range"
	}
	return projection
}

func projectionChildPath(parent, key string) string {
	if projectionIdentifier(key) {
		return parent + "." + key
	}
	return fmt.Sprintf("%s[%q]", parent, key)
}

func projectionIdentifier(value string) bool {
	for index, r := range value {
		if index == 0 && !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
		if index > 0 && !(r == '_' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9') {
			return false
		}
	}
	return value != ""
}

func dataExpressionEnvForContext(opts ValueExpressionOptions) (*cel.Env, error) {
	return newDataExpressionEnv(opts.AllowBareItem, strings.TrimSpace(opts.ItemAlias), opts)
}

func requireStructuralExpressionRoots(expression string, opts ValueExpressionOptions) error {
	if len(entityExpressionAccesses(expression)) > 0 && (opts.EntityType == nil || opts.EntityType.Kind == runtimecontracts.CatalogTypeDynamic) {
		return fmt.Errorf("workflow expression reads entity without an exact structural schema")
	}
	if ExpressionReferencesRoot(expression, "payload") {
		if opts.PayloadType == nil || opts.PayloadType.Kind == runtimecontracts.CatalogTypeDynamic {
			return fmt.Errorf("workflow expression %q reads payload without an exact structural schema", expression)
		}
	}
	return nil
}

func newDataExpressionEnv(allowBareItem bool, itemAlias string, opts ValueExpressionOptions) (*cel.Env, error) {
	variables := []cel.EnvOption{
		cel.Variable("event", cel.DynType),
		cel.Variable("policy", cel.DynType),
		cel.Variable("computed", cel.DynType),
		cel.Variable("fan_out", cel.DynType),
		cel.Function("count_ge",
			cel.Overload(
				"count_ge_dyn_dyn",
				[]*cel.Type{cel.DynType, cel.DynType},
				cel.IntType,
				cel.FunctionBinding(workflowCountGE),
			),
		),
		cel.Function(runtimecontracts.R2FormatFunction,
			cel.Overload("swarm_r2_format_dyn", []*cel.Type{cel.DynType}, cel.StringType,
				cel.UnaryBinding(formatR2InterpolationValue)),
		),
	}
	variables = append(variables, workflowNumericEnvOptions()...)
	base, err := newWorkflowExpressionEnv(append(variables, cel.OptionalTypes())...)
	if err != nil {
		return nil, err
	}
	provider, err := newWorkflowStructuralTypeProvider(base.CELTypeProvider(), opts)
	if err != nil {
		return nil, err
	}
	for _, root := range []string{"state", "instance", "join", "_loop"} {
		rootType, ok := provider.rootType(root)
		if !ok {
			rootType = cel.DynType
		}
		base, err = base.Extend(cel.CustomTypeProvider(provider), cel.Variable(root, rootType))
		if err != nil {
			return nil, err
		}
	}
	if payloadType, ok := provider.rootType("payload"); ok {
		base, err = base.Extend(cel.CustomTypeProvider(provider), cel.Variable("payload", payloadType))
		if err != nil {
			return nil, err
		}
	}
	if itemType, ok := provider.rootType("item"); ok {
		itemName := "item"
		if itemAlias != "" {
			itemName = itemAlias
		}
		base, err = base.Extend(cel.CustomTypeProvider(provider), cel.Variable(itemName, itemType))
		if err != nil {
			return nil, err
		}
	}
	return base, nil
}

func formatR2InterpolationValue(value ref.Val) ref.Val {
	projected, err := ProjectCELValue(value)
	if err != nil {
		return celtypes.NewErr("interpolation value: %v", err)
	}
	if text, ok := projected.(string); ok {
		return celtypes.String(text)
	}
	encoded, err := canonicaljson.Bytes(projected)
	if err != nil {
		return celtypes.NewErr("interpolation value: %v", err)
	}
	return celtypes.String(encoded)
}

func workflowCountGE(args ...ref.Val) ref.Val {
	if len(args) != 2 {
		return celtypes.NewErr("count_ge expects 2 arguments")
	}
	thresholdValue, err := ProjectCELValue(args[1])
	if err != nil {
		return celtypes.NewErr("count_ge threshold: %v", err)
	}
	threshold, ok := workflowNumericValue(thresholdValue)
	if !ok {
		return celtypes.NewErr("count_ge threshold must be numeric")
	}
	projectedValues, err := ProjectCELValue(args[0])
	if err != nil {
		return celtypes.NewErr("count_ge values: %v", err)
	}
	values, ok := projectedValues.([]any)
	if !ok {
		return celtypes.NewErr("count_ge values must be a list")
	}
	count := int64(0)
	for _, value := range values {
		if number, numeric := workflowNumericValue(value); numeric && number >= threshold {
			count++
		}
	}
	return celtypes.Int(count)
}

func workflowNumericValue(value any) (float64, bool) {
	switch typed := value.(type) {
	case int:
		return float64(typed), true
	case int64:
		return float64(typed), true
	case float64:
		return typed, true
	case float32:
		return float64(typed), true
	default:
		return 0, false
	}
}

func rewriteOutsideStringLiterals(expression string, rewrite func(string) string) string {
	if expression == "" || rewrite == nil {
		return expression
	}
	var out strings.Builder
	segmentStart := 0
	inSingle := false
	inDouble := false
	for i := 0; i < len(expression); i++ {
		ch := expression[i]
		if ch == '\\' && i+1 < len(expression) {
			i++
			continue
		}
		if ch == '"' && !inSingle {
			if !inDouble {
				out.WriteString(rewrite(expression[segmentStart:i]))
				segmentStart = i
				inDouble = true
				continue
			}
			inDouble = false
			i++
			out.WriteString(expression[segmentStart:i])
			segmentStart = i
			i--
			continue
		}
		if ch == '\'' && !inDouble {
			if !inSingle {
				out.WriteString(rewrite(expression[segmentStart:i]))
				segmentStart = i
				inSingle = true
				continue
			}
			inSingle = false
			i++
			out.WriteString(expression[segmentStart:i])
			segmentStart = i
			i--
			continue
		}
	}
	if segmentStart < len(expression) {
		if inSingle || inDouble {
			out.WriteString(expression[segmentStart:])
		} else {
			out.WriteString(rewrite(expression[segmentStart:]))
		}
	}
	if segmentStart == 0 && out.Len() == 0 {
		return rewrite(expression)
	}
	return out.String()
}

func lookupPath(source map[string]any, path string) (any, bool) {
	path = strings.TrimSpace(path)
	if len(source) == 0 || path == "" {
		return nil, false
	}
	current := any(cloneStringAnyMap(source))
	for _, segment := range strings.Split(path, ".") {
		segment = strings.TrimSpace(segment)
		object, ok := current.(map[string]any)
		if !ok || segment == "" {
			return nil, false
		}
		current, ok = object[segment]
		if !ok {
			return nil, false
		}
	}
	return current, current != nil
}

func cloneStringAnyMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for key, value := range in {
		out[key] = cloneValue(value)
	}
	return out
}

func cloneValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, item := range typed {
			out[key] = cloneValue(item)
		}
		return out
	case []any:
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			out = append(out, cloneValue(item))
		}
		return out
	case []string:
		out := make([]any, 0, len(typed))
		for _, item := range typed {
			out = append(out, item)
		}
		return out
	default:
		return typed
	}
}
