package runforkexecution

import (
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/tools/go/packages"
)

// F33 is an active-build compiler fence, not a general taint framework. It
// checks writes to the fork ownership carriers and intraprocedural propagation
// of raw event receiver projections into those carriers. It does not prove SQL
// semantics, reflection/unsafe, opaque cross-function string flow, or the
// correctness of an approved same-count write; the behavioral matrix does that.
func TestSelectedForkReceiverOwnershipBoundary(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	patterns := []string{
		"./internal/runtime/runforkreadiness",
		"./internal/runtime/runfork", "./internal/runtime/runforkexecution",
		"./internal/runtime/manager", "./internal/runtime/bus", "./internal/runtime/pipeline",
		"./internal/store/internal/backend/runforkpersistence", "./internal/store/internal/runtimepersistence",
	}
	loaded, err := packages.Load(&packages.Config{Dir: root, Tests: false,
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles |
			packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo | packages.NeedImports,
	}, patterns...)
	if err != nil {
		t.Fatal(err)
	}
	if packages.PrintErrors(loaded) != 0 || len(loaded) != len(patterns) {
		t.Fatal("receiver ownership guard requires all audited packages to compiler-resolve")
	}
	imports := recipientBoundaryImports{}
	packages.Visit(loaded, func(pkg *packages.Package) bool {
		if pkg.Types != nil {
			imports[pkg.PkgPath] = pkg.Types
		}
		return true
	}, nil)
	var findings []recipientBoundaryFinding
	for _, pkg := range loaded {
		for _, file := range pkg.Syntax {
			findings = append(findings, receiverOwnershipCollect(pkg.Types, pkg.TypesInfo, pkg.Fset, file)...)
		}
	}
	t.Run("production", func(t *testing.T) {
		if problems := recipientBoundaryProblems(findings, receiverOwnershipAllowances(), true); len(problems) != 0 {
			t.Fatalf("fork receiver ownership escaped its semantic owners:\n%s", strings.Join(problems, "\n"))
		}
	})
	t.Run("hostile", func(t *testing.T) { receiverOwnershipHostile(t, imports) })
}

func receiverOwnershipAllowances() map[string]recipientBoundaryAllowance {
	const model = "write:runtime/runfork."
	const backend = "store/internal/backend/runforkpersistence::"
	const metadata = "write:store/internal/backend/runforkpersistence.runForkEntityMetadata."
	return map[string]recipientBoundaryAllowance{
		"runtime/runfork::projectWorkflowTimerRecordOwnership/" + model + "EntityIdentity.EntityID":                                                     {1, "compare canonical source ownership before shared primitive timer projection"},
		"runtime/runfork::projectWorkflowTimerRecordOwnership/" + model + "EntityIdentity.FlowInstance":                                                 {1, "compare canonical source ownership before shared primitive timer projection"},
		backend + "projectRunForkStageEntry/" + model + "EntityIdentity.EntityID":                                                                       {1, "compare validated ProjectEntityOwnership source with the canonical root before remapping retained stage-entry evidence"},
		backend + "projectRunForkStageEntry/" + model + "EntityIdentity.FlowInstance":                                                                   {1, "compare validated ProjectEntityOwnership source with the canonical root before remapping retained stage-entry evidence"},
		backend + "projectRunForkJoinReference/" + model + "EntityIdentity.EntityID":                                                                    {1, "compare canonical source ownership after stage-entry admission to select only the root declaration scope"},
		backend + "projectRunForkJoinReference/" + model + "EntityIdentity.FlowInstance":                                                                {1, "compare canonical source ownership after stage-entry admission to select only the root declaration scope"},
		"runtime/runfork::ProjectEntityOwnership/" + model + "EntityIdentity.EntityID":                                                                  {2, "validate source coordinate, then remap only the canonical root"},
		"runtime/runfork::ProjectEntityOwnership/" + model + "EntityIdentity.FlowInstance":                                                              {2, "validate source coordinate, then remap only the canonical root"},
		"runtime/runforkreadiness::selectedContractReadinessState/" + model + "RunForkSelectedContractWorkflowState.EntityID":                           {1, "copy exact fixed-revision receiving entity"},
		"runtime/runforkreadiness::selectedContractReadinessState/" + model + "RunForkSelectedContractWorkflowState.EntityType":                         {1, "copy validated metadata type, not authored fields"},
		"runtime/runforkreadiness::selectedContractReadinessState/" + model + "RunForkSelectedContractWorkflowState.FlowID":                             {1, "selected declaration corroborated against receiving metadata"},
		"runtime/runforkreadiness::selectedContractReadinessState/" + model + "RunForkSelectedContractWorkflowState.AddressKind":                        {2, "closed root versus exact receiving address"},
		"runtime/runforkreadiness::selectedContractReadinessState/" + model + "RunForkSelectedContractWorkflowState.Route":                              {1, "exact route composed from fixed metadata and selected semantic scope"},
		backend + "loadRunForkEntityStates/" + model + "RunForkEntityState.EntityID":                                                                    {1, "reconstruct entity identity from revisioned mutation group"},
		backend + "attachRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkEntityState.MaterializationMetadata":                             {2, "clear caller-supplied metadata before attaching the unique fixed-revision owner"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Owner":                          {1, "canonical fixed-revision metadata owner"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Source":                         {1, "entity metadata is the only materialization source"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.FlowInstance":                   {1, "validated unique fixed-revision metadata flow"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.EntityType":                     {1, "validated unique fixed-revision metadata type"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Slug":                           {1, "fixed-revision presentation metadata, not event payload"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Name":                           {1, "fixed-revision presentation metadata, not event payload"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.FlowConfig":                     {1, "defensive copy of the exact config envelope captured with entity metadata at the selected revision; no live read or route-derived business key"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.InitialMaterialization":         {1, "retain the immutable constructor receipt paired with fixed-revision metadata; the canonical decoder validates initial values and ancestry independently of readiness"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.HistoricalConstruction":         {1, "retain the captured historical-construction classification from fixed-revision evidence, never infer it from native absence"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.ParentInstance":                 {1, "retain the exact captured parent coordinate from the fixed-revision metadata owner"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.InstanceKey":                    {1, "retain the exact captured constructor key from the fixed-revision metadata owner"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.StageDefined":                   {1, "copy exact constructed stage-topology evidence from the fixed revision"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Life":                           {1, "copy exact validated life from fixed-revision metadata; constructed life is positive and imported state has none"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.FlowTemplate":                   {1, "copy validated constructor declaration, never infer from the event receiver"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Mode":                           {1, "copy closed constructed mode from the paired fixed-revision header"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.Status":                         {1, "copy exact lifecycle status with termination consistency checked"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.CreatedAt":                      {1, "retain original construction clock from the fixed-revision header"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.UpdatedAt":                      {1, "retain the fixed-revision update clock, not the live source row"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.TerminatedAt":                   {1, "retain exact terminal evidence corroborated against header status"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.EnteredStateAt":                 {1, "retain the constructed stage-entry clock from the paired revision"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.DataCreatedAt":                  {1, "retain the independently validated authored-data creation clock from fixed-revision metadata, not the lifecycle or live source clock"},
		backend + "loadRunForkMaterializedEntitySnapshotMetadata/" + model + "RunForkMaterializedEntitySnapshotMetadata.DataUpdatedAt":                  {1, "retain the independently validated authored-data update clock from fixed-revision metadata, not the lifecycle or live source clock"},
		backend + "loadExactRunForkMaterialization/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.FlowInstance":                  {1, "compare the canonical ProjectEntityOwnership result against exact persisted fork materialization for idempotent reuse"},
		backend + "materializeRunForkForSelectedContractExecution/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.PreparedHeader": {1, "attach the validated selected historical header before the named atomic materialization operation; no handler construction"},
		backend + "materializeRunForkForSelectedContractExecution/" + metadata + "RemovedArrivalRefs":                                                   {1, "carry only exact child references admitted by projectRunForkRemovedArrivalRefs into both dependent-state projections; never derive receiving ownership"},
		backend + "loadRunForkEntityMetadata/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.FlowInstance":                        {1, "validated unique plan metadata into SQL materialization adapter"},
		backend + "loadRunForkEntityMetadata/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.EntityType":                          {1, "validated unique plan metadata into SQL materialization adapter"},
		backend + "loadRunForkEntityMetadata/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.Slug":                                {1, "copy presentation metadata into SQL adapter"},
		backend + "loadRunForkEntityMetadata/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.Name":                                {1, "copy presentation metadata into SQL adapter"},
		backend + "materializeRunForkEntityState/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.FlowInstance":                    {1, "consume canonical ProjectEntityOwnership result; no receiver-based rehoming"},
	}
}

func receiverOwnershipType(typ types.Type) string {
	if typ == nil {
		return ""
	}
	typ = types.Unalias(typ)
	if pointer, ok := typ.(*types.Pointer); ok {
		typ = types.Unalias(pointer.Elem())
	}
	named, ok := typ.(*types.Named)
	if !ok || named.Obj().Pkg() == nil {
		return ""
	}
	return strings.TrimPrefix(named.Obj().Pkg().Path(), recipientBoundaryModule) + "." + named.Obj().Name()
}

func receiverOwnershipField(typ types.Type, field string) bool {
	switch receiverOwnershipType(typ) {
	case "runtime/runfork.RunForkMaterializedEntitySnapshotMetadata", "store/internal/backend/runforkpersistence.runForkEntityMetadata":
		return true
	case "runtime/runfork.RunForkEntityState":
		return field == "EntityID" || field == "MaterializationMetadata"
	case "runtime/runfork.RunForkSelectedContractWorkflowState":
		return field == "EntityID" || field == "EntityType" || field == "FlowID" || field == "Route" || field == "AddressKind"
	case "runtime/runfork.EntityIdentity":
		return true
	}
	return false
}

func receiverOwnershipCarrier(typ types.Type) bool {
	return receiverOwnershipType(typ) == "runtime/runfork.RunForkSelectedContractSourceEvent"
}

func receiverOwnershipRecord(typ types.Type) bool {
	switch receiverOwnershipType(typ) {
	case "runtime/runfork.RunForkMaterializedEntitySnapshotMetadata", "store/internal/backend/runforkpersistence.runForkEntityMetadata",
		"runtime/runfork.RunForkEntityState", "runtime/runfork.RunForkSelectedContractWorkflowState", "runtime/runfork.EntityIdentity":
		return true
	}
	return false
}

func receiverOwnershipNestedField(expr ast.Expr, info *types.Info) bool {
	selected, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if selection := info.Selections[selected]; selection != nil && receiverOwnershipField(selection.Recv(), selection.Obj().Name()) {
		return true
	}
	return receiverOwnershipNestedField(selected.X, info)
}

func receiverOwnershipRawProjection(selection *types.Selection) bool {
	if selection == nil {
		return false
	}
	switch receiverOwnershipType(selection.Recv()) {
	case "events.Event", "events.EventEnvelope", "store/internal/backend/runforkpersistence.runForkRevisionEvent":
		switch selection.Obj().Name() {
		case "EntityID", "FlowInstance", "Target", "TargetRoute", "TargetSet":
			return true
		}
	}
	return false
}

func receiverOwnershipRawExpr(expr ast.Expr, info *types.Info, aliases map[types.Object]bool) bool {
	if expr == nil {
		return false
	}
	found := false
	ast.Inspect(expr, func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.SelectorExpr:
			found = found || receiverOwnershipRawProjection(info.Selections[n])
		case *ast.Ident:
			found = found || aliases[info.ObjectOf(n)]
		}
		return !found
	})
	return found
}

func receiverOwnershipCollect(pkg *types.Package, info *types.Info, fset *token.FileSet, file *ast.File) []recipientBoundaryFinding {
	var findings []recipientBoundaryFinding
	for _, declaration := range file.Decls {
		scope := recipientBoundaryScope(pkg, info, declaration)
		add := func(n ast.Node, kind string) {
			findings = append(findings, recipientBoundaryFinding{Scope: scope, Kind: kind, Site: fset.Position(n.Pos()).String()})
		}
		// A small, monotone, local dependency closure catches arbitrary aliases,
		// including aliases introduced before their dependency is inspected.
		aliases := map[types.Object]bool{}
		changed := true
		for changed {
			changed = false
			bind := func(left ast.Expr, right ast.Expr) {
				id, ok := left.(*ast.Ident)
				if !ok {
					return
				}
				object := info.ObjectOf(id)
				if object != nil && !aliases[object] && receiverOwnershipRawExpr(right, info, aliases) {
					aliases[object], changed = true, true
				}
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.AssignStmt:
					if len(n.Lhs) == len(n.Rhs) {
						for i := range n.Lhs {
							bind(n.Lhs[i], n.Rhs[i])
						}
					}
				case *ast.ValueSpec:
					if len(n.Names) == len(n.Values) {
						for i := range n.Names {
							bind(n.Names[i], n.Values[i])
						}
					}
				}
				return true
			})
		}
		write := func(node ast.Node, typ types.Type, field string, value ast.Expr) {
			if receiverOwnershipField(typ, field) {
				add(node, "write:"+receiverOwnershipType(typ)+"."+field)
				if receiverOwnershipRawExpr(value, info, aliases) {
					add(node, "event_receiver_projection_to_owner")
				}
			}
			if receiverOwnershipCarrier(typ) && receiverOwnershipRawExpr(value, info, aliases) {
				add(node, "event_receiver_projection_to_source_carrier")
			}
		}
		ast.Inspect(declaration, func(node ast.Node) bool {
			switch n := node.(type) {
			case *ast.CompositeLit:
				structure, ok := info.TypeOf(n).Underlying().(*types.Struct)
				if !ok {
					break
				}
				for i, element := range n.Elts {
					if pair, ok := element.(*ast.KeyValueExpr); ok {
						if field, ok := pair.Key.(*ast.Ident); ok {
							write(pair, info.TypeOf(n), field.Name, pair.Value)
						}
					} else if i < structure.NumFields() {
						write(element, info.TypeOf(n), structure.Field(i).Name(), element)
					}
				}
			case *ast.AssignStmt:
				for i, left := range n.Lhs {
					if selected, ok := left.(*ast.SelectorExpr); ok {
						if selection := info.Selections[selected]; selection != nil {
							var value ast.Expr
							if len(n.Lhs) == len(n.Rhs) {
								value = n.Rhs[i]
							}
							write(left, selection.Recv(), selection.Obj().Name(), value)
							if receiverOwnershipNestedField(selected.X, info) {
								add(left, "nested_ownership_field_write")
							}
						}
					}
				}
			case *ast.UnaryExpr:
				if n.Op == token.AND && receiverOwnershipNestedField(n.X, info) {
					add(n, "ownership_field_address_escape")
				}
			case *ast.CallExpr:
				if info.Types[n.Fun].IsType() && len(n.Args) == 1 &&
					(receiverOwnershipRecord(info.TypeOf(n)) || receiverOwnershipRecord(info.TypeOf(n.Args[0]))) &&
					!types.Identical(info.TypeOf(n), info.TypeOf(n.Args[0])) {
					add(n, "ownership_representation_conversion")
				}
			case *ast.TypeSpec:
				if obj := info.Defs[n.Name]; obj != nil && receiverOwnershipCarrier(obj.Type()) {
					structure := obj.Type().Underlying().(*types.Struct)
					// Publication carriers retain original facts. The route remains
					// a typed delivery owned by the canonical fixed-cut projection.
					allowed := map[string]bool{"SourceEventID": true, "EventName": true, "ExecutionMode": true, "Scope": true, "RoutingSource": true, "Payload": true}
					for i := 0; i < structure.NumFields(); i++ {
						if field := structure.Field(i); field.Name() == "InputPublication" && receiverOwnershipType(field.Type()) == "runtime/runfork.InputPublication" {
							continue
						}
						if field := structure.Field(i); field.Name() == "JoinContinuation" && receiverOwnershipType(field.Type()) == "runtime/genericschedule.JoinContinuation" {
							continue
						}
						if field := structure.Field(i); field.Name() == "JoinRoute" && receiverOwnershipType(field.Type()) == "events.DeliveryRoute" {
							continue
						}
						if field := structure.Field(i); field.Name() == "PublishedActivityResult" && receiverOwnershipType(field.Type()) == "runtime/activityresult.PublishedContinuation" {
							continue
						}
						if field := structure.Field(i); field.Name() == "ContinuedRecipientRoutes" {
							if slice, ok := field.Type().(*types.Slice); ok && receiverOwnershipType(slice.Elem()) == "events.DeliveryRoute" {
								continue
							}
						}
						if field := structure.Field(i); field.Name() == "ContinuedReplyRequests" {
							if slice, ok := field.Type().(*types.Slice); ok && receiverOwnershipType(slice.Elem()) == "runtime/replycontext.Record" {
								continue
							}
						}
						if field := structure.Field(i); field.Name() == "ContinuedReplyReturn" {
							if pointer, ok := field.Type().(*types.Pointer); ok && receiverOwnershipType(pointer.Elem()) == "runtime/replycontext.Record" {
								continue
							}
						}
						// A yes or no names no receiver.
						if field := structure.Field(i); field.Name() == "AskedAgain" && types.Identical(field.Type(), types.Typ[types.Bool]) {
							continue
						}
						if !allowed[structure.Field(i).Name()] {
							add(n, "competing_source_carrier_field:"+structure.Field(i).Name())
						}
					}
				}
			}
			return true
		})
	}
	return findings
}

func receiverOwnershipHostile(t *testing.T, imports recipientBoundaryImports) {
	t.Helper()
	for _, fixture := range []struct {
		name, pkg, file, source string
		want                    []string
	}{
		{"arbitrary_names_and_aliases", "runtime/runforkexecution", "workflow_state_projection.go", `package runforkexecution
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
type alias = f.RunForkMaterializedEntitySnapshotMetadata
func obscure(a e.Event, b *alias, c *f.RunForkSelectedContractWorkflowState) {
 z := a.FlowInstance(); q := z; b.FlowInstance = q; c.EntityID = a.EntityID()
 _ = &c.EntityID
}
`, []string{"obscure/write:", "event_receiver_projection_to_owner", "ownership_field_address_escape"}},
		{"approved_function_not_universal_authority", "runtime/runforkexecution", "workflow_state_projection.go", `package runforkexecution
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
func selectedContractReadinessState(z e.Event) f.RunForkSelectedContractWorkflowState {
 return f.RunForkSelectedContractWorkflowState{EntityID: z.EntityID()}
}
`, []string{"selectedContractReadinessState/event_receiver_projection_to_owner"}},
		{"approved_file_does_not_authorize_reconstruction", "store/internal/backend/runforkpersistence", "run_fork_entity_snapshot_metadata.go", `package runforkpersistence
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
func surprise(a e.Event) f.RunForkMaterializedEntitySnapshotMetadata {
 return f.RunForkMaterializedEntitySnapshotMetadata{FlowInstance: a.FlowInstance(), EntityType: "invented"}
}
`, []string{"surprise/write:", "event_receiver_projection_to_owner"}},
		{"removed_arrival_refs_do_not_authorize_other_writers", "store/internal/backend/runforkpersistence", "run_fork_selected_contract_materialization_owner.go", `package runforkpersistence
type runForkEntityMetadata struct { RemovedArrivalRefs bool }
func alternate(p *runForkEntityMetadata) { p.RemovedArrivalRefs = true }
`, []string{"alternate/write:store/internal/backend/runforkpersistence.runForkEntityMetadata.RemovedArrivalRefs"}},
		{"data_clocks_have_only_the_fixed_revision_owner", "store/internal/backend/runforkpersistence", "run_fork_entity_snapshot_metadata.go", `package runforkpersistence
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; "time")
func surpriseClock(at *time.Time) f.RunForkMaterializedEntitySnapshotMetadata {
 return f.RunForkMaterializedEntitySnapshotMetadata{Life: 1, DataCreatedAt: at, DataUpdatedAt: at}
}
`, []string{"surpriseClock/write:runtime/runfork.RunForkMaterializedEntitySnapshotMetadata.Life", "surpriseClock/write:runtime/runfork.RunForkMaterializedEntitySnapshotMetadata.DataCreatedAt", "surpriseClock/write:runtime/runfork.RunForkMaterializedEntitySnapshotMetadata.DataUpdatedAt"}},
		{"captured_life_cannot_be_reconstructed_from_receiver", "store/internal/backend/runforkpersistence", "run_fork_entity_snapshot_metadata.go", `package runforkpersistence
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
func loadRunForkMaterializedEntitySnapshotMetadata(q e.Event) f.RunForkMaterializedEntitySnapshotMetadata {
 return f.RunForkMaterializedEntitySnapshotMetadata{Life: int64(len(q.EntityID()))}
}
`, []string{"loadRunForkMaterializedEntitySnapshotMetadata/event_receiver_projection_to_owner"}},
		{"source_carrier_reconstruction", "runtime/runforkexecution", "recipient_planning.go", `package runforkexecution
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
func unexpected(a e.Event) f.RunForkSelectedContractSourceEvent {
 b, _ := e.NewRootRoutingSource(a.EntityID())
 return f.RunForkSelectedContractSourceEvent{RoutingSource: b, Scope: a.FlowInstance()}
}
`, []string{"event_receiver_projection_to_source_carrier"}},
		{"historical_receiver_projection_is_not_metadata", "store/internal/backend/runforkpersistence", "run_fork_entity_snapshot_metadata.go", `package runforkpersistence
import f "github.com/division-sh/swarm/internal/runtime/runfork"
type runForkRevisionEvent struct { EntityID, FlowInstance string }
func loadRunForkMaterializedEntitySnapshotMetadata(q runForkRevisionEvent) f.RunForkMaterializedEntitySnapshotMetadata {
 var renamed = q.FlowInstance
 return f.RunForkMaterializedEntitySnapshotMetadata{FlowInstance: renamed}
}
`, []string{"loadRunForkMaterializedEntitySnapshotMetadata/event_receiver_projection_to_owner"}},
		{"captured_construction_fields_cannot_be_reconstructed", "store/internal/backend/runforkpersistence", "run_fork_entity_snapshot_metadata.go", `package runforkpersistence
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
func loadRunForkMaterializedEntitySnapshotMetadata(q e.Event) f.RunForkMaterializedEntitySnapshotMetadata {
 return f.RunForkMaterializedEntitySnapshotMetadata{ParentInstance: q.FlowInstance(), InstanceKey: q.EntityID(), InitialMaterialization: []byte(q.EntityID()), HistoricalConstruction: &f.RunForkCapturedHistoricalConstruction{SourceRunID: q.EntityID()}}
}
`, []string{"loadRunForkMaterializedEntitySnapshotMetadata/event_receiver_projection_to_owner"}},
		{"nested_route_and_defined_type", "runtime/runforkexecution", "workflow_state_projection.go", `package runforkexecution
import f "github.com/division-sh/swarm/internal/runtime/runfork"
type disguised f.RunForkSelectedContractWorkflowState
func unrelated(p *f.RunForkSelectedContractWorkflowState) {
 p.Route.InstancePath = "foreign/path"
 q := (*disguised)(p); q.EntityID = "foreign"
}
`, []string{"nested_ownership_field_write", "ownership_representation_conversion"}},
		{"unkeyed_identity_reconstruction", "runtime/runfork", "entity_ownership.go", `package runfork
type EntityIdentity struct { EntityID, FlowInstance string }
func ordinary(a, b string) EntityIdentity { return EntityIdentity{a, b} }
`, []string{"ordinary/write:runtime/runfork.EntityIdentity.EntityID", "ordinary/write:runtime/runfork.EntityIdentity.FlowInstance"}},
		{"carrier_cannot_grow_competing_fields", "runtime/runfork", "models.go", `package runfork
type RunForkSelectedContractSourceEvent struct { SourceEventID string; EntityID string; FlowInstance string; AlternateOwner string; InputPublication string; JoinContinuation string; JoinRoute string; ContinuedFanOutRoutes string; ContinuedReplyRequests string; ContinuedReplyReturn string; AskedAgain string }
`, []string{"competing_source_carrier_field:EntityID", "competing_source_carrier_field:FlowInstance", "competing_source_carrier_field:AlternateOwner", "competing_source_carrier_field:InputPublication", "competing_source_carrier_field:JoinContinuation", "competing_source_carrier_field:JoinRoute", "competing_source_carrier_field:ContinuedFanOutRoutes", "competing_source_carrier_field:ContinuedReplyRequests", "competing_source_carrier_field:ContinuedReplyReturn", "competing_source_carrier_field:AskedAgain"}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, fixture.file, fixture.source, 0)
			if err != nil {
				t.Fatal(err)
			}
			info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
			pkg, err := (&types.Config{Importer: imports}).Check(recipientBoundaryModule+fixture.pkg, fset, []*ast.File{file}, info)
			if err != nil {
				t.Fatalf("hostile fixture must compiler-resolve: %v", err)
			}
			findings := receiverOwnershipCollect(pkg, info, fset, file)
			problems := strings.Join(recipientBoundaryProblems(findings, receiverOwnershipAllowances(), false), "\n")
			for _, want := range fixture.want {
				if !strings.Contains(problems, want) {
					t.Fatalf("missing %q rejection:\n%s", want, problems)
				}
			}
		})
	}
	t.Run("typed_source_and_unrelated_same_spelling_are_legal", func(t *testing.T) {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, "workflow_state_projection.go", `package runforkexecution
import (f "github.com/division-sh/swarm/internal/runtime/runfork"; e "github.com/division-sh/swarm/internal/events")
type ordinary struct { EntityID, FlowInstance string }
func copyTyped(source e.RoutingSource) f.RunForkSelectedContractSourceEvent {
 incidental := ordinary{EntityID: "business", FlowInstance: "payload"}
 incidental.EntityID = "other"
 return f.RunForkSelectedContractSourceEvent{RoutingSource: source}
}
`, 0)
		if err != nil {
			t.Fatal(err)
		}
		info := &types.Info{Types: map[ast.Expr]types.TypeAndValue{}, Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}, Selections: map[*ast.SelectorExpr]*types.Selection{}}
		pkg, err := (&types.Config{Importer: imports}).Check(recipientBoundaryModule+"runtime/runforkexecution", fset, []*ast.File{file}, info)
		if err != nil {
			t.Fatal(err)
		}
		if findings := receiverOwnershipCollect(pkg, info, fset, file); len(findings) != 0 {
			t.Fatalf("guard confused unrelated fields or typed source authority with receiver reconstruction: %#v", findings)
		}
	})
}
