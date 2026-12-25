package runtime

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/division-sh/swarm/internal/checkoutsource"
)

func TestProcessExecutionPostureOwnsProductionLiveAuthorityLiterals(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join("..", ".."))
	allowed := map[string]bool{
		"internal/runtime/agents/agent_llm.go":                                         true,
		"internal/runtime/effects/authority.go":                                        true,
		"internal/runtime/executionposture/posture.go":                                 true,
		"internal/runtime/llm/selection/profile.go":                                    true,
		"internal/store/internal/backend/agentpersistence/projection.go":               true,
		"internal/store/internal/backend/pipelinepersistence/run_execution_posture.go": true,
	}
	// Exact session owners: three read-only mode comparisons, the process-posture
	// admission call, the original logout owner's fenced effect/context pair,
	// and the closed registered-operator acknowledgements' owned effects.
	namedSessionSites := map[string]int{
		"internal/runtime/pipeline/channel_native_activity.go::withNativeChannelActivityLaunch":          1,
		"internal/runtime/pipeline/channel_session_activity.go::prepareSessionActivityIntent":            1,
		"internal/runtime/pipeline/channel_session_activity.go::validateSessionActivityRequestSelection": 1,
		"internal/serveapp/channel_logout.go::PrepareSessionLogout":                                      1,
		"internal/sessionprovider/runtime_logout_unix.go::admitSessionLogout":                            2,
		"internal/sessionprovider/registered_confirmation_unix.go::AcknowledgeRegisteredOperator":        1,
		"internal/serveapp/channel_telegram_acknowledgement_unix.go::acknowledgeRegisteredTelegram":      1,
	}
	seenSessionSites := map[string]int{}
	skippedPrefixes := []string{
		"internal/events/eventtest/",
		"tests/support/runtime/effects/effecttest/",
		"internal/store/eventfixture/",
	}
	var violations []string
	for _, root := range []string{"internal", "cmd"} {
		err := checkoutsource.WalkDir(repoRoot, filepath.Join(repoRoot, root), func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() || filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			rel, err := filepath.Rel(repoRoot, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			for _, prefix := range skippedPrefixes {
				if strings.HasPrefix(rel, prefix) {
					return nil
				}
			}
			parsed, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				return err
			}
			aliases := map[string]string{}
			for _, imported := range parsed.Imports {
				importPath, err := strconv.Unquote(imported.Path.Value)
				if err != nil {
					return err
				}
				if importPath != "github.com/division-sh/swarm/internal/runtime/executionmode" &&
					importPath != "github.com/division-sh/swarm/internal/runtime/effects" {
					continue
				}
				name := filepath.Base(importPath)
				if imported.Name != nil {
					name = imported.Name.Name
				}
				aliases[name] = importPath
			}
			comparisons := map[*ast.SelectorExpr]bool{}
			sessionSites := map[*ast.SelectorExpr]bool{}
			for _, declaration := range parsed.Decls {
				fn, ok := declaration.(*ast.FuncDecl)
				if !ok || namedSessionSites[rel+"::"+fn.Name.Name] == 0 {
					continue
				}
				ast.Inspect(fn.Body, func(node ast.Node) bool {
					selector, ok := node.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					qualifier, ok := selector.X.(*ast.Ident)
					if ok && (aliases[qualifier.Name] == "github.com/division-sh/swarm/internal/runtime/executionmode" && selector.Sel.Name == "Live" ||
						aliases[qualifier.Name] == "github.com/division-sh/swarm/internal/runtime/effects" && selector.Sel.Name == "ExecutionModeLive") {
						sessionSites[selector] = true
						seenSessionSites[rel+"::"+fn.Name.Name]++
					}
					return true
				})
			}
			predicate, operator, expected := "", token.EQL, -1
			switch rel {
			case "internal/runtime/runfork/preparation.go":
				predicate = "RequiresProbe"
			case "internal/runtime/pipeline/activity_recovery_result.go":
				predicate, operator, expected = "admitActivityRecoveryRequest", token.NEQ, 2
			case "internal/store/internal/startupownership/activity_recovery_native.go":
				predicate, operator, expected = "reconcileDisplacedHTTPActivity", token.NEQ, 1
			case "internal/store/internal/runtimepersistence/test_activity_fork_history_fixture.go":
				predicate, operator, expected = "SeedHistoricalActivityForkAttemptForTest", token.NEQ, 1
			case "internal/store/internal/backend/eventpersistence/event_commit.go":
				predicate, operator, expected = "publicationLiveScope", token.EQL, 1
			case "internal/runtime/manager/retained_actor_inspection.go":
				predicate, operator, expected = "projectRetainedActorDeclaration", token.EQL, 1
			}
			if predicate != "" {
				// #2756/6268224234: exact predicate operands, never minting uses.
				for _, declaration := range parsed.Decls {
					fn, ok := declaration.(*ast.FuncDecl)
					if !ok || fn.Name.Name != predicate {
						continue
					}
					ast.Inspect(fn.Body, func(node ast.Node) bool {
						comparison, ok := node.(*ast.BinaryExpr)
						if ok && comparison.Op == operator {
							if selector, ok := comparison.Y.(*ast.SelectorExpr); ok {
								if qualifier, ok := selector.X.(*ast.Ident); ok {
									path := aliases[qualifier.Name]
									if path == "github.com/division-sh/swarm/internal/runtime/executionmode" && selector.Sel.Name == "Live" ||
										path == "github.com/division-sh/swarm/internal/runtime/effects" && selector.Sel.Name == "ExecutionModeLive" {
										comparisons[selector] = true
									}
								}
							}
						}
						return true
					})
				}
				if expected >= 0 && len(comparisons) != expected {
					violations = append(violations, rel+":"+predicate+":comparison-count")
				}
			}
			ast.Inspect(parsed, func(node ast.Node) bool {
				selector, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				qualifier, ok := selector.X.(*ast.Ident)
				if !ok {
					return true
				}
				importPath := aliases[qualifier.Name]
				isLive := importPath == "github.com/division-sh/swarm/internal/runtime/executionmode" && selector.Sel.Name == "Live"
				isEffectsLive := importPath == "github.com/division-sh/swarm/internal/runtime/effects" && selector.Sel.Name == "ExecutionModeLive"
				if (isLive || isEffectsLive) && !allowed[rel] && !comparisons[selector] && !sessionSites[selector] {
					violations = append(violations, rel+":"+selector.Sel.Name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatalf("scan production source under %s: %v", root, err)
		}
	}
	for owner, want := range namedSessionSites {
		if got := seenSessionSites[owner]; got != want {
			t.Errorf("session live-authority owner %s has %d sites, want exactly %d", owner, got, want)
		}
	}
	sort.Strings(violations)
	if len(violations) > 0 {
		t.Fatalf("production source minted live authority outside the process-posture owner/comparison allowlist:\n%s", strings.Join(violations, "\n"))
	}
}

func TestValidatedRuntimeDepsDoesNotProjectProfileExecutionMode(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "runtime.go", nil, 0)
	if err != nil {
		t.Fatalf("parse runtime.go: %v", err)
	}
	ast.Inspect(parsed, func(node ast.Node) bool {
		typeSpec, ok := node.(*ast.TypeSpec)
		if !ok || typeSpec.Name.Name != "validatedRuntimeDeps" {
			return true
		}
		structure, ok := typeSpec.Type.(*ast.StructType)
		if !ok {
			t.Fatal("validatedRuntimeDeps is not a struct")
		}
		for _, field := range structure.Fields.List {
			for _, name := range field.Names {
				if name.Name == "ExecutionMode" {
					t.Fatal("validatedRuntimeDeps retained profile-derived ExecutionMode authority")
				}
			}
		}
		return false
	})
}
