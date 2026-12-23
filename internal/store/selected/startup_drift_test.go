package selected

import (
	"context"
	"errors"
	"testing"

	"github.com/division-sh/swarm/internal/runtime/core/processbinding"
	"github.com/division-sh/swarm/internal/runtime/correlation"
	"github.com/division-sh/swarm/internal/runtime/mutationlog"
	"github.com/division-sh/swarm/internal/runtime/runbundle"
	"github.com/division-sh/swarm/internal/runtime/startupownership"
	"github.com/division-sh/swarm/tests/support/testutil/sourceartifactfixture"
	"github.com/google/uuid"
)

type driftProcessProbe struct {
	startupownership.ProcessCapability
	evidence startupownership.Authority
	failure  error
	proofs   int
}

func (p *driftProcessProbe) Evidence() (startupownership.Authority, error) { return p.evidence, nil }
func (p *driftProcessProbe) ProveCurrent(context.Context) error {
	p.proofs++
	return p.failure
}

type driftReadProbe struct {
	ownedStartupDriftReader
	evidence   startupownership.Authority
	reads      int
	closeErr   error
	readErr    error
	inside     bool
	freshRunID string
	root       runbundle.Availability
}

func (p *driftReadProbe) InspectSnapshot(ctx context.Context, read func(context.Context) error) error {
	p.inside = true
	defer func() { p.inside = false }()
	return errors.Join(read(ctx), p.closeErr)
}
func (p *driftReadProbe) InspectAuthority(context.Context) (startupownership.AuthorityInspection, error) {
	return startupownership.AuthorityInspection{Authority: &p.evidence}, nil
}
func (p *driftReadProbe) ActiveNonStandingRunBundleAvailabilities(context.Context) ([]runbundle.Availability, error) {
	fresh := p.root
	fresh.RunID = p.freshRunID
	return []runbundle.Availability{p.root, fresh}, nil
}
func (p *driftReadProbe) InspectRunMutationDrift(_ context.Context, id string) (mutationlog.DriftReport, error) {
	if !p.inside {
		return mutationlog.DriftReport{}, errors.New("read escaped snapshot")
	}
	p.reads++
	if id == p.freshRunID && p.readErr != nil {
		return mutationlog.DriftReport{}, p.readErr
	}
	return mutationlog.DriftReport{RunID: id, Rows: []mutationlog.DriftRow{{Kind: "value"}}}, nil
}
func (*driftReadProbe) ObserveOrdinaryRunSource(context.Context, correlation.SourceArtifactFact, string) (bool, error) {
	return true, nil
}

func TestOwnedStartupDriftRejectsWrongGenerationAndPartialReads(t *testing.T) {
	for _, backend := range []string{processbinding.PostgresLeaseBackend, processbinding.SQLiteLeaseBackend} {
		t.Run(backend, func(t *testing.T) {
			stamp := processbinding.LeaseStamp{LeaseIdentity: processbinding.LeaseIdentity{
				LeaseID: uuid.NewString(), OwnerID: "start", BootID: uuid.NewString(), RuntimeInstanceID: uuid.NewString(), Backend: backend,
			}, Generation: 5}
			rooted, _ := sourceartifactfixture.Rooted(t, "drift-proof", sourceartifactfixture.Artifact())
			authority := startupownership.AuthorityFromLease(stamp)
			nativeFailure := errors.New("independent native failure")
			for _, cut := range []string{"healthy", "foreign", "retired", "generation", "read", "close"} {
				p := &driftProcessProbe{evidence: authority}
				reader := &driftReadProbe{evidence: authority, freshRunID: uuid.NewString(), root: runbundle.Availability{
					RunID: uuid.NewString(), BundleHash: rooted.Admission().BundleHash(), Status: "running",
					RootReference: rooted.Admission().Reference(), SourceArtifactPresent: true, RootAdmissionPresent: true,
				}}
				switch cut {
				case "foreign":
					p.evidence.AuthorityID = uuid.NewString()
				case "retired":
					p.failure = nativeFailure
				case "generation":
					reader.evidence.AuthorityGeneration--
				case "read":
					reader.readErr = nativeFailure
				case "close":
					reader.closeErr = nativeFailure
				}
				drift, err := inspectOwnedStartupRunDrift(t.Context(), stamp, reader, p)
				if cut == "healthy" {
					if err != nil || len(drift) != 2 || drift[1].Run.RunID != reader.freshRunID || !drift[1].Ordinary || p.proofs != 2 {
						t.Fatalf("complete fresh census not enclosed by possession: %+v %v", drift, err)
					}
					continue
				}
				if err == nil || drift != nil || ((cut == "read" || cut == "close" || cut == "retired") && !errors.Is(err, nativeFailure)) {
					t.Fatalf("%s escaped as a hold census: %+v %v", cut, drift, err)
				}
				if (cut == "foreign" || cut == "retired" || cut == "generation") && reader.reads != 0 {
					t.Fatalf("%s admitted a native history read", cut)
				}
			}
		})
	}
}
