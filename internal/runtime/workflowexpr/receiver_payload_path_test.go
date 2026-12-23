package workflowexpr

import (
	"slices"
	"testing"

	rc "github.com/division-sh/swarm/internal/runtime/contracts"
)

func TestDirectPayloadSelectionDoesNotFollowComputedValues(t *testing.T) {
	for _, row := range []struct {
		value    rc.ExpressionValue
		segments []string
		direct   bool
	}{
		{rc.CELExpression("payload"), nil, true},
		{rc.CELExpression("payload.detail"), []string{"detail"}, true},
		{rc.CELExpression("payload['order.detail']"), []string{"order.detail"}, true},
		{rc.RefExpression("payload.detail"), []string{"detail"}, true},
		{rc.CELExpression("computed.order"), nil, false},
		{rc.CELExpression("true ? payload.detail : computed.order"), nil, false},
		{rc.CELExpression("payload[computed.key]"), nil, false},
		{rc.LiteralExpression("payload.detail"), nil, false},
	} {
		path, direct := DirectPayloadSelection(row.value)
		if direct != row.direct || direct && !slices.Equal(path.Segments, row.segments) {
			t.Errorf("%+v => %v (%t), want %v (%t)", row.value, path.Segments, direct, row.segments, row.direct)
		}
	}
}
