package delivery

import (
	"context"
	"fmt"
)

// A model call that a kill or a stop cut off is repeated on the memory it was
// asked with. Another message that the same agent memory takes first moves that
// memory on, and the call can no longer be repeated. Only recovery at a start
// schedules a retry for this reason; an ordinary retry holds nobody back. The
// repeated turn never waits itself, and any end of it lets the others go on.
func (a *Adapter) cutOffTurnReady(ctx context.Context, q queryer, record deliveryRecord) (bool, error) {
	var cutOff, own int
	err := q.QueryRowContext(ctx, `SELECT COUNT(*), COALESCE(SUM(CASE WHEN cut.delivery_id=d.delivery_id THEN 1 ELSE 0 END),0)
		FROM event_deliveries d
		JOIN event_deliveries cut ON cut.run_id=d.run_id AND cut.status IN ('failed','in_progress')
			AND cut.subscriber_type=d.subscriber_type AND cut.subscriber_id=d.subscriber_id
			AND cut.agent_name_owner=d.agent_name_owner AND cut.agent_name_source=d.agent_name_source
			AND cut.agent_route_presence=d.agent_route_presence AND cut.agent_flow_scope_key=d.agent_flow_scope_key
			AND cut.agent_flow_instance_id=d.agent_flow_instance_id AND cut.agent_flow_instance_path=d.agent_flow_instance_path
			AND cut.execution_authority_id=d.execution_authority_id AND cut.execution_authority_generation=d.execution_authority_generation
		JOIN event_delivery_attempts prior ON prior.delivery_id=cut.delivery_id
			AND prior.claim_version=cut.claim_version-(CASE WHEN cut.status='in_progress' THEN 1 ELSE 0 END)
			AND prior.outcome='retry_scheduled' AND prior.reason_code='effect_recovery_outcome_unconfirmed'
			AND prior.active_session_id IS NOT NULL
		WHERE d.delivery_id=$1`, record.DeliveryID).Scan(&cutOff, &own)
	if err != nil {
		return false, fmt.Errorf("read the cut-off turn of the same agent memory: %w", err)
	}
	return cutOff == 0 || own > 0, nil
}
