package runfork

const (
	RefusalSourceWorkUnavailable   = "fork_source_work_unavailable"
	RefusalPauseReadFailed         = "fork_pause_read_failed"
	RefusalSourceNoLongerPaused    = "fork_source_no_longer_paused"
	RefusalSourceResumedDuringCopy = "fork_source_resumed_during_memory_copy"
	RefusalStartProjectionAbsent   = "fork_start_projection_absent"
	RefusalStartProjectionRead     = "fork_start_projection_read_failed"
)

// RefusalError carries a reason without replacing the underlying diagnostic.
type RefusalError struct {
	Name  string
	Cause error
}

func (e *RefusalError) Error() string {
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return e.Name
}

func (e *RefusalError) Unwrap() error { return e.Cause }
