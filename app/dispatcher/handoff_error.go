package dispatcher

import "errors"

// beforeHandoffError marks a DispatchLink rejection that happened before the
// dispatcher took ownership of the supplied link.
type beforeHandoffError struct {
	err error
}

func (e *beforeHandoffError) Error() string { return e.err.Error() }
func (e *beforeHandoffError) Unwrap() error { return e.err }

// MarkDispatchErrorBeforeHandoff marks an error returned before DispatchLink
// has taken ownership of the supplied link. Callers may use this marker to
// release resources that remain theirs on that path.
func MarkDispatchErrorBeforeHandoff(err error) error {
	if err == nil {
		return nil
	}
	return &beforeHandoffError{err: err}
}

// IsDispatchErrorBeforeHandoff reports whether err contains an explicit
// DispatchLink pre-handoff rejection marker.
func IsDispatchErrorBeforeHandoff(err error) bool {
	var marker *beforeHandoffError
	return errors.As(err, &marker)
}
