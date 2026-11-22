package subsystem

import "errors"

var (
	// ErrInvalid marks a malformed definition, descriptor or request.
	ErrInvalid = errors.New("subsystem: invalid")
	// ErrNotFound marks an unknown bundle or capability.
	ErrNotFound = errors.New("subsystem: not found")
	// ErrConflict marks a namespace, name or dependency conflict.
	ErrConflict = errors.New("subsystem: conflict")
	// ErrDependency marks a missing, incompatible or unhealthy provider.
	ErrDependency = errors.New("subsystem: dependency unavailable")
	// ErrUnavailable marks a subsystem that is not running or not healthy.
	ErrUnavailable = errors.New("subsystem: unavailable")
	// ErrForbidden marks a call outside the declared and granted view. On the
	// wire it is the code denied.
	ErrForbidden = errors.New("subsystem: forbidden")
	// ErrProtocol marks a wire-protocol violation by a subsystem process.
	ErrProtocol = errors.New("subsystem: protocol error")
)
