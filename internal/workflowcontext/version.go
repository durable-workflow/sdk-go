package workflowcontext

import "errors"

// WithVersionReader binds the numeric marker reader for offline replay.
func WithVersionReader(ctx Context, read func(string, Source) (int, error)) Context {
	ctx.version = read
	return ctx
}

// RecordedVersion reads a numeric version from the current replay position.
func RecordedVersion(ctx Context, changeID string, source Source) (int, error) {
	if ctx.version == nil {
		return 0, errors.New("numeric version markers require untracked offline replay")
	}
	ctx.observe()
	return ctx.version(changeID, source)
}
