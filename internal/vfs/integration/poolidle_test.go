package integration

import (
	"context"
	"fmt"
	"time"
)

// awaitPoolIdle runs wait, a journal spare pool's idle wait, under a context
// that ends after bound, and returns nil once the pool writes nothing in the
// background. Any other answer is an error naming the bound and wrapping the
// pool's: the bound's deadline for a pool that never goes idle, such as one
// whose conditioning keeps failing, or the pool's own refusal once it stopped.
func awaitPoolIdle(
	ctx context.Context,
	wait func(context.Context) error,
	bound time.Duration,
) error {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()

	if err := wait(ctx); err != nil {
		return fmt.Errorf("wait for an idle journal spare pool, bounded at %v: %w", bound, err)
	}

	return nil
}
