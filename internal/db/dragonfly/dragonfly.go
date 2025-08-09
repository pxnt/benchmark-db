package dragonflydb

import (
	"context"

	redisdb "benchmark-db/internal/db/redis"
	"benchmark-db/internal/engine"
)

// Workload is a thin adapter that reuses the Redis protocol implementation for Dragonfly.
// Keeping a separate package allows future divergence in schema/init/commands.
type Workload struct {
	inner *redisdb.Workload
}

type Config = redisdb.Config

func NewWorkload(cfg Config) *Workload {
	return &Workload{inner: redisdb.NewWorkload(cfg)}
}

func (w *Workload) Prepare(ctx context.Context, opts engine.Options) error {
	return w.inner.Prepare(ctx, opts)
}
func (w *Workload) NewWorker(ctx context.Context, opts engine.Options) (engine.Worker, error) {
	return w.inner.NewWorker(ctx, opts)
}
func (w *Workload) Close() error { return w.inner.Close() }
