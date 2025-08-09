package redisdb

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	redis "github.com/redis/go-redis/v9"

	"benchmark-db/internal/engine"
)

type Config struct {
	Addr     string
	Password string
	DB       int
	PoolSize int
}

// Workload implements engine.WorkloadFactory for Redis-compatible databases
// (Redis or Dragonfly) for GET/SET workloads.
type Workload struct {
	cfg     Config
	client  *redis.Client
	payload []byte
}

func NewWorkload(cfg Config) *Workload { return &Workload{cfg: cfg} }

func (w *Workload) Prepare(ctx context.Context, opts engine.Options) error {
	w.client = redis.NewClient(&redis.Options{
		Addr:     w.cfg.Addr,
		Password: w.cfg.Password,
		DB:       w.cfg.DB,
		PoolSize: w.cfg.PoolSize,
	})
	if err := w.client.Ping(ctx).Err(); err != nil {
		return err
	}
	w.payload = make([]byte, opts.ValueBytes)
	_, _ = rand.Read(w.payload)

	// Preload for GET workload
	if opts.Workload == engine.WorkloadGet {
		// Populate up to min(keyspace, requests) keys so GET hits are more likely.
		preload := opts.Keyspace
		if opts.TotalRequests > 0 && opts.TotalRequests < preload {
			preload = opts.TotalRequests
		}
		batch := maxInt(1, opts.Pipeline*opts.Concurrency)
		for i := 0; i < preload; i += batch {
			pl := w.client.Pipeline()
			for j := 0; j < batch && i+j < preload; j++ {
				k := fmt.Sprintf("%s%d", opts.KeyPrefix, (i+j)%maxInt(1, opts.Keyspace))
				pl.Set(ctx, k, w.payload, 0)
			}
			_, _ = pl.Exec(ctx)
		}
	}
	return nil
}

func (w *Workload) NewWorker(ctx context.Context, opts engine.Options) (engine.Worker, error) {
	return &worker{client: w.client, opts: opts}, nil
}

func (w *Workload) Close() error {
	if w.client != nil {
		return w.client.Close()
	}
	return nil
}

type worker struct {
	client *redis.Client
	opts   engine.Options
}

func (wr *worker) Close() error { return nil }

func (wr *worker) ExecuteBatch(ctx context.Context, batchSize int) ([]engine.OpResult, error) {
	pl := wr.client.Pipeline()
	enq := time.Now()
	for i := 0; i < batchSize; i++ {
		key := fmt.Sprintf("%s%d", wr.opts.KeyPrefix, int(enq.UnixNano())+i%maxInt(1, wr.opts.Keyspace))
		switch wr.opts.Workload {
		case engine.WorkloadSet:
			pl.Set(ctx, key, makePayload(wr.opts.ValueBytes), 0)
		case engine.WorkloadGet:
			pl.Get(ctx, key)
		}
	}
	cmds, err := pl.Exec(ctx)
	end := time.Now()
	results := make([]engine.OpResult, 0, len(cmds))
	for _, c := range cmds {
		e := c.Err()
		if errors.Is(e, redis.Nil) {
			e = nil // treat miss as success for throughput/latency
		}
		results = append(results, engine.OpResult{Latency: end.Sub(enq), Err: e})
	}
	return results, err
}

func makePayload(n int) []byte {
	if n <= 0 {
		return nil
	}
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
