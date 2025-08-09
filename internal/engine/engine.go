package engine

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

type WorkloadType string

const (
	WorkloadGet WorkloadType = "get"
	WorkloadSet WorkloadType = "set"
)

// Options are common knobs the engine understands. DB-specific factories may
// interpret these as needed.
type Options struct {
	Workload      WorkloadType
	Concurrency   int
	TotalRequests int
	Duration      time.Duration
	Keyspace      int
	ValueBytes    int
	Pipeline      int
	KeyPrefix     string
}

type Results struct {
	TotalOps            int64
	Errors              int64
	ThroughputOpsPerSec float64
	P50Ms, P95Ms, P99Ms float64
	MaxMs               float64
}

// OpResult captures the outcome and latency of a single operation.
type OpResult struct {
	Latency time.Duration
	Err     error
}

// Worker performs operations for a single goroutine.
type Worker interface {
	ExecuteBatch(ctx context.Context, batchSize int) ([]OpResult, error)
	Close() error
}

// WorkloadFactory creates per-worker executors and performs optional preparation
// (schema/init/preload) for a given benchmark.
type WorkloadFactory interface {
	Prepare(ctx context.Context, opts Options) error
	NewWorker(ctx context.Context, opts Options) (Worker, error)
	Close() error
}

// Run executes the benchmark using the provided factory and aggregates results.
func Run(ctx context.Context, factory WorkloadFactory, opts Options) (Results, error) {
	normalizeOptions(&opts)

	if err := factory.Prepare(ctx, opts); err != nil {
		return Results{}, err
	}

	histogram := hdrhistogram.New(1, int64(10*time.Second/time.Microsecond), 3)
	var totalOps int64
	var totalErr int64

	start := time.Now()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	if opts.Duration > 0 {
		go func() {
			timer := time.NewTimer(opts.Duration)
			<-timer.C
			close(stop)
		}()
	}

	var remaining int64 = int64(opts.TotalRequests)

	workerFn := func(workerId int) {
		defer wg.Done()
		exec, err := factory.NewWorker(ctx, opts)
		if err != nil {
			// If a worker cannot start, count as errors and stop this worker.
			atomic.AddInt64(&totalErr, 1)
			return
		}
		defer exec.Close()

		localH := hdrhistogram.New(1, int64(10*time.Second/time.Microsecond), 3)
		for {
			if opts.Duration > 0 {
				select {
				case <-stop:
					break
				default:
				}
			} else if opts.TotalRequests > 0 {
				if atomic.AddInt64(&remaining, -int64(opts.Pipeline)) < 0 {
					break
				}
			}

			results, _ := exec.ExecuteBatch(ctx, opts.Pipeline)
			for _, res := range results {
				if res.Err != nil {
					atomic.AddInt64(&totalErr, 1)
				} else {
					localH.RecordValue(int64(res.Latency / time.Microsecond))
					atomic.AddInt64(&totalOps, 1)
				}
			}

			if opts.Duration > 0 {
				select {
				case <-stop:
					break
				default:
				}
			} else if opts.TotalRequests > 0 {
				if atomic.LoadInt64(&remaining) <= 0 {
					break
				}
			}
		}
		_ = histogram.Merge(localH)
	}

	wg.Add(opts.Concurrency)
	for i := 0; i < opts.Concurrency; i++ {
		go workerFn(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	r := Results{
		TotalOps:            totalOps,
		Errors:              totalErr,
		ThroughputOpsPerSec: float64(totalOps) / elapsed.Seconds(),
		P50Ms:               float64(time.Duration(histogram.ValueAtQuantile(50))/time.Millisecond) + 0,
		P95Ms:               float64(time.Duration(histogram.ValueAtQuantile(95))/time.Millisecond) + 0,
		P99Ms:               float64(time.Duration(histogram.ValueAtQuantile(99))/time.Millisecond) + 0,
		MaxMs:               float64(time.Duration(histogram.Max())/time.Millisecond) + 0,
	}
	_ = factory.Close()
	return r, nil
}

func normalizeOptions(opts *Options) {
	if opts.Concurrency <= 0 {
		opts.Concurrency = runtime.NumCPU()
	}
	if opts.Keyspace <= 0 {
		opts.Keyspace = 100_000
	}
	if opts.ValueBytes <= 0 {
		opts.ValueBytes = 32
	}
	if opts.Pipeline <= 0 {
		opts.Pipeline = 1
	}
	if opts.KeyPrefix == "" {
		opts.KeyPrefix = "bench:"
	}
}
