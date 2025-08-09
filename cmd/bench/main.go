package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	dragonflydb "benchmark-db/internal/db/dragonfly"
	redisdb "benchmark-db/internal/db/redis"
	"benchmark-db/internal/engine"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	cmd := os.Args[1]
	switch cmd {
	case "run":
		runCmd(os.Args[2:])
	case "compare":
		compareCmd(os.Args[2:])
	case "help", "-h", "--help":
		usage()
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println("Usage:")
	fmt.Println("  bench run --db redis|dragonfly --host HOST --port PORT --workload get|set [flags]")
	fmt.Println("  bench compare --redis-host HOST --redis-port PORT --dragonfly-host HOST --dragonfly-port PORT [flags]")
	fmt.Println("")
	fmt.Println("Common flags:")
	fmt.Println("  --concurrency N         Number of concurrent workers (default 64)")
	fmt.Println("  --requests N            Total number of requests (exclusive with --duration)")
	fmt.Println("  --duration DURATION     Duration like 10s, 1m (exclusive with --requests)")
	fmt.Println("  --keyspace N            Number of unique keys to use (default 100000)")
	fmt.Println("  --value-bytes N         Size of values in bytes (default 32)")
	fmt.Println("  --pipeline N            Pipeline depth (default 1)")
}

func runCmd(args []string) {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	dbName := fs.String("db", "redis", "Database: redis or dragonfly")
	host := fs.String("host", "127.0.0.1", "Database host")
	port := fs.Int("port", 6379, "Database port")
	workload := fs.String("workload", "get", "Workload: get or set")
	concurrency := fs.Int("concurrency", 64, "Concurrent workers")
	requests := fs.Int("requests", 0, "Total requests (0 to use duration)")
	duration := fs.Duration("duration", 0, "Benchmark duration, e.g. 30s (0 to use requests)")
	keyspace := fs.Int("keyspace", 100_000, "Number of unique keys")
	valueBytes := fs.Int("value-bytes", 32, "Value size in bytes")
	pipeline := fs.Int("pipeline", 1, "Pipeline depth")
	password := fs.String("password", "", "AUTH password if required")
	prefix := fs.String("key-prefix", "bench:", "Key prefix")
	_ = fs.Parse(args)

	if *workload != "get" && *workload != "set" {
		fmt.Fprintln(os.Stderr, "--workload must be 'get' or 'set'")
		os.Exit(1)
	}
	if *requests == 0 && *duration == 0 {
		*requests = 200_000
	}
	if *pipeline < 1 {
		*pipeline = 1
	}

	options := engine.Options{
		Workload:      engine.WorkloadType(*workload),
		Concurrency:   *concurrency,
		TotalRequests: *requests,
		Duration:      *duration,
		Keyspace:      *keyspace,
		ValueBytes:    *valueBytes,
		Pipeline:      *pipeline,
		KeyPrefix:     *prefix,
	}

	addr := fmt.Sprintf("%s:%d", *host, *port)
	var factory engine.WorkloadFactory
	switch strings.ToLower(*dbName) {
	case "redis":
		factory = redisdb.NewWorkload(redisdb.Config{Addr: addr, Password: *password, DB: 0, PoolSize: *concurrency * 2})
	case "dragonfly":
		factory = dragonflydb.NewWorkload(dragonflydb.Config{Addr: addr, Password: *password, DB: 0, PoolSize: *concurrency * 2})
	default:
		fmt.Fprintf(os.Stderr, "unsupported db: %s\n", *dbName)
		os.Exit(1)
	}

	results, err := engine.Run(context.Background(), factory, options)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	printResults(fmt.Sprintf("%s-%s", *dbName, *workload), results)
}

func compareCmd(args []string) {
	fs := flag.NewFlagSet("compare", flag.ExitOnError)
	redisHost := fs.String("redis-host", "127.0.0.1", "Redis host")
	redisPort := fs.Int("redis-port", 6379, "Redis port")
	dragonflyHost := fs.String("dragonfly-host", "127.0.0.1", "Dragonfly host")
	dragonflyPort := fs.Int("dragonfly-port", 6380, "Dragonfly port")
	concurrency := fs.Int("concurrency", 64, "Concurrent workers")
	requests := fs.Int("requests", 100_000, "Total requests per test")
	keyspace := fs.Int("keyspace", 100_000, "Number of unique keys")
	valueBytes := fs.Int("value-bytes", 32, "Value size in bytes")
	pipeline := fs.Int("pipeline", 1, "Pipeline depth")
	prefix := fs.String("key-prefix", "bench:", "Key prefix")
	password := fs.String("password", "", "AUTH password if required")
	_ = fs.Parse(args)

	tests := []struct {
		name     string
		addr     string
		workload engine.WorkloadType
	}{
		{"redis-set", fmt.Sprintf("%s:%d", *redisHost, *redisPort), engine.WorkloadSet},
		{"redis-get", fmt.Sprintf("%s:%d", *redisHost, *redisPort), engine.WorkloadGet},
		{"dragonfly-set", fmt.Sprintf("%s:%d", *dragonflyHost, *dragonflyPort), engine.WorkloadSet},
		{"dragonfly-get", fmt.Sprintf("%s:%d", *dragonflyHost, *dragonflyPort), engine.WorkloadGet},
	}

	for _, t := range tests {
		options := engine.Options{
			Workload:      t.workload,
			Concurrency:   *concurrency,
			TotalRequests: *requests,
			Duration:      0,
			Keyspace:      *keyspace,
			ValueBytes:    *valueBytes,
			Pipeline:      *pipeline,
			KeyPrefix:     *prefix,
		}

		fmt.Printf("\n=== Running %s ===\n", t.name)
		var factory engine.WorkloadFactory
		if strings.HasPrefix(t.name, "redis") {
			factory = redisdb.NewWorkload(redisdb.Config{Addr: t.addr, Password: *password, DB: 0, PoolSize: *concurrency * 2})
		} else {
			factory = dragonflydb.NewWorkload(dragonflydb.Config{Addr: t.addr, Password: *password, DB: 0, PoolSize: *concurrency * 2})
		}
		results, err := engine.Run(context.Background(), factory, options)
		if err != nil {
			fmt.Fprintf(os.Stderr, "benchmark %s failed: %v\n", t.name, err)
			os.Exit(1)
		}
		printResults(t.name, results)
		time.Sleep(1 * time.Second)
	}
}

func printResults(name string, r engine.Results) {
	fmt.Printf("%s: ops=%d, total_errors=%d\n", name, r.TotalOps, r.Errors)
	fmt.Printf("Throughput: %.2f ops/s\n", r.ThroughputOpsPerSec)
	fmt.Printf("Latency (ms): p50=%.2f p95=%.2f p99=%.2f max=%.2f\n",
		r.P50Ms, r.P95Ms, r.P99Ms, r.MaxMs,
	)
}
