package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"invoice-system/pkg/config"
	"invoice-system/pkg/db"
	"invoice-system/pkg/invoices"
)

func main() {
	cfg := config.GetDBConfig()

	totalFlag := flag.Int64("total", 1000000, "Total invoices to seed")
	workersFlag := flag.Int("workers", cfg.DefaultWorkers, "Parallel worker goroutines")
	batchFlag := flag.Int("batch", cfg.DefaultBatchSize, "Batch size per CopyFrom")
	maxCPUsFlag := flag.Int("max-cpus", 0, "Limit execution to N CPU cores")
	dropSchemaFlag := flag.Bool("drop-schema", false, "Drop and recreate partitioned tables")
	deferIndexesFlag := flag.Bool("defer-indexes", false, "Create secondary indexes after seeding")
	flag.Parse()

	total := *totalFlag
	workers := *workersFlag
	batchSize := *batchFlag
	maxCPUs := *maxCPUsFlag
	dropSchema := *dropSchemaFlag
	deferIndexes := *deferIndexesFlag

	if maxCPUs > 0 {
		runtime.GOMAXPROCS(maxCPUs)
		fmt.Printf("\033[33mConstrained Go runtime to %d CPU core(s).\033[0m\n", maxCPUs)
	}

	fmt.Println("\033[1;36mStarting High-Throughput Seeder (Go Engine)\033[0m")
	fmt.Printf("Target Total: \033[1;33m%d\033[0m | Workers: \033[1;32m%d\033[0m | Batch Size: \033[1m%d\033[0m\n",
		total, workers, batchSize)

	ctx := context.Background()
	pool, err := db.NewPool(ctx, cfg.ConnString(), int32(workers+4))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Database connection error: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()

	if dropSchema {
		fmt.Println("\033[33mInitializing / dropping schema and recreating partitions...\033[0m")
		partitions, err := db.InitSchema(ctx, pool, cfg.DefaultPartitions, true)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Failed to initialize schema: %v\n", err)
			os.Exit(1)
		}
		fmt.Printf("\033[32mCreated %d hash partitions.\033[0m\n", len(partitions))
	}

	tracker := invoices.NewThroughputTracker(total)
	progressCh := make(chan int64, workers*2)
	doneCh := make(chan struct{})

	// Progress reporting coordinator
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case count, ok := <-progressCh:
				if !ok {
					close(doneCh)
					return
				}
				stats := tracker.Update(count)
				fmt.Printf("\r\033[KSeeding: [%.1f%%] %d/%d • \033[1;32m%.0f ops/s\033[0m (avg: %.0f) • elapsed: %s • ETA: %s",
					stats.ProgressPct, stats.Processed, stats.Total,
					stats.CurrentOps, stats.AvgOps,
					stats.Elapsed.Round(time.Second), stats.ETA.Round(time.Second))
			case <-ticker.C:
				stats := tracker.Update(0)
				fmt.Printf("\r\033[KSeeding: [%.1f%%] %d/%d • \033[1;32m%.0f ops/s\033[0m (avg: %.0f) • elapsed: %s • ETA: %s",
					stats.ProgressPct, stats.Processed, stats.Total,
					stats.CurrentOps, stats.AvgOps,
					stats.Elapsed.Round(time.Second), stats.ETA.Round(time.Second))
			}
		}
	}()

	perWorker := total / int64(workers)
	remainder := total % int64(workers)

	monitor := invoices.NewResourceMonitor()
	startTime := time.Now()
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		workerTarget := perWorker
		if w == 0 {
			workerTarget += remainder
		}

		wg.Add(1)
		go func(workerID int, target int64) {
			defer wg.Done()

			conn, err := pool.Acquire(ctx)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Worker %d failed to acquire connection: %v\n", workerID, err)
				return
			}
			defer conn.Release()

			remaining := target
			tableName := pgx.Identifier{"invoices"}
			columnNames := []string{"id", "customer_id", "invoice_no", "total_amount", "currency", "status", "items"}

			for remaining > 0 {
				curBatch := int64(batchSize)
				if curBatch > remaining {
					curBatch = remaining
				}

				batchRows := invoices.GenerateBatch(int(curBatch))
				source := invoices.NewInvoiceCopySource(batchRows)

				_, err := conn.CopyFrom(ctx, tableName, columnNames, source)
				if err != nil {
					fmt.Fprintf(os.Stderr, "Worker %d CopyFrom error: %v\n", workerID, err)
					return
				}

				remaining -= curBatch
				progressCh <- curBatch
			}
		}(w, workerTarget)
	}

	wg.Wait()
	close(progressCh)
	<-doneCh

	totalDuration := time.Since(startTime)
	finalAvgOps := float64(total) / totalDuration.Seconds()
	peakMem, avgCPU := monitor.Stop()

	_ = db.RecordBenchmarkRun(ctx, pool, "go", "seed", total, workers, batchSize, totalDuration.Seconds(), finalAvgOps, peakMem, avgCPU)

	fmt.Printf("\n\033[1;32mSeeding completed in %.2fs (%.0f ops/sec avg)\033[0m\n",
		totalDuration.Seconds(), finalAvgOps)
	fmt.Printf("Resources: Peak RAM: \033[1;36m%.1f MB\033[0m | Avg CPU: \033[1;36m%.1f%%\033[0m\n", peakMem, avgCPU)

	if deferIndexes {
		fmt.Println("\033[36mBuilding secondary indexes concurrently...\033[0m")
		if err := db.CreateSecondaryIndexes(ctx, pool); err != nil {
			fmt.Fprintf(os.Stderr, "Failed to create secondary indexes: %v\n", err)
		} else {
			fmt.Println("\033[32mIndexes created successfully.\033[0m")
		}
	}
}
