package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"invoice-system/pkg/config"
	"invoice-system/pkg/db"
	"invoice-system/pkg/invoices"
)

type BatchResult struct {
	Count      int64
	Processed  int64
	Mismatches int64
}

type TempInvoiceRow struct {
	ID        string
	Status    string
	NetAmount float64
	TaxAmount float64
}

type TempInvoiceBatchSource struct {
	rows []TempInvoiceRow
	idx  int
}

func (s *TempInvoiceBatchSource) Next() bool {
	s.idx++
	return s.idx <= len(s.rows)
}

func (s *TempInvoiceBatchSource) Values() ([]any, error) {
	r := s.rows[s.idx-1]
	return []any{r.ID, r.Status, r.NetAmount, r.TaxAmount}, nil
}

func (s *TempInvoiceBatchSource) Err() error {
	return nil
}

func main() {
	cfg := config.GetDBConfig()

	workersFlag := flag.Int("workers", cfg.DefaultWorkers, "Number of worker goroutines")
	batchFlag := flag.Int("batch", 10000, "Batch size per cursor fetch and update")
	maxCPUsFlag := flag.Int("max-cpus", 0, "Limit execution to N CPU cores")
	flag.Parse()

	workers := *workersFlag
	batchSize := *batchFlag
	maxCPUs := *maxCPUsFlag

	if maxCPUs > 0 {
		runtime.GOMAXPROCS(maxCPUs)
		fmt.Printf("\033[33mConstrained Go runtime to %d CPU core(s).\033[0m\n", maxCPUs)
	}

	fmt.Println("\033[1;36mStarting Partition-Parallel Invoice Calculation Engine (Go Engine)\033[0m")

	ctx := context.Background()
	pool, err := db.NewPool(ctx, cfg.ConnString(), int32(workers+4))
	if err != nil {
		fmt.Fprintf(os.Stderr, "Database connection error: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()

	partitions, err := db.GetPartitionNames(ctx, pool)
	if err != nil || len(partitions) == 0 {
		fmt.Println("\033[1;31mNo partitions found! Run seed with -drop-schema first.\033[0m")
		return
	}

	fmt.Printf("Found \033[1;33m%d\033[0m partitions. Distributing across \033[1;32m%d\033[0m workers...\n",
		len(partitions), workers)

	var totalPending int64
	err = pool.QueryRow(ctx, "SELECT COUNT(*) FROM invoices WHERE status = 'PENDING';").Scan(&totalPending)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to count pending invoices: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Total Pending Invoices to Process: \033[1;33m%d\033[0m\n", totalPending)
	if totalPending == 0 {
		fmt.Println("\033[33mNo pending invoices found to process.\033[0m")
		return
	}

	workerPartitions := make([][]string, workers)
	for i, part := range partitions {
		workerPartitions[i%workers] = append(workerPartitions[i%workers], part)
	}

	tracker := invoices.NewThroughputTracker(totalPending)
	progressCh := make(chan BatchResult, workers*4)
	doneCh := make(chan struct{})

	var totalProcessed int64
	var totalMismatches int64

	// Coordinator goroutine
	go func() {
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()

		for {
			select {
			case res, ok := <-progressCh:
				if !ok {
					close(doneCh)
					return
				}
				atomic.AddInt64(&totalProcessed, res.Processed)
				atomic.AddInt64(&totalMismatches, res.Mismatches)
				stats := tracker.Update(res.Count)
				fmt.Printf("\r\033[KProcessing: [%.1f%%] %d/%d • \033[1;32m%.0f ops/s\033[0m (avg: %.0f) • elapsed: %s • ETA: %s",
					stats.ProgressPct, stats.Processed, stats.Total,
					stats.CurrentOps, stats.AvgOps,
					stats.Elapsed.Round(time.Second), stats.ETA.Round(time.Second))
			case <-ticker.C:
				stats := tracker.Update(0)
				fmt.Printf("\r\033[KProcessing: [%.1f%%] %d/%d • \033[1;32m%.0f ops/s\033[0m (avg: %.0f) • elapsed: %s • ETA: %s",
					stats.ProgressPct, stats.Processed, stats.Total,
					stats.CurrentOps, stats.AvgOps,
					stats.Elapsed.Round(time.Second), stats.ETA.Round(time.Second))
			}
		}
	}()

	monitor := invoices.NewResourceMonitor()
	startTime := time.Now()
	var wg sync.WaitGroup

	for w := 0; w < workers; w++ {
		parts := workerPartitions[w]
		if len(parts) == 0 {
			continue
		}

		wg.Add(1)
		go func(workerID int, parts []string) {
			defer wg.Done()

			conn, err := pool.Acquire(ctx)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Worker %d failed to acquire connection: %v\n", workerID, err)
				return
			}
			defer conn.Release()

			for _, part := range parts {
				tx, err := conn.Begin(ctx)
				if err != nil {
					fmt.Fprintf(os.Stderr, "Worker %d tx begin error on %s: %v\n", workerID, part, err)
					continue
				}

				// Create temp staging table
				_, err = tx.Exec(ctx, `
					CREATE TEMP TABLE IF NOT EXISTS temp_invoice_batch (
						id UUID PRIMARY KEY,
						status VARCHAR(20),
						net_amount NUMERIC(12, 2),
						tax_amount NUMERIC(12, 2)
					) ON COMMIT DROP;
				`)
				if err != nil {
					tx.Rollback(ctx)
					fmt.Fprintf(os.Stderr, "Worker %d temp table error on %s: %v\n", workerID, part, err)
					continue
				}

				cursorName := fmt.Sprintf("cur_%s", part)
				declareSQL := fmt.Sprintf(
					"DECLARE %s NO SCROLL CURSOR FOR SELECT id, total_amount, items FROM %s WHERE status = 'PENDING';",
					cursorName, part,
				)
				if _, err := tx.Exec(ctx, declareSQL); err != nil {
					tx.Rollback(ctx)
					fmt.Fprintf(os.Stderr, "Worker %d declare cursor error on %s: %v\n", workerID, part, err)
					continue
				}

				fetchSQL := fmt.Sprintf("FETCH %d FROM %s;", batchSize, cursorName)

				for {
					rows, err := tx.Query(ctx, fetchSQL)
					if err != nil {
						fmt.Fprintf(os.Stderr, "Worker %d fetch error on %s: %v\n", workerID, part, err)
						break
					}

					type fetchedRow struct {
						id          string
						totalAmount float64
						items       []byte
					}
					var batch []fetchedRow

					for rows.Next() {
						var r fetchedRow
						if err := rows.Scan(&r.id, &r.totalAmount, &r.items); err != nil {
							fmt.Fprintf(os.Stderr, "Worker %d scan error: %v\n", workerID, err)
							continue
						}
						batch = append(batch, r)
					}
					rows.Close()

					if len(batch) == 0 {
						break
					}

					var processed int64
					var mismatches int64
					stagingRows := make([]TempInvoiceRow, len(batch))

					for i, r := range batch {
						status, net, tax := invoices.CalculateInvoiceTaxes(r.items, r.totalAmount)
						if status == "PROCESSED" {
							processed++
						} else {
							mismatches++
						}
						stagingRows[i] = TempInvoiceRow{ID: r.id, Status: status, NetAmount: net, TaxAmount: tax}
					}

					// Stream to temp table
					source := &TempInvoiceBatchSource{rows: stagingRows, idx: 0}
					_, err = tx.CopyFrom(
						ctx,
						pgx.Identifier{"temp_invoice_batch"},
						[]string{"id", "status", "net_amount", "tax_amount"},
						source,
					)
					if err != nil {
						fmt.Fprintf(os.Stderr, "Worker %d CopyFrom to temp error: %v\n", workerID, err)
						break
					}

					// Single-pass set update
					updateSQL := fmt.Sprintf(`
						UPDATE %s AS inv
						SET status = t.status,
							net_amount = t.net_amount,
							tax_amount = t.tax_amount,
							updated_at = clock_timestamp()
						FROM temp_invoice_batch AS t
						WHERE inv.id = t.id;
					`, part)

					if _, err := tx.Exec(ctx, updateSQL); err != nil {
						fmt.Fprintf(os.Stderr, "Worker %d update error on %s: %v\n", workerID, part, err)
						break
					}

					if _, err := tx.Exec(ctx, "TRUNCATE temp_invoice_batch;"); err != nil {
						fmt.Fprintf(os.Stderr, "Worker %d truncate temp error: %v\n", workerID, err)
						break
					}

					progressCh <- BatchResult{
						Count:      int64(len(batch)),
						Processed:  processed,
						Mismatches: mismatches,
					}
				}

				tx.Exec(ctx, fmt.Sprintf("CLOSE %s;", cursorName))
				tx.Commit(ctx)
			}
		}(w, parts)
	}

	wg.Wait()
	close(progressCh)
	<-doneCh

	totalDuration := time.Since(startTime)
	avgOps := float64(totalPending) / totalDuration.Seconds()
	peakMem, avgCPU := monitor.Stop()

	_ = db.RecordBenchmarkRun(ctx, pool, "go", "process", totalPending, workers, batchSize, totalDuration.Seconds(), avgOps, peakMem, avgCPU)

	fmt.Printf("\n\033[1;32mProcessing completed in %.2fs (%.0f ops/sec avg)\033[0m\n",
		totalDuration.Seconds(), avgOps)
	fmt.Printf("Resources: Peak RAM: \033[1;36m%.1f MB\033[0m | Avg CPU: \033[1;36m%.1f%%\033[0m\n", peakMem, avgCPU)
	fmt.Printf("Status breakdown: \033[32mPROCESSED: %d\033[0m | \033[31mMISMATCH: %d\033[0m\n",
		atomic.LoadInt64(&totalProcessed), atomic.LoadInt64(&totalMismatches))
}
