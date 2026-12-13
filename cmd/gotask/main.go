package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

const (
	workerCount            = 3
	httpShutdownTimeout    = 5 * time.Second
	metricsRefreshInterval = 5 * time.Second
	metricsQueryTimeout    = 3 * time.Second
)

type queueStatsProvider interface {
	GetQueueStats(ctx context.Context) (postgres.QueueStats, error)
}

type queueMetricsUpdater interface {
	SetQueueStats(pending, processing, retryWait int, oldestPendingAgeSeconds float64)
}

func main() {
	signalCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	workerCtx, cancelWorkers := context.WithCancel(signalCtx)
	defer cancelWorkers()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		log.Fatal("DATABASE_URL environment variable is required")
	}

	dbCtx, cancel := context.WithTimeout(signalCtx, 5*time.Second)
	db, err := postgres.Open(dbCtx, dbURL)
	cancel()
	if err != nil {
		log.Fatalf("connect to database: %v", err)
	}

	collector := metrics.New()
	repo := postgres.NewTaskRepository(db).WithMetrics(collector)

	registry := handler.NewRegistry()

	if err := simulation.RegisterHandlers(registry, repo); err != nil {
		_ = db.Close()
		log.Fatalf("register simulation handlers: %v", err)
	}

	var workerWG sync.WaitGroup

	for id := 1; id <= workerCount; id++ {
		w := worker.New(id, repo, registry).WithMetrics(collector)

		workerWG.Add(1)

		go func(w *worker.Worker) {
			defer workerWG.Done()
			w.Start(workerCtx)
		}(w)
	}

	log.Printf("Started %d workers", workerCount)

	var refresherWG sync.WaitGroup
	refresherWG.Add(1)
	go func() {
		defer refresherWG.Done()
		runQueueMetricsRefresher(workerCtx, repo, collector, metricsRefreshInterval)
	}()

	mux := http.NewServeMux()

	taskService := service.NewTaskService(repo).WithMetrics(collector)
	apiHandler := api.NewHandler(taskService, repo).WithMetricsHandler(collector.Handler())
	apiHandler.RegisterRoutes(mux)

	server := api.NewServer(mux)

	serverErr := make(chan error, 1)

	go func() {
		log.Printf("GoTask API listening on %s", server.Addr)
		serverErr <- server.ListenAndServe()
	}()

	exitCode := 0

	select {
	case <-signalCtx.Done():
		log.Println("Shutting down GoTask...")
		stop()

	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("HTTP server failed: %v", err)
			exitCode = 1
		}
		cancelWorkers()
	}

	apiHandler.BeginShutdown()

	shutdownCtx, cancelHTTP := context.WithTimeout(
		context.Background(),
		httpShutdownTimeout,
	)
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP server shutdown failed: %v", err)
		if closeErr := server.Close(); closeErr != nil {
			log.Printf("HTTP server force close failed: %v", closeErr)
		}
	}
	cancelHTTP()

	workerWG.Wait()
	log.Println("All workers stopped")

	refresherWG.Wait()
	log.Println("Queue metrics refresher stopped")

	if err := db.Close(); err != nil {
		log.Printf("Database close failed: %v", err)
		exitCode = 1
	} else {
		log.Println("Database connections closed")
	}

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func runQueueMetricsRefresher(
	ctx context.Context,
	statsProvider queueStatsProvider,
	collector queueMetricsUpdater,
	interval time.Duration,
) {
	if interval <= 0 {
		interval = metricsRefreshInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			queryCtx, cancel := context.WithTimeout(ctx, metricsQueryTimeout)
			stats, err := statsProvider.GetQueueStats(queryCtx)
			cancel()
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Refresh queue metrics failed: %v", err)
				continue
			}

			collector.SetQueueStats(
				stats.Pending,
				stats.Processing,
				stats.RetryWait,
				stats.OldestPendingAgeSeconds,
			)
		}
	}
}
