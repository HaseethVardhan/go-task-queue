package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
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

type shutdownHandler interface {
	BeginShutdown()
}

func main() {
	logger := logging.New(os.Stdout)
	slog.SetDefault(logger)

	signalCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL environment variable is required")
		os.Exit(1)
	}

	dbCtx, cancel := context.WithTimeout(signalCtx, 5*time.Second)
	db, err := postgres.Open(dbCtx, dbURL)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect to database: %v\n", err)
		os.Exit(1)
	}

	collector := metrics.New()
	repo := postgres.NewTaskRepository(db).WithMetrics(collector).WithLogger(logger)

	registry := handler.NewRegistry()

	if err := simulation.RegisterHandlers(registry, repo); err != nil {
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "register simulation handlers: %v\n", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()

	taskService := service.NewTaskService(repo).WithMetrics(collector).WithLogger(logger)
	apiHandler := api.NewHandler(taskService, repo).WithMetricsHandler(collector.Handler())
	apiHandler.RegisterRoutes(mux)

	server := api.NewServer(mux)
	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "listen on %s: %v\n", server.Addr, err)
		os.Exit(1)
	}

	workers := make([]*worker.Worker, 0, workerCount)
	for id := 1; id <= workerCount; id++ {
		workers = append(workers, worker.New(id, repo, registry).WithMetrics(collector).WithLogger(logger))
	}

	exitCode := runLifecycle(
		signalCtx,
		stop,
		logger,
		server,
		ln,
		apiHandler,
		workers,
		func(workerCtx context.Context) {
			runQueueMetricsRefresher(workerCtx, repo, collector, metricsRefreshInterval)
		},
		db,
	)

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func runLifecycle(
	signalCtx context.Context,
	stop context.CancelFunc,
	logger *slog.Logger,
	server *http.Server,
	ln net.Listener,
	apiHandler shutdownHandler,
	workers []*worker.Worker,
	refresher func(context.Context),
	db io.Closer,
) int {
	if logger == nil {
		logger = slog.Default()
	}

	workerCtx, cancelWorkers := context.WithCancel(signalCtx)
	defer cancelWorkers()

	addr := server.Addr
	if addr == "" && ln != nil {
		addr = ln.Addr().String()
	}

	// Log startup before spawning workers/server goroutines so Application started
	// is always the first event emitted.
	logger.Info("Application started",
		slog.String("addr", addr),
		slog.Int("workers", len(workers)),
	)

	var workerWG sync.WaitGroup
	for _, w := range workers {
		workerWG.Add(1)
		go func(w *worker.Worker) {
			defer workerWG.Done()
			w.Start(workerCtx)
		}(w)
	}

	var refresherWG sync.WaitGroup
	if refresher != nil {
		refresherWG.Add(1)
		go func() {
			defer refresherWG.Done()
			refresher(workerCtx)
		}()
	}

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- server.Serve(ln)
	}()

	exitCode := 0

	select {
	case <-signalCtx.Done():
		logger.Info("Application shutting down")
		stop()

	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			exitCode = 1
			logger.Info("Application shutting down", slog.String(logging.FieldError, err.Error()))
		} else {
			logger.Info("Application shutting down")
		}
		cancelWorkers()
	}

	apiHandler.BeginShutdown()

	shutdownCtx, cancelHTTP := context.WithTimeout(
		context.Background(),
		httpShutdownTimeout,
	)
	if err := server.Shutdown(shutdownCtx); err != nil {
		_ = server.Close()
	}
	cancelHTTP()

	workerWG.Wait()
	refresherWG.Wait()

	if db != nil {
		if err := db.Close(); err != nil {
			exitCode = 1
		}
	}

	return exitCode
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
