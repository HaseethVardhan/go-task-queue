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
	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/handler"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/metrics"
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/storage"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/redis"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

const (
	defaultHTTPShutdownTimeout    = 5 * time.Second
	defaultMetricsRefreshInterval = 5 * time.Second
	defaultMetricsQueryTimeout    = 3 * time.Second
)

type queueStatsProvider interface {
	GetQueueStats(ctx context.Context) (storage.QueueStats, error)
}

type queueMetricsUpdater interface {
	SetQueueStats(pending, processing, retryWait int, oldestPendingAgeSeconds float64)
}

type shutdownHandler interface {
	BeginShutdown()
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}

	logWriter := logging.NewAsyncWriter(os.Stdout)
	logger := logging.NewWithLevel(logWriter, cfg.LogLevel)
	slog.SetDefault(logger)

	signalCtx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	collector := metrics.New()
	repo, storageCloser, cleanup, err := initStorageBackend(signalCtx, cfg, collector, logger)
	if err != nil {
		_ = logWriter.Close()
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}

	registry := handler.NewRegistry()

	if err := simulation.RegisterHandlersWithOptions(registry, repo, simulation.Options{
		HashIterations: cfg.HashIterations,
	}); err != nil {
		cleanup()
		_ = storageCloser.Close()
		_ = logWriter.Close()
		fmt.Fprintf(os.Stderr, "register simulation handlers: %v\n", err)
		os.Exit(1)
	}

	mux := http.NewServeMux()

	workNotifier := worker.NewNotifier(cfg.WorkerCount)
	taskService := service.NewTaskService(repo).
		WithMetrics(collector).
		WithLogger(logger).
		WithNotifier(workNotifier)
	apiHandler := api.NewHandler(taskService, repo).
		WithBackend(cfg.StorageBackend).
		WithMetricsHandler(collector.Handler()).
		WithNotifier(workNotifier).
		WithMaxRequestBodyBytes(cfg.MaxRequestBodyBytes).
		WithDLQLimits(cfg.DLQDefaultLimit, cfg.DLQMaxLimit)
	apiHandler.RegisterRoutes(mux)

	server := api.NewServerWithConfig(mux, api.ServerConfig{
		Addr:              cfg.ServerAddr,
		ReadHeaderTimeout: cfg.ServerReadHeaderTimeout,
	})
	ln, err := net.Listen("tcp", server.Addr)
	if err != nil {
		cleanup()
		_ = storageCloser.Close()
		_ = logWriter.Close()
		fmt.Fprintf(os.Stderr, "listen on %s: %v\n", server.Addr, err)
		os.Exit(1)
	}

	retryPolicy := cfg.RetryPolicy()
	workers := make([]*worker.Worker, 0, cfg.WorkerCount)
	for id := 1; id <= cfg.WorkerCount; id++ {
		workers = append(workers, worker.New(id, repo, registry).
			WithMetrics(collector).
			WithLogger(logger).
			WithRetryPolicy(retryPolicy).
			WithLeaseConfig(cfg.TaskLeaseDuration, cfg.WorkerHeartbeatInterval).
			WithShutdownTimeout(cfg.WorkerShutdownTimeout).
			WithFinalizeTimeout(cfg.WorkerFinalizeTimeout).
			WithForceExitGrace(cfg.WorkerForceExitGrace).
			WithPollIntervals(cfg.WorkerPollInterval, cfg.WorkerErrorPollInterval).
			WithNotifier(workNotifier),
		)
	}

	pprofSrv, err := newPprofServer(cfg, logger)
	if err != nil {
		logger.Error("Start pprof server",
			slog.String("addr", cfg.PprofAddr),
			slog.String(logging.FieldError, err.Error()),
		)
	}

	exitCode := runLifecycleWithPprof(
		signalCtx,
		stop,
		logger,
		server,
		ln,
		apiHandler,
		workers,
		func(workerCtx context.Context) {
			runQueueMetricsRefresher(workerCtx, repo, collector, cfg.MetricsRefreshInterval, cfg.MetricsQueryTimeout)
		},
		storageCloser,
		cfg.HTTPShutdownTimeout,
		pprofSrv,
	)

	cleanup()
	_ = logWriter.Close()

	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func initStorageBackend(
	ctx context.Context,
	cfg config.Config,
	collector *metrics.Collector,
	logger *slog.Logger,
) (storage.TaskRepository, io.Closer, func(), error) {
	switch cfg.StorageBackend {
	case config.BackendPostgres:
		if cfg.DatabaseURL == "" {
			return nil, nil, nil, errors.New("DATABASE_URL environment variable is required")
		}

		dbCtx, cancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
		db, err := postgres.OpenWithConfig(dbCtx, cfg.DatabaseURL, cfg.DBPoolConfig())
		cancel()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("connect to database: %w", err)
		}

		collector.WithDBStats(db)

		diagCtx, diagCancel := context.WithTimeout(ctx, cfg.DBConnectTimeout)
		diagDB, diagErr := postgres.OpenWithConfig(diagCtx, cfg.DatabaseURL, postgres.PoolConfig{
			MaxOpenConns:    1,
			MaxIdleConns:    1,
			ConnMaxLifetime: cfg.DBConnMaxLifetime,
		})
		diagCancel()
		if diagErr != nil {
			logger.Warn("Disable pg_stat_activity diagnostic collector",
				slog.String(logging.FieldError, diagErr.Error()),
			)
		} else {
			collector.WithPGStatActivity(diagDB)
		}

		repo := postgres.NewTaskRepository(db).
			WithMetrics(collector).
			WithLogger(logger).
			WithDefaultDLQLimit(cfg.DLQDefaultLimit).
			WithMaxAttempts(cfg.RetryMaxAttempts)

		cleanup := func() {
			if diagDB != nil {
				_ = diagDB.Close()
			}
		}
		return repo, db, cleanup, nil

	case config.BackendRedis:
		redisCfg := cfg.RedisConfig()
		connCtx, cancel := context.WithTimeout(ctx, redisCfg.DialTimeout)
		client, err := redis.Open(connCtx, redisCfg)
		cancel()
		if err != nil {
			return nil, nil, nil, fmt.Errorf("connect to redis: %w", err)
		}

		collector.WithRedisPoolStats(client)

		repo := redis.NewTaskRepository(client).
			WithMetrics(collector).
			WithLogger(logger).
			WithDefaultDLQLimit(cfg.DLQDefaultLimit).
			WithMaxAttempts(cfg.RetryMaxAttempts)

		return repo, client, func() {}, nil

	default:
		return nil, nil, nil, fmt.Errorf("unsupported storage backend %q", cfg.StorageBackend)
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
	httpShutdownTimeout time.Duration,
) int {
	return runLifecycleWithPprof(
		signalCtx,
		stop,
		logger,
		server,
		ln,
		apiHandler,
		workers,
		refresher,
		db,
		httpShutdownTimeout,
		nil,
	)
}

func runLifecycleWithPprof(
	signalCtx context.Context,
	stop context.CancelFunc,
	logger *slog.Logger,
	server *http.Server,
	ln net.Listener,
	apiHandler shutdownHandler,
	workers []*worker.Worker,
	refresher func(context.Context),
	db io.Closer,
	httpShutdownTimeout time.Duration,
	pprofSrv *pprofServer,
) int {
	if logger == nil {
		logger = slog.Default()
	}
	if httpShutdownTimeout <= 0 {
		httpShutdownTimeout = defaultHTTPShutdownTimeout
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

	pprofSrv.Start()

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

	if pprofSrv != nil {
		pprofShutdownCtx, cancelPprof := context.WithTimeout(
			context.Background(),
			httpShutdownTimeout,
		)
		if err := pprofSrv.Shutdown(pprofShutdownCtx); err != nil {
			logger.Error("Profiling server shutdown failed",
				slog.String("addr", pprofSrv.Addr()),
				slog.String(logging.FieldError, err.Error()),
			)
		}
		cancelPprof()
	}

	return exitCode
}

func runQueueMetricsRefresher(
	ctx context.Context,
	statsProvider queueStatsProvider,
	collector queueMetricsUpdater,
	interval time.Duration,
	queryTimeout time.Duration,
) {
	if interval <= 0 {
		interval = defaultMetricsRefreshInterval
	}
	if queryTimeout <= 0 {
		queryTimeout = defaultMetricsQueryTimeout
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			queryCtx, cancel := context.WithTimeout(ctx, queryTimeout)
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
