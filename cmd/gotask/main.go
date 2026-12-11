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
	"github.com/HaseethVardhan/go-task-queue/internal/service"
	"github.com/HaseethVardhan/go-task-queue/internal/simulation"
	"github.com/HaseethVardhan/go-task-queue/internal/storage/postgres"
	"github.com/HaseethVardhan/go-task-queue/internal/worker"
)

const (
	workerCount         = 3
	httpShutdownTimeout = 5 * time.Second
)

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

	repo := postgres.NewTaskRepository(db)

	registry := handler.NewRegistry()

	if err := simulation.RegisterHandlers(registry, repo); err != nil {
		_ = db.Close()
		log.Fatalf("register simulation handlers: %v", err)
	}

	var workerWG sync.WaitGroup

	for id := 1; id <= workerCount; id++ {
		w := worker.New(id, repo, registry)

		workerWG.Add(1)

		go func(w *worker.Worker) {
			defer workerWG.Done()
			w.Start(workerCtx)
		}(w)
	}

	log.Printf("Started %d workers", workerCount)

	mux := http.NewServeMux()

	taskService := service.NewTaskService(repo)
	apiHandler := api.NewHandler(taskService, repo)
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
