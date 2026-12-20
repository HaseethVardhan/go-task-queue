package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
)

type pprofServer struct {
	server       *http.Server
	ln           net.Listener
	addr         string
	mutexEnabled bool
	blockEnabled bool
	logger       *slog.Logger

	startOnce sync.Once
	started   atomic.Bool
	wg        sync.WaitGroup
}

func newPprofMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return mux
}

func newPprofServer(cfg config.Config, logger *slog.Logger) (*pprofServer, error) {
	if !cfg.PprofEnabled {
		return nil, nil
	}
	if logger == nil {
		logger = slog.Default()
	}

	ln, err := net.Listen("tcp", cfg.PprofAddr)
	if err != nil {
		return nil, fmt.Errorf("listen pprof on %s: %w", cfg.PprofAddr, err)
	}

	if cfg.PprofMutexEnabled {
		runtime.SetMutexProfileFraction(1)
	} else {
		runtime.SetMutexProfileFraction(0)
	}
	if cfg.PprofBlockEnabled {
		runtime.SetBlockProfileRate(1)
	} else {
		runtime.SetBlockProfileRate(0)
	}

	srv := api.NewServerWithConfig(newPprofMux(), api.ServerConfig{
		Addr:              cfg.PprofAddr,
		ReadHeaderTimeout: cfg.ServerReadHeaderTimeout,
	})

	return &pprofServer{
		server:       srv,
		ln:           ln,
		addr:         ln.Addr().String(),
		mutexEnabled: cfg.PprofMutexEnabled,
		blockEnabled: cfg.PprofBlockEnabled,
		logger:       logger,
	}, nil
}

func (s *pprofServer) Addr() string {
	if s == nil {
		return ""
	}
	return s.addr
}

func (s *pprofServer) Start() {
	if s == nil {
		return
	}
	s.startOnce.Do(func() {
		s.started.Store(true)
		s.logger.Info("Profiling server started",
			slog.String("addr", s.addr),
			slog.Bool("mutex_enabled", s.mutexEnabled),
			slog.Bool("block_enabled", s.blockEnabled),
		)

		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			if err := s.server.Serve(s.ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				s.logger.Error("Profiling server failed",
					slog.String("addr", s.addr),
					slog.String(logging.FieldError, err.Error()),
				)
			}
		}()
	})
}

func (s *pprofServer) Shutdown(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if !s.started.Load() {
		if err := s.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return fmt.Errorf("close pprof listener: %w", err)
		}
		return nil
	}

	err := s.server.Shutdown(ctx)
	if err != nil {
		_ = s.server.Close()
	}
	s.wg.Wait()
	if err != nil {
		return fmt.Errorf("shutdown pprof server: %w", err)
	}
	s.logger.Info("Profiling server stopped", slog.String("addr", s.addr))
	return nil
}
