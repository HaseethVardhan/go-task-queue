package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HaseethVardhan/go-task-queue/internal/api"
	"github.com/HaseethVardhan/go-task-queue/internal/config"
	"github.com/HaseethVardhan/go-task-queue/internal/logging"
	"github.com/HaseethVardhan/go-task-queue/internal/task"
)

func restoreProfilingRates(t *testing.T) {
	t.Helper()
	prevMutex := runtime.SetMutexProfileFraction(-1)
	t.Cleanup(func() {
		runtime.SetMutexProfileFraction(prevMutex)
		runtime.SetBlockProfileRate(0)
	})
}

func TestNewPprofServer_DisabledDoesNotStart(t *testing.T) {
	restoreProfilingRates(t)
	runtime.SetMutexProfileFraction(0)
	runtime.SetBlockProfileRate(0)

	var buf syncBuffer
	cfg := config.Default()
	cfg.PprofEnabled = false
	cfg.PprofMutexEnabled = true
	cfg.PprofBlockEnabled = true

	srv, err := newPprofServer(cfg, logging.New(&buf))
	if err != nil {
		t.Fatalf("newPprofServer() error = %v, want nil", err)
	}
	if srv != nil {
		t.Fatalf("newPprofServer() = %+v, want nil when disabled", srv)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 0 {
		t.Errorf("mutex profile fraction = %d, want 0 when pprof disabled", got)
	}
}

func TestNewPprofServer_StartsServesEndpointsAndShutsDown(t *testing.T) {
	restoreProfilingRates(t)

	var buf syncBuffer
	cfg := config.Default()
	cfg.PprofEnabled = true
	cfg.PprofAddr = "127.0.0.1:0"

	srv, err := newPprofServer(cfg, logging.New(&buf))
	if err != nil {
		t.Fatalf("newPprofServer() error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})

	if !strings.HasPrefix(srv.Addr(), "127.0.0.1:") {
		t.Fatalf("srv.Addr() = %q, want 127.0.0.1:<port>", srv.Addr())
	}

	srv.Start()

	client := &http.Client{Timeout: 3 * time.Second}
	endpoints := []string{
		"/debug/pprof/",
		"/debug/pprof/heap?debug=1",
		"/debug/pprof/goroutine?debug=1",
		"/debug/pprof/mutex?debug=1",
		"/debug/pprof/block?debug=1",
		"/debug/pprof/profile?seconds=1",
	}

	baseURL := "http://" + srv.Addr()
	for _, path := range endpoints {
		resp, err := client.Get(baseURL + path)
		if err != nil {
			t.Fatalf("GET %s error = %v", path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", path, resp.StatusCode)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}

	if resp, err := client.Get(baseURL + "/debug/pprof/"); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("expected GET after shutdown to fail, got status %d", resp.StatusCode)
	}
}

func TestNewPprofServer_StartupListenError(t *testing.T) {
	restoreProfilingRates(t)

	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen occupied port: %v", err)
	}
	defer func() { _ = occupied.Close() }()

	var buf syncBuffer
	cfg := config.Default()
	cfg.PprofEnabled = true
	cfg.PprofAddr = occupied.Addr().String()

	srv, err := newPprofServer(cfg, logging.New(&buf))
	if err == nil {
		_ = srv.Shutdown(context.Background())
		t.Fatal("newPprofServer() expected listen error, got nil")
	}
	if srv != nil {
		t.Fatalf("newPprofServer() = %+v, want nil on listen error", srv)
	}
}

func TestNewPprofServer_MutexAndBlockProfilingFollowConfig(t *testing.T) {
	restoreProfilingRates(t)

	var buf syncBuffer

	// Explicitly disabled mutex/block profiling.
	cfgDisabled := config.Default()
	cfgDisabled.PprofEnabled = true
	cfgDisabled.PprofAddr = "127.0.0.1:0"
	cfgDisabled.PprofMutexEnabled = false
	cfgDisabled.PprofBlockEnabled = false

	srv1, err := newPprofServer(cfgDisabled, logging.New(&buf))
	if err != nil {
		t.Fatalf("newPprofServer(disabled) error = %v", err)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != 0 {
		t.Errorf("mutex profile fraction = %d, want 0", got)
	}
	_ = srv1.Shutdown(context.Background())

	// Explicitly enabled mutex/block profiling.
	cfgEnabled := config.Default()
	cfgEnabled.PprofEnabled = true
	cfgEnabled.PprofAddr = "127.0.0.1:0"
	cfgEnabled.PprofMutexEnabled = true
	cfgEnabled.PprofBlockEnabled = true

	srv2, err := newPprofServer(cfgEnabled, logging.New(&buf))
	if err != nil {
		t.Fatalf("newPprofServer(enabled) error = %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv2.Shutdown(ctx)
	})

	if got := runtime.SetMutexProfileFraction(-1); got != 1 {
		t.Errorf("mutex profile fraction = %d, want 1", got)
	}

	srv2.Start()

	// Exercise a short mutex contention and channel block so profiles are populated.
	var mu sync.Mutex
	mu.Lock()
	done := make(chan struct{})
	go func() {
		mu.Lock()
		mu.Unlock()
		close(done)
	}()
	time.Sleep(5 * time.Millisecond)
	mu.Unlock()
	<-done

	client := &http.Client{Timeout: 2 * time.Second}
	for _, tc := range []struct {
		path string
		want string
	}{
		{path: "/debug/pprof/mutex?debug=1", want: "mutex"},
		{path: "/debug/pprof/block?debug=1", want: "cycles/second="},
	} {
		resp, err := client.Get("http://" + srv2.Addr() + tc.path)
		if err != nil {
			t.Fatalf("GET %s error = %v", tc.path, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read %s body error = %v", tc.path, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("GET %s status = %d, want 200", tc.path, resp.StatusCode)
		}
		if !strings.Contains(string(body), tc.want) {
			t.Errorf("GET %s body missing %q\nbody:\n%s", tc.path, tc.want, string(body))
		}
	}
}

type noopTaskAPI struct{}

func (noopTaskAPI) Submit(context.Context, task.Task) (task.Task, bool, error) {
	return task.Task{}, false, nil
}
func (noopTaskAPI) GetByID(context.Context, string) (task.Task, error) { return task.Task{}, nil }
func (noopTaskAPI) ListFailed(context.Context, int, int) ([]task.Task, error) {
	return nil, nil
}
func (noopTaskAPI) GetFailedByID(context.Context, string) (task.Task, error) {
	return task.Task{}, nil
}
func (noopTaskAPI) RetryFailed(context.Context, string) (task.Task, error) {
	return task.Task{}, nil
}

func TestPprofNotExposedOnPublicAPIServer(t *testing.T) {
	mux := http.NewServeMux()
	h := api.NewHandler(noopTaskAPI{}, noopTaskAPI{})
	h.RegisterRoutes(mux)

	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/profile"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusNotFound {
			t.Errorf("API mux %s status = %d, want 404", path, rec.Code)
		}
	}
}

func TestRunLifecycleWithPprof_StartsAndShutsDownGracefully(t *testing.T) {
	restoreProfilingRates(t)

	var buf syncBuffer
	logger := logging.New(&buf)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen api: %v", err)
	}
	server := &http.Server{
		Addr:    ln.Addr().String(),
		Handler: http.NewServeMux(),
	}

	cfg := config.Default()
	cfg.PprofEnabled = true
	cfg.PprofAddr = "127.0.0.1:0"
	pprofSrv, err := newPprofServer(cfg, logger)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("newPprofServer() error = %v", err)
	}

	sh := &stubShutdownHandler{}
	db := &stubCloser{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan int, 1)
	go func() {
		done <- runLifecycleWithPprof(ctx, cancel, logger, server, ln, sh, nil, nil, db, 2*time.Second, pprofSrv)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(buf.String(), "Profiling server started") {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("Profiling server started not logged in time; got:\n%s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + pprofSrv.Addr() + "/debug/pprof/goroutine?debug=1")
	if err != nil {
		cancel()
		<-done
		t.Fatalf("GET pprof goroutine error = %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET pprof goroutine status = %d, want 200", resp.StatusCode)
	}

	cancel()

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exitCode = %d, want 0", code)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runLifecycleWithPprof did not exit after cancellation")
	}

	if !strings.Contains(buf.String(), "Profiling server stopped") {
		t.Errorf("expected Profiling server stopped log; got:\n%s", buf.String())
	}

	if resp, err := client.Get("http://" + pprofSrv.Addr() + "/debug/pprof/"); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("expected pprof endpoint to be closed after lifecycle exit, got status %d", resp.StatusCode)
	}
}

func TestPprofServer_ShutdownTimeoutForcesClose(t *testing.T) {
	restoreProfilingRates(t)

	var buf syncBuffer
	cfg := config.Default()
	cfg.PprofEnabled = true
	cfg.PprofAddr = "127.0.0.1:0"

	srv, err := newPprofServer(cfg, logging.New(&buf))
	if err != nil {
		t.Fatalf("newPprofServer() error = %v", err)
	}
	srv.Start()

	// Hold an active /debug/pprof/profile request open so Shutdown with an expired context times out.
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		resp, err := http.Get("http://" + srv.Addr() + "/debug/pprof/profile?seconds=5")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()

	// Wait briefly for the request to reach the handler.
	time.Sleep(50 * time.Millisecond)

	expiredCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	if err := srv.Shutdown(expiredCtx); err == nil {
		t.Fatal("Shutdown(expiredCtx) expected error, got nil")
	}

	select {
	case <-reqDone:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight pprof request did not terminate after Shutdown fallback Close")
	}
}
