package api

import (
	"net/http"
	"strings"
	"time"
)

const (
	defaultServerAddr              = ":8080"
	defaultServerReadHeaderTimeout = 5 * time.Second
)

// ServerConfig configures the HTTP server.
type ServerConfig struct {
	Addr              string
	ReadHeaderTimeout time.Duration
}

// NewServer creates an HTTP server with default configuration.
func NewServer(handler http.Handler) *http.Server {
	return NewServerWithConfig(handler, ServerConfig{})
}

// NewServerWithConfig creates an HTTP server using cfg, falling back to defaults for unset fields.
func NewServerWithConfig(handler http.Handler, cfg ServerConfig) *http.Server {
	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		addr = defaultServerAddr
	}

	readHeaderTimeout := cfg.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = defaultServerReadHeaderTimeout
	}

	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
	}
}
