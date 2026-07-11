package api

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/keypool-orchestrator/keypool-orchestrator/internal/jobs"
	"github.com/keypool-orchestrator/keypool-orchestrator/internal/scheduler"
)

type ServerOptions struct {
	Database       *sql.DB
	BearerToken    []byte
	Now            func() time.Time
	MaxBodyBytes   int64
	RequestTimeout time.Duration
}

type Server struct {
	database       *sql.DB
	jobs           *jobs.Service
	triggers       *scheduler.TriggerService
	tokenHash      [sha256.Size]byte
	maxBodyBytes   int64
	requestTimeout time.Duration
	handler        http.Handler
}

func NewServer(options ServerOptions) *Server {
	maxBodyBytes := options.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = 1 << 20
	}
	requestTimeout := options.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = 15 * time.Second
	}
	server := &Server{
		database:       options.Database,
		jobs:           jobs.NewService(options.Database, jobs.ServiceOptions{Now: options.Now}),
		triggers:       scheduler.NewTriggerService(options.Database, scheduler.TriggerServiceOptions{Now: options.Now}),
		tokenHash:      sha256.Sum256(options.BearerToken),
		maxBodyBytes:   maxBodyBytes,
		requestTimeout: requestTimeout,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", server.handleHealth)
	mux.HandleFunc("GET /readyz", server.handleReady)
	mux.Handle("POST /v1/runs", server.requireAuth(http.HandlerFunc(server.handleCreateRun)))
	mux.Handle("GET /v1/runs/{id}", server.requireAuth(http.HandlerFunc(server.handleGetRun)))
	mux.Handle("POST /v1/runs/{id}/resume", server.requireAuth(http.HandlerFunc(server.handleResumeRun)))
	server.handler = mux
	return server
}

func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	ctx, cancel := context.WithTimeout(request.Context(), server.requestTimeout)
	defer cancel()
	server.handler.ServeHTTP(writer, request.WithContext(ctx))
}

func (server *Server) HTTPServer(address string) *http.Server {
	return &http.Server{
		Addr:              address,
		Handler:           server,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func (server *Server) decodeJSON(writer http.ResponseWriter, request *http.Request, target any) error {
	if request.ContentLength > server.maxBodyBytes {
		return &http.MaxBytesError{Limit: server.maxBodyBytes}
	}
	request.Body = http.MaxBytesReader(writer, request.Body, server.maxBodyBytes)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		var maxBytesError *http.MaxBytesError
		if errors.As(err, &maxBytesError) {
			return maxBytesError
		}
		return fmt.Errorf("decode JSON request: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err == nil {
		return fmt.Errorf("request contains multiple JSON values")
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("decode trailing JSON request: %w", err)
	}
	return nil
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.Header().Set("Cache-Control", "no-store")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func writeError(writer http.ResponseWriter, status int, code string) {
	writeJSON(writer, status, map[string]string{"error": code})
}
