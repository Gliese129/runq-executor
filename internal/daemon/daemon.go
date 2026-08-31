package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/gliese129/runq-executor/internal/api"
	"github.com/gliese129/runq-executor/internal/engine"
	"github.com/gliese129/runq-executor/internal/paths"
	"github.com/gliese129/runq-executor/internal/resource"
	"github.com/gliese129/runq-executor/internal/service"
	"github.com/gliese129/runq-executor/internal/store"
)

type Daemon struct {
	paths  paths.Paths
	store  *store.Store
	engine *engine.Engine
	server *api.Server
	logger *slog.Logger
}

func New(resolved paths.Paths) (*Daemon, error) {
	if err := os.MkdirAll(resolved.LogDir, 0o755); err != nil {
		return nil, fmt.Errorf("create runqd data directory: %w", err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	st, err := store.Open(resolved.DBPath)
	if err != nil {
		return nil, err
	}
	infos, detectErr := resource.Detect(context.Background())
	if detectErr != nil {
		logger.Warn("GPU detection failed; CPU-only attempts remain available", "error", detectErr)
		infos = nil
	}
	pool := resource.New(infos)
	runtime := engine.New(st, pool, logger, engine.Config{
		ScanInterval: 500 * time.Millisecond,
		KillGrace:    5 * time.Second,
		SocketPath:   resolved.SocketPath,
	})
	backend := service.New(st, runtime)
	return &Daemon{
		paths: resolved, store: st, engine: runtime,
		server: api.NewServer(backend, logger), logger: logger,
	}, nil
}

func (d *Daemon) Run(ctx context.Context) error {
	if err := d.engine.Start(ctx); err != nil {
		_ = d.store.Close()
		return fmt.Errorf("recover execution state: %w", err)
	}
	if err := d.server.ListenUnix(d.paths.SocketPath, d.paths.PIDPath); err != nil {
		d.engine.Close()
		_ = d.store.Close()
		return err
	}
	d.logger.Info("runqd ready", "socket", d.paths.SocketPath, "database", d.paths.DBPath)
	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverErr := d.server.Shutdown(shutdownCtx)
	d.engine.Close()
	storeErr := d.store.Close()
	if serverErr != nil {
		return fmt.Errorf("shutdown API server: %w", serverErr)
	}
	if storeErr != nil {
		return fmt.Errorf("close execution ledger: %w", storeErr)
	}
	return nil
}
