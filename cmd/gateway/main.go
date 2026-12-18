// agent-gateway：把智能体 CLI 包装成 HTTP/SSE 服务的网关。
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/api"
	"github.com/example/agent-gateway/internal/config"
	"github.com/example/agent-gateway/internal/core"
	"github.com/example/agent-gateway/internal/session"
)

func main() {
	cfgPath := flag.String("config", "", "path to config.json")
	dbPath := flag.String("db", "", "path to sessions SQLite db (default: <workspace_root>/sessions.db)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	allowed := map[string]bool{}
	for _, a := range cfg.AllowedAgents {
		allowed[a] = true
	}
	reg, err := adapter.Build(cfg, allowed)
	if err != nil {
		log.Fatalf("adapters: %v", err)
	}
	store, err := core.NewStore(cfg.WorkspaceRoot + "/_tasks")
	if err != nil {
		log.Fatalf("store: %v", err)
	}
	mgr := core.NewManager(cfg, reg, store)
	srv := api.New(cfg, mgr, reg).WithConfigPath(*cfgPath)

	// 会话记录（SQLite）：纯 Go 驱动，不需要 cgo
	dbFile := cfg.DBFile
	if *dbPath != "" {
		dbFile = *dbPath
	}
	sessStore, err := session.Open(dbFile)
	if err != nil {
		log.Fatalf("session store: %v", err)
	}
	defer sessStore.Close()
	srv.WithSessions(sessStore)

	httpSrv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		// 不设 WriteTimeout：SSE 长连接需要
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("agent-gateway listening on %s | workspace=%s | db=%s | agents=%v | max_concurrent=%d",
			cfg.Listen, cfg.WorkspaceRoot, dbFile, reg.Names(), cfg.MaxConcurrent)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}
