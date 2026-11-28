package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"example.com/redis-bbolt/internal/store"
)

type serveConfig struct {
	dbPath     string
	listen     string
	token      string
	noAuth     bool
	batchDelay time.Duration
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		log.Printf("ERROR: %v", err)
		os.Exit(1)
	}
}

func parseServeConfig(args []string, envToken string) (serveConfig, error) {
	fs := flag.NewFlagSet("bbolt-api", flag.ContinueOnError)
	dbPath := fs.String("db", "./data.db", "bbolt database file")
	listen := fs.String("listen", "127.0.0.1:8080", "HTTP listen address")
	token := fs.String("token", envToken, "Bearer token (or set API_TOKEN)")
	noAuth := fs.Bool("no-auth", false, "disable HTTP API authentication (no Bearer token required)")
	batchDelay := fs.Duration("batch-delay", store.DefaultMaxBatchDelay, "max wait to coalesce single writes via db.Batch; set 0 for direct write without waiting")
	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), "Usage: bbolt-api [flags]\n\nFlags:\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return serveConfig{}, err
	}
	if fs.NArg() > 0 {
		return serveConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	if *batchDelay < 0 {
		return serveConfig{}, fmt.Errorf("--batch-delay must be >= 0")
	}

	tokenFlagSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "token" {
			tokenFlagSet = true
		}
	})

	if *noAuth {
		if tokenFlagSet && *token != "" {
			return serveConfig{}, fmt.Errorf("--no-auth cannot be used together with --token")
		}
		return serveConfig{
			dbPath:     *dbPath,
			listen:     *listen,
			noAuth:     true,
			batchDelay: *batchDelay,
		}, nil
	}

	if *token == "" {
		return serveConfig{}, fmt.Errorf("API token is required (set --token or API_TOKEN), or pass --no-auth to disable authentication")
	}
	return serveConfig{
		dbPath:     *dbPath,
		listen:     *listen,
		token:      *token,
		noAuth:     false,
		batchDelay: *batchDelay,
	}, nil
}

func run(args []string) error {
	cfg, err := parseServeConfig(args, os.Getenv("API_TOKEN"))
	if err != nil {
		return err
	}
	s, err := store.OpenWithOptions(cfg.dbPath, store.Options{
		MaxBatchDelay: cfg.batchDelay,
	})
	if err != nil {
		return err
	}
	defer s.Close()

	authMode := "bearer"
	if cfg.noAuth {
		authMode = "disabled (--no-auth)"
		log.Printf("WARNING: HTTP API authentication is disabled (--no-auth); restrict network access appropriately")
	}
	writeMode := fmt.Sprintf("batch(%s)", cfg.batchDelay)
	if cfg.batchDelay == 0 {
		writeMode = "direct"
	}

	server := &http.Server{
		Addr: cfg.listen,
		Handler: NewHTTPHandler(s, HTTPConfig{
			Token:  cfg.token,
			NoAuth: cfg.noAuth,
		}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("HTTP server listening on %s, bbolt=%s, auth=%s, write=%s", cfg.listen, cfg.dbPath, authMode, writeMode)
		serverErr <- server.ListenAndServe()
	}()
	select {
	case err := <-serverErr:
		if err == http.ErrServerClosed {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	}
}

func init() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)
	log.SetOutput(os.Stderr)
}
