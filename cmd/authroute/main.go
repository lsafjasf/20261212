package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/lsafjasf/20261212/internal/routing"
	"github.com/lsafjasf/20261212/internal/server"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	config, err := loadConfig()
	if err != nil {
		return err
	}
	router, err := routing.NewRouter(config.router)
	if err != nil {
		return err
	}
	defer router.Close()
	api, err := server.New(router, config.adminToken)
	if err != nil {
		return err
	}

	httpServer := &http.Server{
		Addr:              config.addr,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Minute,
		IdleTimeout:       2 * time.Minute,
	}
	shutdownContext, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-shutdownContext.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			log.Printf("graceful shutdown: %v", err)
		}
	}()

	log.Printf("auth route listening on %s (default domain %s)", config.addr, config.router.DefaultDomain)
	if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

type appConfig struct {
	addr       string
	adminToken string
	router     routing.RouterConfig
}

func loadConfig() (appConfig, error) {
	var config appConfig
	config.addr = envOr("AUTHROUTE_ADDR", ":8080")
	config.adminToken = os.Getenv("AUTHROUTE_ADMIN_TOKEN")
	config.router.SigningKey = []byte(os.Getenv("AUTHROUTE_SIGNING_KEY"))
	config.router.DefaultDomain = routing.DomainID(envOr("AUTHROUTE_DEFAULT_DOMAIN", "auth-old.example"))

	ttl, err := durationEnv("AUTHROUTE_SESSION_TTL", routing.DefaultSessionTTL)
	if err != nil {
		return config, err
	}
	config.router.SessionTTL = ttl
	if config.router.ShardCount, err = intEnv("AUTHROUTE_SHARDS", routing.DefaultShardCount); err != nil {
		return config, err
	}
	if config.router.MigrationWorkers, err = intEnv(
		"AUTHROUTE_MIGRATION_WORKERS", routing.DefaultMigrationWorkers); err != nil {
		return config, err
	}
	if len(config.router.SigningKey) < 32 {
		return config, fmt.Errorf("AUTHROUTE_SIGNING_KEY must be at least 32 bytes")
	}
	if len(config.adminToken) < 16 {
		return config, fmt.Errorf("AUTHROUTE_ADMIN_TOKEN must be at least 16 characters")
	}
	return config, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func durationEnv(name string, fallback time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", name, err)
	}
	return parsed, nil
}

func intEnv(name string, fallback int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}
