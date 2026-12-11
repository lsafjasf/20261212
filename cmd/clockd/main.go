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

	"github.com/lsafjasf/20261212/clock"
	"github.com/lsafjasf/20261212/service"
)

func main() {
	defaults := clock.DefaultConfig()
	addr := flag.String("addr", envOr("CLOCKD_ADDR", ":8080"), "HTTP listen address")
	mode := flag.String("mode", string(defaults.Mode), "initial mode: coarse or precise")
	coarse := flag.Duration("coarse-bucket", defaults.CoarseBucket, "coarse batch quantization")
	precise := flag.Duration("precise-bucket", defaults.PreciseBucket, "precise quantization")
	interactiveSLO := flag.Duration("interactive-slo", defaults.InteractiveSLO, "interactive deadline budget")
	batchSLO := flag.Duration("batch-slo", defaults.BatchSLO, "batch deadline budget")
	shutdownTimeout := flag.Duration("shutdown-timeout", 5*time.Second, "graceful shutdown timeout")
	flag.Parse()

	cfg := clock.Config{
		Mode:           clock.Mode(*mode),
		CoarseBucket:   *coarse,
		PreciseBucket:  *precise,
		InteractiveSLO: *interactiveSLO,
		BatchSLO:       *batchSLO,
	}
	scheduler, err := clock.New(cfg)
	if err != nil {
		log.Fatalf("configure scheduler: %v", err)
	}
	defer scheduler.Close()

	server := &http.Server{
		Addr:              *addr,
		Handler:           service.New(scheduler),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErrors := make(chan error, 1)
	go func() {
		log.Printf("clockd listening on %s (mode=%s coarse=%s precise=%s)", *addr, cfg.Mode, cfg.CoarseBucket, cfg.PreciseBucket)
		serverErrors <- server.ListenAndServe()
	}()

	signals, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case <-signals.Done():
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("serve: %v", err)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("graceful shutdown: %v", err)
	}
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
