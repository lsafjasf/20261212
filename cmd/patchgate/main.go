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

	"patchgate/internal/gate"
	"patchgate/internal/service"
	"patchgate/internal/versions"
)

func main() {
	var (
		addr           = flag.String("addr", ":8080", "HTTP listen address")
		sampleRate     = flag.Float64("sample", 0.02, "candidate shadow sampling fraction")
		minSamples     = flag.Uint64("min-samples", 500, "candidate samples required before promotion")
		errorBudget    = flag.Float64("error-budget", 0.0005, "maximum candidate business error rate")
		p99Budget      = flag.Float64("p99-budget", 0.08, "maximum p99 uplift")
		cpuBudget      = flag.Float64("cpu-budget", 0.15, "maximum process CPU overhead")
		maxAcceptance  = flag.Duration("max-acceptance", 60*time.Second, "acceptance timeout")
		shadowTimeout  = flag.Duration("shadow-timeout", 2*time.Second, "per-request shadow timeout")
		adminToken     = flag.String("admin-token", os.Getenv("PATCHGATE_ADMIN_TOKEN"), "admin bearer token")
		failEvery      = flag.Uint64("candidate-fail-every", 0, "inject one candidate 503 every N calls")
		mismatchEvery  = flag.Uint64("candidate-mismatch-every", 0, "inject one candidate response mismatch every N calls")
		candidateDelay = flag.Duration("candidate-delay", 0, "artificial candidate latency")
	)
	flag.Parse()

	stable := versions.NewPricing(versions.PricingOptions{
		ID: "v1", Revision: "stable-20261212", VersionHeader: true,
	})
	candidate := versions.NewPricing(versions.PricingOptions{
		ID: "v2", Revision: "patch-20261212",
		FailEvery: *failEvery, MismatchEvery: *mismatchEvery,
		Delay: *candidateDelay, VersionHeader: true,
	})

	cfg := gate.DefaultConfig()
	cfg.SampleRate = *sampleRate
	cfg.Limits.MinSamples = *minSamples
	cfg.Limits.ErrorBudget = *errorBudget
	cfg.Limits.P99Uplift = *p99Budget
	cfg.Limits.CPUBudget = *cpuBudget
	cfg.Limits.MaxDuration = *maxAcceptance
	cfg.ShadowTimeout = *shadowTimeout
	manager := gate.NewManager(stable, candidate, cfg)
	defer manager.Close()

	handler := service.New(manager, *adminToken)
	server := &http.Server{
		Addr:              *addr,
		Handler:           handler.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errs := make(chan error, 1)
	go func() {
		log.Printf("patchgate listening on %s (stable=%s candidate=%s sample=%.0f%%)",
			*addr, stable.ID, candidate.ID, *sampleRate*100)
		errs <- server.ListenAndServe()
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-signals:
		log.Printf("received %s, draining", sig)
	case err := <-errs:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}
}
