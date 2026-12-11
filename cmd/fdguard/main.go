package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"fdguard/internal/fdguard"
	"fdguard/internal/observe"
	"fdguard/internal/server"
)

type config struct {
	listen           string
	fileRoot         string
	baselineFDs      int
	minHeadroom      int
	maxRatio         float64
	absoluteFDLimit  int
	maxConnections   int
	lowPriorityWait  time.Duration
	highPriorityWait time.Duration
	sampleInterval   time.Duration
}

func main() {
	cfg := parseConfig()
	if err := run(cfg); err != nil {
		log.Fatal(err)
	}
}

func parseConfig() config {
	cfg := config{}
	flag.StringVar(&cfg.listen, "listen", envString("FDGUARD_LISTEN", ":8080"), "HTTP listen address")
	flag.StringVar(&cfg.fileRoot, "file-root", envString("FDGUARD_FILE_ROOT", "."), "directory exposed by the file endpoint")
	flag.IntVar(&cfg.baselineFDs, "baseline-fds", envInt("FDGUARD_BASELINE_FDS", 0), "capacity baseline; 0 derives one from -min-headroom-fds")
	flag.IntVar(&cfg.minHeadroom, "min-headroom-fds", envInt("FDGUARD_MIN_HEADROOM_FDS", 256), "minimum dynamic descriptor headroom when baseline is derived")
	flag.Float64Var(&cfg.maxRatio, "max-fd-ratio", envFloat("FDGUARD_MAX_FD_RATIO", 1.2), "hard peak ratio; values above 1.2 are rejected")
	flag.IntVar(&cfg.absoluteFDLimit, "absolute-fd-limit", envInt("FDGUARD_ABSOLUTE_FD_LIMIT", 0), "optional absolute descriptor ceiling; 0 uses RLIMIT_NOFILE minus safety margin")
	flag.IntVar(&cfg.maxConnections, "max-connections", envInt("FDGUARD_MAX_CONNECTIONS", 0), "connection budget; 0 derives 60% of descriptor headroom")
	flag.DurationVar(&cfg.lowPriorityWait, "low-priority-wait", envDuration("FDGUARD_LOW_PRIORITY_WAIT", 2*time.Second), "maximum queue wait for a low-priority file task")
	flag.DurationVar(&cfg.highPriorityWait, "high-priority-wait", envDuration("FDGUARD_HIGH_PRIORITY_WAIT", 500*time.Millisecond), "maximum queue wait for a healthy file request")
	flag.DurationVar(&cfg.sampleInterval, "sample-interval", envDuration("FDGUARD_SAMPLE_INTERVAL", 50*time.Millisecond), "descriptor sampling interval")
	flag.Parse()
	return cfg
}

func run(cfg config) error {
	if cfg.maxRatio <= 0 || cfg.maxRatio > 1.2 {
		return fmt.Errorf("max-fd-ratio must be in (0, 1.2], got %v", cfg.maxRatio)
	}
	if cfg.baselineFDs < 0 || cfg.minHeadroom < 0 || cfg.absoluteFDLimit < 0 || cfg.maxConnections < 0 {
		return errors.New("descriptor and connection limits cannot be negative")
	}
	if cfg.lowPriorityWait <= 0 || cfg.highPriorityWait <= 0 || cfg.sampleInterval <= 0 {
		return errors.New("wait and sample durations must be positive")
	}

	absoluteLimit := cfg.absoluteFDLimit
	if absoluteLimit == 0 {
		limit, err := descriptorLimit()
		if err == nil && limit > 32 {
			absoluteLimit = limit - 16
		}
	}

	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer listener.Close()

	governor, err := fdguard.New(fdguard.Options{
		BaselineFDs:      cfg.baselineFDs,
		MaxRatio:         cfg.maxRatio,
		MinHeadroom:      cfg.minHeadroom,
		AbsoluteLimit:    absoluteLimit,
		MaxConnections:   cfg.maxConnections,
		LowPriorityWait:  cfg.lowPriorityWait,
		HighPriorityWait: cfg.highPriorityWait,
		SampleInterval:   cfg.sampleInterval,
	})
	if err != nil {
		return fmt.Errorf("create descriptor governor: %w", err)
	}
	defer governor.Close()

	service, err := server.New(server.Config{
		FileRoot: cfg.fileRoot,
		Governor: governor,
		Metrics:  observe.New(),
	})
	if err != nil {
		return err
	}
	defer service.Close()
	governor.Start()

	httpServer := &http.Server{
		Handler:           service.Handler(),
		ReadTimeout:       5 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	governed := fdguard.NewGovernedListener(listener, governor)
	stats := governor.Stats()
	log.Printf("fdguard listening=%s root=%s baseline=%d cap=%d max_connections=%d high_reserve=%d",
		cfg.listen, cfg.fileRoot, stats.BaselineFDs, stats.CapFDs, stats.MaxConnections, stats.HighReserve)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	err = httpServer.Serve(governed)
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}

func descriptorLimit() (int, error) {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return 0, err
	}
	if limit.Cur > uint64(^uint(0)>>1) {
		return int(^uint(0) >> 1), nil
	}
	return int(limit.Cur), nil
}

func envString(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func envFloat(key string, fallback float64) float64 {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return fallback
	}
	return parsed
}
