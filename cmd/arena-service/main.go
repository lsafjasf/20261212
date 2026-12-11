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
	"syscall"
	"time"

	"allocpools/internal/pool"
	"allocpools/internal/service"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	small := flag.Int64("small", 256<<20, "initial small-object quota in bytes")
	large := flag.Int64("large", 128<<20, "initial large-object quota in bytes")
	threshold := flag.Int("threshold", 64<<10, "small/large size threshold in bytes")
	committed := flag.Int64("committed", 384<<20, "maximum mapped slab bytes")
	flag.Parse()

	cfg := pool.Config{
		SmallCapacity:     *small,
		LargeCapacity:     *large,
		SmallThreshold:    *threshold,
		CommittedCapacity: *committed,
	}
	p, err := pool.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	app := service.New(p)
	defer app.Close()

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	server := &http.Server{
		Handler:           app,
		ReadHeaderTimeout: 3 * time.Second,
		IdleTimeout:       60 * time.Second,
		WriteTimeout:      30 * time.Second,
		MaxHeaderBytes:    64 << 10,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	log.Printf("arena-service listening on http://%s", listener.Addr())
	log.Printf("small=%d large=%d threshold=%d committed=%d", *small, *large, *threshold, *committed)

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Printf("serve: %v", err)
			os.Exit(1)
		}
	}
}
