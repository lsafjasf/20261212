// Command netd runs the online network service with runtime-switchable
// receive-buffer tiers.
package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
	"time"

	"uid4/netd/internal/admin"
	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/server"
)

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:9101", "data-plane listen address")
	adminAddr := flag.String("admin", "127.0.0.1:9102", "control-plane listen address")
	tier := flag.String("tier", bufpool.TierAdaptive, "initial buffer tier (small|adaptive|large)")
	poolCap := flag.Int("pool-bytes", 256<<20, "shared ingress buffer budget in bytes")
	workers := flag.Int("workers", 8, "scheduler workers")
	memLimit := flag.Int("memlimit-bytes", 448<<20, "Go runtime soft memory limit")
	flag.Parse()

	debug.SetMemoryLimit(int64(*memLimit))

	cfg := server.DefaultConfig()
	cfg.Tier = *tier
	cfg.PoolCapBytes = *poolCap
	cfg.Workers = *workers
	srv := server.New(cfg)

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", *listenAddr, err)
	}

	adminSrv := &http.Server{
		Addr:              *adminAddr,
		Handler:           admin.Handler(srv),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("admin listening on %s", *adminAddr)
		if err := adminSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("admin: %v", err)
		}
	}()

	go func() {
		log.Printf("data plane listening on %s (tier=%s, pool=%d bytes)",
			*listenAddr, *tier, *poolCap)
		if err := srv.Serve(ln); err != nil {
			log.Fatalf("serve: %v", err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := adminSrv.Shutdown(ctx); err != nil {
		log.Printf("admin shutdown: %v", err)
	}
	if err := srv.Close(); err != nil {
		log.Printf("server close: %v", err)
	}
	log.Printf("stopped")
}
