package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"fallbackread/internal/app"
	"fallbackread/internal/service"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	volumeSize := flag.Int64("volume-size", 128<<20, "logical volume size in bytes")
	flag.Parse()

	cfg := app.DefaultVolumeConfig()
	cfg.Size = *volumeSize
	_, table, eng, err := app.Build(cfg)
	if err != nil {
		log.Fatalf("build volume: %v", err)
	}

	server := service.New(eng, table)
	httpServer := &http.Server{
		Addr:              *listen,
		Handler:           server.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	log.Printf("fallback-read service listening on %s (volume=%d bytes)", *listen, table.Size())
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("http server: %v", err)
	}
}
