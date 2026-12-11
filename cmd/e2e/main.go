// Command e2e drives a running netd through its admin and data planes.
package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"uid4/netd/internal/client"
	"uid4/netd/internal/frame"
)

var start = time.Now()

func main() {
	base := envOr("ADMIN", "http://127.0.0.1:9102")
	data := envOr("DATA", "127.0.0.1:9101")

	for _, tier := range []string{"large", "small", "adaptive"} {
		resp, err := http.Post(base+"/tier", "application/json",
			bytes.NewBufferString(fmt.Sprintf(`{"tier":%q}`, tier)))
		if err != nil {
			fail("tier switch: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fail("tier %s rejected: %s", tier, body)
		}
		fmt.Printf("tier switched -> %s (no restart)\n", tier)

		c, err := client.Dial(data)
		if err != nil {
			fail("dial: %v", err)
		}
		payload := bytes.Repeat([]byte("z"), 3000)
		got, err := c.Send(frame.PriorityHigh, payload)
		if err != nil || !bytes.Equal(got, payload) {
			fail("post-switch traffic failed: err=%v", err)
		}
		c.Close()
	}

	bad, err := http.Post(base+"/tier", "application/json",
		bytes.NewBufferString(`{"tier":"nope"}`))
	if err != nil {
		fail("bad tier call: %v", err)
	}
	if bad.StatusCode != http.StatusBadRequest {
		fail("expected 400, got %d", bad.StatusCode)
	}
	bad.Body.Close()
	fmt.Println("invalid tier correctly rejected with 400")
	fmt.Println("E2E OK in", time.Since(start))
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "E2E FAIL: "+format+"\n", args...)
	os.Exit(1)
}
