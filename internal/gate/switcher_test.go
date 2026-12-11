package gate

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func chunkedVersion(id string, delay time.Duration) *Version {
	return &Version{
		ID: id,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			for i := 0; i < 4; i++ {
				fmt.Fprintf(w, "%s-%d;", id, i)
				time.Sleep(delay)
			}
		}),
	}
}

func TestSwitcherNeverMixesVersions(t *testing.T) {
	v1 := chunkedVersion("v1", 20*time.Microsecond)
	v2 := chunkedVersion("v2", 20*time.Microsecond)
	switcher := NewSwitcher(v1)
	want := map[string]bool{
		"v1-0;v1-1;v1-2;v1-3;": true,
		"v2-0;v2-1;v2-2;v2-3;": true,
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				snapshot := switcher.Current()
				recorder := httptest.NewRecorder()
				snapshot.Version.Handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
				if !want[recorder.Body.String()] {
					t.Errorf("mixed version response: %q", recorder.Body.String())
					return
				}
			}
		}()
	}

	for i := 0; i < 200; i++ {
		if i%2 == 0 {
			switcher.Activate(v2)
		} else {
			switcher.Activate(v1)
		}
		time.Sleep(50 * time.Microsecond)
	}
	wg.Wait()
}

func TestSwitcherGenerationIsMonotonic(t *testing.T) {
	v1 := chunkedVersion("v1", 0)
	v2 := chunkedVersion("v2", 0)
	switcher := NewSwitcher(v1)
	first := switcher.Current().Generation
	second := switcher.Activate(v2).Generation
	third := switcher.Activate(v1).Generation
	if !(first < second && second < third) {
		t.Fatalf("generations not monotonic: %d %d %d", first, second, third)
	}
}
