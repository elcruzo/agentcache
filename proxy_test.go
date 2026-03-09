package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestProxy(t *testing.T, upstream *httptest.Server, cacheSize int) *Proxy {
	t.Helper()
	p, err := NewProxy(ProxyConfig{
		Target:     upstream.URL,
		CacheSize:  cacheSize,
		CostPerReq: 0.003,
		Client:     upstream.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCacheMiss(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Custom", "hello")
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"result":"from upstream"}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"prompt":"hello"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
	if resp.Header.Get("X-Cache") != "MISS" {
		t.Errorf("expected X-Cache: MISS, got %q", resp.Header.Get("X-Cache"))
	}
	if resp.Header.Get("X-Custom") != "hello" {
		t.Errorf("expected upstream header X-Custom: hello, got %q", resp.Header.Get("X-Custom"))
	}

	body, _ := io.ReadAll(resp.Body)
	if string(body) != `{"result":"from upstream"}` {
		t.Errorf("unexpected body: %s", body)
	}
}

func TestCacheHit(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.Write([]byte(`{"result":"ok"}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	payload := `{"model":"gpt-5.4","messages":[{"role":"user","content":"hi"}]}`

	resp1, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()

	if resp1.Header.Get("X-Cache") != "MISS" {
		t.Errorf("first request: expected MISS, got %q", resp1.Header.Get("X-Cache"))
	}

	resp2, err := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()

	if resp2.Header.Get("X-Cache") != "HIT" {
		t.Errorf("second request: expected HIT, got %q", resp2.Header.Get("X-Cache"))
	}

	if callCount.Load() != 1 {
		t.Errorf("upstream should have been called once, got %d", callCount.Load())
	}
}

func TestDifferentBodiesAreDifferentKeys(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.Write(body)
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp1, _ := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"prompt":"A"}`))
	resp1.Body.Close()

	resp2, _ := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"prompt":"B"}`))
	resp2.Body.Close()

	if callCount.Load() != 2 {
		t.Errorf("different bodies should be separate cache entries, upstream calls: %d", callCount.Load())
	}
}

func TestEvictionRespectsCacheSize(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 2)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	r1, _ := http.Post(ts.URL+"/a", "text/plain", strings.NewReader("1"))
	r1.Body.Close()
	r2, _ := http.Post(ts.URL+"/b", "text/plain", strings.NewReader("2"))
	r2.Body.Close()
	r3, _ := http.Post(ts.URL+"/c", "text/plain", strings.NewReader("3"))
	r3.Body.Close()

	if callCount.Load() != 3 {
		t.Fatalf("expected 3 upstream calls, got %d", callCount.Load())
	}

	r4, _ := http.Post(ts.URL+"/a", "text/plain", strings.NewReader("1"))
	r4.Body.Close()

	if r4.Header.Get("X-Cache") != "MISS" {
		t.Error("expected evicted entry to be a MISS")
	}
	if callCount.Load() != 4 {
		t.Errorf("expected 4 upstream calls after eviction, got %d", callCount.Load())
	}
}

func TestInflightCoalescing(t *testing.T) {
	var callCount atomic.Int32
	gate := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		<-gate
		w.Write([]byte(`{"coalesced":"yes"}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	payload := `{"prompt":"same"}`
	n := 5
	var wg sync.WaitGroup
	responses := make([]*http.Response, n)

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader(payload))
			if err != nil {
				t.Errorf("request %d: %v", idx, err)
				return
			}
			responses[idx] = resp
		}(i)
	}

	time.Sleep(100 * time.Millisecond)
	close(gate)
	wg.Wait()

	if callCount.Load() != 1 {
		t.Errorf("expected 1 upstream call (coalesced), got %d", callCount.Load())
	}

	for i, resp := range responses {
		if resp == nil {
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if string(body) != `{"coalesced":"yes"}` {
			t.Errorf("response %d body: %s", i, body)
		}
	}
}

func TestStatsEndpoint(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 100)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	for i := 0; i < 3; i++ {
		resp, _ := http.Post(ts.URL+"/api", "text/plain", strings.NewReader("same"))
		resp.Body.Close()
	}

	resp, err := http.Get(ts.URL + "/__/stats")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var stats Stats
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}

	if stats.Hits != 2 {
		t.Errorf("expected 2 hits, got %d", stats.Hits)
	}
	if stats.Misses != 1 {
		t.Errorf("expected 1 miss, got %d", stats.Misses)
	}
	if stats.CacheCap != 100 {
		t.Errorf("expected cache capacity 100, got %d", stats.CacheCap)
	}
	if stats.CacheUsed != 1 {
		t.Errorf("expected 1 cached entry, got %d", stats.CacheUsed)
	}
	if stats.SavedUSD < 0.005 {
		t.Errorf("expected savings ~$0.006, got $%.4f", stats.SavedUSD)
	}
}

func TestHealthEndpoint(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/__/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	if string(body) != "ok\n" {
		t.Errorf("expected 'ok\\n', got %q", body)
	}
}

func TestUpstreamError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadGateway {
		t.Errorf("expected 502 for upstream error, got %d", resp.StatusCode)
	}
}

func TestHeadersForwarded(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "" {
			t.Error("expected Authorization header to be forwarded")
		}
		w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	req, _ := http.NewRequest("POST", ts.URL+"/v1/chat", strings.NewReader("{}"))
	req.Header.Set("Authorization", "Bearer sk-test-key")
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
}

func TestGetRequestsCached(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.Write([]byte(`{"models":["gpt-5.4","claude-opus-4.6"]}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	for i := 0; i < 3; i++ {
		resp, _ := http.Get(ts.URL + "/v1/models")
		resp.Body.Close()
	}

	if callCount.Load() != 1 {
		t.Errorf("expected 1 upstream call for repeated GETs, got %d", callCount.Load())
	}
}

func TestUpstream500NotCached(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"server on fire"}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp1, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader(`{"prompt":"boom"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()

	if resp1.StatusCode != 500 {
		t.Errorf("expected 500, got %d", resp1.StatusCode)
	}
	if resp1.Header.Get("X-Cache") != "MISS" {
		t.Errorf("expected MISS, got %q", resp1.Header.Get("X-Cache"))
	}

	resp2, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader(`{"prompt":"boom"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp2.Body.Close()

	if resp2.Header.Get("X-Cache") == "HIT" {
		t.Error("500 response should NOT be cached, but got HIT")
	}
	if callCount.Load() != 2 {
		t.Errorf("upstream should be called twice (500 not cached), got %d", callCount.Load())
	}
}

func TestUpstream429NotCached(t *testing.T) {
	var callCount atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := callCount.Add(1)
		if n == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(`{"error":"rate limited"}`))
			return
		}
		w.Write([]byte(`{"result":"ok"}`))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 10)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	resp1, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader(`{"prompt":"retry"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp1.Body.Close()

	if resp1.StatusCode != 429 {
		t.Errorf("expected 429, got %d", resp1.StatusCode)
	}

	resp2, err := http.Post(ts.URL+"/v1/chat", "application/json", strings.NewReader(`{"prompt":"retry"}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if resp2.StatusCode != 200 {
		t.Errorf("retry should succeed, got %d", resp2.StatusCode)
	}
	if string(body) != `{"result":"ok"}` {
		t.Errorf("expected ok response on retry, got %s", body)
	}
	if callCount.Load() != 2 {
		t.Errorf("expected 2 upstream calls (429 not cached), got %d", callCount.Load())
	}
}

func TestConcurrentSafety(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	}))
	defer upstream.Close()

	proxy := newTestProxy(t, upstream, 50)
	ts := httptest.NewServer(proxy)
	defer ts.Close()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			body := strings.NewReader(`{"i":` + string(rune('0'+n%10)) + `}`)
			resp, err := http.Post(ts.URL+"/api", "application/json", body)
			if err != nil {
				return
			}
			resp.Body.Close()
		}(i)
	}
	wg.Wait()
}
