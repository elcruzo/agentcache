package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	lru "github.com/elcruzo/lru-cache"
)

// CachedResponse holds everything needed to replay an upstream HTTP response.
type CachedResponse struct {
	StatusCode int
	Header     http.Header
	Body       []byte
	CachedAt   time.Time
}

// Stats is the JSON shape served at /__/stats.
type Stats struct {
	Hits       int64   `json:"hits"`
	Misses     int64   `json:"misses"`
	Inflight   int64   `json:"coalesced"`
	HitRate    float64 `json:"hit_rate"`
	CacheCap   int     `json:"cache_capacity"`
	CacheUsed  int     `json:"cache_used"`
	SavedUSD   float64 `json:"estimated_savings_usd"`
	UptimeSecs float64 `json:"uptime_seconds"`
}

// ProxyConfig holds settings for constructing a Proxy.
type ProxyConfig struct {
	Target     string
	CacheSize  int
	CostPerReq float64
	Client     *http.Client
}

// Proxy is an HTTP handler that caches upstream responses using an LRU cache
// and coalesces duplicate in-flight requests.
type Proxy struct {
	target     *url.URL
	cache      *lru.LRUCache[string, *CachedResponse]
	client     *http.Client
	costPerReq float64
	startedAt  time.Time

	hits     atomic.Int64
	misses   atomic.Int64
	inflight atomic.Int64

	mu      sync.Mutex
	pending map[string]*call
}

type call struct {
	wg   sync.WaitGroup
	resp *CachedResponse
	err  error
}

func NewProxy(cfg ProxyConfig) (*Proxy, error) {
	u, err := url.Parse(cfg.Target)
	if err != nil {
		return nil, err
	}

	client := cfg.Client
	if client == nil {
		client = http.DefaultClient
	}

	return &Proxy{
		target:     u,
		cache:      lru.New[string, *CachedResponse](cfg.CacheSize),
		client:     client,
		costPerReq: cfg.CostPerReq,
		startedAt:  time.Now(),
		pending:    make(map[string]*call),
	}, nil
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/__/stats":
		p.serveStats(w)
	case "/__/health":
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok\n"))
	default:
		p.serveProxy(w, r)
	}
}

func (p *Proxy) serveStats(w http.ResponseWriter) {
	hits := p.hits.Load()
	misses := p.misses.Load()
	total := hits + misses
	var hitRate float64
	if total > 0 {
		hitRate = float64(hits) / float64(total)
	}

	s := Stats{
		Hits:       hits,
		Misses:     misses,
		Inflight:   p.inflight.Load(),
		HitRate:    hitRate,
		CacheCap:   p.cache.Cap(),
		CacheUsed:  p.cache.Len(),
		SavedUSD:   float64(hits) * p.costPerReq,
		UptimeSecs: time.Since(p.startedAt).Seconds(),
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s)
}

func (p *Proxy) serveProxy(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadGateway)
		return
	}
	r.Body.Close()

	key := cacheKey(r.Method, r.URL.Path, r.URL.RawQuery, body)

	if cached, ok := p.cache.Get(key); ok {
		p.hits.Add(1)
		writeResponse(w, cached, "HIT")
		return
	}

	p.mu.Lock()
	if c, ok := p.pending[key]; ok {
		p.mu.Unlock()
		c.wg.Wait()
		if c.err != nil {
			http.Error(w, "upstream error", http.StatusBadGateway)
			return
		}
		p.hits.Add(1)
		p.inflight.Add(1)
		writeResponse(w, c.resp, "COALESCED")
		return
	}
	c := &call{}
	c.wg.Add(1)
	p.pending[key] = c
	p.mu.Unlock()

	resp, fwdErr := p.forward(r, body)

	c.resp = resp
	c.err = fwdErr
	c.wg.Done()

	p.mu.Lock()
	delete(p.pending, key)
	p.mu.Unlock()

	if fwdErr != nil {
		log.Printf("upstream error: %v", fwdErr)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}

	p.misses.Add(1)
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		p.cache.Put(key, resp)
	}
	writeResponse(w, resp, "MISS")
}

func (p *Proxy) forward(original *http.Request, body []byte) (*CachedResponse, error) {
	u := *p.target
	u.Path = original.URL.Path
	u.RawQuery = original.URL.RawQuery

	req, err := http.NewRequestWithContext(
		original.Context(), original.Method, u.String(), bytes.NewReader(body),
	)
	if err != nil {
		return nil, err
	}

	for k, vs := range original.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Host = u.Host

	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	hdr := make(http.Header, len(resp.Header))
	for k, vs := range resp.Header {
		hdr[k] = append([]string(nil), vs...)
	}

	return &CachedResponse{
		StatusCode: resp.StatusCode,
		Header:     hdr,
		Body:       respBody,
		CachedAt:   time.Now(),
	}, nil
}

func cacheKey(method, path, query string, body []byte) string {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write([]byte(query))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

func writeResponse(w http.ResponseWriter, cr *CachedResponse, cacheStatus string) {
	for k, vs := range cr.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Cache", cacheStatus)
	if !cr.CachedAt.IsZero() {
		w.Header().Set("X-Cached-At", cr.CachedAt.Format(time.RFC3339))
	}
	w.WriteHeader(cr.StatusCode)
	w.Write(cr.Body)
}
