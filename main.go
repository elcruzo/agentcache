package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
)

func main() {
	target := flag.String("target", "", "upstream API base URL (e.g. https://api.openai.com)")
	port := flag.Int("port", 8080, "port to listen on")
	cacheSize := flag.Int("cache-size", 1024, "maximum number of responses to cache")
	costPerReq := flag.Float64("cost-per-request", 0.003, "estimated average cost per upstream request in USD")
	flag.Parse()

	if *target == "" {
		fmt.Fprintln(os.Stderr, "error: --target is required")
		fmt.Fprintln(os.Stderr)
		flag.Usage()
		os.Exit(1)
	}

	proxy, err := NewProxy(ProxyConfig{
		Target:     *target,
		CacheSize:  *cacheSize,
		CostPerReq: *costPerReq,
	})
	if err != nil {
		log.Fatalf("failed to create proxy: %v", err)
	}

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("agentcache listening on %s → %s (cache: %d slots)", addr, *target, *cacheSize)
	log.Fatal(http.ListenAndServe(addr, proxy))
}
