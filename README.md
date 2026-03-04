# agentcache

Transparent HTTP caching proxy for AI agents. Deduplicates identical LLM API calls so you stop paying for the same completion twice.

## Why

Agent workflows repeat themselves — retries, parallel tool calls, dev loops all hitting the same prompt. At $0.01–0.10 per request for GPT-5.4 or Claude Opus 4.6, duplicates add up fast.

agentcache sits between your app and the upstream API, caches responses in an [LRU cache](https://pkg.go.dev/github.com/elcruzo/lru-cache), and coalesces duplicate in-flight requests. Drop-in: just change your base URL.

## Install

```bash
go install github.com/elcruzo/agentcache@latest
```

## Usage

```bash
# OpenAI
agentcache --target https://api.openai.com --cache-size 2048

# Anthropic
agentcache --target https://api.anthropic.com --port 8081

# Local inference (tinyllm, llama.cpp, vLLM, Ollama)
agentcache --target http://localhost:9000 --cache-size 4096
```

Then point your client at agentcache:

```python
# just change the base_url
client = OpenAI(api_key="sk-...", base_url="http://localhost:8080/v1")
```

```typescript
const openai = new OpenAI({ apiKey: "sk-...", baseURL: "http://localhost:8080/v1" });
```

## How it works

```
Agent → agentcache (LRU + coalescing) → upstream API
```

1. Hashes each request (method + path + query + body) into a cache key
2. **HIT** — returns cached response instantly, upstream not called
3. **MISS** — forwards to upstream, caches response, returns it
4. **COALESCED** — identical request already in-flight, shares the result (N concurrent duplicates = 1 upstream call)

Every response gets an `X-Cache` header so you can see what happened.

## Endpoints

```bash
# stats
curl localhost:8080/__/stats
# {"hits":4821,"misses":1037,"coalesced":312,"hit_rate":0.823,"cache_capacity":2048,"cache_used":1037,"estimated_savings_usd":14.46,"uptime_seconds":3600}

# health
curl localhost:8080/__/health
# ok
```

## Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--target` | *(required)* | Upstream base URL |
| `--port` | `8080` | Listen port |
| `--cache-size` | `1024` | Max cached responses |
| `--cost-per-request` | `0.003` | Est. cost per request in USD |

## Built with

- [`elcruzo/lru-cache`](https://pkg.go.dev/github.com/elcruzo/lru-cache) — O(1) generic thread-safe LRU cache powering the core caching layer
- [`elcruzo/tinyllm`](https://github.com/elcruzo/tinyllm) — minimal C transformer inference engine; pair with agentcache for instant cached responses during local dev

## License

MIT
