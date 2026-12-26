# Tomato AI Platform
OpenAI-compatible LLM gateway with routing, fallback, circuit breaker, budgets, semantic cache, guardrails, prompt registry, evals and tracing.

## Run
    pip install -r requirements.txt
    cp .env.example .env   # fill keys, model names, admin token
    set -a; . ./.env; set +a
    uvicorn app:app --port 8000
    TOMATO_KEY=$(curl -s -XPOST localhost:8000/api/eval/team | python -c 'import sys,json;print(json.load(sys.stdin)["api_key"])') python agent.py
Dashboard: `/`. Tests: `pytest`.

## Design
- Hot path: auth, limits, guardrails, cache, provider. It ends when the trace is put on an in-memory queue; a writer task stores it.
- Breaker: 3 consecutive failures open it for 30 s, then one probe; success closes it.
- Wrong cache answers: per-team store, identical context, parameters and numbers, high similarity, TTL; off for tools and streams.
- At 10x: SQLite writes and budget sums, then per-process limits and cache. Move to Postgres, Redis and pgvector.

## Admin API (header `x-admin-token`)
POST `/admin/teams`, `/admin/prompts {name,template}`, `/admin/prompts/{name}/promote/{v}`, `/admin/evals {name,versions:[1,2],cases:[{vars,expect}]}`; GET `/admin/evals/{id}`, `/admin/stats`.

## Known limits
Gateway, control plane and trace writer are one service (the brief expects several). Queue, limits and cache are in memory, so run one instance. Budgets can overshoot under concurrency. PII in streamed output is not redacted. No load test, shadow traffic or MCP server yet.

## Live
- Render (main): https://tomato-gateway-zgnl.onrender.com
- Vercel (forwards to Render): https://tomato-gateway.vercel.app

## Sample eval run (2 cases, smoke check only)
| version | provider | accuracy | avg ms | INR |
|---|---|---|---|---|
| 1 | groq | 1.00 | 198 | 0.02 |
| 1 | gemini | 1.00 | 632 | <0.01 |
| 2 | groq | 1.00 | 255 | 0.02 |
| 2 | gemini | 1.00 | 2382 | <0.01 |

INR values use placeholder token prices.
