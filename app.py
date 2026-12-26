import os, re, json, time, math, uuid, asyncio, hashlib, sqlite3, contextlib, collections
import httpx, jsonschema
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse, HTMLResponse

E = os.getenv
PROVIDERS = {n: {"url": u, "key": E(n.upper()+"_API_KEY", ""), "model": E(n.upper()+"_MODEL", ""),
    "in": float(E(n.upper()+"_INR_IN", "50")), "out": float(E(n.upper()+"_INR_OUT", "150"))}
  for n, u in [("groq", "https://api.groq.com/openai/v1"),
               ("gemini", "https://generativelanguage.googleapis.com/v1beta/openai")]}
ORDER = {"cheapest": E("CHEAPEST", "groq,gemini"), "fastest": E("FASTEST", "groq,gemini"),
         "quality": E("QUALITY", "gemini,groq")}
db = sqlite3.connect(E("DB", "tomato.db"), check_same_thread=False, isolation_level=None)
db.executescript("""create table if not exists teams(hash text primary key,name,rpm int,budget real,tokens int,blocked,policy);
create table if not exists traces(ts real,team,route,provider,ptok int,ctok int,inr real,ms real,cache int,fallback int,status int);
create table if not exists prompts(name,version int,template,prod int,primary key(name,version));
create table if not exists evals(id,result);""")
http = httpx.AsyncClient(timeout=30)
queue = asyncio.Queue(10000)
hits, breaker, cache = collections.defaultdict(collections.deque), {}, collections.defaultdict(list)

async def writer():
    while True:
        row = await queue.get()
        try: db.execute("insert into traces values(?,?,?,?,?,?,?,?,?,?,?)", row)
        finally: queue.task_done()

@contextlib.asynccontextmanager
async def life(_):
    t = asyncio.create_task(writer()); yield
    await queue.join(); t.cancel()

app = FastAPI(lifespan=life)

@app.exception_handler(HTTPException)
async def err(_, e):
    return JSONResponse({"error": {"message": e.detail, "type": "gateway_error", "code": e.status_code}}, e.status_code)

PII = [("EMAIL", r"[\w.+-]+@[\w-]+\.[\w.]+"), ("PAN", r"\b[A-Za-z]{5}\d{4}[A-Za-z]\b"),
       ("AADHAAR", r"\b\d{4}[ -]?\d{4}[ -]?\d{4}\b"), ("PHONE", r"(?<!\d)(?:\+?91[ -]?)?[6-9]\d{4}[ -]?\d{5}(?!\d)")]
def redact(x):
    if isinstance(x, str):
        for tag, p in PII: x = re.sub(p, f"[{tag}]", x)
        return x
    if isinstance(x, list): return [redact(i) for i in x]
    if isinstance(x, dict): return {k: redact(v) for k, v in x.items()}
    return x

def new_team(name, rpm=60, budget=100.0, tokens=1_000_000, blocked=(), policy="cheapest"):
    key = "tm-" + uuid.uuid4().hex
    db.execute("insert into teams values(?,?,?,?,?,?,?)", (hashlib.sha256(key.encode()).hexdigest(),
        name, rpm, budget, tokens, json.dumps(list(blocked)), policy))
    return key

def auth(r):
    h = hashlib.sha256(r.headers.get("authorization", "")[7:].encode()).hexdigest()
    row = db.execute("select * from teams where hash=?", (h,)).fetchone()
    if not row: raise HTTPException(401, "invalid API key")
    return dict(zip(["hash", "name", "rpm", "budget", "tokens", "blocked", "policy"], row))

def limits(t):
    q, now = hits[t["hash"]], time.time()
    while q and q[0] < now - 60: q.popleft()
    if len(q) >= t["rpm"]: raise HTTPException(429, "rate limit: requests per minute exceeded")
    inr, tok = db.execute("select coalesce(sum(inr),0),coalesce(sum(ptok+ctok),0) from traces where team=?", (t["name"],)).fetchone()
    if inr >= t["budget"]: raise HTTPException(429, "budget exceeded (INR)")
    if tok >= t["tokens"]: raise HTTPException(429, "token budget exceeded")
    q.append(now)

def trace(t, route, p, usage, start, hit=0, fb=0, status=200):
    a, b = usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0)
    inr = (a*PROVIDERS[p]["in"] + b*PROVIDERS[p]["out"])/1e6 if p in PROVIDERS and not hit else 0
    row = (time.time(), t["name"], route, p, 0 if hit else a, 0 if hit else b, inr, (time.time()-start)*1000, hit, fb, status)
    with contextlib.suppress(asyncio.QueueFull): queue.put_nowait(row)
    return inr

async def call(body, policy, chaos, stream=False):
    "Return (provider, response, fallback_used). Falls back before the first byte."
    bad = chaos.split("=", 1)[1].strip() if chaos.startswith("fail-provider=") else None
    for i, name in enumerate(ORDER.get(policy, ORDER["cheapest"]).split(",")):
        p, b = PROVIDERS[name], breaker.setdefault(name, {"fails": 0, "until": 0})
        if name == bad or not p["key"] or b["until"] > time.time(): continue
        if b["until"]: b["until"] = time.time() + 30   # half-open: one probe at a time
        for attempt in range(2):
            try:
                req = http.build_request("POST", p["url"]+"/chat/completions", json={**body, "model": p["model"]},
                                         headers={"Authorization": "Bearer "+p["key"]})
                r = await http.send(req, stream=stream)
                if r.status_code == 200:
                    b.update(fails=0, until=0)
                    return name, r, int(i > 0)
                await r.aclose()
                if r.status_code != 429 and r.status_code < 500: break
            except httpx.HTTPError: pass
            b["fails"] += 1
            if b["fails"] >= 3: b["until"] = time.time() + 30; break
            await asyncio.sleep(0.2 * 2**attempt)
    raise HTTPException(502, "all providers failed")

async def embed(text):
    p, model = PROVIDERS["gemini"], E("EMBED_MODEL")
    if not (p["key"] and model): return None
    try:
        r = await http.post(p["url"]+"/embeddings", json={"model": model, "input": text},
                            headers={"Authorization": "Bearer "+p["key"]}, timeout=3)
        v = r.json()["data"][0]["embedding"]; n = math.sqrt(sum(x*x for x in v)) or 1
        return [x/n for x in v]
    except Exception: return None

def render(name, variables, version=None):
    row = db.execute("select template from prompts where name=? and " + ("version=?" if version else "prod=?"),
                     (name, version or 1)).fetchone()
    if not row: raise HTTPException(404, "prompt not found")
    return row[0].format_map(collections.defaultdict(str, variables))

@app.post("/v1/chat/completions")
async def chat(request: Request):
    start, t = time.time(), auth(request)
    body = await request.json()
    if pr := body.pop("prompt", None):
        body["messages"] = [{"role": "system", "content": render(pr["name"], pr.get("variables", {}))}] + body.get("messages", [])
    text = json.dumps(body.get("messages", []), ensure_ascii=False).lower()
    if any(w.lower() in text for w in json.loads(t["blocked"])):
        trace(t, "blocked", "-", {}, start, status=400)
        raise HTTPException(400, "blocked topic")
    limits(t)
    body = redact(body)
    chaos, stream, policy = request.headers.get("x-tomato-chaos", ""), bool(body.get("stream")), t["policy"]
    fmt = body.get("response_format") or {}
    schema = fmt.get("json_schema", {}).get("schema") if fmt.get("type") == "json_schema" else None
    if schema and stream: raise HTTPException(400, "json_schema validation needs stream=false")
    if schema:
        body.pop("response_format")
        body["messages"].insert(0, {"role": "system", "content": "Reply with only JSON matching: "+json.dumps(schema)})

    # Cache: same context, parameters and numbers, then embedding similarity. Never for tools or streams.
    vec = scope = None
    msgs = body.get("messages", [])
    if not stream and not body.get("tools") and msgs and msgs[-1]["role"] == "user":
        last = str(msgs[-1].get("content"))
        scope = json.dumps([msgs[:-1], {k: v for k, v in body.items() if k != "messages"}, schema,
                            re.findall(r"\d+|\[[A-Z]+\]", last)], sort_keys=True)
        vec = await embed(last)
    if vec:
        cache[t["hash"]] = [c for c in cache[t["hash"]] if c[3] > time.time()][-500:]
        for v, s, data, _ in cache[t["hash"]]:
            if s == scope and sum(a*b for a, b in zip(v, vec)) >= float(E("CACHE_THRESHOLD", "0.95")):
                trace(t, policy, "cache", {}, start, hit=1)
                return JSONResponse(data, headers={"x-cache": "hit"})

    if stream:
        body["stream_options"] = {**body.get("stream_options", {}), "include_usage": True}
        name, r, fb = await call(body, policy, chaos, True)
        async def gen():
            usage, status = {}, 200
            try:
                async for line in r.aiter_lines():
                    if not line: continue
                    if line.startswith("data: {"):
                        usage = json.loads(line[6:]).get("usage") or usage
                    yield line + "\n\n"
            except httpx.HTTPError:
                status = 502
                yield 'data: {"error":{"message":"provider stream interrupted"}}\n\n'
            finally:
                await r.aclose()
                trace(t, policy, name, usage, start, fb=fb, status=status)
        return StreamingResponse(gen(), media_type="text/event-stream")

    total = {"prompt_tokens": 0, "completion_tokens": 0, "total_tokens": 0}
    for attempt in range(2):
        name, r, fb = await call(body, policy, chaos)
        data = r.json()
        for k in total: total[k] += (data.get("usage") or {}).get(k, 0)
        m = data["choices"][0]["message"]
        if not schema or m.get("tool_calls"): break
        try:
            jsonschema.validate(json.loads(re.sub(r"^```(json)?|```$", "", m["content"].strip())), schema); break
        except Exception as e:
            if attempt:
                trace(t, policy, name, total, start, fb=fb, status=422)
                raise HTTPException(422, "output failed schema validation after repair")
            body["messages"] += [{"role": "assistant", "content": m["content"] or ""},
                                 {"role": "user", "content": f"Invalid: {str(e)[:200]}. Return corrected JSON only."}]
    data["usage"] = total
    data = redact(data)
    trace(t, policy, name, total, start, fb=fb)
    if vec: cache[t["hash"]].append((vec, scope, data, time.time()+float(E("CACHE_TTL", "3600"))))
    return JSONResponse(data, headers={"x-provider": name})

# Test hooks
def hooks():
    if E("ENABLE_TEST_HOOKS") != "1": raise HTTPException(404, "not found")

@app.post("/api/eval/team")
async def eval_team(request: Request):
    hooks()
    try: b = await request.json()
    except Exception: b = {}
    return {"api_key": new_team("eval-"+uuid.uuid4().hex[:8], b.get("rpm", 60), b.get("budget_inr", 100), blocked=b.get("blocked_topics", []))}

@app.get("/api/eval/providers")
def eval_providers():
    hooks(); return {"providers": [n for n, p in PROVIDERS.items() if p["key"]]}

# Control plane
def admin(r):
    if not E("ADMIN_TOKEN") or r.headers.get("x-admin-token") != E("ADMIN_TOKEN"): raise HTTPException(401, "admin token required")

@app.post("/admin/teams")
async def teams(request: Request):
    admin(request); return {"api_key": new_team(**await request.json())}

@app.post("/admin/prompts")
async def add_prompt(request: Request):
    admin(request); b = await request.json()
    v = db.execute("select coalesce(max(version),0)+1 from prompts where name=?", (b["name"],)).fetchone()[0]
    db.execute("insert into prompts values(?,?,?,?)", (b["name"], v, b["template"], int(v == 1)))
    return {"version": v}

@app.post("/admin/prompts/{name}/promote/{version}")
def promote(name: str, version: int, request: Request):
    admin(request); render(name, {}, version)
    db.execute("update prompts set prod=(version=?) where name=?", (version, name))
    return {"prod": version}

async def run_eval(eid, b):
    out = []
    for v in b["versions"]:
        for prov, p in PROVIDERS.items():
            ok, ms, inr, errors = 0, 0, 0, 0
            for c in b["cases"]:
                s = time.time()
                try:
                    other = next(n for n in PROVIDERS if n != prov)
                    used, r, _ = await call({"messages": [{"role": "user", "content": redact(render(b["name"], c["vars"], v))}]},
                                            "cheapest" if prov == ORDER["cheapest"].split(",")[0] else "quality", "fail-provider="+other)
                    d = r.json()
                    ok += c["expect"].lower() in d["choices"][0]["message"]["content"].lower()
                    inr += trace({"name": "evals"}, "eval", used, d.get("usage", {}), s)
                    ms += (time.time()-s)*1000
                except Exception: errors += 1
            n = len(b["cases"])
            out.append({"version": v, "provider": prov, "accuracy": ok/n, "avg_ms": ms/max(n-errors, 1), "inr": inr, "errors": errors})
    db.execute("insert into evals values(?,?)", (eid, json.dumps(out)))

jobs = set()
@app.post("/admin/evals")
async def start_eval(request: Request):
    admin(request); eid = uuid.uuid4().hex[:8]
    job = asyncio.create_task(run_eval(eid, await request.json())); jobs.add(job); job.add_done_callback(jobs.discard)
    return {"id": eid}

@app.get("/admin/evals/{eid}")
def get_eval(eid: str, request: Request):
    admin(request); row = db.execute("select result from evals where id=?", (eid,)).fetchone()
    return {"done": bool(row), "results": json.loads(row[0]) if row else []}

@app.get("/admin/stats")
def stats(request: Request):
    admin(request)
    rows = db.execute("select * from traces order by ts desc limit 5000").fetchall()
    cols = "ts team route provider ptok ctok inr ms cache fallback status".split()
    ms = sorted(r[7] for r in rows) or [0]
    spend = dict(db.execute("select team,sum(inr) from traces group by team").fetchall())
    return {"p50_ms": ms[len(ms)//2], "p95_ms": ms[int(len(ms)*.95)], "error_rate": sum(r[10] >= 400 for r in rows)/max(len(rows), 1),
            "cache_hit_rate": sum(r[8] for r in rows)/max(len(rows), 1), "spend_inr": spend,
            "traces": [dict(zip(cols, r)) for r in rows[:50]]}

@app.get("/")
def dashboard(): return HTMLResponse(open(os.path.join(os.path.dirname(__file__), "dashboard.html")).read())
