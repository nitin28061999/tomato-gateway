import os, json, httpx
os.environ.update(DB=":memory:", ENABLE_TEST_HOOKS="1", GROQ_API_KEY="x", GEMINI_API_KEY="y", ADMIN_TOKEN="a")
import app
from fastapi.testclient import TestClient
seen = []
def fake(req):
    seen.append(req.content.decode())
    if json.loads(req.content).get("stream"): return httpx.Response(200, text='data: {"choices":[]}\n\ndata: [DONE]\n\n')
    return httpx.Response(200, json={"choices": [{"message": {"content": "ok"}}], "usage": {"prompt_tokens": 5, "completion_tokens": 2, "total_tokens": 7}})
app.http = httpx.AsyncClient(transport=httpx.MockTransport(fake))

def test_gateway():
    with TestClient(app.app) as c:
        def key(**b): return {"Authorization": "Bearer "+c.post("/api/eval/team", json=b).json()["api_key"]}
        msg = {"model": "auto", "messages": [{"role": "user", "content": "call 9876543210, a@b.com"}]}
        h = key(rpm=2, blocked_topics=["politics"])
        r = c.post("/v1/chat/completions", json=msg, headers={**h, "X-Tomato-Chaos": "fail-provider=groq"})
        assert r.status_code == 200 and r.headers["x-provider"] == "gemini"
        assert "9876543210" not in seen[-1] and "a@b.com" not in seen[-1]
        assert "[DONE]" in c.post("/v1/chat/completions", json={**msg, "stream": True}, headers=h).text
        assert c.post("/v1/chat/completions", json=msg, headers=h).status_code == 429
        bad = {"messages": [{"role": "user", "content": "politics"}]}
        assert c.post("/v1/chat/completions", json=bad, headers=h).status_code == 400
        assert c.post("/v1/chat/completions", json=msg, headers=key(budget_inr=0)).status_code == 429
