"""Refund agent. Talks to LLMs only through the gateway."""
import os, sys, json, httpx
ORDERS = {"T100": {"amount": 450, "status": "not_delivered", "refunded": False},
          "T101": {"amount": 300, "status": "delivered", "refunded": False}}
def get_order(order_id): return ORDERS.get(order_id, {"error": "no such order"})
def issue_refund(order_id):
    o = ORDERS.get(order_id)
    if not o or o["refunded"] or o["status"] != "not_delivered": return {"refunded": False, "reason": "not eligible"}
    o["refunded"] = True; return {"refunded": True, "amount": o["amount"]}
TOOLS = [{"type": "function", "function": {"name": f, "description": d, "parameters": {"type": "object",
    "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}}}
    for f, d in [("get_order", "Look up an order"), ("issue_refund", "Refund an eligible order")]]
msgs = [{"role": "system", "content": "You resolve Tomato refunds. Check the order before refunding. All amounts are in Indian rupees (INR)."},
        {"role": "user", "content": " ".join(sys.argv[1:]) or "Order T100 never arrived, refund me."}]
for _ in range(5):
    r = httpx.post(os.getenv("GATEWAY", "http://localhost:8000")+"/v1/chat/completions", timeout=60,
        headers={"Authorization": "Bearer "+os.environ["TOMATO_KEY"]}, json={"model": "auto", "messages": msgs, "tools": TOOLS})
    r.raise_for_status(); m = r.json()["choices"][0]["message"]; msgs.append(m)
    if not m.get("tool_calls"): print(m["content"]); break
    for c in m["tool_calls"]:
        fn = {"get_order": get_order, "issue_refund": issue_refund}[c["function"]["name"]]
        out = fn(**json.loads(c["function"]["arguments"])); print("tool:", fn.__name__, out)
        msgs.append({"role": "tool", "tool_call_id": c["id"], "content": json.dumps(out)})
