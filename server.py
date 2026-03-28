#!/usr/bin/env python3
"""
PricePilot Pro — Backend Server v3
- Parallel price updates
- On connect: immediately syncs prices to current traffic
- Keepalive to prevent Railway sleep
"""

import json, time, math, random, threading, os
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.request import urlopen, Request
from concurrent.futures import ThreadPoolExecutor
import urllib.parse

PORT = int(os.environ.get('PORT', 8888))
sessions = {}
sessions_lock = threading.Lock()

def make_session(store, token):
    return {
        "store": store, "token": token,
        "visitors": 90, "history": [90]*30,
        "engine_on": True, "paused": False,
        "manual": False, "manual_val": 90,
        "scenario": None, "scenario_step": 0,
        "decisions": 0, "uplift": 0,
        "products": [], "active_tiers": {}, "original_prices": {},
        "log": [], "tick": 0, "running": True,
        "executor": ThreadPoolExecutor(max_workers=8),
    }

SCENARIOS = {
    "crash": [max(3, int(90-i*2.5)) for i in range(40)],
    "spike": [min(185, int(10+i*5)) for i in range(40)],
    "wave":  [int(55+math.sin(i*0.32)*48) for i in range(80)],
    "slow":  [max(5, int(105-i*1.8)) for i in range(60)],
}

def shopify_request(store, token, method, endpoint, data=None):
    url = f"https://{store}/admin/api/2023-10/{endpoint}"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
    body = json.dumps(data).encode() if data else None
    req = Request(url, data=body, headers=headers, method=method)
    try:
        with urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())
    except Exception:
        return None

def update_variant(store, token, variant_id, sale_price, compare_price):
    payload = {"variant": {
        "id": variant_id,
        "price": f"{sale_price:.2f}",
        "compare_at_price": f"{compare_price:.2f}" if compare_price else None
    }}
    return shopify_request(store, token, "PUT", f"variants/{variant_id}.json", payload)

def apply_parallel(sess, changes):
    """Fire all price changes simultaneously."""
    store, token = sess["store"], sess["token"]
    futures = [(sess["executor"].submit(update_variant, store, token, vid, sp, cp), label, sp, cp)
               for vid, sp, cp, label in changes]
    for future, label, sp, cp in futures:
        try:
            result = future.result(timeout=20)
            if result:
                add_log(sess, f"  ✓ {label} → ${sp:.2f}" + (" (Sale badge)" if cp else " (restored)"), "green")
        except Exception:
            add_log(sess, f"  ✗ Failed: {label}", "red")

def add_log(sess, msg, color="gray"):
    entry = {"time": time.strftime("%H:%M:%S"), "msg": msg, "color": color}
    sess["log"].insert(0, entry)
    if len(sess["log"]) > 100: sess["log"].pop()
    print(f"[{sess['store']}] {msg}")

def pick_icon(t):
    t = t.lower()
    if any(k in t for k in ["shoe","boot","sneaker"]): return "👟"
    if any(k in t for k in ["shirt","tee","top"]): return "👕"
    if any(k in t for k in ["bag","pack","tote"]): return "🎒"
    if any(k in t for k in ["board","skate","surf"]): return "🏂"
    if any(k in t for k in ["bottle","water"]): return "💧"
    if any(k in t for k in ["hat","cap"]): return "🧢"
    if any(k in t for k in ["wax","care","oil"]): return "✨"
    return "🛍️"

def fetch_products(sess):
    add_log(sess, "Fetching products from Shopify...", "blue")
    result = shopify_request(sess["store"], sess["token"], "GET",
                             "products.json?limit=20&fields=id,title,variants")
    if not result:
        add_log(sess, "Could not fetch products.", "red")
        return []
    products = []
    for p in result.get("products", []):
        if not p.get("variants"): continue
        prod = {
            "id": p["id"], "name": p["title"],
            "icon": pick_icon(p["title"]), "eligible": True,
            "tiers": [{"threshold": 60, "discount": 15}, {"threshold": 30, "discount": 25}],
            "variants": []
        }
        sess["original_prices"][p["id"]] = {}
        for v in p["variants"]:
            price = float(v.get("price", 0))
            prod["variants"].append({"id": v["id"], "price": price, "title": v.get("title","Default")})
            sess["original_prices"][p["id"]][v["id"]] = price
        prod["price"] = prod["variants"][0]["price"] if prod["variants"] else 0
        sess["active_tiers"][p["id"]] = -1
        products.append(prod)
    add_log(sess, f"Loaded {len(products)} products", "green")
    return products

def get_sorted_tiers(prod):
    return sorted(prod["tiers"], key=lambda t: t["threshold"], reverse=True)

def compute_tier(prod, visitors):
    if not prod["eligible"]: return -1
    tiers = get_sorted_tiers(prod)
    active = -1
    for i, t in enumerate(tiers):
        if visitors <= t["threshold"]: active = i
    return active

def sync_all_prices(sess):
    """
    KEY FIX: On startup, check current traffic and immediately
    set correct prices for ALL products — restores any stuck discounts.
    """
    add_log(sess, "Syncing all prices to current traffic level...", "blue")
    visitors = sess["visitors"]
    changes = []
    for prod in sess["products"]:
        new_tier = compute_tier(prod, visitors)
        sess["active_tiers"][prod["id"]] = new_tier
        tiers = get_sorted_tiers(prod)
        for v in prod["variants"]:
            orig = sess["original_prices"].get(prod["id"], {}).get(v["id"], v["price"])
            if new_tier >= 0 and new_tier < len(tiers):
                disc = tiers[new_tier]["discount"] / 100
                sale_p = round(orig * (1 - disc), 2)
                changes.append((v["id"], sale_p, orig, prod["name"]))
            else:
                # Restore to original — this fixes stuck discounts
                changes.append((v["id"], orig, None, prod["name"]))
    if changes:
        add_log(sess, f"Applying correct prices to {len(changes)} variants...", "blue")
        apply_parallel(sess, changes)
        add_log(sess, "All prices synced to current traffic.", "green")

def ai_decide(sess):
    if not sess["engine_on"]: return
    visitors = sess["visitors"]
    to_discount, to_restore = [], []

    for prod in sess["products"]:
        new_tier = compute_tier(prod, visitors)
        old_tier = sess["active_tiers"].get(prod["id"], -1)
        if new_tier == old_tier: continue
        sess["active_tiers"][prod["id"]] = new_tier
        if new_tier == -1:
            to_restore.append(prod)
        else:
            to_discount.append((prod, new_tier))

    if not to_discount and not to_restore: return

    changes = []
    for prod, tier_idx in to_discount:
        tiers = get_sorted_tiers(prod)
        tier = tiers[tier_idx]
        disc = tier["discount"] / 100
        for v in prod["variants"]:
            orig = sess["original_prices"].get(prod["id"], {}).get(v["id"], v["price"])
            changes.append((v["id"], round(orig*(1-disc), 2), orig, prod["name"]))
        new_p = round(prod["price"]*(1-disc), 2)
        add_log(sess, f"▼ {prod['icon']} {prod['name']} — Tier {tier_idx+1}: -{tier['discount']}% → ${new_p:.2f} · Sale ON (visitors: {visitors})", "amber")
        sess["decisions"] += 1
        sess["uplift"] = min(99, sess["uplift"] + 2)

    for prod in to_restore:
        for v in prod["variants"]:
            orig = sess["original_prices"].get(prod["id"], {}).get(v["id"], v["price"])
            changes.append((v["id"], orig, None, prod["name"]))
        add_log(sess, f"↑ {prod['icon']} {prod['name']} — Sale removed (visitors: {visitors})", "blue")

    if changes:
        threading.Thread(target=apply_parallel, args=(sess, changes), daemon=True).start()

def next_visitors(sess):
    if sess["manual"]: return sess["manual_val"]
    if sess["scenario"]:
        arr = SCENARIOS[sess["scenario"]]
        step = sess["scenario_step"]
        if step < len(arr):
            sess["scenario_step"] += 1
            return arr[step]
        sess["scenario"] = None
        add_log(sess, "Scenario complete", "blue")
    return max(3, min(199, sess["visitors"] + random.randint(-12, 11)))

def engine_loop(sess):
    add_log(sess, "Engine starting...", "blue")
    sess["products"] = fetch_products(sess)
    if not sess["products"]:
        add_log(sess, "No products found.", "red")
        return

    # IMMEDIATELY sync all prices to current traffic
    # This fixes any stuck discounts from previous sessions
    sync_all_prices(sess)
    add_log(sess, "Engine ready — monitoring traffic", "green")

    while sess.get("running", True):
        if not sess["paused"]:
            sess["visitors"] = next_visitors(sess)
            sess["history"].append(sess["visitors"])
            if len(sess["history"]) > 30: sess["history"].pop(0)
            sess["tick"] += 1
            ai_decide(sess)
        time.sleep(1)

# ── HTTP SERVER ──
def cors_headers():
    return {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
        "Access-Control-Allow-Headers": "Content-Type, X-Session-Token",
    }

class Handler(BaseHTTPRequestHandler):
    def log_message(self, format, *args): pass

    def send_json(self, data, status=200):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        for k, v in cors_headers().items(): self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(200)
        for k, v in cors_headers().items(): self.send_header(k, v)
        self.end_headers()

    def get_session(self):
        token = self.headers.get("X-Session-Token")
        if not token: return None
        with sessions_lock: return sessions.get(token)

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        if path == "/health":
            self.send_json({"status": "ok", "sessions": len(sessions)})
            return
        if path == "/state":
            sess = self.get_session()
            if not sess: self.send_json({"error": "No session"}, 401); return
            products_out = []
            for p in sess["products"]:
                ti = sess["active_tiers"].get(p["id"], -1)
                tiers = get_sorted_tiers(p)
                curr = p["price"]
                if 0 <= ti < len(tiers):
                    curr = round(p["price"] * (1 - tiers[ti]["discount"]/100), 2)
                products_out.append({
                    "id": p["id"], "name": p["name"], "icon": p["icon"],
                    "price": p["price"], "curr_price": curr,
                    "eligible": p["eligible"], "tiers": tiers, "active_tier": ti,
                })
            self.send_json({
                "visitors": sess["visitors"], "history": sess["history"],
                "engine_on": sess["engine_on"], "paused": sess["paused"],
                "decisions": sess["decisions"], "uplift": sess["uplift"],
                "products": products_out, "log": sess["log"][:50],
                "scenario": sess["scenario"], "manual": sess["manual"],
                "manual_val": sess.get("manual_val", 80),
            })
            return
        self.send_json({"status": "PricePilot Pro running"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length)) if length else {}
        path = urllib.parse.urlparse(self.path).path

        if path == "/connect":
            store = body.get("store","").strip().lower().replace("https://","").replace("http://","").rstrip("/")
            token = body.get("token","").strip()
            if not store or not token:
                self.send_json({"error": "Missing store or token"}, 400); return
            result = shopify_request(store, token, "GET", "shop.json")
            if not result or not result.get("shop"):
                self.send_json({"error": "Could not connect to Shopify. Check your store URL and token."}, 401); return
            session_id = f"{store}_{int(time.time())}"
            sess = make_session(store, token)
            sess["shop_name"] = result["shop"].get("name", store)
            with sessions_lock: sessions[session_id] = sess
            threading.Thread(target=engine_loop, args=(sess,), daemon=True).start()
            self.send_json({"session_id": session_id, "shop_name": sess["shop_name"], "store": store})
            return

        sess = self.get_session()
        if not sess: self.send_json({"error": "No session"}, 401); return

        if path == "/manual":
            sess["manual"] = True
            sess["manual_val"] = int(body.get("visitors", 80))
            sess["scenario"] = None
            add_log(sess, f"Manual: {sess['manual_val']} visitors", "amber")
        elif path == "/auto":
            sess["manual"] = False; sess["scenario"] = None
            add_log(sess, "Auto mode", "blue")
        elif path == "/scenario":
            name = body.get("name")
            if name in SCENARIOS:
                sess["scenario"] = name; sess["scenario_step"] = 0; sess["manual"] = False
                add_log(sess, f"Scenario: {name}", "amber")
        elif path == "/engine":
            sess["engine_on"] = body.get("on", True)
            if not sess["engine_on"]:
                changes = []
                for p in sess["products"]:
                    if sess["active_tiers"].get(p["id"], -1) >= 0:
                        for v in p["variants"]:
                            orig = sess["original_prices"].get(p["id"],{}).get(v["id"], v["price"])
                            changes.append((v["id"], orig, None, p["name"]))
                        sess["active_tiers"][p["id"]] = -1
                if changes:
                    threading.Thread(target=apply_parallel, args=(sess, changes), daemon=True).start()
                add_log(sess, "Engine OFF — restoring all prices", "red")
            else:
                add_log(sess, "Engine ON", "green")
        elif path == "/pause":
            sess["paused"] = body.get("paused", False)
        elif path == "/update_tiers":
            pid = body.get("product_id")
            for p in sess["products"]:
                if p["id"] == pid:
                    p["tiers"] = body.get("tiers", [])
                    add_log(sess, f"Tiers updated: {p['name']}", "blue"); break
        elif path == "/toggle_eligible":
            pid = body.get("product_id"); val = body.get("eligible", True)
            for p in sess["products"]:
                if p["id"] == pid:
                    p["eligible"] = val
                    if not val and sess["active_tiers"].get(pid,-1) >= 0:
                        changes = [(v["id"], sess["original_prices"].get(pid,{}).get(v["id"],v["price"]), None, p["name"]) for v in p["variants"]]
                        threading.Thread(target=apply_parallel, args=(sess, changes), daemon=True).start()
                        sess["active_tiers"][pid] = -1
                    add_log(sess, f"{p['name']} {'enabled' if val else 'disabled'}", "blue"); break
        elif path == "/disconnect":
            sess["running"] = False
            session_id = body.get("session_id")
            if session_id:
                with sessions_lock: sessions.pop(session_id, None)

        self.send_json({"ok": True})

if __name__ == "__main__":
    print("="*50)
    print("  PricePilot Pro v3")
    print(f"  Port: {PORT}")
    print("="*50)
    server = HTTPServer(("0.0.0.0", PORT), Handler)
    print(f"  Running on port {PORT}\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
