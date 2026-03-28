#!/usr/bin/env python3
"""
PricePilot Pro — Backend Server
Hosts on Railway, talks to Shopify API, solves CORS completely.
"""

import json, time, math, random, threading, queue, os
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.request import urlopen, Request
from urllib.error import URLError, HTTPError
import urllib.parse

PORT = int(os.environ.get('PORT', 8888))
RATE = 0.6  # seconds between Shopify API calls

# ── IN-MEMORY STORE ──
# Each connected store gets its own session
sessions = {}  # token -> session data
sessions_lock = threading.Lock()

def make_session(store, token):
    return {
        "store": store,
        "token": token,
        "visitors": 90,
        "history": [90] * 30,
        "engine_on": True,
        "paused": False,
        "manual": False,
        "manual_val": 90,
        "scenario": None,
        "scenario_step": 0,
        "decisions": 0,
        "uplift": 0,
        "products": [],
        "active_tiers": {},
        "original_prices": {},
        "log": [],
        "tick": 0,
        "price_queue": queue.Queue(),
        "api_running": False,
        "pending": {},
    }

SCENARIOS = {
    "crash": [max(3, int(90-i*2.5)) for i in range(40)],
    "spike": [min(185, int(10+i*5)) for i in range(40)],
    "wave":  [int(55+math.sin(i*0.32)*48) for i in range(80)],
    "slow":  [max(5, int(105-i*1.8)) for i in range(60)],
}

# ── SHOPIFY API ──
def shopify_get(store, token, endpoint):
    url = f"https://{store}/admin/api/2023-10/{endpoint}"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
    req = Request(url, headers=headers, method="GET")
    try:
        with urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())
    except Exception as e:
        return None

def shopify_put(store, token, endpoint, data):
    url = f"https://{store}/admin/api/2023-10/{endpoint}"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
    req = Request(url, data=json.dumps(data).encode(), headers=headers, method="PUT")
    try:
        with urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())
    except Exception as e:
        return None

# ── PRICE WORKER ──
def price_worker(sess):
    while True:
        try:
            task = sess["price_queue"].get(timeout=5)
            if task is None: break
            vid, sale_p, comp_p, label = task
            payload = {"variant": {"id": vid, "price": f"{sale_p:.2f}",
                       "compare_at_price": f"{comp_p:.2f}" if comp_p else None}}
            result = shopify_put(sess["store"], sess["token"], f"variants/{vid}.json", payload)
            if result:
                add_log(sess, f"  ✓ {label} → ${sale_p:.2f}" + (f" (Sale badge)" if comp_p else ""), "green")
            else:
                add_log(sess, f"  ✗ Failed: {label}", "red")
            # Remove from pending
            sess["pending"].pop(vid, None)
            sess["price_queue"].task_done()
            time.sleep(RATE)
        except queue.Empty:
            continue

def queue_price(sess, vid, sale_p, comp_p, label):
    sess["pending"][vid] = (vid, sale_p, comp_p, label)
    # Drain existing queue and rebuild with latest values
    # (simple approach: just put latest on queue, worker uses it)
    sess["price_queue"].put((vid, sale_p, comp_p, label))

def clear_product_queue(sess, prod):
    # Mark variants as having newer instructions
    # New queue items will overwrite via pending dict
    for v in prod["variants"]:
        sess["pending"].pop(v["id"], None)

# ── LOGGING ──
def add_log(sess, msg, color="gray"):
    entry = {"time": time.strftime("%H:%M:%S"), "msg": msg, "color": color}
    sess["log"].insert(0, entry)
    if len(sess["log"]) > 100: sess["log"].pop()
    print(f"[{sess['store']}][{entry['time']}] {msg}")

# ── PRODUCTS ──
def fetch_products(sess):
    add_log(sess, "Fetching products from Shopify...", "blue")
    result = shopify_get(sess["store"], sess["token"], "products.json?limit=20&fields=id,title,variants")
    if not result:
        add_log(sess, "Could not fetch products. Check token scopes.", "red")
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
            prod["variants"].append({"id": v["id"], "price": price, "title": v.get("title", "Default")})
            sess["original_prices"][p["id"]][v["id"]] = price
        prod["price"] = prod["variants"][0]["price"] if prod["variants"] else 0
        sess["active_tiers"][p["id"]] = -1
        products.append(prod)
    add_log(sess, f"Loaded {len(products)} products", "green")
    return products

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

def get_sorted_tiers(prod):
    return sorted(prod["tiers"], key=lambda t: t["threshold"], reverse=True)

def compute_tier(prod, visitors):
    if not prod["eligible"]: return -1
    tiers = get_sorted_tiers(prod)
    active = -1
    for i, t in enumerate(tiers):
        if visitors <= t["threshold"]: active = i
    return active

def apply_tier(sess, prod, tier_idx):
    tiers = get_sorted_tiers(prod)
    if tier_idx < 0 or tier_idx >= len(tiers):
        return restore_prices(sess, prod)
    disc = tiers[tier_idx]["discount"] / 100
    for v in prod["variants"]:
        orig = sess["original_prices"].get(prod["id"], {}).get(v["id"], v["price"])
        sale_p = round(orig * (1 - disc), 2)
        queue_price(sess, v["id"], sale_p, orig, prod["name"])

def restore_prices(sess, prod):
    for v in prod["variants"]:
        orig = sess["original_prices"].get(prod["id"], {}).get(v["id"], v["price"])
        queue_price(sess, v["id"], orig, None, f"{prod['name']} (restore)")

def ai_decide(sess):
    if not sess["engine_on"]: return
    visitors = sess["visitors"]
    for prod in sess["products"]:
        new_tier = compute_tier(prod, visitors)
        old_tier = sess["active_tiers"].get(prod["id"], -1)
        if new_tier == old_tier: continue
        sess["active_tiers"][prod["id"]] = new_tier
        tiers = get_sorted_tiers(prod)
        if new_tier == -1:
            restore_prices(sess, prod)
            add_log(sess, f"↑ {prod['icon']} {prod['name']} — Sale removed (visitors: {visitors})", "blue")
        else:
            t = tiers[new_tier]
            new_p = round(prod["price"] * (1 - t["discount"]/100), 2)
            apply_tier(sess, prod, new_tier)
            add_log(sess, f"▼ {prod['icon']} {prod['name']} — Tier {new_tier+1}: -{t['discount']}% → ${new_p} · Sale badge ON (visitors: {visitors})", "amber")
            sess["decisions"] += 1
            sess["uplift"] = min(99, sess["uplift"] + 2)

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
        add_log(sess, "No products found. Check API token scopes.", "red")
    else:
        add_log(sess, f"Engine ready — {len(sess['products'])} products monitored", "green")
    
    # Start price worker
    t = threading.Thread(target=price_worker, args=(sess,), daemon=True)
    t.start()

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
        for k, v in cors_headers().items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(200)
        for k, v in cors_headers().items():
            self.send_header(k, v)
        self.end_headers()

    def get_session(self):
        token = self.headers.get("X-Session-Token")
        if not token: return None
        with sessions_lock:
            return sessions.get(token)

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path

        if path == "/health":
            self.send_json({"status": "ok", "sessions": len(sessions)})
            return

        if path == "/state":
            sess = self.get_session()
            if not sess:
                self.send_json({"error": "No session"}, 401)
                return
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
            })
            return

        self.send_json({"status": "PricePilot Pro running"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = json.loads(self.rfile.read(length)) if length else {}
        path = urllib.parse.urlparse(self.path).path

        if path == "/connect":
            store = body.get("store", "").strip().lower()
            token = body.get("token", "").strip()
            store = store.replace("https://", "").replace("http://", "").rstrip("/")

            if not store or not token:
                self.send_json({"error": "Missing store or token"}, 400)
                return

            # Test connection
            result = shopify_get(store, token, "shop.json")
            if not result or not result.get("shop"):
                self.send_json({"error": "Could not connect to Shopify. Check your store URL and token."}, 401)
                return

            # Create session
            session_id = f"{store}_{int(time.time())}"
            sess = make_session(store, token)
            sess["shop_name"] = result["shop"].get("name", store)
            sess["running"] = True

            with sessions_lock:
                sessions[session_id] = sess

            # Start engine in background
            t = threading.Thread(target=engine_loop, args=(sess,), daemon=True)
            t.start()

            self.send_json({
                "session_id": session_id,
                "shop_name": sess["shop_name"],
                "store": store,
            })
            return

        # All other endpoints need a session
        sess = self.get_session()
        if not sess:
            self.send_json({"error": "No session"}, 401)
            return

        if path == "/manual":
            sess["manual"] = True
            sess["manual_val"] = int(body.get("visitors", 80))
            sess["scenario"] = None
            add_log(sess, f"Manual: {sess['manual_val']} visitors", "amber")

        elif path == "/auto":
            sess["manual"] = False
            sess["scenario"] = None
            add_log(sess, "Auto mode", "blue")

        elif path == "/scenario":
            name = body.get("name")
            if name in SCENARIOS:
                sess["scenario"] = name
                sess["scenario_step"] = 0
                sess["manual"] = False
                add_log(sess, f"Scenario: {name}", "amber")

        elif path == "/engine":
            sess["engine_on"] = body.get("on", True)
            if not sess["engine_on"]:
                for p in sess["products"]:
                    if sess["active_tiers"].get(p["id"], -1) >= 0:
                        restore_prices(sess, p)
                        sess["active_tiers"][p["id"]] = -1
                add_log(sess, "Engine OFF — restoring prices", "red")
            else:
                add_log(sess, "Engine ON", "green")

        elif path == "/pause":
            sess["paused"] = body.get("paused", False)

        elif path == "/update_tiers":
            pid = body.get("product_id")
            for p in sess["products"]:
                if p["id"] == pid:
                    p["tiers"] = body.get("tiers", [])
                    add_log(sess, f"Tiers updated: {p['name']}", "blue")
                    break

        elif path == "/toggle_eligible":
            pid = body.get("product_id")
            val = body.get("eligible", True)
            for p in sess["products"]:
                if p["id"] == pid:
                    p["eligible"] = val
                    if not val and sess["active_tiers"].get(pid, -1) >= 0:
                        restore_prices(sess, p)
                        sess["active_tiers"][pid] = -1
                    add_log(sess, f"{p['name']} {'enabled' if val else 'disabled'}", "blue")
                    break

        elif path == "/disconnect":
            sess["running"] = False
            session_id = body.get("session_id")
            if session_id:
                with sessions_lock:
                    sessions.pop(session_id, None)
            add_log(sess, "Disconnected", "blue")

        self.send_json({"ok": True})

if __name__ == "__main__":
    print("=" * 50)
    print("  PricePilot Pro — Backend Server")
    print(f"  Port: {PORT}")
    print("=" * 50)
    server = HTTPServer(("0.0.0.0", PORT), Handler)
    print(f"  Server running on port {PORT}\n")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down...")
