from fastapi import FastAPI, Request, HTTPException
import time
import redis
import requests
import json   # IMPORTANT FIX

app = FastAPI(title="Real-time Analytics API")

# Redis setup
r = redis.Redis(host="redis", port=6379, decode_responses=True)

RATE_LIMIT = 5
WINDOW = 60

# ---------------- RATE LIMITER ----------------
def rate_limiter(ip):
    key = f"rate:{ip}"
    count = r.get(key)
    if count and int(count) >= RATE_LIMIT:
        return False
    pipe = r.pipeline()
    pipe.incr(key, 1)
    pipe.expire(key, WINDOW)
    pipe.execute()
    return True

# ---------------- CIRCUIT BREAKER ----------------
FAIL_LIMIT = 3
RESET_TIME = 30

def circuit_open():
    state = r.get("circuit")
    if state == "open":
        last = r.get("circuit_time")
        if last and time.time() - float(last) > RESET_TIME:
            r.set("circuit", "half")
            return False
        return True
    return False

def record_failure():
    fails = r.incr("fails")
    if fails >= FAIL_LIMIT:
        r.set("circuit", "open")
        r.set("circuit_time", time.time())

def record_success():
    r.set("fails", 0)
    r.set("circuit", "closed")

# ---------------- RATE LIMIT MIDDLEWARE ----------------
@app.middleware("http")
async def limit(request: Request, call_next):
    ip = request.client.host
    if not rate_limiter(ip):
        raise HTTPException(status_code=429, detail="Rate limit exceeded")
    response = await call_next(request)
    return response

# ---------------- ROOT ----------------
@app.get("/")
def root():
    return {"message": "Analytics API running"}

# ---------------- EXTERNAL API + CIRCUIT BREAKER ----------------
@app.get("/external")
def external_data():
    if circuit_open():
        raise HTTPException(status_code=503, detail="Service unavailable (circuit open)")
    try:
        res = requests.get("https://api.coindesk.com/v1/bpi/currentprice.json", timeout=5)
        record_success()
        return res.json()
    except Exception:
        record_failure()
        raise HTTPException(status_code=500, detail="External service failed")

# ---------------- ANALYTICS + REDIS CACHE ----------------
@app.get("/analytics/{item}")
def analytics(item: str):
    try:
        cached = r.get(item)
        if cached:
            return {"source": "cache", "data": json.loads(cached)}

        data = {
            "item": item,
            "views": int(time.time()) % 1000
        }

        r.setex(item, 120, json.dumps(data))
        return {"source": "api", "data": data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
