import json
import os
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel
import requests

app = FastAPI(title="Go Realtime Engine", version="0.1.0")

OSRM_BASE = "https://router.project-osrm.org/route/v1/driving"

# Laravel API base URL (used for WebSocket driver auth + location forward)
LARAVEL_API_BASE = os.environ.get("LARAVEL_API_BASE_URL", "https://goapi.protechmm.com/api")

# Price config: base fare + per km (adjust as needed)
BASE_FARE = 1000.0   # base amount
PER_KM = 500.0       # per kilometer


class EstimatePriceRequest(BaseModel):
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: float
    dropoff_lng: float


class EstimatePriceResponse(BaseModel):
    distance_km: float
    duration_minutes: float
    price: float


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/estimate-price", response_model=EstimatePriceResponse)
def estimate_price(body: EstimatePriceRequest):
    """Call OSRM for road distance/duration; return canonical km and price (server is truth)."""
    # OSRM URL uses longitude,latitude order
    coords = f"{body.pickup_lng},{body.pickup_lat};{body.dropoff_lng},{body.dropoff_lat}"
    url = f"{OSRM_BASE}/{coords}?overview=false"
    try:
        r = requests.get(url, timeout=10)
        r.raise_for_status()
    except requests.RequestException as e:
        raise HTTPException(status_code=502, detail=f"OSRM request failed: {e}")

    data = r.json()
    routes = data.get("routes") or []
    if not routes:
        raise HTTPException(status_code=404, detail="No route found")

    route = routes[0]
    distance_meters = route.get("distance") or 0
    duration_seconds = route.get("duration") or 0
    distance_km = round(distance_meters / 1000, 2)
    duration_minutes = round(duration_seconds / 60, 1)

    price = BASE_FARE + (PER_KM * distance_km)
    price = round(price, 2)

    return EstimatePriceResponse(
        distance_km=distance_km,
        duration_minutes=duration_minutes,
        price=price,
    )


# --- WebSocket: driver location (replaces HTTP POST from app; we forward to Laravel) ---


@app.websocket("/ws/driver")
async def websocket_driver(websocket: WebSocket):
    """
    Driver connects with first message: {"type": "auth", "token": "<sanctum token>"}.
    Then sends {"latitude": float, "longitude": float} (or {"type": "location", ...}).
    We validate token with Laravel and forward each location to Laravel POST /driver/location.
    """
    await websocket.accept()
    driver_token = None
    driver_id = None

    try:
        # 1) First message must be auth
        raw = await websocket.receive_text()
        data = json.loads(raw)
        if data.get("type") != "auth" or not data.get("token"):
            await websocket.close(code=4001, reason="Send auth first: { \"type\": \"auth\", \"token\": \"<token>\" }")
            return
        driver_token = data["token"].strip()

        # 2) Validate token with Laravel and ensure user is driver
        try:
            r = requests.get(
                f"{LARAVEL_API_BASE}/me",
                headers={"Authorization": f"Bearer {driver_token}", "Accept": "application/json"},
                timeout=10,
            )
            r.raise_for_status()
            me = r.json()
            user = me.get("data") or me
            if user.get("role") != "driver":
                await websocket.close(code=4003, reason="Only drivers can use this connection")
                return
            driver_id = user.get("id")
        except requests.RequestException as e:
            await websocket.close(code=4002, reason="Invalid token or API unreachable")
            return

        # 3) Optional: send ack
        await websocket.send_text(json.dumps({"type": "auth_ok", "driver_id": driver_id}))

        # 4) Handle location messages and forward to Laravel
        while True:
            raw = await websocket.receive_text()
            try:
                msg = json.loads(raw)
            except json.JSONDecodeError:
                continue
            lat = msg.get("latitude") if isinstance(msg.get("latitude"), (int, float)) else None
            lng = msg.get("longitude") if isinstance(msg.get("longitude"), (int, float)) else None
            if lat is None or lng is None:
                continue
            try:
                loc_r = requests.post(
                    f"{LARAVEL_API_BASE}/driver/location",
                    headers={
                        "Authorization": f"Bearer {driver_token}",
                        "Content-Type": "application/json",
                        "Accept": "application/json",
                    },
                    json={"latitude": lat, "longitude": lng},
                    timeout=5,
                )
                if loc_r.status_code != 200:
                    pass  # log if needed; don't close connection
            except requests.RequestException:
                pass

    except WebSocketDisconnect:
        pass
    except Exception:
        try:
            await websocket.close(code=1011, reason="Server error")
        except Exception:
            pass

