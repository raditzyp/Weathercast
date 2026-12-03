"""Monitor Nowcast BMKG: RSS feed + detail CAP per provinsi -> JSON untuk dashboard."""
import asyncio
import os
import re
import time
import xml.etree.ElementTree as ET
from collections import deque
from pathlib import Path

import httpx
from fastapi import FastAPI, Query, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

BASE_URL = "https://www.bmkg.go.id/alerts/nowcast"   # /{bahasa} = feed, /{bahasa}/{kode}_alert.xml = detail CAP
BAHASA = ("id", "en")
CACHE_TTL = 180            # detik
LIMIT_PER_MENIT = 55       # batas BMKG: 60 permintaan/menit per IP; sisakan margin
HEADERS = {"User-Agent": "nowcast-bmkg-dashboard/1.0"}
BASE = Path(__file__).parent
PUBLIC = BASE / "public"                      # index.html dan gambar/; di Vercel disajikan langsung oleh CDN
DI_VERCEL = bool(os.environ.get("VERCEL"))
CACHE_ALERTS = "public, s-maxage=180, stale-while-revalidate=300"
CACHE_FORECAST = "public, s-maxage=600, stale-while-revalidate=1200"

# Arti urgency, severity, certainty mengikuti standar CAP
SEVERITY = {"Extreme": "Luar biasa", "Severe": "Parah", "Moderate": "Sedang", "Minor": "Ringan", "Unknown": "Tidak diketahui"}
URGENCY = {"Immediate": "Segera", "Expected": "Diperkirakan", "Future": "Mendatang", "Past": "Sudah lewat", "Unknown": "Tidak diketahui"}
CERTAINTY = {"Observed": "Teramati", "Likely": "Kemungkinan besar", "Possible": "Mungkin", "Unlikely": "Kecil kemungkinan", "Unknown": "Tidak diketahui"}

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"   # gratis, tanpa API key, non-komersial (CC BY 4.0)
FORECAST_TTL = 600
_fc_cache: dict = {}

app = FastAPI(title="Nowcast BMKG")
if not DI_VERCEL:
    app.mount("/gambar", StaticFiles(directory=PUBLIC / "gambar", check_dir=False), name="gambar")
_cache: dict = {}
_lock = asyncio.Lock()
_sent: deque = deque()     # waktu permintaan keluar, untuk pembatas laju


async def jaga_laju():
    """Tunggu jika permintaan dalam 60 detik terakhir sudah mencapai batas."""
    while True:
        now = time.monotonic()
        while _sent and now - _sent[0] > 60:
            _sent.popleft()
        if len(_sent) < LIMIT_PER_MENIT:
            _sent.append(now)
            return
        await asyncio.sleep(60 - (now - _sent[0]) + 0.1)


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def text(el, name: str) -> str:
    for child in el.iter():
        if local(child.tag) == name and child.text:
            return child.text.strip()
    return ""


def parse_polygon(raw: str):
    """CAP: 'lat,lon lat,lon ...' -> [[lat, lon], ...]"""
    pts = []
    for pair in raw.split():
        try:
            lat, lon = pair.split(",")
            pts.append([float(lat), float(lon)])
        except ValueError:
            continue
    return pts


def kode_dari_link(link: str) -> str:
    m = re.search(r"/([^/]+)_alert\.xml", link)
    return m.group(1) if m else ""


def parse_cap(xml_bytes: bytes) -> dict:
    root = ET.fromstring(xml_bytes)
    info = next((e for e in root if local(e.tag) == "info"), root)
    areas = []
    for area in (e for e in info if local(e.tag) == "area"):
        polys = [parse_polygon(p.text or "") for p in area if local(p.tag) == "polygon"]
        areas.append({"nama": text(area, "areaDesc"), "poligon": [p for p in polys if p]})
    sev, urg, cer = (text(info, k) or "Unknown" for k in ("severity", "urgency", "certainty"))
    return {
        "id": text(root, "identifier"),
        "event": text(info, "event"),
        "headline": text(info, "headline"),
        "deskripsi": text(info, "description"),
        "severity": sev, "severity_id": SEVERITY.get(sev, sev),
        "urgency": urg, "urgency_id": URGENCY.get(urg, urg),
        "certainty": cer, "certainty_id": CERTAINTY.get(cer, cer),
        "mulai": text(info, "effective"),
        "berakhir": text(info, "expires"),
        "pembuat": text(info, "senderName"),
        "infografik": text(info, "web"),
        "wilayah": areas,
    }


async def ambil(client, url):
    await jaga_laju()
    r = await client.get(url)
    r.raise_for_status()
    return r.content


async def fetch_detail(client, sem, bahasa, item):
    async with sem:
        try:
            url = f"{BASE_URL}/{bahasa}/{item['kode']}_alert.xml"
            return {**item, **parse_cap(await ambil(client, url)), "error": None}
        except Exception as exc:   # satu provinsi gagal tidak menggagalkan yang lain
            return {**item, "id": item["kode"], "error": str(exc), "wilayah": []}


async def load_alerts(bahasa: str) -> dict:
    async with httpx.AsyncClient(headers=HEADERS, timeout=20, follow_redirects=True) as client:
        root = ET.fromstring(await ambil(client, f"{BASE_URL}/{bahasa}"))
        items = []
        for it in root.iter("item"):
            link = text(it, "link")
            if kode_dari_link(link):
                items.append({
                    "kode": kode_dari_link(link), "link": link,
                    "judul": text(it, "title"), "ringkasan": text(it, "description"),
                    "author": text(it, "author"), "dipublikasi": text(it, "pubDate"),
                })
        sem = asyncio.Semaphore(4)
        alerts = await asyncio.gather(*(fetch_detail(client, sem, bahasa, i) for i in items))
    return {"bahasa": bahasa, "pemutakhiran_bmkg": text(root, "lastBuildDate"),
            "diperbarui": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "jumlah": len(alerts), "peringatan": alerts}


@app.get("/api/alerts")
async def alerts(response: Response, bahasa: str = "id", refresh: bool = False):
    bahasa = bahasa if bahasa in BAHASA else "id"
    refresh = refresh and not DI_VERCEL      # di Vercel, cache CDN yang menjaga batas akses BMKG
    response.headers["Cache-Control"] = CACHE_ALERTS
    async with _lock:
        hit = _cache.get(bahasa)
        if refresh or not hit or time.time() - hit["at"] >= CACHE_TTL:
            try:
                _cache[bahasa] = {"at": time.time(), "data": await load_alerts(bahasa)}
            except Exception as exc:
                if not hit:
                    response.headers["Cache-Control"] = "no-store"
                    return {"error": f"Gagal mengambil data BMKG: {exc}", "peringatan": []}
                hit["data"]["catatan"] = "Data lama; BMKG tidak dapat dihubungi."
        return _cache[bahasa]["data"]


@app.get("/api/forecast")
async def forecast(response: Response, lat: float = Query(..., ge=-90, le=90), lon: float = Query(..., ge=-180, le=180)):
    """Prakiraan cuaca (Open-Meteo) untuk satu titik; koordinat dibulatkan agar cache efektif."""
    key = (round(lat, 2), round(lon, 2))
    response.headers["Cache-Control"] = CACHE_FORECAST
    hit = _fc_cache.get(key)
    if hit and time.time() - hit[0] < FORECAST_TTL:
        return hit[1]
    params = {
        "latitude": key[0], "longitude": key[1], "timezone": "auto", "forecast_days": 7,
        "wind_speed_unit": "ms", "forecast_minutely_15": 96,
        "current": "temperature_2m,apparent_temperature,weather_code,precipitation,is_day",
        "hourly": "temperature_2m,relative_humidity_2m,precipitation_probability,precipitation,weather_code,"
                  "wind_speed_10m,wind_direction_10m,surface_pressure,visibility,uv_index,dew_point_2m",
        "minutely_15": "precipitation",
        "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_sum,precipitation_probability_max",
    }
    try:
        async with httpx.AsyncClient(headers=HEADERS, timeout=15) as client:
            r = await client.get(FORECAST_URL, params=params)
            r.raise_for_status()
            data = r.json()
    except Exception as exc:
        if hit:
            return hit[1]
        response.headers["Cache-Control"] = "no-store"
        return {"error": f"Gagal mengambil prakiraan cuaca: {exc}"}
    if len(_fc_cache) > 500:
        _fc_cache.clear()
    _fc_cache[key] = (time.time(), data)
    return data


@app.get("/health")
async def health():
    """Untuk health check Railway: cepat dan tanpa panggilan ke luar."""
    return {"status": "ok"}


if not DI_VERCEL:                             # lokal: sajikan halaman; di Vercel, public/index.html dilayani CDN
    @app.get("/")
    async def index():
        return FileResponse(PUBLIC / "index.html")
