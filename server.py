from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File, HTTPException
from fastapi.responses import HTMLResponse, FileResponse
from urllib.parse import quote
import uvicorn, socket, json, re, base64, time, os
from pathlib import Path

app = FastAPI()

# ---------- Конфиг ----------
UPLOAD_DIR = Path("music")
UPLOAD_DIR.mkdir(exist_ok=True)

LOCAL_MUSIC_DIRS = [
    Path.home() / "Music",
    Path.home() / "Музыка",
    Path("/run/media"),
    Path("/media"),
    Path("/mnt"),
]

AUDIO_EXTS = {".mp3", ".flac", ".ogg", ".wav", ".m4a", ".aac", ".opus", ".wma"}
MAX_DEPTH = 6

# ---------- Состояние ----------
players: set[WebSocket] = set()
phones: set[WebSocket] = set()
state = {"playing": False, "name": None, "url": None, "t": 0.0, "duration": 0.0}

# ---------- Скан локальной музыки ----------
_scan = {"ts": 0, "tracks": []}


def scan_local() -> list[dict]:
    now = time.time()
    if now - _scan["ts"] < 30 and _scan["tracks"]:
        return _scan["tracks"]
    tracks, seen = [], set()
    for root in LOCAL_MUSIC_DIRS:
        if not root.exists():
            continue
        try:
            for dirpath, dirnames, filenames in os.walk(root):
                depth = dirpath[len(str(root)):].count(os.sep)
                if depth > MAX_DEPTH:
                    dirnames[:] = []
                    continue
                for f in filenames:
                    p = Path(dirpath) / f
                    if p.suffix.lower() not in AUDIO_EXTS:
                        continue
                    try:
                        real = p.resolve()
                        if str(real) in seen or not real.is_file():
                            continue
                        seen.add(str(real))
                        tracks.append({
                            "path": str(real),
                            "name": p.name,
                            "parent": p.parent.name,
                            "size": p.stat().st_size,
                        })
                    except (OSError, PermissionError):
                        continue
        except PermissionError:
            continue
    tracks.sort(key=lambda t: t["name"].lower())
    _scan["ts"] = now
    _scan["tracks"] = tracks
    return tracks


# ---------- ID треков ----------
def safe_name(filename: str) -> str:
    name = Path(filename).name
    name = re.sub(r'[^\w\s.\-()\[\]А-Яа-яЁё]', '_', name).strip()
    return name or "track"


def unique_upload(name: str) -> Path:
    p = UPLOAD_DIR / name
    if not p.exists():
        return p
    stem, ext = p.stem, p.suffix
    i = 2
    while True:
        p = UPLOAD_DIR / f"{stem} ({i}){ext}"
        if not p.exists():
            return p
        i += 1


def tid_for_upload(name: str) -> str:
    return "upload:" + name


def tid_for_local(abs_path: str) -> str:
    return "local:" + base64.urlsafe_b64encode(abs_path.encode()).decode().rstrip("=")


def resolve_tid(tid: str) -> Path | None:
    source, _, rest = tid.partition(":")
    if source == "upload":
        p = (UPLOAD_DIR / rest).resolve()
        if UPLOAD_DIR.resolve() in p.parents and p.is_file():
            return p
    elif source == "local":
        pad = 4 - len(rest) % 4
        if pad != 4:
            rest += "=" * pad
        try:
            path = Path(base64.urlsafe_b64decode(rest).decode()).resolve()
            if not path.is_file():
                return None
            for root in LOCAL_MUSIC_DIRS:
                try:
                    path.relative_to(root.resolve())
                    return path
                except ValueError:
                    continue
        except Exception:
            return None
    return None


def stream_url(tid: str) -> str:
    return f"/stream?tid={quote(tid)}"


async def broadcast(clients: set[WebSocket], text: str):
    for ws in list(clients):
        try:
            await ws.send_text(text)
        except Exception:
            clients.discard(ws)


# ---------- Страницы ----------
@app.get("/")
async def root():
    return HTMLResponse('<a href="/player">Плеер</a> | <a href="/phone">Пульт</a>')


@app.get("/player")
async def player_page():
    return FileResponse("static/player.html")


@app.get("/phone")
async def phone_page():
    return FileResponse("static/phone.html")


# ---------- API ----------
@app.get("/library")
async def library():
    uploaded = []
    for p in sorted(UPLOAD_DIR.iterdir(), key=lambda x: x.stat().st_mtime, reverse=True):
        if p.is_file() and p.suffix.lower() in AUDIO_EXTS:
            tid = tid_for_upload(p.name)
            uploaded.append({
                "id": tid, "name": p.name,
                "url": stream_url(tid), "size": p.stat().st_size,
            })
    local = []
    for t in scan_local():
        tid = tid_for_local(t["path"])
        local.append({
            "id": tid, "name": t["name"], "parent": t["parent"],
            "url": stream_url(tid), "size": t["size"],
        })
    return {"uploaded": uploaded, "local": local}


@app.get("/stream")
async def stream(tid: str):
    path = resolve_tid(tid)
    if not path:
        raise HTTPException(404)
    return FileResponse(path)


@app.post("/upload")
async def upload(file: UploadFile = File(...)):
    name = safe_name(file.filename)
    path = unique_upload(name)
    with open(path, "wb") as f:
        while chunk := await file.read(1 << 16):
            f.write(chunk)
    final = path.name
    tid = tid_for_upload(final)
    await broadcast(players, json.dumps({
        "type": "play", "url": stream_url(tid), "name": final,
    }))
    return {"ok": True, "tid": tid, "name": final, "url": stream_url(tid)}


@app.post("/play-track")
async def play_track(payload: dict):
    tid = payload.get("tid", "")
    path = resolve_tid(tid)
    if not path:
        raise HTTPException(404)
    await broadcast(players, json.dumps({
        "type": "play", "url": stream_url(tid), "name": path.name,
    }))
    return {"ok": True}


@app.delete("/library/upload/{name}")
async def delete_upload(name: str):
    p = (UPLOAD_DIR / name).resolve()
    if UPLOAD_DIR.resolve() not in p.parents or not p.is_file():
        raise HTTPException(404)
    p.unlink()
    return {"ok": True}


# ---------- WebSocket ----------
@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    role = ws.query_params.get("role")
    if role == "player":
        players.add(ws)
        try:
            while True:
                data = json.loads(await ws.receive_text())
                if data.get("type") == "state":
                    for k in ("playing", "name", "url", "t", "duration"):
                        if k in data:
                            state[k] = data[k]
                    await broadcast(phones, json.dumps({"type": "state", **state}))
        except WebSocketDisconnect:
            players.discard(ws)
    else:
        phones.add(ws)
        try:
            await ws.send_text(json.dumps({"type": "state", **state}))
            while True:
                msg = await ws.receive_text()
                await broadcast(players, msg)
        except WebSocketDisconnect:
            phones.discard(ws)


# ---------- Запуск ----------
def local_ip() -> str:
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("8.8.8.8", 80))
        return s.getsockname()[0]
    except Exception:
        return "127.0.0.1"
    finally:
        s.close()


if __name__ == "__main__":
    ip = local_ip()
    found = [str(d) for d in LOCAL_MUSIC_DIRS if d.exists()]
    print(f"\n  Плеер (ноутбук):   http://localhost:8000/player")
    print(f"  Пульт (телефон):   http://{ip}:8000/phone")
    print(f"  Загрузки:          {UPLOAD_DIR.resolve()}")
    print(f"  Локальная музыка:  {', '.join(found) or 'папки не найдены'}\n")
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")