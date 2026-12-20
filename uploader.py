# language: Python, file: uploader.py
import os, json, time, subprocess, threading, requests
from upstash_redis import Redis

TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")
if not TASK_ID or not UPSTASH_URL:
    raise SystemExit("[uploader] TASK_ID/UPSTASH_URL missing")

redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

IDX_KEY = "upload:gofile_idx"

def _load_tokens():
    toks = []
    legacy = (os.environ.get("GOFILE_TOKEN") or "").strip()
    if legacy:
        toks.append(legacy)
    for i in range(1, 17):
        v = (os.environ.get(f"GOFILE_TOKEN_{i}") or "").strip()
        if v:
            toks.append(v)
    seen, out = set(), []
    for t in toks:
        if t not in seen:
            seen.add(t); out.append(t)
    return out

GOFILE_TOKENS = _load_tokens()

def load_idx() -> int:
    try:
        v = redis.get(IDX_KEY)
        return int(v) if v is not None else 0
    except Exception:
        return 0

def save_idx(i: int):
    try:
        redis.set(IDX_KEY, str(i))
    except Exception:
        pass

def _guest_token() -> str:
    return requests.post("https://api.gofile.io/accounts", timeout=30).json()["data"]["token"]

def _upload_one(path: str, token: str, timeout: int = 3600) -> str:
    srv = requests.get("https://api.gofile.io/servers", timeout=30).json()["data"]["servers"][0]["name"]
    cmd = [
        "curl", "-sS", "--fail",
        "--retry", "3", "--retry-delay", "5",
        "--speed-limit", "1024", "--speed-time", "30",
        "--connect-timeout", "30", "--max-time", str(timeout),
        "-F", f"file=@{path}",
        "-F", f"token={token}",
        f"https://{srv}.gofile.io/uploadFile",
    ]
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"curl rc={r.returncode}: {r.stderr[:200]}")
    try:
        j = json.loads(r.stdout)
    except Exception:
        raise RuntimeError(f"gofile non-json: {r.stdout[:200]}")
    if j.get("status") != "ok":
        raise RuntimeError(f"gofile status: {j}")
    url = j.get("data", {}).get("downloadPage")
    if not url:
        raise RuntimeError(f"gofile no url: {j}")
    return url

def upload_round_robin(path: str, status_cb=None) -> str:
    tokens = list(GOFILE_TOKENS) or [_guest_token()]
    n = len(tokens)
    start = load_idx() % n
    errors = []

    stop_hb = threading.Event()
    def heartbeat():
        while not stop_hb.is_set():
            try:
                if status_cb:
                    status_cb(f"Uploading {os.path.basename(path)}...")
            except Exception:
                pass
            stop_hb.wait(10)

    t = threading.Thread(target=heartbeat, daemon=True)
    t.start()
    try:
        for step in range(n):
            idx = (start + step) % n
            tok = tokens[idx]
            try:
                url = _upload_one(path, tok)
                save_idx((idx + 1) % n)
                print(f"[UPLOAD] token[{idx}] ok -> {url}", flush=True)
                return url
            except Exception as e:
                errors.append(f"token[{idx}]: {e}")
                print(f"[UPLOAD] token[{idx}] fail: {e}", flush=True)
    finally:
        stop_hb.set()
        t.join(timeout=15)

    # sab tokens fail -> guest fallback
    try:
        url = _upload_one(path, _guest_token())
        print(f"[UPLOAD] guest fallback ok -> {url}", flush=True)
        return url
    except Exception as e:
        errors.append(f"guest: {e}")

    raise RuntimeError("all uploaders failed:\n" + "\n".join(errors))
