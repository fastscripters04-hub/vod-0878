# language: Python, file: uploader.py
import os, json, time, subprocess, threading, requests
from upstash_redis import Redis

TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")
if not TASK_ID or not UPSTASH_URL:
    raise SystemExit("[uploader] TASK_ID/UPSTASH_URL missing")

redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

# ---------- Tokens load ----------
def _load_tokens():
    pairs = []
    legacy = (os.environ.get("GOFILE_TOKEN") or "").strip()
    if legacy:
        pairs.append(("GOFILE_TOKEN", legacy))
    for i in range(1, 17):
        v = (os.environ.get(f"GOFILE_TOKEN_{i}") or "").strip()
        if v:
            pairs.append((f"GOFILE_TOKEN_{i}", v))
    seen, out = set(), []
    for label, t in pairs:
        if t not in seen:
            seen.add(t); out.append((label, t))
    return out

TOKEN_PAIRS   = _load_tokens()
GOFILE_TOKENS = [t for _, t in TOKEN_PAIRS]
TOKEN_LABELS  = [l for l, _ in TOKEN_PAIRS]

print(f"[uploader] Tokens loaded: {len(GOFILE_TOKENS)}", flush=True)
for i, label in enumerate(TOKEN_LABELS):
    print(f"[uploader]   [{i}] {label}", flush=True)
if len(GOFILE_TOKENS) < 2:
    print("[uploader] ⚠️  SIRF 1 TOKEN — rotation nahi hoga. GOFILE_TOKEN_1..7 workflow env check karo.", flush=True)

# ---------- IN-MEMORY rotation (thread-safe) ----------
_rot_lock  = threading.Lock()
_rot_state = {"next": 0}

def reset_rotation():
    with _rot_lock:
        _rot_state["next"] = 0
    print("[uploader] rotation reset -> token[0]", flush=True)

def _acquire_idx() -> int:
    n = len(GOFILE_TOKENS)
    if n == 0:
        return -1
    with _rot_lock:
        idx = _rot_state["next"] % n
        _rot_state["next"] = (idx + 1) % n
        return idx

def _guest_token() -> str:
    return requests.post("https://api.gofile.io/accounts", timeout=30).json()["data"]["token"]

# ---------- Single upload ----------
def _upload_one(path, token, timeout=1800) -> str:
    srv = requests.get("https://api.gofile.io/servers", timeout=30).json()["data"]["servers"][0]["name"]
    cmd = [
        "curl", "-sS", "--fail",
        "--retry", "1", "--retry-delay", "3",
        "--speed-limit", "2048", "--speed-time", "20",   # <2KB/s for 20s = freeze -> abort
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
        raise RuntimeError(f"non-json: {r.stdout[:200]}")
    if j.get("status") != "ok":
        raise RuntimeError(f"gofile: {j}")
    url = j.get("data", {}).get("downloadPage")
    if not url:
        raise RuntimeError(f"no url: {j}")
    return url

# ---------- Public: round-robin with continuous rotation ----------
def upload_round_robin(path, status_cb=None) -> str:
    """
    Continuous rotation across all chunks of all links.
    Chunk 1 -> token[0], chunk 2 -> token[1], ..., chunk 8 -> token[7], chunk 9 -> token[0].
    Fail -> next token try (automatic fallback).
    Sab fail -> guest fallback.
    """
    n = len(GOFILE_TOKENS)
    if n == 0:
        url = _upload_one(path, _guest_token())
        print(f"[UPLOAD] guest only -> {url}", flush=True)
        return url

    start = _acquire_idx()
    print(f"[UPLOAD] primary token[{start}] {TOKEN_LABELS[start]} <- {os.path.basename(path)}", flush=True)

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
            label = TOKEN_LABELS[idx]
            try:
                url = _upload_one(path, GOFILE_TOKENS[idx])
                print(f"[UPLOAD] {label} (idx={idx}) ✅ -> {url}", flush=True)
                return url
            except Exception as e:
                err = str(e)[:200]
                errors.append(f"{label}: {err}")
                print(f"[UPLOAD] {label} (idx={idx}) ❌ {err}", flush=True)
    finally:
        stop_hb.set()
        t.join(timeout=15)

    try:
        url = _upload_one(path, _guest_token())
        print(f"[UPLOAD] guest fallback ✅ -> {url}", flush=True)
        return url
    except Exception as e:
        errors.append(f"guest: {str(e)[:200]}")

    raise RuntimeError(" | ".join(errors))
