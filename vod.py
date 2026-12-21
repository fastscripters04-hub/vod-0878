# language: python, file: vod.py
import os, sys, json, time, shutil, subprocess, requests, uuid, re, threading
from upstash_redis import Redis
from uploader import upload_round_robin, GOFILE_TOKENS, TOKEN_LABELS

TMP_DIR            = os.environ.get("TMP_DIR", "/tmp/vod_downloader")
CHUNK_SIZE_GB      = float(os.environ.get("CHUNK_SIZE_GB", "3.86"))
MAX_RETRY          = int(os.environ.get("MAX_RETRY", "10"))
RESET_PER_LINK     = os.environ.get("VOD_RESET_PER_LINK", "1").strip().lower() in ("1", "true", "yes")
TS_PACKET          = 188

TASK_ID            = os.environ.get("TASK_ID")
UPSTASH_URL        = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN      = os.environ.get("UPSTASH_TOKEN")
if not TASK_ID or not UPSTASH_URL:
    sys.exit(1)

redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

def log(tag, msg): print(f"[{tag}] {msg}", flush=True)
def fmt_size(b): return f"{b/1024**3:.2f} GB" if b >= 1024**3 else f"{b/1024**2:.2f} MB"
def fmt_time(sec): return f"{int(sec)}s" if sec < 60 else f"{int(sec//60)}m {int(sec%60)}s"

def update_status(status, msg="", link_num=0, total_links=0, chunk=0, total_chunks=0):
    try:
        redis.set(f"task:{TASK_ID}", json.dumps({
            "status": status, "message": msg,
            "link_num": link_num, "total_links": total_links,
            "chunk": chunk, "total_chunks": total_chunks
        }))
    except Exception:
        pass

def check_stop():
    try:
        if redis.get(f"cmd:vod:{TASK_ID}") == "stop":
            log("STOP", "Stop signal received. Exiting.")
            sys.exit(0)
    except Exception:
        pass

def safe_name(name: str, fallback: str) -> str:
    name = (name or "").strip()
    name = re.sub(r'[\\/:*?"<>|\r\n\t]+', '_', name)
    name = re.sub(r'\.(ts|mkv|mp4|m3u8)$', '', name, flags=re.I)
    name = name.strip(" .")[:120]
    return name or fallback

def q(s): return "'" + str(s).replace("'", "'\\''") + "'"
def hargs(h):
    a = []
    for k, v in h.items():
        a += ["-H", f"{k}: {v}"]
    return a

# ---------- Size probe ----------
def size_of(url, headers):
    try:
        h = dict(headers); h["Range"] = "bytes=0-0"
        r = requests.get(url, headers=h, allow_redirects=True, timeout=60, stream=True)
        cr = r.headers.get("Content-Range"); r.close()
        if cr and "/" in cr: return int(cr.split("/")[-1])
        cl = r.headers.get("Content-Length")
        if cl: return int(cl)
    except Exception as e:
        log("SIZE", f"fail: {e}")
    return 0

# ---------- Range slice ----------
def curl_range(url, headers, start, end, path, hdr_file):
    if os.path.exists(hdr_file): os.remove(hdr_file)
    cmd = ["curl", "-L", "-sS", "-f", "--connect-timeout", "30",
           "-r", f"{start}-{end}", "-D", hdr_file, "-o", "-"] + hargs(headers) + [url]
    sh = " ".join(q(x) for x in cmd) + f" >> {q(path)}"
    r = subprocess.run(["bash", "-c", sh], capture_output=True, text=True)
    return r.returncode, r.stderr

def parse_status_and_range(hdr_file):
    status, cr = 0, None
    try:
        for line in open(hdr_file, "r", errors="ignore"):
            s = line.strip()
            if s.startswith("HTTP/"):
                try: status = int(s.split()[1])
                except Exception: pass
            if s.lower().startswith("content-range:"): cr = s
    except Exception:
        pass
    if cr:
        try:
            p = cr.split("bytes", 1)[1].strip().split("/")[0].strip()
            a, b = p.split("-")
            return status, int(a), int(b)
        except Exception:
            pass
    return status, -1, -1

def fetch_slice(url, headers, start, end, temp_path):
    expected = end - start + 1
    attempt = 1
    while attempt <= MAX_RETRY:
        check_stop()
        existing = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
        if existing == expected:
            return True
        if existing > expected:
            with open(temp_path, "r+b") as f: f.truncate(expected)
            existing = expected

        actual_start = start + existing
        hdr = temp_path + ".hdr"
        rc, err = curl_range(url, headers, actual_start, end, temp_path, hdr)
        status, real_s, real_e = parse_status_and_range(hdr)

        if rc != 0 and status not in (200, 206):
            if os.path.exists(temp_path):
                with open(temp_path, "r+b") as f: f.truncate(existing)
            time.sleep(2); attempt += 1; continue

        if status == 200 and existing > 0:
            os.remove(temp_path); return False
        if status == 206 and (real_s != actual_start or real_e != end):
            os.remove(temp_path); return False

        got = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
        if got == expected:
            return True
        if got == existing:
            attempt += 1; time.sleep(2)
        else:
            attempt = 1
    return False

def download_chunk(url, headers, chunk_start, chunk_end, part_path, link_idx, total_links, chunk_idx, total_chunks):
    SLICE_SIZE = 50 * 1024 * 1024
    ZERO_RETRY_MAX = 5
    local_existing = os.path.getsize(part_path) if os.path.exists(part_path) else 0
    current_remote = chunk_start + local_existing
    total_chunk_size = chunk_end - chunk_start + 1

    if local_existing >= total_chunk_size:
        return True
    log("START", f"Chunk {chunk_idx}/{total_chunks} | Target: {fmt_size(total_chunk_size)} | "
                 f"range={chunk_start}-{chunk_end}")

    start_time = time.time()
    base_bytes = local_existing
    zero_retries = 0

    with open(part_path, "ab") as fout:
        while current_remote <= chunk_end:
            check_stop()
            slice_end = min(current_remote + SLICE_SIZE - 1, chunk_end)
            temp_slice = part_path + ".slice"

            ok = fetch_slice(url, headers, current_remote, slice_end, temp_slice)
            if not ok:
                log("ERR", f"Slice failed at {current_remote}. Aborting chunk.")
                return False

            with open(temp_slice, "rb") as fs:
                data = fs.read()
            os.remove(temp_slice)

            if len(data) == 0 or data == b'\x00' * len(data):
                zero_retries += 1
                log("ERR", f"Empty/zero slice at {current_remote} (retry {zero_retries}/{ZERO_RETRY_MAX})")
                if zero_retries > ZERO_RETRY_MAX:
                    log("ERR", "Too many zero slices; aborting chunk.")
                    return False
                time.sleep(2)
                continue
            zero_retries = 0

            fout.write(data)
            current_remote = slice_end + 1
            local_existing = fout.tell()

            elapsed = time.time() - start_time
            downloaded_now = local_existing - base_bytes
            speed = downloaded_now / elapsed if elapsed > 0 else 0
            remaining = total_chunk_size - local_existing
            eta = remaining / speed if speed > 0 else 0

            msg = (f"Chunk {chunk_idx}/{total_chunks} | {fmt_size(local_existing)} / "
                   f"{fmt_size(total_chunk_size)} | Speed: {fmt_size(speed)}/s | ETA: {fmt_time(eta)}")
            print(f"[DOWNLOAD] {msg}", flush=True)
            update_status("downloading", msg, link_idx, total_links, chunk_idx, total_chunks)
    return True

# ---------- Validation ----------
def validate_output(path):
    """ffprobe se check: video stream + valid duration."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-print_format", "json",
             "-show_streams", "-show_format", path],
            capture_output=True, text=True, timeout=120
        )
        if r.returncode != 0:
            return False, f"ffprobe rc={r.returncode}"
        j = json.loads(r.stdout or "{}")
        streams = j.get("streams", []) or []
        has_video = any(s.get("codec_type") == "video" for s in streams)
        has_audio = any(s.get("codec_type") == "audio" for s in streams)
        dur = 0.0
        try:
            dur = float(j.get("format", {}).get("duration", 0) or 0)
        except Exception:
            dur = 0.0
        if not has_video:
            return False, "no video stream"
        if dur <= 0:
            return False, "duration 0"
        return True, f"video={has_video} audio={has_audio} dur={dur:.2f}s"
    except Exception as e:
        return False, f"probe error: {e}"

# ---------- Remux TS -> MKV ----------
def remux_ts_to_mkv(ts_path, mkv_path):
    """
    Zero-loss pehle (copy), re-encode sirf last resort.
    Har attempt ke baad ffprobe validation — corrupt file upload nahi hogi.
    """
    rand_id = str(uuid.uuid4())[:8]

    def try_accept(tag):
        if not os.path.exists(mkv_path):
            log(tag, "❌ output missing"); return False
        sz = os.path.getsize(mkv_path)
        if sz < 1_000_000:
            log(tag, f"❌ too small ({fmt_size(sz)})"); return False
        ok, info = validate_output(mkv_path)
        if not ok:
            log(tag, f"❌ invalid: {info}"); return False
        log(tag, f"✅ validated: {info}")
        return True

    # Attempt 1: mkvmerge (zero loss, timestamps preserved, no re-encode)
    log("MKVMERGE", "Attempt 1: MKVMerge (Zero Loss copy)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    res = subprocess.run(["mkvmerge", "-o", mkv_path, ts_path], capture_output=True, text=True)
    if res.returncode in (0, 1) and try_accept("MKVMERGE"):
        return True
    if res.returncode not in (0, 1):
        log("MKVMERGE", f"❌ rc={res.returncode}: {res.stderr[:150]}")

    # Attempt 2: ffmpeg clean copy (no igndts! genpts only — sync preserved)
    log("FFMPEG", "Attempt 2: FFmpeg MKV (clean copy, no igndts)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    cmd_ff = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-fflags", "+genpts",
        "-i", ts_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c", "copy",
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        mkv_path
    ]
    res = subprocess.run(cmd_ff, capture_output=True, text=True)
    if res.returncode == 0 and try_accept("FFMPEG"):
        return True
    if res.returncode != 0:
        log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:150]}")

    # Attempt 3: ffmpeg tolerant copy (discard corrupt packets, still no re-encode)
    log("FFMPEG", "Attempt 3: FFmpeg MKV (tolerant copy, discardcorrupt)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    cmd_ff2 = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err",
        "-fflags", "+genpts+discardcorrupt",
        "-i", ts_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c", "copy",
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        mkv_path
    ]
    res = subprocess.run(cmd_ff2, capture_output=True, text=True)
    if res.returncode == 0 and try_accept("FFMPEG"):
        return True
    if res.returncode != 0:
        log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:150]}")

    # Attempt 4: audio fix (video copy untouched; audio re-encode only if broken)
    log("FFMPEG", "Attempt 4: FFmpeg video copy + audio fix (AAC 192k)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    cmd_audio = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+genpts",
        "-i", ts_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "copy",
        "-c:a", "aac", "-b:a", "192k", "-ac", "2", "-ar", "48000",
        "-max_muxing_queue_size", "9999",
        "-ignore_unknown",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        mkv_path
    ]
    res = subprocess.run(cmd_audio, capture_output=True, text=True)
    if res.returncode == 0 and try_accept("FFMPEG"):
        return True
    if res.returncode != 0:
        log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:150]}")

    # Attempt 5: full re-encode (last resort only)
    log("FFMPEG", "Attempt 5: full re-encode ultrafast (last resort)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    cmd_enc = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+genpts+discardcorrupt",
        "-i", ts_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
        "-c:a", "aac", "-b:a", "192k", "-ac", "2",
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        mkv_path
    ]
    res = subprocess.run(cmd_enc, capture_output=True, text=True)
    if res.returncode == 0 and try_accept("FFMPEG"):
        return True

    log("FFMPEG", f"❌ all attempts failed: {res.stderr[:200]}")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    return False

# ---------- Main ----------
def main():
    os.makedirs(TMP_DIR, exist_ok=True)
    raw_data = redis.get(f"vod:{TASK_ID}:links")
    if not raw_data:
        update_status("error", "Links not found in Redis")
        return
    links_data = json.loads(raw_data)
    total_links = len(links_data)

    log("INFO", f"Tokens loaded: {len(GOFILE_TOKENS)} -> {TOKEN_LABELS}")
    log("INFO", f"Per-link reset: {RESET_PER_LINK} | Chunk size: {CHUNK_SIZE_GB} GB")

    all_results = {}
    update_status("init", "Starting...", 0, total_links)

    # 188-byte alignment so har chunk TS packet boundary par shuru ho
    cb = max(TS_PACKET, (int(CHUNK_SIZE_GB * 1024**3) // TS_PACKET) * TS_PACKET)
    log("INFO", f"Aligned chunk bytes: {cb} ({fmt_size(cb)})")

    for link_idx, item in enumerate(links_data, 1):
        url     = item["url"]
        headers = item.get("headers", {}) or {}
        orig    = item.get("filename", "")
        base    = safe_name(orig, f"link_{link_idx}")

        all_results[str(link_idx)] = []
        first_upload_done = False

        check_stop()
        total_size = size_of(url, headers)
        if total_size == 0:
            log("ERR", f"Link {link_idx} size unknown. Skipping.")
            continue

        n_chunks = (total_size + cb - 1) // cb
        log("INFO", f"Link {link_idx}: {fmt_size(total_size)} -> {n_chunks} chunks ({base})")

        for i in range(n_chunks):
            check_stop()
            start = i * cb
            end = min((i + 1) * cb - 1, total_size - 1)

            ts_path  = os.path.join(TMP_DIR, f"{base}_part{i+1:03d}.ts")
            mkv_path = os.path.join(TMP_DIR, f"{base}_part{i+1:03d}.mkv")

            ok = download_chunk(url, headers, start, end, ts_path,
                                link_idx, total_links, i + 1, n_chunks)
            if not ok:
                log("ERR", f"Chunk {i+1} download failed. Skipping.")
                if os.path.exists(ts_path): os.remove(ts_path)
                continue

            log("PIPELINE", "Remuxing TS to MKV...")
            if remux_ts_to_mkv(ts_path, mkv_path):
                upload_path = mkv_path
                if os.path.exists(ts_path): os.remove(ts_path)
            else:
                log("WARN", "Remux failed; uploading raw TS.")
                upload_path = ts_path

            log("UPLOAD", f"Uploading {os.path.basename(upload_path)}...")
            update_status("uploading", f"Uploading chunk {i+1}/{n_chunks}",
                          link_idx, total_links, i + 1, n_chunks)
            try:
                start_at = 0 if (RESET_PER_LINK and not first_upload_done) else None
                link = upload_round_robin(
                    upload_path,
                    status_cb=lambda m: update_status(
                        "uploading", m, link_idx, total_links, i + 1, n_chunks
                    ),
                    start_at=start_at,
                )
                log("SUCCESS", f"Chunk {i+1} -> {link}")
                all_results[str(link_idx)].append(link)
                redis.set(f"vod:{TASK_ID}:results", json.dumps(all_results))
                first_upload_done = True
                if os.path.exists(upload_path):
                    os.remove(upload_path)
                log("CLEAN", "Uploaded file deleted.")
            except Exception as e:
                log("ERR", f"Upload failed: {e}")

    update_status("done", "All links processed")
    log("DONE", "Task Completed.")

if __name__ == "__main__":
    main()
