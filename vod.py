#!/usr/bin/env python3
# language: python, file: vod.py
import os, sys, json, time, shutil, subprocess, requests, uuid, threading
from upstash_redis import Redis

# ---------- Configuration ----------
TMP_DIR       = os.environ.get("TMP_DIR", "/tmp/vod_downloader")
CHUNK_SIZE_GB = float(os.environ.get("CHUNK_SIZE_GB", "3.86"))
MAX_RETRY     = int(os.environ.get("MAX_RETRY", "10"))
GOFILE_TOKEN  = os.environ.get("GOFILE_TOKEN", "").strip()

TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")

if not TASK_ID or not UPSTASH_URL: sys.exit(1)
redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

# ---------- Helpers ----------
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
    except: pass

def check_stop():
    try:
        if redis.get(f"cmd:vod:{TASK_ID}") == "stop":
            log("STOP", "Stop signal received. Exiting."); sys.exit(0)
    except: pass

def q(s): return "'" + str(s).replace("'", "'\\''") + "'"
def hargs(h): 
    a = []
    for k, v in h.items(): a += ["-H", f"{k}: {v}"]
    return a

# ---------- Core Logic ----------
def size_of(url, headers):
    try:
        h = dict(headers); h["Range"] = "bytes=0-0"
        r = requests.get(url, headers=h, allow_redirects=True, timeout=60, stream=True)
        cr = r.headers.get("Content-Range"); r.close()
        if cr and "/" in cr: return int(cr.split("/")[-1])
        cl = r.headers.get("Content-Length")
        if cl: return int(cl)
    except Exception as e: log("SIZE", f"fail: {e}")
    return 0

def curl_range(url, headers, start, end, path, hdr_file):
    if os.path.exists(hdr_file): os.remove(hdr_file)
    cmd = ["curl","-L","-sS","-f","--connect-timeout","30",
        "-r", f"{start}-{end}", "-D", hdr_file, "-o", "-"] + hargs(headers) + [url]
    sh = " ".join(q(x) for x in cmd) + f" >> {q(path)}"
    r = subprocess.run(["bash","-c",sh], capture_output=True, text=True)
    return r.returncode, r.stderr

def parse_status_and_range(hdr_file):
    status, cr = 0, None
    try:
        for line in open(hdr_file, "r", errors="ignore"):
            s = line.strip()
            if s.startswith("HTTP/"):
                try: status = int(s.split()[1])
                except: pass
            if s.lower().startswith("content-range:"): cr = s
    except: pass
    if cr:
        try:
            p = cr.split("bytes", 1)[1].strip().split("/")[0].strip()
            a, b = p.split("-")
            return status, int(a), int(b)
        except: pass
    return status, -1, -1

def fetch_slice(url, headers, start, end, temp_path):
    expected = end - start + 1
    attempt = 1
    while attempt <= MAX_RETRY:
        check_stop()
        existing = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
        if existing == expected: return True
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

        if status == 200 and existing > 0: os.remove(temp_path); return False
        if status == 206 and (real_s != actual_start or real_e != end): os.remove(temp_path); return False
            
        got = os.path.getsize(temp_path) if os.path.exists(temp_path) else 0
        if got == expected: return True
        
        if got == existing: attempt += 1; time.sleep(2)
        else: attempt = 1
    return False

def download_chunk(url, headers, chunk_start, chunk_end, part_path, link_idx, total_links, chunk_idx, total_chunks):
    SLICE_SIZE = 50 * 1024 * 1024
    local_existing = os.path.getsize(part_path) if os.path.exists(part_path) else 0
    current_remote = chunk_start + local_existing
    total_chunk_size = chunk_end - chunk_start + 1
    
    if local_existing >= total_chunk_size: return True
    log("START", f"Chunk {chunk_idx}/{total_chunks} | Target: {fmt_size(total_chunk_size)}")
    
    start_time = time.time()
    base_bytes = local_existing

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
                if len(data) == 0 or data == b'\x00' * len(data):
                    log("ERR", f"Slice is empty or zero-filled. Retrying from {current_remote}.")
                    os.remove(temp_slice)
                    continue 
                fout.write(data)
            os.remove(temp_slice)
            
            current_remote = slice_end + 1
            local_existing = fout.tell()
            
            elapsed = time.time() - start_time
            downloaded_now = local_existing - base_bytes
            speed = downloaded_now / elapsed if elapsed > 0 else 0
            remaining = total_chunk_size - local_existing
            eta = remaining / speed if speed > 0 else 0
            
            msg = f"Chunk {chunk_idx}/{total_chunks} | {fmt_size(local_existing)} / {fmt_size(total_chunk_size)} | Speed: {fmt_size(speed)}/s | ETA: {fmt_time(eta)}"
            print(f"[DOWNLOAD] {msg}", flush=True)
            update_status("downloading", msg, link_idx, total_links, chunk_idx, total_chunks)
    return True

# ⭐ NEW: MKVMERGE + FALLBACK (Same as tsfix.py)
def remux_ts_to_mkv(ts_path, mkv_path):
    rand_id = str(uuid.uuid4())[:8]
    
    # Attempt 1: MKVMERGE (Zero Loss, Auto-fix headers)
    log("MKVMERGE", f"Chunk Remux: MKVMerge (Zero Loss)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    
    cmd_mkv = ["mkvmerge", "-o", mkv_path, ts_path]
    res_mkv = subprocess.run(cmd_mkv, capture_output=True, text=True)
    
    if res_mkv.returncode in (0, 1) and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1000000:
        log("MKVMERGE", f"✅ Success (MKVMerge Zero Loss).")
        return True
    else:
        log("MKVMERGE", f"❌ Failed: {res_mkv.stderr[:100]}")
    
    # Attempt 2: FFmpeg MKV Mode
    log("FFMPEG", "Attempt 2: FFmpeg MKV (Copy Streams)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    
    cmd_ff = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-fflags", "+igndts+genpts+discardcorrupt", 
        "-i", ts_path,
        "-c", "copy", 
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}", 
        mkv_path
    ]
    res_ff = subprocess.run(cmd_ff, capture_output=True, text=True)
    if res_ff.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1000000:
        log("FFMPEG", f"✅ Success (FFmpeg MKV).")
        return True
    else:
        log("FFMPEG", f"❌ Failed: {res_ff.stderr[:100]}")

    # Attempt 3: FFmpeg Audio Fix
    log("FFMPEG", "Attempt 3: FFmpeg Audio Fix...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    
    cmd_audio = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+igndts+genpts",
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
    res_audio = subprocess.run(cmd_audio, capture_output=True, text=True)
    if res_audio.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1000000:
        log("FFMPEG", f"✅ Success (Audio Fixed).")
        return True
    else:
        log("FFMPEG", f"❌ Failed: {res_audio.stderr[:100]}")

    # Attempt 4: Full Video Re-encode (Ultrafast)
    log("FFMPEG", "Attempt 4: Video heavily corrupted. Re-encoding (Ultrafast)...")
    if os.path.exists(mkv_path): os.remove(mkv_path)
    
    cmd_reencode = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+igndts+genpts+discardcorrupt",
        "-i", ts_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
        "-c:a", "aac", "-b:a", "192k", "-ac", "2",
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        mkv_path
    ]
    res_enc = subprocess.run(cmd_reencode, capture_output=True, text=True)
    if res_enc.returncode == 0 and os.path.exists(mkv_path) and os.path.getsize(mkv_path) > 1000000:
        log("FFMPEG", f"✅ Success (Video Re-encoded).")
        return True
    else:
        log("FFMPEG", f"❌ Failed all attempts.")
        if os.path.exists(mkv_path): os.remove(mkv_path)
        return False

# ⭐ UPDATED: GoFile upload with Heartbeat
def gofile_upload(path, token):
    srv = requests.get("https://api.gofile.io/servers", timeout=30).json()["data"]["servers"][0]["name"]
    cmd = ["curl","-sS","--fail","--retry","3","--retry-delay","5",
           "--speed-limit","1024","--speed-time","30","--connect-timeout","30","--max-time","3600",
           "-F", f"file=@{path}", "-F", f"token={token}", f"https://{srv}.gofile.io/uploadFile"]
    
    stop_heartbeat = False
    def heartbeat():
        while not stop_heartbeat:
            update_status("uploading", f"Uploading {os.path.basename(path)} to GoFile... (Please wait)")
            time.sleep(10)
            
    t = threading.Thread(target=heartbeat)
    t.start()
    
    r = subprocess.run(cmd, capture_output=True, text=True)
    
    stop_heartbeat = True
    t.join()
    
    if r.returncode != 0: raise RuntimeError(f"curl fail: {r.stderr}")
    j = json.loads(r.stdout)
    if j.get("status") != "ok": raise RuntimeError(j)
    return j["data"]["downloadPage"]

# ---------- Main Pipeline ----------
def main():
    os.makedirs(TMP_DIR, exist_ok=True)
    
    raw_data = redis.get(f"vod:{TASK_ID}:links")
    if not raw_data:
        update_status("error", "Links not found in Redis")
        return
    links_data = json.loads(raw_data)
    total_links = len(links_data)

    if not GOFILE_TOKEN:
        log("AUTH", "No GoFile token. Generating guest token...")
        r = requests.post("https://api.gofile.io/accounts", timeout=30).json()
        token = r["data"]["token"]
    else:
        token = GOFILE_TOKEN

    all_results = {}
    update_status("init", "Starting...", 0, total_links)

    for link_idx, item in enumerate(links_data, 1):
        url = item["url"]
        headers = item.get("headers", {})
        all_results[str(link_idx)] = []

        check_stop()
        total_size = size_of(url, headers)
        if total_size == 0:
            log("ERR", f"Link {link_idx} size unknown. Skipping.")
            continue

        cb = int(CHUNK_SIZE_GB * 1024**3)
        n_chunks = (total_size + cb - 1) // cb
        log("INFO", f"Link {link_idx}: {fmt_size(total_size)} -> {n_chunks} chunks")

        for i in range(n_chunks):
            check_stop()
            start = i * cb
            end = min((i + 1) * cb - 1, total_size - 1)
            
            ts_path = os.path.join(TMP_DIR, f"part_{i:03d}.ts")
            mkv_path = os.path.join(TMP_DIR, f"part_{i:03d}.mkv") # ⭐ Output MKV

            # 1. DOWNLOAD
            ok = download_chunk(url, headers, start, end, ts_path, link_idx, total_links, i+1, n_chunks)
            if not ok:
                log("ERR", f"Chunk {i+1} download failed permanently. Skipping.")
                if os.path.exists(ts_path): os.remove(ts_path)
                continue

            # 2. REMUX (TS -> MKV)
            log("PIPELINE", "Remuxing TS to MKV...")
            remux_ok = remux_ts_to_mkv(ts_path, mkv_path)
            
            if not remux_ok:
                log("WARN", "Remux failed. Falling back to raw TS upload.")
                upload_path = ts_path
            else:
                upload_path = mkv_path
                if os.path.exists(ts_path):
                    os.remove(ts_path)
                    log("CLEAN", "Raw TS deleted after successful remux.")

            # 3. UPLOAD
            log("UPLOAD", f"Starting GoFile Upload for {os.path.basename(upload_path)}...")
            update_status("uploading", f"Uploading chunk {i+1}/{n_chunks}", link_idx, total_links, i+1, n_chunks)
            
            upload_success = False
            try:
                link = gofile_upload(upload_path, token)
                log("SUCCESS", f"Chunk {i+1} uploaded -> {link}")
                all_results[str(link_idx)].append(link)
                redis.set(f"vod:{TASK_ID}:results", json.dumps(all_results))
                upload_success = True
            except Exception as e:
                log("ERR", f"Upload failed: {e}")

            # 4. CLEANUP
            if os.path.exists(upload_path):
                if upload_success:
                    os.remove(upload_path)
                    log("CLEAN", "Uploaded file deleted. Disk clean.")
                else:
                    log("WARN", f"Upload failed. Keeping {os.path.basename(upload_path)} for safety.")

    update_status("done", "All links processed")
    log("DONE", "Task Completed.")

if __name__ == "__main__":
    main()
