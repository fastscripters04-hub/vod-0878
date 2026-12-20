# language: python, file: tsfix.py
import os, sys, json, time, shutil, subprocess, requests, uuid, re
from upstash_redis import Redis
from uploader import upload_round_robin

TMP_DIR       = os.environ.get("TMP_DIR", "/tmp/tsfix_downloader")
TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")
if not TASK_ID or not UPSTASH_URL:
    sys.exit(1)

redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

def log(tag, msg): print(f"[{tag}] {msg}", flush=True)
def fmt_size(b): return f"{b/1024**3:.2f} GB" if b >= 1024**3 else f"{b/1024**2:.2f} MB"

def update_status(status, msg="", link_num=0, total_links=0):
    try:
        redis.set(f"task:{TASK_ID}", json.dumps({
            "status": status, "message": msg,
            "link_num": link_num, "total_links": total_links,
            "chunk": 1, "total_chunks": 1
        }))
    except Exception:
        pass

def check_stop():
    try:
        if redis.get(f"cmd:vod:{TASK_ID}") == "stop":
            update_status("stopped", "Stopped by user"); sys.exit(0)
    except Exception:
        pass

def safe_name(name: str, fallback: str) -> str:
    name = (name or "").strip()
    name = re.sub(r'[\\/:*?"<>|\r\n\t]+', '_', name)
    name = re.sub(r'\.(ts|mkv|mp4|m3u8)$', '', name, flags=re.I)
    name = name.strip(" .")[:120]
    return name or fallback

def resolve_gofile(url):
    if "gofile.io/d/" not in url:
        return url
    log("RESOLVE", "GoFile link detected; resolving...")
    m = re.search(r'gofile\.io/d/([a-zA-Z0-9]+)', url)
    if not m: return url
    cid = m.group(1)
    try:
        token = requests.post("https://api.gofile.io/accounts", timeout=30).json()["data"]["token"]
        r = requests.get(f"https://api.gofile.io/contents/{cid}?token={token}&wt=4fd6sg89d7s6", timeout=30)
        data = r.json()
        if data.get("status") == "ok":
            children = data["data"].get("children", {})
            if children:
                first = list(children.values())[0]
                direct = first.get("link", "")
                if direct:
                    log("RESOLVE", f"ok: {direct[:60]}...")
                    return direct
    except Exception as e:
        log("ERR", f"resolve fail: {e}")
    return url

def download_file(url, headers, path):
    url = resolve_gofile(url)
    log("DOWNLOAD", f"Starting (aria2c 16T): {url[:60]}...")

    total_size = 0
    try:
        h = dict(headers); h["Range"] = "bytes=0-0"
        r = requests.get(url, headers=h, stream=True, timeout=30)
        cr = r.headers.get("Content-Range")
        if cr and "/" in cr: total_size = int(cr.split("/")[-1])
        else:
            cl = r.headers.get("Content-Length")
            if cl: total_size = int(cl)
        r.close()
    except Exception as e:
        log("WARN", f"size probe: {e}")

    log("SIZE", f"Expected: {fmt_size(total_size) if total_size else 'Unknown'}")

    for attempt in range(1, 6):
        check_stop()
        current = os.path.getsize(path) if os.path.exists(path) else 0
        if total_size > 0 and current == total_size:
            log("DOWNLOAD", f"Done: {fmt_size(current)}")
            return True

        log("DOWNLOAD", f"Attempt {attempt}/5 | Have {fmt_size(current)} / {fmt_size(total_size) if total_size else '?'}")

        out_dir  = os.path.dirname(path) or "."
        out_name = os.path.basename(path)
        cmd = ["aria2c", "-x", "16", "-s", "16", "-k", "1M",
               "--continue=true", "--file-allocation=none",
               "--console-log-level=warn", "--summary-interval=5",
               "--max-tries=10", "--retry-wait=3",
               "-d", out_dir, "-o", out_name]
        for k, v in headers.items():
            if k.lower() == "user-agent":
                cmd += ["--user-agent", v]
            else:
                cmd += ["--header", f"{k}: {v}"]
        cmd.append(url)

        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in proc.stdout:
            line = line.strip()
            if any(x in line for x in ("ERR", "WARN", "%")):
                print(f"[ARIA2] {line}", flush=True)
            check_stop()
        proc.wait()

        new_size = os.path.getsize(path) if os.path.exists(path) else 0
        if total_size > 0 and new_size == total_size:
            log("DOWNLOAD", f"Done: {fmt_size(new_size)}")
            return True
        if total_size == 0 and new_size > 1_000_000:
            log("DOWNLOAD", "Done (size unknown, >1MB)")
            return True

    log("ERR", "Download failed after 5 attempts.")
    return False

def fix_and_remux(input_path, output_path):
    rand_id = str(uuid.uuid4())[:8]

    log("MKVMERGE", "Attempt 1: MKVMerge (zero loss)...")
    if os.path.exists(output_path): os.remove(output_path)
    res = subprocess.run(["mkvmerge", "-o", output_path, input_path], capture_output=True, text=True)
    if res.returncode in (0, 1) and os.path.exists(output_path) and os.path.getsize(output_path) > 1_000_000:
        log("MKVMERGE", "✅ Success")
        return True
    log("MKVMERGE", f"❌ rc={res.returncode}: {res.stderr[:100]}")

    log("FFMPEG", "Attempt 2: FFmpeg MKV copy...")
    if os.path.exists(output_path): os.remove(output_path)
    cmd_ff = ["ffmpeg", "-hide_banner", "-loglevel", "error",
              "-fflags", "+igndts+genpts+discardcorrupt",
              "-i", input_path, "-c", "copy",
              "-max_muxing_queue_size", "9999",
              "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", output_path]
    res = subprocess.run(cmd_ff, capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1_000_000:
        log("FFMPEG", "✅ Success")
        return True
    log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:100]}")

    log("FFMPEG", "Attempt 3: audio fix...")
    if os.path.exists(output_path): os.remove(output_path)
    cmd_audio = ["ffmpeg", "-hide_banner", "-loglevel", "error",
                 "-err_detect", "ignore_err", "-fflags", "+igndts+genpts",
                 "-i", input_path, "-map", "0:v:0", "-map", "0:a:0?",
                 "-c:v", "copy",
                 "-c:a", "aac", "-b:a", "192k", "-ac", "2", "-ar", "48000",
                 "-max_muxing_queue_size", "9999", "-ignore_unknown",
                 "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", output_path]
    res = subprocess.run(cmd_audio, capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1_000_000:
        log("FFMPEG", "✅ Success (audio fixed)")
        return True
    log("FFMPEG", f"❌ rc={res.returncode}: {res.stderr[:100]}")

    log("FFMPEG", "Attempt 4: full re-encode ultrafast...")
    if os.path.exists(output_path): os.remove(output_path)
    cmd_enc = ["ffmpeg", "-hide_banner", "-loglevel", "error",
               "-err_detect", "ignore_err", "-fflags", "+igndts+genpts+discardcorrupt",
               "-i", input_path, "-map", "0:v:0", "-map", "0:a:0?",
               "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
               "-c:a", "aac", "-b:a", "192k", "-ac", "2",
               "-max_muxing_queue_size", "9999",
               "-map_metadata", "-1", "-metadata", f"title=VOD_{rand_id}", output_path]
    res = subprocess.run(cmd_enc, capture_output=True, text=True)
    if res.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1_000_000:
        log("FFMPEG", "✅ Success (re-encoded)")
        return True
    log("FFMPEG", f"❌ all failed: {res.stderr[:150]}")
    if os.path.exists(output_path): os.remove(output_path)
    return False

def main():
    os.makedirs(TMP_DIR, exist_ok=True)
    raw_data = redis.get(f"vod:{TASK_ID}:links")
    if not raw_data:
        update_status("error", "Links not found")
        return
    links_data = json.loads(raw_data)
    total_links = len(links_data)

    all_results = {}
    update_status("init", "Starting...", 0, total_links)

    for idx, item in enumerate(links_data, 1):
        url     = item["url"]
        headers = item.get("headers", {}) or {}
        orig    = item.get("filename", "")
        base    = safe_name(orig, f"link_{idx}")

        all_results[str(idx)] = []
        check_stop()
        update_status("downloading", f"Downloading {idx}/{total_links}", idx, total_links)

        tmp_raw = os.path.join(TMP_DIR, f"{base}.ts")
        tmp_mkv = os.path.join(TMP_DIR, f"{base}.mkv")

        if not download_file(url, headers, tmp_raw):
            log("ERR", f"Skipping Link {idx}")
            continue

        update_status("processing", f"Fixing {idx}/{total_links}", idx, total_links)
        if fix_and_remux(tmp_raw, tmp_mkv):
            upload_file = tmp_mkv
            if os.path.exists(tmp_raw): os.remove(tmp_raw)
        else:
            log("WARN", "Remux failed; uploading raw TS.")
            upload_file = tmp_raw

        log("UPLOAD", f"Uploading {os.path.basename(upload_file)} ({fmt_size(os.path.getsize(upload_file))})...")
        update_status("uploading", f"Uploading {idx}/{total_links}", idx, total_links)
        try:
            link = upload_round_robin(
                upload_file,
                status_cb=lambda m: update_status("uploading", m, idx, total_links)
            )
            log("SUCCESS", f"Link {idx} -> {link}")
            all_results[str(idx)].append(link)
            redis.set(f"vod:{TASK_ID}:results", json.dumps(all_results))
            if os.path.exists(upload_file): os.remove(upload_file)
        except Exception as e:
            log("ERR", f"Upload failed: {e}")

        shutil.rmtree(TMP_DIR, ignore_errors=True)
        os.makedirs(TMP_DIR, exist_ok=True)

    update_status("done", "All links processed")
    log("DONE", "Task Completed.")

if __name__ == "__main__":
    main()
