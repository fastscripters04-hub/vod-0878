#!/usr/bin/env python3
# language: python, file: tsfix.py
import os, sys, json, time, shutil, subprocess, requests, uuid, re, threading
from upstash_redis import Redis

TMP_DIR       = os.environ.get("TMP_DIR", "/tmp/tsfix_downloader")
GOFILE_TOKEN  = os.environ.get("GOFILE_TOKEN", "").strip()
TASK_ID       = os.environ.get("TASK_ID")
UPSTASH_URL   = os.environ.get("UPSTASH_URL")
UPSTASH_TOKEN = os.environ.get("UPSTASH_TOKEN")

if not TASK_ID or not UPSTASH_URL: sys.exit(1)
redis = Redis(url=UPSTASH_URL, token=UPSTASH_TOKEN)

def log(tag, msg): print(f"[{tag}] {msg}", flush=True)
def fmt_size(b): return f"{b/1024**3:.2f} GB" if b >= 1024**3 else f"{b/1024**2:.2f} MB"

def update_status(status, msg="", link_num=0, total_links=0):
    try:
        redis.set(f"task:{TASK_ID}", json.dumps({
            "status": status, "message": msg, "link_num": link_num, "total_links": total_links, "chunk": 1, "total_chunks": 1
        }))
    except: pass

def check_stop():
    try:
        if redis.get(f"cmd:vod:{TASK_ID}") == "stop":
            update_status("stopped", "Stopped by user"); sys.exit(0)
    except: pass

def resolve_gofile(url):
    if "gofile.io/d/" not in url: return url
    log("RESOLVE", "Detected GoFile link. Extracting direct URL...")
    match = re.search(r'gofile\.io/d/([a-zA-Z0-9]+)', url)
    if not match: return url
    content_id = match.group(1)
    
    try:
        token = requests.post("https://api.gofile.io/accounts").json()["data"]["token"]
        api_url = f"https://api.gofile.io/contents/{content_id}?token={token}&wt=4fd6sg89d7s6"
        r = requests.get(api_url)
        data = r.json()
        
        if data.get("status") == "ok":
            children = data["data"].get("children", {})
            if children:
                first_file = list(children.values())[0]
                direct_url = first_file.get("link", "")
                if direct_url:
                    log("RESOLVE", f"Success: {direct_url[:50]}...")
                    return direct_url
    except Exception as e:
        log("ERR", f"Resolver failed: {e}")
    return url

def download_file(url, headers, path):
    url = resolve_gofile(url)
    log("DOWNLOAD", f"Starting (Aria2c 16-Threads): {url[:60]}...")
    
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
    except Exception as e: log("WARN", f"Could not get exact size: {e}")

    log("SIZE", f"Expected Total: {fmt_size(total_size) if total_size else 'Unknown'}")

    for attempt in range(1, 6): 
        check_stop()
        current_size = os.path.getsize(path) if os.path.exists(path) else 0
        
        if total_size > 0 and current_size == total_size:
            log("DOWNLOAD", f"Finished! Exact size matched: {fmt_size(current_size)}")
            return True
            
        log("DOWNLOAD", f"Attempt {attempt}/5 | Have: {fmt_size(current_size)} / {fmt_size(total_size) if total_size else '?'}")
        
        out_dir = os.path.dirname(path)
        out_name = os.path.basename(path)
        
        cmd = ["aria2c", "-x", "16", "-s", "16", "-k", "1M", 
               "--continue=true", "--file-allocation=none", 
               "--console-log-level=warn", "--summary-interval=5",
               "--max-tries=10", "--retry-wait=3",
               "-d", out_dir, "-o", out_name]
               
        for k, v in headers.items(): 
            if k.lower() == 'user-agent': cmd += ["--user-agent", v]
            else: cmd += ["--header", f"{k}: {v}"]
        cmd.append(url)
        
        process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for line in process.stdout:
            line = line.strip()
            if "ERR" in line or "WARN" in line or "%" in line: 
                print(f"[ARIA2] {line}", flush=True)
            check_stop()
        process.wait()
        
        new_size = os.path.getsize(path) if os.path.exists(path) else 0
        if total_size > 0 and new_size == total_size:
            log("DOWNLOAD", f"Finished! Exact size matched: {fmt_size(new_size)}")
            return True
        elif total_size == 0 and new_size > 1000000:
            log("DOWNLOAD", f"Finished (Size unknown). File is > 1MB.")
            return True

    log("ERR", "Download failed after 5 attempts. File incomplete.")
    return False

def fix_and_remux(input_path, output_path):
    rand_id = str(uuid.uuid4())[:8]
    
    # Attempt 1: MKVMERGE (Zero Loss) - ⭐ FIXED: Removed -y flag
    log("MKVMERGE", "Attempt 1: MKVMerge (Zero Loss, Auto-fix headers)...")
    if os.path.exists(output_path): os.remove(output_path) # Ensure clean slate
    
    cmd_mkv = ["mkvmerge", "-o", output_path, input_path]
    res_mkv = subprocess.run(cmd_mkv, capture_output=True, text=True)
    
    if res_mkv.returncode in (0, 1) and os.path.exists(output_path) and os.path.getsize(output_path) > 1000000:
        log("MKVMERGE", f"✅ Success (MKVMerge Zero Loss).")
        return True
    else:
        log("MKVMERGE", f"❌ Failed (Code {res_mkv.returncode}): {res_mkv.stderr[:100]}")
    
    # Attempt 2: FFmpeg MKV Mode (Copy Streams)
    log("FFMPEG", "Attempt 2: FFmpeg MKV (Copy Streams)...")
    if os.path.exists(output_path): os.remove(output_path)
    
    cmd_ff = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-fflags", "+igndts+genpts+discardcorrupt", 
        "-i", input_path,
        "-c", "copy", 
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}", 
        output_path
    ]
    res_ff = subprocess.run(cmd_ff, capture_output=True, text=True)
    if res_ff.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1000000:
        log("FFMPEG", f"✅ Success (FFmpeg MKV).")
        return True
    else:
        log("FFMPEG", f"❌ Failed: {res_ff.stderr[:100]}")

    # Attempt 3: FFmpeg Audio Fix (Video Copy, Audio Re-encode)
    log("FFMPEG", "Attempt 3: FFmpeg Audio Fix...")
    if os.path.exists(output_path): os.remove(output_path)
    
    cmd_audio = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+igndts+genpts",
        "-i", input_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "copy",                     
        "-c:a", "aac", "-b:a", "192k", "-ac", "2", "-ar", "48000",
        "-max_muxing_queue_size", "9999",
        "-ignore_unknown",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        output_path
    ]
    res_audio = subprocess.run(cmd_audio, capture_output=True, text=True)
    if res_audio.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1000000:
        log("FFMPEG", f"✅ Success (Audio Fixed).")
        return True
    else:
        log("FFMPEG", f"❌ Failed: {res_audio.stderr[:100]}")

    # Attempt 4: Full Video Re-encode (Ultrafast)
    log("FFMPEG", "Attempt 4: Video is heavily corrupted. Re-encoding (Ultrafast)...")
    if os.path.exists(output_path): os.remove(output_path)
    
    cmd_reencode = [
        "ffmpeg", "-hide_banner", "-loglevel", "error",
        "-err_detect", "ignore_err", "-fflags", "+igndts+genpts+discardcorrupt",
        "-i", input_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "23",
        "-c:a", "aac", "-b:a", "192k", "-ac", "2",
        "-max_muxing_queue_size", "9999",
        "-map_metadata", "-1",
        "-metadata", f"title=VOD_{rand_id}",
        output_path
    ]
    res_enc = subprocess.run(cmd_reencode, capture_output=True, text=True)
    if res_enc.returncode == 0 and os.path.exists(output_path) and os.path.getsize(output_path) > 1000000:
        log("FFMPEG", f"✅ Success (Video Re-encoded).")
        return True
    else:
        log("FFMPEG", f"❌ Failed all attempts. Error: {res_enc.stderr[:150]}")
        if os.path.exists(output_path): os.remove(output_path)
        return False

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
    
    if r.returncode != 0: raise RuntimeError(r.stderr)
    j = json.loads(r.stdout)
    if j.get("status") != "ok": raise RuntimeError(j)
    return j["data"]["downloadPage"]

def main():
    os.makedirs(TMP_DIR, exist_ok=True)
    raw_data = redis.get(f"vod:{TASK_ID}:links")
    if not raw_data: update_status("error", "Links not found"); return
    links_data = json.loads(raw_data)
    total_links = len(links_data)

    token = GOFILE_TOKEN if GOFILE_TOKEN else requests.post("https://api.gofile.io/accounts").json()["data"]["token"]
    all_results = {}
    update_status("init", "Starting...", 0, total_links)

    for idx, item in enumerate(links_data, 1):
        url = item["url"]
        headers = item.get("headers", {})
        all_results[str(idx)] = []
        
        check_stop()
        update_status("downloading", f"Downloading {idx}/{total_links}", idx, total_links)
        
        tmp_raw = os.path.join(TMP_DIR, f"raw_{idx}.ts")
        tmp_mkv = os.path.join(TMP_DIR, f"fixed_{idx}.mkv")

        if not download_file(url, headers, tmp_raw):
            log("ERR", f"Skipping Link {idx}")
            continue

        update_status("processing", f"Fixing {idx}/{total_links}", idx, total_links)
        if not fix_and_remux(tmp_raw, tmp_mkv):
            log("WARN", "Remux failed completely. Uploading raw TS.")
            upload_file = tmp_raw
        else:
            upload_file = tmp_mkv
            if os.path.exists(tmp_raw): os.remove(tmp_raw)

        log("UPLOAD", f"Starting GoFile Upload for {os.path.basename(upload_file)} ({fmt_size(os.path.getsize(upload_file))})")
        update_status("uploading", f"Uploading {idx}/{total_links}", idx, total_links)
        
        try:
            link = gofile_upload(upload_file, token)
            log("SUCCESS", f"Link {idx} -> {link}")
            all_results[str(idx)].append(link)
            redis.set(f"vod:{TASK_ID}:results", json.dumps(all_results))
            os.remove(upload_file)
        except Exception as e:
            log("ERR", f"Upload failed: {e}")

        shutil.rmtree(TMP_DIR, ignore_errors=True)
        os.makedirs(TMP_DIR, exist_ok=True)

    update_status("done", "All links processed")
    log("DONE", "Task Completed.")

if __name__ == "__main__":
    main()
      
