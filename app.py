import os
import sys
import shutil
import glob
import math
import subprocess
import re
import asyncio
import sqlite3
import hashlib
from urllib.parse import unquote, urlparse, parse_qs
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.responses import HTMLResponse
import uvicorn
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    import requests as cffi_requests

app = FastAPI()

DB_FILE = "users.db"

def init_db():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS users (username TEXT PRIMARY KEY, password_hash TEXT)''')
    conn.commit()
    conn.close()

init_db()

def hash_pw(pw):
    return hashlib.sha256(pw.encode()).hexdigest()

STATE = {
    "is_running": False,
    "current_url_index": 0,
    "total_urls": 0,
    "task_label": "Status: Idle",
    "percent": 0.0,
    "logs": []
}
active_sockets = set()
CANCEL_REQUESTED = False
CURRENT_SUBPROCESS = None

async def broadcast(data):
    for ws in list(active_sockets):
        try:
            await ws.send_json(data)
        except Exception:
            active_sockets.discard(ws)

def add_log(msg, is_error=False):
    log_item = {"msg": msg, "is_error": is_error}
    STATE["logs"].append(log_item)
    if len(STATE["logs"]) > 250:
        STATE["logs"].pop(0)
    print(f"[{'ERROR' if is_error else 'INFO'}] {msg}")
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(broadcast({"type": "log", **log_item}))
    except RuntimeError:
        pass

# ----------------- Modern Web Dashboard -----------------
HTML_UI = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Universal Cloud & Stream Uploader Pro</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Inter', sans-serif; }
        body { background: #0b0f19; color: #f8fafc; display: flex; justify-content: center; padding: 25px 12px; }
        .container { width: 100%; max-width: 780px; background: #161f30; padding: 25px; border-radius: 14px; box-shadow: 0 10px 30px rgba(0,0,0,0.6); }
        .top-bar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; }
        h2 { color: #38bdf8; font-weight: 700; font-size: 20px; }
        .form-group { margin-bottom: 14px; }
        .row { display: flex; gap: 12px; }
        .col { flex: 1; }
        label { display: block; font-size: 13px; margin-bottom: 6px; color: #94a3b8; font-weight: 600; }
        input[type="text"], input[type="password"], textarea, select { width: 100%; padding: 10px; border-radius: 6px; border: 1px solid #334155; background: #0b0f19; color: #fff; font-size: 13px; outline: none; transition: border-color 0.2s; }
        input:focus, textarea:focus, select:focus { border-color: #38bdf8; }
        .btn-row { display: flex; gap: 10px; margin-top: 14px; }
        button { width: 100%; padding: 12px; background: #0284c7; color: white; border: none; border-radius: 6px; font-size: 14px; font-weight: 600; cursor: pointer; transition: background 0.2s; }
        button:hover { background: #0369a1; }
        button:disabled { background: #334155; cursor: not-allowed; }
        .btn-cancel { background: #e11d48 !important; flex: 0.45; }
        .btn-cancel:hover { background: #be123c !important; }
        .btn-logout { width: auto; padding: 6px 14px; background: #475569; margin: 0; font-size: 12px; }
        .status-box { margin-top: 22px; background: #0b0f19; border-radius: 8px; padding: 16px; border: 1px solid #334155; }
        .progress-title { display: flex; justify-content: space-between; font-size: 13px; margin-bottom: 6px; font-weight: 500; }
        .progress-bar-bg { width: 100%; height: 10px; background: #334155; border-radius: 5px; overflow: hidden; margin-bottom: 14px; }
        .progress-bar-fill { width: 0%; height: 100%; background: #38bdf8; transition: width 0.2s linear; }
        .log-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
        .log-header span { font-size: 12px; color: #64748b; font-weight: 600; }
        .clear-btn { background: transparent; color: #94a3b8; border: 1px solid #334155; padding: 3px 8px; border-radius: 4px; font-size: 11px; cursor: pointer; width: auto; margin: 0; }
        .log-box { height: 160px; background: #05070c; padding: 10px; border-radius: 6px; overflow-y: auto; font-family: monospace; font-size: 12px; color: #4ade80; }
        .error { color: #f87171 !important; }
        .hidden { display: none; }
        .accordion { background: #0f172a; padding: 12px; border-radius: 8px; border: 1px solid #334155; margin-bottom: 14px; cursor: pointer; font-size: 13px; font-weight: 600; color: #38bdf8; display: flex; justify-content: space-between; }
        .accordion-content { background: #0d1322; padding: 14px; border-radius: 0 0 8px 8px; border: 1px solid #334155; border-top: none; margin-top: -14px; margin-bottom: 14px; }
        .checkbox-container { display: flex; align-items: center; gap: 8px; margin-top: 10px; background: #0f172a; padding: 10px; border-radius: 6px; border: 1px solid #334155; }
        .checkbox-container input { width: 17px; height: 17px; accent-color: #38bdf8; cursor: pointer; }
        .checkbox-container label { margin: 0; cursor: pointer; color: #e2e8f0; font-size: 13px; }
        
        .search-box { background: #0f172a; padding: 14px; border-radius: 8px; border: 1px solid #38bdf8; margin-bottom: 16px; }
        .search-results { max-height: 220px; overflow-y: auto; margin-top: 10px; display: flex; flex-direction: column; gap: 8px; }
        .search-item { background: #161f30; padding: 8px 12px; border-radius: 6px; display: flex; justify-content: space-between; align-items: center; border: 1px solid #334155; }
        .search-item-info { font-size: 13px; color: #f1f5f9; }
        .search-item-sub { font-size: 11px; color: #94a3b8; }
        .search-add-btn { background: #10b981; color: #fff; border: none; padding: 6px 12px; border-radius: 4px; font-size: 12px; cursor: pointer; width: auto; }
        .search-add-btn:hover { background: #059669; }
    </style>
</head>
<body>
    <div class="container">
        <!-- Auth Section -->
        <div id="auth_section">
            <h2 id="auth_title" style="margin-bottom: 18px; text-align: center;">Account Login</h2>
            <div class="form-group"><label>Username</label><input type="text" id="auth_user" placeholder="Enter username"></div>
            <div class="form-group"><label>Password</label><input type="password" id="auth_pass" placeholder="Enter password"></div>
            <button id="auth_btn" onclick="handleAuth()">Login</button>
            <div style="text-align: center; font-size: 13px; margin-top: 14px; color: #38bdf8; cursor: pointer; text-decoration: underline;" onclick="toggleAuthMode()" id="auth_toggle_text">Don't have an account? Register here</div>
        </div>

        <!-- Dashboard Section -->
        <div id="dashboard_section" class="hidden">
            <div class="top-bar">
                <h2>⚡ Universal Cloud & Stream Uploader Pro</h2>
                <button class="btn-logout" onclick="logout()">Logout</button>
            </div>
            
            <div class="row">
                <div class="col form-group"><label>Telegram API ID</label><input type="text" id="api_id" placeholder="e.g. 1234567"></div>
                <div class="col form-group"><label>Telegram API HASH</label><input type="text" id="api_hash" placeholder="e.g. a8659b627..."></div>
            </div>
            <div class="row">
                <div class="col form-group"><label>Bot Token</label><input type="text" id="bot_token" placeholder="e.g. 123456:ABC-DEF..."></div>
                <div class="col form-group"><label>Target Channel / Group ID</label><input type="text" id="chat_id" placeholder="@mychannel or -100xxxxxxxxxx"></div>
            </div>

            <!-- Media Search Hub -->
            <div class="search-box">
                <label style="color: #38bdf8;">🎬 Movie / Media Search Hub (Auto Torrent Provider)</label>
                <div class="row">
                    <input type="text" id="media_query" placeholder="Type Movie/Series name..." onkeypress="if(event.key==='Enter') searchMedia()">
                    <button onclick="searchMedia()" style="width: 120px; padding: 10px; background: #0284c7;">🔍 Search</button>
                </div>
                <div class="search-results hidden" id="search_results"></div>
            </div>

            <!-- Conversion Options -->
            <div class="row">
                <div class="col form-group">
                    <label>Media Mode (Ignored for ZIP/PDF/Software)</label>
                    <select id="upload_mode" onchange="toggleFormatOptions()">
                        <option value="original">📦 Original File (No conversion / Super Fast)</option>
                        <option value="video">🎥 Scale Video Resolution (Video Only)</option>
                        <option value="audio">🎵 Extract Audio to MP3 (Media Only)</option>
                    </select>
                </div>
                <div class="col form-group hidden" id="video_quality_group">
                    <label>Target Video Resolution</label>
                    <select id="video_quality">
                        <option value="1080">1080p (Full HD)</option>
                        <option value="720">720p (HD)</option>
                        <option value="480">480p (SD)</option>
                        <option value="360">360p (Low)</option>
                        <option value="260">260p (Ultra Low)</option>
                    </select>
                </div>
                <div class="col form-group hidden" id="audio_quality_group">
                    <label>Audio Bitrate</label>
                    <select id="audio_quality">
                        <option value="320k">320 kbps (Studio)</option>
                        <option value="192k">192 kbps (Standard)</option>
                        <option value="128k">128 kbps (Good)</option>
                    </select>
                </div>
            </div>

            <!-- Optional Features Toggle -->
            <div class="accordion" onclick="toggleAccordion()">
                <span>⚙️ Advanced Options (Watermark, Buttons, Cookies)</span>
                <span id="accordion_icon">▼</span>
            </div>

            <div class="accordion-content hidden" id="advanced_options">
                <div class="form-group">
                    <label>Video Watermark Text (Optional - Media Only)</label>
                    <input type="text" id="watermark_text" placeholder="e.g. @MyChannelName">
                </div>
                <div class="form-group">
                    <label>Inline Button (Optional)</label>
                    <div class="row">
                        <input type="text" id="btn_name" placeholder="Button Label (e.g. Visit Website)">
                        <input type="text" id="btn_url" placeholder="Button URL (e.g. https://...)">
                    </div>
                </div>
                <div class="form-group">
                    <label>Netscape Cookies (Optional)</label>
                    <textarea id="cookies_txt" rows="3" placeholder="# Netscape HTTP Cookie File..."></textarea>
                </div>
            </div>

            <div class="form-group">
                <label>Download URLs / M3U8 / File Links / Magnets (Any file type supported)</label>
                <textarea id="file_urls" rows="4" placeholder="Direct URLs, M3U8 Live Streams, YouTube, Xhamster, XNXX, ZIP, RAR, APK, ISO, Mega, Drive, Magnets..."></textarea>
            </div>

            <div class="checkbox-container">
                <input type="checkbox" id="auto_shutdown">
                <label for="auto_shutdown">🛑 Auto-shutdown workflow when all uploads are finished</label>
            </div>

            <div class="btn-row">
                <button id="startBtn" onclick="startProcess()" style="flex: 1;">🚀 Start Processing & Upload</button>
                <button id="cancelBtn" class="btn-cancel" onclick="cancelCurrentTask()" disabled>🛑 Cancel Task</button>
            </div>

            <!-- Progress Box -->
            <div class="status-box">
                <div class="progress-title">
                    <span id="task_label">Status: Idle</span>
                    <span id="percent_text">0%</span>
                </div>
                <div class="progress-bar-bg">
                    <div class="progress-bar-fill" id="progress_bar"></div>
                </div>
                <div class="log-header">
                    <span>Live Console Output</span>
                    <button class="clear-btn" onclick="clearLogs()">Clear</button>
                </div>
                <div class="log-box" id="logs"></div>
            </div>
        </div>
    </div>

    <script>
        let isLoginMode = true;
        let ws;

        function toggleAuthMode() {
            isLoginMode = !isLoginMode;
            document.getElementById('auth_title').textContent = isLoginMode ? "Account Login" : "Create an Account";
            document.getElementById('auth_btn').textContent = isLoginMode ? "Login" : "Register";
            document.getElementById('auth_toggle_text').textContent = isLoginMode ? "Don't have an account? Register here" : "Already have an account? Login here";
        }

        function toggleAccordion() {
            const el = document.getElementById('advanced_options');
            const icon = document.getElementById('accordion_icon');
            el.classList.toggle('hidden');
            icon.textContent = el.classList.contains('hidden') ? '▼' : '▲';
        }

        function toggleFormatOptions() {
            const mode = document.getElementById('upload_mode').value;
            document.getElementById('video_quality_group').classList.toggle('hidden', mode !== 'video');
            document.getElementById('audio_quality_group').classList.toggle('hidden', mode !== 'audio');
        }

        async function searchMedia() {
            const q = document.getElementById('media_query').value.trim();
            if(!q) return alert("Please enter search term!");
            const box = document.getElementById('search_results');
            box.classList.remove('hidden');
            box.innerHTML = '<div style="font-size:12px; color:#94a3b8; text-align:center;">🔍 Searching providers...</div>';

            try {
                const res = await fetch('/api/search-media?query=' + encodeURIComponent(q));
                const items = await res.json();
                if(!items.length) {
                    box.innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center;">No sources found!</div>';
                    return;
                }
                box.innerHTML = '';
                items.forEach(it => {
                    const div = document.createElement('div');
                    div.className = 'search-item';
                    div.innerHTML = `
                        <div>
                            <div class="search-item-info">🎬 ${it.title}</div>
                            <div class="search-item-sub">📦 Size: ${it.size} | ⚡ Quality: ${it.quality}</div>
                        </div>
                        <button class="search-add-btn" onclick="addUrlToQueue('${encodeURIComponent(it.link)}')">➕ Add Link</button>
                    `;
                    box.appendChild(div);
                });
            } catch(e) {
                box.innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center;">Failed to search!</div>';
            }
        }

        function addUrlToQueue(encodedLink) {
            const link = decodeURIComponent(encodedLink);
            const textarea = document.getElementById('file_urls');
            if(textarea.value.trim().length > 0) {
                textarea.value += "\\n" + link;
            } else {
                textarea.value = link;
            }
            alert("Added to Download Box!");
        }

        async function handleAuth() {
            const u = document.getElementById('auth_user').value.trim();
            const p = document.getElementById('auth_pass').value.trim();
            if(!u || !p) return alert("Fill in username and password!");

            const res = await fetch(isLoginMode ? "/api/login" : "/api/register", {
                method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({username: u, password: p})
            });
            const data = await res.json();
            if(res.ok) {
                if(isLoginMode) {
                    localStorage.setItem('auth_session_user', u);
                    showDashboard();
                } else {
                    alert("Account created! Please login.");
                    toggleAuthMode();
                }
            } else {
                alert(data.detail || "Authentication error!");
            }
        }

        function showDashboard() {
            document.getElementById('auth_section').classList.add('hidden');
            document.getElementById('dashboard_section').classList.remove('hidden');
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => {
                const s = localStorage.getItem(id);
                if(s) document.getElementById(id).value = s;
            });
            connectWS();
        }

        function logout() {
            localStorage.removeItem('auth_session_user');
            location.reload();
        }

        function clearLogs() {
            document.getElementById('logs').innerHTML = '';
        }

        function connectWS() {
            ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws');
            ws.onmessage = function(e) {
                const d = JSON.parse(e.data);
                const logBox = document.getElementById('logs');
                if(d.type === 'init') {
                    document.getElementById('task_label').textContent = d.state.task_label;
                    document.getElementById('percent_text').textContent = d.state.percent.toFixed(1) + '%';
                    document.getElementById('progress_bar').style.width = d.state.percent + '%';
                    document.getElementById('startBtn').disabled = d.state.is_running;
                    document.getElementById('cancelBtn').disabled = !d.state.is_running;
                    logBox.innerHTML = '';
                    d.state.logs.forEach(l => {
                        const div = document.createElement('div');
                        div.textContent = l.msg;
                        if(l.is_error) div.className = 'error';
                        logBox.appendChild(div);
                    });
                    logBox.scrollTop = logBox.scrollHeight;
                } else if(d.type === 'log') {
                    const div = document.createElement('div');
                    div.textContent = d.msg;
                    if(d.is_error) div.className = 'error';
                    logBox.appendChild(div);
                    logBox.scrollTop = logBox.scrollHeight;
                } else if(d.type === 'progress') {
                    document.getElementById('task_label').textContent = d.label;
                    document.getElementById('percent_text').textContent = d.percent.toFixed(1) + '%';
                    document.getElementById('progress_bar').style.width = d.percent + '%';
                } else if(d.type === 'status_change') {
                    document.getElementById('startBtn').disabled = d.is_running;
                    document.getElementById('cancelBtn').disabled = !d.is_running;
                }
            };
            ws.onclose = () => setTimeout(connectWS, 2000);
        }

        function startProcess() {
            const api_id = document.getElementById('api_id').value.trim();
            const api_hash = document.getElementById('api_hash').value.trim();
            const bot_token = document.getElementById('bot_token').value.trim();
            const chat_id = document.getElementById('chat_id').value.trim();
            const file_urls = document.getElementById('file_urls').value.trim();

            if(!api_id || !api_hash || !bot_token || !chat_id || !file_urls) {
                return alert("Please fill in API ID, Hash, Bot Token, Chat ID, and URLs!");
            }
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => localStorage.setItem(id, eval(id)));

            const payload = {
                api_id, api_hash, bot_token, chat_id, file_urls,
                auto_shutdown: document.getElementById('auto_shutdown').checked,
                upload_mode: document.getElementById('upload_mode').value,
                video_quality: document.getElementById('video_quality').value,
                audio_quality: document.getElementById('audio_quality').value,
                watermark_text: document.getElementById('watermark_text').value.trim(),
                btn_name: document.getElementById('btn_name').value.trim(),
                btn_url: document.getElementById('btn_url').value.trim(),
                cookies_txt: document.getElementById('cookies_txt').value.trim()
            };

            fetch('/api/start', {
                method: 'POST', credentials: 'omit', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify(payload)
            }).then(r => r.json()).then(res => { if(res.error) alert(res.error); });
        }

        function cancelCurrentTask() {
            if (confirm("Cancel task?")) {
                fetch('/api/cancel', { method: 'POST' });
            }
        }

        if(localStorage.getItem('auth_session_user')) {
            showDashboard();
        }
    </script>
</body>
</html>
"""

@app.get("/")
async def index():
    return HTMLResponse(HTML_UI)

@app.get("/api/search-media")
async def search_media_endpoint(query: str):
    results = []
    try:
        yts_url = f"https://yts.mx/api/v2/list_movies.json?query_term={query}&limit=6"
        res = cffi_requests.get(yts_url, timeout=10).json()
        if res.get("data", {}).get("movies"):
            for m in res["data"]["movies"]:
                for t in m.get("torrents", []):
                    hash_val = t.get("hash")
                    title = f"{m.get('title')} ({m.get('year')}) [{t.get('quality')}]"
                    magnet = f"magnet:?xt=urn:btih:{hash_val}&dn={title}&tr=udp://open.demonii.com:1337/announce&tr=udp://tracker.openbittorrent.com:80"
                    results.append({
                        "title": title,
                        "quality": t.get("quality", "720p"),
                        "size": t.get("size", "N/A"),
                        "link": magnet
                    })
    except Exception: pass

    if len(results) < 3:
        try:
            apibay_url = f"https://apibay.org/q.php?q={query}"
            res = cffi_requests.get(apibay_url, timeout=10).json()
            if isinstance(res, list) and res[0].get("name") != "No results returned":
                for t in res[:5]:
                    name = t.get("name")
                    info_hash = t.get("info_hash")
                    size_bytes = int(t.get("size", 0))
                    size_str = f"{size_bytes / (1024*1024):.1f} MB" if size_bytes < 1024*1024*1024 else f"{size_bytes / (1024*1024*1024):.2f} GB"
                    magnet = f"magnet:?xt=urn:btih:{info_hash}&dn={name}&tr=udp://tracker.opentrackr.org:1337/announce"
                    results.append({
                        "title": name[:60],
                        "quality": "Multi-Res",
                        "size": size_str,
                        "link": magnet
                    })
        except Exception: pass

    return results

@app.post("/api/register")
async def register(request: Request):
    data = await request.json()
    u, p = data.get("username", "").strip(), data.get("password", "").strip()
    if not u or not p: raise HTTPException(status_code=400, detail="Empty fields!")
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT username FROM users WHERE username = ?", (u,))
    if c.fetchone():
        conn.close()
        raise HTTPException(status_code=400, detail="Username exists!")
    c.execute("INSERT INTO users VALUES (?, ?)", (u, hash_pw(p)))
    conn.commit()
    conn.close()
    return {"status": "ok"}

@app.post("/api/login")
async def login(request: Request):
    data = await request.json()
    u, p = data.get("username", "").strip(), data.get("password", "").strip()
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT password_hash FROM users WHERE username = ?", (u,))
    row = c.fetchone()
    conn.close()
    if not row or row[0] != hash_pw(p):
        raise HTTPException(status_code=400, detail="Invalid username or password!")
    return {"status": "ok"}

@app.post("/api/cancel")
async def cancel_task():
    global CANCEL_REQUESTED, CURRENT_SUBPROCESS
    CANCEL_REQUESTED = True
    add_log("🛑 Task cancellation requested by user!", True)
    if CURRENT_SUBPROCESS:
        try: CURRENT_SUBPROCESS.kill()
        except: pass
    return {"status": "cancelling"}

# ----------------- Helper Functions -----------------

def is_media_file(filename):
    ext = os.path.splitext(filename)[1].lower()
    return ext in ['.mp4', '.mkv', '.avi', '.mov', '.webm', '.flac', '.mp3', '.m4a', '.wav', '.aac', '.ts']

def get_final_downloaded_file(output_dir):
    """ডাউনলোড ফোল্ডারের আসল ফাইলটি নির্বাচন করে"""
    files = glob.glob(os.path.join(output_dir, "*"))
    valid = [
        f for f in files 
        if not f.endswith(('.aria2', '.part', '.ytdl')) and os.path.isfile(f)
    ]
    if not valid: return None
    return max(valid, key=os.path.getsize)

def is_direct_download_url(url):
    """চেক করে লিঙ্কটি সরাসরি ফাইল (যেমন zip, rar, apk, pdf, ইত্যাদি) কি না"""
    parsed = urlparse(url)
    clean_path = parsed.path.lower()
    direct_extensions = [
        '.zip', '.rar', '.7z', '.tar', '.gz', '.bz2', '.xz',
        '.apk', '.exe', '.msi', '.dmg', '.pkg', '.deb', '.rpm',
        '.iso', '.bin', '.img',
        '.pdf', '.epub', '.docx', '.xlsx', '.pptx', '.txt'
    ]
    return any(clean_path.endswith(ext) for ext in direct_extensions)

def is_known_streaming_site(url):
    """চেক করে লিঙ্কটি কোনো ভিডিও স্ট্রিমিং বা m3u8 প্লেলিস্ট কি না"""
    streaming_domains = [
        "youtube.com", "youtu.be", "facebook.com", "fb.watch", "instagram.com",
        "twitter.com", "x.com", "tiktok.com", "vimeo.com", "dailymotion.com",
        "reddit.com", "twitch.tv", "xhamster", "xnxx", "pornhub", "spankbang", "redtube"
    ]
    if ".m3u8" in url.lower() or "hls" in url.lower():
        return True
    return any(d in url.lower() for d in streaming_domains)

def get_video_metadata(video_path):
    duration, width, height, thumb_path = 0, 1280, 720, None
    try:
        cmd = [
            "ffprobe", "-v", "error", "-select_streams", "v:0",
            "-show_entries", "stream=width,height,duration:format=duration",
            "-of", "default=noprint_wrappers=1:nokey=1", video_path
        ]
        res = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        lines = [line.strip() for line in res.stdout.strip().split('\n') if line.strip()]
        if len(lines) >= 2:
            width = int(lines[0]) if lines[0].isdigit() else 1280
            height = int(lines[1]) if lines[1].isdigit() else 720
            duration = int(float(lines[-1])) if lines[-1].replace('.', '', 1).isdigit() else 0

        thumb_path = video_path + "_thumb.jpg"
        subprocess.run(["ffmpeg", "-y", "-ss", "00:00:02", "-i", video_path, "-vframes", "1", "-q:v", "2", thumb_path], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not os.path.exists(thumb_path): thumb_path = None
    except Exception: pass
    return duration, width, height, thumb_path

def get_media_duration(file_path):
    try:
        cmd = ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "default=noprint_wrappers=1:nokey=1", file_path]
        res = subprocess.run(cmd, stdout=subprocess.PIPE, text=True)
        dur = float(res.stdout.strip())
        if dur > 0: return dur
    except Exception: pass
    return 0.0

async def run_ffmpeg_with_live_progress_async(cmd, total_duration, label):
    global CURRENT_SUBPROCESS, CANCEL_REQUESTED
    full_cmd = list(cmd) + ["-progress", "pipe:1", "-nostats", "-threads", "0"]
    process = await asyncio.create_subprocess_exec(*full_cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
    CURRENT_SUBPROCESS = process
    last_pct = 0

    while True:
        if CANCEL_REQUESTED:
            try: process.kill()
            except Exception: pass
            break

        line_bytes = await process.stdout.readline()
        if not line_bytes: break
        line = line_bytes.decode('utf-8', errors='ignore').strip()
        curr_sec = None

        if line.startswith("out_time_us="):
            try: curr_sec = int(line.split("=")[1]) / 1000000.0
            except: pass
        elif line.startswith("out_time="):
            try:
                p = line.split("=")[1].strip().split(":")
                if len(p) == 3: curr_sec = float(p[0]) * 3600 + float(p[1]) * 60 + float(p[2])
            except: pass

        if curr_sec is not None and total_duration > 0:
            pct = min((curr_sec / total_duration) * 100.0, 100.0)
            if pct - last_pct >= 2.0 or pct >= 100.0:
                last_pct = pct
                STATE["percent"] = pct
                STATE["task_label"] = f"{label}: {pct:.1f}%"
                await broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]})

    await process.wait()
    CURRENT_SUBPROCESS = None
    return process.returncode == 0 and not CANCEL_REQUESTED

async def convert_to_mp3(file_path, audio_quality="320k"):
    add_log(f"🎵 Encoding to MP3 Audio ({audio_quality})...")
    total_dur = get_media_duration(file_path)
    base_dir = os.path.dirname(file_path)
    base_name = os.path.splitext(os.path.basename(file_path))[0]
    out_mp3 = os.path.join(base_dir, f"{base_name}.mp3")
    
    cmd = ["ffmpeg", "-y", "-i", file_path, "-vn", "-c:a", "libmp3lame", "-b:a", audio_quality, out_mp3]
    success = await run_ffmpeg_with_live_progress_async(cmd, total_dur, f"Converting Audio ({audio_quality})")
    if success and os.path.exists(out_mp3) and os.path.getsize(out_mp3) > 1000:
        if file_path != out_mp3 and os.path.exists(file_path):
            try: os.remove(file_path)
            except: pass
        add_log("✅ Audio conversion completed!")
        return out_mp3
    return file_path

async def convert_video_resolution(file_path, target_height):
    if not str(target_height).isdigit(): return file_path
    target_h = int(target_height)
    dur, w, h, _ = get_video_metadata(file_path)
    
    add_log(f"🎬 Transcoding video to {target_h}p (Universal YUV420P)...")
    total_dur = dur if dur > 0 else get_media_duration(file_path)
    base_dir = os.path.dirname(file_path)
    base_name = os.path.splitext(os.path.basename(file_path))[0]
    out_res = os.path.join(base_dir, f"{base_name}_{target_h}p.mp4")
    
    cmd = [
        "ffmpeg", "-y", "-i", file_path,
        "-vf", f"scale=-2:{target_h}",
        "-c:v", "libx264", "-crf", "23", "-preset", "veryfast",
        "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", "128k", "-ac", "2",
        "-movflags", "+faststart", out_res
    ]
    success = await run_ffmpeg_with_live_progress_async(cmd, total_dur, f"Transcoding ({target_h}p)")
    if success and os.path.exists(out_res) and os.path.getsize(out_res) > 1000:
        if os.path.exists(file_path) and file_path != out_res:
            try: os.remove(file_path)
            except: pass
        return out_res
    return file_path

async def apply_watermark(file_path, text):
    if not text: return file_path
    add_log(f"🏷️ Applying Watermark: '{text}'...")
    dur, _, _, _ = get_video_metadata(file_path)
    base_dir = os.path.dirname(file_path)
    out_wm = os.path.join(base_dir, "wm_" + os.path.basename(file_path))

    vf_filter = f"drawtext=text='{text}':x=w-tw-20:y=h-th-20:fontsize=24:fontcolor=white@0.85:shadowcolor=black@0.6:shadowx=2:shadowy=2"
    cmd = [
        "ffmpeg", "-y", "-i", file_path, "-vf", vf_filter,
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23", "-c:a", "copy", out_wm
    ]
    success = await run_ffmpeg_with_live_progress_async(cmd, dur, "Adding Watermark")
    if success and os.path.exists(out_wm) and os.path.getsize(out_wm) > 1000:
        try: os.remove(file_path)
        except: pass
        return out_wm
    return file_path

def modify_file_metadata(file_path):
    try:
        ext = os.path.splitext(file_path)[1].lower()
        if ext in ['.mp4', '.mkv', '.avi', '.mov', '.mp3', '.flac', '.m4a', '.webm']:
            temp_path = file_path + ".tmp" + ext
            cmd = ["ffmpeg", "-y", "-i", file_path, "-map_metadata", "-1", "-c", "copy", temp_path]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if os.path.exists(temp_path): os.replace(temp_path, file_path)
    except Exception: pass

async def try_cobalt_fallback(url, output_dir):
    cobalt_instances = ["https://api.cobalt.tools", "https://cobalt-api.kwiatekm.tokyo", "https://dl.khann.me/api"]
    for api in cobalt_instances:
        try:
            res = cffi_requests.post(api, json={"url": url}, headers={"Accept": "application/json"}, timeout=12).json()
            stream_url = res.get("url")
            if stream_url:
                out_name = "stream_media.mp4"
                cmd = ["aria2c", "-x", "16", "-s", "16", "-d", output_dir, "-o", out_name, stream_url]
                p = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                await p.wait()
                target = os.path.join(output_dir, out_name)
                if os.path.exists(target) and os.path.getsize(target) > 50*1024:
                    return target
        except Exception: continue
    return None

# ----------------- True Universal Downloader Engine -----------------

async def download_file_universal(url, output_dir="downloads", cookies_txt=None):
    global CANCEL_REQUESTED, CURRENT_SUBPROCESS
    os.makedirs(output_dir, exist_ok=True)
    loop = asyncio.get_running_loop()

    # ১. টরেন্ট ও ম্যাগনেট লিঙ্ক হ্যান্ডলার
    if url.startswith("magnet:?") or url.endswith(".torrent"):
        add_log("🧲 Torrent/Magnet detected. Aria2c Multi-connection starting...")
        cmd = ["aria2c", "--dir", output_dir, "--seed-time=0", "--max-connection-per-server=16", "--split=16", url]
        process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL)
        CURRENT_SUBPROCESS = process
        while True:
            if CANCEL_REQUESTED:
                process.kill()
                return None
            line = await process.stdout.readline()
            if not line: break
            line_str = line.decode('utf-8', errors='ignore')
            if "%" in line_str:
                m = re.search(r'\((\d+)%\)', line_str)
                if m:
                    pct = float(m.group(1))
                    STATE["percent"] = pct
                    STATE["task_label"] = f"Torrent: {pct:.1f}%"
                    await broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]})
        await process.wait()
        CURRENT_SUBPROCESS = None
        return get_final_downloaded_file(output_dir)

    # ২. M3U8 লাইভ ও স্ট্রিমিং প্লেলিস্ট হ্যান্ডলার
    if ".m3u8" in url.lower():
        add_log("📺 M3U8 Stream Detected! Downloading and muxing fragments into MP4...")
        out_target = os.path.join(output_dir, "HLS_Stream.mp4")
        try:
            cmd = [
                "yt-dlp",
                "--concurrent-fragments", "16",
                "--merge-output-format", "mp4",
                "-o", os.path.join(output_dir, "%(title).80s.%(ext)s"),
                url
            ]
            process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            CURRENT_SUBPROCESS = process
            await process.wait()
            CURRENT_SUBPROCESS = None
            res = get_final_downloaded_file(output_dir)
            if res: return res
        except Exception: pass

        add_log("🔄 Falling back to FFmpeg native HLS grabber...")
        cmd_ffmpeg = [
            "ffmpeg", "-y", "-protocol_whitelist", "file,http,https,tcp,tls,crypto",
            "-i", url, "-c", "copy", "-bsf:a", "aac_adtstoasc", out_target
        ]
        p_ff = await asyncio.create_subprocess_exec(*cmd_ffmpeg, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        CURRENT_SUBPROCESS = p_ff
        await p_ff.wait()
        CURRENT_SUBPROCESS = None
        if os.path.exists(out_target): return out_target

    # ৩. মেগা লিঙ্ক
    if "mega.nz" in url or "mega.co.nz" in url:
        add_log("☁️ Mega.nz detected...")
        try:
            from mega import Mega
            mega = Mega()
            m = mega.login()
            return await asyncio.to_thread(m.download_url, url, dest_path=output_dir)
        except Exception as e: add_log(f"❌ Mega error: {e}", True)

    # ৪. গুগল ড্রাইভ
    if "drive.google.com" in url:
        add_log("☁️ Google Drive detected...")
        try:
            import gdown
            res = await asyncio.to_thread(gdown.download, url, output_dir=output_dir, quiet=False, fuzzy=True)
            if res and os.path.exists(res): return res
        except Exception as e: add_log(f"❌ GDrive error: {e}", True)

    # ৫. তেরাবক্স
    if any(k in url for k in ["terabox", "1024tera", "freeterabox", "teraboxapp"]):
        add_log("☁️ Terabox processing...")
        try:
            terabox_api = f"https://terabox-dl.qt-me.workers.dev/api?url={url}"
            res = cffi_requests.get(terabox_api, timeout=20).json()
            if "downloadLink" in res: url = res["downloadLink"]
            elif "url" in res: url = res["url"]
        except Exception: pass

    # ৬. কুকিজ ফাইল (ডাউনলোড ফোল্ডারের বাইরে)
    cookie_path = None
    if cookies_txt and len(cookies_txt.strip()) > 10:
        cookie_path = "universal_session_cookies.txt"
        with open(cookie_path, "w", encoding="utf-8") as f:
            f.write(cookies_txt.strip())

    # ৭. ডিরেক্ট ফাইল লিঙ্ক হলে সরাসরি Aria2c (ZIP, RAR, APK, EXE, ISO, PDF ইত্যাদি)
    if is_direct_download_url(url):
        add_log("📦 Direct Universal File detected (.zip, .apk, .iso, etc.). Downloading with Aria2c 16-threads...")
        cmd = ["aria2c", "-x", "16", "-s", "16", "--content-disposition=true", "-d", output_dir, url]
        process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        CURRENT_SUBPROCESS = process
        await process.wait()
        CURRENT_SUBPROCESS = None
        f = get_final_downloaded_file(output_dir)
        if f: return f

    # ৮. স্ট্রিমিং ও ভিডিও সাইট (YouTube, Xhamster, XNXX, Facebook, ইত্যাদির জন্য yt-dlp)
    if is_known_streaming_site(url) or not is_direct_download_url(url):
        add_log("📺 Streaming Engine checking URL...")
        try:
            import yt_dlp
            last_p = 0
            def my_hook(d):
                nonlocal last_p
                if CANCEL_REQUESTED: raise Exception("Cancelled")
                if d['status'] == 'downloading':
                    p_str = d.get('_percent_str', '0%').replace('%', '').strip()
                    try: p = float(p_str)
                    except: p = 0.0
                    if p - last_p >= 2 or p >= 100:
                        last_p = p
                        STATE["percent"] = p
                        STATE["task_label"] = f"Downloading: {p:.1f}% | {d.get('_speed_str', 'N/A')}"
                        asyncio.run_coroutine_threadsafe(
                            broadcast({"type": "progress", "percent": p, "label": STATE["task_label"]}), loop
                        )

            ydl_opts = {
                'outtmpl': os.path.join(output_dir, "%(title).100s.%(ext)s"),
                'progress_hooks': [my_hook],
                'format': 'bestvideo[ext=mp4]+bestaudio[ext=m4a]/best[ext=mp4]/best',
                'nocheckcertificate': True,
                'no_warnings': True,
                'retries': 5,
                'extractor_args': {
                    'youtube': {'player_client': ['web_safari', 'web_embedded', 'mweb', 'ios']}
                }
            }
            if cookie_path and os.path.exists(cookie_path):
                ydl_opts['cookiefile'] = cookie_path

            def run_ytdlp():
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    fname = ydl.prepare_filename(info)
                    if os.path.exists(fname): return fname
                    return get_final_downloaded_file(output_dir)

            res = await asyncio.to_thread(run_ytdlp)
            if res and os.path.exists(res): return res
        except Exception as e:
            add_log(f"ℹ️ Streaming engine note: {e}")

    # ৯. YouTube Cobalt Fallback
    if "youtube.com" in url or "youtu.be" in url:
        cobalt_res = await try_cobalt_fallback(url, output_dir)
        if cobalt_res: return cobalt_res

    # ১০. ইউনিভার্সাল ফলব্যাক (যেকোনো সাধারণ ফাইলের জন্য Aria2c)
    add_log("🌐 Executing Universal Aria2c Engine (Preserving server filename)...")
    cmd = ["aria2c", "-x", "16", "-s", "16", "--content-disposition=true", "-d", output_dir, url]
    process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
    CURRENT_SUBPROCESS = process
    await process.wait()
    CURRENT_SUBPROCESS = None

    return get_final_downloaded_file(output_dir)

def process_large_file(file_path, max_size_bytes=2000*1024*1024):
    file_size = os.path.getsize(file_path)
    if file_size <= max_size_bytes: return [file_path], "SINGLE"
    ext = os.path.splitext(file_path)[1].lower()
    base_dir = os.path.dirname(file_path)
    file_name = os.path.splitext(os.path.basename(file_path))[0]
    
    if ext in ['.mp4', '.mkv', '.avi', '.mov', '.webm', '.flac']:
        add_log("✂️ Media > 2GB. Splitting into streamable parts...")
        dur, _, _, _ = get_video_metadata(file_path)
        parts_count = math.ceil(file_size / max_size_bytes)
        part_duration = dur / parts_count if dur > 0 else 1800
        output_files = []
        for i in range(parts_count):
            if CANCEL_REQUESTED: break
            part_filename = os.path.join(base_dir, f"{file_name}_Part_{i+1}{ext}")
            cmd_split = [
                "ffmpeg", "-y", "-ss", str(i * part_duration), "-i", file_path,
                "-t", str(part_duration), "-c", "copy", part_filename
            ]
            subprocess.run(cmd_split, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if os.path.exists(part_filename): output_files.append(part_filename)
        return output_files, "STREAMABLE_MEDIA"
    else:
        add_log("📦 Universal File > 2GB (ZIP/APK/ISO/Soft). Splitting with 7z Multi-Part...")
        zip_output = os.path.join(base_dir, f"{file_name}.7z")
        subprocess.run(["7z", "a", "-v1950m", zip_output, file_path], stdout=subprocess.DEVNULL)
        part_files = sorted(glob.glob(os.path.join(base_dir, f"{file_name}.7z.*")))
        return part_files if part_files else [zip_output], "SPLIT_ZIP"

# ----------------- Background Worker -----------------

async def background_worker(data):
    global CANCEL_REQUESTED
    CANCEL_REQUESTED = False
    STATE["is_running"] = True
    urls = data['urls']
    STATE["total_urls"] = len(urls)
    await broadcast({"type": "status_change", "is_running": True})

    try:
        from pyrogram import Client
        app_tg = Client("bot_session", api_id=int(data['api_id']), api_hash=data['api_hash'], bot_token=data['bot_token'], in_memory=True)
        await app_tg.start()

        reply_markup = None
        if data.get('btn_name') and data.get('btn_url'):
            reply_markup = InlineKeyboardMarkup([[InlineKeyboardButton(data['btn_name'], url=data['btn_url'])]])

        for idx, url in enumerate(urls, 1):
            if CANCEL_REQUESTED: break
            STATE["current_url_index"] = idx
            add_log(f"\n==========================================")
            add_log(f"🔄 Processing [{idx}/{len(urls)}]: {url}")
            add_log(f"==========================================")

            download_dir = f"temp_task_{idx}"
            os.makedirs(download_dir, exist_ok=True)

            try:
                raw_file = await download_file_universal(url, output_dir=download_dir, cookies_txt=data.get('cookies_txt'))
                if CANCEL_REQUESTED: break

                if not raw_file or not os.path.exists(raw_file):
                    add_log("❌ Failed to download file from URL!", True)
                    continue

                if is_media_file(raw_file):
                    if data.get('upload_mode') == "audio":
                        raw_file = await convert_to_mp3(raw_file, data.get('audio_quality', '320k'))
                    elif data.get('upload_mode') == "video" and data.get('video_quality') != "original":
                        raw_file = await convert_video_resolution(raw_file, data.get('video_quality'))

                    if data.get('watermark_text') and data.get('upload_mode') != "audio":
                        raw_file = await apply_watermark(raw_file, data['watermark_text'])

                    modify_file_metadata(raw_file)

                if CANCEL_REQUESTED: break

                files_to_upload, mode = process_large_file(raw_file)

                for p_idx, f_path in enumerate(files_to_upload, 1):
                    if CANCEL_REQUESTED: break
                    p_size_mb = os.path.getsize(f_path) / (1024 * 1024)
                    fname = os.path.basename(f_path)
                    add_log(f"📤 Uploading [{p_idx}/{len(files_to_upload)}]: {fname}")

                    last_pct = 0
                    async def progress_cb(current, total):
                        nonlocal last_pct
                        pct = (current / total) * 100
                        if pct - last_pct >= 2 or pct >= 100:
                            last_pct = pct
                            STATE["percent"] = pct
                            STATE["task_label"] = f"Uploading: {pct:.1f}% ({current//(1024*1024)}/{total//(1024*1024)} MB)"
                            await broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]})

                    caption = f"<b>File:</b> <code>{fname}</code>\n<b>Size:</b> {p_size_mb:.2f} MB"
                    if mode != "SINGLE": caption += f"\n<b>Part:</b> {p_idx}/{len(files_to_upload)}"

                    ext = os.path.splitext(f_path)[1].lower()

                    if data.get('upload_mode') == "audio" or ext in ['.mp3', '.flac', '.wav', '.m4a']:
                        await app_tg.send_audio(
                            chat_id=data['chat_id'], audio=f_path, caption=caption,
                            title=os.path.splitext(fname)[0], reply_markup=reply_markup, progress=progress_cb
                        )
                    elif ext in ['.mp4', '.mkv', '.webm', '.mov', '.avi']:
                        duration, width, height, thumb = get_video_metadata(f_path)
                        await app_tg.send_video(
                            chat_id=data['chat_id'], video=f_path, caption=caption,
                            duration=duration, width=width, height=height, thumb=thumb,
                            supports_streaming=True, reply_markup=reply_markup, progress=progress_cb
                        )
                        if thumb and os.path.exists(thumb): os.remove(thumb)
                    else:
                        await app_tg.send_document(
                            chat_id=data['chat_id'], document=f_path, caption=caption,
                            reply_markup=reply_markup, progress=progress_cb
                        )

                    add_log(f"✅ Successfully Uploaded: {fname}")

            except Exception as e:
                add_log(f"❌ Task error: {str(e)}", is_error=True)
            finally:
                if os.path.exists(download_dir):
                    shutil.rmtree(download_dir)
                    add_log("🧹 Cleaned task directory.")

        await app_tg.stop()
        if not CANCEL_REQUESTED:
            add_log("🎉 All Universal Tasks Completed Successfully!")

    except Exception as ex:
        add_log(f"❌ Fatal System Error: {str(ex)}", True)
    finally:
        STATE["is_running"] = False
        STATE["percent"] = 100.0 if not CANCEL_REQUESTED else 0.0
        STATE["task_label"] = "Cancelled" if CANCEL_REQUESTED else "Completed"
        CANCEL_REQUESTED = False
        await broadcast({"type": "status_change", "is_running": False})

        if data.get('auto_shutdown') and not CANCEL_REQUESTED:
            add_log("🛑 Auto-shutdown triggered: Workflow stopping in 10s...")
            for _ in range(10): await asyncio.sleep(1)
            os._exit(0)

@app.post("/api/start")
async def start_task(request: Request):
    if STATE["is_running"]: return {"error": "A task is already running!"}
    data = await request.json()
    raw_segments = re.split(r'[\n,]+', data.get("file_urls", ""))
    urls = [s.strip() for s in raw_segments if s.strip().startswith(('http', 'magnet:'))]
    if not urls: return {"error": "No valid URL or Magnet link found!"}

    data['urls'] = urls
    asyncio.create_task(background_worker(data))
    return {"status": "started"}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    active_sockets.add(ws)
    await ws.send_json({"type": "init", "state": STATE})
    try:
        while True: await ws.receive_text()
    except WebSocketDisconnect:
        active_sockets.discard(ws)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
