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

try:
    from curl_cffi import requests as cffi_requests
except ImportError:
    import requests as cffi_requests

app = FastAPI()

DB_FILE = "users.db"
COOKIE_FILE = "cookies.txt"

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

# ----------------- UI Dashboard -----------------
HTML_UI = """
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Universal Cloud Uploader Pro</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        * { box-sizing: border-box; margin: 0; padding: 0; font-family: 'Inter', sans-serif; }
        body { background: #0b0f19; color: #f8fafc; display: flex; justify-content: center; padding: 25px 12px; }
        .container { width: 100%; max-width: 720px; background: #161f30; padding: 25px; border-radius: 14px; box-shadow: 0 10px 30px rgba(0,0,0,0.6); }
        .top-bar { display: flex; justify-content: space-between; align-items: center; margin-bottom: 20px; }
        h2 { color: #38bdf8; font-weight: 700; font-size: 20px; }
        .form-group { margin-bottom: 14px; }
        .row { display: flex; gap: 12px; }
        .col { flex: 1; }
        label { display: block; font-size: 13px; margin-bottom: 6px; color: #94a3b8; font-weight: 600; }
        input[type="text"], input[type="password"], textarea, select { width: 100%; padding: 11px; border-radius: 6px; border: 1px solid #334155; background: #0b0f19; color: #fff; font-size: 13px; outline: none; transition: border-color 0.2s; }
        input:focus, textarea:focus, select:focus { border-color: #38bdf8; }
        .btn-row { display: flex; gap: 10px; margin-top: 12px; }
        button { width: 100%; padding: 12px; background: #0284c7; color: white; border: none; border-radius: 6px; font-size: 14px; font-weight: 600; cursor: pointer; transition: background 0.2s; }
        button:hover { background: #0369a1; }
        button:disabled { background: #334155; cursor: not-allowed; }
        .btn-cancel { background: #e11d48 !important; flex: 0.45; }
        .btn-cancel:hover { background: #be123c !important; }
        .btn-logout { width: auto; padding: 6px 14px; background: #475569; margin: 0; font-size: 12px; }
        .btn-logout:hover { background: #64748b; }
        .status-box { margin-top: 22px; background: #0b0f19; border-radius: 8px; padding: 16px; border: 1px solid #334155; }
        .progress-title { display: flex; justify-content: space-between; font-size: 13px; margin-bottom: 6px; font-weight: 500; }
        .progress-bar-bg { width: 100%; height: 10px; background: #334155; border-radius: 5px; overflow: hidden; margin-bottom: 14px; }
        .progress-bar-fill { width: 0%; height: 100%; background: #38bdf8; transition: width 0.2s linear; }
        .log-header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
        .log-header span { font-size: 12px; color: #64748b; font-weight: 600; }
        .clear-btn { background: transparent; color: #94a3b8; border: 1px solid #334155; padding: 3px 8px; border-radius: 4px; font-size: 11px; cursor: pointer; width: auto; margin: 0; }
        .clear-btn:hover { background: #1e293b; color: #f8fafc; }
        .log-box { height: 160px; background: #05070c; padding: 10px; border-radius: 6px; overflow-y: auto; font-family: monospace; font-size: 12px; color: #4ade80; }
        .error { color: #f87171 !important; }
        .hidden { display: none; }
        .auth-toggle { text-align: center; font-size: 13px; margin-top: 14px; color: #38bdf8; cursor: pointer; text-decoration: underline; }
        .checkbox-container { display: flex; align-items: center; gap: 8px; margin-top: 12px; background: #0f172a; padding: 10px; border-radius: 6px; border: 1px solid #334155; }
        .checkbox-container input { width: 17px; height: 17px; accent-color: #38bdf8; cursor: pointer; }
        .checkbox-container label { margin: 0; cursor: pointer; color: #e2e8f0; font-size: 13px; }
        
        .cookie-card { background: #0f172a; border: 1px dashed #38bdf8; border-radius: 8px; padding: 12px; margin-bottom: 15px; }
        .cookie-card summary { cursor: pointer; color: #38bdf8; font-size: 13px; font-weight: 600; outline: none; }
        .cookie-body { margin-top: 10px; }
        
        .footer-kill { margin-top: 25px; padding-top: 15px; border-top: 1px dashed #334155; text-align: center; }
        .btn-kill { background: #475569 !important; width: auto; padding: 8px 18px; font-size: 12px; margin: 0; color: #cbd5e1; }
        .btn-kill:hover { background: #dc2626 !important; color: #fff; }
    </style>
</head>
<body>
    <div class="container">
        <!-- Auth Section -->
        <div id="auth_section">
            <h2 id="auth_title" style="margin-bottom: 18px; text-align: center;">Account Login</h2>
            <div class="form-group">
                <label>Username</label>
                <input type="text" id="auth_user" placeholder="Enter username">
            </div>
            <div class="form-group">
                <label>Password</label>
                <input type="password" id="auth_pass" placeholder="Enter password">
            </div>
            <button id="auth_btn" onclick="handleAuth()">Login</button>
            <div class="auth-toggle" onclick="toggleAuthMode()" id="auth_toggle_text">Don't have an account? Register here</div>
        </div>

        <!-- Dashboard Section -->
        <div id="dashboard_section" class="hidden">
            <div class="top-bar">
                <h2>⚡ Universal Cloud Uploader Pro</h2>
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

            <!-- YouTube Cookies Configuration -->
            <details class="cookie-card">
                <summary>🍪 YouTube Bot Bypass / Cookies Settings <span id="cookie_badge" style="font-size: 11px; color: #94a3b8;">(Click to expand)</span></summary>
                <div class="cookie-body">
                    <p style="font-size: 12px; color: #94a3b8; margin-bottom: 8px;">
                        Paste Netscape format cookies or select a <code>cookies.txt</code> file to bypass YouTube "Sign-in to confirm you're not a bot" restrictions.
                    </p>
                    <input type="file" id="cookie_file_input" accept=".txt" style="margin-bottom: 8px; color: #94a3b8; font-size: 12px;">
                    <textarea id="cookie_text" rows="3" placeholder="# Netscape HTTP Cookie File&#10;.youtube.com TRUE / TRUE 1750000000 SOCS ..."></textarea>
                    <div style="display: flex; gap: 8px; margin-top: 8px;">
                        <button style="padding: 7px; font-size: 12px; background: #0284c7;" onclick="saveCookies()">💾 Save Cookies</button>
                        <button style="padding: 7px; font-size: 12px; background: #ef4444;" onclick="deleteCookies()">🗑️ Clear Cookies</button>
                    </div>
                </div>
            </details>

            <!-- Conversion Options -->
            <div class="row">
                <div class="col form-group">
                    <label>Upload Mode / Action</label>
                    <select id="upload_mode" onchange="toggleFormatOptions()">
                        <option value="original">📦 Original File / Native Video</option>
                        <option value="video">🎥 Convert Video (Resolution Scaling)</option>
                        <option value="audio">🎵 Convert Audio (Extract to MP3)</option>
                    </select>
                </div>
                <div class="col form-group hidden" id="video_quality_group">
                    <label>Target Video Resolution</label>
                    <select id="video_quality">
                        <option value="1080">1080p (Full HD)</option>
                        <option value="720">720p (HD)</option>
                        <option value="480">480p (SD)</option>
                        <option value="360">360p (Low - Reduced Size)</option>
                        <option value="260">260p (Ultra Low - Data Saver)</option>
                    </select>
                </div>
                <div class="col form-group hidden" id="audio_quality_group">
                    <label>Audio Bitrate</label>
                    <select id="audio_quality">
                        <option value="320k">320 kbps (Studio Quality)</option>
                        <option value="256k">256 kbps (High Quality)</option>
                        <option value="192k">192 kbps (Standard Clear)</option>
                        <option value="128k">128 kbps (Good Crisp)</option>
                        <option value="96k">96 kbps (Compact Size)</option>
                    </select>
                </div>
            </div>

            <div class="form-group">
                <label>Download URLs (Supports YouTube, Adult Sites, Direct Links, Drive, Mega)</label>
                <textarea id="file_urls" rows="4" placeholder="https://www.youtube.com/watch?v=...&#10;https://www.xnxx.com/video-...&#10;https://www.pornhub.com/view_video.php?...&#10;https://drive.google.com/file/d/..."></textarea>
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
                    <button class="clear-btn" onclick="clearLogs()">Clear Logs</button>
                </div>
                <div class="log-box" id="logs"></div>
            </div>

            <!-- Footer Kill Switch -->
            <div class="footer-kill">
                <button class="btn-kill" onclick="killWorkflow()">⚡ Kill Entire GitHub Actions Workflow</button>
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

        function toggleFormatOptions() {
            const mode = document.getElementById('upload_mode').value;
            if (mode === 'audio') {
                document.getElementById('video_quality_group').classList.add('hidden');
                document.getElementById('audio_quality_group').classList.remove('hidden');
            } else if (mode === 'video') {
                document.getElementById('video_quality_group').classList.remove('hidden');
                document.getElementById('audio_quality_group').classList.add('hidden');
            } else {
                document.getElementById('video_quality_group').classList.add('hidden');
                document.getElementById('audio_quality_group').classList.add('hidden');
            }
        }

        async function handleAuth() {
            const u = document.getElementById('auth_user').value.trim();
            const p = document.getElementById('auth_pass').value.trim();
            if(!u || !p) return alert("Please enter both username and password!");

            const endpoint = isLoginMode ? "/api/login" : "/api/register";
            try {
                const res = await fetch(endpoint, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username: u, password: p})
                });
                const data = await res.json();
                if(res.ok) {
                    if (isLoginMode) {
                        localStorage.setItem('auth_session_user', u);
                        showDashboard();
                    } else {
                        alert("Account created successfully! Please login.");
                        toggleAuthMode();
                    }
                } else {
                    alert(data.detail || "Authentication error!");
                }
            } catch(e) {
                alert("Connection failed: " + e.message);
            }
        }

        function showDashboard() {
            document.getElementById('auth_section').classList.add('hidden');
            document.getElementById('dashboard_section').classList.remove('hidden');
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => {
                const s = localStorage.getItem(id);
                if(s) document.getElementById(id).value = s;
            });
            checkCookieStatus();
            setupCookieFileWatcher();
            connectWS();
        }

        function setupCookieFileWatcher() {
            document.getElementById('cookie_file_input').addEventListener('change', function(e) {
                const file = e.target.files[0];
                if (!file) return;
                const reader = new FileReader();
                reader.onload = function(evt) {
                    document.getElementById('cookie_text').value = evt.target.result;
                };
                reader.readAsText(file);
            });
        }

        async function checkCookieStatus() {
            try {
                const res = await fetch('/api/cookie_status');
                const data = await res.json();
                const badge = document.getElementById('cookie_badge');
                if (data.has_cookies) {
                    badge.innerHTML = "✅ <span style='color: #4ade80;'>Cookies Active (" + data.size + " bytes)</span>";
                } else {
                    badge.innerHTML = "⚠️ <span style='color: #f87171;'>No Cookies Found</span>";
                }
            } catch(e) {}
        }

        async function saveCookies() {
            const cookies = document.getElementById('cookie_text').value.trim();
            if(!cookies) return alert("Please paste cookie data or choose a file first!");
            try {
                const res = await fetch('/api/save_cookies', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({cookies})
                });
                const d = await res.json();
                alert(d.message || "Cookies saved!");
                checkCookieStatus();
            } catch(e) {
                alert("Error saving cookies: " + e.message);
            }
        }

        async function deleteCookies() {
            if(!confirm("Are you sure you want to clear saved cookies?")) return;
            try {
                await fetch('/api/delete_cookies', { method: 'POST' });
                document.getElementById('cookie_text').value = '';
                document.getElementById('cookie_file_input').value = '';
                alert("Cookies deleted.");
                checkCookieStatus();
            } catch(e) {
                alert("Error clearing cookies: " + e.message);
            }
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
            const auto_shutdown = document.getElementById('auto_shutdown').checked;
            const upload_mode = document.getElementById('upload_mode').value;
            const video_quality = document.getElementById('video_quality').value;
            const audio_quality = document.getElementById('audio_quality').value;

            if(!api_id || !api_hash || !bot_token || !chat_id || !file_urls) {
                return alert("Please fill in all configuration fields!");
            }
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => localStorage.setItem(id, eval(id)));

            const payload = {
                api_id, api_hash, bot_token, chat_id, file_urls, auto_shutdown,
                upload_mode, video_quality, audio_quality
            };
            fetch('/api/start', {
                method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify(payload)
            }).then(r => r.json()).then(res => { if(res.error) alert(res.error); });
        }

        function cancelCurrentTask() {
            if (confirm("Are you sure you want to cancel the running task?")) {
                fetch('/api/cancel', { method: 'POST' }).then(r => r.json()).then(res => {
                    document.getElementById('cancelBtn').disabled = true;
                });
            }
        }

        function killWorkflow() {
            if (confirm("Are you sure you want to kill the entire GitHub Actions runner?")) {
                fetch('/api/kill', { method: 'POST' }).then(() => {
                    alert("Workflow stopped successfully!");
                });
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

@app.post("/api/register")
async def register(request: Request):
    data = await request.json()
    u = data.get("username", "").strip()
    p = data.get("password", "").strip()
    if not u or not p:
        raise HTTPException(status_code=400, detail="Username and password cannot be empty!")
    
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT username FROM users WHERE username = ?", (u,))
    if c.fetchone():
        conn.close()
        raise HTTPException(status_code=400, detail="Username already exists! Please login instead.")
    
    c.execute("INSERT INTO users VALUES (?, ?)", (u, hash_pw(p)))
    conn.commit()
    conn.close()
    return {"status": "ok"}

@app.post("/api/login")
async def login(request: Request):
    data = await request.json()
    u = data.get("username", "").strip()
    p = data.get("password", "").strip()
    if not u or not p:
        raise HTTPException(status_code=400, detail="Username and password cannot be empty!")

    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT password_hash FROM users WHERE username = ?", (u,))
    row = c.fetchone()
    conn.close()
    
    if not row:
        raise HTTPException(status_code=400, detail="User does not exist! Please register first.")
    
    if row[0] != hash_pw(p):
        raise HTTPException(status_code=400, detail="Incorrect password! Please try again.")
        
    return {"status": "ok"}

@app.get("/api/cookie_status")
async def get_cookie_status():
    exists = os.path.exists(COOKIE_FILE) and os.path.getsize(COOKIE_FILE) > 5
    size = os.path.getsize(COOKIE_FILE) if exists else 0
    return {"has_cookies": exists, "size": size}

@app.post("/api/save_cookies")
async def save_cookies(request: Request):
    data = await request.json()
    cookies = data.get("cookies", "").strip()
    if not cookies:
        raise HTTPException(status_code=400, detail="Empty cookie data provided.")
    with open(COOKIE_FILE, "w", encoding="utf-8") as f:
        f.write(cookies)
    add_log("🍪 New cookies saved to cookies.txt successfully!")
    return {"status": "ok", "message": "Cookies saved successfully!"}

@app.post("/api/delete_cookies")
async def delete_cookies():
    if os.path.exists(COOKIE_FILE):
        os.remove(COOKIE_FILE)
    add_log("🗑️ cookies.txt removed.")
    return {"status": "ok"}

@app.post("/api/cancel")
async def cancel_task():
    global CANCEL_REQUESTED, CURRENT_SUBPROCESS
    CANCEL_REQUESTED = True
    add_log("🛑 Task cancellation requested by user!", True)
    if CURRENT_SUBPROCESS:
        try: CURRENT_SUBPROCESS.kill()
        except Exception: pass
    return {"status": "cancelling"}

@app.post("/api/kill")
async def kill_workflow():
    add_log("🛑 Entire workflow terminated by user!", True)
    async def shutdown_task():
        await asyncio.sleep(1)
        os._exit(0)
    asyncio.create_task(shutdown_task())
    return {"status": "killed"}

# ----------------- Downloader & Transcoder Engine -----------------

def is_media_file(filename):
    ext = os.path.splitext(filename)[1].lower()
    return ext in ['.mp4', '.mkv', '.avi', '.mov', '.webm', '.flac', '.mp3', '.m4a', '.wav', '.aac', '.ts']

def extract_filename_from_url_or_headers(url, response_headers=None):
    filename = None
    parsed_url = urlparse(url)
    query_params = parse_qs(parsed_url.query)
    
    if 'response-content-disposition' in query_params:
        disp_str = query_params['response-content-disposition'][0]
        match = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";\n]+)"?', disp_str, re.IGNORECASE)
        if match: filename = unquote(match.group(1))

    if not filename and response_headers:
        cd = response_headers.get('content-disposition') or response_headers.get('Content-Disposition')
        if cd:
            match = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^";\n]+)"?', cd, re.IGNORECASE)
            if match: filename = unquote(match.group(1))

    if not filename:
        path_basename = os.path.basename(parsed_url.path)
        if path_basename and '.' in path_basename:
            filename = unquote(path_basename)

    if not filename or len(filename) < 3 or '.' not in filename:
        filename = "Downloaded_Media.mp4"

    return filename.strip('"\':;')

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
    try:
        cmd2 = ["ffprobe", "-v", "error", "-select_streams", "a:0", "-show_entries", "stream=duration", "-of", "default=noprint_wrappers=1:nokey=1", file_path]
        res2 = subprocess.run(cmd2, stdout=subprocess.PIPE, text=True)
        return float(res2.stdout.strip())
    except Exception:
        return 0.0

async def run_ffmpeg_with_live_progress_async(cmd, total_duration, label):
    global CURRENT_SUBPROCESS, CANCEL_REQUESTED
    full_cmd = list(cmd) + ["-progress", "pipe:1", "-nostats", "-threads", "0"]
    
    process = await asyncio.create_subprocess_exec(
        *full_cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL
    )
    CURRENT_SUBPROCESS = process
    last_pct = 0

    while True:
        if CANCEL_REQUESTED:
            try: process.kill()
            except Exception: pass
            break

        line_bytes = await process.stdout.readline()
        if not line_bytes:
            break

        line = line_bytes.decode('utf-8', errors='ignore').strip()
        curr_sec = None

        if line.startswith("out_time_us="):
            try: curr_sec = int(line.split("=")[1]) / 1000000.0
            except Exception: pass
        elif line.startswith("out_time_ms="):
            try: curr_sec = int(line.split("=")[1]) / 1000000.0
            except Exception: pass
        elif line.startswith("out_time="):
            try:
                t_str = line.split("=")[1].strip()
                p = t_str.split(":")
                if len(p) == 3:
                    curr_sec = float(p[0]) * 3600 + float(p[1]) * 60 + float(p[2])
            except Exception: pass

        if curr_sec is not None and total_duration > 0:
            pct = min((curr_sec / total_duration) * 100.0, 100.0)
            if pct - last_pct >= 1.0 or pct >= 100.0:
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
    
    cmd = [
        "ffmpeg", "-y", "-i", file_path, "-vn",
        "-c:a", "libmp3lame", "-b:a", audio_quality, out_mp3
    ]
    
    success = await run_ffmpeg_with_live_progress_async(cmd, total_dur, f"Converting Audio ({audio_quality})")
    if success and os.path.exists(out_mp3) and os.path.getsize(out_mp3) > 1000:
        if file_path != out_mp3 and os.path.exists(file_path):
            try: os.remove(file_path)
            except: pass
        add_log("✅ Audio conversion completed!")
        return out_mp3
    return file_path

def get_video_compression_profile(target_h):
    h = int(target_h)
    if h <= 260:
        return {"crf": "27", "audio_br": "96k"}
    elif h <= 360:
        return {"crf": "26", "audio_br": "112k"}
    elif h <= 480:
        return {"crf": "24", "audio_br": "128k"}
    elif h <= 720:
        return {"crf": "23", "audio_br": "128k"}
    else:
        return {"crf": "22", "audio_br": "160k"}

async def convert_video_resolution(file_path, target_height):
    if not str(target_height).isdigit(): return file_path
    target_h = int(target_height)
    dur, w, h, thumb = get_video_metadata(file_path)
    
    add_log(f"🎬 Transcoding video to {target_h}p (8-bit Universal YUV420P)...")
    total_dur = dur if dur > 0 else get_media_duration(file_path)
    base_dir = os.path.dirname(file_path)
    base_name = os.path.splitext(os.path.basename(file_path))[0]
    out_res = os.path.join(base_dir, f"{base_name}_{target_h}p.mp4")
    
    profile = get_video_compression_profile(target_h)
    
    cmd = [
        "ffmpeg", "-y", "-i", file_path,
        "-vf", f"scale=-2:{target_h}",
        "-c:v", "libx264", "-crf", profile["crf"], "-preset", "veryfast",
        "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", profile["audio_br"], "-ac", "2",
        "-movflags", "+faststart",
        out_res
    ]
    
    success = await run_ffmpeg_with_live_progress_async(cmd, total_dur, f"Transcoding ({target_h}p)")
    if success and os.path.exists(out_res) and os.path.getsize(out_res) > 1000:
        if os.path.exists(file_path) and file_path != out_res:
            try: os.remove(file_path)
            except: pass
        add_log(f"✅ Video successfully transcoded to {target_h}p!")
        return out_res
    return file_path

def modify_file_metadata(file_path):
    try:
        ext = os.path.splitext(file_path)[1].lower()
        if ext in ['.mp4', '.mkv', '.avi', '.mov', '.mp3', '.flac', '.m4a', '.webm']:
            temp_path = file_path + ".tmp" + ext
            cmd = ["ffmpeg", "-y", "-i", file_path, "-map_metadata", "-1", "-c", "copy", temp_path]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if os.path.exists(temp_path): os.replace(temp_path, file_path)
        else:
            with open(file_path, "ab") as f:
                f.write(b"\x00")
    except Exception: pass

# ----------------- Robust Video Platform & Direct Downloader -----------------

async def download_with_ytdlp(url, output_dir):
    """উন্নত yt-dlp ডাউনলোডার যা ইউটিউব, পর্নহাব, xnxx এবং সোশ্যাল ভিডিও ডাউনলোডের জন্য প্রস্তুত।"""
    global CANCEL_REQUESTED
    import yt_dlp
    loop = asyncio.get_running_loop()
    last_p = 0
    
    def my_hook(d):
        nonlocal last_p
        if CANCEL_REQUESTED:
            raise Exception("Cancelled by user")
        if d['status'] == 'downloading':
            p_str = d.get('_percent_str', '0%').replace('%', '').strip()
            try: p = float(p_str)
            except: p = 0.0
            if p - last_p >= 1.5 or p >= 100:
                last_p = p
                STATE["percent"] = p
                speed = d.get('_speed_str', 'N/A')
                eta = d.get('_eta_str', 'N/A')
                STATE["task_label"] = f"Downloading: {p:.1f}% | Speed: {speed} | ETA: {eta}"
                asyncio.run_coroutine_threadsafe(
                    broadcast({"type": "progress", "percent": p, "label": STATE["task_label"]}),
                    loop
                )

    ydl_opts = {
        'outtmpl': os.path.join(output_dir, "%(title).100s.%(ext)s"),
        'progress_hooks': [my_hook],
        'format': 'bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best',
        'merge_output_format': 'mp4',
        'nocheckcertificate': True,
        'no_warnings': True,
        'retries': 10,
        'fragment_retries': 10,
        'concurrent_fragment_downloads': 4,
        'quiet': True,
        'buffersize': 1024 * 1024
    }

    # কুকি ফাইল সক্রিয় থাকলে তা ইঞ্জিন এ যোগ হবে
    if os.path.exists(COOKIE_FILE) and os.path.getsize(COOKIE_FILE) > 5:
        add_log("🍪 Injecting cookies into yt-dlp engine...")
        ydl_opts['cookiefile'] = COOKIE_FILE

    def run_ytdlp():
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(url, download=True)
            fname = ydl.prepare_filename(info)
            # যদি ফাইলটি মার্জ হয়ে mp4 হয়ে থাকে
            base_no_ext = os.path.splitext(fname)[0]
            if os.path.exists(fname): return fname
            if os.path.exists(base_no_ext + ".mp4"): return base_no_ext + ".mp4"
            if os.path.exists(base_no_ext + ".mkv"): return base_no_ext + ".mkv"
            files = glob.glob(os.path.join(output_dir, "*"))
            return files[0] if files else None

    return await asyncio.to_thread(run_ytdlp)

async def download_file_with_progress(url, output_dir="downloads"):
    global CANCEL_REQUESTED
    os.makedirs(output_dir, exist_ok=True)
    domain = urlparse(url).netloc.lower()
    
    # ১. ক্লাউড সার্ভিস হ্যান্ডলার (Mega, Google Drive, Terabox)
    if "mega.nz" in url or "mega.co.nz" in url:
        add_log("☁️ Mega.nz link detected...")
        try:
            from mega import Mega
            mega = Mega()
            m = mega.login()
            return await asyncio.to_thread(m.download_url, url, dest_path=output_dir)
        except Exception as e: add_log(f"❌ Mega download failed: {e}", True)

    if "drive.google.com" in url:
        add_log("☁️ Google Drive link detected...")
        try:
            import gdown
            output_file = os.path.join(output_dir, "gdrive_file")
            res = await asyncio.to_thread(gdown.download, url, output_file, quiet=False, fuzzy=True)
            if res and os.path.exists(res): return res
        except Exception as e: add_log(f"❌ GDrive download failed: {e}", True)

    if any(k in url for k in ["terabox", "1024tera", "freeterabox", "teraboxapp"]):
        add_log("☁️ Terabox bypass processing...")
        try:
            terabox_api = f"https://terabox-dl.qt-me.workers.dev/api?url={url}"
            res = cffi_requests.get(terabox_api, timeout=20).json()
            if "downloadLink" in res: url = res["downloadLink"]
            elif "url" in res: url = res["url"]
        except Exception: pass

    # ২. যদি ভিডিও ও স্ট্রিমিং সাইট হয় (YouTube, Adult Sites, Social Media) -> সরাসরি yt-dlp এক্সট্র্যাক্টরে যাবে
    streaming_platforms = [
        "youtube.com", "youtu.be", "xnxx.com", "pornhub.com", "xvideos.com", 
        "redtube.com", "youporn.com", "tiktok.com", "twitter.com", "x.com", 
        "instagram.com", "facebook.com", "fb.watch", "vimeo.com", "dailymotion.com", "spankbang.com"
    ]
    is_streaming_site = any(site in domain or site in url.lower() for site in streaming_platforms)

    if is_streaming_site:
        add_log(f"🎬 Video platform recognized ({domain}). Launching Advanced Extractor...")
        try:
            result = await download_with_ytdlp(url, output_dir)
            if result and os.path.exists(result):
                return result
        except Exception as e:
            add_log(f"⚠️ Primary extractor warning: {e}. Trying direct stream...")

    # ৩. ডিরেক্ট স্ট্রিম ডাউনলোড (Curl-cffi Chrome 124 ইম্পার্সোনেশন সহ)
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Referer': f"https://{domain}/"
    }

    try:
        add_log("🔗 Attempting direct stream download...")
        def req_download():
            session = cffi_requests.Session(impersonate="chrome124")
            try:
                r = session.get(url, headers=headers, stream=True, allow_redirects=True, timeout=40)
                r.raise_for_status()
                ct = r.headers.get('content-type', '').lower()
                if 'text/html' in ct: raise Exception("HTML Webpage")
                
                total = int(r.headers.get('content-length', 0))
                filename = extract_filename_from_url_or_headers(url, r.headers)
                file_path = os.path.join(output_dir, filename)
                dl = 0
                last_p = 0
                with open(file_path, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=2*1024*1024):
                        if CANCEL_REQUESTED: raise Exception("Cancelled")
                        if chunk:
                            dl += len(chunk)
                            f.write(chunk)
                            if total:
                                pct = (dl / total) * 100
                                if pct - last_p >= 2 or pct >= 100:
                                    last_p = pct
                                    STATE["percent"] = pct
                                    STATE["task_label"] = f"Downloading: {pct:.1f}% ({dl//(1024*1024)}/{total//(1024*1024)} MB)"
                                    asyncio.run_coroutine_threadsafe(
                                        broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]}),
                                        loop
                                    )
                r.close()
                return file_path
            finally:
                session.close()

        loop = asyncio.get_running_loop()
        res = await asyncio.to_thread(req_download)
        if res and os.path.exists(res): return res
    except Exception:
        pass

    # ৪. ফলব্যাক হিসেবে yt-dlp ট্রাই করা (যদি সাধারণ ডিরেক্ট ডাউনলোডে ফেইল করে)
    if not is_streaming_site:
        try:
            add_log("ℹ️ Trying yt-dlp extractor fallback...")
            res = await download_with_ytdlp(url, output_dir)
            if res and os.path.exists(res): return res
        except Exception as e:
            add_log(f"❌ Fallback extractor failed: {e}", True)

    return None

def process_large_file(file_path, max_size_bytes=2000*1024*1024):
    file_size = os.path.getsize(file_path)
    if file_size <= max_size_bytes: return [file_path], "SINGLE"
    ext = os.path.splitext(file_path)[1].lower()
    base_dir = os.path.dirname(file_path)
    file_name = os.path.splitext(os.path.basename(file_path))[0]
    
    if ext in ['.mp4', '.mkv', '.avi', '.mov', '.webm', '.flac']:
        add_log("✂️ File > 2GB. Splitting into streamable parts...")
        cmd_dur = ["ffprobe", "-v", "error", "-show_entries", "format=duration", "-of", "default=noprint_wrappers=1:nokey=1", file_path]
        res = subprocess.run(cmd_dur, stdout=subprocess.PIPE, text=True)
        try: total_duration = float(res.stdout.strip())
        except: total_duration = 0

        parts_count = math.ceil(file_size / max_size_bytes)
        part_duration = total_duration / parts_count if total_duration > 0 else 1800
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
        add_log("📦 File > 2GB. Splitting into 7z archive parts...")
        zip_output = os.path.join(base_dir, f"{file_name}.7z")
        subprocess.run(["7z", "a", "-v2g", zip_output, file_path], stdout=subprocess.DEVNULL)
        part_files = sorted(glob.glob(os.path.join(base_dir, f"{file_name}.7z.*")))
        return part_files if part_files else [zip_output], "SPLIT_ZIP"

# ----------------- Background Worker -----------------

async def background_worker(api_id, api_hash, bot_token, chat_id, urls, auto_shutdown, upload_mode, video_quality, audio_quality):
    global CANCEL_REQUESTED
    CANCEL_REQUESTED = False
    STATE["is_running"] = True
    STATE["total_urls"] = len(urls)
    await broadcast({"type": "status_change", "is_running": True})

    try:
        from pyrogram import Client
        app_tg = Client("web_uploader_session", api_id=int(api_id), api_hash=api_hash, bot_token=bot_token, in_memory=True)
        await app_tg.start()
        
        for idx, url in enumerate(urls, 1):
            if CANCEL_REQUESTED:
                add_log("🛑 Process cancelled by user!", True)
                break

            STATE["current_url_index"] = idx
            add_log(f"\n==========================================")
            add_log(f"🔄 Processing ({idx}/{len(urls)}): {url}")
            add_log(f"==========================================")
            
            if idx > 1:
                add_log("⏳ Cooldown delay (3s)...")
                await asyncio.sleep(3)

            download_dir = f"temp_task_{idx}"
            os.makedirs(download_dir, exist_ok=True)
            
            try:
                raw_file = await download_file_with_progress(url, output_dir=download_dir)
                if CANCEL_REQUESTED: break

                if raw_file and os.path.exists(raw_file):
                    if is_media_file(raw_file):
                        if upload_mode == "audio":
                            raw_file = await convert_to_mp3(raw_file, audio_quality)
                        elif upload_mode == "video" and video_quality != "original":
                            raw_file = await convert_video_resolution(raw_file, video_quality)

                    if CANCEL_REQUESTED: break

                    raw_size_mb = os.path.getsize(raw_file) / (1024 * 1024)
                    add_log(f"📦 File Ready: {os.path.basename(raw_file)} ({raw_size_mb:.2f} MB)")
                    
                    modify_file_metadata(raw_file)
                    files_to_upload, mode = process_large_file(raw_file)
                    
                    for p_idx, f_path in enumerate(files_to_upload, 1):
                        if CANCEL_REQUESTED: break

                        p_size_mb = os.path.getsize(f_path) / (1024 * 1024)
                        fname = os.path.basename(f_path)
                        add_log(f"📤 Uploading ({p_idx}/{len(files_to_upload)}): {fname}")
                        
                        last_pct = 0
                        async def progress_cb(current, total):
                            nonlocal last_pct
                            if CANCEL_REQUESTED: raise Exception("Cancelled by user")
                            pct = (current / total) * 100
                            if pct - last_pct >= 2 or pct >= 100:
                                last_pct = pct
                                STATE["percent"] = pct
                                STATE["task_label"] = f"Uploading ({p_idx}/{len(files_to_upload)}): {pct:.1f}% ({current//(1024*1024)}/{total//(1024*1024)} MB)"
                                await broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]})

                        caption = f"<b>File:</b> <code>{fname}</code>\n<b>Size:</b> {p_size_mb:.2f} MB"
                        if mode != "SINGLE": caption += f"\n<b>Part:</b> {p_idx}/{len(files_to_upload)}"

                        ext = os.path.splitext(f_path)[1].lower()

                        if upload_mode == "audio" or ext == ".mp3":
                            await app_tg.send_audio(
                                chat_id=chat_id, audio=f_path, caption=caption,
                                title=os.path.splitext(fname)[0], progress=progress_cb
                            )
                        elif ext in ['.mp4', '.mkv', '.webm', '.mov', '.avi']:
                            duration, width, height, thumb = get_video_metadata(f_path)
                            await app_tg.send_video(
                                chat_id=chat_id, video=f_path, caption=caption,
                                duration=duration, width=width, height=height, thumb=thumb,
                                supports_streaming=True, progress=progress_cb
                            )
                            if thumb and os.path.exists(thumb): os.remove(thumb)
                        else:
                            await app_tg.send_document(chat_id=chat_id, document=f_path, caption=caption, progress=progress_cb)

                        add_log(f"✅ Upload completed: {fname}")
                else:
                    add_log("❌ Failed to download file from URL!", True)

            except Exception as ex:
                add_log(f"❌ Task stopped/failed: {str(ex)}", is_error=True)
            finally:
                if os.path.exists(download_dir):
                    shutil.rmtree(download_dir)
                    add_log("🧹 Cleaned temporary task directory.")

        await app_tg.stop()
        if not CANCEL_REQUESTED:
            add_log("🎉 All URLs processed and uploaded successfully!")

    except Exception as e:
        add_log(f"❌ System error: {str(e)}", is_error=True)
    finally:
        STATE["is_running"] = False
        STATE["percent"] = 100.0 if not CANCEL_REQUESTED else 0.0
        STATE["task_label"] = "Cancelled" if CANCEL_REQUESTED else "Completed"
        CANCEL_REQUESTED = False
        await broadcast({"type": "status_change", "is_running": False})

        if auto_shutdown and not CANCEL_REQUESTED:
            add_log("🛑 Auto-shutdown triggered: Workflow stopping in 10s...")
            for _ in range(10): await asyncio.sleep(1)
            os._exit(0)

@app.post("/api/start")
async def start_task(request: Request):
    if STATE["is_running"]:
        return {"error": "A task is already running! Please wait or cancel it."}
    
    data = await request.json()
    raw_input = data.get("file_urls", "")
    raw_segments = re.split(r'[\n,]+', raw_input)
    urls = [s.strip() for s in raw_segments if s.strip().startswith('http')]
    
    if not urls:
        return {"error": "No valid URL found!"}

    asyncio.create_task(background_worker(
        api_id=data['api_id'],
        api_hash=data['api_hash'],
        bot_token=data['bot_token'],
        chat_id=data['chat_id'],
        urls=urls,
        auto_shutdown=data.get('auto_shutdown', False),
        upload_mode=data.get('upload_mode', 'original'),
        video_quality=data.get('video_quality', 'original'),
        audio_quality=data.get('audio_quality', '320k')
    ))
    return {"status": "started"}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    active_sockets.add(ws)
    await ws.send_json({"type": "init", "state": STATE})
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        active_sockets.discard(ws)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)
