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
from urllib.parse import unquote, urlparse, parse_qs, quote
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
COOKIE_FILE = "saved_cookies.txt"

# দ্রুতগতির গ্লোবাল ট্র্যাকার লিস্ট (ম্যাগনেট লিঙ্ক দ্রুত সক্রিয় করার জন্য)
FAST_TRACKERS = [
    "udp://tracker.opentrackr.org:1337/announce",
    "http://tracker.opentrackr.org:1337/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://explodie.org:6969/announce",
    "udp://tracker.openbittorrent.com:80/announce"
]

def init_db():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS users (username TEXT PRIMARY KEY, password_hash TEXT)''')
    c.execute('''CREATE TABLE IF NOT EXISTS extensions (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, url TEXT, enabled INTEGER)''')
    
    c.execute("SELECT count(*) FROM extensions")
    if c.fetchone()[0] == 0:
        default_exts = [
            ("Torrentio (Global)", "https://torrentio.strem.fun", 1),
            ("MediaFusion (Hindi & Indian)", "https://mediafusion.elfhosted.com", 1),
            ("KnightCrawler (Multi-Source)", "https://knightcrawler.elfhosted.com", 1)
        ]
        c.executemany("INSERT INTO extensions (name, url, enabled) VALUES (?, ?, ?)", default_exts)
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
        .container { width: 100%; max-width: 800px; background: #161f30; padding: 25px; border-radius: 14px; box-shadow: 0 10px 30px rgba(0,0,0,0.6); }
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
        
        .hidden { display: none !important; }
        
        .cookie-box { background: #0f172a; padding: 12px 14px; border-radius: 8px; border: 1px solid #f59e0b; margin-bottom: 16px; }
        
        /* Media Search Hub Box */
        .search-box { background: #0f172a; padding: 14px; border-radius: 8px; border: 1px solid #38bdf8; margin-bottom: 16px; }
        
        /* Poster Grid View */
        .media-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(130px, 1fr)); gap: 12px; margin-top: 14px; max-height: 380px; overflow-y: auto; padding-right: 4px; }
        .media-card { background: #161f30; border-radius: 8px; overflow: hidden; border: 1px solid #334155; cursor: pointer; transition: transform 0.2s, border-color 0.2s; display: flex; flex-direction: column; position: relative; }
        .media-card:hover { transform: translateY(-3px); border-color: #38bdf8; }
        .media-card img { width: 100%; height: 180px; object-fit: cover; background: #0b0f19; }
        .media-card-body { padding: 8px; display: flex; flex-direction: column; flex: 1; justify-content: space-between; }
        .media-card-title { font-size: 12px; font-weight: 600; color: #f1f5f9; line-height: 1.3; max-height: 30px; overflow: hidden; }
        .media-card-sub { font-size: 11px; color: #94a3b8; margin-top: 4px; display: flex; justify-content: space-between; align-items: center; }
        .type-badge { position: absolute; top: 6px; left: 6px; background: rgba(15,23,42,0.85); backdrop-filter: blur(4px); font-size: 10px; font-weight: 600; padding: 2px 6px; border-radius: 4px; color: #38bdf8; border: 1px solid #334155; }

        /* Modal Dialog */
        .modal { position: fixed; top: 0; left: 0; width: 100%; height: 100%; background: rgba(0,0,0,0.85); display: flex; justify-content: center; align-items: center; z-index: 1000; padding: 15px; }
        .modal.hidden { display: none !important; }
        .modal-content { background: #161f30; width: 100%; max-width: 650px; border-radius: 12px; border: 1px solid #38bdf8; padding: 20px; max-height: 90vh; overflow-y: auto; position: relative; box-shadow: 0 10px 40px rgba(0,0,0,0.8); }
        .modal-close { position: absolute; top: 12px; right: 14px; font-size: 26px; color: #94a3b8; cursor: pointer; background: transparent; border: none; width: auto; padding: 4px 8px; line-height: 1; }
        .modal-close:hover { color: #f87171; }
        
        .season-tabs { display: flex; gap: 8px; overflow-x: auto; padding-bottom: 8px; margin: 12px 0; border-bottom: 1px solid #334155; }
        .season-tab { padding: 6px 14px; background: #0f172a; border: 1px solid #334155; border-radius: 6px; color: #cbd5e1; font-size: 12px; cursor: pointer; white-space: nowrap; }
        .season-tab.active { background: #0284c7; border-color: #38bdf8; color: #fff; font-weight: 600; }
        .episode-list { display: flex; flex-direction: column; gap: 6px; max-height: 220px; overflow-y: auto; }
        .episode-item { background: #0f172a; padding: 8px 12px; border-radius: 6px; font-size: 12px; cursor: pointer; display: flex; justify-content: space-between; align-items: center; border: 1px solid #334155; }
        .episode-item:hover { border-color: #38bdf8; background: #1a263c; }
        .episode-item.active { border-color: #38bdf8; background: #1e293b; }
        .stream-list { display: flex; flex-direction: column; gap: 6px; margin-top: 14px; max-height: 200px; overflow-y: auto; }
        .stream-item { background: #0d1527; padding: 8px 12px; border-radius: 6px; display: flex; justify-content: space-between; align-items: center; border: 1px solid #1e293b; }
        .search-add-btn { background: #10b981; color: #fff; border: none; padding: 6px 12px; border-radius: 4px; font-size: 12px; cursor: pointer; width: auto; white-space: nowrap; }
        .search-add-btn:hover { background: #059669; }

        .ext-box { background: #0d1527; padding: 12px 14px; border-radius: 8px; border: 1px dashed #64748b; margin-bottom: 16px; }
        .ext-item { display: flex; justify-content: space-between; align-items: center; background: #111a2e; padding: 7px 10px; border-radius: 5px; margin-top: 6px; font-size: 12px; }
        .badge { background: #e11d48; color:#fff; font-size: 10px; padding: 2px 6px; border-radius: 4px; font-weight: 600; margin-right: 4px; }
        .badge-desi { background: #ea580c !important; }

        .checkbox-container { display: flex; align-items: center; gap: 8px; margin-top: 10px; background: #0f172a; padding: 10px; border-radius: 6px; border: 1px solid #334155; }
        .checkbox-container input { width: 17px; height: 17px; accent-color: #38bdf8; cursor: pointer; }
        .checkbox-container label { margin: 0; cursor: pointer; color: #e2e8f0; font-size: 13px; }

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

            <!-- Dedicated Cookie Manager Box -->
            <div class="cookie-box">
                <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px;">
                    <label style="color: #fbbf24; margin: 0; font-size: 13px;">🍪 YouTube & Web Cookies (Fix "Sign in" & Bot Detection)</label>
                    <span id="cookie_status" style="font-size: 11px; color: #94a3b8;">No cookie uploaded</span>
                </div>
                <div class="row" style="align-items: center;">
                    <input type="file" id="cookie_file_input" accept=".txt" onchange="uploadCookieFile(this)" style="padding: 7px;">
                    <button type="button" onclick="clearCookie()" class="clear-btn" style="padding: 8px 12px; height: 38px;">Remove</button>
                </div>
                <textarea id="cookies_txt" rows="2" style="margin-top: 8px; font-size: 11px;" placeholder="Or paste Netscape format cookies.txt text here directly..."></textarea>
            </div>

            <!-- Media Search Hub (with Hide / Clear button) -->
            <div class="search-box">
                <div style="display:flex; justify-content:space-between; align-items:center; margin-bottom:6px;">
                    <label style="color: #38bdf8; margin:0;">🎬 Movie & Series Search Hub</label>
                    <div style="display:flex; gap:10px; align-items:center;">
                        <button id="toggle_results_btn" class="clear-btn hidden" onclick="toggleResultsVisibility()">▲ Hide Results</button>
                        <span style="font-size:12px; color:#38bdf8; cursor:pointer; text-decoration:underline;" onclick="toggleExtManager()">🧩 Extensions</span>
                    </div>
                </div>
                
                <div class="row" style="margin-bottom: 8px;">
                    <div style="flex: 2;">
                        <input type="text" id="media_query" placeholder="Type Movie / Series (e.g. Mirzapur, Deadpool, Jawan)..." onkeypress="if(event.key==='Enter') searchMediaCatalog()">
                    </div>
                    <div style="flex: 1.2;">
                        <select id="media_lang">
                            <option value="hindi">🇮🇳 Hindi / Dual Audio Only</option>
                            <option value="all" selected>🔥 All Languages (Hindi + Global)</option>
                            <option value="global">🌍 Global / English Only</option>
                        </select>
                    </div>
                    <button onclick="searchMediaCatalog()" style="width: 90px; padding: 10px; background: #0284c7;">🔍 Search</button>
                    <button onclick="clearSearch()" class="clear-btn" style="width: auto; padding: 0 10px; height: 38px; color:#f87171; border-color:#f87171;">✕ Clear</button>
                </div>

                <!-- Extension Manager Panel -->
                <div class="ext-box hidden" id="ext_panel">
                    <div style="font-size:12px; font-weight:600; color:#cbd5e1; margin-bottom:6px;">🔌 Add New Cloudstream / Stremio Extension</div>
                    <div class="row">
                        <input type="text" id="ext_name" placeholder="Extension Name (e.g. DesiHub)">
                        <input type="text" id="ext_url" placeholder="Manifest URL (https://.../manifest.json)">
                        <button onclick="addExtension()" style="width: auto; padding: 7px 14px; font-size: 12px; background: #10b981;">+ Install</button>
                    </div>
                    <div style="margin-top:10px; font-size:11px; color:#94a3b8; font-weight:600;">ACTIVE PROVIDERS:</div>
                    <div id="ext_list"></div>
                </div>

                <!-- Poster Grid View -->
                <div class="media-grid hidden" id="media_grid"></div>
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

            <!-- Advanced Options -->
            <div class="row">
                <div class="col form-group">
                    <label>Video Watermark Text (Optional)</label>
                    <input type="text" id="watermark_text" placeholder="e.g. @MyChannelName">
                </div>
                <div class="col form-group">
                    <label>Inline Button (Optional)</label>
                    <div class="row">
                        <input type="text" id="btn_name" placeholder="Label">
                        <input type="text" id="btn_url" placeholder="URL">
                    </div>
                </div>
            </div>

            <div class="form-group">
                <label>Download URLs / Magnets / File Links (Any file supported)</label>
                <textarea id="file_urls" rows="4" placeholder="YouTube, Xhamster, XNXX, M3U8 Live Streams, ZIP, RAR, APK, Mega, Drive, Magnets..."></textarea>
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

            <!-- Footer Kill Switch -->
            <div class="footer-kill">
                <button class="btn-kill" onclick="killWorkflow()">⚡ Kill Entire GitHub Actions Workflow</button>
            </div>
        </div>
    </div>

    <!-- Details Modal -->
    <div id="media_modal" class="modal hidden">
        <div class="modal-content">
            <button class="modal-close" onclick="closeModal()">&times;</button>
            <div style="display:flex; gap:16px;">
                <img id="modal_poster" src="" style="width:100px; height:145px; border-radius:6px; object-fit:cover; border:1px solid #334155; display:none;">
                <div style="flex:1;">
                    <h3 id="modal_title" style="color:#38bdf8; font-size:16px;">Title</h3>
                    <div id="modal_meta" style="font-size:12px; color:#94a3b8; margin:4px 0;">Year • Type</div>
                    <div id="modal_desc" style="font-size:11px; color:#cbd5e1; max-height:80px; overflow-y:auto; line-height:1.4;">Description...</div>
                </div>
            </div>

            <!-- Series Section (Seasons & Episodes) -->
            <div id="series_section" class="hidden">
                <div class="season-tabs" id="season_tabs"></div>
                <div style="font-size:12px; color:#94a3b8; margin-bottom:6px; font-weight:600;">EPISODES (Click episode to view qualities):</div>
                <div class="episode-list" id="episode_list"></div>
            </div>

            <!-- Streams Section -->
            <div style="margin-top:14px;">
                <div style="font-size:12px; color:#38bdf8; font-weight:600;" id="stream_header">Available Streams & Qualities:</div>
                <div class="stream-list" id="stream_list">
                    <div style="font-size:12px; color:#94a3b8; text-align:center; padding:10px;">Select an item to load streams...</div>
                </div>
            </div>
        </div>
    </div>

    <script>
        let isLoginMode = true;
        let ws;
        let currentSeriesData = null;

        function toggleAuthMode() {
            isLoginMode = !isLoginMode;
            document.getElementById('auth_title').textContent = isLoginMode ? "Account Login" : "Create an Account";
            document.getElementById('auth_btn').textContent = isLoginMode ? "Login" : "Register";
            document.getElementById('auth_toggle_text').textContent = isLoginMode ? "Don't have an account? Register here" : "Already have an account? Login here";
        }

        function toggleFormatOptions() {
            const mode = document.getElementById('upload_mode').value;
            document.getElementById('video_quality_group').classList.toggle('hidden', mode !== 'video');
            document.getElementById('audio_quality_group').classList.toggle('hidden', mode !== 'audio');
        }

        function toggleExtManager() {
            const panel = document.getElementById('ext_panel');
            panel.classList.toggle('hidden');
            if(!panel.classList.contains('hidden')) loadExtensions();
        }

        function toggleResultsVisibility() {
            const grid = document.getElementById('media_grid');
            const btn = document.getElementById('toggle_results_btn');
            grid.classList.toggle('hidden');
            btn.textContent = grid.classList.contains('hidden') ? '▼ Show Results' : '▲ Hide Results';
        }

        function clearSearch() {
            document.getElementById('media_query').value = '';
            document.getElementById('media_grid').innerHTML = '';
            document.getElementById('media_grid').classList.add('hidden');
            document.getElementById('toggle_results_btn').classList.add('hidden');
        }

        async function loadExtensions() {
            try {
                const res = await fetch('/api/extensions');
                const exts = await res.json();
                const list = document.getElementById('ext_list');
                list.innerHTML = '';
                exts.forEach(e => {
                    const div = document.createElement('div');
                    div.className = 'ext-item';
                    div.innerHTML = `
                        <span><b>${e.name}</b> (${e.url})</span>
                        <button onclick="deleteExtension(${e.id})" style="width:auto; padding:3px 8px; font-size:11px; background:#ef4444;">Delete</button>
                    `;
                    list.appendChild(div);
                });
            } catch(e) {}
        }

        async function addExtension() {
            const name = document.getElementById('ext_name').value.trim();
            const url = document.getElementById('ext_url').value.trim();
            if(!name || !url) return alert("Please fill both name and manifest URL!");
            const res = await fetch('/api/extensions', {
                method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({name, url})
            });
            if(res.ok) {
                alert("Extension added successfully!");
                document.getElementById('ext_name').value = '';
                document.getElementById('ext_url').value = '';
                loadExtensions();
            }
        }

        async function deleteExtension(id) {
            await fetch('/api/extensions/' + id, { method: 'DELETE' });
            loadExtensions();
        }

        function uploadCookieFile(input) {
            const file = input.files[0];
            if(!file) return;
            const reader = new FileReader();
            reader.onload = function(e) {
                const text = e.target.result;
                document.getElementById('cookies_txt').value = text;
                document.getElementById('cookie_status').textContent = '🟢 Cookie Loaded (' + text.split('\\n').length + ' lines)';
                document.getElementById('cookie_status').style.color = '#4ade80';
                fetch('/api/save-cookie', {
                    method: 'POST', headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({cookies_txt: text})
                });
            };
            reader.readAsText(file);
        }

        function clearCookie() {
            document.getElementById('cookies_txt').value = '';
            document.getElementById('cookie_file_input').value = '';
            document.getElementById('cookie_status').textContent = 'No cookie uploaded';
            document.getElementById('cookie_status').style.color = '#94a3b8';
            fetch('/api/save-cookie', {
                method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({cookies_txt: ''})
            });
        }

        async function searchMediaCatalog() {
            const q = document.getElementById('media_query').value.trim();
            if(!q) return alert("Please enter search term!");
            const grid = document.getElementById('media_grid');
            const toggleBtn = document.getElementById('toggle_results_btn');
            
            grid.classList.remove('hidden');
            toggleBtn.classList.remove('hidden');
            toggleBtn.textContent = '▲ Hide Results';
            grid.innerHTML = '<div style="font-size:12px; color:#94a3b8; grid-column: 1/-1; text-align:center; padding:15px;">🔍 Searching movie & series posters...</div>';

            try {
                const res = await fetch(`/api/search-catalog?query=${encodeURIComponent(q)}`);
                const items = await res.json();
                if(!items.length) {
                    grid.innerHTML = '<div style="font-size:12px; color:#f87171; grid-column: 1/-1; text-align:center; padding:15px;">No titles found! Try another name.</div>';
                    return;
                }
                grid.innerHTML = '';
                items.forEach(it => {
                    const card = document.createElement('div');
                    card.className = 'media-card';
                    const posterSrc = it.poster || 'https://via.placeholder.com/200x300?text=No+Poster';
                    card.innerHTML = `
                        <div class="type-badge">${it.type === 'series' ? '📺 Series' : '🎬 Movie'}</div>
                        <img src="${posterSrc}" loading="lazy" onerror="this.src='https://via.placeholder.com/200x300?text=Poster'">
                        <div class="media-card-body">
                            <div class="media-card-title">${it.name}</div>
                            <div class="media-card-sub">
                                <span>${it.year || ''}</span>
                                <span style="color:#38bdf8;">Browse ➔</span>
                            </div>
                        </div>
                    `;
                    card.onclick = () => openMediaModal(it);
                    grid.appendChild(card);
                });
            } catch(e) {
                grid.innerHTML = '<div style="font-size:12px; color:#f87171; grid-column: 1/-1; text-align:center; padding:15px;">Search failed!</div>';
            }
        }

        async function openMediaModal(item) {
            document.getElementById('media_modal').classList.remove('hidden');
            const posterEl = document.getElementById('modal_poster');
            if (item.poster) {
                posterEl.src = item.poster;
                posterEl.style.display = 'block';
            } else {
                posterEl.style.display = 'none';
            }
            document.getElementById('modal_title').textContent = item.name;
            document.getElementById('modal_meta').textContent = `${item.year || ''} • ${item.type === 'series' ? 'TV Series' : 'Movie'}`;
            document.getElementById('modal_desc').textContent = 'Loading details...';
            document.getElementById('stream_list').innerHTML = '<div style="font-size:12px; color:#94a3b8; text-align:center; padding:10px;">⏳ Searching streams & qualities...</div>';

            const lang = document.getElementById('media_lang').value;

            if (item.type === 'movie') {
                document.getElementById('series_section').classList.add('hidden');
                document.getElementById('stream_header').textContent = `Available Streams for "${item.name}":`;
                loadMovieStreams(item.id, item.name, lang);
            } else {
                document.getElementById('series_section').classList.remove('hidden');
                loadSeriesCatalog(item.id, lang);
            }
        }

        async function loadMovieStreams(imdb_id, title, lang) {
            try {
                const res = await fetch(`/api/movie-streams?id=${imdb_id}&name=${encodeURIComponent(title)}&lang=${lang}`);
                const streams = await res.json();
                renderStreams(streams);
            } catch(e) {
                document.getElementById('stream_list').innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center;">Failed to load streams.</div>';
            }
        }

        async function loadSeriesCatalog(imdb_id, lang) {
            try {
                const res = await fetch(`/api/series-details?id=${imdb_id}`);
                const data = await res.json();
                currentSeriesData = data;
                document.getElementById('modal_desc').textContent = data.description || 'No description available.';

                const tabs = document.getElementById('season_tabs');
                tabs.innerHTML = '';
                const seasons = Object.keys(data.seasons).sort((a,b)=>Number(a)-Number(b));
                if (!seasons.length) {
                    tabs.innerHTML = '<span style="font-size:12px; color:#94a3b8;">No seasons found.</span>';
                    return;
                }

                seasons.forEach((s, idx) => {
                    const btn = document.createElement('div');
                    btn.className = 'season-tab' + (idx === 0 ? ' active' : '');
                    btn.textContent = `Season ${s}`;
                    btn.onclick = () => {
                        document.querySelectorAll('.season-tab').forEach(t => t.classList.remove('active'));
                        btn.classList.add('active');
                        renderEpisodes(s, imdb_id, lang);
                    };
                    tabs.appendChild(btn);
                });

                renderEpisodes(seasons[0], imdb_id, lang);
            } catch(e) {
                document.getElementById('stream_list').innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center;">Failed to load series details.</div>';
            }
        }

        function renderEpisodes(season, imdb_id, lang) {
            const list = document.getElementById('episode_list');
            list.innerHTML = '';
            const episodes = currentSeriesData.seasons[season] || [];
            
            episodes.forEach((ep, idx) => {
                const div = document.createElement('div');
                div.className = 'episode-item';
                div.innerHTML = `
                    <span><b>Ep ${ep.episode}:</b> ${ep.title}</span>
                    <span style="color:#38bdf8; font-size:11px;">Select ➔</span>
                `;
                div.onclick = () => {
                    document.querySelectorAll('.episode-item').forEach(e => e.classList.remove('active'));
                    div.classList.add('active');
                    loadEpisodeStreams(imdb_id, season, ep.episode, lang);
                };
                list.appendChild(div);
                if (idx === 0) div.click();
            });
        }

        async function loadEpisodeStreams(imdb_id, season, episode, lang) {
            document.getElementById('stream_header').textContent = `Streams for Season ${season} - Episode ${episode}:`;
            document.getElementById('stream_list').innerHTML = '<div style="font-size:12px; color:#94a3b8; text-align:center; padding:10px;">⏳ Finding streams for S'+season+'E'+episode+'...</div>';
            try {
                const res = await fetch(`/api/episode-streams?id=${imdb_id}&season=${season}&episode=${episode}&lang=${lang}`);
                const streams = await res.json();
                renderStreams(streams);
            } catch(e) {
                document.getElementById('stream_list').innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center;">Failed to load episode streams.</div>';
            }
        }

        function renderStreams(streams) {
            const box = document.getElementById('stream_list');
            box.innerHTML = '';
            if (!streams.length) {
                box.innerHTML = '<div style="font-size:12px; color:#f87171; text-align:center; padding:10px;">No stream links found for this selection.</div>';
                return;
            }
            streams.forEach(s => {
                const div = document.createElement('div');
                div.className = 'stream-item';
                const badge = s.is_hindi ? '<span class="badge badge-desi">🇮🇳 Hindi / Dual</span>' : '<span class="badge">🌍 Global</span>';
                div.innerHTML = `
                    <div style="flex:1; margin-right:10px;">
                        <div style="font-size:12px; color:#f1f5f9; font-weight:500;">${badge} ${s.title}</div>
                        <div style="font-size:11px; color:#94a3b8; margin-top:2px;">📦 Size: ${s.size} | ⚡ Quality: ${s.quality}</div>
                    </div>
                    <button class="search-add-btn" onclick="addUrlToQueue('${encodeURIComponent(s.link)}')">➕ Add Link</button>
                `;
                box.appendChild(div);
            });
        }

        function closeModal() {
            document.getElementById('media_modal').classList.add('hidden');
        }

        window.addEventListener('click', function(e) {
            const m = document.getElementById('media_modal');
            if (e.target === m) closeModal();
        });
        window.addEventListener('keydown', function(e) {
            if (e.key === 'Escape') closeModal();
        });

        // লিংক কিউ-তে যোগ হলে স্বয়ংক্রিয়ভাবে মডেল ও সার্চ রেজাল্ট হাইড করা
        function addUrlToQueue(encodedLink) {
            const link = decodeURIComponent(encodedLink);
            const textarea = document.getElementById('file_urls');
            textarea.value = textarea.value.trim() ? textarea.value + "\\n" + link : link;
            closeModal();
            // অটোমেটিক সার্চ রেজাল্ট হাইড
            document.getElementById('media_grid').classList.add('hidden');
            const toggleBtn = document.getElementById('toggle_results_btn');
            if(toggleBtn) toggleBtn.textContent = '▼ Show Results';
            alert("✅ Link Added to Download Box! Search results collapsed.");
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
            if (confirm("Cancel current task?")) {
                fetch('/api/cancel', { method: 'POST' });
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

# ----------------- Cloudstream Catalog, Series & Episode APIs -----------------

@app.get("/api/extensions")
async def get_extensions():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT id, name, url, enabled FROM extensions")
    rows = c.fetchall()
    conn.close()
    return [{"id": r[0], "name": r[1], "url": r[2], "enabled": bool(r[3])} for r in rows]

@app.post("/api/extensions")
async def add_extension_endpoint(request: Request):
    data = await request.json()
    name = data.get("name", "").strip()
    url = data.get("url", "").strip()
    if url.endswith("/manifest.json"): url = url.replace("/manifest.json", "")
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("INSERT INTO extensions (name, url, enabled) VALUES (?, ?, 1)", (name, url))
    conn.commit()
    conn.close()
    return {"status": "ok"}

@app.delete("/api/extensions/{ext_id}")
async def delete_extension_endpoint(ext_id: int):
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("DELETE FROM extensions WHERE id = ?", (ext_id,))
    conn.commit()
    conn.close()
    return {"status": "ok"}

@app.get("/api/search-catalog")
async def search_catalog(query: str):
    results = []
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    
    for cat in ["movie", "series"]:
        try:
            url = f"https://v3-cinemeta.strem.io/catalog/{cat}/top/search={quote(query)}.json"
            res = cffi_requests.get(url, headers=headers, timeout=6).json()
            for m in res.get("metas", [])[:6]:
                results.append({
                    "id": m.get("id"),
                    "type": cat,
                    "name": m.get("name"),
                    "year": m.get("releaseInfo", ""),
                    "poster": m.get("poster")
                })
        except Exception: pass

    return results

@app.get("/api/series-details")
async def series_details(id: str):
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    try:
        url = f"https://v3-cinemeta.strem.io/meta/series/{id}.json"
        res = cffi_requests.get(url, headers=headers, timeout=8).json()
        meta = res.get("meta", {})
        seasons = {}
        for vid in meta.get("videos", []):
            s = str(vid.get("season", 1))
            e = vid.get("number", 1)
            t = vid.get("title") or f"Episode {e}"
            if s not in seasons: seasons[s] = []
            seasons[s].append({"episode": e, "title": t, "id": vid.get("id")})
        
        for s in seasons:
            seasons[s].sort(key=lambda x: x["episode"])

        return {
            "name": meta.get("name"),
            "description": meta.get("description", ""),
            "seasons": seasons
        }
    except Exception as e:
        return {"error": str(e), "seasons": {}}

@app.get("/api/movie-streams")
async def movie_streams(id: str, name: str, lang: str = "all"):
    return await fetch_streams_from_all_providers(id, name, is_series=False, lang=lang)

@app.get("/api/episode-streams")
async def episode_streams(id: str, season: int, episode: int, lang: str = "all"):
    stream_id = f"{id}:{season}:{episode}"
    return await fetch_streams_from_all_providers(stream_id, f"S{season}E{episode}", is_series=True, lang=lang)

async def fetch_streams_from_all_providers(stream_id, title_fallback, is_series=False, lang="all"):
    results = []
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT url FROM extensions WHERE enabled = 1")
    ext_urls = [r[0] for r in c.fetchall()]
    conn.close()

    cat_type = "series" if is_series else "movie"

    # ম্যাগনেটের সাথে হাই-স্পিড ট্র্যাকার যুক্ত করা
    tracker_params = "".join([f"&tr={quote(tr)}" for tr in FAST_TRACKERS])

    for ext in ext_urls:
        try:
            url = f"{ext}/stream/{cat_type}/{stream_id}.json"
            res = cffi_requests.get(url, headers=headers, timeout=6).json()
            for s in res.get("streams", [])[:7]:
                info_hash = s.get("infoHash")
                if not info_hash: continue
                raw_title = s.get("title", "")
                is_hindi_stream = any(k in raw_title.lower() for k in ["hindi", "dual", "bollywood", "dubbed"])
                
                if lang == "hindi" and not is_hindi_stream: continue
                if lang == "global" and is_hindi_stream: continue

                quality = s.get("name", "HD").replace("Torrentio\n", "").replace("MediaFusion\n", "").strip()
                size_match = re.search(r'💾\s*([\d\.]+\s*(?:GB|MB))', raw_title)
                size = size_match.group(1) if size_match else "HD"
                first_line = raw_title.split("\n")[0]
                magnet = f"magnet:?xt=urn:btih:{info_hash}&dn={quote(first_line)}{tracker_params}"
                results.append({"title": first_line[:50], "quality": quality, "size": size, "link": magnet, "is_hindi": is_hindi_stream})
        except Exception: pass

    if lang in ["hindi", "all"] and len(results) < 3 and not is_series:
        try:
            res = cffi_requests.get(f"https://apibay.org/q.php?q={quote(title_fallback + ' hindi')}", timeout=6).json()
            if isinstance(res, list) and res[0].get("name") != "No results returned":
                for t in res[:4]:
                    info_hash = t.get("info_hash")
                    size_bytes = int(t.get("size", 0))
                    size_str = f"{size_bytes / (1024*1024):.1f} MB" if size_bytes < 1024*1024*1024 else f"{size_bytes / (1024*1024*1024):.2f} GB"
                    magnet = f"magnet:?xt=urn:btih:{info_hash}&dn={quote(t.get('name'))}{tracker_params}"
                    results.append({"title": t.get("name")[:50], "quality": "HD Hindi", "size": size_str, "link": magnet, "is_hindi": True})
        except Exception: pass

    return results

@app.post("/api/save-cookie")
async def save_cookie(request: Request):
    data = await request.json()
    c = data.get("cookies_txt", "")
    if c.strip():
        with open(COOKIE_FILE, "w", encoding="utf-8") as f:
            f.write(c.strip())
        add_log("🍪 Cookies updated & saved on server.")
    else:
        if os.path.exists(COOKIE_FILE): os.remove(COOKIE_FILE)
        add_log("🍪 Cookies removed from server.")
    return {"status": "ok"}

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

def get_final_downloaded_file(output_dir):
    files = glob.glob(os.path.join(output_dir, "*"))
    valid = [f for f in files if not f.endswith(('.aria2', '.part', '.ytdl')) and os.path.isfile(f)]
    if not valid: return None
    return max(valid, key=os.path.getsize)

def is_direct_download_url(url):
    clean_path = urlparse(url).path.lower()
    direct_extensions = [
        '.zip', '.rar', '.7z', '.tar', '.gz', '.bz2', '.xz',
        '.apk', '.exe', '.msi', '.dmg', '.pkg', '.deb', '.rpm',
        '.iso', '.bin', '.img', '.pdf', '.epub', '.docx', '.xlsx', '.pptx', '.txt'
    ]
    return any(clean_path.endswith(ext) for ext in direct_extensions)

def is_known_streaming_site(url):
    streaming_domains = [
        "youtube.com", "youtu.be", "facebook.com", "fb.watch", "instagram.com",
        "twitter.com", "x.com", "tiktok.com", "vimeo.com", "dailymotion.com",
        "reddit.com", "twitch.tv", "xhamster", "xnxx", "pornhub", "spankbang", "redtube"
    ]
    if ".m3u8" in url.lower() or "hls" in url.lower(): return True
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
    cobalt_instances = ["https://cobalt-api.kwiatekm.tokyo", "https://dl.khann.me/api", "https://api.cobalt.tools"]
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

async def download_file_universal(url, output_dir="downloads", cookies_txt=None):
    global CANCEL_REQUESTED, CURRENT_SUBPROCESS
    os.makedirs(output_dir, exist_ok=True)
    loop = asyncio.get_running_loop()

    # ১. টরেন্ট / ম্যাগনেট লিঙ্ক হ্যান্ডলার (টার্বো অ্যাক্সিলারেটর ও টাইমআউট ফিক্স)
    if url.startswith("magnet:?") or url.endswith(".torrent"):
        add_log("🧲 BitTorrent Magnet Stream Detected. Connecting to global peers...")
        # ট্র্যাকার দিয়ে সমৃদ্ধ করা
        if url.startswith("magnet:?") and "&tr=" not in url:
            tracker_params = "".join([f"&tr={quote(tr)}" for tr in FAST_TRACKERS])
            url = url + tracker_params

        cmd = [
            "aria2c", "--dir", output_dir,
            "--seed-time=0",
            "--bt-stop-timeout=60",             # ৬০ সেকেন্ডের বেশি ডেড টরেন্টে আটকে থাকবে না
            "--max-connection-per-server=16",
            "--summary-interval=1",
            "--enable-dht=true",
            "--dht-listen-port=6881",
            "--bt-enable-lpd=true",
            "--bt-max-peers=80",
            url
        ]
        process = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
        )
        CURRENT_SUBPROCESS = process
        last_pct = 0
        got_progress = False

        while True:
            if CANCEL_REQUESTED:
                process.kill()
                return None
            line_bytes = await process.stdout.readline()
            if not line_bytes: break
            line_str = line_bytes.decode('utf-8', errors='ignore')

            # Aria2c প্রগ্রেস ও স্পিড পার্স করা
            if "%" in line_str:
                m = re.search(r'\((\d+)%\)', line_str)
                spd = re.search(r'DL:([^\s]+)', line_str)
                if m:
                    got_progress = True
                    pct = float(m.group(1))
                    speed_str = spd.group(1) if spd else "Connecting"
                    if pct - last_pct >= 1.0 or pct >= 100.0:
                        last_pct = pct
                        STATE["percent"] = pct
                        STATE["task_label"] = f"Torrent: {pct:.1f}% | Speed: {speed_str}"
                        await broadcast({"type": "progress", "percent": pct, "label": STATE["task_label"]})

        await process.wait()
        CURRENT_SUBPROCESS = None
        f = get_final_downloaded_file(output_dir)
        if f: return f
        if not got_progress:
            add_log("⚠️ Low seeders on this magnet! Timed out connecting to peers.", True)
        return None

    # ২. M3U8 লাইভ ও স্ট্রিমিং প্লেলিস্ট
    if ".m3u8" in url.lower():
        add_log("📺 M3U8 Stream Detected! Muxing fragments into MP4...")
        out_target = os.path.join(output_dir, "HLS_Stream.mp4")
        try:
            cmd = ["yt-dlp", "--concurrent-fragments", "16", "--merge-output-format", "mp4", "-o", os.path.join(output_dir, "%(title).80s.%(ext)s"), url]
            process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            CURRENT_SUBPROCESS = process
            await process.wait()
            CURRENT_SUBPROCESS = None
            res = get_final_downloaded_file(output_dir)
            if res: return res
        except Exception: pass

        cmd_ffmpeg = ["ffmpeg", "-y", "-protocol_whitelist", "file,http,https,tcp,tls,crypto", "-i", url, "-c", "copy", "-bsf:a", "aac_adtstoasc", out_target]
        p_ff = await asyncio.create_subprocess_exec(*cmd_ffmpeg, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        CURRENT_SUBPROCESS = p_ff
        await p_ff.wait()
        CURRENT_SUBPROCESS = None
        if os.path.exists(out_target): return out_target

    # ৩. ক্লাউড প্রোভাইডার (Mega, GDrive, Terabox)
    if "mega.nz" in url or "mega.co.nz" in url:
        add_log("☁️ Mega.nz detected...")
        try:
            from mega import Mega
            return await asyncio.to_thread(Mega().login().download_url, url, dest_path=output_dir)
        except Exception as e: add_log(f"❌ Mega error: {e}", True)

    if "drive.google.com" in url:
        add_log("☁️ Google Drive detected...")
        try:
            import gdown
            res = await asyncio.to_thread(gdown.download, url, output_dir=output_dir, quiet=False, fuzzy=True)
            if res and os.path.exists(res): return res
        except Exception as e: add_log(f"❌ GDrive error: {e}", True)

    if any(k in url for k in ["terabox", "1024tera", "freeterabox", "teraboxapp"]):
        add_log("☁️ Terabox processing...")
        try:
            terabox_api = f"https://terabox-dl.qt-me.workers.dev/api?url={url}"
            res = cffi_requests.get(terabox_api, timeout=20).json()
            if "downloadLink" in res: url = res["downloadLink"]
            elif "url" in res: url = res["url"]
        except Exception: pass

    # ৪. ডিরেক্ট ফাইল লিঙ্ক (ZIP, RAR, APK, ISO, EXE, PDF, ইত্যাদি)
    if is_direct_download_url(url):
        add_log("📦 Direct Universal File detected (.zip, .apk, .iso). Downloading with Aria2c...")
        cmd = ["aria2c", "-x", "16", "-s", "16", "--content-disposition=true", "-d", output_dir, url]
        process = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        CURRENT_SUBPROCESS = process
        await process.wait()
        CURRENT_SUBPROCESS = None
        f = get_final_downloaded_file(output_dir)
        if f: return f

    # ৫. কুকিজ পাথ চেক
    cookie_file_path = None
    if cookies_txt and len(cookies_txt.strip()) > 10:
        cookie_file_path = "runtime_cookies.txt"
        with open(cookie_file_path, "w", encoding="utf-8") as f:
            f.write(cookies_txt.strip())
    elif os.path.exists(COOKIE_FILE) and os.path.getsize(COOKIE_FILE) > 10:
        cookie_file_path = COOKIE_FILE

    # ৬. স্ট্রিমিং ও ভিডিও সাইট (Anti-Bot Bypass)
    if is_known_streaming_site(url) or not is_direct_download_url(url):
        add_log("📺 Streaming Engine checking URL with Anti-Bot Spoofing...")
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
                    'youtube': {'player_client': ['tv_embedded', 'web_embedded', 'ios', 'android', 'mweb']}
                },
                'http_headers': {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36'
                }
            }
            if cookie_file_path and os.path.exists(cookie_file_path):
                add_log("🍪 Active Cookies applied to downloader.")
                ydl_opts['cookiefile'] = cookie_file_path

            def run_ytdlp():
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    fname = ydl.prepare_filename(info)
                    if os.path.exists(fname): return fname
                    return get_final_downloaded_file(output_dir)

            res = await asyncio.to_thread(run_ytdlp)
            if res and os.path.exists(res): return res
        except Exception as e:
            add_log(f"ℹ️ Engine note: {e}")

    # ৭. YouTube Fallback Engine
    if "youtube.com" in url or "youtu.be" in url:
        cobalt_res = await try_cobalt_fallback(url, output_dir)
        if cobalt_res: return cobalt_res

    # ৮. ইউনিভার্সাল ফলব্যাক (Aria2c)
    add_log("🌐 Executing Universal Aria2c Engine (Preserving filename)...")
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
        add_log("📦 Universal File > 2GB (ZIP/APK/ISO). Splitting with 7z Multi-Part...")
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
            add_log(f"🔄 Processing [{idx}/{len(urls)}]: {url[:60]}...")
            add_log(f"==========================================")

            download_dir = f"temp_task_{idx}"
            os.makedirs(download_dir, exist_ok=True)

            try:
                raw_file = await download_file_universal(url, output_dir=download_dir, cookies_txt=data.get('cookies_txt'))
                if CANCEL_REQUESTED: break

                if not raw_file or not os.path.exists(raw_file):
                    add_log("❌ Failed to download file from URL or dead seeders! Skipping...", True)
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
