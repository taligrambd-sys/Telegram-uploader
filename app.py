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
import secrets
from pathlib import Path
from urllib.parse import unquote, urlparse, parse_qs
# --- Python version guard (runs before anything else is imported) ---
# yt-dlp 2026.10.26+ requires Python >= 3.11. The workflow starts this app
# with Python 3.10, so pip can only install the 2026-10-21 nightly there --
# a build that predates yt-dlp's 2026-11-23 fix for YouTube returning NO
# formats at all ("Requested format is not available" on every client,
# cookies or not). The workflow file itself cannot be edited by the
# GitHub App, so instead the app re-runs itself under a newer Python
# already present on the ubuntu-latest runner (3.11/3.12/3.13 in the
# hosted tool cache or /usr/bin). If no newer Python is found, or the
# switch fails, it simply continues on the old one -- no regression.
if sys.version_info < (3, 11) and not os.environ.get("TELEGRAM_UPLOADER_PY_REEXEC"):
    def _find_newer_python():
        cands = []
        for _name in ("python3.12", "python3.13", "python3.11"):
            _p = shutil.which(_name)
            if _p and _p not in cands:
                cands.append(_p)
        # NOTE: tool-cache dirs are named like "3.12.7", so the pattern
        # must allow the patch part -- "3.1[123]" alone never matched.
        for _p in sorted(glob.glob("/opt/hostedtoolcache/Python/3.*/x64/bin/python*"), reverse=True):
            if _p not in cands and os.path.isfile(_p) and os.access(_p, os.X_OK):
                cands.append(_p)
        for _p in sorted(glob.glob("/opt/acttoolcache/Python/3.*/x64/bin/python*"), reverse=True):
            if _p not in cands and os.path.isfile(_p) and os.access(_p, os.X_OK):
                cands.append(_p)
        for _p in ("/usr/bin/python3.12", "/usr/bin/python3.13", "/usr/bin/python3.11"):
            if os.path.exists(_p) and _p not in cands:
                cands.append(_p)
        return cands
    _DEPS = ["fastapi", "uvicorn", "websockets", "pyrogram", "tgcrypto",
             "requests", "urllib3", "gdown", "mega.py", "yt-dlp[default]", "curl-cffi"]
    for _py in _find_newer_python():
        try:
            _v = subprocess.run([_py, "-c", "import sys; print(sys.version_info[0], sys.version_info[1])"],
                                capture_output=True, text=True, timeout=15)
            try:
                _maj, _min = (int(x) for x in _v.stdout.strip().split())
            except Exception:
                continue
            if _v.returncode != 0 or (_maj, _min) < (3, 11):
                continue
            _has_deps = subprocess.run(
                [_py, "-c", "import fastapi, uvicorn, websockets, pyrogram, yt_dlp, curl_cffi"],
                capture_output=True, timeout=30).returncode == 0
            if not _has_deps:
                print(f"[startup] Python {sys.version_info[:2]} is too old for current yt-dlp; "
                      f"installing dependencies for {_py} ...", flush=True)
                _pip = subprocess.run([_py, "-m", "pip", "install", "-q"] + _DEPS,
                                      capture_output=True, text=True, timeout=600)
                if _pip.returncode != 0:
                    _ep = subprocess.run([_py, "-m", "ensurepip", "--default-pip"],
                                         capture_output=True, timeout=120)
                    _pip = subprocess.run([_py, "-m", "pip", "install", "-q"] + _DEPS,
                                          capture_output=True, text=True, timeout=600)
                    if _pip.returncode != 0:
                        print(f"[startup] Could not install deps for {_py}; staying on "
                              f"Python {sys.version_info[:2]}.", flush=True)
                        continue
            print(f"[startup] Re-running under {_py} so yt-dlp can update past 2026.11.23.",
                  flush=True)
            _env = dict(os.environ)
            _env["TELEGRAM_UPLOADER_PY_REEXEC"] = "1"
            os.execve(_py, [_py, os.path.abspath(__file__)] + sys.argv[1:], _env)
        except Exception as _e:
            print(f"[startup] Newer-Python switch failed ({_e}); staying on "
                  f"Python {sys.version_info[:2]}.", flush=True)
            continue
    print("[startup] WARNING: no Python >= 3.11 found; yt-dlp will stay too old "
          "for current YouTube and formats may come back empty.", flush=True)

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.responses import HTMLResponse
import uvicorn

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

# --- Dashboard sessions (2026-12-09) ---
# Login used to be frontend-only: /api/start, /api/cancel, /api/kill and the
# live-log websocket accepted anyone who reached the ngrok link. Now a login
# issues a random token and every state-changing call must present it.
# Tokens live only in memory -- they die with the run, like users.db.
SESSIONS = {}

def _new_session(username):
    token = secrets.token_hex(32)
    SESSIONS[token] = username
    return token

def _user_count():
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT COUNT(*) FROM users")
    n = c.fetchone()[0]
    conn.close()
    return n

def require_auth(request: Request):
    token = request.headers.get("X-Auth-Token", "")
    if not token or token not in SESSIONS:
        raise HTTPException(status_code=401, detail="Login required")
    return SESSIONS[token]

# Optional stronger mode: if the workflow passes DASHBOARD_PASSWORD
# (repo Secret), it is the only dashboard password and registration is
# closed entirely. Without it, the first registered account owns the run
# and registration closes after that.
OWNER_PASSWORD = os.environ.get("DASHBOARD_PASSWORD", "").strip()

STATE = {
    "is_running": False,
    "current_url_index": 0,
    "total_urls": 0,
    "task_label": "Overall: Idle",
    "percent": 0.0,
    "stages": {
        "download": {"percent": 0.0, "label": "Download/Convert: Idle"},
        "upload": {"percent": 0.0, "label": "Upload: Idle"}
    },
    "logs": []
}
active_sockets = set()
CANCEL_REQUESTED = False
CURRENT_SUBPROCESS = None
LAST_DOWNLOAD_ERROR = ""
USER_COOKIES_FILE = ""
USER_PROXY = ""

def _note_download_error(err, overwrite=False):
    global LAST_DOWNLOAD_ERROR
    try:
        s = str(err).strip()
    except Exception:
        s = ""
    if s and (overwrite or not LAST_DOWNLOAD_ERROR):
        LAST_DOWNLOAD_ERROR = s

def _cookie_header_for(url):
    """Build a Cookie header from the session cookies.txt for this host."""
    if not USER_COOKIES_FILE or not os.path.exists(USER_COOKIES_FILE):
        return ""
    host = urlparse(url).netloc.lower().split(":")[0]
    pairs = []
    try:
        for line in Path(USER_COOKIES_FILE).read_text(encoding="utf-8", errors="ignore").splitlines():
            if line.startswith("#HttpOnly_"):
                line = line[len("#HttpOnly_"):]
            elif not line or line.startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) < 7:
                continue
            domain = parts[0].lower().lstrip(".")
            if host == domain or host.endswith("." + domain):
                pairs.append(f"{parts[5]}={parts[6]}")
    except Exception:
        return ""
    return "; ".join(pairs)

async def broadcast(data):
    for ws in list(active_sockets):
        try:
            await ws.send_json(data)
        except Exception:
            active_sockets.discard(ws)


async def set_progress(stage, percent, label):
    # Stage bars only. The top bar is a true overall progress and is driven
    # exclusively by set_overall_progress(); mirroring the latest stage
    # there made the top bar a duplicate of the download/upload bar.
    STATE["stages"][stage] = {"percent": percent, "label": label}
    await broadcast({"type": "progress", "stage": stage, "percent": percent, "label": label})

async def set_overall_progress(percent, label):
    STATE["percent"] = percent
    STATE["task_label"] = label
    await broadcast({"type": "progress", "stage": "overall", "percent": percent, "label": label})

def update_stage_threadsafe(stage, percent, label, loop):
    STATE["stages"][stage] = {"percent": percent, "label": label}
    try:
        asyncio.run_coroutine_threadsafe(
            broadcast({"type": "progress", "stage": stage, "percent": percent, "label": label}), loop)
    except Exception:
        pass

def add_log(msg, is_error=False):
    log_item = {"msg": msg, "is_error": is_error}
    STATE["logs"].append(log_item)
    if len(STATE["logs"]) > 250:
        STATE["logs"].pop(0)
    # NOTE (2026-12-09): deliberately NO print() here. Logs stay in memory
    # and go to the dashboard over websocket only — printing them would
    # write every download URL / file name into the GitHub Actions run log.
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(broadcast({"type": "log", **log_item}))
    except RuntimeError:
        pass

# ----------------- UI (Clean English Dashboard) -----------------
HTML_UI = """
<!DOCTYPE html>
<html lang="en" data-theme="dark">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0, viewport-fit=cover">
    <meta name="theme-color" content="#111418">
    <title>Universal Cloud Uploader Pro</title>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=Noto+Sans+Bengali:wght@400;500;600;700&family=Noto+Sans+Devanagari:wght@400;500;600;700&display=swap" rel="stylesheet">
    <style>
        /* Material 3 (Material You) tokens */
        [data-theme="dark"] {
            color-scheme: dark;
            --md-primary: #A8C7FA; --md-on-primary: #003258;
            --md-primary-container: #0842A0; --md-on-primary-container: #D3E3FD;
            --md-secondary: #BDC7DC; --md-secondary-container: #2E3B4D; --md-on-secondary-container: #D3E3FD;
            --md-tertiary: #D0BCFF; --md-on-tertiary: #371E73; --md-tertiary-container: #4F378B; --md-on-tertiary-container: #EADDFF;
            --md-error: #FFB4AB; --md-on-error: #690005; --md-error-container: #93000A; --md-on-error-container: #FFDAD6;
            --md-surface-dim: #0B0E13; --md-surface: #111418;
            --md-surface-container-lowest: #0B0E13; --md-surface-container-low: #191C20;
            --md-surface-container: #1D2024; --md-surface-container-high: #282B30; --md-surface-container-highest: #33363B;
            --md-on-surface: #E2E2E6; --md-on-surface-variant: #C4C6D0;
            --md-outline: #8E9099; --md-outline-variant: #44474E;
            --md-console-bg: #070B10; --md-console-text: #4ADE80; --md-console-error: #FB7185;
        }
        [data-theme="light"] {
            color-scheme: light;
            --md-primary: #0B57D0; --md-on-primary: #FFFFFF;
            --md-primary-container: #D3E3FD; --md-on-primary-container: #001D35;
            --md-secondary: #625B71; --md-secondary-container: #E8DEF8; --md-on-secondary-container: #1D192B;
            --md-tertiary: #7D5260; --md-on-tertiary: #FFFFFF; --md-tertiary-container: #FFD8E4; --md-on-tertiary-container: #31111D;
            --md-error: #B3261E; --md-on-error: #FFFFFF; --md-error-container: #F9DEDC; --md-on-error-container: #410E0B;
            --md-surface-dim: #D8DBE2; --md-surface: #F8F9FF;
            --md-surface-container-lowest: #FFFFFF; --md-surface-container-low: #F2F3F9;
            --md-surface-container: #ECEEF4; --md-surface-container-high: #E6E8EE; --md-surface-container-highest: #E0E2E9;
            --md-on-surface: #1A1C1E; --md-on-surface-variant: #44474E;
            --md-outline: #74777F; --md-outline-variant: #C4C6D0;
            --md-console-bg: #0A0F14; --md-console-text: #4ADE80; --md-console-error: #FB7185;
        }
        * { box-sizing: border-box; margin: 0; padding: 0; -webkit-tap-highlight-color: transparent; }
        body {
            background: var(--md-surface-dim); color: var(--md-on-surface);
            font-family: 'Inter', 'Noto Sans Bengali', 'Noto Sans Devanagari', system-ui, -apple-system, 'Segoe UI', sans-serif;
            min-height: 100vh;
        }
        .app { width: 100%; max-width: 480px; margin: 0 auto; padding: 0 16px 40px; }

        /* Top app bar */
        .appbar { position: sticky; top: 0; z-index: 20; display: flex; align-items: center; gap: 8px; padding: 12px 0; background: var(--md-surface-dim); }
        .brand { display: flex; align-items: center; gap: 10px; flex: 1; min-width: 0; }
        .logo { width: 40px; height: 40px; border-radius: 12px; background: var(--md-primary-container); color: var(--md-on-primary-container); display: flex; align-items: center; justify-content: center; flex: none; }
        .logo svg { width: 24px; height: 24px; }
        .app-title { font-size: 19px; font-weight: 700; letter-spacing: -.01em; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
        .icon-btn { width: 40px; height: 40px; border-radius: 50%; border: none; background: transparent; color: var(--md-on-surface-variant); display: inline-flex; align-items: center; justify-content: center; cursor: pointer; flex: none; }
        .icon-btn:hover { background: var(--md-surface-container-high); }
        .icon-btn svg { width: 22px; height: 22px; }
        .lang-chip { height: 40px; border-radius: 20px; border: 1px solid var(--md-outline-variant); background: var(--md-secondary-container); color: var(--md-on-secondary-container); font: 600 13px/1 inherit; padding: 0 8px; cursor: pointer; max-width: 108px; outline: none; }

        /* Cards */
        .card { background: var(--md-surface-container); border: 1px solid var(--md-outline-variant); border-radius: 20px; padding: 20px; margin-bottom: 16px; box-shadow: 0 1px 2px rgba(0,0,0,.18); }
        .card-head { display: flex; align-items: center; gap: 12px; margin-bottom: 16px; }
        .card-head .ic { width: 36px; height: 36px; border-radius: 10px; background: var(--md-primary-container); color: var(--md-on-primary-container); display: flex; align-items: center; justify-content: center; flex: none; }
        .card-head .ic svg { width: 20px; height: 20px; }
        .card-head h3 { font-size: 16px; font-weight: 600; }
        .card-head p { font-size: 12.5px; color: var(--md-on-surface-variant); margin-top: 2px; }

        /* Fields */
        .field { margin-bottom: 14px; }
        .field:last-child { margin-bottom: 0; }
        label.f-label { display: block; font-size: 12px; font-weight: 600; color: var(--md-on-surface-variant); margin-bottom: 6px; }
        .input, select.input, textarea.input { width: 100%; padding: 13px 14px; font-size: 15px; color: var(--md-on-surface); background: var(--md-surface-container-highest); border: 1px solid var(--md-outline-variant); border-radius: 12px; outline: none; font-family: inherit; }
        .input:focus { border-color: var(--md-primary); box-shadow: 0 0 0 1px var(--md-primary); }
        .input::placeholder { color: var(--md-outline); }
        select.input { appearance: none; -webkit-appearance: none; background-image: url('data:image/svg+xml;utf8,<svg xmlns="http://www.w3.org/2000/svg" width="20" height="20" viewBox="0 0 24 24" fill="%238E9099"><path d="M7 10l5 5 5-5z"/></svg>'); background-repeat: no-repeat; background-position: right 12px center; padding-right: 38px; cursor: pointer; }
        textarea.input { resize: vertical; line-height: 1.5; }
        .hint { font-size: 12.5px; color: var(--md-on-surface-variant); margin-top: 6px; line-height: 1.45; }

        /* Segmented mode control */
        .seg { display: flex; border: 1px solid var(--md-outline); border-radius: 20px; overflow: hidden; }
        .seg-btn { flex: 1; min-width: 0; padding: 10px 2px; background: transparent; border: none; border-right: 1px solid var(--md-outline); color: var(--md-on-surface); font: 600 12px/1.25 inherit; cursor: pointer; display: flex; flex-direction: column; align-items: center; gap: 5px; }
        .seg-btn:last-child { border-right: none; }
        .seg-btn svg { width: 20px; height: 20px; }
        .seg-btn.selected { background: var(--md-secondary-container); color: var(--md-on-secondary-container); }
        details.adv summary { cursor: pointer; font-weight: 600; font-size: 15px; padding: 4px 0; list-style: none; }
        details.adv summary::-webkit-details-marker { display: none; }
        details.adv summary::before { content: "\25B8  "; color: var(--md-primary); }
        details.adv[open] summary::before { content: "\25BE  "; }
        .mode-desc { font-size: 12.5px; color: var(--md-on-surface-variant); margin-top: 10px; text-align: center; }

        /* Switch */
        .switch-row { display: flex; align-items: center; gap: 14px; cursor: pointer; }
        .switch { position: relative; width: 52px; height: 32px; flex: none; }
        .switch input { position: absolute; inset: 0; opacity: 0; width: 100%; height: 100%; margin: 0; cursor: pointer; z-index: 2; }
        .switch .track { position: absolute; inset: 0; background: var(--md-surface-container-highest); border: 2px solid var(--md-outline); border-radius: 16px; transition: background .2s, border-color .2s; }
        .switch .thumb { position: absolute; top: 50%; left: 5px; width: 18px; height: 18px; margin-top: -9px; border-radius: 50%; background: var(--md-outline); transition: transform .2s, background .2s; display: flex; align-items: center; justify-content: center; }
        .switch .thumb svg { width: 13px; height: 13px; color: var(--md-primary); opacity: 0; transition: opacity .15s; }
        .switch input:checked ~ .track { background: var(--md-primary); border-color: var(--md-primary); }
        .switch input:checked ~ .thumb { transform: translateX(20px); background: var(--md-on-primary); }
        .switch input:checked ~ .thumb svg { opacity: 1; }
        .switch-label { font-size: 14px; font-weight: 500; flex: 1; }

        /* Buttons */
        .btn { display: inline-flex; align-items: center; justify-content: center; gap: 8px; width: 100%; min-height: 52px; padding: 12px 20px; border: none; border-radius: 26px; font: 600 15px/1.25 inherit; cursor: pointer; }
        .btn svg { width: 20px; height: 20px; flex: none; }
        .btn-filled { background: var(--md-primary); color: var(--md-on-primary); box-shadow: 0 2px 8px rgba(0,0,0,.25); }
        .btn-filled:hover { filter: brightness(1.08); }
        .btn-filled:disabled { background: var(--md-surface-container-high); color: var(--md-outline); box-shadow: none; cursor: not-allowed; }
        .btn-tonal { background: var(--md-secondary-container); color: var(--md-on-secondary-container); }
        .btn-tonal:disabled { opacity: .45; cursor: not-allowed; }
        .btn-text { background: transparent; color: var(--md-primary); min-height: 44px; width: auto; padding: 10px 18px; }
        .btn-text.danger { color: var(--md-error); }
        .actions { display: flex; gap: 12px; margin: 4px 0 16px; }
        .actions .btn-filled { flex: 1.6; }
        .actions .btn-tonal { flex: 1; }

        /* Progress */
        .progress-row { margin-bottom: 14px; }
        .progress-head { display: flex; justify-content: space-between; gap: 10px; font-size: 13px; font-weight: 500; margin-bottom: 6px; }
        .progress-head .lbl { overflow-wrap: anywhere; }
        .progress-head .pct { color: var(--md-on-surface-variant); font-variant-numeric: tabular-nums; white-space: nowrap; }
        .meter { height: 8px; border-radius: 4px; background: var(--md-surface-container-highest); overflow: hidden; }
        .meter > div { height: 100%; width: 0%; border-radius: 4px; background: var(--md-primary); transition: width .25s ease; }
        .meter.up > div { background: var(--md-tertiary); }

        /* Logs */
        .log-head { display: flex; justify-content: space-between; align-items: center; margin: 4px 0 8px; }
        .log-head span { font-size: 12px; font-weight: 700; letter-spacing: .06em; text-transform: uppercase; color: var(--md-on-surface-variant); }
        .mini-btn { width: auto; min-height: 0; padding: 6px 12px; border-radius: 14px; border: 1px solid var(--md-outline-variant); background: transparent; color: var(--md-on-surface-variant); font: 600 12px/1 inherit; cursor: pointer; }
        .log-box { height: 210px; background: var(--md-console-bg); border-radius: 12px; border: 1px solid rgba(255,255,255,.06); padding: 12px; overflow-y: auto; font-family: ui-monospace, 'SF Mono', Menlo, Consolas, monospace; font-size: 12px; line-height: 1.55; color: var(--md-console-text); }
        .log-box::-webkit-scrollbar { width: 8px; }
        .log-box::-webkit-scrollbar-thumb { background: #2a2f36; border-radius: 4px; }
        .log-box .error { color: var(--md-console-error) !important; }

        /* Misc */
        .urls-wrap { position: relative; }
        .urls-wrap textarea { padding-right: 42px; }
        .urls-wrap .icon-btn.small { position: absolute; top: 8px; right: 8px; width: 28px; height: 28px; background: var(--md-surface-container-high); }
        .urls-wrap .icon-btn.small svg { width: 16px; height: 16px; }
        .file-row { display: flex; align-items: center; gap: 8px; margin-top: 8px; }
        .file-row .file-hint { font-size: 13px; color: var(--md-on-surface-variant); }
        input[type="file"].file-input { flex: 1; min-width: 0; font-size: 12.5px; color: var(--md-on-surface-variant); background: var(--md-surface-container-highest); border: 1px dashed var(--md-outline-variant); border-radius: 12px; padding: 9px 10px; cursor: pointer; }
        .file-name { font-size: 12px; color: var(--md-on-surface-variant); }
        .danger-zone { text-align: center; margin-top: 4px; }
        .brand-foot { text-align: center; margin-top: 6px; padding-bottom: 8px; }
        .brand-line { font-size: 13px; color: var(--md-on-surface-variant); margin-bottom: 10px; }
        .brand-line strong { color: var(--md-on-surface); }
        .community-row { display: flex; gap: 8px; justify-content: center; flex-wrap: wrap; }
        .chip-link { display: inline-flex; align-items: center; gap: 6px; padding: 8px 14px; border-radius: 20px; border: 1px solid var(--md-outline-variant); background: var(--md-surface-container); color: var(--md-on-surface); text-decoration: none; font-size: 13px; font-weight: 600; }
        .chip-link svg { width: 16px; height: 16px; flex: none; }
        .chip-link:hover { background: var(--md-surface-container-high); }
        .chip-link.primary { background: var(--md-primary-container); color: var(--md-on-primary-container); border-color: transparent; }
        .chip-link.primary:hover { filter: brightness(1.08); }
        .hidden { display: none !important; }
        .auth-card { margin-top: 24px; }
        .auth-logo { width: 64px; height: 64px; border-radius: 20px; background: var(--md-primary-container); color: var(--md-on-primary-container); display: flex; align-items: center; justify-content: center; margin: 8px auto 16px; }
        .auth-logo svg { width: 34px; height: 34px; }
        .auth-title { text-align: center; font-size: 22px; font-weight: 700; margin-bottom: 20px; }
        .auth-toggle { text-align: center; font-size: 13.5px; margin-top: 16px; color: var(--md-primary); cursor: pointer; font-weight: 500; }
        .auth-toggle:hover { text-decoration: underline; }
    </style>
</head>
<body>
    <div class="app">
        <header class="appbar">
            <div class="brand">
                <span class="logo"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M19.35 10.04C18.67 6.59 15.64 4 12 4 9.11 4 6.6 5.64 5.35 8.04 2.34 8.36 0 10.91 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96zM14 13v4h-4v-4H7l5-5 5 5h-3z"/></svg></span>
                <span class="app-title" data-i18n="app.title">Universal Cloud Uploader</span>
            </div>
            <select id="lang_select" class="lang-chip" aria-label="Language" onchange="setLang(this.value)">
                <option value="en">English</option>
                <option value="bn">বাংলা</option>
                <option value="hi">हिन्दी</option>
            </select>
            <button id="theme_btn" class="icon-btn" onclick="toggleTheme()" aria-label="Theme">
                <span id="icon_moon"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 3c-4.97 0-9 4.03-9 9s4.03 9 9 9 9-4.03 9-9c0-.46-.04-.92-.1-1.36-.98 1.37-2.58 2.26-4.4 2.26-3.03 0-5.5-2.47-5.5-5.5 0-1.82.89-3.42 2.26-4.4-.44-.06-.9-.1-1.36-.1z"/></svg></span>
                <span id="icon_sun" class="hidden"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 7c-2.76 0-5 2.24-5 5s2.24 5 5 5 5-2.24 5-5-2.24-5-5-5zM2 13h2c.55 0 1-.45 1-1s-.45-1-1-1H2c-.55 0-1 .45-1 1s.45 1 1 1zm18 0h2c.55 0 1-.45 1-1s-.45-1-1-1h-2c-.55 0-1 .45-1 1s.45 1 1 1zM11 2v2c0 .55.45 1 1 1s1-.45 1-1V2c0-.55-.45-1-1-1s-1 .45-1 1zm0 18v2c0 .55.45 1 1 1s1-.45 1-1v-2c0-.55-.45-1-1-1s-1 .45-1 1zM5.99 4.58c-.39-.39-1.03-.39-1.41 0-.39.39-.39 1.03 0 1.41l1.06 1.06c.39.39 1.03.39 1.41 0s.39-1.03 0-1.41L5.99 4.58zm12.37 12.37c-.39-.39-1.03-.39-1.41 0-.39.39-.39 1.03 0 1.41l1.06 1.06c.39.39 1.03.39 1.41 0 .39-.39.39-1.03 0-1.41l-1.06-1.06zm1.06-10.96c.39-.39.39-1.03 0-1.41-.39-.39-1.03-.39-1.41 0l-1.06 1.06c-.39.39-.39 1.03 0 1.41s1.03.39 1.41 0l1.06-1.06zM7.05 18.36c.39-.39.39-1.03 0-1.41-.39-.39-1.03-.39-1.41 0l-1.06 1.06c-.39.39-.39 1.03 0 1.41s1.03.39 1.41 0l1.06-1.06z"/></svg></span>
            </button>
            <button id="logout_btn" class="icon-btn hidden" onclick="logout()" aria-label="Logout"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M17 7l-1.41 1.41L18.17 11H8v2h10.17l-2.58 2.58L17 17l5-5zM4 5h8V3H4c-1.1 0-2 .9-2 2v14c0 1.1.9 2 2 2h8v-2H4V5z"/></svg></button>
        </header>

        <main>
        <!-- Auth Section -->
        <section id="auth_section" class="card auth-card">
            <div class="auth-logo"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M19.35 10.04C18.67 6.59 15.64 4 12 4 9.11 4 6.6 5.64 5.35 8.04 2.34 8.36 0 10.91 0 14c0 3.31 2.69 6 6 6h13c2.76 0 5-2.24 5-5 0-2.64-2.05-4.78-4.65-4.96zM14 13v4h-4v-4H7l5-5 5 5h-3z"/></svg></div>
            <h2 class="auth-title" id="auth_title" data-i18n="auth.title.login">Account Login</h2>
            <div class="field">
                <label class="f-label" data-i18n="auth.username">Username</label>
                <input type="text" class="input" id="auth_user" data-i18n-ph="auth.username.ph" placeholder="Enter username">
            </div>
            <div class="field">
                <label class="f-label" data-i18n="auth.password">Password</label>
                <input type="password" class="input" id="auth_pass" data-i18n-ph="auth.password.ph" placeholder="Enter password">
            </div>
            <button class="btn btn-filled" id="auth_btn" onclick="handleAuth()" data-i18n="auth.login">Login</button>
            <div class="auth-toggle" onclick="toggleAuthMode()" id="auth_toggle_text" data-i18n="auth.toRegister">Don&apos;t have an account? Register here</div>
        </section>

        <!-- Dashboard Section -->
        <section id="dashboard_section" class="hidden">
            <div class="card">
                <div class="card-head">
                    <span class="ic"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z"/></svg></span>
                    <div><h3 data-i18n="sec.telegram">Telegram Connection</h3><p data-i18n="sec.telegram.sub">Where your files will be sent</p></div>
                </div>
                <div class="field"><label class="f-label" data-i18n="f.api_id">Telegram API ID</label><input type="text" class="input" id="api_id" placeholder="e.g. 1234567"></div>
                <div class="field"><label class="f-label" data-i18n="f.api_hash">Telegram API HASH</label><input type="text" class="input" id="api_hash" placeholder="e.g. a8659b627..."></div>
                <div class="field"><label class="f-label" data-i18n="f.bot_token">Bot Token</label><input type="text" class="input" id="bot_token" placeholder="e.g. 123456:ABC-DEF..."></div>
                <div class="field"><label class="f-label" data-i18n="f.chat_id">Target Channel / Group ID</label><input type="text" class="input" id="chat_id" placeholder="@mychannel or -100xxxxxxxxxx"></div>
            </div>

            <div class="card">
                <div class="card-head">
                    <span class="ic"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M3 17v2h6v-2H3zm0-4v2h10v-2H3zm0-4v2h14V9H3zm16 0v2h2v-2h-2zm0 4v2h2v-2h-2zm0 4v2h2v-2h-2z"/></svg></span>
                    <div><h3 data-i18n="sec.mode">Conversion Options</h3><p data-i18n="sec.mode.sub">Pick what to do with each file</p></div>
                </div>
                <div class="seg" role="group" aria-label="Upload mode">
                    <button type="button" class="seg-btn selected" data-mode="original" onclick="setMode('original')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M6 2c-1.1 0-1.99.9-1.99 2L4 20c0 1.1.9 2 2 2h12c1.1 0 2-.9 2-2V8l-6-6H6zm7 7V3.5L18.5 9H13z"/></svg><span data-i18n="mode.original">Original</span></button>
                    <button type="button" class="seg-btn" data-mode="video" onclick="setMode('video')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M17 10.5V7c0-.55-.45-1-1-1H4c-.55 0-1 .45-1 1v10c0 .55.45 1 1 1h12c.55 0 1-.45 1-1v-3.5l4 4v-11l-4 4z"/></svg><span data-i18n="mode.video">Video</span></button>
                    <button type="button" class="seg-btn" data-mode="audio" onclick="setMode('audio')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 3v10.55c-.59-.34-1.27-.55-2-.55-2.21 0-4 1.79-4 4s1.79 4 4 4 4-1.79 4-4V7h4V3h-6z"/></svg><span data-i18n="mode.audio">MP3 Audio</span></button>
                    <button type="button" class="seg-btn" data-mode="yt_audio" onclick="setMode('yt_audio')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm-2 14.5v-9l6 4.5-6 4.5z"/></svg><span data-i18n="mode.yt_audio">YouTube Audio</span></button>
                    <button type="button" class="seg-btn" data-mode="feature" onclick="setMode('feature')"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M17 1.01L7 1c-1.1 0-2 .9-2 2v18c0 1.1.9 2 2 2h10c1.1 0 2-.9 2-2V3c0-1.1-.9-1.99-2-1.99zM17 19H7V5h10v14z"/></svg><span data-i18n="mode.feature">Feature Phone</span></button>
                </div>
                <p class="mode-desc" id="mode_desc" data-i18n="mode.original.sub">No conversion — fastest</p>
                <select id="upload_mode" class="hidden" onchange="toggleFormatOptions()">
                    <option value="original" data-i18n="mode.original">Original</option>
                    <option value="video" data-i18n="mode.video">Video</option>
                    <option value="audio" data-i18n="mode.audio">MP3 Audio</option>
                    <option value="yt_audio" data-i18n="mode.yt_audio">YouTube Audio</option>
                    <option value="feature" data-i18n="mode.feature">Feature Phone</option>
                </select>
                <div class="field hidden" id="video_quality_group" style="margin-top:14px;">
                    <label class="f-label" data-i18n="f.video_quality">Target Video Resolution</label>
                    <select class="input" id="video_quality">
                        <option value="1080" data-i18n="vq.1080">1080p (Full HD)</option>
                        <option value="720" data-i18n="vq.720">720p (HD)</option>
                        <option value="480" data-i18n="vq.480">480p (SD)</option>
                        <option value="360" data-i18n="vq.360">360p (Low)</option>
                        <option value="260" data-i18n="vq.260">260p (Ultra Low)</option>
                        <option value="240" data-i18n="vq.240">240p (Feature Phone)</option>
                        <option value="144" data-i18n="vq.144">144p (Tiny)</option>
                    </select>
                </div>
                <div class="field hidden" id="audio_quality_group" style="margin-top:14px;">
                    <label class="f-label" data-i18n="f.audio_quality">Audio Bitrate</label>
                    <select class="input" id="audio_quality">
                        <option value="320k" data-i18n="aq.320k">320 kbps (Studio Quality)</option>
                        <option value="256k" data-i18n="aq.256k">256 kbps (High Quality)</option>
                        <option value="192k" data-i18n="aq.192k">192 kbps (Standard)</option>
                        <option value="128k" data-i18n="aq.128k">128 kbps (Good)</option>
                        <option value="96k" data-i18n="aq.96k">96 kbps (Compact)</option>
                        <option value="64k" data-i18n="aq.64k">64 kbps (Small — Voice)</option>
                        <option value="48k" data-i18n="aq.48k">48 kbps (Podcast / Voice)</option>
                        <option value="32k" data-i18n="aq.32k">32 kbps (Podcast — Data Saver)</option>
                        <option value="24k" data-i18n="aq.24k">24 kbps (Voice — Ultra Saver)</option>
                        <option value="16k" data-i18n="aq.16k">16 kbps (Voice Only — Max Compression)</option>
                    </select>
                </div>
                <div class="field hidden" id="feature_quality_group" style="margin-top:14px;">
                    <label class="f-label" data-i18n="f.feature_quality">Feature Phone Size</label>
                    <select class="input" id="feature_quality">
                        <option value="144" data-i18n="fq.144">176×144 (Most phones)</option>
                        <option value="144s" data-i18n="fq.144s">176×144 (Smallest size)</option>
                        <option value="240" data-i18n="fq.240">320×240 (Bigger screen)</option>
                    </select>
                </div>
            </div>

            <div class="card">
                <details class="adv">
                    <summary><span data-i18n="adv.title">Advanced Options</span></summary>
                    <p class="mode-desc" data-i18n="adv.sub">Custom values override the lists above. Leave blank to use the lists.</p>
                    <div class="field" style="margin-top:12px;">
                        <label class="f-label" data-i18n="adv.video_height">Custom Video Height (px)</label>
                        <input class="input" type="number" id="adv_video_height" min="144" max="1080" inputmode="numeric" data-i18n-ph="adv.video_height.ph" placeholder="e.g. 240">
                    </div>
                    <div class="field" style="margin-top:12px;">
                        <label class="f-label" data-i18n="adv.video_bitrate">Custom Video Bitrate (kbps)</label>
                        <input class="input" type="number" id="adv_video_bitrate" min="50" max="5000" inputmode="numeric" data-i18n-ph="adv.video_bitrate.ph" placeholder="e.g. 400">
                    </div>
                    <div class="field" style="margin-top:12px;">
                        <label class="f-label" data-i18n="adv.audio_bitrate">Custom Audio Bitrate (kbps)</label>
                        <input class="input" type="number" id="adv_audio_bitrate" min="8" max="320" inputmode="numeric" data-i18n-ph="adv.audio_bitrate.ph" placeholder="e.g. 128">
                    </div>
                </details>
            </div>

            <div class="card">
                <div class="card-head">
                    <span class="ic"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M3.9 12c0-1.71 1.39-3.1 3.1-3.1h4V7H7c-2.76 0-5 2.24-5 5s2.24 5 5 5h4v-1.9H7c-1.71 0-3.1-1.39-3.1-3.1zM8 13h8v-2H8v2zm9-6h-4v1.9h4c1.71 0 3.1 1.39 3.1 3.1s-1.39 3.1-3.1 3.1h-4V17h4c2.76 0 5-2.24 5-5s-2.24-5-5-5z"/></svg></span>
                    <div><h3 data-i18n="sec.links">Links &amp; Extras</h3><p data-i18n="sec.links.sub">Paste links, proxy and cookies</p></div>
                </div>
                <div class="field">
                    <label class="f-label" data-i18n="f.urls">Download URLs (one link per line)</label>
                    <div class="urls-wrap">
                        <textarea class="input" id="file_urls" rows="4" data-i18n-ph="f.urls.ph" placeholder="https://example.com/movie.mp4&#10;https://drive.google.com/file/d/...&#10;https://streamingsite.com/video.mkv"></textarea>
                        <button type="button" class="icon-btn small" title="Clear all links" onclick="clearUrls()"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M19 6.41L17.59 5 12 10.59 6.41 5 5 6.41 10.59 12 5 17.59 6.41 19 12 13.41 17.59 19 19 17.59 13.41 12z"/></svg></button>
                    </div>
                </div>
                <div class="field">
                    <label class="f-label" data-i18n="f.proxy">Proxy URL (optional)</label>
                    <input type="text" class="input" id="proxy_url" data-i18n-ph="f.proxy.ph" placeholder="http://user:pass@host:port (leave empty for none)">
                </div>
                <div class="field">
                    <label class="f-label" data-i18n="f.cookies">Cookies.txt content (optional)</label>
                    <textarea class="input" id="cookies_text" rows="3" data-i18n-ph="f.cookies.ph" placeholder="Paste Netscape-format cookies.txt content here. It is used only for this run and is never saved."></textarea>
                    <p class="hint" data-i18n="f.cookies.hint">For sites that need sign-in or age confirmation in a browser first</p>
                    <div class="file-row">
                        <span class="file-hint" data-i18n="f.cookies.file">...or upload the file instead:</span>
                        <input type="file" class="file-input" id="cookies_file" accept=".txt,text/plain" onchange="loadCookiesFile(this)">
                    </div>
                    <span class="file-name" id="cookies_file_name"></span>
                </div>
            </div>

            <div class="card">
                <label class="switch-row" for="auto_shutdown">
                    <span class="switch"><input type="checkbox" id="auto_shutdown"><span class="track"></span><span class="thumb"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M9 16.17L4.83 12l-1.42 1.41L9 19 21 7l-1.41-1.41z"/></svg></span></span>
                    <span class="switch-label" data-i18n="f.shutdown">Auto-shutdown workflow when all uploads are finished</span>
                </label>
            </div>

            <div class="actions">
                <button class="btn btn-filled" id="startBtn" onclick="startProcess()"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M9 16h6v-6h4l-7-7-7 7h4v6zm-4 2h14v2H5v-2z"/></svg><span data-i18n="btn.start">Start Processing &amp; Upload</span></button>
                <button class="btn btn-tonal" id="cancelBtn" onclick="cancelCurrentTask()" disabled><svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 2C6.48 2 2 6.48 2 12s4.48 10 10 10 10-4.48 10-10S17.52 2 12 2zm5 13.59L15.59 17 12 13.41 8.41 17 7 15.59 10.59 12 7 8.41 8.41 7 12 10.59 15.59 7 17 8.41 13.41 12 17 15.59z"/></svg><span data-i18n="btn.cancel">Cancel Task</span></button>
            </div>

            <div class="card">
                <div class="progress-row">
                    <div class="progress-head"><span class="lbl" id="task_label" data-i18n="status.overallIdle">Overall: Idle</span><span class="pct" id="percent_text">0%</span></div>
                    <div class="meter"><div id="progress_bar"></div></div>
                </div>
                <div class="progress-row">
                    <div class="progress-head"><span class="lbl" id="dl_label" data-i18n="status.downloadIdle">Download / Convert: Idle</span><span class="pct" id="dl_percent">0%</span></div>
                    <div class="meter"><div id="dl_bar"></div></div>
                </div>
                <div class="progress-row">
                    <div class="progress-head"><span class="lbl" id="up_label" data-i18n="status.uploadIdle">Upload: Idle</span><span class="pct" id="up_percent">0%</span></div>
                    <div class="meter up"><div id="up_bar"></div></div>
                </div>
                <div class="log-head">
                    <span data-i18n="log.title">Live Console Output</span>
                    <button class="mini-btn" onclick="clearLogs()" data-i18n="log.clear">Clear Logs</button>
                </div>
                <div class="log-box" id="logs"></div>
            </div>

            <div class="danger-zone">
                <button class="btn btn-text danger" onclick="killWorkflow()"><svg viewBox="0 0 24 24" fill="currentColor" style="width:18px;height:18px;vertical-align:-4px;margin-right:6px;"><path d="M13 3h-2v10h2V3zm4.83 2.17l-1.42 1.42C17.99 7.86 19 9.81 19 12c0 3.87-3.13 7-7 7s-7-3.13-7-7c0-2.19 1.01-4.14 2.58-5.42L6.17 5.17C4.23 6.82 3 9.26 3 12c0 4.97 4.03 9 9 9s9-4.03 9-9c0-2.74-1.23-5.18-3.17-6.83z"/></svg><span data-i18n="btn.kill">Kill Entire GitHub Actions Workflow</span></button>
            </div>
        </section>
        <footer class="brand-foot">
            <p class="brand-line"><span data-i18n="brand.made">Made by</span> <strong>Kaalsoft</strong></p>
            <div class="community-row">
                <a class="chip-link primary" href="https://t.me/bnteach" target="_blank" rel="noopener"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M2.01 21L23 12 2.01 3 2 10l15 2-15 2z"/></svg><span data-i18n="brand.join">Join our community</span></a>
                <a class="chip-link" href="https://youtube.com/@bnteach20" target="_blank" rel="noopener"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M23.5 6.19c-.28-1.02-1.1-1.84-2.12-2.12C19.5 3.55 12 3.55 12 3.55s-7.5 0-9.38.52C1.6 4.35.78 5.17.5 6.19.02 7.98 0 9.94 0 12s.02 4.02.5 5.81c.28 1.02 1.1 1.84 2.12 2.12 1.88.52 9.38.52 9.38.52s7.5 0 9.38-.52c1.02-.28 1.84-1.1 2.12-2.12.48-1.79.5-3.75.5-5.81s-.02-4.02-.5-5.81zM9.55 15.57V8.43L15.82 12l-6.27 3.57z"/></svg>YouTube</a>
                <a class="chip-link" href="https://www.facebook.com/profile.php?id=61594336155453" target="_blank" rel="noopener"><svg viewBox="0 0 24 24" fill="currentColor"><path d="M24 12.07C24 5.4 18.63 0 12 0S0 5.4 0 12.07C0 18.1 4.39 23.09 10.13 24v-8.44H7.08v-3.49h3.05V9.41c0-3.02 1.8-4.7 4.53-4.7 1.31 0 2.68.24 2.68.24v2.97h-1.51c-1.49 0-1.96.93-1.96 1.89v2.26h3.33l-.53 3.49h-2.8V24C19.61 23.09 24 18.1 24 12.07z"/></svg>Facebook</a>
            </div>
        </footer>
        </main>
    </div>

    <script>
        let isLoginMode = true;
        let ws;
        let currentLang = 'en';

        /* Safe localStorage (may be unavailable on file:// or private mode) */
        function lsGet(k) { try { return localStorage.getItem(k); } catch (e) { return null; } }
        function lsSet(k, v) { try { localStorage.setItem(k, v); } catch (e) {} }
        function lsDel(k) { try { localStorage.removeItem(k); } catch (e) {} }

        /* ---- dashboard session token (server checks it on every /api call) ---- */
        function authHeaders() {
            const h = {'Content-Type': 'application/json'};
            const t = lsGet('auth_token');
            if (t) h['X-Auth-Token'] = t;
            return h;
        }
        function authFailed() {
            // Clear only the token, not the username: autoLogin() below
            // can then sign back in with the stored password by itself.
            lsDel('auth_token');
            location.reload();
        }

        /* ---- i18n: English / Bengali / Hindi ---- */
        const I18N = {
        en: {
            'app.title': 'Universal Cloud Uploader',
            'auth.title.login': 'Account Login', 'auth.title.register': 'Create an Account',
            'auth.username': 'Username', 'auth.username.ph': 'Enter username',
            'auth.password': 'Password', 'auth.password.ph': 'Enter password',
            'auth.login': 'Login', 'auth.register': 'Register',
            'auth.toRegister': "Don't have an account? Register here",
            'auth.toLogin': 'Already have an account? Login here',
            'sec.telegram': 'Telegram Connection', 'sec.telegram.sub': 'Where your files will be sent',
            'f.api_id': 'Telegram API ID', 'f.api_hash': 'Telegram API HASH',
            'f.bot_token': 'Bot Token', 'f.chat_id': 'Target Channel / Group ID',
            'sec.mode': 'Conversion Options', 'sec.mode.sub': 'Pick what to do with each file',
            'mode.original': 'Original', 'mode.original.sub': 'No conversion — fastest',
            'mode.video': 'Video', 'mode.video.sub': 'Scale the video to a smaller resolution',
            'mode.audio': 'MP3 Audio', 'mode.audio.sub': 'Extract the audio track as MP3',
            'mode.yt_audio': 'YouTube Audio', 'mode.yt_audio.sub': 'YouTube audio only, no conversion (.m4a/.webm)',
            'mode.feature': 'Feature Phone', 'mode.feature.sub': '3GP video for 2G button phones (Symphony, itel)',
            'f.video_quality': 'Target Video Resolution',
            'vq.1080': '1080p (Full HD)', 'vq.720': '720p (HD)', 'vq.480': '480p (SD)',
            'vq.360': '360p (Low)', 'vq.260': '260p (Ultra Low)',
            'vq.240': '240p (Feature Phone)', 'vq.144': '144p (Tiny)',
            'f.audio_quality': 'Audio Bitrate',
            'aq.320k': '320 kbps (Studio Quality)', 'aq.256k': '256 kbps (High Quality)',
            'aq.192k': '192 kbps (Standard)', 'aq.128k': '128 kbps (Good)',
            'aq.96k': '96 kbps (Compact)', 'aq.64k': '64 kbps (Small — Voice)',
            'aq.48k': '48 kbps (Podcast / Voice)', 'aq.32k': '32 kbps (Podcast — Data Saver)',
            'aq.24k': '24 kbps (Voice — Ultra Saver)', 'aq.16k': '16 kbps (Voice Only — Max Compression)',
            'f.feature_quality': 'Feature Phone Size',
            'fq.144': '176×144 (Most phones)', 'fq.144s': '176×144 (Smallest size)', 'fq.240': '320×240 (Bigger screen)',
            'adv.title': 'Advanced Options', 'adv.sub': 'Custom values override the lists above. Leave blank to use the lists.',
            'adv.video_height': 'Custom Video Height (px)', 'adv.video_height.ph': 'e.g. 240',
            'adv.video_bitrate': 'Custom Video Bitrate (kbps)', 'adv.video_bitrate.ph': 'e.g. 400',
            'adv.audio_bitrate': 'Custom Audio Bitrate (kbps)', 'adv.audio_bitrate.ph': 'e.g. 128',
            'sec.links': 'Links & Extras', 'sec.links.sub': 'Paste links, proxy and cookies',
            'f.urls': 'Download URLs (one link per line)',
            'f.urls.ph': 'https://example.com/movie.mp4&#10;https://drive.google.com/file/d/...&#10;https://streamingsite.com/video.mkv',
            'f.proxy': 'Proxy URL (optional)', 'f.proxy.ph': 'http://user:pass@host:port (leave empty for none)',
            'f.cookies': 'Cookies.txt content (optional)',
            'f.cookies.ph': 'Paste Netscape-format cookies.txt content here. It is used only for this run and is never saved.',
            'f.cookies.hint': 'For sites that need sign-in or age confirmation in a browser first',
            'f.cookies.file': '...or upload the file instead:',
            'f.shutdown': 'Auto-shutdown workflow when all uploads are finished',
            'btn.start': 'Start Processing & Upload', 'btn.cancel': 'Cancel Task',
            'btn.kill': 'Kill Entire GitHub Actions Workflow',
            'brand.made': 'Made by', 'brand.join': 'Join our community',
            'status.overallIdle': 'Overall: Idle', 'status.downloadIdle': 'Download / Convert: Idle',
            'status.uploadIdle': 'Upload: Idle',
            'log.title': 'Live Console Output', 'log.clear': 'Clear Logs',
            'stage.download': 'Download / Convert', 'stage.upload': 'Upload',
            'alert.auth': 'Please enter both username and password!',
            'alert.registered': 'Account created successfully! Please login.',
            'alert.authError': 'Authentication error!',
            'alert.connFailed': 'Connection failed: ',
            'alert.fillAll': 'Please fill in all configuration fields!',
            'confirm.cancel': 'Are you sure you want to cancel the running task?',
            'confirm.kill': 'Are you sure you want to kill the entire GitHub Actions runner?',
            'alert.killed': 'Workflow stopped successfully!',
            'cookies.loaded': 'Loaded: {name} (used only for this run)'
        },
        bn: {
            'app.title': 'ইউনিভার্সাল ক্লাউড আপলোডার',
            'auth.title.login': 'অ্যাকাউন্ট লগইন', 'auth.title.register': 'অ্যাকাউন্ট তৈরি করুন',
            'auth.username': 'ইউজারনেম', 'auth.username.ph': 'ইউজারনেম লিখুন',
            'auth.password': 'পাসওয়ার্ড', 'auth.password.ph': 'পাসওয়ার্ড লিখুন',
            'auth.login': 'লগইন', 'auth.register': 'রেজিস্টার',
            'auth.toRegister': 'অ্যাকাউন্ট নেই? এখানে রেজিস্টার করুন',
            'auth.toLogin': 'অ্যাকাউন্ট আছে? এখানে লগইন করুন',
            'sec.telegram': 'টেলিগ্রাম সংযোগ', 'sec.telegram.sub': 'আপনার ফাইল যেখানে পাঠানো হবে',
            'f.api_id': 'টেলিগ্রাম API ID', 'f.api_hash': 'টেলিগ্রাম API HASH',
            'f.bot_token': 'বট টোকেন', 'f.chat_id': 'টার্গেট চ্যানেল / গ্রুপ ID',
            'sec.mode': 'কনভার্সন অপশন', 'sec.mode.sub': 'প্রতিটি ফাইলের সাথে কী করবেন বেছে নিন',
            'mode.original': 'অরিজিনাল', 'mode.original.sub': 'কনভার্সন ছাড়া — সবচেয়ে দ্রুত',
            'mode.video': 'ভিডিও', 'mode.video.sub': 'ভিডিও ছোট রেজোলিউশনে নামান',
            'mode.audio': 'MP3 অডিও', 'mode.audio.sub': 'অডিও ট্র্যাক MP3 হিসেবে নিন',
            'mode.yt_audio': 'YouTube Audio', 'mode.yt_audio.sub': 'শুধু YouTube অডিও, কনভার্সন ছাড়া (.m4a/.webm)',
            'mode.feature': 'ফিচার ফোন', 'mode.feature.sub': '2G বাটন ফোনের জন্য 3GP ভিডিও (Symphony, itel)',
            'f.video_quality': 'টার্গেট ভিডিও রেজোলিউশন',
            'vq.1080': '1080p (ফুল HD)', 'vq.720': '720p (HD)', 'vq.480': '480p (SD)',
            'vq.360': '360p (লো)', 'vq.260': '260p (আল্ট্রা লো)',
            'vq.240': '240p (ফিচার ফোন)', 'vq.144': '144p (খুব ছোট)',
            'f.audio_quality': 'অডিও বিটরেট',
            'aq.320k': '320 kbps (স্টুডিও কোয়ালিটি)', 'aq.256k': '256 kbps (হাই কোয়ালিটি)',
            'aq.192k': '192 kbps (স্ট্যান্ডার্ড)', 'aq.128k': '128 kbps (ভালো)',
            'aq.96k': '96 kbps (কমপ্যাক্ট)', 'aq.64k': '64 kbps (ছোট — ভয়েস)',
            'aq.48k': '48 kbps (পডকাস্ট / ভয়েস)', 'aq.32k': '32 kbps (পডকাস্ট — ডেটা সেভার)',
            'aq.24k': '24 kbps (ভয়েস — আল্ট্রা সেভার)', 'aq.16k': '16 kbps (শুধু ভয়েস — সর্বোচ্চ কমপ্রেশন)',
            'f.feature_quality': 'ফিচার ফোন সাইজ',
            'fq.144': '176×144 (বেশিরভাগ ফোন)', 'fq.144s': '176×144 (সবচেয়ে ছোট সাইজ)', 'fq.240': '320×240 (বড় স্ক্রিন)',
            'adv.title': 'অ্যাডভান্সড অপশন', 'adv.sub': 'কাস্টম ভ্যালু উপরের লিস্টের বদলে চলবে। খালি রাখলে লিস্টেরটাই চলবে।',
            'adv.video_height': 'কাস্টম ভিডিও উচ্চতা (px)', 'adv.video_height.ph': 'যেমন 240',
            'adv.video_bitrate': 'কাস্টম ভিডিও বিটরেট (kbps)', 'adv.video_bitrate.ph': 'যেমন 400',
            'adv.audio_bitrate': 'কাস্টম অডিও বিটরেট (kbps)', 'adv.audio_bitrate.ph': 'যেমন 128',
            'sec.links': 'লিংক ও অতিরিক্ত', 'sec.links.sub': 'লিংক, প্রক্সি ও কুকিজ দিন',
            'f.urls': 'ডাউনলোড URL (প্রতি লাইনে একটি লিংক)',
            'f.urls.ph': 'https://example.com/movie.mp4&#10;https://drive.google.com/file/d/...&#10;https://streamingsite.com/video.mkv',
            'f.proxy': 'প্রক্সি URL (ঐচ্ছিক)', 'f.proxy.ph': 'http://user:pass@host:port (খালি রাখলে চলবে)',
            'f.cookies': 'Cookies.txt কন্টেন্ট (ঐচ্ছিক)',
            'f.cookies.ph': 'এখানে Netscape-ফরম্যাটের cookies.txt কন্টেন্ট পেস্ট করুন। শুধু এই রানের জন্য ব্যবহার হবে, সেভ হবে না।',
            'f.cookies.hint': 'যেসব সাইটে আগে ব্রাউজারে সাইন-ইন বা বয়স যাচাই লাগে',
            'f.cookies.file': '...অথবা ফাইল আপলোড করুন:',
            'f.shutdown': 'সব আপলোড শেষ হলে workflow বন্ধ করে দাও',
            'btn.start': 'প্রসেস ও আপলোড শুরু করুন', 'btn.cancel': 'টাস্ক বাতিল',
            'btn.kill': 'পুরো GitHub Actions Workflow বন্ধ করুন',
            'brand.made': 'তৈরি করেছে', 'brand.join': 'আমাদের কমিউনিটিতে যোগ দিন',
            'status.overallIdle': 'মোট: অলস', 'status.downloadIdle': 'ডাউনলোড / কনভার্ট: অলস',
            'status.uploadIdle': 'আপলোড: অলস',
            'log.title': 'লাইভ কনসোল আউটপুট', 'log.clear': 'লগ মুছুন',
            'stage.download': 'ডাউনলোড / কনভার্ট', 'stage.upload': 'আপলোড',
            'alert.auth': 'ইউজারনেম ও পাসওয়ার্ড দুটোই লিখুন!',
            'alert.registered': 'অ্যাকাউন্ট তৈরি হয়েছে! লগইন করুন।',
            'alert.authError': 'অথেনটিকেশন সমস্যা!',
            'alert.connFailed': 'সংযোগ ব্যর্থ: ',
            'alert.fillAll': 'সব কনফিগারেশন ফিল্ড পূরণ করুন!',
            'confirm.cancel': 'চলমান টাস্ক বাতিল করতে চান?',
            'confirm.kill': 'পুরো GitHub Actions runner বন্ধ করতে চান?',
            'alert.killed': 'Workflow সফলভাবে বন্ধ হয়েছে!',
            'cookies.loaded': 'লোড হয়েছে: {name} (শুধু এই রানের জন্য)'
        },
        hi: {
            'app.title': 'यूनिवर्सल क्लाउड अपलोडर',
            'auth.title.login': 'खाता लॉगिन', 'auth.title.register': 'खाता बनाएँ',
            'auth.username': 'उपयोगकर्ता नाम', 'auth.username.ph': 'उपयोगकर्ता नाम लिखें',
            'auth.password': 'पासवर्ड', 'auth.password.ph': 'पासवर्ड लिखें',
            'auth.login': 'लॉगिन', 'auth.register': 'रजिस्टर',
            'auth.toRegister': 'खाता नहीं है? यहाँ रजिस्टर करें',
            'auth.toLogin': 'खाता है? यहाँ लॉगिन करें',
            'sec.telegram': 'टेलीग्राम कनेक्शन', 'sec.telegram.sub': 'आपकी फ़ाइलें कहाँ भेजी जाएँगी',
            'f.api_id': 'टेलीग्राम API ID', 'f.api_hash': 'टेलीग्राम API HASH',
            'f.bot_token': 'बॉट टोकन', 'f.chat_id': 'लक्ष्य चैनल / ग्रुप ID',
            'sec.mode': 'रूपांतरण विकल्प', 'sec.mode.sub': 'हर फ़ाइल के साथ क्या करना है चुनें',
            'mode.original': 'मूल', 'mode.original.sub': 'बिना रूपांतरण — सबसे तेज़',
            'mode.video': 'वीडियो', 'mode.video.sub': 'वीडियो को छोटे रिज़ॉल्यूशन में बदलें',
            'mode.audio': 'MP3 ऑडियो', 'mode.audio.sub': 'ऑडियो ट्रैक MP3 के रूप में निकालें',
            'mode.yt_audio': 'YouTube Audio', 'mode.yt_audio.sub': 'केवल YouTube ऑडियो, बिना रूपांतरण (.m4a/.webm)',
            'mode.feature': 'फ़ीचर फ़ोन', 'mode.feature.sub': '2G बटन फ़ोन के लिए 3GP वीडियो (Symphony, itel)',
            'f.video_quality': 'लक्ष्य वीडियो रिज़ॉल्यूशन',
            'vq.1080': '1080p (फुल HD)', 'vq.720': '720p (HD)', 'vq.480': '480p (SD)',
            'vq.360': '360p (कम)', 'vq.260': '260p (अल्ट्रा कम)',
            'vq.240': '240p (फ़ीचर फ़ोन)', 'vq.144': '144p (बहुत छोटा)',
            'f.audio_quality': 'ऑडियो बिटरेट',
            'aq.320k': '320 kbps (स्टूडियो क्वालिटी)', 'aq.256k': '256 kbps (उच्च गुणवत्ता)',
            'aq.192k': '192 kbps (स्टैंडर्ड)', 'aq.128k': '128 kbps (अच्छा)',
            'aq.96k': '96 kbps (कॉम्पैक्ट)', 'aq.64k': '64 kbps (छोटा — आवाज़)',
            'aq.48k': '48 kbps (पॉडकास्ट / आवाज़)', 'aq.32k': '32 kbps (पॉडकास्ट — डेटा सेवर)',
            'aq.24k': '24 kbps (आवाज़ — अल्ट्रा सेवर)', 'aq.16k': '16 kbps (केवल आवाज़ — अधिकतम कम्प्रेशन)',
            'f.feature_quality': 'फ़ीचर फ़ोन साइज़',
            'fq.144': '176×144 (अधिकांश फ़ोन)', 'fq.144s': '176×144 (सबसे छोटा साइज़)', 'fq.240': '320×240 (बड़ी स्क्रीन)',
            'adv.title': 'उन्नत विकल्प', 'adv.sub': 'कस्टम मान ऊपर की सूची के बजाय चलेंगे। सूची इस्तेमाल करने के लिए खाली छोड़ें।',
            'adv.video_height': 'कस्टम वीडियो ऊंचाई (px)', 'adv.video_height.ph': 'जैसे 240',
            'adv.video_bitrate': 'कस्टम वीडियो बिटरेट (kbps)', 'adv.video_bitrate.ph': 'जैसे 400',
            'adv.audio_bitrate': 'कस्टम ऑडियो बिटरेट (kbps)', 'adv.audio_bitrate.ph': 'जैसे 128',
            'sec.links': 'लिंक और अतिरिक्त', 'sec.links.sub': 'लिंक, प्रॉक्सी और कुकीज़ डालें',
            'f.urls': 'डाउनलोड URL (हर लाइन में एक लिंक)',
            'f.urls.ph': 'https://example.com/movie.mp4&#10;https://drive.google.com/file/d/...&#10;https://streamingsite.com/video.mkv',
            'f.proxy': 'प्रॉक्सी URL (वैकल्पिक)', 'f.proxy.ph': 'http://user:pass@host:port (खाली छोड़ दें)',
            'f.cookies': 'Cookies.txt सामग्री (वैकल्पिक)',
            'f.cookies.ph': 'यहाँ Netscape-फ़ॉर्मेट cookies.txt सामग्री पेस्ट करें। यह केवल इस रन के लिए उपयोग होगी, सहेजी नहीं जाएगी।',
            'f.cookies.hint': 'उन साइटों के लिए जिन्हें पहले ब्राउज़र में साइन-इन या आयु सत्यापन चाहिए',
            'f.cookies.file': '...या फ़ाइल अपलोड करें:',
            'f.shutdown': 'सभी अपलोड पूरे होने पर वर्कफ़्लो बंद करें',
            'btn.start': 'प्रोसेस और अपलोड शुरू करें', 'btn.cancel': 'कार्य रद्द करें',
            'btn.kill': 'पूरा GitHub Actions वर्कफ़्लो बंद करें',
            'brand.made': 'द्वारा निर्मित', 'brand.join': 'हमारे समुदाय से जुड़ें',
            'status.overallIdle': 'कुल: निष्क्रिय', 'status.downloadIdle': 'डाउनलोड / रूपांतरण: निष्क्रिय',
            'status.uploadIdle': 'अपलोड: निष्क्रिय',
            'log.title': 'लाइव कंसोल आउटपुट', 'log.clear': 'लॉग साफ़ करें',
            'stage.download': 'डाउनलोड / रूपांतरण', 'stage.upload': 'अपलोड',
            'alert.auth': 'कृपया उपयोगकर्ता नाम और पासवर्ड दोनों लिखें!',
            'alert.registered': 'खाता सफलतापूर्वक बनाया गया! कृपया लॉगिन करें।',
            'alert.authError': 'प्रमाणीकरण त्रुटि!',
            'alert.connFailed': 'कनेक्शन विफल: ',
            'alert.fillAll': 'कृपया सभी कॉन्फ़िगरेशन फ़ील्ड भरें!',
            'confirm.cancel': 'क्या आप वाकई चल रहे कार्य को रद्द करना चाहते हैं?',
            'confirm.kill': 'क्या आप वाकई पूरा GitHub Actions रनर बंद करना चाहते हैं?',
            'alert.killed': 'वर्कफ़्लो सफलतापूर्वक बंद हुआ!',
            'cookies.loaded': 'लोड हुआ: {name} (केवल इस रन के लिए)'
        }
        };

        function t(k) {
            return (I18N[currentLang] && I18N[currentLang][k] !== undefined)
                ? I18N[currentLang][k]
                : (I18N.en[k] !== undefined ? I18N.en[k] : k);
        }

        function applyLang(lang) {
            document.documentElement.lang = lang;
            document.querySelectorAll('[data-i18n]').forEach(function (el) {
                const v = t(el.getAttribute('data-i18n'));
                if (v !== undefined) el.textContent = v;
            });
            document.querySelectorAll('[data-i18n-ph]').forEach(function (el) {
                const v = t(el.getAttribute('data-i18n-ph'));
                if (v !== undefined) el.placeholder = v;
            });
            const sel = document.getElementById('upload_mode');
            if (sel) document.getElementById('mode_desc').textContent = t('mode.' + sel.value + '.sub');
            document.getElementById('auth_title').textContent = t(isLoginMode ? 'auth.title.login' : 'auth.title.register');
            document.getElementById('auth_btn').textContent = t(isLoginMode ? 'auth.login' : 'auth.register');
            document.getElementById('auth_toggle_text').textContent = t(isLoginMode ? 'auth.toRegister' : 'auth.toLogin');
        }

        function setLang(lang) {
            if (!I18N[lang]) lang = 'en';
            currentLang = lang;
            lsSet('ui_lang', lang);
            const chip = document.getElementById('lang_select');
            if (chip) chip.value = lang;
            applyLang(lang);
        }

        /* ---- Theme (Material 3 light / dark) ---- */
        function setTheme(mode) {
            document.documentElement.setAttribute('data-theme', mode);
            lsSet('ui_theme', mode);
            const moon = document.getElementById('icon_moon');
            const sun = document.getElementById('icon_sun');
            if (moon && sun) {
                moon.classList.toggle('hidden', mode !== 'dark');
                sun.classList.toggle('hidden', mode !== 'light');
            }
        }
        function toggleTheme() {
            setTheme(document.documentElement.getAttribute('data-theme') === 'light' ? 'dark' : 'light');
        }

        /* ---- Mode segmented control (keeps the hidden <select> in sync) ---- */
        function setMode(mode) {
            const sel = document.getElementById('upload_mode');
            if (sel) sel.value = mode;
            document.querySelectorAll('.seg-btn').forEach(function (b) {
                const on = b.getAttribute('data-mode') === mode;
                b.classList.toggle('selected', on);
                b.setAttribute('aria-pressed', on ? 'true' : 'false');
            });
            const desc = document.getElementById('mode_desc');
            if (desc) desc.textContent = t('mode.' + mode + '.sub');
            toggleFormatOptions();
        }

        function toggleAuthMode() {
            isLoginMode = !isLoginMode;
            document.getElementById('auth_title').textContent = t(isLoginMode ? 'auth.title.login' : 'auth.title.register');
            document.getElementById('auth_btn').textContent = t(isLoginMode ? 'auth.login' : 'auth.register');
            document.getElementById('auth_toggle_text').textContent = t(isLoginMode ? 'auth.toRegister' : 'auth.toLogin');
        }

        function toggleFormatOptions() {
            const mode = document.getElementById('upload_mode').value;
            document.getElementById('video_quality_group').classList.toggle('hidden', mode !== 'video');
            document.getElementById('audio_quality_group').classList.toggle('hidden', mode !== 'audio');
            document.getElementById('feature_quality_group').classList.toggle('hidden', mode !== 'feature');
        }

        async function handleAuth() {
            const u = document.getElementById('auth_user').value.trim();
            const p = document.getElementById('auth_pass').value.trim();
            if(!u || !p) return alert(t('alert.auth'));

            const endpoint = isLoginMode ? "/api/login" : "/api/register";
            try {
                const res = await fetch(endpoint, {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'},
                    body: JSON.stringify({username: u, password: p})
                });
                const data = await res.json();
                if(res.ok && data.token) {
                    lsSet('auth_token', data.token);
                    lsSet('auth_session_user', u);
                    lsSet('auth_pw', p);
                    showDashboard();
                } else if(res.ok) {
                    alert(t('alert.registered'));
                    toggleAuthMode();
                } else {
                    alert(data.detail || t('alert.authError'));
                }
            } catch(e) {
                alert(t('alert.connFailed') + e.message);
            }
        }

        function showDashboard() {
            document.getElementById('auth_section').classList.add('hidden');
            document.getElementById('dashboard_section').classList.remove('hidden');
            document.getElementById('logout_btn').classList.remove('hidden');
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => {
                const s = lsGet(id);
                if(s) document.getElementById(id).value = s;
            });
            setMode(document.getElementById('upload_mode').value || 'original');
            connectWS();
        }

        function logout() {
            try { fetch('/api/logout', { method: 'POST', headers: authHeaders() }); } catch(e) {}
            lsDel('auth_token');
            lsDel('auth_pw');
            lsDel('auth_session_user');
            location.reload();
        }

        function clearUrls() {
            const ta = document.getElementById('file_urls');
            ta.value = '';
            ta.focus();
        }

        function setStageBar(stage, percent, label) {
            const pre = stage === 'upload' ? 'up' : 'dl';
            const head = stage === 'upload' ? t('stage.upload') + ' — ' : t('stage.download') + ' — ';
            const clean = String(label).replace(/^(Download\/Convert:|Upload:)\s*/, '');
            document.getElementById(pre + '_label').textContent = head + clean;
            document.getElementById(pre + '_percent').textContent = percent.toFixed(1) + '%';
            document.getElementById(pre + '_bar').style.width = percent + '%';
        }

        function clearLogs() {
            document.getElementById('logs').innerHTML = '';
        }

        function connectWS() {
            ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws?token=' + encodeURIComponent(lsGet('auth_token') || ''));
            ws.onclose = function(e) { if (e.code === 4401) authFailed(); };
            ws.onmessage = function(e) {
                const d = JSON.parse(e.data);
                const logBox = document.getElementById('logs');
                if(d.type === 'init') {
                    document.getElementById('task_label').textContent = d.state.task_label;
                    document.getElementById('percent_text').textContent = d.state.percent.toFixed(1) + '%';
                    document.getElementById('progress_bar').style.width = d.state.percent + '%';
                    if (d.state.stages) {
                        setStageBar('download', d.state.stages.download.percent, d.state.stages.download.label);
                        setStageBar('upload', d.state.stages.upload.percent, d.state.stages.upload.label);
                    }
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
                    if (d.stage === 'overall') {
                        document.getElementById('task_label').textContent = d.label;
                        document.getElementById('percent_text').textContent = d.percent.toFixed(1) + '%';
                        document.getElementById('progress_bar').style.width = d.percent + '%';
                    } else if (d.stage) {
                        setStageBar(d.stage, d.percent, d.label);
                    }
                } else if(d.type === 'status_change') {
                    document.getElementById('startBtn').disabled = d.is_running;
                    document.getElementById('cancelBtn').disabled = !d.is_running;
                }
            };
            ws.onclose = () => setTimeout(connectWS, 2000);
        }

        function loadCookiesFile(input) {
            const f = input.files && input.files[0];
            if (!f) return;
            const reader = new FileReader();
            reader.onload = () => {
                document.getElementById('cookies_text').value = String(reader.result || '');
                document.getElementById('cookies_file_name').textContent = t('cookies.loaded').replace('{name}', f.name);
            };
            reader.readAsText(f);
        }

        function startProcess() {
            const api_id = document.getElementById('api_id').value.trim();
            const api_hash = document.getElementById('api_hash').value.trim();
            const bot_token = document.getElementById('bot_token').value.trim();
            const chat_id = document.getElementById('chat_id').value.trim();
            const file_urls = document.getElementById('file_urls').value.trim();
            const proxy_url = document.getElementById('proxy_url').value.trim();
            const cookies_text = document.getElementById('cookies_text').value.trim();
            const auto_shutdown = document.getElementById('auto_shutdown').checked;
            const upload_mode = document.getElementById('upload_mode').value;
            const video_quality = document.getElementById('video_quality').value;
            const audio_quality = document.getElementById('audio_quality').value;
            const feature_quality = document.getElementById('feature_quality').value;
            const adv_video_height = document.getElementById('adv_video_height').value.trim();
            const adv_video_bitrate = document.getElementById('adv_video_bitrate').value.trim();
            const adv_audio_bitrate = document.getElementById('adv_audio_bitrate').value.trim();

            if(!api_id || !api_hash || !bot_token || !chat_id || !file_urls) {
                return alert(t('alert.fillAll'));
            }
            ['api_id', 'api_hash', 'bot_token', 'chat_id'].forEach(id => lsSet(id, eval(id)));

            const payload = {
                api_id, api_hash, bot_token, chat_id, file_urls, auto_shutdown,
                upload_mode, video_quality, audio_quality, proxy_url, cookies_text,
                feature_quality, adv_video_height, adv_video_bitrate, adv_audio_bitrate
            };
            fetch('/api/start', {
                method: 'POST', headers: authHeaders(),
                body: JSON.stringify(payload)
            }).then(r => { if (r.status === 401) { authFailed(); return {}; } return r.json(); }).then(res => { if(res.error) alert(res.error); });
        }

        function cancelCurrentTask() {
            if (confirm(t('confirm.cancel'))) {
                fetch('/api/cancel', { method: 'POST', headers: authHeaders() }).then(r => { if (r.status === 401) { authFailed(); return {}; } return r.json(); }).then(res => {
                    document.getElementById('cancelBtn').disabled = true;
                });
            }
        }

        function killWorkflow() {
            if (confirm(t('confirm.kill'))) {
                fetch('/api/kill', { method: 'POST', headers: authHeaders() }).then(r => { if (r.status === 401) authFailed(); else alert(t('alert.killed')); });
            }
        }

        // Init: language + theme
        (function initPrefs() {
            const savedLang = lsGet('ui_lang');
            if (savedLang && I18N[savedLang]) {
                currentLang = savedLang;
            } else {
                const nav = (navigator.language || 'en').slice(0, 2);
                if (nav === 'bn') currentLang = 'bn';
                else if (nav === 'hi') currentLang = 'hi';
            }
            const chip = document.getElementById('lang_select');
            if (chip) chip.value = currentLang;
            applyLang(currentLang);

            const savedTheme = lsGet('ui_theme');
            if (savedTheme === 'light' || savedTheme === 'dark') {
                setTheme(savedTheme);
            } else if (window.matchMedia && window.matchMedia('(prefers-color-scheme: light)').matches) {
                setTheme('light');
            } else {
                setTheme('dark');
            }
        })();

        // Auto-login: the runner is fresh on every run, so the server
        // forgets accounts each time — but the browser remembers the
        // dashboard username/password (like it already does for the
        // Telegram token) and signs back in, or re-registers, by itself.
        (async function autoLogin() {
            const u = lsGet('auth_session_user');
            const p = lsGet('auth_pw');
            const t = lsGet('auth_token');
            if (u && t) { showDashboard(); return; }
            if (!u || !p) return;
            try {
                let res = await fetch('/api/login', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({username: u, password: p}) });
                if (!res.ok) {
                    res = await fetch('/api/register', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({username: u, password: p}) });
                }
                const data = await res.json();
                if (res.ok && data.token) {
                    lsSet('auth_token', data.token);
                    showDashboard();
                }
            } catch(e) {}
        })();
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
    if OWNER_PASSWORD:
        raise HTTPException(status_code=403, detail="Registration is closed — log in with the dashboard password.")
    if _user_count() > 0:
        raise HTTPException(status_code=403, detail="Registration is closed — an account already exists. Please login instead.")
    
    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT username FROM users WHERE username = ?", (u,))
    if c.fetchone():
        conn.close()
        raise HTTPException(status_code=400, detail="Username already exists! Please login instead.")
    
    c.execute("INSERT INTO users VALUES (?, ?)", (u, hash_pw(p)))
    conn.commit()
    conn.close()
    return {"status": "ok", "token": _new_session(u)}

@app.post("/api/login")
async def login(request: Request):
    data = await request.json()
    u = data.get("username", "").strip()
    p = data.get("password", "").strip()
    if not u or not p:
        raise HTTPException(status_code=400, detail="Username and password cannot be empty!")
    if OWNER_PASSWORD:
        if p != OWNER_PASSWORD:
            raise HTTPException(status_code=400, detail="Incorrect password! Please try again.")
        return {"status": "ok", "token": _new_session(u)}

    conn = sqlite3.connect(DB_FILE)
    c = conn.cursor()
    c.execute("SELECT password_hash FROM users WHERE username = ?", (u,))
    row = c.fetchone()
    conn.close()
    
    if not row:
        raise HTTPException(status_code=400, detail="User does not exist! Please register first.")
    
    if row[0] != hash_pw(p):
        raise HTTPException(status_code=400, detail="Incorrect password! Please try again.")
        
    return {"status": "ok", "token": _new_session(u)}

@app.post("/api/logout")
async def logout_endpoint(request: Request):
    SESSIONS.pop(request.headers.get("X-Auth-Token", ""), None)
    return {"status": "ok"}


@app.post("/api/cancel")
async def cancel_task(request: Request):
    require_auth(request)
    global CANCEL_REQUESTED, CURRENT_SUBPROCESS
    CANCEL_REQUESTED = True
    add_log("🛑 Task cancellation requested by user!", True)
    if CURRENT_SUBPROCESS:
        try: CURRENT_SUBPROCESS.kill()
        except Exception: pass
    return {"status": "cancelling"}

@app.post("/api/kill")
async def kill_workflow(request: Request):
    require_auth(request)
    add_log("🛑 Entire workflow terminated by user!", True)
    async def shutdown_task():
        await asyncio.sleep(1)
        os._exit(0)
    asyncio.create_task(shutdown_task())
    return {"status": "killed"}

# ----------------- Downloader & 8-bit YUV420P Transcoder Core -----------------

def is_media_file(filename):
    ext = os.path.splitext(filename)[1].lower()
    return ext in ['.mp4', '.mkv', '.avi', '.mov', '.webm', '.flac', '.mp3', '.m4a', '.wav', '.aac', '.ts', '.opus', '.ogg']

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
                await set_progress("download", pct, f"{label}: {pct:.1f}%")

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
        "-c:a", "libmp3lame", "-b:a", audio_quality,
    ]
    # Speech/podcast bitrates: mono + a lower sample rate keeps voices
    # clear at a fraction of the size (a stereo music encode at these
    # rates would sound far worse and compress less).
    try:
        _br = int(str(audio_quality).lower().replace("k", "").strip())
    except Exception:
        _br = 320
    if _br <= 64:
        cmd += ["-ac", "1"]
    if _br <= 20:
        cmd += ["-ar", "16000"]
    elif _br <= 40:
        cmd += ["-ar", "24000"]
    cmd.append(out_mp3)

    await set_progress("download", 0.0, f"Converting Audio ({audio_quality}): starting...")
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

def _clamp_int(value, lo, hi):
    """Parse an int and clamp it into [lo, hi]; None when blank/invalid."""
    try:
        n = int(str(value).strip())
    except Exception:
        return None
    if n < lo:
        return lo
    if n > hi:
        return hi
    return n

def _feature_3gp_profile(target_h, smallest=False):
    # 144 -> QCIF 176x144 (plays on almost every 2G feature phone);
    # 240 -> QVGA 320x240 (bigger-screen feature phones).
    # Bitrates are kept low on purpose: a 30-min video must stay small
    # enough for a button phone (144p ~27 MB, 240p ~47 MB per 30 min).
    # 15 fps is plenty on these tiny screens and lets the low bitrate
    # look decent; maxrate+bufsize stop the encoder overshooting -b:v.
    # "Smallest" (144s) drops to 64k video + 16k mono audio at 12 fps:
    # ~18 MB per 30 min, still watchable on a 176x144 screen.
    if smallest and int(target_h) <= 144:
        return {"w": 176, "h": 144, "vbr": "64k", "abr": "16k", "fps": 12, "buf": "128k"}
    if int(target_h) <= 144:
        return {"w": 176, "h": 144, "vbr": "100k", "abr": "24k", "fps": 15, "buf": "200k"}
    return {"w": 320, "h": 240, "vbr": "180k", "abr": "32k", "fps": 15, "buf": "360k"}

async def convert_to_3gp(file_path, target_height="144"):
    # 2G feature phones (Symphony BL60, itel 5674, ...) cannot decode
    # H.264 MP4 at all -- they need MPEG-4 video in a 3GP container at
    # QCIF/QVGA size. No upscale guard here: even a tiny source must be
    # re-encoded, because the codec/container change is the point.
    raw_h = str(target_height)
    smallest = raw_h.endswith("s")  # "144s" = 176x144 smallest-size tier
    try:
        target_h = int(raw_h.rstrip("s"))
    except Exception:
        target_h = 144
    prof = _feature_3gp_profile(target_h, smallest)
    add_log(f"📱 Converting to 3GP for feature phone ({prof['w']}x{prof['h']}{' — smallest size' if smallest else ''})...")
    total_dur = get_media_duration(file_path)
    base_dir = os.path.dirname(file_path)
    base_name = os.path.splitext(os.path.basename(file_path))[0]
    out_3gp = os.path.join(base_dir, f"{base_name}_{prof['w']}x{prof['h']}.3gp")

    cmd = [
        "ffmpeg", "-y", "-i", file_path,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-vf", f"scale={prof['w']}:{prof['h']}",
        "-r", str(prof["fps"]),
        "-c:v", "mpeg4", "-b:v", prof["vbr"],
        "-maxrate", prof["vbr"], "-bufsize", prof["buf"],
        "-c:a", "aac", "-b:a", prof["abr"], "-ac", "1",
        out_3gp
    ]

    await set_progress("download", 0.0, f"Converting to 3GP ({prof['w']}x{prof['h']}): starting...")
    success = await run_ffmpeg_with_live_progress_async(cmd, total_dur, f"Converting to 3GP ({prof['w']}x{prof['h']})")
    if success and os.path.exists(out_3gp) and os.path.getsize(out_3gp) > 1000:
        if os.path.exists(file_path) and file_path != out_3gp:
            try: os.remove(file_path)
            except: pass
        add_log(f"✅ 3GP ready ({prof['w']}x{prof['h']}) -- works on 2G feature phones!")
        return out_3gp
    return file_path

async def convert_video_resolution(file_path, target_height, video_bitrate=None, audio_bitrate=None):
    if not str(target_height).isdigit(): return file_path
    target_h = int(target_height)
    dur, w, h, thumb = get_video_metadata(file_path)

    # No-upscale guard: if the source is already at or below the target
    # height, transcoding would only enlarge the file (and lose quality)
    # without adding any real detail -- keep the original file instead.
    if h and h > 0 and h <= target_h:
        add_log(f"⏭️ Source is already {h}p -- keeping original, no upscale to {target_h}p.")
        return file_path

    _vbr = _clamp_int(video_bitrate, 50, 5000)
    _abr = _clamp_int(audio_bitrate, 8, 320)
    _vbr_note = f" @ {_vbr} kbps" if _vbr else ""
    add_log(f"🎬 Transcoding video to {target_h}p{_vbr_note} (8-bit Universal YUV420P)...")
    total_dur = dur if dur > 0 else get_media_duration(file_path)
    base_dir = os.path.dirname(file_path)
    base_name = os.path.splitext(os.path.basename(file_path))[0]
    out_res = os.path.join(base_dir, f"{base_name}_{target_h}p.mp4")
    
    profile = get_video_compression_profile(target_h)
    _abr_s = f"{_abr}k" if _abr else profile["audio_br"]

    cmd = [
        "ffmpeg", "-y", "-i", file_path,
        "-vf", f"scale=-2:{target_h}",
        "-c:v", "libx264",
    ]
    if _vbr:
        cmd += ["-b:v", f"{_vbr}k"]
    else:
        cmd += ["-crf", profile["crf"]]
    cmd += ["-preset", "veryfast",
        "-pix_fmt", "yuv420p",
        "-c:a", "aac", "-b:a", _abr_s, "-ac", "2",
        "-movflags", "+faststart",
        out_res
    ]
    
    await set_progress("download", 0.0, f"Transcoding ({target_h}p): starting...")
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
        if ext in ['.mp4', '.mkv', '.avi', '.mov', '.mp3', '.flac', '.m4a', '.webm', '.3gp']:
            temp_path = file_path + ".tmp" + ext
            cmd = ["ffmpeg", "-y", "-i", file_path, "-map_metadata", "-1", "-c", "copy", temp_path]
            subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if os.path.exists(temp_path): os.replace(temp_path, file_path)
        else:
            with open(file_path, "ab") as f:
                f.write(b"\x00")
    except Exception: pass

# ----------------- Download engines -----------------

BROWSER_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

KNOWN_VIDEO_HOSTS = (
    "youtube.com", "youtu.be", "pornhub", "xhamster", "xnxx", "xvideos",
    "redtube", "youporn", "vimeo.com", "dailymotion.com", "facebook.com",
    "instagram.com", "tiktok.com", "twitter.com", "x.com", "twitch.tv",
    "streamtape", "doodstream", "dood.", "mixdrop", "filemoon", "vidhide",
)

DIRECT_FILE_EXTS = (
    ".mp4", ".mkv", ".avi", ".mov", ".webm", ".mp3", ".flac", ".m4a",
    ".wav", ".aac", ".ts", ".zip", ".7z", ".rar", ".tar", ".gz", ".iso",
    ".apk", ".bin", ".pdf",
)

def _url_host(url):
    return urlparse(url).netloc.lower()

def _is_direct_file_url(url):
    return urlparse(url).path.lower().endswith(DIRECT_FILE_EXTS)

def _is_known_video_page(url):
    host = _url_host(url)
    return any(h in host for h in KNOWN_VIDEO_HOSTS) and not _is_direct_file_url(url)

def _page_origin(url):
    p = urlparse(url)
    return f"{p.scheme}://{p.netloc}"

def _pick_new_file(output_dir, before):
    cands = []
    for f in glob.glob(os.path.join(output_dir, "*")):
        if f in before or not os.path.isfile(f):
            continue
        if f.endswith((".part", ".ytdl", ".tmp", ".temp", ".jpg", ".png", ".webp")):
            continue
        cands.append(f)
    if not cands:
        return None
    cands.sort(key=lambda f: os.path.getmtime(f))
    return cands[-1]

def _make_session():
    if USER_PROXY:
        try:
            return cffi_requests.Session(impersonate="chrome124", proxies={"http": USER_PROXY, "https": USER_PROXY})
        except Exception:
            return cffi_requests.Session(impersonate="chrome124")
    return cffi_requests.Session(impersonate="chrome124")

def _download_part(url, headers, start, end, part_path, counters, idx, timeout):
    """Download one byte range into a part file (runs in a worker thread)."""
    session = _make_session()
    try:
        h = dict(headers)
        h['Range'] = f"bytes={start}-{end}"
        r = session.get(url, headers=h, stream=True, allow_redirects=True, timeout=timeout)
        r.raise_for_status()
        if getattr(r, "status_code", 200) != 206:
            raise Exception("Server did not honour the range request")
        written = 0
        with open(part_path, 'wb') as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                if CANCEL_REQUESTED: raise Exception("Cancelled")
                if chunk:
                    f.write(chunk)
                    written += len(chunk)
                    counters[idx] = written
        r.close()
    finally:
        session.close()

def _parallel_download(url, headers, total, file_path, loop, timeout):
    """Multi-connection download: split the file into byte ranges fetched
    in parallel (many servers throttle a single connection, not the total),
    then join the parts. Raises on any failure so the caller can fall back
    to the single-stream download."""
    import concurrent.futures
    import time as _time
    n_parts = min(8, max(2, total // (8 * 1024 * 1024)))
    part_len = (total + n_parts - 1) // n_parts
    ranges = []
    for i in range(n_parts):
        st = i * part_len
        en = min(total - 1, st + part_len - 1)
        if st <= en:
            ranges.append((st, en))
    counters = [0] * len(ranges)
    part_paths = [f"{file_path}.part{i}" for i in range(len(ranges))]
    with concurrent.futures.ThreadPoolExecutor(max_workers=len(ranges)) as ex:
        futs = [ex.submit(_download_part, url, headers, st, en, part_paths[i], counters, i, timeout)
                for i, (st, en) in enumerate(ranges)]
        last_p = 0.0
        while True:
            done_all = all(f.done() for f in futs)
            dl = sum(counters)
            pct = (dl / total) * 100 if total else 0
            if pct - last_p >= 1 or pct >= 100 or done_all:
                last_p = pct
                update_stage_threadsafe(
                    "download", pct,
                    f"Downloading (x{len(ranges)}): {pct:.1f}% ({dl//(1024*1024)}/{total//(1024*1024)} MB)", loop)
            if done_all:
                break
            if CANCEL_REQUESTED:
                raise Exception("Cancelled")
            _time.sleep(0.25)
        for f in futs:
            f.result()  # re-raises any part failure
    with open(file_path, 'wb') as out:
        for pp in part_paths:
            with open(pp, 'rb') as pf:
                shutil.copyfileobj(pf, out, length=4 * 1024 * 1024)
            os.remove(pp)
    return file_path

def _direct_download_once(url, output_dir, loop, referer=None, timeout=60):
    """Blocking direct stream download (runs in a thread). Returns path or None.
    Large files on range-capable servers use parallel connections."""
    domain = urlparse(url).netloc
    headers = {
        'User-Agent': BROWSER_UA,
        'Accept': '*/*',
        'Accept-Language': 'en-US,en;q=0.9',
        'Referer': referer or f"https://{domain}/",
    }
    _ck = _cookie_header_for(url)
    if _ck:
        headers['Cookie'] = _ck
    session = _make_session()
    try:
        r = session.get(url, headers=headers, stream=True, allow_redirects=True, timeout=timeout)
        r.raise_for_status()
        ct = r.headers.get('content-type', '').lower()
        if 'text/html' in ct:
            raise Exception("HTML Webpage, not a file")
        total = int(r.headers.get('content-length', 0) or 0)
        filename = extract_filename_from_url_or_headers(url, r.headers)
        file_path = os.path.join(output_dir, filename)
        accept_ranges = (r.headers.get('accept-ranges', '') or '').lower()
        encoding = (r.headers.get('content-encoding', '') or '').lower()
        if total >= 8 * 1024 * 1024 and 'bytes' in accept_ranges and encoding in ('', 'identity'):
            r.close()
            session.close()
            session = None
            try:
                return _parallel_download(url, headers, total, file_path, loop, timeout)
            except Exception as pe:
                if CANCEL_REQUESTED: raise
                add_log(f"Parallel download unavailable ({str(pe)[:100]}); using a single connection.")
                for leftover in glob.glob(file_path + ".part*"):
                    try: os.remove(leftover)
                    except Exception: pass
                session = _make_session()
                r = session.get(url, headers=headers, stream=True, allow_redirects=True, timeout=timeout)
                r.raise_for_status()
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
                        if pct - last_p >= 1 or pct >= 100:
                            last_p = pct
                            update_stage_threadsafe(
                                "download", pct,
                                f"Downloading: {pct:.1f}% ({dl//(1024*1024)}/{total//(1024*1024)} MB)", loop)
        r.close()
        return file_path
    finally:
        if session is not None:
            session.close()

def _ytdlp_download_once(url, output_dir, loop, use_impersonate, player_clients=None, fmt=None, quick=False):
    """Blocking yt-dlp download (runs in a thread). Returns path or None."""
    import yt_dlp
    import time as _time
    # Progress state is tracked PER FILE: yt-dlp downloads split formats
    # (e.g. video + audio) as separate files, each restarting its byte
    # counters at 0. A single shared "last percent" made the bar pin at
    # 100% when the first file finished and then swallow every update of
    # the remaining files.
    sess = {"fname": None, "shown": 0.0, "t": 0.0, "files": 0}

    def _fmt_speed(d):
        sp = d.get('speed')
        if sp:
            return f"{sp / (1024 * 1024):.2f} MB/s"
        return re.sub(r'\x1b\[[0-9;]*m', '', str(d.get('_speed_str', 'N/A')))

    def my_hook(d):
        if CANCEL_REQUESTED: raise Exception("Cancelled")
        st = d.get('status')
        fname = d.get('filename') or d.get('tmpfilename')
        if fname != sess["fname"]:
            sess["fname"] = fname
            sess["shown"] = 0.0
            sess["t"] = 0.0
            if fname:
                sess["files"] += 1
        if st == 'finished':
            update_stage_threadsafe("download", 100.0, "Download complete - processing...", loop)
            return
        if st != 'downloading':
            return
        # Percent from raw byte counts (the pre-formatted percent string
        # is missing or unparseable for chunked and some fragmented
        # downloads). For fragmented downloads the total is only a rough
        # estimate that swings wildly, so the fragment count provides a
        # floor, and the displayed value never moves backwards within
        # one file — the bar stays smooth instead of jittering or
        # freezing.
        total = d.get('total_bytes') or d.get('total_bytes_estimate')
        dl = d.get('downloaded_bytes') or 0
        p = None
        frag_note = ""
        if total:
            p = (dl / total) * 100.0
        if d.get('fragment_count'):
            fi = d.get('fragment_index') or 0
            fc = d.get('fragment_count')
            frag_note = f" (part {fi + 1}/{fc})"
            fp = (fi / fc) * 100.0
            p = fp if p is None else max(p, fp)
        if p is None:
            p_str = re.sub(r'\x1b\[[0-9;]*m', '', str(d.get('_percent_str', ''))).replace('%', '').strip()
            try: p = float(p_str)
            except Exception: p = None
        if p is None:
            return
        p = min(100.0, max(p, sess["shown"]))
        now = _time.monotonic()
        if p - sess["shown"] >= 1 or p >= 100 or now - sess["t"] >= 1.5:
            sess["shown"] = p
            sess["t"] = now
            file_note = f" (file {sess['files']})" if sess["files"] > 1 else ""
            update_stage_threadsafe(
                "download", p,
                f"Downloading{file_note}: {p:.1f}% | Speed: {_fmt_speed(d)}{frag_note}", loop)

    def my_pp_hook(d):
        if d.get('status') in ('started', 'processing'):
            update_stage_threadsafe(
                "download", 100.0, "Processing media (merging / converting formats)...", loop)

    before = set(glob.glob(os.path.join(output_dir, "*")))
    ydl_opts = {
        # NOTE: %(title).100s was 100 CHARACTERS, but the filesystem
        # limit is 255 BYTES -- a long Bengali title is ~3 bytes/char, so
        # yt-dlp died with "[Errno 36] File name too long" after the
        # client had already returned formats and started downloading.
        # 60 chars keeps even Bengali titles under the limit; the
        # ENAMETOOLONG retry below covers the rest (emoji etc.).
        'outtmpl': os.path.join(output_dir, "%(title).60s.%(ext)s"),
        'progress_hooks': [my_hook],
        'postprocessor_hooks': [my_pp_hook],
        'format': fmt or 'best/bestvideo+bestaudio/bestvideo*+bestaudio',
        'js_runtimes': {'deno': {}, 'node': {}},
        'merge_output_format': 'mp4',
        'nocheckcertificate': True,
        'no_warnings': True,
        # No stdout output: yt-dlp progress lines carry the URL and the
        # video title (file name) — they would land in the Actions run log.
        'quiet': True,
        'noprogress': True,
        'retries': 3 if quick else 10,
        'extractor_retries': 1 if quick else 3,
        'fragment_retries': 3 if quick else 10,
        'concurrent_fragment_downloads': 8,
        'http_chunk_size': 10 * 1024 * 1024,
        'buffersize': 1024 * 1024,
        'socket_timeout': 30,
        'geo_bypass': True,
        'http_headers': {
            'User-Agent': BROWSER_UA,
            'Accept-Language': 'en-US,en;q=0.9',
            'Referer': _page_origin(url) + "/",
        },
    }
    if USER_COOKIES_FILE and os.path.exists(USER_COOKIES_FILE):
        ydl_opts['cookiefile'] = USER_COOKIES_FILE
    if USER_PROXY:
        ydl_opts['proxy'] = USER_PROXY
    _ea = {}
    if player_clients:
        _ea['youtube'] = {'player_client': list(player_clients)}
    if POT_SERVER_HOME:
        _ea['youtubepot-bgutilscript'] = {'server_home': POT_SERVER_HOME}
    if _ea:
        ydl_opts['extractor_args'] = _ea
    if use_impersonate:
        try:
            from yt_dlp.networking.impersonate import ImpersonateTarget
            ydl_opts['impersonate'] = ImpersonateTarget.from_str('chrome')
        except Exception:
            ydl_opts['impersonate'] = 'chrome'

    def _run_once(opts):
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if info is not None and 'entries' in info and info['entries']:
                info = info['entries'][0]
            fname = None
            if info is not None:
                try: fname = ydl.prepare_filename(info)
                except Exception: fname = None
            if fname and os.path.exists(fname):
                return fname
            merged = (fname.rsplit('.', 1)[0] + '.mp4') if fname else None
            if merged and os.path.exists(merged):
                return merged
            return _pick_new_file(output_dir, before)
    # Fallback chain for one ladder rung: a broken impersonation setup
    # (curl-cffi missing the chrome target) retries plain, and a file
    # name that is too long retries with the short video-ID filename.
    # Either failure must not waste a rung whose client was working.
    _opts = ydl_opts
    _err = None
    for _ in range(3):
        try:
            return _run_once(_opts)
        except Exception as _e:
            _err = _e
            _msg = str(_e).lower()
            if _opts.get('impersonate') and 'impersonate' in _msg:
                _opts = dict(_opts)
                _opts.pop('impersonate', None)
                continue
            if ('file name too long' in _msg or 'errno 36' in _msg) and '%(id)s' not in str(_opts.get('outtmpl')):
                _opts = dict(_opts)
                _opts['outtmpl'] = os.path.join(output_dir, "%(id)s.%(ext)s")
                continue
            raise
    raise _err

_YTDLP_UPDATE_TASK = None

async def _ensure_latest_ytdlp():
    """One-time: upgrade yt-dlp, which carries the newest extractor fixes
    (the workflow file itself cannot be updated by the GitHub App, so this
    happens at runtime instead). Runs as a shared task: the worker
    pre-starts it so the wait overlaps other work, and download attempts
    simply await the same task."""
    global _YTDLP_UPDATE_TASK
    if _YTDLP_UPDATE_TASK is None:
        _YTDLP_UPDATE_TASK = asyncio.ensure_future(_update_ytdlp_impl())
    await _YTDLP_UPDATE_TASK

async def _update_ytdlp_impl():
    try:
        add_log("Updating yt-dlp (extractor fixes)...")
        def _pip(pkgs):
            return subprocess.run(
                [sys.executable, "-m", "pip", "install", "-q", "-U"] + pkgs,
                capture_output=True, text=True, timeout=240)
        # NOTE: "yt-dlp-nightly-builds" is NOT a PyPI package (it is the
        # GitHub repo for nightly binaries), so pip-installing that name
        # always failed and the code silently fell back to stable every
        # run -- nightly extractor fixes never arrived. The correct pip
        # nightly is --pre "yt-dlp[default]".
        res = await asyncio.to_thread(_pip, ["--pre", "yt-dlp[default]"])
        if res.returncode == 0:
            add_log("yt-dlp updated to the latest nightly build.")
            return
        # Fall back to the latest stable release so the update still
        # happens, without alarm in the log.
        res2 = await asyncio.to_thread(_pip, ["yt-dlp[default]"])
        if res2.returncode == 0:
            add_log("yt-dlp updated to the latest stable release.")
        else:
            add_log("yt-dlp could not be updated in this environment; continuing with the installed version.")
    except Exception as e:
        add_log(f"yt-dlp update skipped: {str(e)[:160]}")

POT_SERVER_HOME = ""
_YT_GOOD_ATTEMPT = None

def _default_run(cmd, cwd=None, timeout=300):
    return subprocess.run(cmd, capture_output=True, text=True, cwd=cwd, timeout=timeout)

def _yt_runtime_setup_blocking(run=None, download=None):
    """Best-effort YouTube runtime setup (runs in a thread). Current yt-dlp
    needs a JS runtime (deno preferred) to unlock YouTube's full format
    list; without one it warns that formats may be missing, which surfaces
    as "Requested format is not available". Also installs the EJS
    challenge scripts and builds the bgutil PO-token provider server when
    node is available. Returns (log_lines, pot_server_home)."""
    import urllib.request
    import zipfile
    run = run or _default_run
    download = download or urllib.request.urlretrieve
    lines = []
    pot_home = ""
    if shutil.which("deno"):
        lines.append("JS runtime: deno already available.")
    else:
        try:
            bin_dir = os.path.join(os.getcwd(), ".deno-bin")
            os.makedirs(bin_dir, exist_ok=True)
            zpath = os.path.join(bin_dir, "deno.zip")
            download("https://github.com/denoland/deno/releases/latest/download/deno-x86_64-unknown-linux-gnu.zip", zpath)
            with zipfile.ZipFile(zpath) as z:
                z.extractall(bin_dir)
            os.chmod(os.path.join(bin_dir, "deno"), 0o755)
            os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
            lines.append("JS runtime: deno installed for this run.")
        except Exception as e:
            lines.append(f"JS runtime: deno install failed ({str(e)[:100]}).")
    if shutil.which("node"):
        lines.append("JS runtime: node available (also enabled for yt-dlp).")
    try:
        res = run([sys.executable, "-m", "pip", "install", "-q", "-U",
                   "yt-dlp-ejs", "bgutil-ytdlp-pot-provider"], timeout=300)
        if res.returncode == 0:
            lines.append("Installed yt-dlp challenge scripts + PO-token plugin.")
        else:
            lines.append("Challenge scripts / PO-token plugin install failed (continuing without).")
    except Exception as e:
        lines.append(f"Plugin install skipped: {str(e)[:100]}")
    try:
        # Drop the stale 1.3.1 clone if it is still around: yt-dlp's PO
        # plugin auto-discovers ~/bgutil-ytdlp-pot-provider, so a leftover
        # old server would be used even after the pin moved on.
        _old_root = os.path.join(os.path.expanduser("~"), "bgutil-ytdlp-pot-provider")
        if os.path.isdir(_old_root):
            try:
                shutil.rmtree(_old_root, ignore_errors=True)
                lines.append("PO-token provider: removed stale bgutil 1.3.1 clone.")
            except Exception:
                pass
        # bgutil 2.0.2 (2026-10-07) -- 1.3.1/1.3.2 are affected by
        # GHSA-qpv9-8xfj-xx9m (high); 2.0.0 was the first patched release.
        root = os.path.join(os.path.expanduser("~"), "bgutil-ytdlp-pot-provider-2.0.2")
        main_js = os.path.join(root, "server", "build", "main.js")
        if os.path.exists(main_js):
            pot_home = root
        elif shutil.which("node") and shutil.which("npm") and shutil.which("git"):
            if not os.path.isdir(root):
                run(["git", "clone", "--depth", "1", "--branch", "2.0.2",
                     "https://github.com/Brainicism/bgutil-ytdlp-pot-provider.git", root], timeout=300)
            srv = os.path.join(root, "server")
            if os.path.isdir(srv):
                run(["npm", "ci", "--no-audit", "--no-fund"], cwd=srv, timeout=600)
                run(["npx", "tsc"], cwd=srv, timeout=600)
            if os.path.exists(main_js):
                pot_home = root
                lines.append("PO-token provider: server built and ready (bgutil 2.0.2).")
            else:
                lines.append("PO-token provider: server build did not complete (continuing without it).")
    except Exception as e:
        lines.append(f"PO-token setup skipped: {str(e)[:100]}")
    return lines, pot_home

_YT_RUNTIME_TASK = None

async def _ensure_youtube_runtime():
    global _YT_RUNTIME_TASK
    if _YT_RUNTIME_TASK is None:
        _YT_RUNTIME_TASK = asyncio.ensure_future(_youtube_runtime_impl())
    await _YT_RUNTIME_TASK

async def _youtube_runtime_impl():
    global POT_SERVER_HOME
    try:
        add_log("Setting up YouTube runtime (JS runtime + PO-token provider)...")
        lines, pot_home = await asyncio.to_thread(_yt_runtime_setup_blocking)
        for ln in lines:
            add_log(ln)
        if pot_home:
            POT_SERVER_HOME = pot_home
        try:
            import yt_dlp.version as _v
            add_log(f"yt-dlp version: {_v.__version__} (Python {sys.version_info[0]}.{sys.version_info[1]})")
            try:
                _parts = tuple(int(x) for x in str(_v.__version__).split(".")[:3])
            except Exception:
                _parts = (0, 0, 0)
            if _parts and _parts < (2026, 11, 23):
                add_log("WARNING: this yt-dlp predates 2026.11.23, which fixed YouTube returning no formats. "
                        "yt-dlp now needs Python 3.11+; the startup Python switch did not happen, so formats may come back empty.")
        except Exception:
            pass
    except Exception as e:
        add_log(f"YouTube runtime setup skipped: {str(e)[:140]}")

def _downloaded_video_height_blocking(file_path):
    """ffprobe height only, for the YouTube quality guard. Returns 0 when
    the height cannot be read (never the 720 default get_video_metadata
    uses), so an unreadable file is never mistaken for HD."""
    try:
        res = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=height", "-of", "csv=p=0", file_path],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=30)
        v = (res.stdout or "").strip().splitlines()
        return int(v[0]) if v and v[0].strip().isdigit() else 0
    except Exception:
        return 0


def _strip_audio_blocking(file_path):
    """Extract the audio track from a combined (video+audio) file without
    re-encoding, for YouTube Audio Only mode. Some videos serve NO
    audio-only stream at all -- only combined formats -- so downloading
    "bestaudio" falls back to a whole video file. Returns the new
    audio-only path, or None on failure (caller keeps the original)."""
    try:
        res = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "a:0",
             "-show_entries", "stream=codec_name", "-of", "csv=p=0", file_path],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, timeout=30)
        _c = (res.stdout or "").strip().splitlines()
        codec = _c[0].strip().lower() if _c else ""
    except Exception:
        codec = ""
    ext = {"aac": "m4a", "opus": "opus", "mp3": "mp3",
           "vorbis": "ogg", "flac": "flac"}.get(codec, "m4a")
    out = os.path.splitext(file_path)[0] + f".audio.{ext}"
    try:
        r = subprocess.run(["ffmpeg", "-y", "-i", file_path, "-vn", "-c:a", "copy", out],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=600)
        if r.returncode == 0 and os.path.exists(out) and os.path.getsize(out) > 1000:
            try: os.remove(file_path)
            except Exception: pass
            return out
    except Exception:
        pass
    return None


def _probe_youtube_formats_blocking(url, clients):
    """Info-only probe used after a failed YouTube download: reports how
    many formats YouTube actually returned for one player client."""
    import yt_dlp
    _ea = {'youtube': {'player_client': list(clients)}}
    if POT_SERVER_HOME:
        _ea['youtubepot-bgutilscript'] = {'server_home': POT_SERVER_HOME}
    opts = {'quiet': True, 'no_warnings': True, 'skip_download': True,
            'ignore_no_formats_error': True,
            'extractor_args': _ea, 'js_runtimes': {'deno': {}, 'node': {}}}
    if USER_COOKIES_FILE and os.path.exists(USER_COOKIES_FILE):
        opts['cookiefile'] = USER_COOKIES_FILE
    if USER_PROXY:
        opts['proxy'] = USER_PROXY
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    fmts = (info or {}).get('formats') or []
    def has(f, k):
        return f.get(k) not in (None, 'none')
    va = sum(1 for f in fmts if has(f, 'vcodec') and has(f, 'acodec'))
    vo = sum(1 for f in fmts if has(f, 'vcodec') and not has(f, 'acodec'))
    ao = sum(1 for f in fmts if has(f, 'acodec') and not has(f, 'vcodec'))
    max_h = max((f.get('height') or 0 for f in fmts), default=0)
    sample = ", ".join(f"{f.get('format_id')}/{f.get('ext')}/{f.get('height') or '?'}p" for f in fmts[:6])
    return f"client={'+'.join(clients)}: formats={len(fmts)} (video+audio={va}, video-only={vo}, audio-only={ao}, max_height={max_h}p) sample: {sample}"

async def _attempt_ytdlp(url, output_dir, yt_audio_only=False):
    await set_progress("download", 0.0, "Preparing downloader...")
    await _ensure_latest_ytdlp()
    loop = asyncio.get_running_loop()
    host = (urlparse(url).netloc or "").lower()
    is_youtube = "youtube" in host or "youtu.be" in host
    if is_youtube:
        await _ensure_youtube_runtime()
        # With cookies supplied, yt-dlp's default authenticated client set
        # includes player variants that currently answer "The page needs to
        # be reloaded", so walk a ladder of other player clients. The
        # format selector ends with a catch-all so any returned format at
        # all can still be downloaded.
        # Audio-first: bestaudio when it exists; otherwise the smallest
        # usable combined format (<=480p) -- never a 1080p video just for
        # its audio track. Plain "best" stays as the last resort.
        yt_fmt = "bestaudio/best[height<=480]/best" if yt_audio_only else "bestvideo*+bestaudio/best/best*"
        if yt_audio_only:
            add_log("YouTube Audio Only: downloading the audio stream only, no conversion.")
            # PO-token clients first: only mweb/web can use the bgutil PO
            # token, and YouTube's datacenter-IP bot wall ("Sign in to
            # confirm you're not a bot") rejects the token-less Android/iOS
            # clients first. "bestaudio/best" falls back to a combined
            # format when a client returns no audio-only format at all.
            attempts = [
                (False, ["mweb"], yt_fmt),
                (True, ["web"], yt_fmt),
                (False, ["android"], yt_fmt),
                (False, ["android_vr"], yt_fmt),
                (False, ["ios"], yt_fmt),
                (False, ["web_safari"], yt_fmt),
                (False, ["web_creator"], yt_fmt),
                (False, ["tv"], yt_fmt),
            ]
        else:
            # VIDEO: high-resolution clients first. android_vr used to go
            # first, but YouTube now often answers it with SABR-only
            # streams (only the 360p pre-muxed format), and the tool then
            # remembered android_vr as the "good" client, locking every
            # later link to ~360p. tv_downgraded / web_embedded / mweb
            # return the full DASH range (up to 1080p/4K); android_vr is
            # kept only as the last fallback.
            attempts = [
                (False, ["tv_downgraded"], yt_fmt),
                (False, ["web_embedded"], yt_fmt),
                (False, ["mweb"], yt_fmt),
                (False, ["web_creator"], yt_fmt),
                (False, ["visionos"], yt_fmt),
                (False, ["ios"], yt_fmt),
                (False, ["android"], yt_fmt),
                (False, ["web_safari"], yt_fmt),
                (True, ["web"], yt_fmt),
                (False, ["android_vr"], yt_fmt),
            ]
        # The client that worked last time goes first - but ONLY for
        # audio. For video, remembering a client is exactly what locked
        # in 360p: a low-res success is not a "good" client.
        if yt_audio_only and _YT_GOOD_ATTEMPT is not None:
            attempts.sort(key=lambda a: 0 if (a[0], a[1]) == _YT_GOOD_ATTEMPT else 1)
        add_log("YouTube link: trying several player clients until one works...")
    elif _is_known_video_page(url):
        # Bot-protected streaming sites work better WITH browser impersonation.
        attempts = [(True, None, None), (False, None, None)]
    else:
        # Sites that already work keep the plain attempt first.
        attempts = [(False, None, None), (True, None, None)]
    await set_progress("download", 0.0, "Contacting site / extracting info...")
    last_err = None
    best_res, best_height, best_label = None, 0, ""
    audio_fallback = None  # yt_audio: first combined file found, if no client gives audio-only
    low_res_tries = 0  # cap: don't re-download a whole video 10x if YouTube is SABR-only everywhere
    for att_i, (use_imp, clients, fmt) in enumerate(attempts):
        if CANCEL_REQUESTED: return None
        label = f"client={'+'.join(clients) if clients else 'default'}, impersonate={'on' if use_imp else 'off'}"
        try:
            res = await asyncio.to_thread(
                _ytdlp_download_once, url, output_dir, loop, use_imp, clients, fmt,
                att_i < len(attempts) - 1)
            if res and os.path.exists(res):
                if is_youtube and yt_audio_only:
                    # A combined video file is NOT audio-only: keep it as
                    # fallback and keep trying clients for a true
                    # audio-only stream (ffprobe height 0 = no video).
                    h0 = await asyncio.to_thread(_downloaded_video_height_blocking, res)
                    if h0 == 0:
                        globals()["_YT_GOOD_ATTEMPT"] = (use_imp, clients)
                        add_log(f"yt-dlp succeeded ({label}) -- audio-only.")
                        return res
                    add_log(f"yt-dlp succeeded ({label}) but the file is a combined video ({h0}p) -- trying the next client for audio-only...")
                    if audio_fallback is None:
                        # Move it aside first: every rung downloads to the
                        # same "%(title).60s.%(ext)s" path, so a later
                        # combined success would overwrite this file -- and
                        # the os.remove(res) below would delete it.
                        _fb_base, _fb_ext = os.path.splitext(res)
                        audio_fallback = _fb_base + ".combined" + _fb_ext
                        try:
                            os.replace(res, audio_fallback)
                        except Exception:
                            audio_fallback = res
                    elif os.path.abspath(res) != os.path.abspath(audio_fallback):
                        try: os.remove(res)
                        except Exception: pass
                    continue
                if is_youtube and not yt_audio_only:
                    h = await asyncio.to_thread(_downloaded_video_height_blocking, res)
                    add_log(f"yt-dlp succeeded ({label}) — video height {h}p.")
                    if h == 0 or h >= 720:
                        return res
                    # Low-res only from this client: keep it as fallback
                    # and try the next client for HD instead of stopping.
                    add_log(f"Only {h}p from {label} — trying the next client for higher quality...")
                    low_res_tries += 1
                    if h > best_height:
                        if best_res and os.path.exists(best_res) and os.path.abspath(best_res) != os.path.abspath(res):
                            try: os.remove(best_res)
                            except Exception: pass
                        best_res, best_height, best_label = res, h, label
                    elif os.path.abspath(res) != os.path.abspath(best_res):
                        try: os.remove(res)
                        except Exception: pass
                    if low_res_tries >= 3:
                        add_log("Three clients gave low resolution only — keeping the best found instead of re-downloading.")
                        break
                    continue
                add_log(f"yt-dlp succeeded ({label}).")
                return res
        except Exception as e:
            last_err = e
            _note_download_error(e, overwrite=True)
            add_log(f"yt-dlp attempt ({label}) failed: {str(e)[:220]}")
    if is_youtube and yt_audio_only and audio_fallback and os.path.exists(audio_fallback):
        add_log("No client gave an audio-only stream -- extracting the audio track from the combined file...")
        stripped = await asyncio.to_thread(_strip_audio_blocking, audio_fallback)
        if stripped and os.path.exists(stripped):
            add_log("Audio track extracted -- uploading audio only.")
            return stripped
        add_log("Audio extraction failed -- uploading the combined file as-is.")
        return audio_fallback
    if best_res and os.path.exists(best_res):
        add_log(f"No client gave HD for this link — keeping the best found ({best_height}p, {best_label}).")
        return best_res
    if last_err:
        add_log(f"yt-dlp error: {str(last_err)[:220]}")
        if is_youtube:
            if not (USER_COOKIES_FILE and os.path.exists(USER_COOKIES_FILE)):
                add_log("YouTube blocks datacenter IPs (GitHub Actions) without a signed-in session. If this keeps failing, paste fresh cookies in the dashboard: private window -> sign in to YouTube -> export youtube.com cookies -> close that window without using it again.")
            # Show what YouTube actually returned, so the next fix targets
            # facts instead of guesses.
            for probe_clients in (["tv_downgraded"], ["web_embedded"]):
                try:
                    summary = await asyncio.to_thread(_probe_youtube_formats_blocking, url, probe_clients)
                    add_log(f"Format probe: {summary}")
                except Exception as pe:
                    add_log(f"Format probe (client={'+'.join(probe_clients)}) failed: {str(pe)[:200]}")
    return None

async def _attempt_page_streams(url, output_dir):
    """Fallback for video pages whose extractor fails: read the page like a
    browser, pull the HLS / MP4 stream URLs the player itself uses, and
    download those."""
    try:
        add_log("Trying page-stream fallback (looking for HLS/MP4 in the page)...")
        headers = {
            'User-Agent': BROWSER_UA,
            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'Accept-Language': 'en-US,en;q=0.9',
            'Referer': 'https://www.google.com/',
        }

        def fetch_page():
            _h = dict(headers)
            _ck = _cookie_header_for(url)
            if _ck:
                _h['Cookie'] = _ck
            if USER_PROXY:
                try:
                    s = cffi_requests.Session(impersonate="chrome124", proxies={"http": USER_PROXY, "https": USER_PROXY})
                except Exception:
                    s = cffi_requests.Session(impersonate="chrome124")
            else:
                s = cffi_requests.Session(impersonate="chrome124")
            try:
                r = s.get(url, headers=_h, allow_redirects=True, timeout=30)
                r.raise_for_status()
                return r.text
            finally:
                s.close()

        html = await asyncio.to_thread(fetch_page)
        if not html:
            return None
        text = html.replace("\\/", "/").replace("\\u0026", "&").replace("&amp;", "&")
        text = re.sub(r'\\u([0-9a-fA-F]{4})', lambda m: chr(int(m.group(1), 16)), text)

        def uniq(seq):
            out = []
            for x in seq:
                if x not in out: out.append(x)
            return out

        m3u8s = uniq(re.findall(r'https?://[^\s"\'\\<>]+?\.m3u8(?:\?[^\s"\'\\<>]*)?', text))
        mp4s = [u for u in uniq(re.findall(r'https?://[^\s"\'\\<>]+?\.mp4(?:\?[^\s"\'\\<>]*)?', text))
                if not any(k in u.lower() for k in ("thumb", "preview", "trailer", "sample", "poster"))]

        loop = asyncio.get_running_loop()
        if m3u8s:
            stream = next((u for u in m3u8s if 'master' in u.lower()), m3u8s[0])
            add_log("Found an HLS stream in the page, downloading it...")
            try:
                res = await asyncio.to_thread(_ytdlp_download_once, stream, output_dir, loop, False)
                if res and os.path.exists(res):
                    return res
            except Exception as e:
                add_log(f"HLS stream download failed: {str(e)[:200]}")
        if mp4s:
            def qscore(u):
                m = re.search(r'(2160|1440|1080|720|480|360|240)p?', u)
                return int(m.group(1)) if m else 0
            mp4s.sort(key=qscore, reverse=True)
            add_log("Found a direct MP4 stream in the page, downloading it...")
            try:
                res = await asyncio.to_thread(
                    _direct_download_once, mp4s[0], output_dir, loop, url, 60)
                if res and os.path.exists(res):
                    return res
            except Exception as e:
                add_log(f"Page MP4 download failed: {str(e)[:200]}")
        add_log("Page-stream fallback: nothing could be downloaded from the page.")
    except Exception as e:
        _note_download_error(e)
        add_log(f"Page-stream fallback failed: {str(e)[:200]}")
    return None


def _dir_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for f in files:
            try: total += os.path.getsize(os.path.join(root, f))
            except Exception: pass
    return total

async def _watch_download_size(size_fn, label_prefix):
    """Mirror a growing download size onto the download stage, for
    downloaders that expose no progress callbacks (Mega, Google Drive)."""
    last_mb = -1.0
    while not CANCEL_REQUESTED:
        try:
            mb = size_fn() / (1024 * 1024)
        except Exception:
            mb = 0.0
        if abs(mb - last_mb) >= 0.5:
            last_mb = mb
            cur = STATE["stages"]["download"]["percent"]
            await set_progress("download", cur, f"{label_prefix}: {mb:.1f} MB downloaded...")
        await asyncio.sleep(1.0)

async def download_file_with_progress(url, output_dir="downloads", yt_audio_only=False):
    global CANCEL_REQUESTED, LAST_DOWNLOAD_ERROR
    LAST_DOWNLOAD_ERROR = ""
    os.makedirs(output_dir, exist_ok=True)
    domain = urlparse(url).netloc
    
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36',
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
        'Referer': f"https://{domain}/"
    }

    if "mega.nz" in url or "mega.co.nz" in url:
        add_log("☁️ Mega.nz link detected...")
        try:
            from mega import Mega
            mega = Mega()
            m = mega.login()
            await set_progress("download", 0.0, "Downloading from Mega: 0.0 MB downloaded...")
            watcher = asyncio.ensure_future(_watch_download_size(lambda: _dir_size(output_dir), "Downloading from Mega"))
            try:
                return await asyncio.to_thread(m.download_url, url, dest_path=output_dir)
            finally:
                watcher.cancel()
        except Exception as e: add_log(f"❌ Mega download failed: {e}", True)

    if "drive.google.com" in url:
        add_log("☁️ Google Drive link detected...")
        try:
            import gdown
            output_file = os.path.join(output_dir, "gdrive_file")
            await set_progress("download", 0.0, "Downloading from Google Drive: 0.0 MB downloaded...")
            watcher = asyncio.ensure_future(_watch_download_size(
                lambda: os.path.getsize(output_file) if os.path.exists(output_file) else 0,
                "Downloading from Google Drive"))
            try:
                res = await asyncio.to_thread(gdown.download, url, output_file, quiet=False, fuzzy=True)
            finally:
                watcher.cancel()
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

    loop = asyncio.get_running_loop()

    async def attempt_direct():
        try:
            add_log("Attempting direct stream download...")
            res = await asyncio.to_thread(_direct_download_once, url, output_dir, loop, None, 60)
            if res and os.path.exists(res): return res
        except Exception as e:
            _note_download_error(e)
        return None

    if _is_known_video_page(url):
        # Video pages: the direct attempt only fetches an HTML page, so the
        # extractor goes first, then the page-stream fallback, and direct
        # download is the last resort.
        add_log("Video page detected - using yt-dlp extractor first...")
        res = await _attempt_ytdlp(url, output_dir, yt_audio_only=yt_audio_only)
        if res: return res
        res = await _attempt_page_streams(url, output_dir)
        if res: return res
        res = await attempt_direct()
        if res: return res
    elif _is_direct_file_url(url):
        res = await attempt_direct()
        if res: return res
        res = await _attempt_ytdlp(url, output_dir, yt_audio_only=yt_audio_only)
        if res: return res
    else:
        res = await attempt_direct()
        if res: return res
        add_log("Switching to yt-dlp extractor...")
        res = await _attempt_ytdlp(url, output_dir, yt_audio_only=yt_audio_only)
        if res: return res
        res = await _attempt_page_streams(url, output_dir)
        if res: return res
        res = await attempt_direct()
        if res: return res

    _detail = LAST_DOWNLOAD_ERROR.strip()
    _msg = f"Download failed for this link ({_url_host(url)})"
    if _detail:
        _msg += f": {_detail[:300]}"
    add_log(_msg, True)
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
        # -v1900m, NOT -v2g: 7z counts g as 1024 MB, so -v2g makes
        # 2048 MB parts -- over Telegram's 2000 MB limit, upload fails.
        subprocess.run(["7z", "a", "-v1900m", zip_output, file_path], stdout=subprocess.DEVNULL)
        part_files = sorted(glob.glob(os.path.join(base_dir, f"{file_name}.7z.*")))
        return part_files if part_files else [zip_output], "SPLIT_ZIP"

# ----------------- Background Worker -----------------

async def background_worker(api_id, api_hash, bot_token, chat_id, urls, auto_shutdown, upload_mode, video_quality, audio_quality, cookies_text="", proxy_url="", feature_quality="144", adv_video_height="", adv_video_bitrate="", adv_audio_bitrate=""):
    """Pipeline worker: a producer task downloads + converts the next files in
    the background while the main task uploads the finished ones to Telegram,
    so the three stages overlap instead of running strictly one-by-one."""
    global CANCEL_REQUESTED
    CANCEL_REQUESTED = False
    STATE["is_running"] = True
    STATE["total_urls"] = len(urls)
    STATE["percent"] = 0.0
    STATE["task_label"] = f"Overall: 0/{len(urls)} completed"
    STATE["stages"] = {
        "download": {"percent": 0.0, "label": "Download/Convert: Idle"},
        "upload": {"percent": 0.0, "label": "Upload: Idle"},
    }
    await broadcast({"type": "status_change", "is_running": True})

    # Per-session options for sites that need sign-in cookies or block the
    # runner IP. Values are never logged and the cookies file is deleted
    # when the run ends.
    global USER_COOKIES_FILE, USER_PROXY
    USER_COOKIES_FILE = ""
    USER_PROXY = proxy_url.strip() if proxy_url else ""
    if cookies_text and cookies_text.strip():
        try:
            _ck_path = os.path.abspath("session_cookies.txt")
            Path(_ck_path).write_text(cookies_text.strip() + "\n", encoding="utf-8")
            USER_COOKIES_FILE = _ck_path
            add_log("Session cookies loaded (used only for this run).")
        except Exception:
            USER_COOKIES_FILE = ""
    if USER_PROXY:
        add_log("Proxy enabled for downloads in this run.")

    # Pre-start one-time setup in the background so it overlaps the first
    # downloads/uploads instead of blocking the first yt-dlp attempt.
    asyncio.ensure_future(_ensure_latest_ytdlp())
    if any("youtube" in u.lower() or "youtu.be" in u.lower() for u in urls):
        asyncio.ensure_future(_ensure_youtube_runtime())

    prepared_queue = asyncio.Queue(maxsize=2)

    # Overall progress: each item scores 0.5 once prepared (downloaded +
    # converted) and 1.0 once its upload finished or it failed, so the top
    # bar reflects the whole run instead of mirroring one stage.
    item_scores = {}

    async def bump_overall(idx, score):
        item_scores[idx] = max(item_scores.get(idx, 0.0), score)
        pct = round(sum(item_scores.values()) / len(urls) * 100, 1) if urls else 100.0
        done = sum(1 for v in item_scores.values() if v >= 1.0)
        await set_overall_progress(pct, f"Overall: {done}/{len(urls)} completed")

    async def put_prepared(item):
        """Queue a prepared item; bail out (and clean it) if cancelled."""
        while True:
            if CANCEL_REQUESTED and item is not None:
                if item and item.get("download_dir") and os.path.exists(item["download_dir"]):
                    shutil.rmtree(item["download_dir"], ignore_errors=True)
                return False
            try:
                await asyncio.wait_for(prepared_queue.put(item), timeout=0.5)
                return True
            except asyncio.TimeoutError:
                continue

    async def prepare_item(idx, url):
        download_dir = f"temp_task_{idx}"
        os.makedirs(download_dir, exist_ok=True)
        try:
            add_log(f"\n==========================================")
            add_log(f"Preparing ({idx}/{len(urls)}): {url}")
            add_log(f"==========================================")
            await set_progress("download", 0.0, f"Starting download ({idx}/{len(urls)})...")
            _is_yt_link = "youtube.com" in url.lower() or "youtu.be" in url.lower()
            if upload_mode == "yt_audio" and not _is_yt_link:
                add_log("❌ YouTube Audio Only mode works only for YouTube links — skipping this link.", True)
                return {"idx": idx, "url": url, "error": "not_youtube", "download_dir": download_dir}
            # MP3 mode on YouTube: fetch the audio-only stream first
            # (Opus/AAC, a few MB) and convert that to MP3 -- downloading
            # the whole video just to strip its audio wastes GBs and time.
            # convert_to_mp3 already handles audio-only input (ffmpeg -vn).
            _audio_only_first = upload_mode in ("yt_audio", "audio") and _is_yt_link
            raw_file = await download_file_with_progress(url, output_dir=download_dir, yt_audio_only=_audio_only_first)
            if not raw_file and upload_mode == "audio" and _is_yt_link and not CANCEL_REQUESTED:
                add_log("Audio-only download failed -- falling back to full video download for MP3...")
                raw_file = await download_file_with_progress(url, output_dir=download_dir, yt_audio_only=False)
            if CANCEL_REQUESTED:
                return {"idx": idx, "url": url, "error": "cancelled", "download_dir": download_dir}
            if not raw_file or not os.path.exists(raw_file):
                return {"idx": idx, "url": url, "error": "download", "download_dir": download_dir}

            if is_media_file(raw_file):
                if upload_mode == "audio":
                    _aq = audio_quality
                    _custom_abr = _clamp_int(adv_audio_bitrate, 8, 320)
                    if _custom_abr:
                        _aq = f"{_custom_abr}k"
                    raw_file = await convert_to_mp3(raw_file, _aq)
                elif upload_mode == "video" and video_quality != "original":
                    _target_h = _clamp_int(adv_video_height, 144, 2160)
                    raw_file = await convert_video_resolution(
                        raw_file, _target_h if _target_h else video_quality,
                        video_bitrate=adv_video_bitrate, audio_bitrate=adv_audio_bitrate)
                elif upload_mode == "feature":
                    raw_file = await convert_to_3gp(raw_file, feature_quality)
            if CANCEL_REQUESTED:
                return {"idx": idx, "url": url, "error": "cancelled", "download_dir": download_dir}

            raw_size_mb = os.path.getsize(raw_file) / (1024 * 1024)
            add_log(f"File Ready: {os.path.basename(raw_file)} ({raw_size_mb:.2f} MB)")

            await asyncio.to_thread(modify_file_metadata, raw_file)
            files_to_upload, mode = await asyncio.to_thread(process_large_file, raw_file)
            _ready_name = os.path.basename(raw_file)
            if len(_ready_name) > 48:
                _ready_name = _ready_name[:48] + "..."
            await set_progress("download", 100.0, f"Ready ({idx}/{len(urls)}): {_ready_name}")
            return {
                "idx": idx, "url": url, "error": None,
                "download_dir": download_dir,
                "files_to_upload": files_to_upload, "mode": mode,
            }
        except Exception as ex:
            add_log(f"Task stopped/failed while preparing: {str(ex)}", is_error=True)
            return {"idx": idx, "url": url, "error": "exception", "download_dir": download_dir}

    async def producer():
        try:
            for idx, url in enumerate(urls, 1):
                if CANCEL_REQUESTED:
                    break
                if idx > 1:
                    add_log("Cooldown delay (1s)...")
                    await asyncio.sleep(1)
                if CANCEL_REQUESTED:
                    break
                item = await prepare_item(idx, url)
                if not item.get("error"):
                    await bump_overall(idx, 0.5)
                if not await put_prepared(item):
                    break
        finally:
            await put_prepared(None)

    async def upload_item(app_tg, item):
        files_to_upload = item["files_to_upload"]
        mode = item["mode"]
        for p_idx, f_path in enumerate(files_to_upload, 1):
            if CANCEL_REQUESTED: break
            p_size_mb = os.path.getsize(f_path) / (1024 * 1024)
            fname = os.path.basename(f_path)
            add_log(f"Uploading ({p_idx}/{len(files_to_upload)}): {fname}")

            last_pct = [0]
            async def progress_cb(current, total):
                if CANCEL_REQUESTED: raise Exception("Cancelled by user")
                pct = (current / total) * 100 if total else 0
                if pct - last_pct[0] >= 1 or pct >= 100:
                    last_pct[0] = pct
                    await set_progress(
                        "upload", pct,
                        f"Uploading ({p_idx}/{len(files_to_upload)}): {pct:.1f}% ({current//(1024*1024)}/{total//(1024*1024)} MB)")

            caption = f"<b>File:</b> <code>{fname}</code>\n<b>Size:</b> {p_size_mb:.2f} MB"
            if mode != "SINGLE": caption += f"\n<b>Part:</b> {p_idx}/{len(files_to_upload)}"

            ext = os.path.splitext(f_path)[1].lower()
            if upload_mode in ("audio", "yt_audio") or ext == ".mp3":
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

            add_log(f"Upload completed: {fname}")

    app_tg = None
    ok_count = 0
    fail_count = 0
    producer_task = asyncio.create_task(producer())
    try:
        from pyrogram import Client
        app_tg = Client("web_uploader_session", api_id=int(api_id), api_hash=api_hash, bot_token=bot_token, in_memory=True)
        await app_tg.start()

        finished = 0
        while finished < len(urls):
            item = await prepared_queue.get()
            if item is None:
                break
            finished += 1
            STATE["current_url_index"] = item["idx"]
            if item.get("error"):
                fail_count += 1
                await bump_overall(item["idx"], 1.0)
                if item["error"] == "download":
                    add_log("Failed to download file!", True)
                if item.get("download_dir") and os.path.exists(item["download_dir"]):
                    shutil.rmtree(item["download_dir"], ignore_errors=True)
                if CANCEL_REQUESTED:
                    break
                continue
            try:
                await upload_item(app_tg, item)
                ok_count += 1
            except Exception as ex:
                fail_count += 1
                add_log(f"Upload failed: {str(ex)}", is_error=True)
            finally:
                await bump_overall(item["idx"], 1.0)
                if os.path.exists(item["download_dir"]):
                    shutil.rmtree(item["download_dir"], ignore_errors=True)
                    add_log("Cleaned local storage.")
            if CANCEL_REQUESTED:
                break

        if not CANCEL_REQUESTED:
            if fail_count == 0 and ok_count > 0:
                add_log("All URLs processed and uploaded successfully!")
            elif ok_count > 0:
                add_log(f"Finished: {ok_count} uploaded, {fail_count} failed.")
            else:
                add_log(f"Finished: nothing was uploaded - all {fail_count} item(s) failed.", True)
    except Exception as e:
        add_log(f"System error: {str(e)}", is_error=True)
    finally:
        # Let the producer wind down (it checks the cancel flag inside every
        # stage), then clean anything still waiting in the queue.
        try:
            await asyncio.wait_for(producer_task, timeout=3600)
        except Exception:
            producer_task.cancel()
        while not prepared_queue.empty():
            try:
                leftover = prepared_queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if leftover and leftover.get("download_dir") and os.path.exists(leftover["download_dir"]):
                shutil.rmtree(leftover["download_dir"], ignore_errors=True)
        if USER_COOKIES_FILE and os.path.exists(USER_COOKIES_FILE):
            try: os.remove(USER_COOKIES_FILE)
            except Exception: pass
        globals()["USER_COOKIES_FILE"] = ""
        globals()["USER_PROXY"] = ""
        if app_tg is not None:
            try: await app_tg.stop()
            except Exception: pass
        STATE["is_running"] = False
        STATE["percent"] = 100.0 if not CANCEL_REQUESTED else 0.0
        STATE["task_label"] = "Cancelled" if CANCEL_REQUESTED else ("Completed with errors" if fail_count and not ok_count else "Completed")
        was_cancelled = CANCEL_REQUESTED
        globals()["CANCEL_REQUESTED"] = False
        await broadcast({"type": "status_change", "is_running": False})

        if auto_shutdown and not was_cancelled:
            add_log("Auto-shutdown triggered: Workflow stopping in 10s...")
            for _ in range(10): await asyncio.sleep(1)
            os._exit(0)

@app.post("/api/start")
async def start_task(request: Request):
    require_auth(request)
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
        audio_quality=data.get('audio_quality', '320k'),
        cookies_text=data.get('cookies_text', ''),
        proxy_url=data.get('proxy_url', ''),
        feature_quality=data.get('feature_quality', '144'),
        adv_video_height=data.get('adv_video_height', ''),
        adv_video_bitrate=data.get('adv_video_bitrate', ''),
        adv_audio_bitrate=data.get('adv_audio_bitrate', '')
    ))
    return {"status": "started"}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    _tok = ws.query_params.get("token", "")
    if _tok not in SESSIONS:
        await ws.close(code=4401)
        return
    await ws.accept()
    active_sockets.add(ws)
    await ws.send_json({"type": "init", "state": STATE})
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        active_sockets.discard(ws)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)  # no client IPs in the Actions log
