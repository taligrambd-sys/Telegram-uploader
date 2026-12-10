# Telegram Uploader — Universal Video & Audio Downloader to Telegram

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/taligrambd-sys/Telegram-uploader?style=social)](https://github.com/taligrambd-sys/Telegram-uploader/stargazers)

Free, open-source universal downloader for Telegram: download videos and
audio from YouTube, Mega, Google Drive, Terabox, direct links and 1000+
sites, convert them if needed, and send files to your Telegram channel
or group — right from a web dashboard. It runs on GitHub Actions with an
ngrok dashboard, so nothing is installed on your own machine and there
is no server to maintain. Perfect for saving videos to Telegram,
converting YouTube to MP3, and sending large videos to a channel without
using your phone's storage or mobile data.

Made by Kaalsoft — join the community: https://t.me/bnteach

> If this tool helps you, please ⭐ star the repo — it helps others
> discover it.

## What it does

- **Modes:** Original, Video, MP3, YouTube Audio, Feature Phone (3GP)
- **Sources:** YouTube, Mega, Google Drive, Terabox, direct video and audio links and HLS streams, plus hundreds of sites via yt-dlp
- **Video:** pick a resolution (144p–1080p); if the source is smaller than
  the pick, the original is kept instead of upscaling
- **Feature Phone:** MPEG-4 video in a 3GP container at 176x144 / 320x240,
  for 2G button phones (e.g. Symphony BL60, itel 5674) that cannot play
  H.264 MP4. 176x144 is about 29 MB per 30 min; the Smallest size option
  is about 20 MB per 30 min.
- **Advanced options:** custom video height, custom video bitrate,
  custom audio bitrate
- **UI:** Material 3 mobile-app style, English / বাংলা / हिन्दी switcher,
  dark-light theme
- **YouTube:** yt-dlp with PO-token support; cookies are pasted per run and
  never saved

## Setup (once)

You need three free accounts: GitHub, ngrok, and Telegram.

### 1. Fork this repo

Fork it to your own GitHub account. (Secrets do **not** come with a fork —
you must add your own in the next step.)

### 2. ngrok: authtoken + a free static domain

1. Create a free account at https://dashboard.ngrok.com and copy your
   authtoken from **Your Authtoken** page.
2. Reserve a free static domain from the **Domains** page
   (e.g. `yourname.ngrok-free.app`). The dashboard link stays the same
   every run because it always uses this domain.

### 3. Add two Secrets to your fork

In your forked repo, go to **Settings → Secrets and variables →
Actions → New repository secret** and add:

| Secret | Value |
| --- | --- |
| `NGROK_AUTHTOKEN` | Your ngrok authtoken |
| `NGROK_DOMAIN` | Your static domain only, e.g. `yourname.ngrok-free.app` — **without** `https://` |

### 4. Telegram credentials (get them once, reuse every run)

- **API ID + API Hash:** https://my.telegram.org → API development tools
- **Bot Token:** talk to [@BotFather](https://t.me/BotFather) on Telegram
  and create a bot
- **Target channel/group:** add your bot as an **admin** of the channel or
  group where files should go, and note its ID (`@mychannel` or
  `-100xxxxxxxxxx`)

## Use (every run)

1. In your fork, open **Actions → Telegram Ultra Fast Uploader → Run
   workflow → Run workflow**. The runner installs Python, ffmpeg, yt-dlp
   and the app by itself — this takes a minute or two.
2. Open your dashboard at `https://<your-ngrok-domain>`. (The workflow
   also prints the link in the run log and the step summary, but GitHub
   masks it as `***` there because the domain is a Secret — you already
   know your own domain, so just open it directly.)
3. **Register once** — the first account created on a run owns it, and
   registration closes after that. Your browser remembers the dashboard
   login and signs you back in automatically on later runs, so you only
   type it once. **On the very first run, open the link and register
   right away, and never share your live link.**
4. In the dashboard, paste your Telegram `api_id`, `api_hash`, bot token
   and target channel/group ID, paste a download link, pick a mode and
   press Start. The file is uploaded to your Telegram channel/group.
5. When you are done, press **Kill** on the dashboard — that stops the
   workflow run.

## Notes

- **Your Telegram credentials are never in this code.** You type them
  once; afterwards they are kept only in your own browser's local
  storage and filled in automatically on later runs. The dashboard
  login is remembered the same way.
- **Download history is not saved in Actions logs.** Download URLs,
  video titles and visitor IPs are not written to the run log, and the
  ngrok URL is masked there. The live dashboard still shows progress
  while a run is live.
- **YouTube bot-wall?** If YouTube refuses downloads, paste fresh
  YouTube cookies in the dashboard (private window → sign in to YouTube
  → export `youtube.com` cookies), or set a Proxy URL through a country
  where the video is available. Cookies are used only for that run.
- **Costs:** GitHub Actions is free for standard runners on public
  repos, so running your own fork costs nothing extra. (On a private
  repo it counts against the 2,000 free minutes/month.)
- Downloading from YouTube and other sources is your own responsibility
  — respect the source site's terms and copyright.

## License

MIT — see `LICENSE`.
