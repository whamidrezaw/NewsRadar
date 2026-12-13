# NewsRadar v9.3

NewsRadar is an asynchronous Telegram channel aggregator and forwarder built with **Telethon** and **Motor (MongoDB)**. It ingests news and proxy configurations from configured source channels, deduplicates items in MongoDB with a 3-day TTL index, and publishes formatted posts to a target channel with global `FloodWaitError` coordination.

## Core Features

- **Asynchronous DB Worker Pool:** Multi-worker `asyncio.Queue` pipeline isolating MongoDB deduplication from event ingestion.
- **Global Flood Control:** Shared `FloodWaitError` cooldown lock across publishers, with bounded retries and flood-aware remote logging.
- **Safe HTML & Media Handling:** Escapes untrusted text for `parse_mode='html'`, enforces Telegram `1024` / `4096` character limits, and falls back to text-only for non-file media.
- **Dual-Source & Live Ingest:** Supports channels configured in both `NEWS_SOURCES` and `PROXY_SOURCES` without shadowing, plus live ingestion during startup backfill.
- **Keep-Alive Web Server:** Daemon Flask server binding `PORT` (`8080` default) for PaaS health checks.

## Project Structure

- `main.py`: Configuration, `TelegramLogHandler`, `ContentEngine`, `Database`, `PipelineManager`, backfill, and Telethon event handlers.
- `web_server.py`: Lightweight daemon Flask keep-alive server reading `PORT`.
- `requirements.txt`: Pinned Python dependencies.
- `.env.example`: Environment variable template.

## Environment Variables

Copy `.env.example` to `.env` (or configure your PaaS environment variables):

| Variable | Required | Description |
| :--- | :--- | :--- |
| `TELEGRAM_API_ID` | Yes | Telegram Application ID from my.telegram.org (positive integer) |
| `TELEGRAM_API_HASH` | Yes | Telegram Application Hash |
| `STRING_SESSION` | Yes | Pre-authorized Telethon `StringSession` |
| `TARGET_CHANNEL` | Yes | Destination channel numeric ID (e.g. `-100...`) or `@username` |
| `MONGO_URI` | No | MongoDB connection string (default: `mongodb://localhost:27017`) |
| `LOG_CHANNEL_ID` | No | Optional channel ID for `TelegramLogHandler` (`0`/unset disables) |
| `PORT` | No | HTTP port for `web_server.py` (default: `8080`, auto-set by Render/Railway) |
| `NEWS_SOURCES_JSON` | No | Optional JSON object overriding `NEWS_SOURCES` (e.g. `{"-100123":"src"}`) |
| `PROXY_SOURCES_JSON` | No | Optional JSON object overriding `PROXY_SOURCES` (e.g. `{"-100456":"vpn"}`) |

## Local Setup & Running

```bash
pip install -r requirements.txt
python main.py
```

## Cloud Deployment (Render / Railway)

1. Provision a **Web Service** pointing to `NewsRadar-main`.
2. Set the build command to `pip install -r requirements.txt` and start command to `python main.py`.
3. Configure `TELEGRAM_API_ID`, `TELEGRAM_API_HASH`, `STRING_SESSION`, `TARGET_CHANNEL`, and `MONGO_URI`. The platform automatically exports `PORT`, which `web_server.py` binds on `0.0.0.0`.

## License

Distributed under the MIT License.
