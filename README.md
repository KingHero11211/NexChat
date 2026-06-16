<div align="center">

# ⚡ NexChat

**Production-ready real-time group chat — one server, one URL, zero friction.**

[![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.111%2B-009688?style=for-the-badge&logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![WebSockets](https://img.shields.io/badge/WebSockets-Real--time-6366f1?style=for-the-badge&logo=websocket&logoColor=white)](https://websockets.readthedocs.io)
[![SQLite](https://img.shields.io/badge/SQLite-aiosqlite-003B57?style=for-the-badge&logo=sqlite&logoColor=white)](https://sqlite.org)
[![License](https://img.shields.io/badge/License-MIT-22c55e?style=for-the-badge)](LICENSE)

> Built with **FastAPI + asyncio WebSockets** on the backend and **vanilla HTML/CSS/JS** on the frontend — served entirely from a single port.

</div>

---

## ✨ Features

| Feature | Details |
|---|---|
| 🔴 **Real-time broadcast** | `asyncio.gather()` pushes messages to all room members concurrently |
| 🏠 **Room management** | Create rooms via REST or auto-create on WebSocket join; persisted to SQLite |
| 📜 **Message history** | Last 20 messages replayed on connect; up to 200 via REST |
| 🛡️ **Rate limiting** | 10 messages/minute per user; excess returns a `rate_limit_warning` event |
| 💓 **Heartbeat** | Server pings every 30 s; clients silent for 10 s are disconnected |
| 👻 **Dead-client detection** | Failed broadcasts automatically evict stale connections |
| 🔌 **Auto-reconnect** | Frontend reconnects automatically after unexpected drops |
| 💾 **Persistence** | All messages stored in SQLite via `aiosqlite` |
| 🖥️ **Responsive UI** | Desktop workspace layout + mobile drawer layout included |
| 🌐 **Single-URL serving** | FastAPI serves the frontend statically — one port for everything |

---

## 🚀 Quick Start

### 1 · Clone the repo

```bash
git clone https://github.com/KingHero11211/NexChat.git
cd NexChat
```

### 2 · Install dependencies

```bash
pip install -r requirements.txt
```

### 3 · Run the server

```bash
python -m uvicorn server.main:app --reload --host 0.0.0.0 --port 8000
```

### 4 · Open your browser

```
http://localhost:8000
```

That's it. **Everything** — frontend, REST API, and WebSocket — is served from a single URL. No separate static server needed.

> 💡 The SQLite database (`nexchat.db`) is created automatically on first run. Rooms are persisted and re-hydrated on every restart.

---

## 🗂️ Project Structure

```
NexChat/
│
├── server/                      # Backend (Python / FastAPI)
│   ├── __init__.py
│   ├── main.py                  # FastAPI app, WebSocket endpoint, heartbeat, static serving
│   ├── rooms.py                 # RoomManager — asyncio.Lock, concurrent broadcast
│   ├── rate_limiter.py          # Sliding-window rate limiter (10 msg/min per client)
│   ├── database.py              # aiosqlite layer — init, save_message, get_history
│   └── models.py                # Pydantic schemas (RoomCreate, RoomInfo)
│
├── client/                      # Frontend (HTML / CSS / JS — no build step)
│   ├── index.html               # Landing / join screen
│   ├── chat.html                # Desktop workspace layout
│   └── mobile.html              # Mobile drawer layout
│
├── nexchat.db                   # SQLite database (auto-created)
├── requirements.txt
└── README.md
```

---

## 🏗️ Architecture

```
Browser  ──────────────────────────────────────────────────────────
         GET  /                → index.html  (join screen)
         GET  /chat.html       → chat workspace
         GET  /mobile.html     → mobile layout

         POST /rooms           → create a room
         GET  /rooms           → list rooms + user counts
         GET  /rooms/{r}/history → message history

         WS   /ws/{room}/{username}
              ├─ on connect  → replay last 20 messages
              ├─ on connect  → broadcast "{user} joined"
              ├─ rx message  → rate-check → broadcast → persist
              ├─ rx pong     → update heartbeat timestamp
              └─ on close    → broadcast "{user} left" → cleanup

Server  (FastAPI + uvicorn + asyncio)
         ├─ RoomManager      — asyncio.Lock per room, asyncio.gather broadcasts
         ├─ RateLimiter      — sliding deque window, asyncio.Lock
         └─ Database         — aiosqlite, WAL mode, single nexchat.db
```

---

## 📡 WebSocket Protocol

All messages are JSON objects.

### Client → Server

```jsonc
{ "type": "message", "message": "Hello, world!" }   // chat message
{ "type": "pong" }                                   // heartbeat reply
```

### Server → Client

```jsonc
{ "type": "message",            "username": "alice",  "room": "general", "message": "Hi!",                         "timestamp": "2024-01-15T10:30:00Z" }
{ "type": "system",             "username": "bob",    "room": "general", "message": "bob joined the room",         "timestamp": "..." }
{ "type": "rate_limit_warning", "username": "system", "room": "general", "message": "Slow down! Max 10 msg/min.", "timestamp": "..." }
{ "type": "ping",               "message": "ping",                                                                 "timestamp": "..." }
```

---

## 🔌 REST API

| Method | Endpoint | Body / Params | Description |
|--------|----------|---------------|-------------|
| `POST` | `/rooms` | `{"name": "my-room"}` | Create a named room (idempotent) |
| `GET` | `/rooms` | — | List all rooms with live user counts |
| `GET` | `/rooms/{room}/history` | `?limit=50` (max 200) | Fetch message history |
| `WS` | `/ws/{room}/{username}` | WebSocket upgrade | Join a room in real-time |

Interactive docs (Swagger UI) available at **[http://localhost:8000/docs](http://localhost:8000/docs)**.

---

## ⚙️ Configuration

All tunables are constants at the top of [`server/main.py`](server/main.py):

| Constant | Default | Description |
|---|---|---|
| `PING_INTERVAL` | `30` s | How often the server pings connected clients |
| `PONG_TIMEOUT` | `10` s | Grace period before a non-responding client is evicted |

Rate-limit settings are in [`server/rate_limiter.py`](server/rate_limiter.py):

| Parameter | Default | Description |
|---|---|---|
| `max_messages` | `10` | Messages allowed per window |
| `window_seconds` | `60` | Rolling window duration |

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| **Backend framework** | [FastAPI](https://fastapi.tiangolo.com) |
| **ASGI server** | [Uvicorn](https://www.uvicorn.org) |
| **WebSockets** | Native FastAPI / Starlette WebSocket support |
| **Database** | SQLite via [aiosqlite](https://github.com/omnilib/aiosqlite) |
| **Validation** | [Pydantic v2](https://docs.pydantic.dev) |
| **Frontend** | Vanilla HTML · CSS · JavaScript (no build step) |
| **Styling** | Tailwind CSS (CDN) · Material Symbols |

---

## 📄 License

MIT © [KingHero11211](https://github.com/KingHero11211)
