import asyncio
import json
import os
import secrets
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from app import __version__

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"

# Default 100 GiB per folder limit (exact 100 * 1024^3 bytes)
MAX_FOLDER_BYTES = int(os.getenv("MAX_FOLDER_BYTES", str(100 * 1024 * 1024 * 1024)))
ROOM_TTL_SECONDS = int(os.getenv("ROOM_TTL_SECONDS", "1800"))  # 30 min idle timeout
MAX_ACTIVE_ROOMS = int(os.getenv("MAX_ACTIVE_ROOMS", "500"))
START_TIME = time.time()


def get_ice_servers() -> List[Dict[str, Any]]:
    """Build ICE server list: free public STUN servers + optional custom TURN from env."""
    servers: List[Dict[str, Any]] = [
        {"urls": "stun:stun.l.google.com:19302"},
        {"urls": "stun:stun1.l.google.com:19302"},
        {"urls": "stun:stun2.l.google.com:19302"},
        {"urls": "stun:stun3.l.google.com:19302"},
        {"urls": "stun:stun4.l.google.com:19302"},
        {"urls": "stun:stun.cloudflare.com:3478"},
    ]
    turn_url = os.getenv("TURN_URL", "").strip()
    if turn_url:
        entry: Dict[str, Any] = {"urls": [u.strip() for u in turn_url.split(",") if u.strip()]}
        turn_user = os.getenv("TURN_USER", "").strip()
        turn_pass = os.getenv("TURN_PASS", "").strip()
        if turn_user:
            entry["username"] = turn_user
        if turn_pass:
            entry["credential"] = turn_pass
        servers.append(entry)
    return servers


@dataclass
class TransferRoom:
    code: str
    sender_token: str
    created_at: float = field(default_factory=time.time)
    last_activity: float = field(default_factory=time.time)
    pin: str = ""
    transport_pref: str = "auto"  # auto | p2p | relay
    summary: Dict[str, Any] = field(default_factory=dict)
    sender_ws: Optional[WebSocket] = None
    receiver_ws: Optional[WebSocket] = None
    pending_for_sender: List[Dict[str, Any]] = field(default_factory=list)
    pending_for_receiver: List[Dict[str, Any]] = field(default_factory=list)
    relayed_bytes: int = 0
    relay_frames: int = 0

    def touch(self) -> None:
        self.last_activity = time.time()

    def is_expired(self, now: float) -> bool:
        # Never expire while both sides are actively connected
        if self.sender_ws is not None and self.receiver_ws is not None:
            return (now - self.last_activity) > max(ROOM_TTL_SECONDS, 7200)
        return (now - self.last_activity) > ROOM_TTL_SECONDS

    def public_info(self) -> Dict[str, Any]:
        return {
            "code": self.code,
            "created_at": self.created_at,
            "expires_in": max(0, int(ROOM_TTL_SECONDS - (time.time() - self.last_activity))),
            "has_pin": bool(self.pin),
            "transport_pref": self.transport_pref,
            "sender_online": self.sender_ws is not None,
            "receiver_online": self.receiver_ws is not None,
            "summary": self.summary,
        }


class RoomManager:
    def __init__(self) -> None:
        self.rooms: Dict[str, TransferRoom] = {}
        self.total_rooms_created: int = 0
        self.total_relayed_bytes: int = 0
        self._lock = asyncio.Lock()

    async def cleanup_expired(self) -> int:
        now = time.time()
        removed = 0
        async with self._lock:
            expired_codes = [c for c, r in self.rooms.items() if r.is_expired(now)]
            for c in expired_codes:
                room = self.rooms.pop(c, None)
                if room:
                    removed += 1
                    for ws in (room.sender_ws, room.receiver_ws):
                        if ws is not None:
                            try:
                                await ws.close(code=4008, reason="Room expired")
                            except Exception:
                                pass
        return removed

    async def create_room(
        self,
        pin: str = "",
        transport_pref: str = "auto",
        summary: Optional[Dict[str, Any]] = None,
    ) -> TransferRoom:
        await self.cleanup_expired()
        async with self._lock:
            if len(self.rooms) >= MAX_ACTIVE_ROOMS:
                # Evict oldest idle room
                oldest = min(self.rooms.values(), key=lambda r: r.last_activity)
                self.rooms.pop(oldest.code, None)

            code = ""
            for _ in range(50):
                candidate = f"{secrets.randbelow(1_000_000):06d}"
                if candidate not in self.rooms:
                    code = candidate
                    break
            if not code:
                raise HTTPException(status_code=503, detail="Không thể tạo mã phòng lúc này, thử lại.")

            token = secrets.token_urlsafe(24)
            room = TransferRoom(
                code=code,
                sender_token=token,
                pin=(pin or "").strip()[:32],
                transport_pref=transport_pref if transport_pref in ("auto", "p2p", "relay") else "auto",
                summary=summary or {},
            )
            self.rooms[code] = room
            self.total_rooms_created += 1
            return room

    def get(self, code: str) -> Optional[TransferRoom]:
        clean = "".join(ch for ch in code if ch.isdigit())
        room = self.rooms.get(clean)
        if room and room.is_expired(time.time()):
            self.rooms.pop(clean, None)
            return None
        return room

    async def delete_room(self, code: str) -> bool:
        clean = "".join(ch for ch in code if ch.isdigit())
        async with self._lock:
            room = self.rooms.pop(clean, None)
        if not room:
            return False
        for ws in (room.sender_ws, room.receiver_ws):
            if ws is not None:
                try:
                    await ws.close(code=1000, reason="Room closed by sender")
                except Exception:
                    pass
        return True


manager = RoomManager()

app = FastAPI(
    title="HyperDrop — 100GB Ultra-Fast File Transfer",
    version=__version__,
    docs_url="/api/docs",
    redoc_url=None,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class CreateRoomRequest(BaseModel):
    pin: str = Field(default="", max_length=32)
    transport_pref: str = Field(default="auto")
    summary: Dict[str, Any] = Field(default_factory=dict)


class UpdateSummaryRequest(BaseModel):
    sender_token: str
    summary: Dict[str, Any]


async def _cleanup_loop() -> None:
    while True:
        await asyncio.sleep(60)
        try:
            await manager.cleanup_expired()
        except Exception:
            pass


@app.on_event("startup")
async def on_startup() -> None:
    asyncio.create_task(_cleanup_loop())


@app.get("/api/health")
async def health() -> Dict[str, Any]:
    return {
        "ok": True,
        "service": "hyperdrop",
        "version": __version__,
        "uptime_seconds": int(time.time() - START_TIME),
        "active_rooms": len(manager.rooms),
        "total_rooms_created": manager.total_rooms_created,
        "total_relayed_bytes": manager.total_relayed_bytes,
    }


@app.get("/api/config")
async def get_config(request: Request) -> Dict[str, Any]:
    return {
        "version": __version__,
        "max_folder_bytes": MAX_FOLDER_BYTES,
        "room_ttl_seconds": ROOM_TTL_SECONDS,
        "ice_servers": get_ice_servers(),
        "relay_supported": True,
    }


@app.post("/api/room/create")
async def create_room(payload: CreateRoomRequest) -> Dict[str, Any]:
    room = await manager.create_room(
        pin=payload.pin,
        transport_pref=payload.transport_pref,
        summary=payload.summary,
    )
    return {
        "ok": True,
        "code": room.code,
        "sender_token": room.sender_token,
        "room": room.public_info(),
    }


@app.get("/api/room/{code}")
async def inspect_room(code: str) -> Dict[str, Any]:
    room = manager.get(code)
    if not room:
        raise HTTPException(
            status_code=404,
            detail="Không tìm thấy mã nhận này hoặc phiên gửi đã hết hạn.",
        )
    return {"ok": True, "room": room.public_info()}


@app.post("/api/room/{code}/summary")
async def update_room_summary(code: str, payload: UpdateSummaryRequest) -> Dict[str, Any]:
    room = manager.get(code)
    if not room:
        raise HTTPException(status_code=404, detail="Phòng không tồn tại.")
    if not secrets.compare_digest(room.sender_token, payload.sender_token):
        raise HTTPException(status_code=403, detail="Không có quyền cập nhật phòng.")
    room.summary = payload.summary
    room.touch()
    return {"ok": True, "room": room.public_info()}


@app.delete("/api/room/{code}")
async def close_room(code: str, token: str = "") -> Dict[str, Any]:
    room = manager.get(code)
    if not room:
        return {"ok": True, "closed": False}
    if token and not secrets.compare_digest(room.sender_token, token):
        raise HTTPException(status_code=403, detail="Sai token đóng phòng.")
    closed = await manager.delete_room(code)
    return {"ok": True, "closed": closed}


async def _safe_send_json(ws: Optional[WebSocket], data: Dict[str, Any]) -> bool:
    if ws is None:
        return False
    try:
        await ws.send_text(json.dumps(data, ensure_ascii=False))
        return True
    except Exception:
        return False


@app.websocket("/ws/{code}/{role}")
async def room_websocket(
    websocket: WebSocket,
    code: str,
    role: str,
    token: str = "",
    pin: str = "",
) -> None:
    if role not in ("sender", "receiver"):
        await websocket.close(code=4000, reason="Invalid role")
        return

    room = manager.get(code)
    if not room:
        await websocket.accept()
        await _safe_send_json(
            websocket,
            {"type": "error", "code": "ROOM_NOT_FOUND", "message": "Mã nhận không tồn tại hoặc đã hết hạn."},
        )
        await websocket.close(code=4004, reason="Room not found")
        return

    if role == "sender":
        if not token or not secrets.compare_digest(room.sender_token, token):
            await websocket.accept()
            await _safe_send_json(
                websocket,
                {"type": "error", "code": "UNAUTHORIZED", "message": "Token người gửi không hợp lệ."},
            )
            await websocket.close(code=4003, reason="Invalid sender token")
            return
    else:
        if room.pin and not secrets.compare_digest(room.pin, (pin or "").strip()):
            await websocket.accept()
            await _safe_send_json(
                websocket,
                {"type": "error", "code": "WRONG_PIN", "message": "Sai mật khẩu bảo vệ phòng."},
            )
            await websocket.close(code=4003, reason="Wrong PIN")
            return
        if room.receiver_ws is not None:
            # Replace stale receiver socket if a new one joins or reject if active
            try:
                await _safe_send_json(
                    room.receiver_ws,
                    {"type": "error", "code": "REPLACED", "message": "Có thiết bị khác vừa kết nối vào mã này."},
                )
                await room.receiver_ws.close(code=4009, reason="Replaced by new receiver")
            except Exception:
                pass
            room.receiver_ws = None

    await websocket.accept()
    room.touch()

    if role == "sender":
        if room.sender_ws is not None:
            try:
                await room.sender_ws.close(code=4009, reason="Sender reconnected")
            except Exception:
                pass
        room.sender_ws = websocket
        await _safe_send_json(
            websocket,
            {
                "type": "ready",
                "role": "sender",
                "code": room.code,
                "peer_online": room.receiver_ws is not None,
                "transport_pref": room.transport_pref,
            },
        )
        # Flush queued signaling messages for sender
        while room.pending_for_sender:
            msg = room.pending_for_sender.pop(0)
            await _safe_send_json(websocket, msg)
        if room.receiver_ws is not None:
            await _safe_send_json(room.receiver_ws, {"type": "peer_joined", "role": "sender"})
    else:
        room.receiver_ws = websocket
        await _safe_send_json(
            websocket,
            {
                "type": "ready",
                "role": "receiver",
                "code": room.code,
                "peer_online": room.sender_ws is not None,
                "transport_pref": room.transport_pref,
                "summary": room.summary,
            },
        )
        while room.pending_for_receiver:
            msg = room.pending_for_receiver.pop(0)
            await _safe_send_json(websocket, msg)
        if room.sender_ws is not None:
            await _safe_send_json(room.sender_ws, {"type": "peer_joined", "role": "receiver"})

    try:
        while True:
            message = await websocket.receive()
            msg_type = message.get("type")
            if msg_type == "websocket.disconnect":
                break

            room.touch()
            peer_ws = room.receiver_ws if role == "sender" else room.sender_ws

            # 1) Zero-Disk Binary Streaming Relay frame
            if message.get("bytes") is not None:
                raw_bytes: bytes = message["bytes"]
                if peer_ws is not None:
                    try:
                        await peer_ws.send_bytes(raw_bytes)
                        byte_len = len(raw_bytes)
                        room.relayed_bytes += byte_len
                        room.relay_frames += 1
                        manager.total_relayed_bytes += byte_len
                    except Exception:
                        await _safe_send_json(
                            websocket,
                            {"type": "peer_disconnected", "role": "receiver" if role == "sender" else "sender"},
                        )
                continue

            # 2) Text / JSON signaling & relay control messages
            text_data = message.get("text")
            if text_data is None:
                continue

            try:
                parsed = json.loads(text_data)
            except json.JSONDecodeError:
                continue

            ev_type = parsed.get("type")
            if ev_type == "ping":
                await _safe_send_json(websocket, {"type": "pong", "ts": parsed.get("ts")})
                continue

            if ev_type == "update_summary" and role == "sender":
                if isinstance(parsed.get("summary"), dict):
                    room.summary = parsed["summary"]
                continue

            # Forward to peer (or buffer signaling if peer hasn't joined yet)
            if peer_ws is not None:
                sent = await _safe_send_json(peer_ws, parsed)
                if not sent:
                    await _safe_send_json(
                        websocket,
                        {"type": "peer_disconnected", "role": "receiver" if role == "sender" else "sender"},
                    )
            else:
                # Buffer only small control/signaling messages (never huge chunks)
                if len(text_data) <= 65536:
                    queue = room.pending_for_receiver if role == "sender" else room.pending_for_sender
                    if len(queue) < 64:
                        queue.append(parsed)

    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        if role == "sender" and room.sender_ws is websocket:
            room.sender_ws = None
            if room.receiver_ws is not None:
                await _safe_send_json(room.receiver_ws, {"type": "peer_left", "role": "sender"})
        elif role == "receiver" and room.receiver_ws is websocket:
            room.receiver_ws = None
            if room.sender_ws is not None:
                await _safe_send_json(room.sender_ws, {"type": "peer_left", "role": "receiver"})


# Mount static frontend
if STATIC_DIR.exists():
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(str(STATIC_DIR / "index.html"))


@app.get("/r/{code}")
async def direct_receive_route(code: str) -> FileResponse:
    """Direct shareable receive URL: https://domain/r/123456"""
    return FileResponse(str(STATIC_DIR / "index.html"))
