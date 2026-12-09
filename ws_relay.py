#!/usr/bin/env python3
"""StS2Launcher 온라인 릴레이 서버 (WebSocket).

무료 웹 호스팅(Render, Koyeb 등)은 UDP를 막기 때문에, 폰의 런처가 게임(ENet UDP) 패킷을
웹소켓에 담아 이 서버로 보내고, 서버는 같은 방의 상대에게 그대로 넘겨준다.

경로
  GET /                      → "ok" (헬스체크 / 잠든 서버 깨우기)
  WS  /host                  → 새 방 생성. 첫 메시지: 0x81 + 코드6
  WS  /host/<코드>/<토큰>     → 같은 코드로 재접속/재개설 (폰에 저장된 코드 재사용; 첫 메시지: 0x81 + 코드6 + 토큰)
  WS  /join/<코드>            → 참가. 첫 메시지: 0x83 + sid(u32 LE) / 0x85 방 없음 / 0x86 꽉 참

호스트 ↔ 서버  0x11 + sid + payload    (서버 → 호스트: 참가자가 보낸 패킷)
              0x12 + sid              (서버 → 호스트: 참가자 나감)
참가자 ↔ 서버  payload 그대로

실행: PORT=10000 python3 ws_relay.py
"""
import asyncio
import logging
import os
import secrets
import struct
from http import HTTPStatus

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
HOST_GRACE = float(os.environ.get("HOST_GRACE", "45"))  # 호스트가 끊겨도 이 시간 동안 방 유지 (재접속 대기)
MAX_CLIENTS_PER_ROOM = 8
MAX_ROOMS = 300
MAX_MSG = 64 * 1024

log = logging.getLogger("relay")


class Room:
    def __init__(self, code):
        self.code = code
        self.token = secrets.token_hex(8)   # 호스트 재접속용 비밀 토큰
        self.host = None
        self.sessions = {}      # sid -> websocket
        self.next_sid = 1
        self.reaper = None


rooms: dict[str, Room] = {}


def new_code():
    while True:
        c = "".join(secrets.choice(ALPHABET) for _ in range(6))
        if c not in rooms:
            return c


async def safe_send(ws, data):
    try:
        await ws.send(data)
    except ConnectionClosed:
        pass


async def close_room_later(room):
    await asyncio.sleep(HOST_GRACE)
    if room.host is None and rooms.get(room.code) is room:
        del rooms[room.code]
        for ws in list(room.sessions.values()):
            await ws.close(1001, "host left")
        log.info("room %s closed", room.code)


def valid_code(c):
    return c is not None and len(c) == 6 and all(ch in ALPHABET for ch in c)


def valid_token(t):
    return t is not None and 8 <= len(t) <= 64 and all(ch in "0123456789abcdef" for ch in t)


async def handle_host(ws, want, token):
    room = rooms.get(want) if want else None
    if room is not None and token != room.token:
        room = None  # 토큰이 맞아야 기존 방을 이어받음
    if room is None and valid_code(want) and valid_token(token) and want not in rooms:
        # 폰에 저장된 고정 코드로 방을 다시 여는 경우 (게임이 재시작돼도 코드 유지)
        if len(rooms) >= MAX_ROOMS:
            await ws.close(1013, "server full")
            return
        room = Room(want)
        room.token = token
        rooms[want] = room
        log.info("room %s reopened with saved code", want)
    if room is None:
        if len(rooms) >= MAX_ROOMS:
            await ws.close(1013, "server full")
            return
        room = Room(new_code())
        rooms[room.code] = room
        log.info("room %s opened", room.code)
    else:
        log.info("room %s host reconnected", room.code)
    if room.reaper:
        room.reaper.cancel()
        room.reaper = None
    old = room.host
    room.host = ws
    if old is not None:
        # 프록시 때문에 아직 안 끊긴 예전 연결은 정리
        asyncio.create_task(old.close(1000, "replaced"))
    await ws.send(b"\x81" + room.code.encode() + room.token.encode())
    try:
        async for msg in ws:
            if not isinstance(msg, bytes) or len(msg) < 5 or msg[0] != 0x11:
                continue
            (sid,) = struct.unpack_from("<I", msg, 1)
            target = room.sessions.get(sid)
            if target is not None:
                await safe_send(target, msg[5:])
    except ConnectionClosed:
        pass
    finally:
        if room.host is ws:
            room.host = None
            room.reaper = asyncio.create_task(close_room_later(room))
            log.info("room %s host disconnected", room.code)


async def handle_join(ws, code):
    room = rooms.get(code)
    if room is None:
        await ws.send(b"\x85")
        await ws.close()
        return
    if len(room.sessions) >= MAX_CLIENTS_PER_ROOM:
        await ws.send(b"\x86")
        await ws.close()
        return
    sid = room.next_sid
    room.next_sid += 1
    room.sessions[sid] = ws
    hdr = b"\x11" + struct.pack("<I", sid)
    await ws.send(b"\x83" + struct.pack("<I", sid))
    log.info("session %d joined room %s", sid, code)
    try:
        async for msg in ws:
            if isinstance(msg, bytes) and room.host is not None:
                await safe_send(room.host, hdr + msg)
    except ConnectionClosed:
        pass
    finally:
        room.sessions.pop(sid, None)
        if room.host is not None:
            await safe_send(room.host, b"\x12" + struct.pack("<I", sid))
        log.info("session %d left room %s", sid, code)


async def handler(ws):
    parts = [p for p in ws.request.path.split("?")[0].split("/") if p]
    if parts and parts[0] == "host":
        await handle_host(ws, parts[1].upper() if len(parts) > 1 else None,
                          parts[2] if len(parts) > 2 else None)
    elif len(parts) == 2 and parts[0] == "join":
        await handle_join(ws, parts[1].upper())
    else:
        await ws.close(1008, "bad path")


def process_request(connection, request):
    # 일반 HTTP 요청(헬스체크, 브라우저로 깨우기)은 200 ok
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return connection.respond(HTTPStatus.OK, f"ok rooms={len(rooms)}\n")
    return None


async def main():
    port = int(os.environ.get("PORT", "10000"))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    async with serve(handler, "0.0.0.0", port, process_request=process_request,
                     max_size=MAX_MSG, ping_interval=20, ping_timeout=30,
                     compression=None) as server:
        log.info("StS2 WebSocket relay on :%d", port)
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
