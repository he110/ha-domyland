"""Прямой обмен сообщениями WebRTC с сервером go2rtc домофона BAS IP."""

import asyncio

import aiohttp
from homeassistant.components.camera import (
    WebRTCAnswer,
    WebRTCCandidate,
    WebRTCError,
    WebRTCSendMessage,
)
from webrtc_models import RTCIceCandidateInit
from yarl import URL


class IntercomSession:
    """Один зритель. Видео идёт напрямую между браузером и домофоном."""

    task: asyncio.Task[None]

    def __init__(self) -> None:
        self._candidates: asyncio.Queue[str] = asyncio.Queue(maxsize=64)

    def add_candidate(self, candidate: str) -> None:
        """Ограничить очередь на время подключения к домофону."""
        if candidate and not self._candidates.full():
            self._candidates.put_nowait(candidate)

    async def _send_candidates(self, socket: aiohttp.ClientWebSocketResponse) -> None:
        while True:
            candidate = await self._candidates.get()
            await socket.send_json({"type": "webrtc/candidate", "value": candidate})

    async def run(
        self,
        client: aiohttp.ClientSession,
        url: str,
        offer: str,
        send_message: WebRTCSendMessage,
    ) -> None:
        """Передать SDP и ICE через WebSocket API go2rtc."""
        answered = False
        try:
            async with (
                asyncio.timeout(15) as handshake,
                client.ws_connect(URL(url, encoded=True)) as socket,
            ):
                await socket.send_json({"type": "webrtc/offer", "value": offer})
                async with asyncio.TaskGroup() as tasks:
                    sender = tasks.create_task(self._send_candidates(socket))
                    async for msg in socket:
                        if msg.type != aiohttp.WSMsgType.TEXT:
                            break
                        match msg.json():
                            case {"type": "webrtc/answer", "value": str(sdp)} if sdp:
                                handshake.reschedule(None)
                                answered = True
                                send_message(WebRTCAnswer(sdp))
                            case {"type": "webrtc/candidate", "value": str(ice)} if ice:
                                send_message(WebRTCCandidate(RTCIceCandidateInit(ice)))
                            case {"type": "error"}:
                                raise ValueError("WebRTC signaling failed")
                    sender.cancel()
                if not answered:
                    raise ValueError("Missing WebRTC answer")
        except* (aiohttp.ClientError, OSError, ValueError):
            # Исключение и ответ сервера могут содержать подписанную ссылку.
            send_message(WebRTCError("webrtc_offer_failed", "BAS IP WebRTC failed"))
