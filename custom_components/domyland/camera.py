"""Камеры Domyland: общедомовые (UJIN) и встроенные камеры домофонов."""

from __future__ import annotations

import asyncio

import aiohttp
from aiohttp import web
from homeassistant.components.camera import (
    Camera,
    CameraEntityFeature,
    WebRTCError,
    WebRTCSendMessage,
)
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.aiohttp_client import (
    async_aiohttp_proxy_web,
    async_get_clientsession,
)
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from webrtc_models import RTCIceCandidateInit

from .api import async_get_mjpeg_frame, camera_https_url, is_ujin_url, uses_door_frames
from .const import CONF_ENABLE_BAS_IP_WEBRTC, DOMAIN, REQUEST_TIMEOUT
from .coordinator import DomylandConfigEntry, DomylandCoordinator
from .entity import DomylandBuildingEntity
from .webrtc import IntercomSession


async def async_setup_entry(
    hass: HomeAssistant,
    entry: DomylandConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Создать камеры: общедомовые + встроенные в домофоны. Следим за новыми."""
    coordinator = entry.runtime_data
    known: set[tuple[str, int, int]] = set()

    @callback
    def _add_new() -> None:
        new_entities: list[Camera] = []
        for building_id, building in coordinator.data.buildings.items():
            for cam_id in building.cameras:
                key = ("cctv", building_id, cam_id)
                if key not in known:
                    known.add(key)
                    new_entities.append(
                        DomylandCamera(coordinator, building_id, cam_id)
                    )
            for door_id in building.door_cameras:
                key = ("door", building_id, door_id)
                if key not in known:
                    known.add(key)
                    new_entities.append(
                        DomylandDoorCamera(coordinator, building_id, door_id)
                    )
        if new_entities:
            async_add_entities(new_entities)

    _add_new()
    entry.async_on_unload(coordinator.async_add_listener(_add_new))


class _DomylandBaseCamera(DomylandBuildingEntity, Camera):
    """Общая логика камер Domyland.

    Поток отдаётся как `multipart/x-mixed-replace` (чистый MJPEG), поэтому его
    проксируем в браузер напрямую, а НЕ через stream-компонент HA (тот рассчитан
    на RTSP/HLS и на MJPEG деградирует до покадрового опроса — рывки).
    Подписанный URL перевыпускается координатором каждые N минут.
    """

    def __init__(
        self, coordinator: DomylandCoordinator, building_id: int
    ) -> None:
        DomylandBuildingEntity.__init__(self, coordinator, building_id)
        Camera.__init__(self)

    def _source(self) -> dict | None:
        """Словарь с полями камеры (streamURL/video, title, image)."""
        raise NotImplementedError

    def _stream_url(self) -> str | None:
        raise NotImplementedError

    @property
    def name(self) -> str | None:
        src = self._source()
        return src.get("title") if src else None

    @property
    def available(self) -> bool:
        return super().available and self._source() is not None

    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Один кадр из MJPEG-потока или JPEG для превью и снимков."""
        url = self._stream_url()
        if not url:
            return None
        session = async_get_clientsession(self.hass)
        image = (self._source() or {}).get("image")
        if image != url and is_ujin_url(image):
            if frame := await async_get_mjpeg_frame(session, image, preview=True):
                return frame
        return await async_get_mjpeg_frame(session, url)

    async def handle_async_mjpeg_stream(
        self, request: web.Request
    ) -> web.StreamResponse | None:
        """Живой просмотр: проксируем MJPEG-мультипарт прямо в браузер."""
        url = self._stream_url()
        if not url:
            return None
        session = async_get_clientsession(self.hass)
        stream_coro = session.get(url, timeout=aiohttp.ClientTimeout(total=None))
        # UJIN иногда присылает заголовки через 20 с. Сам поток не ограничен по времени.
        return await async_aiohttp_proxy_web(
            self.hass, request, stream_coro, timeout=REQUEST_TIMEOUT
        )


class DomylandCamera(_DomylandBaseCamera):
    """Общедомовая камера ЖК (GET /cameras → streamURL)."""

    def __init__(
        self, coordinator: DomylandCoordinator, building_id: int, cam_id: int
    ) -> None:
        super().__init__(coordinator, building_id)
        self._cam_id = cam_id
        self._attr_unique_id = f"{DOMAIN}_camera_{cam_id}"

    def _source(self) -> dict | None:
        building = self._building
        return building.cameras.get(self._cam_id) if building else None

    def _stream_url(self) -> str | None:
        src = self._source()
        return src.get("streamURL") if src else None


class DomylandDoorCamera(_DomylandBaseCamera):
    """Встроенная камера домофона (MJPEG или плеер BAS IP)."""

    def __init__(
        self, coordinator: DomylandCoordinator, building_id: int, door_id: int
    ) -> None:
        super().__init__(coordinator, building_id)
        self._door_id = door_id
        self._webrtc_enabled = coordinator.config_entry.options.get(
            CONF_ENABLE_BAS_IP_WEBRTC, False
        )
        self._sessions: dict[str, IntercomSession] = {}
        self._attr_unique_id = f"{DOMAIN}_access_camera_{door_id}"

    def _source(self) -> dict | None:
        building = self._building
        return building.door_cameras.get(self._door_id) if building else None

    def _stream_url(self) -> str | None:
        src = self._source()
        if not src:
            return None
        return src.get("image") if uses_door_frames(src) else src.get("video")

    async def handle_async_mjpeg_stream(
        self, request: web.Request
    ) -> web.StreamResponse | None:
        """Собирать поток из снимков только пока открыт просмотр BAS IP."""
        if (src := self._source()) and uses_door_frames(src):
            return await self.handle_async_still_stream(request, 0.5)
        return await super().handle_async_mjpeg_stream(request)

    def _signaling_url(self) -> str | None:
        """Адрес только для WSS в памяти HA. Не отдавать его через stream_source."""
        src = self._source()
        if not self._webrtc_enabled or not src or not uses_door_frames(src):
            return None
        url = camera_https_url(src.get("video"))
        if url is None or not url.path.rstrip("/").endswith("/watch"):
            return None
        path = url.path.rstrip("/").removesuffix("watch") + "go2rtc_ws"
        return url._replace(scheme="wss", path=path).geturl()

    @property
    def supported_features(self) -> CameraEntityFeature:
        """Без ссылки на плеер остаётся покадровый просмотр."""
        if self._signaling_url():
            return CameraEntityFeature.STREAM
        return CameraEntityFeature(0)

    async def async_handle_async_webrtc_offer(
        self, offer_sdp: str, session_id: str, send_message: WebRTCSendMessage
    ) -> None:
        """Открыть отдельный канал сигнализации для каждого зрителя."""
        if not (url := self._signaling_url()):
            send_message(WebRTCError("webrtc_offer_failed", "BAS IP WebRTC unavailable"))
            return
        self.close_webrtc_session(session_id)
        session = IntercomSession()
        self._sessions[session_id] = session
        session.task = self.coordinator.config_entry.async_create_background_task(
            self.hass,
            session.run(async_get_clientsession(self.hass), url, offer_sdp, send_message),
            "Domyland WebRTC",
        )

        def finished(_: asyncio.Task) -> None:
            if self._sessions.get(session_id) is session:
                self._sessions.pop(session_id)

        session.task.add_done_callback(finished)

    async def async_on_webrtc_candidate(
        self, session_id: str, candidate: RTCIceCandidateInit
    ) -> None:
        """ICE-кандидаты могут прийти ещё до установки WSS-соединения."""
        if session := self._sessions.get(session_id):
            session.add_candidate(candidate.candidate)

    @callback
    def close_webrtc_session(self, session_id: str) -> None:
        """Прекратить обмен при закрытии просмотра."""
        if session := self._sessions.pop(session_id, None):
            session.task.cancel()

    async def async_will_remove_from_hass(self) -> None:
        """Закрыть соединения при отключении камеры или смене настроек."""
        for session_id in list(self._sessions):
            self.close_webrtc_session(session_id)
        await super().async_will_remove_from_hass()
