"""Клиент customer-api.domyland.ru."""

from __future__ import annotations

import logging
from collections.abc import AsyncGenerator, AsyncIterable
from contextlib import aclosing
from typing import Any
from urllib.parse import SplitResult, urlsplit

import aiohttp
from aiohttp.helpers import parse_mimetype

from .const import (
    API_BASE,
    APP_NAME,
    APP_VERSION,
    ORIGINAL_APP_NAME,
    REQUEST_TIMEOUT,
    USER_AGENT,
)

_LOGGER = logging.getLogger(__name__)
_MAX_FRAME_BYTES = 2_000_000


def camera_https_url(value: Any) -> SplitResult | None:
    """Разобрать подписанную ссылку, не меняя кодировку её параметров."""
    if not isinstance(value, str) or "#" in value or any(c.isspace() for c in value):
        return None
    try:
        url = urlsplit(value)
        if (
            url.scheme == "https"
            and url.hostname
            and url.username is None
            and url.port != 0
        ):
            return url
    except ValueError:
        pass  # Некорректный адрес или порт.
    return None


def is_ujin_url(value: Any) -> bool:
    """Разрешённые источники UJIN, включая ссылки из личного архива."""
    url = camera_https_url(value)
    if url is None or url.port not in (None, 443):
        return False
    host = url.hostname or ""
    return any(
        host == domain or host.endswith(f".{domain}")
        for domain in ("ujin.tech", "mysmartflat.ru")
    )


def uses_door_frames(detail: dict) -> bool:
    """У BAS IP /watch открывает HTML-плеер; у других камер возможен прямой MJPEG."""
    video_type = detail.get("videoType")
    if isinstance(video_type, bool) or video_type not in ("1", 1):
        return False
    video = detail.get("video")
    if not isinstance(video, str) or not video:
        return True
    path = video.partition("?")[0].partition("#")[0]
    return path.rstrip("/").endswith("/watch")


def _jpeg_scan_start(data: bytearray, start: int) -> int:
    """Пропустить сегменты заголовка JPEG: EXIF может содержать целую миниатюру."""
    pos = start + 2
    while pos + 4 <= len(data) and data[pos] == 0xFF:
        marker = data[pos + 1]
        if marker in (0xDA, 0xD9, 0xD8):  # Начало скана, конец или новый кадр.
            break
        length = int.from_bytes(data[pos + 2 : pos + 4], "big")
        if length < 2:
            return -1
        pos += 2 + length
    return pos


async def async_mjpeg_frames(
    chunks: AsyncIterable[bytes], content_type: str = ""
) -> AsyncGenerator[bytes]:
    """Выдать целые кадры одного соединения. При обрыве отбросить остаток."""
    boundary = parse_mimetype(content_type).parameters.get("boundary")
    delimiter = f"\r\n--{boundary}\r\n".encode() if boundary else None
    buffer = bytearray()
    async for chunk in chunks:
        buffer.extend(chunk)
        while (start := buffer.find(b"\xff\xd8")) != -1:
            scan = _jpeg_scan_start(buffer, start)
            # Длина оборванного сегмента EXIF может захватить начало следующей части.
            if delimiter and (part := buffer.find(delimiter, start, scan)) != -1:
                del buffer[: part + len(delimiter)]
                continue
            if scan == -1 or (end := buffer.find(b"\xff\xd9", scan)) == -1:
                break
            # Новый JPEG до конца текущего: сервер оборвал предыдущую часть.
            if (restart := buffer.find(b"\xff\xd8", scan, end)) != -1:
                del buffer[:restart]
                continue
            if end + 2 - start > _MAX_FRAME_BYTES:
                return
            frame = bytes(memoryview(buffer)[start : end + 2])
            del buffer[: end + 2]
            yield frame
        if len(buffer) > _MAX_FRAME_BYTES:
            return


async def async_get_mjpeg_frame(
    session: aiohttp.ClientSession, url: str, *, preview: bool = False
) -> bytes | None:
    """Прочитать JPEG из одиночного снимка или MJPEG-потока."""
    try:
        async with session.get(
            url,
            timeout=aiohttp.ClientTimeout(total=2 if preview else 10),
            allow_redirects=False,
        ) as resp:
            if resp.status != 200:
                return None
            if not preview:
                frames = async_mjpeg_frames(
                    resp.content.iter_chunked(4096), resp.headers.get("Content-Type", "")
                )
                async with aclosing(frames):
                    return await anext(frames, None)
            buffer = bytearray()
            async for chunk in resp.content.iter_chunked(4096):
                buffer.extend(chunk)
                if len(buffer) > _MAX_FRAME_BYTES:
                    return None
            if buffer.startswith(b"\xff\xd8") and buffer.endswith(b"\xff\xd9"):
                return bytes(buffer)
    except (aiohttp.ClientError, TimeoutError):
        pass
    return None


class DomylandError(Exception):
    """Общая ошибка API Domyland."""


class DomylandAuthError(DomylandError):
    """Токен невалиден/протух — нужен повторный логин (reauth)."""


class DomylandApiClient:
    """Тонкий асинхронный клиент вокруг customer-api.domyland.ru.

    JWT (Authorization) и Яндекс-токен (x-yandex-oauth) обязательны в каждом
    запросе. Дом выбирается заголовками placeId/buildingId — отдельного
    серверного «switch» нет, поэтому они передаются на уровне вызова.
    """

    def __init__(
        self,
        session: aiohttp.ClientSession,
        yandex_token: str,
        jwt: str | None = None,
    ) -> None:
        self._session = session
        self._yandex_token = yandex_token
        self._jwt = jwt

    @property
    def jwt(self) -> str | None:
        return self._jwt

    def _base_headers(self) -> dict[str, str]:
        return {
            "AppName": APP_NAME,
            "OriginalAppName": ORIGINAL_APP_NAME,
            "AppVersion": APP_VERSION,
            "AppTheme": "light",
            "TimeZone": "Europe/Moscow",
            "Accept-Language": "ru-RU",
            "User-Agent": USER_AGENT,
            "x-yandex-oauth": self._yandex_token,
        }

    async def _request(
        self,
        method: str,
        path: str,
        *,
        place_id: int | str | None = None,
        building_id: int | str | None = None,
        json_body: dict[str, Any] | None = None,
        with_auth: bool = True,
    ) -> dict[str, Any]:
        headers = self._base_headers()
        if with_auth:
            if not self._jwt:
                raise DomylandAuthError("JWT отсутствует")
            headers["Authorization"] = self._jwt
        if place_id is not None:
            headers["placeId"] = str(place_id)
        if building_id is not None:
            headers["buildingId"] = str(building_id)

        url = f"{API_BASE}{path}"
        timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)
        try:
            async with self._session.request(
                method, url, headers=headers, json=json_body, timeout=timeout
            ) as resp:
                text = await resp.text()
                if resp.status in (401, 403):
                    _LOGGER.debug("Auth error %s on %s: %s", resp.status, path, text[:200])
                    raise DomylandAuthError(f"{resp.status}: {text[:200]}")
                if resp.status >= 400:
                    raise DomylandError(f"{method} {path} → HTTP {resp.status}: {text[:200]}")
                try:
                    data = await resp.json(content_type=None)
                except (aiohttp.ContentTypeError, ValueError) as err:
                    raise DomylandError(f"Не JSON в ответе {path}: {err}") from err
        except (aiohttp.ClientError, TimeoutError) as err:
            raise DomylandError(f"Сетевая ошибка {method} {path}: {err}") from err

        if isinstance(data, dict) and data.get("success") is False:
            raise DomylandError(f"API вернул success=false на {path}: {str(data)[:200]}")
        return data

    # --- Аутентификация ------------------------------------------------------

    async def exchange_yandex_token(self) -> dict[str, Any]:
        """Обменять Яндекс-OAuth токен на JWT domyland.

        POST /auth/yandex/scenario → data.payload.authData.token = JWT.
        Заодно кладёт полученный JWT в клиент.
        """
        body = {
            "deviceModel": "HomeAssistant",
            "deviceOSName": "Home Assistant",
            "deviceOSVersion": "1",
            "deviceVendor": "Home Assistant",
            "token": self._yandex_token,
        }
        # Единственная переменная обмена — Яндекс-токен, поэтому ЛЮБОЙ отказ
        # (в т.ч. 500, которым бэкенд Domyland отвечает на невалидный токен)
        # трактуем как проблему авторизации → reauth, а не как сетевой сбой.
        try:
            data = await self._request(
                "POST", "/auth/yandex/scenario", json_body=body, with_auth=False
            )
        except DomylandError as err:
            raise DomylandAuthError(str(err)) from err
        try:
            auth_data = data["data"]["payload"]["authData"]
            self._jwt = auth_data["token"]
        except (KeyError, TypeError) as err:
            raise DomylandAuthError(
                f"Неожиданный ответ /auth/yandex/scenario: {err}"
            ) from err
        return auth_data

    # --- Данные --------------------------------------------------------------

    async def get_current_customer(self) -> dict[str, Any]:
        data = await self._request("GET", "/current-customer")
        return data["data"]

    async def get_places(self) -> list[dict[str, Any]]:
        """GET /current-customer/places → список мест (домов/квартир/паркингов)."""
        data = await self._request("GET", "/current-customer/places", place_id="", building_id="")
        return data["data"]["places"]

    async def get_access_points(
        self, place_id: int | str, building_id: int | str
    ) -> list[dict[str, Any]]:
        """GET /smarthome/access → список дверей для дома (placeId/buildingId)."""
        data = await self._request(
            "GET", "/smarthome/access", place_id=place_id, building_id=building_id
        )
        return data["data"].get("items", [])

    async def get_access_detail(
        self, access_id: int | str, place_id: int | str, building_id: int | str
    ) -> dict[str, Any]:
        """GET /smarthome/access/{id} → детали двери.

        В отличие от списка, содержит ссылки встроенной камеры домофона:
        `video` (MJPEG или плеер), `videoType` и `image` (снимок).
        """
        data = await self._request(
            "GET",
            f"/smarthome/access/{access_id}",
            place_id=place_id,
            building_id=building_id,
        )
        return data["data"]

    async def get_cameras(
        self, place_id: int | str, building_id: int | str
    ) -> list[dict[str, Any]]:
        """GET /cameras → список камер (streamURL перевыпускается каждый вызов)."""
        data = await self._request(
            "GET", "/cameras", place_id=place_id, building_id=building_id
        )
        return data["data"].get("items", [])

    async def open_door(
        self, access_id: int | str, place_id: int | str, building_id: int | str
    ) -> None:
        """PUT /smarthome/access/{id}/open — открыть дверь. Тело не нужно."""
        await self._request(
            "PUT",
            f"/smarthome/access/{access_id}/open",
            place_id=place_id,
            building_id=building_id,
        )
