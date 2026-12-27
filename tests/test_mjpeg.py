"""MJPEG frame extraction, streaming and inventory recovery."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import AsyncMock, Mock, patch

import aiohttp
from aiohttp.test_utils import make_mocked_request
import pytest
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from custom_components.domyland.api import async_get_mjpeg_frame
from custom_components.domyland import api
from custom_components.domyland.camera import DomylandCamera
from custom_components.domyland.coordinator import DomylandCoordinator

WITH_THUMBNAIL = b"\xff\xd8\xff\xe1\x00\x0c\xff\xd8thumb!\xff\xd9full image\xff\xd9"
LIVE = b"\xff\xd8live\xff\xd9"
MJPEG = {"Content-Type": "multipart/x-mixed-replace; boundary=part"}


@pytest.fixture
async def cctv(hass, aioclient_mock, make_coordinator, refresh, client, camera):
    client.get_cameras.return_value = [camera]
    coordinator = await make_coordinator()
    await refresh(coordinator)
    entity = DomylandCamera(coordinator, 11, 31)
    entity.hass = hass
    return entity


async def test_mjpeg_frames_split_markers_and_truncated_tail():
    async def chunks():
        yield b"--part\r\n\r\n\xff"
        yield WITH_THUMBNAIL[1:-1]
        yield b"\xd9\r\n--part\r\n\r\n" + LIVE + b"\r\n--part\r\n\r\n\xff\xd8cut"

    frames = [frame async for frame in api.async_mjpeg_frames(chunks())]
    assert frames == [WITH_THUMBNAIL, LIVE]


async def test_mjpeg_discards_cut_part_before_next_frame():
    async def chunks():
        yield b"--part\r\n\r\n\xff\xd8cut\r\n--part\r\nContent-Type: image/jpeg\r\n\r\n\xff"
        yield WITH_THUMBNAIL[1:] + LIVE

    assert [frame async for frame in api.async_mjpeg_frames(chunks())] == [WITH_THUMBNAIL, LIVE]


async def test_multipart_boundary_ends_truncated_exif(cctv, camera, aioclient_mock, viewer):
    part = b"\r\n--part\r\nContent-Type: image/jpeg\r\n\r\n"
    cut = b"\xff\xd8\xff\xe1\x10\x00cut"
    aioclient_mock.get(
        camera["streamURL"], headers=MJPEG, content=part + cut + part + WITH_THUMBNAIL
    )
    with patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock):
        await cctv.handle_async_mjpeg_stream(viewer)
    assert viewer.writer.write.await_count > 0
    assert viewer.writer.write.await_args.args[0].split(b"\r\n\r\n", 1)[1] == WITH_THUMBNAIL + b"\r\n"


@pytest.fixture
def viewer():
    request = make_mocked_request("GET", "/live")
    request.transport.is_closing.return_value = False
    request.writer.write = AsyncMock()
    return request


async def test_reconnect_keeps_one_response_and_renews_url(
    cctv, camera, aioclient_mock, viewer
):
    first = camera["streamURL"]
    second = first + "-renewed"
    aioclient_mock.get(first, headers=MJPEG, content=b"--part\r\n\r\n" + LIVE + b"\xff\xd8cut")
    aioclient_mock.get(
        second, headers={"Content-Type": "multipart/x-mixed-replace; boundary=new"},
        content=b"--new\r\n\r\n" + WITH_THUMBNAIL,
    )
    parts = []

    async def receive(data):
        parts.append(data)
        if len(parts) == 1:
            camera["streamURL"] = second
        else:
            viewer.transport.is_closing.return_value = True

    viewer.writer.write.side_effect = receive
    with patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock):
        response = await cctv.handle_async_mjpeg_stream(viewer)
    assert [str(call[1]) for call in aioclient_mock.mock_calls] == [first, second]
    assert response.content_type == "multipart/x-mixed-replace"
    boundary = response.headers["Content-Type"].split("boundary=")[1].encode()
    assert len(parts) == 2
    for data, frame in zip(parts, (LIVE, WITH_THUMBNAIL), strict=True):
        assert data.startswith(b"--" + boundary + b"\r\n")
        assert data.split(b"\r\n\r\n")[1] == frame + b"\r\n"


@pytest.mark.parametrize("failure", [
    {"content": b""}, {"content": b"\xff\xd8cut"},
    {"status": 503}, {"exc": TimeoutError()}, {"exc": aiohttp.ClientPayloadError()},
])
async def test_reconnect_stops_after_repeated_failure(
    cctv, camera, aioclient_mock, viewer, failure
):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, **failure)
    with patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock) as delay:
        response = await cctv.handle_async_mjpeg_stream(viewer)
    assert aioclient_mock.call_count == 3
    assert delay.await_count == 2
    assert response is None
    viewer.writer.write.assert_not_awaited()


async def test_reconnect_checks_disconnect_after_backoff(cctv, camera, aioclient_mock, viewer):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, content=LIVE)

    async def close(_seconds):
        viewer.transport.is_closing.return_value = True

    with patch("custom_components.domyland.camera.asyncio.sleep", side_effect=close) as delay:
        await cctv.handle_async_mjpeg_stream(viewer)
    delay.assert_awaited_once()
    assert aioclient_mock.call_count == 1


async def test_reconnect_stops_on_entity_removal(cctv, camera, aioclient_mock, viewer):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, content=LIVE + LIVE)

    async def unload(_data):
        await cctv.async_will_remove_from_hass()

    viewer.writer.write.side_effect = unload
    with patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock):
        await cctv.handle_async_mjpeg_stream(viewer)
    viewer.writer.write.assert_awaited_once()
    assert aioclient_mock.call_count == 1


@pytest.mark.parametrize("unload", [True, False])
async def test_pending_read_ends_on_unload_or_frame_timeout(cctv, viewer, unload):
    """Keepalive bytes must not keep an empty stream alive."""
    reading = asyncio.Event()
    attempts = 0
    released = 0

    @asynccontextmanager
    async def stream(*args, **kwargs):
        nonlocal attempts, released
        attempts += 1
        reader = aiohttp.StreamReader(Mock(_reading_paused=False), limit=65536)
        reader.feed_data(b"--part\r\n\r\n\xff\xd8cut")
        loop = asyncio.get_running_loop()
        keepalives = [
            loop.call_later(i / 1000, reader.feed_data, b"\r\n") for i in range(5, 65, 5)
        ]
        reading.set()
        try:
            yield Mock(status=200, headers=MJPEG, content=reader, close=reader.feed_eof)
        finally:
            released += 1
            for handle in keepalives:
                handle.cancel()

    session = async_get_clientsession(cctv.hass)
    with (
        patch.object(session, "get", stream),
        patch("custom_components.domyland.camera.REQUEST_TIMEOUT", 30 if unload else 0.02),
        patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock),
    ):
        task = asyncio.create_task(cctv.handle_async_mjpeg_stream(viewer))
        try:
            await asyncio.wait_for(reading.wait(), 1)
            if unload:
                await cctv.async_will_remove_from_hass()
            done, _ = await asyncio.wait([task], timeout=0.5)
            assert task in done
            assert task.result() is None
            assert released == attempts == (1 if unload else 3)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def test_healthy_streams_can_renew_more_than_three_times(
    cctv, camera, aioclient_mock, viewer
):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, content=LIVE + LIVE)

    async def view(_data):
        if aioclient_mock.call_count == 5:
            viewer.transport.is_closing.return_value = True

    viewer.writer.write.side_effect = view
    with (
        patch("custom_components.domyland.camera.monotonic", side_effect=[0, 59] * 5),
        patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock) as delay,
    ):
        await cctv.handle_async_mjpeg_stream(viewer)
    assert aioclient_mock.call_count == 5
    delay.assert_not_awaited()


async def test_delayed_single_frames_do_not_reset_failures(cctv, camera, aioclient_mock, viewer):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, content=LIVE)

    async def stop_runaway(_data):
        if aioclient_mock.call_count > 3:
            viewer.transport.is_closing.return_value = True

    viewer.writer.write.side_effect = stop_runaway
    with (
        patch("custom_components.domyland.camera.monotonic", side_effect=range(0, 80, 10)),
        patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock) as delay,
    ):
        await cctv.handle_async_mjpeg_stream(viewer)
    assert aioclient_mock.call_count == 3
    assert delay.await_count == 2


@pytest.mark.parametrize("removed", [False, True])
async def test_stream_stops_when_source_invalidated(cctv, camera, aioclient_mock, viewer, removed):
    aioclient_mock.get(camera["streamURL"], headers=MJPEG, content=LIVE + LIVE)

    async def changed(_data):
        if removed:
            cctv.coordinator.data.buildings[11].cameras.clear()
        else:
            camera["streamURL"] = "https://ujin.tech.invalid/other"

    viewer.writer.write.side_effect = changed
    with patch("custom_components.domyland.camera.asyncio.sleep", new_callable=AsyncMock):
        await cctv.handle_async_mjpeg_stream(viewer)
    viewer.writer.write.assert_awaited_once()
    assert aioclient_mock.call_count == 1


async def test_ujin_preview(cctv, camera, aioclient_mock):
    image = WITH_THUMBNAIL
    aioclient_mock.get(camera["image"], content=image, headers={"Content-Type": "image/jpeg"})
    assert await cctv.async_camera_image() == image
    assert aioclient_mock.call_count == 1


async def test_mjpeg_fallback_ignores_embedded_thumbnail(cctv, camera, aioclient_mock):
    aioclient_mock.get(camera["image"], status=403)
    aioclient_mock.get(
        camera["streamURL"], content=b"--part\r\n\r\n" + WITH_THUMBNAIL + b"\r\n--part"
    )
    assert await cctv.async_camera_image() == WITH_THUMBNAIL


async def test_probe_accepts_large_frame_before_trailing_boundary(hass, aioclient_mock):
    url = "https://video.ujin.tech/large"
    frame = b"\xff\xd8" + b"x" * 1_999_950 + b"\xff\xd9"
    aioclient_mock.get(
        url, content=b"--frame\r\n\r\n" + frame + b"\r\n--frame\r\nContent-Type: image/jpeg\r\n\r\n"
    )
    assert len(await async_get_mjpeg_frame(async_get_clientsession(hass), url) or b"") == len(frame)


@pytest.mark.parametrize("failure", [
    {"status": 403}, {"status": 302}, {"exc": TimeoutError()},
    {"content": b"<html>not an image</html>"},
    {"content": b"\xff\xd8" + b"x" * 2_000_000 + b"\xff\xd9"},
])
async def test_ujin_preview_failure_falls_back_to_stream(
    cctv, camera, aioclient_mock, failure
):
    aioclient_mock.get(camera["image"], **failure)
    aioclient_mock.get(camera["streamURL"], content=b"--part\r\n\xff\xd8live\xff\xd9")
    assert await cctv.async_camera_image() == b"\xff\xd8live\xff\xd9"
    assert [str(call[1]) for call in aioclient_mock.mock_calls] == [
        camera["image"], camera["streamURL"]
    ]


@pytest.mark.parametrize("image", [
    None, "http://ujin.tech/preview", "https://ujin.tech.invalid/preview",
    "https://ujin.tech@127.0.0.1/preview", "https://video.mysmartflat.ru:8443/preview",
])
async def test_skip_untrusted_or_missing_preview(cctv, camera, aioclient_mock, image):
    camera["image"] = image
    aioclient_mock.get(camera["streamURL"], content=b"\xff\xd8live\xff\xd9")
    assert await cctv.async_camera_image() == b"\xff\xd8live\xff\xd9"
    assert aioclient_mock.call_count == 1


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b"\xff\xd8synthetic-jpeg\xff\xd9", b"\xff\xd8synthetic-jpeg\xff\xd9"),
        (
            b"--boundary\r\nContent-Type: image/jpeg\r\n\r\n\xff\xd8synthetic-jpeg\xff\xd9\r\n--boundary",
            b"\xff\xd8synthetic-jpeg\xff\xd9",
        ),
        (
            b"x" * 4095 + b"\xff\xd8synthetic-jpeg\xff\xd9",
            b"\xff\xd8synthetic-jpeg\xff\xd9",
        ),
        (b"<html>Login required</html>", None),
        (b"\xff\xd8truncated", None),
        (b"", None),
    ],
    ids=["jpeg", "multipart", "split-marker", "html", "truncated", "empty"],
)
async def test_mjpeg_probe_requires_complete_jpeg(hass, aioclient_mock, body, expected):
    url = "https://video.ujin.tech/synthetic/camera-31"
    aioclient_mock.get(url, content=body)
    assert await async_get_mjpeg_frame(async_get_clientsession(hass), url) == expected


@pytest.mark.parametrize("status", [302, 401, 403, 404, 500])
async def test_http_failure_or_redirect_is_not_healthy(hass, aioclient_mock, status):
    url = "https://video.ujin.tech/synthetic/camera-31"
    aioclient_mock.get(url, status=status, content=b"\xff\xd8synthetic-jpeg\xff\xd9")
    assert await async_get_mjpeg_frame(async_get_clientsession(hass), url) is None


async def test_cached_inventory_uses_actual_read_only_mjpeg_health_check(
    hass, entry, client, camera, aioclient_mock, inventory_store
):
    # No mjpeg_frame/make_coordinator fixture here: the real reader and real
    # coordinator run together, with only the remote HTTP response replaced.
    coordinator = DomylandCoordinator(hass, entry, client, True)
    await coordinator.async_initialize()
    coordinator.async_set_updated_data(await coordinator._async_update_data())
    await coordinator.async_restore_cameras(11, [camera])
    aioclient_mock.get(camera["streamURL"], content=b"HTTP 200, but no JPEG")
    data = await coordinator._async_update_data()
    assert data.buildings[11].cameras == {}
    assert (await inventory_store().async_load())["buildings"]["11"]["cameras"]["31"] == camera

    # The stream is only read. Recovery must never send a door-open request.
    client.open_door.assert_not_awaited()
    assert aioclient_mock.call_count == 1
