"""Domyland door camera media selection using synthetic signed URLs."""

import asyncio
from contextlib import asynccontextmanager
import json
from unittest.mock import AsyncMock, patch

import pytest
from aiohttp import WSMessage, WSMsgType
from aiohttp.test_utils import make_mocked_request
from homeassistant.components.camera import (
    DATA_COMPONENT,
    CameraEntityFeature,
    WebRTCAnswer,
    WebRTCCandidate,
    WebRTCError,
)
from homeassistant.components.camera.const import StreamType
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from webrtc_models import RTCIceCandidateInit

from custom_components.domyland.camera import DomylandDoorCamera

WATCH = "https://video.example.org/stream/intercom/abc/watch?stream_auth_token=first"
FRAME = "https://video.example.org/stream/intercom/abc/frame?stream_auth_token=first"
JPEG = b"\xff\xd8frame\xff\xd9"


@pytest.fixture
async def door_camera(hass, aioclient_mock, make_coordinator, refresh, client, door):
    # Install the HTTP mock before the coordinator creates HA's shared session.
    client.get_access_points.return_value = [door]
    client.get_access_detail.return_value = {
        **door, "videoType": "1", "video": WATCH, "image": FRAME,
    }
    coordinator = await make_coordinator()
    await refresh(coordinator)
    camera = DomylandDoorCamera(coordinator, 11, 21)
    camera.hass = hass
    return camera


@pytest.mark.parametrize("video_type", ["1", 1, 1.0])
async def test_door_snapshot(
    door_camera, client, refresh, aioclient_mock, inventory_store, video_type
):
    detail = client.get_access_detail.return_value
    detail["videoType"] = video_type
    await refresh(door_camera.coordinator)
    aioclient_mock.get(WATCH, text="<video-stream></video-stream>")
    aioclient_mock.get(FRAME, content=JPEG)
    assert await door_camera.async_camera_image() == JPEG

    client.get_access_detail.return_value = {
        **detail, "image": FRAME.replace("first", "next"),
    }
    await refresh(door_camera.coordinator)
    aioclient_mock.get(FRAME.replace("first", "next"), content=b"\xff\xd8next\xff\xd9")
    assert await door_camera.async_camera_image() == b"\xff\xd8next\xff\xd9"
    assert aioclient_mock.call_count == 2
    assert "stream_auth_token" not in str(await inventory_store().async_load())


async def test_door_live_view_uses_ha_still_stream(door_camera, aioclient_mock):
    aioclient_mock.get(WATCH, text="<video-stream></video-stream>")
    request = make_mocked_request("GET", "/live")
    with patch.object(door_camera, "handle_async_still_stream") as still:
        await door_camera.handle_async_mjpeg_stream(request)
        still.assert_awaited_once_with(request, 0.5)
    assert aioclient_mock.call_count == 0


@pytest.mark.parametrize("image", [None, "", 42, "http://example.org/frame"])
async def test_missing_frame_does_not_proxy_html(
    door_camera, client, refresh, aioclient_mock, image
):
    client.get_access_detail.return_value["image"] = image
    await refresh(door_camera.coordinator)
    aioclient_mock.get(WATCH, text="<video-stream></video-stream>")
    assert not door_camera.available
    assert await door_camera.async_camera_image() is None
    assert await door_camera.handle_async_mjpeg_stream(make_mocked_request("GET", "/")) is None
    assert aioclient_mock.call_count == 0


async def test_expired_frame_never_falls_back_to_html(door_camera, aioclient_mock):
    aioclient_mock.get(FRAME, status=403)
    aioclient_mock.get(WATCH, text="<video-stream></video-stream>")
    assert await door_camera.async_camera_image() is None
    assert [str(call[1]) for call in aioclient_mock.mock_calls] == [FRAME]


async def test_frame_without_player_still_works(door_camera, client, refresh, aioclient_mock):
    client.get_access_detail.return_value.pop("video")
    await refresh(door_camera.coordinator)
    aioclient_mock.get(FRAME, content=JPEG)
    assert door_camera.available
    assert await door_camera.async_camera_image() == JPEG


@pytest.mark.parametrize("video_type", ["mjpeg", None, "1", True])
async def test_existing_mjpeg_is_proxied_directly(
    door_camera, client, refresh, aioclient_mock, video_type
):
    url = "https://video.example.org/synthetic/door-21"
    client.get_access_detail.return_value.update(videoType=video_type, video=url)
    await refresh(door_camera.coordinator)
    aioclient_mock.get(
        url, content=b"--part\r\n\r\n" + JPEG + b"\r\n--part--\r\n",
        headers={"Content-Type": "multipart/x-mixed-replace; boundary=part"},
    )
    assert await door_camera.async_camera_image() == JPEG
    response = await door_camera.handle_async_mjpeg_stream(make_mocked_request("GET", "/"))
    assert response.content_type == "multipart/x-mixed-replace"
    assert aioclient_mock.call_count == 2


async def test_slow_door_stream_still_proxies_live_mjpeg(
    door_camera, client, refresh, aioclient_mock
):
    video = "https://video.mysmartflat.ru/door"
    image = "https://cdn.mysmartflat.ru/preview"
    client.get_access_detail.return_value.update(videoType="mjpeg", video=video, image=image)
    await refresh(door_camera.coordinator)
    aioclient_mock.get(
        video, content=b"--part\r\n\r\n" + JPEG + b"\r\n--part--\r\n",
        headers={"Content-Type": "multipart/x-mixed-replace; boundary=part"},
    )
    request = make_mocked_request("GET", "/")
    request.transport.is_closing.return_value = False

    async def close_viewer(data):
        assert JPEG in data
        request.transport.is_closing.return_value = True

    request.writer.write = AsyncMock(side_effect=close_viewer)
    session = async_get_clientsession(door_camera.hass)
    with patch.object(session, "get", wraps=session.get) as get:
        response = await door_camera.handle_async_mjpeg_stream(request)
    assert response.content_type == "multipart/x-mixed-replace"
    timeout = get.call_args.kwargs["timeout"]
    assert timeout.total is None
    assert timeout.sock_read == 30
    assert get.call_args.kwargs["allow_redirects"] is False
    assert [str(call[1]) for call in aioclient_mock.mock_calls] == [video]


async def test_ujin_door_preview(door_camera, client, refresh, aioclient_mock):
    image = "https://cdn.mysmartflat.ru/preview"
    client.get_access_detail.return_value.update(
        videoType="mjpeg", video="https://video.mysmartflat.ru/door", image=image
    )
    await refresh(door_camera.coordinator)
    aioclient_mock.get(image, content=JPEG)
    assert await door_camera.async_camera_image() == JPEG
    assert aioclient_mock.call_count == 1


@pytest.fixture
def webrtc(hass, entry):
    hass.config_entries.async_update_entry(
        entry, options={"enable_cameras": True, "enable_bas_ip_webrtc": True},
    )


async def test_webrtc_off_by_default(door_camera):
    assert await door_camera.stream_source() is None
    assert not door_camera.supported_features


async def test_webrtc_source(webrtc, door_camera, client, refresh, aioclient_mock, hass):
    assert await door_camera.stream_source() is None
    assert door_camera.supported_features == CameraEntityFeature.STREAM
    assert door_camera.camera_capabilities.frontend_stream_types == {StreamType.WEB_RTC}
    client.get_access_detail.return_value = {
        **client.get_access_detail.return_value,
        "videoType": 1,
        "video": "https://video.example.org:8443/stream/intercom/abc/watch"
        "?stream_auth_token=next&extra=a%2Bb%2Fc&extra=watch",
    }
    await refresh(door_camera.coordinator)
    expected = (
        "wss://video.example.org:8443/stream/intercom/abc/go2rtc_ws"
        "?stream_auth_token=next&extra=a%2Bb%2Fc&extra=watch"
    )
    messages = asyncio.Queue()
    with patch.object(
        async_get_clientsession(hass), "ws_connect", side_effect=TimeoutError(expected)
    ) as connect:
        await door_camera.async_handle_async_webrtc_offer("sdp", "id", messages.put_nowait)
        error = await asyncio.wait_for(messages.get(), 2)
        assert isinstance(error, WebRTCError)
        assert "stream_auth_token" not in str(error)
        assert str(connect.call_args.args[0]) == expected
    aioclient_mock.get(FRAME, content=JPEG)
    assert await door_camera.async_camera_image() == JPEG


@pytest.mark.parametrize(
    "video",
    [
        None, 42, WATCH.replace("https:", "http:"), WATCH.replace("/watch", "/live"),
        WATCH.replace("video.", "user@video."), WATCH + "#format=invalid",
        "https://[bad/watch", "https://host:65536/watch", "https:///watch",
    ],
)
async def test_invalid_player_is_not_a_webrtc_source(
    webrtc, door_camera, client, refresh, video
):
    client.get_access_detail.return_value["video"] = video
    await refresh(door_camera.coordinator)
    assert await door_camera.stream_source() is None
    assert not door_camera.supported_features


@pytest.mark.parametrize("stop", ["unsubscribe", "unload", "error"])
async def test_direct_signaling(webrtc, door_camera, hass, caplog, stop):
    connected = asyncio.Event()
    closed = asyncio.Event()
    incoming, outgoing, browser = asyncio.Queue(), asyncio.Queue(), asyncio.Queue()

    async def receive():
        while True:
            data = await incoming.get()
            yield WSMessage(WSMsgType.TEXT, json.dumps(data), None)

    @asynccontextmanager
    async def connect(url):
        assert str(url) == "wss://video.example.org/stream/intercom/abc/go2rtc_ws?stream_auth_token=first"
        await connected.wait()
        socket = AsyncMock()
        socket.send_json.side_effect = outgoing.put_nowait
        socket.__aiter__.side_effect = receive
        try:
            yield socket
        finally:
            closed.set()

    with patch.object(async_get_clientsession(hass), "ws_connect", connect):
        async with asyncio.timeout(3):
            await door_camera.async_handle_async_webrtc_offer("offer", "a", browser.put_nowait)
            for session_id in ("other", "a"):
                await door_camera.async_on_webrtc_candidate(
                    session_id, RTCIceCandidateInit("ice-" + session_id)
                )
            connected.set()
            assert await outgoing.get() == {"type": "webrtc/offer", "value": "offer"}
            assert await outgoing.get() == {"type": "webrtc/candidate", "value": "ice-a"}
            if stop == "error":
                incoming.put_nowait({"type": "error", "value": WATCH})
                error = await browser.get()
                assert isinstance(error, WebRTCError)
                assert "stream_auth_token" not in str(error) + caplog.text
            else:
                incoming.put_nowait({"type": "webrtc/answer", "value": "answer"})
                incoming.put_nowait({"type": "webrtc/candidate", "value": "remote"})
                assert await browser.get() == WebRTCAnswer("answer")
                assert await browser.get() == WebRTCCandidate(RTCIceCandidateInit("remote"))
                await door_camera.async_on_webrtc_candidate("a", RTCIceCandidateInit("late"))
                assert await outgoing.get() == {"type": "webrtc/candidate", "value": "late"}
                if stop == "unsubscribe":
                    door_camera.close_webrtc_session("a")
                else:
                    await door_camera.async_will_remove_from_hass()
            await closed.wait()
            await door_camera.async_on_webrtc_candidate("a", RTCIceCandidateInit("ignored"))
            assert outgoing.empty() and browser.empty()


async def test_ha_camera_switches_mode_without_a_local_provider(
    hass, aioclient_mock, entry, client, door
):
    client.get_access_points.return_value = [door]
    client.get_access_detail.return_value = {
        **door, "videoType": 1, "video": WATCH, "image": FRAME,
    }
    with patch("custom_components.domyland.DomylandApiClient", return_value=client):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        try:
            (state,) = hass.states.async_all("camera")
            for enabled in (True, False):
                initial = await hass.config_entries.options.async_init(entry.entry_id)
                await hass.config_entries.options.async_configure(
                    initial["flow_id"],
                    user_input={"enable_cameras": True, "enable_bas_ip_webrtc": enabled},
                )
                await hass.async_block_till_done()
                camera = hass.data[DATA_COMPONENT].get_entity(state.entity_id)
                assert camera.unique_id == "domyland_access_camera_21"
                assert camera.camera_capabilities.frontend_stream_types == (
                    {StreamType.WEB_RTC} if enabled else set()
                )
                assert await camera.stream_source() is None
                assert "stream_auth_token" not in str(hass.states.get(state.entity_id).attributes)
        finally:
            await hass.config_entries.async_unload(entry.entry_id)
