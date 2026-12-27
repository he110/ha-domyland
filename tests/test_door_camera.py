"""Domyland door camera media selection using synthetic signed URLs."""

from unittest.mock import create_autospec, patch

import pytest
from aiohttp.test_utils import make_mocked_request
from homeassistant.components.camera import CameraEntityFeature, CameraWebRTCProvider
from homeassistant.components.camera.webrtc import DATA_WEBRTC_PROVIDERS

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


@pytest.mark.parametrize("video_type", ["1", 1])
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


@pytest.mark.parametrize("video_type", ["mjpeg", None, "1"])
async def test_existing_mjpeg_is_proxied_directly(
    door_camera, client, refresh, aioclient_mock, video_type
):
    url = "https://video.ujin.tech/synthetic/door-21"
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


@pytest.fixture
def webrtc(hass, entry):
    hass.config_entries.async_update_entry(
        entry, options={"enable_cameras": True, "enable_bas_ip_webrtc": True},
    )


async def test_webrtc_off_by_default(door_camera):
    assert await door_camera.stream_source() is None
    assert not door_camera.supported_features


async def test_webrtc_source(webrtc, door_camera, client, refresh, aioclient_mock):
    assert await door_camera.stream_source() == (
        "webrtc:wss://video.example.org/stream/intercom/abc/go2rtc_ws?stream_auth_token=first"
    )
    client.get_access_detail.return_value = {
        **client.get_access_detail.return_value,
        "videoType": 1,
        "video": "https://video.example.org:8443/stream/intercom/abc/watch"
        "?stream_auth_token=next&extra=a%2Bb%2Fc&extra=watch",
    }
    await refresh(door_camera.coordinator)
    assert await door_camera.stream_source() == (
        "webrtc:wss://video.example.org:8443/stream/intercom/abc/go2rtc_ws"
        "?stream_auth_token=next&extra=a%2Bb%2Fc&extra=watch"
    )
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


async def test_only_advertise_webrtc_with_compatible_provider(
    webrtc, door_camera, hass, client, refresh,
):
    provider = create_autospec(CameraWebRTCProvider, instance=True)
    provider.async_is_supported.side_effect = lambda url: url.startswith("webrtc:wss:")
    hass.data[DATA_WEBRTC_PROVIDERS] = {provider}
    await door_camera.async_refresh_providers(write_state=False)
    assert door_camera.supported_features == CameraEntityFeature.STREAM
    assert door_camera.webrtc_provider is provider
    assert await door_camera.async_create_stream() is None  # No PyAV/HLS for webrtc: URLs.

    hass.data[DATA_WEBRTC_PROVIDERS].clear()
    await door_camera.async_refresh_providers(write_state=False)
    assert not door_camera.supported_features
    assert door_camera.webrtc_provider is None
    assert door_camera.available

    hass.data[DATA_WEBRTC_PROVIDERS].add(provider)
    client.get_access_detail.return_value.update(videoType="mjpeg")
    await refresh(door_camera.coordinator)
    await door_camera.async_refresh_providers(write_state=False)
    assert await door_camera.stream_source() is None
    assert not door_camera.supported_features
