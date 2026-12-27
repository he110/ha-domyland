# UJIN reconnect Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep one live view through multiple upstream sessions.

**Architecture:** Reuse the JPEG parser and yield all complete frames. A bounded UJIN reconnect loop writes a single multipart response for the viewer.

**Tech Stack:** Python, aiohttp and Home Assistant.

**Spec:** docs/superpowers/specs/2026-12-27-ujin-reconnect-design.md

## Global Constraints
No new dependencies, no credentials in logs, HA 2024.12+, 30-second handshake allowance.

## Review Focus
- EOF in the middle of a JPEG must discard the tail.
- Multiple frames per chunk and split markers must survive.
- New connections must use the current trusted URL and a stable output boundary.
- Viewer disconnect must prevent retries and release the upstream.
- Repeated failure must terminate; successful minute-long streams must keep reconnecting.

### Task 1: Streaming and recovery

**Files:** `custom_components/domyland/{api,camera}.py`, `tests/test_mjpeg.py`, `tests/test_door_camera.py`.

**Interfaces:** `async_mjpeg_frames(content)` yields bytes; `handle_async_mjpeg_stream(request)` returns one stream response per viewer.

- [ ] Test frame splits and truncated data (`assert frames == [first, second]`), renewal with new URL, disconnect, errors and retry limits.
- [ ] Run `pytest -q tests/test_mjpeg.py tests/test_door_camera.py` expecting missing recovery and frame extraction failures.
- [ ] Share frame extraction with the snapshot reader. Relay complete UJIN frames under a single boundary. Limit consecutive short failures to three with backoff and check the active connection before each retry.
- [ ] Run full pytest expecting success. Commit by path.

## Verification
Verify a continuous real camera session across multiple upstream closures, test HA compatibility and review. Release beta.3, install and verify it before promoting the same code to stable.
