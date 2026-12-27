# Long UJIN live views

UJIN closes a working MJPEG connection after roughly 60 seconds, sometimes
mid-frame. The browser keeps showing its last JPEG. Reopening the URL returns
live video. An open viewer should recover without user action.

## Approaches

An increased startup timeout cannot change a clean EOF. Concatenating raw
responses risks splicing incomplete frames or conflicting multipart boundaries.
Instead, forward complete JPEGs through one HA response and start a fresh
upstream request on EOF, inactivity or connection failure. Use the latest
coordinator URL, retain the 30-second handshake allowance, and limit consecutive
failed attempts. Stop on disconnect, removal, invalid source or HA shutdown.

Apply to trusted UJIN HTTPS streams only. Preserve BAS IP and other MJPEG
providers, preview and storage behavior, and HA 2024.12 compatibility.
Reconnection can briefly pause the picture. Test a prerelease before publishing.
