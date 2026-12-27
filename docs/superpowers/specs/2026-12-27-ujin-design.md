# UJIN camera startup

A slow UJIN server can take 20 seconds to send MJPEG headers. HA's proxy
defaults to 10 seconds. An inventory check of disabled buildings also blocks
the initial refresh, including after an options change.

## Approaches

Keep the native MJPEG proxy with a 30-second connection budget. Repeated
snapshot requests are unsuitable for live viewing because the provider caches
JPEGs. Use those JPEGs for previews, allowing two seconds before falling back
to the existing stream reader. Only accept HTTPS previews from UJIN hosts,
including restored entries. Preserve complete JPEGs with embedded thumbnails.
Leave BAS IP playback and the inventory health probe unchanged.

Skip disabled building devices on each refresh. Keeping their inventory lets
HA recover them when re-enabled. Checking the registry on every refresh also
covers changes made while the integration is loaded.

Keep HA 2024.12 compatibility, entity IDs and storage. Ship a prerelease on
the existing PR and verify via Marketplace. Roll back to beta.1 if setup fails.
