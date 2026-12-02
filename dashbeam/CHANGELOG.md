# Changelog

## 0.5.0 — 2026-12-02

The panel now speaks every language the DashBeam apps do, and the add-on runs on Raspberry Pi.

- Panel, history, error messages and notifications in the 25 DashBeam app languages plus
  Swedish, with right-to-left layout for Arabic and Persian.
- Language follows Home Assistant by default and can be picked under settings.
- Images for `aarch64` (Raspberry Pi 4/5 with 64-bit HA OS) next to `amd64`.

## 0.4.0 — 2026-12-02

Settings behind the gear, like in the app, limited to what makes sense on Home Assistant.

- General: device name, receive folder, auto-trust for new devices, pairing window.
- Theme, discoverability on the local network, relay and discovery servers with a test button.
- Notifications in Home Assistant and to a `notify` service (for example the phone app) when a
  device pairs or a file arrives.
- Keep or clear the history, debug logging that takes effect at once.

## 0.3.1 — 2026-12-02

- First release installed as a prebuilt image from ghcr.io.

## 0.3.0 — 2026-12-02

- Panel restyled after the DashBeam app: Send, Receive and Devices tabs and a history list.

## 0.2.0 — 2026-12-02

First version.

- Pairs with the DashBeam apps through a pairing code or QR code.
- Auto-receives from trusted devices into one folder per device.
- Sends files to paired devices, uploaded in the browser or picked from the server.
