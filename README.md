# dashbeam-server

A headless, always-on [DashBeam](https://github.com/tonyantony300/dashbeam) device for a
home server, packaged as a Home Assistant add-on.

Pair it with the DashBeam apps on your phone and computer like any other device. Files sent
to it from a paired, trusted device are accepted automatically and saved to a folder you
reach over SMB, without anyone tapping "accept". It works away from home too: DashBeam runs
on [iroh](https://iroh.computer), which uses relays and hole punching, so you open no ports.

**This is an unofficial companion project, not part of or endorsed by DashBeam.** It uses
DashBeam's own networking engine (`engine/` in the DashBeam repository) as a library, pinned
to a known commit.

## Features

- Pairs with the DashBeam apps through a pairing code or QR code
- Auto-receives from paired devices marked as trusted, into `<folder>/<device name>/`
- Sends files to paired devices, uploaded in the browser or picked from the server
- Sidebar panel in Home Assistant: devices, pairing, receive folder, sending, event log
- Identity and pairings are kept in the add-on's `/data`, so they are part of HA backups

The panel follows Home Assistant's language (or one picked under settings) and has the same
25 languages as the DashBeam apps, plus Swedish.

## Install in Home Assistant

1. Settings → Add-ons → Add-on store → ⋮ → Repositories, add
   `https://github.com/Bemno/dashbeam-server`.
2. Install **DashBeam** and start it. Images are built for `amd64` and `aarch64`
   (Raspberry Pi 4/5 with the 64-bit HA OS).
3. Open **DashBeam** in the sidebar, press *Pair new device*, and enter the
   code in the DashBeam app: Paired devices → Pair new device → Enter pairing code.

See [dashbeam/DOCS.md](dashbeam/DOCS.md) for the options.

## Run it without Home Assistant

```sh
cargo build --release
./target/release/dashbeam-server \
  --data-dir ./data --download-dir ./received --device-name "My server" \
  --web-port 8765 --browse-roots ./received
```

The pairing window opens automatically while no device is paired (or with `--pair`), and
the code is printed in the log. Without `--web-allow` the web page is open to anyone who can
reach the port, so keep it on a trusted network.

## Svenska

En fristående DashBeam-enhet för hemservern, som tillägg i Home Assistant. Para med
DashBeam-apparna, så tas filer från betrodda enheter emot automatiskt till en mapp du når via
SMB, även när du är borta (iroh, inga öppna portar). Lägg till repot ovan i tilläggsbutiken,
installera DashBeam och öppna panelen i sidopanelen.

## License

AGPL-3.0-only, the same as DashBeam. See [LICENSE](LICENSE).
