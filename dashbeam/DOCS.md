# DashBeam

A headless DashBeam device. Pair it from the **DashBeam** panel in the sidebar.

## Options

| Option | Default | Meaning |
|---|---|---|
| `device_name` | `Home Assistant` | The name the DashBeam apps show for this device |
| `download_dir` | `/share/dashbeam` | Where received files go, one subfolder per sending device. Changing the folder in the panel overrides this |
| `pair` | `false` | Open the pairing window when the add-on starts. It also opens by itself while no device is paired |
| `pair_minutes` | `15` | How long the pairing window stays open |
| `log_level` | `info` | `error`, `warn`, `info` or `debug` |

## Notes

- Only paired devices with **Ta emot automatiskt** (receive automatically) turned on can
  drop files here. Newly paired devices are turned on by default; turn it off in the panel.
- The pairing window accepts one device and then closes. Open it again for the next one.
- The panel can browse `/share` and `/media`. Point the receive folder at an external disk
  under `/media` to keep large transfers off the system disk.
- Files you upload in the panel to send are kept in the add-on's data folder until the
  receiver has fetched them, it declines, or an hour has passed.
- The add-on uses the host network for local discovery. Its web server answers only Home
  Assistant's ingress proxy.
