# rtc-bridge-go

WebRTC DataChannel bridge for Arduino App Lab (Linux ARM64) and Python/Web clients.
It exposes a Go binary (`rtc-bridge-arm64`) communicating over `stdin`/`stdout` JSON lines, paired with a Python `@brick` wrapper (`WebRTCBridge` in `__init__.py`).

## Features

- **Dual DataChannels**:
  - `fast`: unordered, `MaxRetransmits: 0` (low-latency real-time packets)
  - `reliable`: ordered, reliable delivery
- **Create & Join modes**: Create a 2-character room (`--room` omitted) or join an existing room (`--room <code>`).
- **Docker / Arduino App Lab Friendly**:
  - Supports `HOST_IP` (`--host-ip`) address rewrite so containers behind Docker bridge advertise the board's LAN IP instead of the container IP.
  - Supports **ICE-TCP (`passive`)** (`--tcp-port`, default `50000`) with automatic port fallback across `--port-min`..`--port-max` (`50000`–`50009`) when running multiple `WebRTCBridge` instances on the same device.
  - Supports `.local` mDNS resolution for HTTP signaling URLs (`--url http://...local`).

## How to Build

```powershell
$env:GOOS="linux"; $env:GOARCH="arm64"; go build -o rtc-bridge-arm64 .
```

## Arduino App Lab Setup (`app.yaml`)

Expose the port range so ICE-TCP works through the App Lab container (App Lab injects `HOST_IP` automatically):

```yaml
ports: ["50000-50009:50000-50009/udp"]
bricks:
- webrtc_bridge:
    variables:
      AUTO_RECONNECT: "true"
      SIGNALING_URL: https://your-signaling-server/api/signal
```

## Python Usage (`__init__.py`)

### Basic (Create Room)

```python
from arduino.app_utils import App
from webrtc_bridge import WebRTCBridge

rtc = WebRTCBridge(
    signaling_url="https://your-signaling-server/api/signal",
    auto_reconnect=True,
)

@rtc.on_ready
def on_ready(room_code: str):
    print("Room:", room_code)

@rtc.on_connect
def on_connect():
    rtc.send("hello", channel="reliable")

@rtc.on_message
def on_message(data: str, channel: str):
    print(channel, data)

@rtc.on_error
def on_error(err: str):
    print("Error:", err)

App.run()
```

### Multiple Connections / Arduino-to-Arduino

- **Multiple bridges on one Arduino**: Each instance automatically picks the next free TCP port in `50000`–`50009` (or you can specify `tcp_port=50001` explicitly).
- **Join an existing room (Arduino-to-Arduino)**:

```python
rtc_peer = WebRTCBridge(
    signaling_url="https://your-signaling-server/api/signal",
    room_code="QP",
)
```

## CLI Flags & Environment Variables

| Flag | Env Var (`__init__.py`) | Default | Description |
| --- | --- | --- | --- |
| `--url` | `SIGNALING_URL` | *(required)* | Signaling server base URL |
| `--room` | `ROOM_CODE` | `""` | Room code to join (creates a room if empty) |
| `--reconnect` | `AUTO_RECONNECT` | `true` | Auto reconnect on disconnect |
| `--mdns` | `MDNS_MODE` | `query` | ICE mDNS mode: `query`, `gather`, or `disabled` |
| `--port-min` | `PORT_MIN` | `50000` | Minimum UDP/fallback TCP port |
| `--port-max` | `PORT_MAX` | `50009` | Maximum UDP/fallback TCP port |
| `--tcp-port` | `TCP_PORT` | `50000` | ICE-TCP passive port (`0` to disable) |
| `--host-ip` | `HOST_IP` | `""` | Host LAN IP to advertise instead of container IP |

## JSON Lines Protocol (`stdin` / `stdout`)

- **Events (`stdout`)**:
  - `{"event":"ready","room":"QP"}`
  - `{"event":"connected"}`
  - `{"event":"disconnected"}`
  - `{"event":"message","channel":"fast","data":"..."}`
  - `{"event":"error","error":"..."}`
- **Commands (`stdin`)**:
  - `{"cmd":"send","channel":"fast","data":"..."}`
