import json
import os
import stat
import subprocess
import sys
import threading
from typing import Callable, Optional
from arduino.app_utils import brick


@brick
class WebRTCBridge:
    def __init__(
        self,
        signaling_url: Optional[str] = None,
        auto_reconnect: Optional[bool] = None,
        room_code: Optional[str] = None,
        mdns_mode: Optional[str] = None,
        port_min: Optional[int] = None,
        port_max: Optional[int] = None,
        tcp_port: Optional[int] = None,
        host_ip: Optional[str] = None,
    ):
        # UI(app.yaml)에서 주입된 환경변수를 기본값으로 사용
        self.signaling_url = (
            signaling_url or os.getenv("SIGNALING_URL", "")
        ).rstrip("/")
        if auto_reconnect is None:
            self.auto_reconnect = os.getenv("AUTO_RECONNECT", "true").lower() == "true"
        else:
            self.auto_reconnect = auto_reconnect

        self._join_room = (room_code or os.getenv("ROOM_CODE", "")).strip() or None
        self.mdns_mode = (mdns_mode or os.getenv("MDNS_MODE", "query")).strip() or "query"
        self.port_min = port_min if port_min is not None else int(os.getenv("PORT_MIN", "50000"))
        self.port_max = port_max if port_max is not None else int(os.getenv("PORT_MAX", "50009"))
        env_tcp_port = os.getenv("TCP_PORT", "").strip()
        self.tcp_port = tcp_port if tcp_port is not None else (int(env_tcp_port) if env_tcp_port else None)
        self.host_ip = (host_ip or os.getenv("HOST_IP", "")).strip() or None

        here = os.path.dirname(os.path.abspath(__file__))
        self.binary_path = os.path.join(here, "rtc-bridge-arm64")

        self._proc: Optional[subprocess.Popen] = None
        self._write_lock = threading.Lock()
        self._connected = False
        self._room_code: Optional[str] = self._join_room

        self._on_ready_cb: Optional[Callable[[str], None]] = None
        self._on_connect_cb: Optional[Callable[[], None]] = None
        self._on_disconnect_cb: Optional[Callable[[], None]] = None
        self._on_message_cb: Optional[Callable[[str, str], None]] = None
        self._on_error_cb: Optional[Callable[[str], None]] = None

    def on_ready(self, fn: Callable[[str], None]):
        self._on_ready_cb = fn
        return fn

    def on_connect(self, fn: Callable[[], None]):
        self._on_connect_cb = fn
        return fn

    def on_disconnect(self, fn: Callable[[], None]):
        self._on_disconnect_cb = fn
        return fn

    def on_message(self, fn: Callable[[str, str], None]):
        """fn(data: str, channel: str) 형태로 호출됨"""
        self._on_message_cb = fn
        return fn

    def on_error(self, fn: Callable[[str], None]):
        """fn(error: str) 형태로 호출됨"""
        self._on_error_cb = fn
        return fn

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def room_code(self) -> Optional[str]:
        return self._room_code

    def start(self):
        """App.run() 시작 시 오케스트레이터가 자동 호출"""
        if not self.signaling_url:
            raise ValueError("SIGNALING_URL is not configured.")

        st = os.stat(self.binary_path)
        os.chmod(self.binary_path, st.st_mode | stat.S_IEXEC)

        args = [self.binary_path, "--url", self.signaling_url]
        if self._join_room:
            args.extend(["--room", self._join_room])
        if not self.auto_reconnect:
            args.append("--reconnect=false")
        if self.mdns_mode:
            args.extend(["--mdns", self.mdns_mode])
        if self.port_min > 0 and self.port_max >= self.port_min:
            args.extend(["--port-min", str(self.port_min), "--port-max", str(self.port_max)])
        if self.tcp_port is not None:
            args.extend(["--tcp-port", str(self.tcp_port)])
        if self.host_ip:
            args.extend(["--host-ip", self.host_ip])

        self._proc = subprocess.Popen(
            args,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        threading.Thread(target=self._read_loop, daemon=True).start()
        threading.Thread(target=self._read_stderr_loop, daemon=True).start()

    def stop(self):
        """App 종료 시 오케스트레이터가 자동 호출"""
        self._connected = False
        proc = self._proc
        self._proc = None
        if not proc:
            return

        with self._write_lock:
            if proc.stdin:
                try:
                    proc.stdin.close()
                except OSError:
                    pass

        proc.terminate()
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()

    def send(self, data: str, channel: str = "fast"):
        """channel: 'fast'(초저지연 UDP) 또는 'reliable'(신뢰성 보장)"""
        if not self._connected or not self._proc or not self._proc.stdin:
            return
        payload = json.dumps({"cmd": "send", "channel": channel, "data": data}) + "\n"
        with self._write_lock:
            try:
                self._proc.stdin.write(payload)
                self._proc.stdin.flush()
            except BrokenPipeError:
                self._connected = False

    def send_json(self, obj: dict, channel: str = "fast"):
        self.send(json.dumps(obj, separators=(",", ":")), channel=channel)

    def _emit_error(self, message: str):
        if self._on_error_cb:
            self._on_error_cb(message)
        else:
            sys.stderr.write(f"[WebRTCBridge] {message}\n")

    def _read_stderr_loop(self):
        proc = self._proc
        if not proc or not proc.stderr:
            return
        for line in proc.stderr:
            line = line.strip()
            if line:
                sys.stderr.write(f"[WebRTCBridge] {line}\n")
                sys.stderr.flush()

    def _read_loop(self):
        proc = self._proc
        if not proc or not proc.stdout:
            return
        for line in proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue

            etype = ev.get("event")
            if etype == "ready":
                self._room_code = ev.get("room")
                if self._on_ready_cb and self._room_code:
                    self._on_ready_cb(self._room_code)
            elif etype == "connected":
                self._connected = True
                if self._on_connect_cb:
                    self._on_connect_cb()
            elif etype == "disconnected":
                self._connected = False
                if self._on_disconnect_cb:
                    self._on_disconnect_cb()
            elif etype == "message":
                if self._on_message_cb:
                    self._on_message_cb(ev.get("data", ""), ev.get("channel", "fast"))
            elif etype == "error":
                self._emit_error(ev.get("error", "unknown error"))

        if self._connected:
            self._connected = False
            if self._on_disconnect_cb:
                self._on_disconnect_cb()