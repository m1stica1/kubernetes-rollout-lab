"""Optional screenshots of the measured interval using the runner's ChromeDriver."""
import base64
from contextlib import suppress
import json
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import build_opener, ProxyHandler, Request


DASHBOARDS = Path(__file__).resolve().parents[1] / "monitoring" / "dashboards"
READY = r"""
const text = document.body?.innerText || "";
return arguments[0].every(title => text.includes(title)) &&
       !/\b(no data|query error|panel error|unexpected error)\b/i.test(text) &&
       !document.querySelector('[aria-label="Panel status error"],[aria-busy="true"]');
"""


def capture(port, folder, start, end):
    if not 0 < port < 65536 or end - start != 600_000:
        raise ValueError("Expected a loopback port and a 600-second interval")
    chrome = shutil.which("google-chrome")
    if not chrome:
        raise RuntimeError("google-chrome is unavailable")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        driver_port = sock.getsockname()[1]
    opener = build_opener(ProxyHandler({}))

    def command(path, body=None, method=None, timeout=12):
        data = None if body is None else json.dumps(body).encode()
        req = Request(f"http://127.0.0.1:{driver_port}/{path}", data=data, method=method,
                      headers={"Content-Type": "application/json"})
        with opener.open(req, timeout=timeout) as response:
            return json.load(response)["value"]

    with tempfile.TemporaryDirectory() as profile:
        args = ["--headless=new", "--window-size=1600,1300", "--no-first-run",
                "--disable-background-networking", "--disable-sync", "--disable-extensions",
                "--proxy-server=http://127.0.0.1:9", "--proxy-bypass-list=127.0.0.1",
                f"--user-data-dir={profile}"]
        driver = subprocess.Popen(["chromedriver", f"--port={driver_port}"])
        session = None
        try:
            deadline = time.monotonic() + 8
            while driver.poll() is None and time.monotonic() < deadline:
                with suppress(OSError):
                    if command("status", timeout=1)["ready"]:
                        break
                time.sleep(0.2)
            else:
                raise RuntimeError("ChromeDriver did not start")
            options = {"browserName": "chrome", "goog:chromeOptions": {"binary": chrome, "args": args},
                       "timeouts": {"pageLoad": 15000, "script": 5000}}
            result = command("session", {"capabilities": {"alwaysMatch": options}}, timeout=20)
            session = "session/" + result["sessionId"]
            for name in ("service", "resources", "slo"):
                spec = json.loads((DASHBOARDS / f"{name}.json").read_text(encoding="utf-8"))
                titles = [p["title"] for p in spec["panels"]]
                url = f"http://127.0.0.1:{port}/d/{spec['uid']}/{spec['uid']}"
                command(session + "/url", {"url": url + f"?from={start}&to={end}&kiosk&theme=dark"},
                        timeout=18)
                deadline = time.monotonic() + 25
                since = None
                while time.monotonic() < deadline:
                    ready = command(session + "/execute/sync", {"script": READY, "args": [titles]})
                    since = (since or time.monotonic()) if ready else None
                    if since and time.monotonic() - since >= 3:
                        break
                    time.sleep(0.5)
                else:
                    raise RuntimeError(f"{name}: panels missing, empty or still loading")
                png = base64.b64decode(command(session + "/screenshot"), validate=True)
                if not png.startswith(b"\x89PNG\r\n\x1a\n"):
                    raise ValueError("Invalid Chrome screenshot")
                (folder / f"{name}.png").write_bytes(png)
                print(f"Captured {name}.png with {len(titles)} panels")
        finally:
            if session:
                with suppress(OSError, ValueError):
                    command(session, method="DELETE", timeout=5)
            driver.terminate()
            try:
                driver.wait(timeout=3)
            except subprocess.TimeoutExpired:
                driver.kill()
                driver.wait()


if __name__ == "__main__":
    capture(int(sys.argv[1]), Path(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
