"""Screenshot every dashboard page, and one empty state, into streamlit/screenshots/ with headless Chrome or Edge.

    cd M3 && .venv/Scripts/streamlit run streamlit/app.py --server.headless true       (leave it running)
    cd M3 && .venv/Scripts/python streamlit/take_screenshots.py [--url http://127.0.0.1:8501] [--dark]

It drives the browser through the DevTools protocol (with the websockets package Streamlit already installs):
each page opens at its own address, and the empty state opens with filters in the address
(filters.from_address) that match nothing. The shot is taken once the script run is over and every chart is
drawn, at the height of the page's content.
"""
import argparse
import base64
import json
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

from websockets.sync.client import connect

OUT = Path(__file__).resolve().parent / "screenshots"
WIDTH = 1440
NOTHING = "run=RUN-2025B&from=2025-01-02&to=2025-01-31&regime=stressed"
SHOTS = {
    "1_overview.png": "",
    "2_market_behaviour.png": "market_behaviour",
    "3_data_quality.png": "data_quality",
    "4_stream.png": "stream",
    "5_drill_down.png": "drill_down",
    "6_empty_state_market_behaviour.png": f"market_behaviour?{NOTHING}",
}
BROWSERS = [r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            "google-chrome", "chromium", "chromium-browser", "microsoft-edge"]
# What the page looks like once Streamlit has finished: its title is up, nothing is loading or running, and every
# chart has drawn its marks. The height is the bottom of the main column's content.
STATE = """(() => {
  const main = document.querySelector('[data-testid="stMainBlockContainer"]');
  if (!main || !document.querySelector('h1')) return null;
  const busy = document.querySelector('[data-testid="stSkeleton"], [data-testid="stSpinner"]')
    || /running/i.test(document.querySelector('[data-testid="stStatusWidget"]')?.innerText || '');
  const charts = document.querySelectorAll('.vega-embed').length;
  const drawn = document.querySelectorAll('.vega-embed canvas, .vega-embed svg.marks').length;
  return {ready: !busy && drawn >= charts, height: Math.ceil(main.getBoundingClientRect().bottom)};
})()"""


class Tab:
    """One browser tab, spoken to over the DevTools protocol."""

    def __init__(self, websocket):
        self.socket, self.calls = websocket, 0

    def send(self, method: str, **params) -> dict:
        self.calls += 1
        self.socket.send(json.dumps({"id": self.calls, "method": method, "params": params}))
        while True:
            message = json.loads(self.socket.recv(timeout=120))
            if message.get("id") == self.calls:
                if "error" in message:
                    raise RuntimeError(f"{method}: {message['error']}")
                return message.get("result", {})

    def js(self, expression: str):
        return self.send("Runtime.evaluate", expression=expression, returnByValue=True)["result"].get("value")

    def resize(self, height: int) -> None:
        self.send("Emulation.setDeviceMetricsOverride", width=WIDTH, height=height, deviceScaleFactor=1, mobile=False)

    def settle(self, timeout: float = 120) -> int:
        """Wait until the page is ready and its height has held still for a second; return that height."""
        deadline, last, steady = time.monotonic() + timeout, None, 0
        while time.monotonic() < deadline:
            state = self.js(STATE)
            if state and state["ready"]:
                steady = steady + 1 if state["height"] == last else 0
                last = state["height"]
                if steady >= 4:
                    return last
            time.sleep(0.25)
        raise TimeoutError("the page did not finish within two minutes")


def browser() -> str:
    for candidate in BROWSERS:
        found = shutil.which(candidate) or (candidate if Path(candidate).exists() else None)
        if found:
            return found
    sys.exit("No Chrome, Chromium or Edge found: install one, or add it to BROWSERS.")


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def tab_address(port: int) -> str:
    """The DevTools websocket of the browser's first tab, once the browser answers."""
    deadline = time.monotonic() + 30
    while True:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/json/list", timeout=2) as answer:
                pages = [t for t in json.load(answer) if t["type"] == "page"]
            return pages[0]["webSocketDebuggerUrl"]
        except (OSError, IndexError, KeyError):
            if time.monotonic() > deadline:
                raise
            time.sleep(0.3)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--url", default="http://127.0.0.1:8501")
    parser.add_argument("--dark", action="store_true", help="the dark theme instead of the light one")
    args = parser.parse_args()
    OUT.mkdir(exist_ok=True)
    port = free_port()
    with tempfile.TemporaryDirectory() as profile:
        chrome = subprocess.Popen([browser(), "--headless=new", "--disable-gpu", "--hide-scrollbars", "--no-first-run",
                                   f"--remote-debugging-port={port}", f"--user-data-dir={profile}", "about:blank"],
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            with connect(tab_address(port), max_size=None, open_timeout=30) as websocket:
                shoot(Tab(websocket), args)
        finally:
            chrome.terminate()
            chrome.wait(timeout=30)


def shoot(tab: Tab, args) -> None:
    tab.send("Page.enable")
    tab.send("Emulation.setEmulatedMedia", features=[
        {"name": "prefers-color-scheme", "value": "dark" if args.dark else "light"}])
    for name, page in SHOTS.items():
        tab.resize(900)
        tab.send("Page.navigate", url=f"{args.url}/{page}")
        time.sleep(1)  # let the old page go before reading the new one
        height = tab.settle() + 48
        tab.resize(height)
        tab.settle()  # charts that fill the width redraw once; wait for them again
        shot = tab.send("Page.captureScreenshot", format="png")
        (OUT / name).write_bytes(base64.b64decode(shot["data"]))
        print(f"{(OUT / name).relative_to(OUT.parent)}  {WIDTH} x {height}")


if __name__ == "__main__":
    main()
