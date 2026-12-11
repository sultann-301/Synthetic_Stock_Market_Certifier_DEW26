// Save PNGs of a DAG run's Graph view with every TaskGroup expanded, using headless Chrome.
// No packages: Chrome's DevTools protocol over Node's built-in WebSocket (Node 22+).
//
//   node M3/airflow/graph_screenshot.mjs <run_id> <output.png> [chrome path]
//
// Writes <output.png>, the whole page with the run's state and task list, and <output>_graph.png,
// a close-up cropped to the graph. Both are captured at twice the pixel density so labels stay legible.
//
// Chrome is looked up in the usual Windows, macOS and Linux places, or set CHROME=/path/to/chrome.
import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const [runId, output, chromeArg] = process.argv.slice(2);
if (!runId || !output) {
  console.error("usage: node graph_screenshot.mjs <run_id> <output.png> [chrome path]");
  process.exit(2);
}
const base = process.env.AIRFLOW_URL ?? "http://localhost:8083";
const dag = process.env.DAG_ID ?? "marketsim_pipeline";
const candidates = [chromeArg, process.env.CHROME,
  "C:/Program Files/Google/Chrome/Application/chrome.exe",
  "C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe",
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
  "/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser"].filter(Boolean);
const chrome = candidates.find((path) => existsSync(path));
if (!chrome) throw new Error("Chrome not found; pass its path or set CHROME");

const port = 9300 + Math.floor(Math.random() * 500);
const profile = mkdtempSync(join(tmpdir(), "graph-shot-"));
const browser = spawn(chrome, ["--headless=new", `--remote-debugging-port=${port}`, `--user-data-dir=${profile}`,
  "--no-first-run", "--no-default-browser-check", "--window-size=1920,1080", "about:blank"], { stdio: "ignore" });
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function pageSocket() {
  for (let i = 0; i < 50; i++) {
    try {
      const pages = await (await fetch(`http://127.0.0.1:${port}/json/list`)).json();
      const page = pages.find((p) => p.type === "page");
      if (page) return page.webSocketDebuggerUrl;
    } catch { /* Chrome is still starting */ }
    await sleep(200);
  }
  throw new Error("Chrome's DevTools endpoint did not start");
}

const socket = new WebSocket(await pageSocket());
await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
let next = 0;
const waiting = new Map();
socket.onmessage = ({ data }) => {
  const message = JSON.parse(data);
  if (message.id && waiting.has(message.id)) {
    const { resolve, reject } = waiting.get(message.id);
    waiting.delete(message.id);
    message.error ? reject(new Error(message.error.message)) : resolve(message.result);
  }
};
const send = (method, params = {}) => new Promise((resolve, reject) => {
  const id = ++next;
  waiting.set(id, { resolve, reject });
  socket.send(JSON.stringify({ id, method, params }));
});
const evaluate = async (expression) =>
  (await send("Runtime.evaluate", { expression, awaitPromise: true, returnByValue: true })).result.value;
// Buttons are found by their accessible name, as the Airflow UI labels them.
const click = (name) => evaluate(`(() => {
  const b = [...document.querySelectorAll("button")].find((b) =>
    [b.getAttribute("aria-label"), b.title, b.textContent].some((t) => (t || "").trim().startsWith(${JSON.stringify(name)})));
  if (b) b.click();
  return Boolean(b);
})()`);
async function until(check, what, seconds = 30) {
  for (let i = 0; i < seconds * 4; i++) {
    if (await evaluate(check)) return;
    await sleep(250);
  }
  throw new Error(`timed out waiting for ${what}`);
}

try {
  await send("Emulation.setDeviceMetricsOverride", { width: 1920, height: 1080, deviceScaleFactor: 2, mobile: false });
  await send("Page.navigate", { url: `${base}/dags/${dag}/runs/${encodeURIComponent(runId)}` });
  await until(`[...document.querySelectorAll("button")].some((b) => b.getAttribute("aria-label")?.startsWith("Show Graph"))`,
    "the run page");
  if (!(await click("Show Graph"))) throw new Error("no Show Graph button");
  await until(`Boolean(document.querySelector(".react-flow")) &&
    Boolean(document.querySelector('[data-testid="expand-all-button"]:not([disabled])'))`, "the graph and its toolbar");
  if (!(await click("Expand all task groups"))) throw new Error("no Expand all task groups button");
  // Expanded groups show their tasks as nodes of their own.
  await until(`[...document.querySelectorAll(".react-flow a")].some((a) => a.href.includes("stream_analytics.spark_analyses"))`,
    "the expanded stream_analytics group");
  await sleep(1000);
  await click("Fit View");
  await sleep(1500);
  const shot = await send("Page.captureScreenshot", { format: "png", captureBeyondViewport: false });
  writeFileSync(output, Buffer.from(shot.data, "base64"));
  // The union of every node's box, with a margin: the graph alone.
  const box = await evaluate(`(() => {
    const rects = [...document.querySelectorAll(".react-flow__node")].map((n) => n.getBoundingClientRect());
    const left = Math.min(...rects.map((r) => r.left)) - 16, top = Math.min(...rects.map((r) => r.top)) - 16;
    const right = Math.max(...rects.map((r) => r.right)) + 16, bottom = Math.max(...rects.map((r) => r.bottom)) + 16;
    return { x: Math.max(0, left), y: Math.max(0, top), width: right - Math.max(0, left), height: bottom - Math.max(0, top) };
  })()`);
  const closeUp = output.replace(/\.png$/i, "") + "_graph.png";
  const crop = await send("Page.captureScreenshot", { format: "png", clip: { ...box, scale: 1 } });
  writeFileSync(closeUp, Buffer.from(crop.data, "base64"));
  const nodes = await evaluate(`[...document.querySelectorAll(".react-flow a")].map((a) => decodeURIComponent(a.href.split("/tasks/")[1] || ""))`);
  console.log(JSON.stringify({ run_id: runId, output, close_up: closeUp, nodes: nodes.filter(Boolean) }, null, 2));
} finally {
  socket.close();
  browser.kill();
  await sleep(500);
  try { rmSync(profile, { recursive: true, force: true }); } catch { /* Chrome may still hold a file */ }
}
