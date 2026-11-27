// Optional slot-idle wait UI smoke test (needs `npm i jsdom` and a running server).
//
//   BASE_URL=http://127.0.0.1:8000 node tests/ui_wait_smoke.js
//
// Starts a job with block 0's write slowed down, asserts the page shows the
// wait attributed to "块 0 · 正在写盘" with growing seconds, the block track
// marks the slow-write block, and the per-block total is rendered.

const path = require("path");
const fs = require("fs");
const { JSDOM } = require("jsdom");

const ROOT = path.resolve(__dirname, "..");
const BASE = process.env.BASE_URL || "http://127.0.0.1:8000";
const html = fs.readFileSync(path.join(ROOT, "templates/index.html"), "utf8");
const js = fs.readFileSync(path.join(ROOT, "static/app.js"), "utf8");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const dom = new JSDOM(html, { url: BASE + "/", runScripts: "outside-only", pretendToBeVisual: true });
  const { window } = dom;
  window.fetch = (input, init) => {
    const url = String(input).startsWith("http") ? String(input) : BASE + input;
    return fetch(url, init);
  };
  const { webcrypto } = require("crypto");
  Object.defineProperty(window, "crypto", { value: webcrypto, configurable: true });
  window.eval(js);
  await sleep(700);
  const doc = window.document;
  console.log("wait panel present:", Boolean(doc.getElementById("wait-by-block")));

  doc.getElementById("slow-write-block").value = "0";
  doc.getElementById("slow-write-delay").value = "1200";
  doc.getElementById("add-slow-write").click();
  console.log("chip:", doc.getElementById("slow-write-list").textContent.trim());
  doc.getElementById("job-form").dispatchEvent(new window.Event("submit", { cancelable: true }));
  await sleep(200);

  const samples = [];
  for (let i = 0; i < 40; i += 1) {
    await sleep(100);
    samples.push({
      active: doc.getElementById("wait-active").textContent,
      writing: doc.getElementById("w-writing").textContent,
      staged: doc.getElementById("w-staged").textContent,
      total: doc.getElementById("m-wait-total").textContent,
      badge: doc.getElementById("state-badge").textContent,
      slowWriteBlock: doc.querySelectorAll("#blocks .block.slow-write").length,
    });
    if (samples.at(-1).badge !== "运行中") break;
  }
  const sawWriting = samples.some((s) => s.active.includes("正在写盘"));
  const sawNumbers = samples.some((s) => Number.parseFloat(s.writing) > 0.3);
  console.log("samples:", JSON.stringify(samples.slice(0, 4)));
  console.log("saw writing wait:", sawWriting, "| writing seconds grew:", sawNumbers);
  console.log("final:", JSON.stringify(samples.at(-1)));
  const ok = sawWriting && sawNumbers && samples.at(-1).badge === "已完成"
    && samples.some((s) => s.slowWriteBlock === 1)
    && doc.getElementById("wait-by-block").textContent.includes("块0");
  console.log(ok ? "WAIT UI SMOKE PASS" : "WAIT UI SMOKE FAIL");
  process.exit(ok ? 0 : 1);
}
main().catch((e) => { console.error(e); process.exit(2); });
