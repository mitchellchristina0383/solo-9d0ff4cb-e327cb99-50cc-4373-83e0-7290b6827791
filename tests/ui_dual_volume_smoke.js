// Optional dual-volume UI smoke test (needs `npm i jsdom` and a running server).
//
//   BASE_URL=http://127.0.0.1:8000 node tests/ui_dual_volume_smoke.js
//
// Switches the page to dual-volume mode, keeps the prefilled quotas (combined
// exactly enough for the level-6 gzip), runs a job and asserts the per-volume
// written amounts show up and the in-browser gzip check passes.

const path = require("path");
const fs = require("fs");
const { JSDOM } = require("jsdom");

const ROOT = path.resolve(__dirname, "..");

const BASE = process.env.BASE_URL || "http://127.0.0.1:8000";
const html = fs.readFileSync(path.join(ROOT, "templates/index.html"), "utf8");
const js = fs.readFileSync(path.join(ROOT, "static/app.js"), "utf8");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function main() {
  const dom = new JSDOM(html, {
    url: BASE + "/",
    runScripts: "outside-only",
    pretendToBeVisual: true,
  });
  const { window } = dom;
  window.fetch = (input, init) => {
    const url = String(input).startsWith("http") ? String(input) : BASE + input;
    return fetch(url, init);
  };
  const { webcrypto } = require("crypto");
  Object.defineProperty(window, "crypto", { value: webcrypto, configurable: true });
  window.DecompressionStream = DecompressionStream;
  window.Response = Response;
  window.Blob = Blob;
  window.eval(js);

  await sleep(600);
  const doc = window.document;

  // Switch to dual-volume mode; quotas are prefilled from /api/meta.
  doc.querySelector('input[name="storage-mode"][value="dual"]').click();
  await sleep(50);
  const volRowHidden = doc.getElementById("volume-row").hidden;
  const capA = Number(doc.getElementById("vol-a").value);
  const capB = Number(doc.getElementById("vol-b").value);
  console.log("volume row visible:", !volRowHidden, "| quotas:", capA, "+", capB, "=", capA + capB);

  doc.getElementById("base-delay").value = "40";
  doc.getElementById("job-form").dispatchEvent(
    new window.Event("submit", { cancelable: true, bubbles: true }),
  );

  let badge = "";
  for (let i = 0; i < 150; i += 1) {
    await sleep(100);
    badge = doc.getElementById("state-badge").textContent;
    if (badge !== "运行中") break;
  }

  const metricsHidden = doc.getElementById("volume-metrics").hidden;
  const usedA = doc.getElementById("m-vol-a").textContent;
  const usedB = doc.getElementById("m-vol-b").textContent;
  const segs = doc.getElementById("m-segments").textContent;
  const message = doc.getElementById("job-message").textContent;
  const link = doc.getElementById("download-link");
  console.log("final badge:", badge);
  console.log("volume metrics hidden:", metricsHidden, "| 卷A:", usedA, "| 卷B:", usedB, "| 分段数:", segs);
  console.log("message:", message);
  console.log("download href:", link.getAttribute("href"));

  doc.getElementById("verify").click();
  await sleep(1500);
  const verify = doc.getElementById("verify-result").textContent;
  console.log("verify:", verify);

  const ok =
    badge === "已完成" &&
    !volRowHidden &&
    !metricsHidden &&
    capA > 0 && capB > 0 &&
    usedA !== "—" && usedB !== "—" &&
    Number(segs) >= 2 &&
    link.getAttribute("href").includes("/download") &&
    /一致/.test(verify);
  console.log(ok ? "DUAL VOLUME UI SMOKE PASS" : "DUAL VOLUME UI SMOKE FAIL");
  process.exit(ok ? 0 : 1);
}

main().catch((err) => {
  console.error(err);
  process.exit(2);
});
