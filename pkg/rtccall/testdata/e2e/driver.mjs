// Drives Element Web in headless Chromium for e2e_test.go. Reads one JSON
// command per line on stdin and answers each with one JSON line on stdout.
import { createInterface } from "node:readline";
import { createRequire } from "node:module";
const { chromium } = createRequire(process.env.PLAYWRIGHT_DIR + "/")("playwright-core");

// Runs in every frame: replaces the microphone with a tone, keeps the peer
// connections Element Call makes, and listens to the audio it receives.
// Chromium's own fake microphone hangs on macOS without microphone permission.
function hook([hz, camera]) {
  if (navigator.mediaDevices) {
    const label = "Test tone";
    navigator.mediaDevices.enumerateDevices = async () => [
      ...(camera ? [{ kind: "videoinput", deviceId: "camera", groupId: "g", label: "Test camera", toJSON() { return this; } }] : []),
      { kind: "audioinput", deviceId: "default", groupId: "g", label, toJSON() { return this; } },
      { kind: "audiooutput", deviceId: "default", groupId: "g", label: "Test output", toJSON() { return this; } },
    ];
    navigator.mediaDevices.getUserMedia = async (want) => {
      const stream = new MediaStream();
      if (camera && want?.video) {
        const canvas = document.createElement("canvas");
        canvas.width = 320;
        canvas.height = 240;
        const brush = canvas.getContext("2d");
        const track = canvas.captureStream(15).getVideoTracks()[0];
        const timer = setInterval(() => {
          if (track.readyState === "ended") return clearInterval(timer);
          brush.fillStyle = "hsl(" + (performance.now() / 10) + " 80% 50%)";
          brush.fillRect(0, 0, 320, 240);
        }, 66);
        stream.addTrack(track);
        if (!want.audio) return stream;
      }
      if (!want?.audio) throw new DOMException("no camera", "NotFoundError");
      const ctx = new AudioContext();
      const osc = ctx.createOscillator();
      const gain = ctx.createGain();
      const out = ctx.createMediaStreamDestination();
      osc.frequency.value = hz;
      gain.gain.value = 0.3;
      osc.connect(gain).connect(out);
      osc.start();
      if (!camera) return out.stream;
      stream.addTrack(out.stream.getAudioTracks()[0]);
      return stream;
    };
  }
  const pcs = (window.__pcs = []);
  const heard = (window.__heard = []);
  const Native = window.RTCPeerConnection;
  if (!Native) return;
  window.RTCPeerConnection = class extends Native {
    constructor(...args) {
      super(...args);
      pcs.push(this);
      this.addEventListener("track", ({ track }) => {
        if (track.kind !== "audio") return;
        const ctx = new AudioContext();
        const analyser = ctx.createAnalyser();
        analyser.fftSize = 8192;
        analyser.smoothingTimeConstant = 0;
        ctx.createMediaStreamSource(new MediaStream([track])).connect(analyser);
        heard.push({ ctx, analyser, track });
      });
    }
  };
}

const browser = await chromium.launch({
  headless: true,
  args: [
    "--autoplay-policy=no-user-gesture-required",
    "--allow-loopback-in-peer-connection",
    "--disable-features=WebRtcHideLocalIpsWithMdns",
  ],
});
const pages = {};

const callFrame = (page) => page.frames().find((f) => f.url().includes("element-call"));

const commands = {
  async login({ name, url, user, password }) {
    const context = await browser.newContext({ viewport: { width: 1200, height: 900 }, permissions: ["microphone", "camera", "notifications"] });
    await context.addInitScript(hook, [Number(process.env.MIC_HZ), process.env.E2E_CAMERA === "1"]);
    const page = (pages[name] = await context.newPage());
    page.on("console", (m) => process.env.DRIVER_DEBUG && process.stderr.write(`[${name}] ${m.text().slice(0, 400)}\n`));
    await page.goto(url + "/#/login");
    await page.locator('input[name="username"]').fill(user, { timeout: 60000 });
    await page.locator('input[name="password"]').fill(password);
    await page.locator('input[type="submit"], button[type="submit"]').first().click();
    const home = page.locator(".mx_LeftPanel, .mx_MatrixChat, nav").first();
    // A second device is asked to verify itself first.
    const skip = page.locator('[aria-label*="Skip verification" i], .mx_CompleteSecurity_skip').first();
    await home.or(skip).first().waitFor({ timeout: 60000 });
    if (await skip.isVisible()) {
      await skip.click();
      await page.getByRole("button", { name: /later|skip/i }).first().click();
      await home.waitFor({ timeout: 60000 });
    }
  },
  async waitRing({ name, timeout = 20000 }) {
    const toast = pages[name].locator(".mx_IncomingCallToast_content, .mx_IncomingCallToast").first();
    await toast.waitFor({ timeout });
    return { text: (await pages[name].locator(".mx_Toast_toast, .mx_ToastContainer").first().innerText()).replace(/\s+/g, " ") };
  },
  async ringGone({ name, timeout = 20000 }) {
    await pages[name].locator(".mx_IncomingCallToast_content, .mx_IncomingCallToast").first().waitFor({ state: "hidden", timeout });
  },
  async click({ name, role = "button", text, frame, timeout = 20000 }) {
    let root = pages[name];
    for (const end = Date.now() + timeout; frame && !(root = callFrame(pages[name])); await pages[name].waitForTimeout(100))
      if (Date.now() > end) throw new Error("Element Call did not open");
    await root.getByRole(role, { name: new RegExp(text, "i") }).first().click({ timeout });
  },
  async texts({ name }) {
    const f = callFrame(pages[name]);
    const list = (root) => root.locator("button").evaluateAll((els) => els.map((e) => e.getAttribute("aria-label") || e.innerText || e.getAttribute("data-testid")));
    return { page: await list(pages[name]), call: f ? await list(f) : null, callText: f ? (await f.locator("body").innerText()).slice(0, 500) : null };
  },
  // From now on the browser has no microphone to offer.
  async noMic({ name }) {
    await pages[name].context().addInitScript(() => {
      navigator.mediaDevices.enumerateDevices = async () => [];
      navigator.mediaDevices.getUserMedia = async () => { throw new DOMException("none", "NotFoundError"); };
    });
  },
  async openRoom({ name, room }) {
    await pages[name].evaluate((r) => { location.hash = "#/room/" + r; }, room);
  },
  async shot({ name, path }) {
    await pages[name].screenshot({ path });
  },
  async video({ name }) {
    return callFrame(pages[name]).evaluate(async () => {
      let decoded = 0, sent = 0, codec = "";
      for (const pc of window.__pcs) {
        const stats = await pc.getStats();
        for (const s of stats.values()) {
          if (s.kind !== "video") continue;
          if (s.type === "inbound-rtp") decoded += s.framesDecoded || 0;
          if (s.type === "outbound-rtp" && s.framesEncoded) {
            sent += s.framesEncoded;
            codec = stats.get(s.codecId)?.mimeType;
          }
        }
      }
      return { decoded, sent, codec };
    });
  },
  // Dominant frequency and level of the received audio, and WebRTC's own
  // account of it.
  async audio({ name }) {
    const f = callFrame(pages[name]);
    if (!f) return { tracks: [] };
    return await f.evaluate(async () => {
      const tracks = window.__heard.filter((h) => h.track.readyState === "live").map(({ ctx, analyser }) => {
        const bins = new Float32Array(analyser.frequencyBinCount);
        analyser.getFloatFrequencyData(bins);
        let best = 0;
        for (let i = 1; i < bins.length; i++) if (bins[i] > bins[best]) best = i;
        return { hz: (best * ctx.sampleRate) / analyser.fftSize, db: Number.isFinite(bins[best]) ? bins[best] : -999, state: ctx.state };
      });
      const stats = [];
      for (const pc of window.__pcs) {
        if (pc.connectionState === "closed") continue;
        for (const s of (await pc.getStats()).values())
          if (s.type === "inbound-rtp" && s.kind === "audio")
            stats.push({ packets: s.packetsReceived, lost: s.packetsLost, samples: s.totalSamplesReceived, concealed: s.concealedSamples, silentConcealed: s.silentConcealedSamples });
      }
      return { tracks, stats, pcs: window.__pcs.filter((p) => p.connectionState !== "closed").length };
    });
  },
  async close({ name }) {
    await pages[name].context().close();
    delete pages[name];
  },
};

for await (const line of createInterface({ input: process.stdin })) {
  const { cmd, ...args } = JSON.parse(line);
  try {
    process.stdout.write(JSON.stringify({ ok: true, ...(await commands[cmd](args)) }) + "\n");
  } catch (e) {
    process.stdout.write(JSON.stringify({ ok: false, error: String(e).slice(0, 600) }) + "\n");
  }
}
await browser.close();
