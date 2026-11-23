const TARGET = "https://nse-proxy-mojx.onrender.com/ping";

// Render cold start is ~50s; wait that long for a single attempt.
const ATTEMPT_TIMEOUT_MS = 90_000;

// Since ~10 Nov 2026 Render refuses to WAKE a sleeping free instance for
// requests from Cloudflare Workers: it answers instantly with
// 429 + `x-render-routing: hibernate-rate-limited` (shared Workers egress IPs).
// Pings to an AWAKE instance still get 200, so this worker can only KEEP
// Render awake — something else (e.g. the morning Upstox login) must wake it.
// Do NOT retry: rapid retries trip a Cloudflare "Just a moment..." challenge.
// Only the app's own /ping JSON counts as awake.
const APP_MARKER = '"status":"ok"';

export default {
  async scheduled(event, env, ctx) {
    ctx.waitUntil(wake());
  },
  // Manual check: curl the worker URL to run one wake attempt and see the result.
  async fetch(request, env, ctx) {
    const result = await wake();
    return new Response(JSON.stringify(result, null, 2), {
      status: result.awake ? 200 : 502,
      headers: { "content-type": "application/json" },
    });
  },
};

async function wake() {
  const a = await attempt(1);
  const awake = a.awake;
  const summary = { awake, attempts: [a] };
  (awake ? console.log : console.error)(
    `keepalive ${awake ? "ok" : "FAILED"}: ${JSON.stringify(summary)}`
  );
  return summary;
}

async function attempt(n) {
  const t0 = Date.now();
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), ATTEMPT_TIMEOUT_MS);
  try {
    // Cache-buster so no edge cache can answer for the origin.
    const res = await fetch(`${TARGET}?t=${t0}`, {
      signal: controller.signal,
      // No `cache` option: unsupported at this compatibility_date (throws).
      headers: {
        "User-Agent": "Mozilla/5.0 (compatible; cf-keepalive/2.0)",
        Accept: "application/json",
      },
    });
    const body = await res.text();
    return {
      n,
      status: res.status,
      ms: Date.now() - t0,
      awake: res.ok && body.includes(APP_MARKER),
      server: res.headers.get("server"),
      routing: res.headers.get("x-render-routing"),
      contentType: res.headers.get("content-type"),
      body: body.slice(0, 200),
    };
  } catch (err) {
    return { n, error: err.message, ms: Date.now() - t0, awake: false };
  } finally {
    clearTimeout(timer);
  }
}
