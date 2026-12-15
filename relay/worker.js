// BGYD Chat Relay — Cloudflare Workers + Durable Objects (free plan).
// API sengaja kompatibel dengan subset ntfy yang dipakai BGYD Chat:
//   POST /{topic}                 publish teks ciphertext
//   PUT  /{topic}  X-Filename:..  upload lampiran ciphertext -> {attachment:{url}}
//   GET  /{t1,t2}/json?since=     stream NDJSON (Android) / &poll=1 sekali ambil
//   GET  /{t1,t2}/sse?since=      Server-Sent Events (Safari/EventSource)
//   GET  /file/{topic}/{id}       unduh lampiran ciphertext
// Server TIDAK membaca isi: body adalah ciphertext AES-GCM dari klien.
// Topic acak rahasia dari kode undangan adalah kuncinya.

const MAX_TEXT = 64 * 1024;
const MAX_FILE = 2 * 1024 * 1024;
const CACHE_MS = 12 * 3600 * 1000;
const TOPIC_RE = /^(sapachat-[0-9a-f]{32}|bgyd-media-[0-9a-f]{24})$/;
const CORS = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET,POST,PUT,OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type,X-Filename",
  "Access-Control-Max-Age": "86400",
};

function json(obj, status = 200, extra = {}) {
  return new Response(JSON.stringify(obj), {
    status, headers: { "Content-Type": "application/json", ...CORS, ...extra },
  });
}
function nowSec() { return Math.floor(Date.now() / 1000); }
function randId() {
  const b = crypto.getRandomValues(new Uint8Array(9));
  return [...b].map(x => x.toString(36).padStart(2, "0")).join("").slice(0, 12);
}

export class RateLimiter {
  constructor(state) { this.state = state; }
  async fetch() {
    // Jauh lebih longgar dari ntfy publik (250/hari): 3000 publish/jam/IP.
    const hour = Math.floor(Date.now() / 3600000);
    const key = "h" + hour;
    const n = (await this.state.storage.get(key)) || 0;
    if (n >= 3000) return json({ error: "rate limited" }, 429, { "Retry-After": "600" });
    await this.state.storage.put(key, n + 1);
    return json({ ok: true });
  }
}

export class TopicRoom {
  constructor(state, env) {
    this.state = state; this.env = env;
    this.subs = new Set(); // {writer, format}
  }
  async cleanup() {
    const cutoff = Date.now() - CACHE_MS;
    const msgs = (await this.state.storage.get("msgs")) || [];
    const kept = msgs.filter(m => m.time * 1000 > cutoff);
    if (kept.length !== msgs.length) await this.state.storage.put("msgs", kept);
    const files = (await this.state.storage.get("files")) || {};
    let changed = false;
    for (const [id, f] of Object.entries(files)) {
      if (f.time * 1000 <= cutoff) {
        for (let i = 0; i < f.chunks; i++)
          await this.state.storage.delete(`file:${id}:${i}`);
        delete files[id]; changed = true;
      }
    }
    if (changed) await this.state.storage.put("files", files);
    if (kept.length || Object.keys(files).length)
      await this.state.storage.setAlarm(Date.now() + 3600000);
  }
  async alarm() { await this.cleanup(); }

  broadcast(msg) {
    const line = JSON.stringify(msg);
    for (const sub of [...this.subs]) {
      const data = sub.format === "sse" ? `data: ${line}\n\n` : line + "\n";
      sub.writer.write(new TextEncoder().encode(data)).catch(() => {
        this.subs.delete(sub);
      });
    }
  }

  async fetch(request) {
    const url = new URL(request.url);
    const topic = url.searchParams.get("topic") || "";
    const action = url.pathname;

    if (action === "/publish" && request.method === "POST") {
      const body = await request.text();
      if (!body || body.length > MAX_TEXT) return json({ error: "too large" }, 413);
      const msg = { id: randId(), time: nowSec(), event: "message", topic, message: body };
      const msgs = (await this.state.storage.get("msgs")) || [];
      msgs.push(msg);
      await this.state.storage.put("msgs",
        msgs.filter(m => m.time * 1000 > Date.now() - CACHE_MS).slice(-1000));
      await this.state.storage.setAlarm(Date.now() + 3600000);
      this.broadcast(msg);
      return json(msg);
    }

    if (action === "/upload" && request.method === "PUT") {
      const data = new Uint8Array(await request.arrayBuffer());
      if (!data.length || data.length > MAX_FILE) return json({ error: "too large" }, 413);
      const id = randId();
      const CH = 64 * 1024, chunks = Math.ceil(data.length / CH);
      for (let i = 0; i < chunks; i++)
        await this.state.storage.put(`file:${id}:${i}`, data.slice(i * CH, (i + 1) * CH));
      const files = (await this.state.storage.get("files")) || {};
      files[id] = { time: nowSec(), chunks, size: data.length,
                    name: request.headers.get("X-Filename") || "file.enc" };
      await this.state.storage.put("files", files);
      await this.state.storage.setAlarm(Date.now() + 3600000);
      const origin = url.searchParams.get("origin") || "";
      return json({ id, time: nowSec(), event: "message", topic,
        attachment: { name: files[id].name, size: data.length,
                      url: `${origin}/file/${topic}/${id}` } });
    }

    if (action === "/download") {
      const id = url.searchParams.get("id") || "";
      const files = (await this.state.storage.get("files")) || {};
      const f = files[id];
      if (!f || f.time * 1000 <= Date.now() - CACHE_MS)
        return json({ error: "expired" }, 404);
      const parts = [];
      for (let i = 0; i < f.chunks; i++) {
        const part = await this.state.storage.get(`file:${id}:${i}`);
        if (!part) return json({ error: "expired" }, 404);
        parts.push(new Uint8Array(part));
      }
      const out = new Uint8Array(f.size);
      let off = 0;
      for (const p of parts) { out.set(p, off); off += p.length; }
      return new Response(out, { headers: {
        "Content-Type": "application/octet-stream", ...CORS } });
    }

    if (action === "/stream") {
      const format = url.searchParams.get("format") || "json";
      const since = Number(url.searchParams.get("since") || 0);
      const poll = url.searchParams.get("poll") === "1";
      const msgs = ((await this.state.storage.get("msgs")) || [])
        .filter(m => m.time > since && m.time * 1000 > Date.now() - CACHE_MS);
      const enc = new TextEncoder();
      const frame = obj => format === "sse"
        ? `data: ${JSON.stringify(obj)}\n\n` : JSON.stringify(obj) + "\n";
      if (poll) {
        return new Response(msgs.map(frame).join(""), { headers: {
          "Content-Type": format === "sse" ? "text/event-stream" : "application/x-ndjson",
          ...CORS } });
      }
      const { readable, writable } = new TransformStream();
      const writer = writable.getWriter();
      const sub = { writer, format };
      this.subs.add(sub);
      (async () => {
        try {
          await writer.write(enc.encode(frame(
            { id: randId(), time: nowSec(), event: "open", topic })));
          for (const m of msgs) await writer.write(enc.encode(frame(m)));
          // Keepalive tiap 25 detik agar koneksi tidak diputus perantara
          // dan klien tahu koneksi sehat (Android timeout 90 detik).
          while (this.subs.has(sub)) {
            await new Promise(r => setTimeout(r, 25000));
            if (!this.subs.has(sub)) break;
            await writer.write(enc.encode(frame(
              { id: randId(), time: nowSec(), event: "keepalive", topic })));
          }
        } catch (e) { /* klien putus */ }
        this.subs.delete(sub);
        try { await writer.close(); } catch (e) {}
      })();
      return new Response(readable, { headers: {
        "Content-Type": format === "sse" ? "text/event-stream" : "application/x-ndjson",
        "Cache-Control": "no-cache", ...CORS } });
    }
    return json({ error: "not found" }, 404);
  }
}

async function mergeStreams(responses, format) {
  if (responses.length === 1) return responses[0];
  const { readable, writable } = new TransformStream();
  const writer = writable.getWriter();
  let open = responses.length;
  for (const r of responses) {
    (async () => {
      const reader = r.body.getReader();
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          await writer.write(value);
        }
      } catch (e) {}
      if (--open === 0) { try { await writer.close(); } catch (e) {} }
    })();
  }
  return new Response(readable, { headers: {
    "Content-Type": format === "sse" ? "text/event-stream" : "application/x-ndjson",
    "Cache-Control": "no-cache", ...CORS } });
}

export default {
  async fetch(request, env) {
    if (request.method === "OPTIONS")
      return new Response(null, { status: 204, headers: CORS });
    const url = new URL(request.url);
    const parts = url.pathname.split("/").filter(Boolean).map(decodeURIComponent);

    if (parts.length === 0)
      return json({ ok: true, service: "bgyd-relay",
        usage: "Isi alamat ini di Profil BGYD Chat > Server relay." });

    // Unduh lampiran: /file/{topic}/{id}
    if (parts[0] === "file" && parts.length === 3 && TOPIC_RE.test(parts[1])) {
      const stub = env.TOPICS.get(env.TOPICS.idFromName(parts[1]));
      return stub.fetch(`https://room/download?topic=${parts[1]}&id=${parts[2]}`);
    }

    // Subscribe: /{t1,t2}/json|sse?since=&poll=
    if (parts.length === 2 && (parts[1] === "json" || parts[1] === "sse")) {
      const topics = parts[0].split(",");
      if (!topics.length || topics.length > 50 || !topics.every(t => TOPIC_RE.test(t)))
        return json({ error: "bad topic" }, 400);
      const since = url.searchParams.get("since") || "0";
      const poll = url.searchParams.get("poll") || "";
      const responses = [];
      for (const t of topics) {
        const stub = env.TOPICS.get(env.TOPICS.idFromName(t));
        responses.push(await stub.fetch(
          `https://room/stream?topic=${t}&format=${parts[1]}&since=${since}&poll=${poll}`));
      }
      return mergeStreams(responses, parts[1]);
    }

    // Publish / upload: /{topic}
    if (parts.length === 1 && TOPIC_RE.test(parts[0]) &&
        (request.method === "POST" || request.method === "PUT")) {
      const ip = request.headers.get("CF-Connecting-IP") || "unknown";
      const rl = env.RATE.get(env.RATE.idFromName(ip));
      const verdict = await rl.fetch("https://rl/check");
      if (!verdict.ok) return verdict;
      const stub = env.TOPICS.get(env.TOPICS.idFromName(parts[0]));
      const action = request.method === "PUT" ? "upload" : "publish";
      return stub.fetch(
        `https://room/${action}?topic=${parts[0]}&origin=${encodeURIComponent(url.origin)}`,
        request);
    }
    return json({ error: "not found" }, 404);
  },
};
