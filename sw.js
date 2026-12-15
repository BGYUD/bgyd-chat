// Service worker BGYD Chat Web: cache kulit aplikasi agar bisa dibuka
// dari layar utama iPhone. Pesan tetap realtime lewat relay/ntfy dan tidak
// pernah di-cache di sini.
const CACHE = "bgyd-chat-web-v4";
const ASSETS = ["./", "./index.html", "./manifest.webmanifest",
                "./icon-192.png", "./icon-512.png"];

self.addEventListener("install", event => {
  event.waitUntil(
    caches.open(CACHE).then(cache => cache.addAll(ASSETS))
      .then(() => self.skipWaiting()));
});

self.addEventListener("activate", event => {
  event.waitUntil(
    caches.keys().then(keys => Promise.all(
      keys.filter(k => k !== CACHE).map(k => caches.delete(k))))
      .then(() => self.clients.claim()));
});

self.addEventListener("fetch", event => {
  const url = new URL(event.request.url);
  // Jangan campuri lalu lintas ntfy (pesan/media): selalu langsung jaringan.
  if (url.origin !== self.location.origin) return; // ntfy/relay: langsung jaringan
  if (event.request.method !== "GET") return;
  event.respondWith(
    fetch(event.request).then(response => {
      const copy = response.clone();
      caches.open(CACHE).then(cache => cache.put(event.request, copy));
      return response;
    }).catch(() => caches.match(event.request)
      .then(hit => hit || caches.match("./index.html"))));
});
