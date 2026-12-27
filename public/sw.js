// network first, cached copy when the server or network is down
const KEEP = ['/', '/manifest.json', '/icon.png', '/api/matches/demo'];
self.addEventListener('install', e => e.waitUntil(caches.open('k2').then(c => c.addAll(KEEP)).then(() => self.skipWaiting())));
self.addEventListener('fetch', e => {
  if (e.request.method !== 'GET' || !KEEP.includes(new URL(e.request.url).pathname)) return;
  e.respondWith(fetch(e.request).then(r => {
    if (!r.ok) return caches.match(e.request).then(c => c || r);
    const copy = r.clone(); caches.open('k2').then(c => c.put(e.request, copy)); return r;
  }).catch(() => caches.match(e.request)));
});
self.addEventListener('push', e => { const d = e.data.json();
  e.waitUntil(self.registration.showNotification(d.title, { body: d.body, icon: '/icon.png', tag: 'wicket' })); });
self.addEventListener('notificationclick', e => { e.notification.close(); e.waitUntil(clients.openWindow('/')); });
