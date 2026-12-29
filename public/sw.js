// Cleanup Service Worker: unregisters any previously cached /sw.js so all
// FileRelay downloads use direct in-browser Blob URLs and never hit SPA redirects.

self.addEventListener('install', () => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    self.registration.unregister().catch(() => {})
  );
});
