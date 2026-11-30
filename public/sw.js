// Lets phones offer "Install app", keeps the game's sound and image files after the first visit so the game
// opens quickly, and shows a friendly "You're offline" page when there's no internet.
// The game page and scripts always come from the network, so updates show up right away.
const CACHE='st-assets-771aab43';
self.addEventListener('install',e=>{self.skipWaiting();e.waitUntil(caches.open(CACHE).then(c=>c.add('offline.html')).catch(()=>{}))});
self.addEventListener('activate',e=>e.waitUntil((async()=>{for(const k of await caches.keys())if(k!==CACHE)await caches.delete(k);await self.clients.claim()})()));
self.addEventListener('fetch',e=>{const u=new URL(e.request.url);
 if(e.request.method!=='GET'||u.origin!==location.origin)return;
 if(e.request.mode==='navigate'){e.respondWith(fetch(e.request).catch(async()=>(await caches.match('offline.html'))||Response.error()));return}
 if(!/\/a\//.test(u.pathname))return;
 e.respondWith((async()=>{const c=await caches.open(CACHE);const hit=await c.match(e.request);if(hit)return hit;
  const r=await fetch(e.request);if(r.ok)c.put(e.request,r.clone());return r})())});
