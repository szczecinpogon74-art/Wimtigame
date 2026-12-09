const C='strz-1';
self.addEventListener('install',e=>{self.skipWaiting();e.waitUntil(caches.open(C).then(c=>c.addAll(['/'])).catch(()=>{}))});
self.addEventListener('activate',e=>e.waitUntil(self.clients.claim()));
self.addEventListener('fetch',e=>{if(e.request.method!=='GET')return;e.respondWith(fetch(e.request).then(r=>{if(e.request.mode==='navigate'){const k=r.clone();caches.open(C).then(c=>c.put('/',k))}return r}).catch(()=>caches.match(e.request).then(m=>m||caches.match('/'))))});
