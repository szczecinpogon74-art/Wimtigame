const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,rooms=new Map();let nid=1;
const srv=http.createServer((q,r)=>{
  if(q.url==='/health'){r.writeHead(200);return r.end('ok')}
  if(q.url==='/'||q.url.startsWith('/?')||q.url==='/index.html'){r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});return fs.createReadStream(path.join(__dirname,'index.html')).pipe(r)}
  r.writeHead(404);r.end();
});
const wss=new WebSocketServer({server:srv,maxPayload:4096});
function leave(ws){const s=rooms.get(ws.room);if(s){s.delete(ws);if(!s.size)rooms.delete(ws.room)}ws.room=null}
wss.on('connection',ws=>{
  ws.id='p'+(nid++);ws.room=null;ws.pr={};ws.alive=true;
  ws.on('pong',()=>{ws.alive=true});
  ws.on('message',m=>{
    let d;try{d=JSON.parse(m)}catch(e){return}
    if(d.t==='join'&&typeof d.r==='string'&&/^[a-z0-9]{3,12}$/.test(d.r)){
      leave(ws);let s=rooms.get(d.r);if(!s)rooms.set(d.r,s=new Set());
      if(s.size>=12)return;
      ws.room=d.r;s.add(ws);ws.send(JSON.stringify({t:'hi',id:ws.id}));
    }else if(d.t==='p'&&ws.room&&d.p&&typeof d.p==='object'&&JSON.stringify(d.p).length<600){ws.pr=d.p}
  });
  ws.on('close',()=>leave(ws));
});
setInterval(()=>{rooms.forEach(s=>{const m=JSON.stringify({t:'s',a:[...s].map(w=>({id:w.id,p:w.pr}))});s.forEach(w=>{if(w.readyState===1)w.send(m)})})},50);
setInterval(()=>{wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()})},30000);
srv.listen(PORT,()=>console.log('Gra działa na porcie '+PORT));
