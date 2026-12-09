const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,MAX=12,RK=10,NMAPS=4;
const ADMIN_NICK=process.env.ADMIN_NICK||'Wimtivr',ADMIN_PASS=process.env.ADMIN_PASS||'';
const FILE=path.join(process.env.DATA_DIR||__dirname,'accounts.json');
let DB={users:{},bans:[]};try{DB=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch(e){}
if(!DB.users)DB.users={};if(!Array.isArray(DB.bans))DB.bans=[];
const save=()=>{try{fs.writeFileSync(FILE,JSON.stringify(DB))}catch(e){}};
const J=o=>JSON.stringify(o),sha=s=>crypto.createHash('sha256').update(s).digest();
const same=(a,b)=>crypto.timingSafeEqual(sha(a),sha(b));
const hash=(p,s)=>crypto.scryptSync(p,s,32).toString('hex');
const send=(w,o)=>{if(w.readyState===1)w.send(J(o))};
const rooms=new Map();let nid=1;
const srv=http.createServer((q,r)=>{
  if(q.url==='/health'){r.writeHead(200);return r.end('ok')}
  if(q.url==='/'||q.url.startsWith('/?')||q.url==='/index.html'){r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});return fs.createReadStream(path.join(__dirname,'index.html')).pipe(r)}
  const T={'/manifest.webmanifest':'application/manifest+json','/sw.js':'text/javascript','/icon-192.png':'image/png','/icon-512.png':'image/png'};
  if(T[q.url]){const f=path.join(__dirname,q.url.slice(1));if(fs.existsSync(f)){r.writeHead(200,{'Content-Type':T[q.url]});return fs.createReadStream(f).pipe(r)}}
  r.writeHead(404);r.end();
});
const wss=new WebSocketServer({server:srv,maxPayload:4096});
function leaveRoom(w){const r=w.room;if(r){r.players.delete(w);if(!r.players.size)rooms.delete(r.id)}w.room=null;w.joined=false;w.pr={}}
function joinRoom(w,r){if(r.players.size>=MAX)return send(w,{t:'err',m:'Serwer pełny.'});leaveRoom(w);r.players.add(w);w.room=r;w.joined=true;send(w,{t:'hi',me:w.id,r:r.id,map:r.map,pub:r.pub})}
function mkRoom(w,map,pub){let id;do{id=String.fromCharCode(97+map)+Math.random().toString(36).slice(2,5)}while(rooms.has(id)||id.length<4);const r={id,map,pub,name:w.nick,players:new Set(),lock:0};rooms.set(id,r);joinRoom(w,r)}
function doAuth(w,d,reg){
  const n=String(d.n||''),p=String(d.p||''),bad=m=>send(w,{t:'auth',ok:0,err:m});
  if(w.fails>=8){w.close();return}
  if(!/^[A-Za-z0-9_]{3,12}$/.test(n))return bad('Nick: 3-12 znaków (litery, cyfry, _).');
  if(p.length<6||p.length>64)return bad('Hasło: 6-64 znaków.');
  const k=n.toLowerCase(),isAdm=k===ADMIN_NICK.toLowerCase();
  if(DB.bans.includes(k))return bad('To konto jest zablokowane.');
  if(isAdm){
    if(reg)return bad('Ten nick jest zarezerwowany.');
    if(!ADMIN_PASS)return bad('Konto admina nie jest skonfigurowane na serwerze (brak ADMIN_PASS).');
    if(!same(p,ADMIN_PASS)){w.fails++;return bad('Zły nick lub hasło.')}
  }else if(reg){
    if(DB.users[k])return bad('Ten nick jest zajęty.');
    const s=crypto.randomBytes(8).toString('hex');DB.users[k]={s,h:hash(p,s)};save();
  }else{
    const u=DB.users[k];if(!u||hash(p,u.s)!==u.h){w.fails++;return bad('Zły nick lub hasło.')}
  }
  wss.clients.forEach(o=>{if(o!==w&&o.auth&&o.nick.toLowerCase()===k){send(o,{t:'kicked',m:'Zalogowano na innym urządzeniu.'});o.close()}});
  w.auth=true;w.admin=isAdm;w.nick=isAdm?ADMIN_NICK:n;
  send(w,{t:'auth',ok:1,n:w.nick,admin:isAdm});
}
function adm(w,d){
  if(!w.admin)return;const n=String(d.n||'');
  if(d.c==='unban'){const k=n.toLowerCase();DB.bans=DB.bans.filter(x=>x!==k);save();return send(w,{t:'err',m:'Odbanowano '+n+'.'})}
  if(!w.room)return;const t=[...w.room.players].find(x=>x.nick===n);if(!t||t===w||t.admin)return;
  if(d.c==='kill')send(t,{t:'kill'});
  else if(d.c==='kick'){leaveRoom(t);send(t,{t:'kicked',m:'Wyrzucono z serwera.'})}
  else if(d.c==='ban'){const k=n.toLowerCase();if(!DB.bans.includes(k)){DB.bans.push(k);save()}send(t,{t:'kicked',m:'Zostałeś zbanowany.'});t.close()}
}
const N=v=>Number.isFinite(v)?v:0,S=v=>typeof v==='string'?v.slice(0,10):null;
wss.on('connection',ws=>{
  ws.id='p'+(nid++);ws.nick='';ws.auth=false;ws.admin=false;ws.fails=0;ws.alive=true;ws.room=null;ws.pr={};ws.joined=false;
  ws.on('pong',()=>{ws.alive=true});
  ws.on('message',m=>{
    let d;try{d=JSON.parse(m)}catch(e){return}if(!d||typeof d!=='object')return;
    if(d.t==='reg'||d.t==='login')return doAuth(ws,d,d.t==='reg');
    if(!ws.auth)return send(ws,{t:'err',m:'Zaloguj się.'});
    switch(d.t){
      case 'ls':send(ws,{t:'list',a:[...rooms.values()].filter(r=>r.pub).map(r=>({id:r.id,map:r.map,name:r.name,n:r.players.size,max:MAX}))});break;
      case 'quick':{let b=null;rooms.forEach(r=>{if(r.pub&&r.players.size<MAX&&(!b||r.players.size>b.players.size))b=r});if(b)joinRoom(ws,b);else mkRoom(ws,Math.floor(Math.random()*NMAPS),true);break}
      case 'mk':mkRoom(ws,Math.max(0,Math.min(NMAPS-1,d.map|0)),!!d.pub);break;
      case 'join':{const r=typeof d.r==='string'&&/^[a-z0-9]{3,8}$/.test(d.r)&&rooms.get(d.r);if(r)joinRoom(ws,r);else send(ws,{t:'err',m:'Nie ma takiego serwera.'});break}
      case 'leave':leaveRoom(ws);break;
      case 'p':{const p=d.p;if(ws.room&&p&&typeof p==='object')ws.pr={x:N(p.x),y:N(p.y),a:N(p.a),hp:N(p.hp),k:N(p.k),sh:N(p.sh),sa:N(p.sa),hn:N(p.hn),dn:N(p.dn),em:N(p.em),et:N(p.et),sk:N(p.sk),ht:S(p.ht),db:S(p.db),nm:ws.nick};break}
      case 'adm':adm(ws,d);break;
    }
  });
  ws.on('close',()=>leaveRoom(ws));
});
setInterval(()=>{
  const now=Date.now();
  rooms.forEach(r=>{
    const ps=[...r.players].filter(w=>w.joined&&typeof w.pr.x==='number');
    const m=J({t:'s',a:ps.map(w=>({id:w.id,p:w.pr}))});
    r.players.forEach(w=>{if(w.readyState===1)w.send(m)});
    if(now>r.lock){
      const win=ps.find(w=>w.pr.k>=RK);
      if(win){r.lock=now+4500;const mm=J({t:'win',n:win.nick});r.players.forEach(w=>{if(w.readyState===1)w.send(mm);if(w.pr)w.pr.k=0})}
    }
  });
},50);
setInterval(()=>{wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()})},30000);
srv.listen(PORT,()=>console.log('Gra działa na porcie '+PORT));
