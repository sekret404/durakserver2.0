const http=require('http'),fs=require('fs'),crypto=require('crypto'),{WebSocketServer}=require('ws');
/* ===== хранилище: профили (хеш токена) и неполученные подарки =====
   По умолчанию пишется в файл DATA_FILE (data.json). На бесплатном Render диск стирается при перезапуске,
   поэтому для надёжности задай UPSTASH_REDIS_REST_URL и UPSTASH_REDIS_REST_TOKEN (бесплатная Redis-база upstash.com). */
const FILE=process.env.DATA_FILE||'data.json',UP=process.env.UPSTASH_REDIS_REST_URL,UT=process.env.UPSTASH_REDIS_REST_TOKEN;
let STORE={tokens:{},gifts:{}},timer=0;
async function load(){try{if(UP){const r=await fetch(UP+'/get/durak',{headers:{Authorization:'Bearer '+UT}}).then(r=>r.json());if(r.result)STORE=JSON.parse(r.result)}else STORE=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch(e){console.log('storage: starting empty',e.code||e.message)}STORE.tokens??={};STORE.gifts??={}}
async function flush(){const s=JSON.stringify(STORE);try{if(UP)await fetch(UP+'/set/durak',{method:'POST',headers:{Authorization:'Bearer '+UT},body:s});else{fs.writeFileSync(FILE+'.tmp',s);fs.renameSync(FILE+'.tmp',FILE)}}catch(e){console.error('save failed:',e.message)}}
const save=()=>{clearTimeout(timer);timer=setTimeout(flush,1500)};
['SIGTERM','SIGINT'].forEach(s=>process.on(s,async()=>{await flush();process.exit(0)}));
/* ===== админ: пароль в переменной окружения ADMIN_PASSWORD (Render → Environment) ===== */
const ADMIN=process.env.ADMIN_PASSWORD||'',NAME=/^[a-z0-9_]{3,16}$/,sha=s=>crypto.createHash('sha256').update(String(s)).digest(),fails=new Map();
const addrOf=q=>String(q.headers['x-forwarded-for']||q.socket.remoteAddress||'').split(',')[0].trim();
const toInt=(v,max)=>Math.max(0,Math.min(max,Math.floor(+v)||0));
function adminCheck(pw,addr){let f=fails.get(addr);if(f?.until&&f.until<=Date.now())fails.delete(addr),f=null;if(f?.until)return'lock';if(!ADMIN)return'off';
  if(crypto.timingSafeEqual(sha(pw),sha(ADMIN))){fails.delete(addr);return'ok'}
  const n=(f?.n||0)+1;fails.set(addr,{n,until:n>=5?Date.now()+300000:0});return'bad'}
function adminGift(ws,addr,m){
  const out=o=>ws.send(JSON.stringify(o)),a=adminCheck(m.pw,addr);
  if(a!=='ok')return out({type:'admin_err',text:{lock:'Слишком много попыток, подожди 5 минут',bad:'Неверный пароль админа',off:'На сервере не задан ADMIN_PASSWORD'}[a]});
  const to=String(m.to||'').toLowerCase().replace(/^@/,'');if(!NAME.test(to))return out({type:'admin_err',text:'Неверный юзернейм'});
  const g={id:crypto.randomUUID(),t:Date.now(),money:toInt(m.money,1e12),gem:toInt(m.gem,1e12),cups:toInt(m.cups,1e9),prem:!!m.prem};
  if(m.ach==='all')g.ach='all';else if(Array.isArray(m.ach))g.ach=[...new Set(m.ach.map(Number).filter(n=>Number.isInteger(n)&&n>=0&&n<200))].slice(0,100);
  if(!(g.money||g.gem||g.cups||g.prem||g.ach==='all'||g.ach?.length))return out({type:'admin_err',text:'Нечего выдавать'});
  const q=STORE.gifts[to]??=[];q.push(g);if(q.length>100)q.shift();save();
  const online=users.get(to)?.ws?.readyState===1;if(online)send(to,{type:'gifts',list:[g]});
  out({type:'admin_ok',to,online,known:!!STORE.tokens[to],id:g.id})}
const users=new Map(),rooms=new Map(); // name -> {token,ws,room}
const srv=http.createServer((q,r)=>r.end('durak server ok'));
const wss=new WebSocketServer({server:srv,maxPayload:4096});
const send=(n,m)=>{const w=users.get(n)?.ws;if(w?.readyState===1)w.send(JSON.stringify(m))};
const R=c=>c%13,U=c=>c/13|0;
const beats=(G,c,a)=>U(c)==U(a)?R(c)>R(a):U(c)==G.tr;
const open=G=>G.t.filter(p=>p.d==null);
const ranks=G=>G.t.flatMap(p=>p.d==null?[R(p.a)]:[R(p.a),R(p.d)]);
const alive=(G,i)=>G.h[i].length||G.d.length;
const next=(G,i)=>{const n=G.h.length;for(let k=1;k<=n;k++){const j=(i+k)%n;if(alive(G,j))return j}return i};
const room=G=>G.take?G.t.length<6:G.t.length<Math.min(G.bito?6:5,G.lim)&&open(G).length<G.h[G.def].length;
const has=(G,i)=>G.h[i].some(c=>ranks(G).includes(R(c)));
const canTr=(G,c)=>{const nx=next(G,G.def);return !!(G.trans&&nx!==G.def&&G.t.length&&G.t.every(q=>q.d==null&&R(q.a)==R(c))&&G.h[nx].length>G.t.length)};
function actors(G){
  if(G.over)return[];
  if(!G.t.length)return[G.att];
  const res=[],beating=!G.take&&open(G).length;
  if(beating)res.push(G.def);
  if(!room(G))return res;
  G.h.forEach((h,p)=>{
    if(p==G.def||!h.length||G.pass.has(p))return;
    if(p!=G.att&&!G.opened)return;
    if(has(G,p)||(p==G.att&&!beating))res.push(p);
  });
  return res;
}
function deal(players,trans){
  const d=[];for(let s=0;s<4;s++)for(let r=4;r<13;r++)d.push(s*13+r);
  for(let i=d.length-1;i>0;i--){const j=Math.random()*(i+1)|0;[d[i],d[j]]=[d[j],d[i]]}
  const h=players.map(()=>d.splice(-6));
  const G={h,d,tr:U(d[0]??h.at(-1)[5]),trc:d[0]??h.at(-1)[5],t:[],att:0,def:1,lim:6,take:false,pass:new Set(),opened:false,bito:false,trans,over:false,loser:-1};
  let best=99;h.forEach((x,i)=>x.forEach(c=>{if(U(c)==G.tr&&R(c)<best){best=R(c);G.att=i}}));
  G.def=next(G,G.att);return G;
}
function play(G,i,c,to){
  const k=G.h[i].indexOf(c);if(k<0||!actors(G).includes(i))return false;
  if(!G.t.length){G.lim=G.h[G.def].length;G.t.push({a:c})}
  else if(i==G.def){
    if(G.take)return false;
    if(to==='tr'){if(!canTr(G,c))return false;const nx=next(G,i);G.h[i].splice(k,1);G.t.push({a:c});G.att=i;G.def=nx;G.opened=false;G.lim=G.h[nx].length;G.pass.clear();return true}
    const q=open(G).find(q=>q.a===to&&beats(G,c,q.a));if(!q)return false;q.d=c;
  }else{if(!room(G)||!ranks(G).includes(R(c)))return false;G.t.push({a:c})}
  G.h[i].splice(k,1);G.pass.clear();return true;
}
function pass(G,i){
  if(!actors(G).includes(i)||!G.t.length)return;
  if(i==G.def){if(!G.take&&open(G).length){G.take=true;G.pass.clear()}return}
  if(!G.take&&open(G).length)return;
  G.pass.add(i);if(i==G.att)G.opened=true;
}
function endRound(G){
  const {att,def,take}=G,n=G.h.length;
  if(take)G.h[def].push(...G.t.flatMap(p=>p.d==null?[p.a]:[p.a,p.d]));else G.bito=true;
  G.t=[];G.take=false;G.pass.clear();G.opened=false;
  const order=[...Array(n)].map((_,k)=>(att+k)%n).filter(p=>p!=def).concat(def);
  order.forEach(p=>{while(G.h[p].length<6&&G.d.length)G.h[p].push(G.d.pop())});
  const left=G.h.map((_,i)=>i).filter(i=>alive(G,i));
  if(left.length<2){G.over=true;G.loser=left[0]??-1;return}
  G.att=take?next(G,def):alive(G,def)?def:next(G,def);G.def=next(G,G.att);
}
function settle(G){
  if(G.over||!G.t.length)return;
  if(!G.take&&open(G).length)return;
  if(!G.h[G.att].length)G.opened=true;
  if(!actors(G).length)endRound(G);
}
function push(rm){
  const G=rm.G;
  rm.players.forEach((name,i)=>send(name,{type:'room',code:rm.code,host:rm.players[0],players:rm.players,trans:rm.trans,
    game:G&&{you:i,hand:G.h[i],counts:G.h.map(h=>h.length),table:G.t,trc:G.trc,deck:G.d.length,att:G.att,def:G.def,take:G.take,can:actors(G),over:G.over,loser:G.loser,left:Math.max(0,rm.end-Date.now())}}));
}
function changed(rm){
  const G=rm.G;clearTimeout(rm.timer);
  settle(G);
  if(!G.over){rm.end=Date.now()+30000;rm.timer=setTimeout(()=>timeout(rm),30000)}
  push(rm);
}
function timeout(rm){
  const G=rm.G;
  for(const i of actors(G)){
    if(!G.t.length){play(G,i,[...G.h[i]].sort((a,b)=>(U(a)==G.tr)-(U(b)==G.tr)||R(a)-R(b))[0]);break}
    pass(G,i);
  }
  changed(rm);
}
function leave(name){
  const u=users.get(name),rm=u&&rooms.get(u.room);if(!rm)return;
  u.room=null;const i=rm.players.indexOf(name);
  if(rm.G&&!rm.G.over){rm.G.over=true;rm.G.loser=i;clearTimeout(rm.timer);push(rm)}
  rm.players.splice(i,1);rm.G=null;send(name,{type:'left'});
  if(!rm.players.length){clearTimeout(rm.timer);rooms.delete(rm.code)}else push(rm);
}
function enter(name,rm){
  if(rm.players.includes(name))return push(rm);
  if(rm.G&&!rm.G.over)return send(name,{type:'error',text:'Игра уже идёт'});
  if(rm.players.length>=6)return send(name,{type:'error',text:'В комнате нет мест'});
  leave(name);rm.G=null;rm.players.push(name);users.get(name).room=rm.code;push(rm);
}
wss.on('connection',(ws,req)=>{
  let me=null;const addr=addrOf(req);
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  ws.on('message',buf=>{try{
    const m=JSON.parse(buf);
    if(m.type==='admin_gift')return adminGift(ws,addr,m);
    if(m.type==='hello'){
      const n=String(m.name).toLowerCase(),token=String(m.token);
      if(me||!/^[a-z0-9_]{3,16}$/.test(n)||token.length<8)return ws.send(JSON.stringify({type:'error',text:'Юзернейм: 3–16 знаков, латиница, цифры, _'}));
      const old=users.get(n);
      if(old&&old.token!==token)return ws.send(JSON.stringify({type:'error',text:'Этот юзернейм занят'}));
      const th=crypto.createHash('sha256').update(token).digest('hex');
      if(STORE.tokens[n]&&STORE.tokens[n]!==th)return ws.send(JSON.stringify({type:'error',text:'Этот юзернейм занят'}));
      if(!STORE.tokens[n]){STORE.tokens[n]=th;save()}
      old?.ws?.close();me=n;users.set(n,{token,ws,room:old?.room??null});
      send(n,{type:'hello',name:n});if(STORE.gifts[n]?.length)send(n,{type:'gifts',list:STORE.gifts[n]});const rm=rooms.get(old?.room);if(rm)push(rm);return;
    }
    if(!me||users.get(me).ws!==ws)return;
    const u=users.get(me),rm=rooms.get(u.room),G=rm?.G,i=rm?.players.indexOf(me);
    if(m.type==='find'){const q=String(m.q).toLowerCase();send(me,{type:'found',list:[...users].filter(([n])=>n!==me&&n.startsWith(q)).slice(0,10).map(([n,x])=>({name:n,online:x.ws?.readyState===1}))})}
    else if(m.type==='status'){send(me,{type:'status',list:(Array.isArray(m.names)?m.names:[]).slice(0,50).map(n=>({name:String(n),online:users.get(n)?.ws?.readyState===1}))})}
    else if(m.type==='create'){let code;do code=String(1000+Math.random()*9000|0);while(rooms.has(code));const r={code,players:[],trans:!!m.trans,G:null,end:0};rooms.set(code,r);enter(me,r)}
    else if(m.type==='join'){const r=rooms.get(String(m.code));r?enter(me,r):send(me,{type:'error',text:'Комната не найдена'})}
    else if(m.type==='invite'&&rm)send(String(m.to),{type:'invite',from:me,code:rm.code});
    else if(m.type==='gift_ack'){const ids=(Array.isArray(m.ids)?m.ids:[]).slice(0,100).map(String);STORE.gifts[me]=(STORE.gifts[me]||[]).filter(g=>!ids.includes(g.id));if(!STORE.gifts[me].length)delete STORE.gifts[me];save()}
    else if(m.type==='leave')leave(me);
    else if(m.type==='start'&&rm&&i===0&&(!G||G.over)){if(rm.players.length<2)return send(me,{type:'error',text:'Нужно минимум 2 игрока'});rm.G=deal(rm.players,rm.trans);changed(rm)}
    else if(G&&!G.over&&m.type==='play'){if(play(G,i,m.card,m.to))changed(rm)}
    else if(G&&!G.over&&m.type==='pass'){pass(G,i);changed(rm)}
  }catch(e){console.error(e.message)}});
  ws.on('close',()=>{const u=users.get(me);if(!u||u.ws!==ws)return;
    // one minute to reconnect before forfeiting
    setTimeout(()=>{if(users.get(me)?.ws===ws)leave(me)},60000)});
});
setInterval(()=>wss.clients.forEach(w=>{if(!w.alive)return w.terminate();w.alive=false;w.ping()}),25000);
load().then(()=>srv.listen(process.env.PORT||10000,'0.0.0.0',()=>console.log('listening',srv.address().port,UP?'(storage: upstash)':'(storage: file)',ADMIN?'':'(ADMIN_PASSWORD not set)')));
