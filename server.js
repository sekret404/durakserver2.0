const http=require('http'),{WebSocketServer}=require('ws');
const crypto=require('crypto');
// ===== выдача игрокам (админ) =====
// ADMIN_HASH: sha256 админ-пароля (переменная окружения перекрывает значение по умолчанию)
const ADMIN_HASH=(process.env.ADMIN_HASH||'c77234480773d4ff738f1c442a926c20550e31e4e004305dac6801b8f7e9fc71').toLowerCase();
// необязательно: Upstash Redis, чтобы подарки для офлайн-игроков переживали перезапуск сервера
const RURL=process.env.UPSTASH_REDIS_REST_URL,RTOK=process.env.UPSTASH_REDIS_REST_TOKEN;
const GIFT_TTL=30*864e5,mem=new Map(); // name -> Map(id -> gift)
let afail=0,alock=0;
const adminOk=p=>{const h=crypto.createHash('sha256').update(String(p??'')).digest(),e=Buffer.from(ADMIN_HASH,'hex');return e.length===32&&crypto.timingSafeEqual(h,e)};
const rcmd=async a=>{const r=await fetch(RURL,{method:'POST',headers:{Authorization:'Bearer '+RTOK},body:JSON.stringify(a)}),j=await r.json();if(j.error)throw new Error(j.error);return j.result};
const gAdd=async(n,g)=>{if(!mem.has(n))mem.set(n,new Map());mem.get(n).set(g.id,g);if(RURL)try{await rcmd(['HSET','gift:'+n,g.id,JSON.stringify(g)]);await rcmd(['EXPIRE','gift:'+n,String(GIFT_TTL/1000)])}catch(e){console.error('redis',e.message)}};
const gList=async n=>{const m=new Map(mem.get(n)||[]);if(RURL)try{for(const v of (await rcmd(['HVALS','gift:'+n]))||[]){try{const g=JSON.parse(v);m.set(g.id,g)}catch(e){}}}catch(e){console.error('redis',e.message)}return [...m.values()].filter(g=>Date.now()-g.t<GIFT_TTL)};
const gDel=async(n,ids)=>{ids.forEach(i=>mem.get(n)?.delete(i));if(RURL&&ids.length)try{await rcmd(['HDEL','gift:'+n,...ids])}catch(e){console.error('redis',e.message)}};
const gNum=v=>Math.max(0,Math.min(1e12,Math.floor(+v)||0));
const gPrem=v=>{v=Math.floor(+v)||0;return v==-1||v==-2||(v>=1&&v<=3650)?v:0};
const gAch=a=>a==='all'?'all':Array.isArray(a)?[...new Set(a.filter(i=>Number.isInteger(i)&&i>=0&&i<500))].slice(0,500):[];
const users=new Map(),rooms=new Map(); // name -> {token,ws,room}
const srv=http.createServer((q,r)=>r.end('durak server ok'));
const wss=new WebSocketServer({server:srv,maxPayload:1048576});
const send=(n,m)=>{const w=users.get(n)?.ws;if(w?.readyState===1)w.send(JSON.stringify(m))};
const deliver=n=>gList(n).then(l=>l.forEach(g=>send(n,{type:'gift',...g}))).catch(e=>console.error(e.message));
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
wss.on('connection',ws=>{
  let me=null;
  ws.alive=true;ws.on('pong',()=>ws.alive=true);ws.on('error',()=>{});
  ws.on('message',buf=>{try{
    const m=JSON.parse(buf);
    if(m.type==='hello'){
      const n=String(m.name).toLowerCase(),token=String(m.token);
      if(me||!/^[a-z0-9_]{3,16}$/.test(n)||token.length<8)return ws.send(JSON.stringify({type:'error',text:'Юзернейм: 3–16 знаков, латиница, цифры, _'}));
      const old=users.get(n);
      if(old&&old.token!==token)return ws.send(JSON.stringify({type:'error',text:'Этот юзернейм занят'}));
      old?.ws?.close();me=n;users.set(n,{token,ws,room:old?.room??null});
      send(n,{type:'hello',name:n});deliver(n);const rm=rooms.get(old?.room);if(rm)push(rm);return;
    }
    if(!me||users.get(me).ws!==ws)return;
    const u=users.get(me),rm=rooms.get(u.room),G=rm?.G,i=rm?.players.indexOf(me);
    if(m.type==='find'){const q=String(m.q).toLowerCase();send(me,{type:'found',list:[...users].filter(([n])=>n!==me&&n.startsWith(q)).slice(0,10).map(([n,x])=>({name:n,online:x.ws?.readyState===1}))})}
    else if(m.type==='status'){send(me,{type:'status',list:(Array.isArray(m.names)?m.names:[]).slice(0,50).map(n=>({name:String(n),online:users.get(n)?.ws?.readyState===1}))})}
    else if(m.type==='create'){let code;do code=String(1000+Math.random()*9000|0);while(rooms.has(code));const r={code,players:[],trans:!!m.trans,G:null,end:0};rooms.set(code,r);enter(me,r)}
    else if(m.type==='join'){const r=rooms.get(String(m.code));r?enter(me,r):send(me,{type:'error',text:'Комната не найдена'})}
    else if(m.type==='invite'&&rm)send(String(m.to),{type:'invite',from:me,code:rm.code});
    else if(m.type==='relay'&&typeof m.to==='string'){send(m.to,{type:'relay',from:me,data:m.data})}
    else if(m.type==='admin'){
      if(Date.now()<alock)return send(me,{type:'error',text:'Сервер: подожди минуту после неверных попыток'});
      if(!adminOk(m.pass)){if(++afail>=5){afail=0;alock=Date.now()+60000}return send(me,{type:'error',text:'Сервер: неверный админ-пароль'})}
      afail=0;const to=String(m.to||'').toLowerCase().replace(/^@/,'');
      if(!/^[a-z0-9_]{3,16}$/.test(to))return send(me,{type:'error',text:'Сервер: неверный юзернейм'});
      const g={id:crypto.randomBytes(6).toString('hex'),money:gNum(m.money),gem:gNum(m.gem),prem:gPrem(m.prem),ach:gAch(m.ach),t:Date.now()};
      if(!g.money&&!g.gem&&!g.prem&&!(g.ach==='all'||g.ach.length))return send(me,{type:'error',text:'Сервер: нечего выдавать'});
      const who=me;gAdd(to,g).then(()=>{const on=users.get(to)?.ws?.readyState===1;if(on)send(to,{type:'gift',...g});send(who,{type:'admin_ok',to,online:on,id:g.id})}).catch(e=>console.error(e.message));
    }
    else if(m.type==='gack'&&Array.isArray(m.ids))gDel(me,m.ids.slice(0,50).map(String));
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
srv.listen(process.env.PORT||10000,'0.0.0.0',()=>console.log('listening',srv.address().port));
