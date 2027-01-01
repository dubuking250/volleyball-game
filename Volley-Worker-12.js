// Volley Arcade 12 · Cloudflare Workers (ES module)
// Existing deployment: keep the class name registered for your Durable Object.
// Replace "VolleyballRoom" below if the registered class has another name.
// ROOMS = Durable Object namespace. A single binding is also detected automatically.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const match = /^\/room\/([A-Za-z0-9_-]{1,64})\/?$/.exec(url.pathname);
    if (!match) return new Response('Volley Arcade 12 · /room/<code>', {status:404});
    if (request.method !== 'GET' || request.headers.get('Upgrade')?.toLowerCase() !== 'websocket')
      return new Response('WebSocket required', {status:426});
    const candidates = Object.values(env).filter(n=>typeof n?.idFromName==='function' && typeof n.get==='function');
    const rooms = env.ROOMS ?? env.VOLLEY_ROOMS ?? env.ROOM ?? (candidates.length===1 ? candidates[0] : null);
    if (!rooms) return new Response('Configure the ROOMS Durable Object binding', {status:500});
    const id=rooms.idFromName('v12:'+match[1].toUpperCase());
    let stub;
    try{stub=rooms.get(id,{locationHint:'apac-ne'})}
    catch{stub=rooms.get(id,{locationHint:'apac'})}
    const headers=new Headers(request.headers);
    headers.set('X-Volley-Edge',request.cf?.colo||'');
    return stub.fetch(new Request(request,{headers}));
  }
};

const admin = new Set(['board','invite','begin','restart','pause','ticks','lobby','wait']);
const client = new Set(['order','hello','input','pauseRequest','return']);
// A request sent by the object approximates its site. The visitor's inbound
// request.cf.colo is distinct and must never decide a room's location.
async function probeSite(){
  const ctl=new AbortController();
  const timer=setTimeout(()=>ctl.abort(),2800);
  try{
    const r=await fetch('https://www.cloudflare.com/cdn-cgi/trace',{signal:ctl.signal,redirect:'manual',headers:{'Cache-Control':'no-cache'}});
    if(!r.ok)return '';
    return (await r.text()).match(/^colo=([A-Z]{3})\s*$/m)?.[1]||'';
  }catch{return ''}finally{clearTimeout(timer)}
}
const nearSites=new Set('ICN GMP SEL PUS CJU TAE NRT HND KIX ITM FUK OKA CTS NGO SDJ HIJ KMQ'.split(' '));
const seats = ['home1','home2','away1','away2'];

export class VolleyballRoom {
  constructor(ctx, env) {
    this.ctx=ctx;
    this.members=new Map();
    for(const ws of ctx.getWebSockets()){
      const p=ws.deserializeAttachment();
      if(p?.id && !p.left) this.members.set(ws,p);
    }
  }
  list(){return [...this.members.values()].sort((a,b)=>a.order-b.order)}
  send(ws,m){try{ws.send(JSON.stringify(m))}catch{}}
  notify(type,p){
    const roster=this.list();
    const message={type,id:p.id,seat:p.seat,players:roster.length,host:roster[0]?.id,roster};
    for(const ws of this.members.keys())this.send(ws,message);
  }
  async fetch(request){
    const creating=new URL(request.url).searchParams.get('create')==='1';
    const edgeColo=request.headers.get('X-Volley-Edge')||'';
    const colo=this.list()[0]?.colo||await (this.probe??=probeSite());
    if(!colo)this.probe=null;
    const [browser,ws]=Object.values(new WebSocketPair());
    const reply=()=>new Response(null,{status:101,webSocket:browser});
    const all=this.list();
    if(creating&&(all.length||!nearSites.has(colo))){
      ws.accept();
      this.send(ws,{type:'retry',reason:all.length?'busy':colo?'region':'unknown',colo,edgeColo});
      ws.close(4008,'Try another code');
      return reply();
    }
    if(all.length>=4){
      ws.accept();
      this.send(ws,{type:'full',message:'정원 4명이 모두 입장했습니다.'});
      ws.close(4004,'Room full');
      return reply();
    }
    const seat=seats.find(s=>!all.some(p=>p.seat===s));
    const p={id:crypto.randomUUID(),seat,colo,order:(all.at(-1)?.order||0)+1};
    this.ctx.acceptWebSocket(ws);
    ws.serializeAttachment(p);
    this.members.set(ws,p);
    this.send(ws,{type:'welcome',v:12,colo,edgeColo,side:all.length?'right':'left',id:p.id,host:all[0]?.id||p.id,
      seat,players:this.members.size,roster:this.list()});
    this.notify('presence',p);
    return reply();
  }
  webSocketMessage(ws,raw){
    const p=this.members.get(ws);
    if(!p || typeof raw!=='string' || raw.length>49152)return;
    let m;
    try{m=JSON.parse(raw)}catch{return}
    if(m?.type!=='volley'||m.v!==12)return;
    const owner=this.list()[0].id, isHost=owner===p.id;
    const k=m.kind, probe=k==='ping'||k==='pong';
    if(!probe && !(isHost?admin:client).has(k))return;
    if(!isHost&&raw.length>2048)return;
    // Socket identity, never a client-supplied player ID.
    m.from=p.id;
    if(k==='hello'){
      if(!m.data || typeof m.data.name!=='string')return;
      m.seat=p.seat;
    }
    if(k==='input' && (!Array.isArray(m.cmd)||m.cmd.length!==6))return;
    const packet=JSON.stringify(m);
    for(const [socket,target] of this.members){
      if(socket===ws || (!isHost && target.id!==owner))continue;
      if((k==='pong'||k==='wait') && m.to!==target.id)continue;
      try{socket.send(packet)}catch{}
    }
  }
  leave(ws){
    const p=this.members.get(ws);
    if(!p)return;
    this.members.delete(ws);
    try{ws.serializeAttachment({...p,left:true})}catch{}
    this.notify('leave',p);
  }
  webSocketClose(ws,code,reason,wasClean){
    this.leave(ws);
    try{ws.close(1000,'Bye')}catch{}
  }
  webSocketError(ws,error){
    this.leave(ws);
    try{ws.close(1011,'WebSocket error')}catch{}
  }
}
