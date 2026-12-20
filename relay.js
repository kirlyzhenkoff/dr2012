/*
 * Olga quiz encrypted online relay. Hosts and phones use MQTT over secure
 * WebSocket; no WebRTC, shared Wi-Fi, local server or account required.
 * Public brokers carry only AES-GCM ciphertext and opaque topic identifiers.
 */
(function(root){
'use strict';
const BROKERS=['wss://broker.emqx.io:8084/mqtt','wss://test.mosquitto.org:8081/mqtt'];
const te=new TextEncoder(),td=new TextDecoder();
const hex=x=>Array.from(new Uint8Array(x),n=>n.toString(16).padStart(2,'0')).join('');
const random=(n=16)=>hex(crypto.getRandomValues(new Uint8Array(n)));
const fromHex=s=>Uint8Array.from(s.match(/../g)||[],n=>parseInt(n,16));
const sha=async s=>new Uint8Array(await crypto.subtle.digest('SHA-256',te.encode(s)));
const b64=x=>btoa(Array.from(new Uint8Array(x),c=>String.fromCharCode(c)).join(''));
const un64=s=>Uint8Array.from(atob(s),x=>x.charCodeAt(0));
async function roleKey(room,secret,pin){
 if(!/^[a-f0-9]{32}$/.test(secret))throw Error('Нужна новая ссылка с QR-кода ведущего');
 const material=await crypto.subtle.importKey('raw',fromHex(secret),'HKDF',false,['deriveBits','deriveKey']);
 const salt=te.encode('olga-quiz-v4:'+room);
 const info=te.encode('pin:'+pin);
 const bits=await crypto.subtle.deriveBits({name:'HKDF',hash:'SHA-256',salt,info},material,256);
 const key=await crypto.subtle.importKey('raw',bits,'AES-GCM',false,['encrypt','decrypt']);
 const topic='olga/v4/'+hex(await sha('topic:'+hex(bits))).slice(0,40);
 return {key,topic};
}
async function encode(key,obj){
 const iv=crypto.getRandomValues(new Uint8Array(12));
 const out=await crypto.subtle.encrypt({name:'AES-GCM',iv},key,te.encode(JSON.stringify(obj)));
 return JSON.stringify({i:b64(iv),d:b64(out)});
}
async function decode(key,payload){
 const p=JSON.parse(payload.toString());
 if(typeof p.i!=='string'||typeof p.d!=='string'||p.d.length>40000)throw Error('Invalid packet');
 return JSON.parse(td.decode(await crypto.subtle.decrypt({name:'AES-GCM',iv:un64(p.i)},key,un64(p.d))));
}
function transport(topics,onMessage,onStatus){
 if(!root.mqtt?.connect)throw Error('Библиотека онлайн-связи не загрузилась. Обновите страницу.');
 const clients=[],ready=new Set();
 let closed=false;
 const status=()=>onStatus?.(ready.size);
 for(const endpoint of BROKERS){
  try{
   const c=root.mqtt.connect(endpoint,{clientId:'olga-'+random(10),protocolVersion:4,clean:true,keepalive:20,connectTimeout:8000,reconnectPeriod:3000,queueQoSZero:false,resubscribe:false});
   clients.push(c);
   c.on('connect',()=>{
    if(closed)return;
    c.subscribe(topics,{qos:1},(err,granted)=>{
     if(closed)return;
     if(!err&&(!granted||granted.every(g=>g.qos<128))){ready.add(c);status()}else{ready.delete(c);status();try{c.reconnect()}catch{}}
    });
   });
   const lost=()=>{if(ready.delete(c))status()};
   c.on('close',lost);c.on('offline',lost);c.on('error',lost);
   c.on('message',(topic,payload)=>{if(!closed)Promise.resolve(onMessage(topic,payload)).catch(()=>{})});
  }catch{}
 }
 return {get online(){return ready.size>0},send(topic,payload){for(const c of ready)try{c.publish(topic,payload,{qos:1,retain:false})}catch{}},close(){closed=true;for(const c of clients)try{c.end(true)}catch{}ready.clear()}};
}
async function host({room,secret,pins,onStatus,onJoin,onVote,onLeave}){
 const configs={};for(const [role,pin] of Object.entries(pins))configs[role]=await roleKey(room,secret,pin);
 const active={},seen={};let rev=0,net=null,closed=false;
 const byTopic=Object.fromEntries(Object.entries(configs).map(([role,c])=>[c.topic+'/up',role]));
 async function send(role,id,view){
  if(closed||!net)return;
  const obj={type:'view',id,rev:++rev,view};
  const encrypted=await encode(configs[role].key,obj);
  if(!closed)net.send(configs[role].topic+'/down/'+id,encrypted);
 }
 net=transport(Object.keys(byTopic),async(topic,raw)=>{
  const role=byTopic[topic];if(!role)return;
  let m;try{m=await decode(configs[role].key,raw)}catch{return}
  if(!m||!/^[a-f0-9]{20}$/.test(m.id||''))return;
  if(m.type==='hello'){
   const same=active[role]===m.id;
   active[role]=m.id;seen[role]=Date.now();
   const conn={id:m.id,send:view=>send(role,m.id,view)};
   onJoin(role,conn,same);return;
  }
  if(active[role]!==m.id)return;
  seen[role]=Date.now();
  if(m.type==='vote')onVote(role,m);
  if(m.type==='leave'){delete active[role];delete seen[role];onLeave?.(role,m.id)}
 },onStatus);
 const sweep=setInterval(()=>{for(const r of Object.keys(active))if(Date.now()-seen[r]>22000){const id=active[r];delete active[r];delete seen[r];onLeave?.(r,id)}},4000);
 return{close(){closed=true;clearInterval(sweep);net?.close()}};
}
async function join({room,secret,pin,onStatus,onView,onStale}){
 const cfg=await roleKey(room,secret,pin),id=random(10);let net=null,closed=false,lastRev=-1,lastView=null,pending=null,lastRx=Date.now(),lastRestart=0;
 async function send(m){if(closed||!net?.online)return;const encrypted=await encode(cfg.key,{...m,id});if(!closed)net?.send(cfg.topic+'/up',encrypted)}
 const hello=()=>send({type:'hello'});
 const receive=async(topic,raw)=>{
  let m;try{m=await decode(cfg.key,raw)}catch{return}
  if(closed||m?.type!=='view'||m.id!==id||!Number.isFinite(m.rev)||m.rev<=lastRev)return;
  lastRev=m.rev;lastView=m.view;lastRx=Date.now();
  if(pending&&(lastView.index!==pending.index||lastView.submitted||lastView.reveal||lastView.phase!=='blitz'))pending=null;
  onView(lastView);
 };
 function open(){net=transport([cfg.topic+'/down/'+id],receive,n=>{if(closed)return;onStatus?.(n);if(n)hello()});hello()}
 function refresh(force=false){if(closed)return;hello();if(pending)send(pending);if((force||Date.now()-lastRx>9000)&&Date.now()-lastRestart>3000){lastRestart=Date.now();lastRx=lastRestart;onStale?.();net?.close();open()}}
 const wake=()=>{if(!root.document||root.document.visibilityState!=='hidden')refresh(Date.now()-lastRx>3000)};
 root.addEventListener?.('online',wake);root.addEventListener?.('focus',wake);root.document?.addEventListener('visibilitychange',wake);
 open();
 const tick=setInterval(()=>refresh(),1800);
 return{refresh:()=>refresh(true),vote(index,choice){if(![0,1].includes(choice))return;pending={type:'vote',index,choice};send(pending)},close(){closed=true;clearInterval(tick);net?.close();root.removeEventListener?.('online',wake);root.removeEventListener?.('focus',wake);root.document?.removeEventListener('visibilitychange',wake)}};
}
root.OlgaRelay={host,join,random,_codec:{roleKey,encode,decode}};
})(typeof window==='undefined'?globalThis:window);
