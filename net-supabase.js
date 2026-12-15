/* 风铃原野 独立版：用 Supabase 做帐号、云端存档、同玩连线。
   游戏本体不用改：这里提供跟 Claude 版一样的 window.claude 介面。 */
(function(){
'use strict';
var C=window.FENGLING_CONFIG||{};
var LS=window.localStorage;
var PFX='fengling';            // 游戏自己的存档 key 都以这个开头
var LT='fengling-zlt';         // 最后一次本机改动的时间（跟著存档一起同步）
var OWN='fengowner';           // 现在本机的存档属于谁（'' = 没登入的访客）
var sb=null;
try{sb=window.supabase.createClient(C.supabaseUrl,C.supabaseKey,{auth:{persistSession:true,autoRefreshToken:true,detectSessionInUrl:true,storage:window.localStorage}})}catch(e){console.warn('Supabase 设定有误',e)}

/* ---------- 记录本机存档什么时候改过 ---------- */
var rawSet=Storage.prototype.setItem,rawRemove=Storage.prototype.removeItem;
function touch(k){if(k&&k.indexOf(PFX)===0&&k!==LT)rawSet.call(LS,LT,String(Date.now()))}
Storage.prototype.setItem=function(k,v){rawSet.call(this,k,v);if(this===LS)touch(k)};
Storage.prototype.removeItem=function(k){rawRemove.call(this,k);if(this===LS)touch(k)};
function gameKeys(){var a=[];for(var i=0;i<LS.length;i++){var k=LS.key(i);if(k&&k.indexOf(PFX)===0)a.push(k)}return a}
function localT(){return +LS.getItem(LT)||0}
function hasLocalSave(){return gameKeys().some(function(k){return k!==LT&&k.indexOf('-nick')<0})}

/* 同一台装置给不同人玩：每个人的存档分开放 */
function stash(owner){gameKeys().forEach(function(k){rawSet.call(LS,'stash:'+owner+':'+k,LS.getItem(k));rawRemove.call(LS,k)})}
function unstash(owner){var p='stash:'+owner+':',ks=[];for(var i=0;i<LS.length;i++){var k=LS.key(i);if(k&&k.indexOf(p)===0)ks.push(k)}ks.forEach(function(k){rawSet.call(LS,k.slice(p.length),LS.getItem(k));rawRemove.call(LS,k)})}
function switchOwner(to){var cur=LS.getItem(OWN)||'';if(cur===to)return;stash(cur);unstash(to);rawSet.call(LS,OWN,to)}

/* ---------- 云端存档 ---------- */
var user=null,upT=0,syncing=false,lastErr='';
function pack(){var o={};gameKeys().forEach(function(k){o[k]=LS.getItem(k)});return{keys:o,t:localT()}}
function unpack(d){gameKeys().forEach(function(k){rawRemove.call(LS,k)});var o=d&&d.keys||{};for(var k in o)if(k.indexOf(PFX)===0)rawSet.call(LS,k,o[k]);rawSet.call(LS,LT,String(d&&d.t||Date.now()))}
async function pull(){var r=await sb.from('saves').select('data').eq('user_id',user.id).maybeSingle();if(r.error)throw r.error;return r.data&&r.data.data}
async function push(force){if(!user||syncing)return;var t=localT();if(!force&&t<=upT)return;syncing=true;pill();
  try{var r=await sb.from('saves').upsert({user_id:user.id,data:pack(),updated_at:new Date().toISOString()});if(r.error)throw r.error;upT=t;lastErr=''}
  catch(e){lastErr=(e&&e.message)||'同步失败'}finally{syncing=false;pill()}}
function hasStash(owner){var p='stash:'+owner+':';for(var i=0;i<LS.length;i++){var k=LS.key(i);if(k&&k.indexOf(p)===0)return true}return false}
async function reconcile(){var cloud=await pull();var cur=LS.getItem(OWN)||'';
  if(cur!==user.id){if(!cloud&&cur===''&&hasLocalSave()&&!hasStash(user.id))rawSet.call(LS,OWN,user.id); // 第一次登入：把本机原本的进度收进这个帐号
    else switchOwner(user.id)}
  if(cloud&&cloud.t>localT()){unpack(cloud);upT=cloud.t}   // 云端比较新：用云端
  else if(hasLocalSave()){await push(true)}                  // 本机比较新或云端没有：上传
}
setInterval(function(){push(false)},20000);
document.addEventListener('visibilitychange',function(){if(document.visibilityState==='hidden')push(false)});
addEventListener('pagehide',function(){push(false)});

/* ---------- 同玩连线（Supabase Realtime broadcast） ---------- */
var me=(window.crypto&&crypto.randomUUID)?crypto.randomUUID():String(Math.random()).slice(2)+Date.now();
var others=new Map(),myP={},myObj=null,ch=null,joined=false,connCb=[],peerCb=[],errCb=[],lastSend=0,lastKey='',lastStr='';
var FAST=300,SLOW=4000,STALE=20000;   // 同地图 0.3 秒一次；不同地图 4 秒一次（省免费额度）
function fire(a){a.forEach(function(f){try{f()}catch(e){}})}
function sendNow(){if(!joined)return;lastSend=Date.now();lastStr=JSON.stringify(myP);lastKey=keyOf(myP);ch.send({type:'broadcast',event:'p',payload:{id:me,d:myP}}).catch(function(){})}
function keyOf(p){return [p.n,p.j,p.j2,p.l,p.m,p.pt,p.iv,p.dd,p.dg?JSON.stringify(p.dg):''].join('|')}
function together(){var m=myP.m;var hit=false;others.forEach(function(o){var p=o.presence||{};if(p.m===m||(myP.pt&&p.pt===myP.pt)||p.iv===me||myP.iv===o.id)hit=true});return hit}
function tick(){var now=Date.now(),gone=false;others.forEach(function(o,k){if(now-o.t>STALE){others.delete(k);gone=true}});if(gone)fire(peerCb);
  if(!joined)return;var str=JSON.stringify(myP);if(keyOf(myP)!==lastKey){sendNow();return}
  var gap=together()?FAST:SLOW;if(now-lastSend>=gap&&(str!==lastStr||now-lastSend>=SLOW))sendNow()}
function joinRoom(){if(!sb)return;ch=sb.channel('fengling-room',{config:{broadcast:{self:false,ack:false}}});
  ch.on('broadcast',{event:'p'},function(m){var pl=m&&m.payload;if(!pl||!pl.id||pl.id===me)return;if(pl.bye){others.delete(pl.id);fire(peerCb);return}
    var o=others.get(pl.id)||{id:pl.id};o.presence=pl.d||{};o.t=Date.now();others.set(pl.id,o);fire(peerCb)});
  ch.subscribe(function(st){var was=joined;joined=st==='SUBSCRIBED';if(joined&&!was)sendNow();if(st==='CHANNEL_ERROR'||st==='TIMED_OUT')fire(errCb);fire(connCb)});
  setInterval(tick,100);
  addEventListener('pagehide',function(){try{if(joined)ch.send({type:'broadcast',event:'p',payload:{id:me,bye:1}})}catch(e){}})}
var room={
  peers:function(){var a=[{peer:me,presence:myObj,sameTab:true,isMe:true,kind:'viewer'}];others.forEach(function(o){a.push({peer:o.id,presence:o.presence,sameTab:false,isMe:false,kind:'viewer'})});return a},
  presence:function(obj){if(obj===null){myP={}}else for(var k in obj){if(obj[k]===null)delete myP[k];else myP[k]=obj[k]}myObj=Object.assign({},myP);return Promise.resolve()},
  connected:function(){return joined},
  onConnection:function(cb,err){connCb.push(cb);if(err)errCb.push(function(){err({code:'offline'})});return function(){}},
  onPeers:function(cb,err){peerCb.push(cb);return function(){}}
};

/* ---------- 登入画面 ---------- */
var css='#flog{position:fixed;inset:0;z-index:50;background:rgba(10,16,9,.92);display:flex;align-items:center;justify-content:center;padding:16px;font-family:system-ui,sans-serif;color:#f4ecd6}'+
'#flog .bx{width:min(360px,100%);background:#1e2b1b;border:1px solid rgba(255,255,255,.15);border-radius:16px;padding:18px}'+
'#flog h1{margin:0 0 4px;font-size:24px;color:#ffd23f}#flog p{margin:6px 0;color:#c9c2ab;font-size:14px;line-height:1.5}'+
'#flog input{width:100%;box-sizing:border-box;margin:6px 0;padding:12px;border-radius:10px;border:1px solid rgba(255,255,255,.2);background:rgba(0,0,0,.3);color:#fff;font-size:16px}'+
'#flog button{width:100%;min-height:46px;margin-top:8px;border-radius:12px;border:1px solid rgba(255,255,255,.2);background:rgba(255,255,255,.1);color:#f4ecd6;font-size:16px;cursor:pointer}'+
'#flog .rem{display:flex;align-items:center;gap:6px;margin:4px 0;font-size:14px;color:#c9c2ab}#flog .rem input{width:auto;margin:0}'+
'#flog button.pri{background:#ffd23f;color:#2a2410;font-weight:700;border-color:#ffd23f}#flog .msg{min-height:20px;color:#ffb37a}'+
'#fpill{position:fixed;left:50%;transform:translateX(-50%);top:calc(2px + env(safe-area-inset-top));z-index:40;font:12px system-ui,sans-serif;color:#f4ecd6;background:rgba(0,0,0,.45);border:1px solid rgba(255,255,255,.15);border-radius:14px;padding:3px 10px;opacity:.75;cursor:pointer}'+
'#fmenu{position:fixed;inset:0;z-index:45;background:rgba(0,0,0,.5);display:flex;align-items:center;justify-content:center;padding:16px;font-family:system-ui,sans-serif}'+
'#fmenu .bx{width:min(320px,100%);background:#1e2b1b;border:1px solid rgba(255,255,255,.15);border-radius:16px;padding:16px;color:#f4ecd6}'+
'#fmenu button{width:100%;min-height:44px;margin-top:8px;border-radius:12px;border:1px solid rgba(255,255,255,.2);background:rgba(255,255,255,.1);color:#f4ecd6;font-size:15px}';
var st=document.createElement('style');st.textContent=css;document.head.appendChild(st);
function E(t,c,x,p){var e=document.createElement(t);if(c)e.className=c;if(x!=null)e.textContent=x;if(p)p.appendChild(e);return e}
var pillEl=null;
function pill(){if(!pillEl){pillEl=E('div',null,'',document.body);pillEl.id='fpill';pillEl.onclick=menu}
  pillEl.textContent=user?(syncing?'☁ 同步中…':lastErr?'☁ 同步失败，点这里':'☁ '+(user.email||'已登入')):'☁ 没登入（进度只在这台装置）'}
function menu(){var m=E('div',null,null,document.body);m.id='fmenu';var b=E('div','bx',null,m);
  m.onclick=function(e){if(e.target===m)m.remove()};
  E('b',null,user?('帐号：'+(user.email||'')):'没登入',b);
  if(lastErr)E('p',null,'上次同步失败：'+lastErr,b);
  if(user){E('button',null,'现在同步到云端',b).onclick=function(){push(true);m.remove()};
    E('button',null,'登出（会重新整理）',b).onclick=async function(){await push(true);await sb.auth.signOut();switchOwner('');location.reload()}}
  else E('button',null,'登入 / 注册（会重新整理）',b).onclick=function(){sessionStorage.setItem('fengling-wantlogin','1');location.reload()};
  E('button',null,'关闭',b).onclick=function(){m.remove()}}

function loginUI(done){var o=E('div',null,null,document.body);o.id='flog';var b=E('div','bx',null,o);
  E('h1',null,'风铃原野',b);E('p',null,'登入后，进度会存到云端，换手机或电脑也能接著玩。',b);
  var REM='fengrem-email',fm=E('form',null,null,b);fm.method='post';fm.action='#';fm.setAttribute('autocomplete','on');
  var em=E('input',null,null,fm);em.type='email';em.name='email';em.id='flog-email';em.placeholder='Email';em.autocomplete='username';em.setAttribute('autocapitalize','off');em.value=LS.getItem(REM)||'';
  var pw=E('input',null,null,fm);pw.type='password';pw.name='password';pw.id='flog-pw';pw.placeholder='密码（至少 6 个字）';pw.autocomplete='current-password';
  var rl=E('label','rem',null,fm);var rc=E('input',null,null,rl);rc.type='checkbox';rc.checked=LS.getItem(REM)!==null||!LS.getItem('fengrem-off');E('span',null,' 记住帐号（只记 Email，密码交给浏览器记）',rl);
  var msg=E('p','msg','',b);fm.appendChild(msg);
  if(em.value)setTimeout(function(){try{pw.focus()}catch(e){}},50);
  var busy=false;async function go(kind){if(busy)return;var e=em.value.trim(),p=pw.value;if(!e||p.length<6){msg.textContent='请填 Email 和至少 6 个字的密码';return}busy=true;msg.textContent='请稍等…';
    try{var r=kind==='up'?await sb.auth.signUp({email:e,password:p}):await sb.auth.signInWithPassword({email:e,password:p});
      if(r.error)throw r.error;
      if(!r.data.session){msg.textContent='注册好了。请到信箱点确认信，再回来按「登入」。';busy=false;return}
      if(rc.checked){rawSet.call(LS,REM,e);rawRemove.call(LS,'fengrem-off')}else{rawRemove.call(LS,REM);rawSet.call(LS,'fengrem-off','1')}
      try{if(window.PasswordCredential&&navigator.credentials){navigator.credentials.store(new PasswordCredential({id:e,password:p})).catch(function(){})}}catch(x){}
      o.remove();done(r.data.session.user)}
    catch(err){var t=(err&&err.message)||'';msg.textContent=/Invalid login/i.test(t)?'Email 或密码不对':/registered/i.test(t)?'这个 Email 已经注册过，请直接登入':/confirm/i.test(t)?'还没点确认信，请先到信箱确认':('出错了：'+t);busy=false}}
  var sbm=E('button','pri','登入',fm);sbm.type='submit';fm.onsubmit=function(ev){ev.preventDefault();go('in');return false};
  var ub=E('button',null,'注册新帐号',fm);ub.type='button';ub.onclick=function(){go('up')};
  E('button',null,'不登入先玩（进度只存在这台装置）',b).onclick=function(){o.remove();done(null)}}

async function boot(cb){
  if(!sb){pill();return cb({})}
  var s=null;try{s=(await sb.auth.getSession()).data.session}catch(e){}
  var want=sessionStorage.getItem('fengling-wantlogin');sessionStorage.removeItem('fengling-wantlogin');
  var u=s&&s.user;
  if(!u&&(want||!LS.getItem('fengguest-ok'))){u=await new Promise(loginUI);if(!u)rawSet.call(LS,'fengguest-ok','1')}
  if(u){user=u;try{await reconcile()}catch(e){if((LS.getItem(OWN)||'')!==u.id)switchOwner(u.id);lastErr=(e&&e.message)||'读取云端存档失败'}}
  else switchOwner('');
  pill();joinRoom();cb({})
}
window.claude={use:function(n){return Promise.resolve(n==='room'?room:null)},hot:{ready:function(cb){boot(cb)}}};
})();
