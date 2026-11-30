/* Stock Ticker website glue: Firebase Realtime Database in place of Claude's built-in storage,
   the name and lobby screens, the waiting room, who's online, invites, and the install screen for phones. */
(function(){
const CODE_CHARS='ABCDEFGHJKLMNPQRSTUVWXYZ';
const LS={get:k=>{try{return localStorage.getItem(k)}catch(e){return null}},set:(k,v)=>{try{localStorage.setItem(k,v)}catch(e){}}};
const $=s=>document.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));

/* signed in: your account id. (Before accounts existed each device made up its own id, kept in st-uid.) */
let authUser=null;
function myId(){if(authUser)return authUser.uid;let id=LS.get('st-uid');if(!id){id='p'+Math.random().toString(36).slice(2,10)+Date.now().toString(36).slice(-4);LS.set('st-uid',id)}return id}
function newCode(){let s='';const a=new Uint32Array(4);crypto.getRandomValues(a);for(const x of a)s+=CODE_CHARS[x%CODE_CHARS.length];return s}
function cleanCode(s){return String(s||'').toUpperCase().replace(/[^A-Z]/g,'').slice(0,4)}
function codeFromUrl(){try{return cleanCode(new URLSearchParams(location.search).get('g'))}catch(e){return ''}}
function linkFor(code){const u=new URL(location.href);u.search='?g='+code;u.hash='';return u.toString()}

/* ---- Firebase adapter with the same shape the game already uses ---- */
let fdb=null;
function fire(){if(fdb)return fdb;if(!window.firebase||!window.FB_CONFIG||!window.FB_CONFIG.databaseURL)return null;
 if(!firebase.apps.length)firebase.initializeApp(window.FB_CONFIG);fdb=firebase.database();return fdb}
let leaseWatch=null;
function makeDb(code){const R=fire(),base='rooms/'+code;
 {const lr=R.ref(base+'/lease'),f=()=>{};try{if(leaseWatch)leaseWatch()}catch(e){}lr.on('value',f);leaseWatch=()=>lr.off('value',f)}
 const map=p=>p==='games/main'?base+'/game':base+'/'+p;
 const snap=(id,v)=>({id,exists:!!(v&&v.j),data:()=>v&&v.j?JSON.parse(v.j):undefined,metadata:{fromCache:false,hasPendingWrites:false}});
 const docRef=path=>{const ref=R.ref(map(path)),id=path.split('/').pop();return{id,path,
  get:async()=>snap(id,(await ref.get()).val()),
  set:async d=>{await ref.set({j:JSON.stringify(d),t:firebase.database.ServerValue.TIMESTAMP})},
  remove:async()=>{await ref.remove()},
  update:async part=>{await ref.transaction(cur=>{const o=cur&&cur.j?JSON.parse(cur.j):{};return{j:JSON.stringify({...o,...part}),t:Date.now()}})},
  onSnapshot:(next,err)=>{const cb=s=>next(snap(id,s.val()));ref.on('value',cb,e=>{err&&err(e)});return()=>ref.off('value',cb)},
  acquire:async({holder,ttlMs})=>{const lr=R.ref(base+'/lease');let mine=false;
   const r=await lr.transaction(cur=>{const now=Date.now();if(cur&&cur.until>now&&cur.holder!==holder){mine=false;return}mine=true;return{holder,until:now+(ttlMs||4000)}});
   return{acquired:!!(r.committed&&mine),release:async()=>{try{await lr.transaction(cur=>cur&&cur.holder===holder?null:cur)}catch(e){}}}}}};
 // The game itself is stored in pieces so a roll only sends what changed (a few hundred bytes) instead of the whole game:
 //   game/f/<field> = one JSON value per field; game/h, game/l, game/a = history, roll log and split/crash/dividend
 //   records, one child per roll. Old games saved as one big block ({j}) are read as-is and converted on their next save.
 const SPLIT={history:'h',log:'l',actions:'a'},memo=new Map();
 const P=t=>{let v=memo.get(t);if(v===undefined){if(memo.size>3000)memo.clear();v=JSON.parse(t);memo.set(t,v)}return v};
 const pack=arr=>{const o={};(Array.isArray(arr)?arr:[]).forEach((e,i)=>{let k=String(e&&e.n!=null?e.n:'i'+i);while(o[k]!==undefined)k+='x';o[k]=JSON.stringify(e)});return o};
 const unpack=v=>{if(!v)return undefined;if(v.j)return JSON.parse(v.j);if(!v.f)return undefined;const d={};
  for(const k in v.f)d[k]=P(v.f[k]);
  for(const [field,c] of Object.entries(SPLIT)){const arr=Object.values(v[c]||{}).map(P);arr.sort((a,b)=>field==='log'?(b.n||0)-(a.n||0):(a.n||0)-(b.n||0));d[field]=arr}
  return JSON.parse(JSON.stringify(d))};   // a private copy, so the game can never change the shared cached pieces
 const full=d=>{const o={f:{},t:firebase.database.ServerValue.TIMESTAMP};for(const k in d){if(d[k]===undefined)continue;if(SPLIT[k])o[SPLIT[k]]=pack(d[k]);else o.f[k]=JSON.stringify(d[k])}return o};
 const gameRef=path=>{const ref=R.ref(map(path)),id=path.split('/').pop();
  const gs=v=>({id,exists:!!(v&&(v.j||v.f)),data:()=>unpack(v),metadata:{fromCache:false,hasPendingWrites:false}});
  return{id,path,
  get:async()=>gs((await ref.get()).val()),
  set:async d=>{await ref.set(full(d))},
  remove:async()=>{await ref.remove()},
  update:async(part,opt)=>{const raw=(await ref.get()).val();
   if(!raw||!raw.f){const cur=unpack(raw)||{};await ref.set(full({...cur,...part}));return}   // first save after the old format: convert
   const up={t:firebase.database.ServerValue.TIMESTAMP};
   for(const k in part){const v=part[k];
    if(SPLIT[k]){const c=SPLIT[k],nw=pack(v),old=raw[c]||{};for(const key in old)if(!(key in nw))up[c+'/'+key]=null;for(const key in nw)if(old[key]!==nw[key])up[c+'/'+key]=nw[key]}
    else up['f/'+k]=v===undefined?null:JSON.stringify(v)}
   if(opt&&opt.releaseLease){   // save the roll and free the dice in one write
    const lease=(await R.ref(base+'/lease').get()).val(),all={};for(const k in up)all['game/'+k]=up[k];
    if(lease&&lease.holder===opt.releaseLease)all.lease=null;await R.ref(base).update(all);return all.lease===null?'released':''}
   await ref.update(up)},
  onSnapshot:(next,err)=>{const cb=s=>next(gs(s.val()));ref.on('value',cb,e=>{err&&err(e)});return()=>ref.off('value',cb)},
  acquire:docRef(path).acquire}};
 const colSnap=s=>{const docs=[];s.forEach(c=>{docs.push(snap(c.key,c.val()))});return{docs,size:docs.length,empty:!docs.length,docChanges:()=>[]}};
 const CHAT_KEEP=60;
 const trimChat=async()=>{try{const ref=R.ref(base+'/chat');if(!ref.orderByKey||!ref.orderByKey().limitToFirst)return;
  const all=(await ref.orderByKey().get()).val()||{},ks=Object.keys(all).sort();if(ks.length<=CHAT_KEEP+10)return;
  const up={};ks.slice(0,ks.length-CHAT_KEEP).forEach(k=>up[k]=null);await ref.update(up)}catch(e){}};
 return{trimChat,doc:p=>p==='games/main'?gameRef(p):docRef(p),collection:path=>{const base0=R.ref(map(path)),ref=path==='chat'&&base0.orderByKey?base0.orderByKey().limitToLast(CHAT_KEEP):base0;return{path,doc:id=>docRef(path+'/'+id),
  get:async()=>colSnap(await ref.get()),
  onSnapshot:(next,err)=>{const cb=s=>next(colSnap(s));ref.on('value',cb,e=>{err&&err(e)});return()=>ref.off('value',cb)}}}}}

/* ---- name: asked once, before anything else ---- */
function savedName(){return (LS.get('ticker-night-name')||'').trim()}
function confirmBox(title,body,yes){return new Promise(res=>{
 const el=document.createElement('div');el.className='stl stn stcf';el.innerHTML=`<div class="stlc"><h1>${esc(title)}</h1><p class="stcfp">${esc(body)}</p>
  <button class="btn stcfy" type="button">${esc(yes)}</button><button class="stlt" type="button">Cancel</button></div>`;
 document.body.appendChild(el);let done=v=>{el.remove();res(v)};
 el.querySelector('.stcfy').onclick=()=>done(true);el.querySelector('.stlt').onclick=()=>done(false);
 const key=e=>{if(e.key==='Escape'){e.preventDefault();removeEventListener('keydown',key,true);done(false)}};addEventListener('keydown',key,true);
 const d0=done;done=v=>{removeEventListener('keydown',key,true);d0(v)};setTimeout(()=>{try{el.querySelector('.stcfy').focus()}catch(e){}},50)})}
function askName(cur,suggest){return new Promise(res=>{
 const el=document.createElement('div');el.className='stl stn';el.innerHTML=`<form class="stlc" id="stnF" autocomplete="off">
  <h1>Stock Ticker</h1><p class="stnp">What's your name?</p>
  <input id="stnI" type="text" maxlength="20" placeholder="e.g. Grandpa" enterkeyhint="done" autocapitalize="words" value="${esc(cur||suggest||'')}">
  <p class="stnw" id="stnW" hidden>Type your name to continue.</p>
  <button class="btn" type="submit">${cur?'Save':'Continue'}</button>${cur?'<button class="stlt" type="button" id="stnX">Cancel</button>':''}</form>`;
 document.body.appendChild(el);const i=$('#stnI');setTimeout(()=>{try{i.focus();if(cur)i.select()}catch(e){}},300);
 const x=$('#stnX');if(x)x.onclick=()=>{el.remove();res(cur)};
 $('#stnF').onsubmit=e=>{e.preventDefault();const n=i.value.trim().slice(0,20);if(!n){$('#stnW').hidden=false;i.focus();return}
  LS.set('ticker-night-name',n);saveProfile();try{i.blur()}catch(e){}el.remove();res(n)}})}

/* ---- accounts: Continue with Google, or email and password ---- */
const fauth=()=>{fire();try{return window.firebase&&firebase.auth?firebase.auth():null}catch(e){return null}};
const AUTH_MSG={'auth/invalid-email':'That email doesn’t look right.','auth/missing-email':'Type your email first.',
 'auth/user-not-found':'Wrong email or password.','auth/wrong-password':'Wrong email or password.','auth/invalid-credential':'Wrong email or password.','auth/invalid-login-credentials':'Wrong email or password.',
 'auth/email-already-in-use':'There’s already an account with that email. Sign in instead.','auth/weak-password':'Use at least 6 characters for your password.',
 'auth/missing-password':'Type a password.','auth/too-many-requests':'Too many tries. Wait a minute, then try again.','auth/network-request-failed':'Can’t reach the internet. Check your connection.',
 'auth/unauthorized-domain':'Google sign-in isn’t set up for this website yet. Use email for now.','auth/operation-not-allowed':'That way of signing in isn’t turned on yet. Try the other one.',
 'auth/account-exists-with-different-credential':'That email already signs in a different way. Try email and password, or Google.','auth/user-disabled':'This account has been turned off.'};
function signIn(){return new Promise(async res=>{const A=fauth();if(!A){res(null);return}
 try{await A.setPersistence(firebase.auth.Auth.Persistence.LOCAL)}catch(e){}
 let redirErr=null;try{const rr=await A.getRedirectResult();if(rr&&rr.user){res(rr.user);return}}catch(e){redirErr=e}
 const cur=await new Promise(r=>{const off=A.onAuthStateChanged(x=>{off();r(x)})});if(cur){res(cur);return}
 let create=false;
 const el=document.createElement('div');el.className='stl stn stau';el.innerHTML=`<div class="stlc">
  <h1>Stock Ticker</h1><p class="stnp" id="stauP">Sign in so your seat and your stocks follow you to any phone or computer.</p>
  <button class="btn stauG" type="button" id="stauG"><svg viewBox="0 0 48 48" width="22" height="22" aria-hidden="true"><path fill="#FFC107" d="M43.6 20.5H42V20H24v8h11.3C33.7 32.7 29.2 36 24 36c-6.6 0-12-5.4-12-12s5.4-12 12-12c3.1 0 5.8 1.2 7.9 3.1l5.7-5.7C34 6.1 29.3 4 24 4 12.9 4 4 12.9 4 24s8.9 20 20 20 20-8.9 20-20c0-1.3-.1-2.4-.4-3.5z"/><path fill="#FF3D00" d="M6.3 14.7l6.6 4.8C14.7 15.1 19 12 24 12c3.1 0 5.8 1.2 7.9 3.1l5.7-5.7C34 6.1 29.3 4 24 4 16.3 4 9.7 8.3 6.3 14.7z"/><path fill="#4CAF50" d="M24 44c5.2 0 9.9-2 13.4-5.2l-6.2-5.2C29.2 35.1 26.7 36 24 36c-5.2 0-9.6-3.3-11.3-7.9l-6.5 5C9.5 39.6 16.2 44 24 44z"/><path fill="#1976D2" d="M43.6 20.5H42V20H24v8h11.3c-.8 2.2-2.2 4.2-4.1 5.6l6.2 5.2C37 39.2 44 34 44 24c0-1.3-.1-2.4-.4-3.5z"/></svg>Continue with Google</button>
  <div class="stauor"><span>or use your email</span></div>
  <form id="stauF" class="stauF">
   <input id="stauE" type="email" autocomplete="email" inputmode="email" placeholder="Email" autocapitalize="off" spellcheck="false">
   <input id="stauW" type="password" autocomplete="current-password" placeholder="Password">
   <button class="btn" type="submit" id="stauGo">Sign in</button></form>
  <p class="stauM" id="stauM" hidden></p>
  <div class="staux"><button type="button" class="stlt" id="stauMode">New here? Create an account</button><button type="button" class="stlt" id="stauFg">Forgot password?</button></div></div>`;
 document.body.appendChild(el);
 const msg=(t,ok)=>{const m=$('#stauM');m.textContent=t;m.hidden=!t;m.classList.toggle('ok',!!ok)};
 const fail=e=>{const c=e&&e.code||'';if(c==='auth/popup-closed-by-user'||c==='auth/cancelled-popup-request'){msg('');return}
  msg(AUTH_MSG[c]||('Couldn’t sign in'+(c?' ('+c.replace('auth/','')+')':'')+'. Try again.'));
  if(c==='auth/email-already-in-use'&&create)$('#stauMode').click()};
 if(redirErr)fail(redirErr);
 const busy=b=>el.querySelectorAll('button,input').forEach(x=>x.disabled=b);
 const done=u=>{el.remove();res(u)};
 $('#stauMode').onclick=()=>{create=!create;$('#stauGo').textContent=create?'Create account':'Sign in';
  $('#stauMode').textContent=create?'Have an account? Sign in':'New here? Create an account';$('#stauFg').hidden=create;
  $('#stauW').autocomplete=create?'new-password':'current-password';$('#stauW').placeholder=create?'Make a password (6+ characters)':'Password';msg('')};
 $('#stauG').onclick=async()=>{const p=new firebase.auth.GoogleAuthProvider();p.setCustomParameters({prompt:'select_account'});busy(true);msg('');
  try{const r=await A.signInWithPopup(p);done(r.user)}
  catch(e){const c=e&&e.code||'';
   // some phones (installed apps especially) can't open the Google pop-up: go to Google and come back instead
   if(c==='auth/popup-blocked'||c==='auth/operation-not-supported-in-this-environment'||c==='auth/web-storage-unsupported'){try{await A.signInWithRedirect(p);return}catch(e2){fail(e2)}}
   else fail(e)}
  busy(false)};
 $('#stauF').onsubmit=async e=>{e.preventDefault();const em=$('#stauE').value.trim(),pw=$('#stauW').value;
  if(!em){msg('Type your email.');$('#stauE').focus();return}if(!pw){msg(create?'Make a password.':'Type your password.');$('#stauW').focus();return}
  busy(true);msg('');
  try{const r=create?await A.createUserWithEmailAndPassword(em,pw):await A.signInWithEmailAndPassword(em,pw);done(r.user)}catch(e){fail(e)}busy(false)};
 $('#stauFg').onclick=async()=>{const em=$('#stauE').value.trim();if(!em){msg('Type your email above, then tap Forgot password again.');$('#stauE').focus();return}
  busy(true);try{await A.sendPasswordResetEmail(em);msg('Check your email for a link to reset your password.',true)}catch(e){fail(e)}busy(false)}})}
/* your name lives with your account, so it's the same on every device */
const firstName=n=>String(n||'').trim().split(/\s+/)[0].slice(0,20);
async function loadProfile(u){const R=fire();try{const v=(await R.ref('users/'+u.uid).get()).val()||{};const n=String(v.name||'').trim();if(n)LS.set('ticker-night-name',n);LS.set('st-avatar',v.pic&&v.avatar?v.avatar:'');if(v.pic&&v.avatar&&window.ST_AVATARS){ST_AVATARS.set(u.uid,v.avatar,v.pic);picKeep(u.uid,v.avatar,v.pic)}}catch(e){}}
function saveProfile(){const R=fire(),n=savedName();if(!R||!authUser||!n)return;R.ref('users/'+authUser.uid).update({name:n,at:firebase.database.ServerValue.TIMESTAMP}).catch(()=>{})}
window.STNameSaved=()=>saveProfile();
/* your character: saved with your account, shown to everyone online */
const myAvatar=()=>LS.get('st-avatar')||'';
const avSpan=(id,a,cls,nm)=>window.ST_AVATARS?`<span class="av ${cls||''}">${ST_AVATARS.svg(a,id,nm)}</span>`:'';
const picCache=uid=>{try{return JSON.parse(localStorage.getItem('st-pic:'+uid)||'null')}catch(e){return null}};
const picKeep=(uid,v,d)=>{try{if(d)localStorage.setItem('st-pic:'+uid,JSON.stringify({v,d}));else localStorage.removeItem('st-pic:'+uid)}catch(e){}};
const accBtn=()=>{const b=document.getElementById('stlAv');if(b)b.innerHTML=avSpan(myId(),myAvatar(),'avacc',savedName())};
let picsTick=0;const picsChanged=()=>{clearTimeout(picsTick);picsTick=setTimeout(()=>{accBtn();try{window.STPicsChanged&&STPicsChanged()}catch(e){}try{window.STLobbyRedraw&&STLobbyRedraw()}catch(e){}},60)};
/* someone's picture: fetched once per version, then kept on this device */
const picBusy={};
window.STNeedPic=(uid,v)=>{if(!uid||!v||picBusy[uid]===v)return;picBusy[uid]=v;
 const c=picCache(uid);if(c&&c.v===v&&c.d){ST_AVATARS.set(uid,v,c.d);picsChanged();return}
 const R=fire();if(!R)return;R.ref('users/'+uid+'/pic').get().then(sn=>{const d=sn.val();if(typeof d==='string'&&d.startsWith('data:image/')){ST_AVATARS.set(uid,v,d);picKeep(uid,v,d);picsChanged()}}).catch(()=>{delete picBusy[uid]})};
/* save (or remove) your own picture with your account */
window.STSavePic=async d=>{const R=fire();if(!R||!authUser)throw new Error('not signed in');const v=d?'p'+Date.now().toString(36):'';
 await R.ref('users/'+authUser.uid).update({pic:d||null,avatar:v});LS.set('st-avatar',v);ST_AVATARS.set(myId(),v,d);picKeep(myId(),v,d);picBusy[myId()]=v;
 presBeat&&presBeat();picsChanged();return v};
/* first sign-in on a device that played before accounts: move that device's seats (and games it hosts) to the account */
async function migrateOld(u){const old=LS.get('st-uid');if(!old||old===u.uid||LS.get('st-moved-'+old))return;const R=fire();
 try{const lob=(await R.ref('lobby').orderByChild('at').limitToLast(60).get()).val()||{};
  await Promise.all(Object.keys(lob).map(async c=>{const base='rooms/'+c;
   const [pv,hv]=await Promise.all([R.ref(base+'/players/'+old).get(),R.ref(base+'/meta/host').get()]);
   if(pv.val()){const mine=await R.ref(base+'/players/'+u.uid).get();const up={};if(!mine.val())up['players/'+u.uid]=pv.val();up['players/'+old]=null;await R.ref(base).update(up)}
   if(hv.val()===old)await R.ref(base+'/meta/host').set(u.uid);
   if(lob[c]&&lob[c].hid===old)await R.ref('lobby/'+c+'/hid').set(u.uid)}));
  R.ref('online/'+old).remove().catch(()=>{});LS.set('st-moved-'+old,'1')}catch(e){console.warn('moving old seats',e)}}
async function signOut(){const A=fauth();try{await fire().ref('online/'+myId()).remove()}catch(e){}try{await A.signOut()}catch(e){}LS.set('ticker-night-name','');location.href=location.pathname}

/* ---- who's online: online/<uid> = {n, g, at}, removed on disconnect ---- */
let presT=0,lastAct=Date.now(),idleOff=false,presBeat=null,actOn=false,pageGone=false;
const IDLE_MS=30*60e3;   // no taps, clicks or keys for 30 minutes = not shown as online
function activity(){lastAct=Date.now();if(idleOff){idleOff=false;presBeat&&presBeat()}}
function presence(){const R=fire();if(!R)return;try{onlineWatch()}catch(e){}const r=R.ref('online/'+myId());
 if(!actOn){actOn=true;let mmT=0;['pointerdown','keydown','touchstart','wheel'].forEach(ev=>addEventListener(ev,activity,{passive:true,capture:true}));
  addEventListener('mousemove',()=>{const t=Date.now();if(t-mmT>5000){mmT=t;activity()}},{passive:true})}
 const beat=()=>{const n=savedName();if(!n||pageGone)return;if(window.STWatching&&STWatching())lastAct=Date.now();if(Date.now()-lastAct>IDLE_MS){if(!idleOff){idleOff=true;r.remove().catch(()=>{})}return}
  r.set({n,a:myAvatar(),g:window.ST_CODE||'',v:document.hidden?0:1,at:firebase.database.ServerValue.TIMESTAMP}).catch(()=>{})};presBeat=beat;
 try{r.onDisconnect().remove()}catch(e){}
 beat();clearInterval(presT);presT=setInterval(beat,60000);   // "still here" once a minute
 if(!presence.wired){presence.wired=true;   // wired once, however many times presence() runs
  document.addEventListener('visibilitychange',()=>{if(document.visibilityState==='visible')activity();presBeat&&presBeat()});
  addEventListener('pagehide',()=>{pageGone=true;try{fire().ref('online/'+myId()).remove()}catch(e){}});
  addEventListener('pageshow',e=>{if(e.persisted){pageGone=false;presBeat&&presBeat()}})
  /* a tab left in the background stops downloading: after 2 minutes hidden it disconnects from the database,
     and reconnects the moment it's shown again (you show as away while it's off) */
  let offT=0,wentOff=false;
  document.addEventListener('visibilitychange',()=>{const R=fire();if(!R)return;
   if(document.hidden){clearTimeout(offT);offT=setTimeout(()=>{if(document.hidden&&R.goOffline){try{R.goOffline();wentOff=true}catch(e){}}},120000)}
   else{clearTimeout(offT);if(wentOff){wentOff=false;try{R.goOnline()}catch(e){}}}})}}
window.STPresence=()=>{try{presence()}catch(e){}};
/* live set of who's online, for the in-game player list */
let onWatch=false,onRaw={};
function onlineWatch(){const R=fire();if(!R||onWatch)return;onWatch=true;
 const calc=()=>{const now=Date.now(),set=new Set(),vis=new Set();for(const [id,x] of Object.entries(onRaw||{})){if(x&&(!x.at||now-x.at<150000)&&(!window.ST_CODE||x.g===window.ST_CODE)){set.add(id);if(x.v!==0)vis.add(id)}}
  window.ST_VIS=vis;const prev=window.ST_ONLINE,changed=!prev||prev.size!==set.size||[...set].some(i=>!prev.has(i));window.ST_ONLINE=set;if(changed&&window.STOnlineChanged)window.STOnlineChanged()};
 try{R.ref('online').on('value',sn=>{onRaw=sn.val()||{};calc()})}catch(e){}
 setInterval(calc,20000)}
window.STOnlineWatch=()=>{try{onlineWatch()}catch(e){}};

/* ---- name a new game ---- */
function askGameName(){return new Promise(res=>{const def=(savedName()||'My')+'’s game';
 const el=document.createElement('div');el.className='stl stn';el.innerHTML=`<form class="stlc" autocomplete="off">
  <h1>New game</h1><p class="stnp">Name this game</p>
  <input type="text" maxlength="28" value="${esc(def)}" enterkeyhint="done" autocapitalize="words">
  <button class="btn" type="submit">Open the queue</button><button class="stlt" type="button" data-x>Back</button></form>`;
 document.body.appendChild(el);const i=el.querySelector('input');setTimeout(()=>{try{i.focus();i.select()}catch(e){}},250);
 el.querySelector('[data-x]').onclick=()=>{el.remove();res('')};
 el.querySelector('form').onsubmit=e=>{e.preventDefault();const n=i.value.trim().slice(0,28)||def;try{i.blur()}catch(x){}el.remove();res(n)}})}

/* ---- the queue: people gather here, then whoever opened it starts the game ---- */
function queueScreen(code,host){return new Promise(res=>{const R=fire(),me=myId(),base='rooms/'+code;
 const mRef=R.ref(base+'/meta'),qRef=R.ref(base+'/queue'),myQ=R.ref(base+'/queue/'+me),lob=R.ref('lobby/'+code);
 const el=document.createElement('div');el.className='stl stq';el.innerHTML=`<div class="stlc">
  <p class="stqk">Waiting to start</p><h1 id="stqN">…</h1>
  <div class="stlg"><b id="stqC">In the queue</b><ul id="stqL" class="stqL"></ul></div>
  <p class="stqh" id="stqH"></p>
  <button class="btn ghost stqinv" id="stqInv" type="button">Invite players</button>
  ${host?'<button class="btn" id="stqGo">Start game</button><button class="stlt" id="stqX">Cancel this game</button>':'<button class="stlt" id="stqX">Leave queue</button>'}</div>`;
 document.body.appendChild(el);
 let done=false,meta=null,names=[],beatT=0;
 const beat=()=>{const n=savedName();myQ.set({n,at:firebase.database.ServerValue.TIMESTAMP}).catch(()=>{});
  if(host&&meta)lob.set({q:true,name:meta.name||'New game',qn:names.join(', '),host:n,hid:myId(),at:firebase.database.ServerValue.TIMESTAMP}).catch(()=>{})};
 const finish=r=>{if(done)return;done=true;clearInterval(beatT);try{mRef.off('value',onMeta);qRef.off('value',onQ)}catch(e){}el.remove();res(r)};
 let first=true,had=false;const onMeta=s=>{meta=s.val();if(!meta){if(had&&!host)finish('gone');return}if(meta.state==='cancelled'){if(!host)finish('gone');return}had=true;if(first){first=false;beat()}
  $('#stqN').textContent=meta.name||'New game';
  if(meta.state==='started'&&!host){finish('start');return}if(done)return;
  $('#stqH').textContent=host?'Everyone taps this game in their list to join. Start when they’re all here.':'You’re in! The game starts when '+(meta.hostName||'the host')+' taps Start.'};
 const onQ=s=>{const v=s.val()||{},now=Date.now();const list=Object.entries(v).filter(([,x])=>x&&x.n&&(!x.at||now-x.at<120000)).sort((a,b)=>(a[1].at||0)-(b[1].at||0));
  names=list.map(([,x])=>x.n);$('#stqC').textContent='In the queue ('+list.length+')';
  $('#stqL').innerHTML=list.map(([id,x])=>`<li><i class="dot"></i>${esc(x.n)}${id===me?' <em>(you)</em>':''}</li>`).join('')||'<li class="none">Nobody yet</li>';
  if(host){const b=$('#stqGo');if(b)b.textContent=list.length>1?`Start game (${list.length} players)`:'Start game'}
  if(host&&meta)lob.update({qn:names.join(', ')}).catch(()=>{})};
 $('#stqInv').onclick=()=>{window.ST_NAME=(meta&&meta.name)||'';openInvite(code)};
 mRef.on('value',onMeta);qRef.on('value',onQ);
 try{myQ.onDisconnect().remove()}catch(e){}
 if(host)mRef.update({hostName:savedName()}).catch(()=>{});
 beat();beatT=setInterval(beat,30000);
 $('#stqX').onclick=async()=>{if(host){await mRef.update({state:'cancelled'}).catch(()=>{});await lob.remove().catch(()=>{});setTimeout(()=>R.ref(base).remove().catch(()=>{}),4000)}
  await myQ.remove().catch(()=>{});finish('left')};
 if(host)$('#stqGo').onclick=async()=>{const b=$('#stqGo');b.disabled=true;b.textContent='Starting…';
  await mRef.update({state:'started'}).catch(()=>{});
  await lob.update({q:null,qn:null,names:names.join(', '),roll:0,at:firebase.database.ServerValue.TIMESTAMP}).catch(()=>{});
  finish('start')};
})}

/* ---- tidy up: delete games nobody has touched for 8 days (runs at most every 6 hours per device) ---- */
const STALE_MS=8*86400e3;
async function cleanup(){try{const last=+LS.get('st-clean')||0;if(Date.now()-last<6*3600e3)return;LS.set('st-clean',String(Date.now()));
 const R=fire();if(!R)return;const cut=Date.now()-STALE_MS,gone=async c=>{await R.ref('rooms/'+c).remove().catch(()=>{});await R.ref('lobby/'+c).remove().catch(()=>{})};
 let q=R.ref('lobby');if(q.orderByChild){q=q.orderByChild('at');if(q.endAt)q=q.endAt(cut);if(q.limitToFirst)q=q.limitToFirst(25)}
 const lv=(await q.get()).val()||{};for(const [c,x] of Object.entries(lv))if(x&&x.at&&x.at<cut)await gone(c);
 // games that never reached the list: read only their keys and timestamps, never the games themselves
 const U=String(window.FB_CONFIG.databaseURL||'').replace(/\/$/,'');if(!U||!window.fetch)return;
 let tok='';try{tok=authUser?await authUser.getIdToken():''}catch(e){}   // the database only answers signed-in players
 const js=async(path,q)=>{const qs=[q,tok?'auth='+encodeURIComponent(tok):''].filter(Boolean).join('&');const r=await fetch(U+'/'+path+'.json'+(qs?'?'+qs:''));return r.ok?r.json():null};
 const keys=Object.keys((await js('rooms','shallow=true'))||{});
 const listed=new Set(Object.keys((await js('lobby','shallow=true'))||{}));
 let n=0;for(const c of keys){if(listed.has(c))continue;if(++n>25)break;
  const [ma,gt]=await Promise.all([js('rooms/'+c+'/meta/at'),js('rooms/'+c+'/game/t')]);
  const t=Math.max(+ma||0,+gt||0);if(t&&t<cut)await gone(c)}}catch(e){}}
/* ---- landing screen: start or join a game ---- */
function landing(msg){return new Promise(res=>{
 const nm=savedName(),ini=avSpan(myId(),myAvatar(),'avacc',nm)||esc((nm.trim()[0]||'?').toUpperCase());
 const el=document.createElement('div');el.className='stl stlhome';el.innerHTML=`<div class="stlc">
  <div class="stlbar"><h1>Stock Ticker</h1>
   <div class="stlacc"><button type="button" class="stlav" id="stlAv" title="Your picture" aria-label="Change your picture">${ini}</button>
    <div class="stlwho"><button class="stlme" id="stlMe" type="button" title="Change your name">Playing as <b id="stlMeN">${esc(nm)}</b> <span>✎ Edit</span></button>
    ${authUser?`<p class="stlacct"><span class="stlem">${esc(authUser.email||'Signed in')}</span> <span class="stlsep">·</span> <button type="button" id="stlOut">Sign out</button></p>`:''}</div></div></div>
  <div class="stlmain">
   ${msg?`<p class="stlm">${esc(msg)}</p>`:''}
   <div class="stlhead"><b class="stlh">Game lobby</b><button class="btn" id="stlNew">Start a new game</button></div>
   <div class="stlg stlgames"><b>Game lobby</b><ol id="stlList"><li class="none">Looking for games…</li></ol></div></div>
  <div class="stlg stlo"><b>Online now</b><ul id="stlOn"><li class="none">Looking…</li></ul></div></div>`;
 document.body.appendChild(el);document.title='Game lobby · Stock Ticker';
 $('#stlMe').onclick=async()=>{const n=await askName(savedName());$('#stlMeN').textContent=n;presence()};
 $('#stlAv').onclick=()=>{window.STPickAvatar&&STPickAvatar()};
 {const so=$('#stlOut');if(so)so.onclick=async()=>{if(await confirmBox('Sign out?','You can sign back in any time. Your games and stocks stay with your account.','Sign out'))signOut()}}
 $('#stlNew').onclick=()=>{alive=false;el.remove();res({act:'new'})};
 const list=$('#stlList');let alive=true;
 list.onclick=async e=>{const cx=e.target.closest('[data-close]');if(cx){e.stopPropagation();const nm=cx.dataset.name||'this game',busy=+cx.dataset.on>0;
  if(!await confirmBox('Close '+nm+'?',busy?'Players inside go back to the Game lobby. This can’t be undone.':'It disappears from the Game lobby for everyone. This can’t be undone.','Close game'))return;
  cx.disabled=true;await closeGame(cx.dataset.close);const li=cx.closest('li');if(li)li.remove();if(!list.querySelector('li'))list.innerHTML='<li class="none">No games right now. Start one!</li>';return}
  const q=e.target.closest('[data-q]');if(q){alive=false;el.remove();res({act:'joinq',code:q.dataset.q});return}const w=e.target.closest('[data-watch]');if(w){alive=false;el.remove();res({act:'watch',code:w.dataset.watch});return}const b=e.target.closest('[data-code]');if(!b)return;alive=false;el.remove();res({act:'join',code:b.dataset.code})};
 const me0=myId(),IDLE_HIDE=3*3600e3,mineOf=(x,ns)=>{if(x.ids)return !!x.ids[me0];const n=String(savedName()||'').trim().toLowerCase();return !!(n&&ns.some(v=>v.toLowerCase()===n))||(x.hid===me0&&!ns.length)};
 const ago=t=>{const m=Math.round((Date.now()-t)/60000);return m<1?'just now':m<60?m+' min ago':Math.round(m/60)+' hr ago'};
 // the list stays live: after the first download the database only sends what changed (it used to re-download the whole list every 5 s)
 let lv=null,lref=null,lt=0;const lh=sn=>{lv=sn.val()||{};if(alive){clearTimeout(lt);load()}else try{lref.off('value',lh)}catch(e){}};
 {const R=fire();lref=R.ref('lobby');if(lref.orderByChild)lref=lref.orderByChild('at').limitToLast(30);lref.on('value',lh)}
 window.STLobbyRedraw=()=>{if(alive)load()};
 const load=async()=>{if(!alive){try{lref.off('value',lh)}catch(e){}return}if(lv===null){lt=setTimeout(load,300);return}try{const R=fire();
   const v=lv,now=Date.now();
   const g=Object.entries(v).map(([code,x])=>({code,...x})).filter(x=>x&&!x.ended&&x.at&&now-x.at<(x.q?150e3:STALE_MS)).sort((a,b)=>b.at-a.at);
   let osAll={};
   try{const os=(await R.ref('online').get()).val()||{};osAll=os;const me=myId(),gm=Object.fromEntries(g.map(x=>[x.code,x])),on=$('#stlOn');
    const ppl=Object.entries(os).filter(([,x])=>x&&x.n&&x.at&&now-x.at<150000).sort((a,b)=>(a[0]===me?-1:b[0]===me?1:String(a[1].n).localeCompare(b[1].n)));
    if(on)on.innerHTML=ppl.length?ppl.map(([id,x])=>`<li><i class="dot"></i>${avSpan(id,x.a,'avon',x.n)}<span>${esc(x.n)}${id===me?' <em>(you)</em>':''}</span><small>${x.g?(gm[x.g]&&gm[x.g].name?'in '+esc(gm[x.g].name):'in a game'):'here'}</small></li>`).join(''):'<li class="none">Nobody else yet</li>'}catch(e){const on=$('#stlOn');if(on)on.innerHTML='<li class="none">Can’t see who’s online</li>'}
   const qs=g.filter(x=>x.q),run=g.filter(x=>!x.q);
   const qHtml=qs.map(x=>{const w=x.qn?String(x.qn):'';return`<li><button class="q" data-q="${esc(x.code)}"><span class="gc">+</span><span class="gp">${esc(x.name||'New game')}</span><span class="gr">Join Game Queue</span><span class="ga"><i class="qlive"></i>Starting soon · ${w?'waiting: '+esc(w):'nobody yet'}</span></button></li>`}).join('');
   const live=Object.values(osAll).filter(o=>o&&o.n&&o.g&&o.at&&now-o.at<150000);
   const nm=x=>(Array.isArray(x.names)?x.names:typeof x.names==='object'&&x.names?Object.values(x.names):String(x.names||'').split(',')).map(n=>String(n).trim()).filter(Boolean);
   run.forEach(x=>{const here=live.filter(o=>o.g===x.code),ns=nm(x),lc=new Set(here.map(o=>String(o.n).toLowerCase()));
    x._ppl=ns.map(n=>({n,on:lc.has(n.toLowerCase())}));x._watch=here.filter(o=>!ns.some(n=>n.toLowerCase()===String(o.n).toLowerCase())).map(o=>o.n);
    x._on=x._ppl.filter(p=>p.on).length+x._watch.length;x._mine=mineOf(x,ns);x._rolling=!!x.roll&&now-x.at<25000;x._buying=!x.roll&&x._on>0});
   const shown=run.filter(x=>x._mine||x._on>0||now-x.at<IDLE_HIDE);run.length=0;run.push(...shown);
   run.sort((a,b)=>(b._mine-a._mine)||(b._rolling-a._rolling)||(b._on-a._on)||(b.at-a.at));
   const st=x=>x._rolling?'<span class="gs roll"><i></i>Rolling now</span>':x._buying?'<span class="gs buy"><i></i>Buying stocks</span>':x._on?'<span class="gs idle">Paused · last roll '+ago(x.at)+'</span>':'<span class="gs off">Nobody here · '+ago(x.at)+'</span>';
   const chips=x=>x._ppl.map(p=>`<span class="pc ${p.on?'on':''}"><i></i>${esc(p.n)}</span>`).join('')+x._watch.map(n=>`<span class="pc on wt">👁 ${esc(n)}</span>`).join('')||'<span class="pc">No players yet</span>';
   const rHtml=run.map(x=>`<li class="lw ${x._rolling?'hot':''} ${x._mine?'mine':''}"><button data-code="${esc(x.code)}"><span class="gc">▶</span><span class="gp">${x._mine?'<span class="gy">Your game</span>':''}${x.name?'<b>'+esc(x.name)+'</b>':'Game'} ${st(x)}</span><span class="gr">${x._mine?'Resume':x.roll?'Roll '+x.roll:'Start'}</span><span class="ga">${chips(x)}<em class="gcnt">${x._on?x._on+' here now':''}</em></span></button>${x._mine?'':`<button class="stw" data-watch="${esc(x.code)}" aria-label="Watch this game"><span class="ey">👁</span>Watch</button>`}${x.hid&&x.hid===myId()?`<button class="stx" data-close="${esc(x.code)}" data-name="${esc(x.name||'this game')}" data-on="${x._on}" aria-label="Close this game">✕<span>Close</span></button>`:''}</li>`).join('');
   list.innerHTML=(qHtml+rHtml)||'<li class="none">No games right now. Start one!</li>'}
  catch(e){console.error('lobby '+String(e&&e.stack||e));list.innerHTML='<li class="none">Couldn’t load games. Check your connection.</li>'}
  clearTimeout(lt);if(alive)lt=setTimeout(load,15000)};   // redraws "2 min ago" and who's online from what's already here
 load();cleanup();
})}

/* ---- phones must play from the installed app ---- */
let bip=null;addEventListener('beforeinstallprompt',e=>{e.preventDefault();bip=e;const b=$('#stgInstall');if(b)b.hidden=false});
function isMobile(){return /Android|iPhone|iPad|iPod/i.test(navigator.userAgent)||(navigator.platform==='MacIntel'&&navigator.maxTouchPoints>1)}
function installGate(){return new Promise(()=>{
 const ua=navigator.userAgent,ios=/iPhone|iPad|iPod/i.test(ua)||(navigator.platform==='MacIntel'&&navigator.maxTouchPoints>1);
 const inApp=/FBAN|FBAV|Instagram|Line\/|; wv\)|Snapchat|GSA\//i.test(ua)||(ios&&!/Safari\//.test(ua));
 const el=document.createElement('div');el.className='stg';
 el.innerHTML=`<div class="stgc"><img src="icon-192.png" alt="" width="84" height="84"><h1>Stock Ticker</h1><p class="stgl">Install the app to play. It's free and takes a few seconds.</p>
  ${inApp?`<div class="stgs"><b>First, open this page in ${ios?'Safari':'Chrome'}</b><p>This link opened inside another app. Tap the <b>⋯</b> or <b>⋮</b> menu and choose <b>Open in ${ios?'Safari':'browser'}</b>.</p></div>`:''}
  ${ios?`<ol class="stgsteps"><li>Tap <b>Share</b> <span class="ico">⬆︎</span> in Safari's toolbar</li><li>Scroll down and tap <b>Add to Home Screen</b></li><li>Tap <b>Add</b>, then open <b>Stock Ticker</b> from your home screen</li></ol>`
       :`<button class="btn" id="stgInstall" ${bip?'':'hidden'}>Install Stock Ticker</button>
        <ol class="stgsteps"><li>Tap the <b>⋮</b> menu at the top right</li><li>Tap <b>Install app</b> or <b>Add to Home screen</b></li><li>Open <b>Stock Ticker</b> from your home screen</li></ol>`}
  <p class="stgd" id="stgDone" hidden>Installed! Open <b>Stock Ticker</b> from your home screen to play.</p></div>`;
 document.body.appendChild(el);
 const ib=$('#stgInstall');if(ib)ib.onclick=async()=>{if(!bip)return;bip.prompt();try{const r=await bip.userChoice;if(r&&r.outcome==='accepted'){$('#stgDone').hidden=false;ib.hidden=true}}catch(e){}bip=null};
 addEventListener('appinstalled',()=>{const d=$('#stgDone');if(d)d.hidden=false;if(ib)ib.hidden=true});
})}

async function pickGame(code,q){const R=fire();
 for(;;){
  if(q){const {code:qc,host}=q;q=null;const r=await queueScreen(qc,host);
   if(r==='start'){if(host)window.ST_AUTOSTART=true;code=qc;history.replaceState(null,'','?g='+code)}
   else{if(r==='gone')LS.set('st-lastmsg','That rematch was cancelled.');code=''}}
  if(!code){window.ST_SPECTATE=false;const pick=await landing(LS.get('st-lastmsg')||'');LS.set('st-lastmsg','');
   if(pick.act==='new'){const gname=await askGameName();if(!gname)continue;
    let c='';for(let i=0;i<6;i++){c=newCode();const ex=(await R.ref('rooms/'+c+'/meta').get()).val();if(!ex)break}
    await R.ref('rooms/'+c+'/meta').set({host:myId(),name:gname,state:'queue',at:firebase.database.ServerValue.TIMESTAMP});
    const r=await queueScreen(c,true);if(r!=='start')continue;window.ST_AUTOSTART=true;code=c}
   else if(pick.act==='joinq'){const r=await queueScreen(pick.code,false);if(r==='gone'){LS.set('st-lastmsg','That game was cancelled.');continue}if(r!=='start')continue;code=pick.code}
   else{code=pick.code;window.ST_SPECTATE=pick.act==='watch'}
   history.replaceState(null,'','?g='+code)}
  const meta=(await R.ref('rooms/'+code+'/meta').get()).val();
  if(!meta||meta.state==='closed'){LS.set('st-lastmsg','That game isn’t available anymore. Pick another or start a new one.');code='';history.replaceState(null,'',location.pathname);continue}
  window.ST_CODE=code;window.ST_HOST=meta.host===myId();window.ST_HOSTID=meta.host||'';watchClose(code,meta.hostName||'');window.ST_NAME=meta.name||'';if(meta.name)document.title=meta.name+' · Stock Ticker';presence();LS.set('st-lastcode',code);
  const uid=myId();
  const user={id:async()=>uid,isOwner:async()=>window.ST_HOST,can:async()=>true,me:async()=>({name:LS.get('ticker-night-name')||''})};
  return{db:makeDb(code),user}}
}
async function boot(){
 if(isMobile()&&!standalone()&&!/[?&]browser=1/.test(location.search))await installGate();
 const R=fire();
 if(!R)return'table';
 const u=await signIn();
 if(u){authUser=u;window.ST_ACCOUNTS=true;await migrateOld(u);await loadProfile(u)}
 if(!savedName())await askName('',u?firstName(u.displayName):'');
 saveProfile();
 presence();
 return pickGame(codeFromUrl());
}
/* the host can close a game from the lobby; anyone inside goes back to the lobby */
const closedCodes=new Set();let closeRef=null;
function watchClose(code,hn){const R=fire();if(!R)return;try{if(closeRef)closeRef.off()}catch(e){}
 closeRef=R.ref('rooms/'+code+'/meta/state');
 closeRef.on('value',s=>{if(s.val()!=='closed'||window.ST_CODE!==code)return;closedCodes.add(code);try{closeRef.off()}catch(e){}closeRef=null;
  LS.set('st-lastmsg',(hn||'The host')+' closed that game.');backToList()})}
async function closeGame(code){const R=fire();if(!R)return;closedCodes.add(code);
 await R.ref('rooms/'+code+'/meta/state').set('closed').catch(()=>{});await R.ref('lobby/'+code).remove().catch(()=>{});
 setTimeout(()=>{R.ref('rooms/'+code).remove().catch(()=>{});R.ref('lobby/'+code).remove().catch(()=>{})},8000)}
/* back to the games list without reloading the page (a reload can leave installed phones zoomed in) */
let backBusy=false;
async function backToList(){if(backBusy)return;backBusy=true;
 try{const prev=window.ST_CODE;window.ST_CODE='';history.replaceState(null,'',location.pathname);presence();
  const B=await pickGame('');
  if(window.ST_CODE===prev&&window.STGoSame){STGoSame()}
  else window.STGoOnline&&STGoOnline(B.db,B.user)}
 catch(e){console.error(e);location.href=location.pathname}
 finally{backBusy=false}}
window.STBackToList=backToList;
/* play again: everyone from the finished game lands in one shared queue (first one to tap opens it) */
async function playAgain(){if(backBusy)return;backBusy=true;
 try{const R=fire(),old=window.ST_CODE;if(!R||!old){backBusy=false;return backToList()}
  const om=(await R.ref('rooms/'+old+'/meta').get()).val()||{};const mine=newCode();
  const tx=await R.ref('rooms/'+old+'/next').transaction(cur=>cur||mine);const code=tx.snapshot.val()||mine,host=code===mine;
  if(host){const base=(om.name||'Game').replace(/\s*\(\d+\)$/,''),n=(+((om.name||'').match(/\((\d+)\)$/)||[])[1]||1)+1;
   await R.ref('rooms/'+code+'/meta').set({host:myId(),name:base+' ('+n+')',state:'queue',at:firebase.database.ServerValue.TIMESTAMP})}
  window.ST_CODE='';history.replaceState(null,'',location.pathname);presence();
  const B=await pickGame('',{code,host});
  window.STGoOnline&&STGoOnline(B.db,B.user)}
 catch(e){console.error(e);location.href=location.pathname}
 finally{backBusy=false}}
window.STPlayAgain=playAgain;
/* lets the results screen say when someone has already opened the rematch queue */
window.STWatchNext=cb=>{const R=fire();if(!R||!window.ST_CODE)return()=>{};let mr=null,mh=null;
 const r=R.ref('rooms/'+window.ST_CODE+'/next'),h=s=>{const c=s.val();if(mr){mr.off('value',mh);mr=null}if(!c)return cb(null);
  mr=R.ref('rooms/'+c+'/meta');mh=ms=>{const m=ms.val();cb(m&&m.state==='queue'?m:null)};mr.on('value',mh)};
 r.on('value',h);return()=>{r.off('value',h);if(mr)mr.off('value',mh)}};

/* ---- invite: a link to share and a big QR code to scan ---- */
function openInvite(code){code=code||window.ST_CODE;if(!code)return;let ov=$('#stQr');
 if(!ov||ov.dataset.code!==code){if(ov)ov.remove();ov=document.createElement('div');ov.className='stqr';ov.id='stQr';ov.dataset.code=code;
  const name=(window.ST_NAME||'').trim();
  ov.innerHTML=`<div class="stqrc" role="dialog" aria-label="Invite players"><div class="stqrq">${window.qrSvg?qrSvg(linkFor(code)):''}</div>
   <div class="stqri"><small>Invite to</small><b class="stqrn">${esc(name||'this game')}</b><p>Scan with a phone camera, or share the link. Game code <b>${code}</b></p>
   <button class="btn" id="stCopy">${navigator.share?'Share link':'Copy link'}</button><button class="btn ghost" id="stQrX">Done</button></div></div>`;
  document.body.appendChild(ov);
  $('#stQrX').onclick=()=>{ov.hidden=true};ov.onclick=e=>{if(e.target===ov)ov.hidden=true};
  $('#stCopy').onclick=async()=>{const l=linkFor(code),b=$('#stCopy');try{if(navigator.share){await navigator.share({title:'Stock Ticker',text:'Join my Stock Ticker game'+(name?' “'+name+'”':'')+'!',url:l});return}
   await navigator.clipboard.writeText(l);b.textContent='Link copied'}catch(e){try{prompt('Copy this link:',l)}catch(x){}}}}
 ov.hidden=false}
window.STInvite=openInvite;

function standalone(){return matchMedia('(display-mode: fullscreen)').matches||matchMedia('(display-mode: standalone)').matches||navigator.standalone===true}
if(standalone())document.documentElement.classList.add('pwa');

if('serviceWorker' in navigator&&location.protocol==='https:')addEventListener('load',()=>{navigator.serviceWorker.register('sw.js').catch(()=>{})});

let lobbyKey='',lobbyBig='',lobbyAt=0,lobbyT=0,lobbyNext=null,lobbyWatch={};
function lobbyUpdate(m,order){const R=fire();if(!R||!window.ST_CODE||!m||closedCodes.has(window.ST_CODE))return;const names=order.map(([,p])=>p.name);
 const big=[window.ST_CODE,m.gameId,m.ended,names.join('|'),order.map(([id])=>id).join('|')].join('~'),key=big+'~'+m.seq;if(key===lobbyKey)return;
 const wait=10000-(Date.now()-lobbyAt);
 if(big===lobbyBig&&wait>0){lobbyNext=[m,order];if(!lobbyT)lobbyT=setTimeout(()=>{lobbyT=0;const x=lobbyNext;lobbyNext=null;if(x)lobbyUpdate(x[0],x[1])},wait);return}
 clearTimeout(lobbyT);lobbyT=0;lobbyKey=key;lobbyBig=big;lobbyAt=Date.now();
 // only updates an entry that's still there, so a game the host just closed can't reappear in the lobby
 if(lobbyWatch.code!==window.ST_CODE){try{lobbyWatch.off&&lobbyWatch.off()}catch(e){}const lr=R.ref('lobby/'+window.ST_CODE),f=sn=>{lobbyWatch.has=sn.exists()};
  lobbyWatch={code:window.ST_CODE,has:undefined,off:()=>lr.off('value',f)};lr.on('value',f)}
 if(lobbyWatch.has===undefined){lobbyKey='';lobbyBig='';lobbyAt=0;lobbyNext=[m,order];clearTimeout(lobbyT);lobbyT=setTimeout(()=>{lobbyT=0;const x=lobbyNext;lobbyNext=null;if(x)lobbyUpdate(x[0],x[1])},800);return}
 if(!lobbyWatch.has)return;
 // a transaction, so if the host closes the game at the same moment this write is dropped instead of bringing the game back
 const up={names:names.join(', '),ids:Object.fromEntries(order.map(([id,p])=>[id,(p&&p.av)||true])),roll:m.seq||0,ended:!!m.ended,...(window.ST_HOSTID?{hid:window.ST_HOSTID}:{}),...(window.ST_NAME?{name:window.ST_NAME}:{}),at:Date.now()+srvOff()};
 R.ref('lobby/'+window.ST_CODE).transaction(cur=>{if(!cur)return;const o={...cur,...up};delete o.q;delete o.qn;return o}).catch(()=>{})}
/* the server's clock, so "rolling now" in the lobby doesn't depend on each phone's clock being right */
let srvOffV=0,srvOffOn=false;function srvOff(){if(!srvOffOn){srvOffOn=true;try{fire().ref('.info/serverTimeOffset').on('value',s=>{srvOffV=+s.val()||0})}catch(e){}}return srvOffV}
window.STLobby=lobbyUpdate;
window.STBoot=boot;window.STStandalone=standalone;
})();
