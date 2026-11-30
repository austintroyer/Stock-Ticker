/* Stock Ticker push-to-talk (website only).
   Hold the mic button: your voice streams live to everyone else in the game.
   Release: it stops. Nothing is saved; each talk is deleted a few seconds after it ends.
   Audio is sent as 12 kHz mu-law in ~250 ms pieces through Firebase (rooms/<code>/live). */
(function(){
const $=s=>document.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const RATE=12000,MAX_MS=20000,CHUNK_MS=250;
let base='',me=null,actx=null;

/* ---------- mu-law codec ---------- */
function muEnc(x){x=Math.max(-1,Math.min(1,x));let s=x<0?0x80:0;let v=Math.abs(x)*32635+132;let e=7;for(let m=0x4000;!(v&m)&&e>0;m>>=1)e--;const man=(v>>(e+3))&0x0f;return ~(s|(e<<4)|man)&0xff}
const MU=new Float32Array(256);for(let i=0;i<256;i++){const u=~i&0xff,s=u&0x80,e=(u>>4)&7,m=u&0x0f;let v=((m<<3)+132)<<e;v-=132;MU[i]=(s?-v:v)/32768}
function b64(u){let s='';for(let i=0;i<u.length;i+=8192)s+=String.fromCharCode.apply(null,u.subarray(i,i+8192));return btoa(s)}
function unb64(t){const b=atob(t),u=new Uint8Array(b.length);for(let i=0;i<b.length;i++)u[i]=b.charCodeAt(i);return u}

function ctx(){if(window.STAudio){const c=STAudio();if(c)return c}if(!actx){const C=window.AudioContext||window.webkitAudioContext;if(C)actx=new C()}if(actx&&actx.state==='suspended')actx.resume().catch(()=>{});return actx}

/* ---------- UI ---------- */
function buildUI(){
 const anchor=document.querySelector('.hstack')||$('#setBtn')||$('#sndBtn');if(!anchor)return false;
 const mic=document.createElement('button');mic.id='vcMic';mic.className='fs vcmic';mic.setAttribute('aria-label','Tap for chat, hold to talk');
 mic.innerHTML='<svg viewBox="0 0 24 24" width="22" height="22" aria-hidden="true"><rect x="9" y="3" width="6" height="11" rx="3" fill="currentColor"/><path d="M6 11a6 6 0 0 0 12 0M12 17v4M9 21h6" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"/></svg>';
 anchor.parentNode.insertBefore(mic,anchor.nextSibling);
 const rb=document.createElement('div');rb.className='vcrec';rb.id='vcRec';rb.hidden=true;
 rb.innerHTML='<span class="rd"></span><b>LIVE</b><b id="vcT">0s</b><span class="vcwave"><i></i><i></i><i></i><i></i><i></i></span><small>Everyone can hear you · let go to stop</small>';
 document.body.appendChild(rb);
 const bub=document.createElement('div');bub.className='vcbub';bub.id='vcBub';bub.setAttribute('aria-live','polite');document.body.appendChild(bub);
 mic.insertAdjacentHTML('beforeend','<i class="dot" id="vcDot" hidden></i>');
 mic.addEventListener('pointerdown',pressDown);mic.addEventListener('pointerup',pressUp);mic.addEventListener('pointercancel',abort);
 mic.addEventListener('lostpointercapture',pressUp);mic.addEventListener('contextmenu',e=>e.preventDefault());
 mic.addEventListener('keydown',e=>{if((e.key===' '||e.key==='Enter')&&!e.repeat){e.preventDefault();pressDown(e)}});
 mic.addEventListener('keyup',e=>{if(e.key===' '||e.key==='Enter'){e.preventDefault();pressUp()}});
 addEventListener('blur',abort);document.addEventListener('visibilitychange',()=>{if(document.hidden)abort()});
 setTimeout(()=>window.STPlaceChat&&STPlaceChat(),0);
 return true}

/* ---------- press handling: tap = open chat, hold = talk (keeps going ½ s after you let go) ---------- */
const HOLD_MS=230,TAIL_MS=500;let pressing=false,held=false,holdT=0,tailT=0;
function pressDown(e){if(e&&e.preventDefault)e.preventDefault();if(pressing)return;pressing=true;
 const mic=$('#vcMic');try{if(e&&e.pointerId!=null)mic.setPointerCapture(e.pointerId)}catch(x){}
 if(tailT){clearTimeout(tailT);tailT=0;held=true;mic.classList.add('on');return}   // grabbed it again before the tail ran out
 held=false;mic.classList.add('press');clearTimeout(holdT);holdT=setTimeout(()=>{held=true;mic.classList.remove('press');down()},HOLD_MS)}
function pressUp(){if(!pressing)return;pressing=false;const mic=$('#vcMic');mic&&mic.classList.remove('press');
 if(!held){clearTimeout(holdT);holdT=0;window.STChatTap&&STChatTap();return}
 held=false;clearTimeout(tailT);tailT=setTimeout(()=>{tailT=0;up()},TAIL_MS)}
function abort(){pressing=false;held=false;clearTimeout(holdT);holdT=0;clearTimeout(tailT);tailT=0;up()}

/* ---------- talking ---------- */
let talking=false,stream=null,src=null,proc=null,mute=null,sid='',seq=0,pend=[],pendLen=0,ratio=4,frac=0,flushT=null,timerT=null,t0=0,startPending=false;
async function down(e){if(talking||startPending||!base)return;const info=me();if(!info||!info.name){window.STToast&&STToast('Join the game first.');return}
 const mic=$('#vcMic');
 startPending=true;mic.classList.add('on');const c=ctx();
 if(!c||!navigator.mediaDevices||!navigator.mediaDevices.getUserMedia){startPending=false;mic.classList.remove('on');window.STToast&&STToast('This phone can’t send voice.');return}
 try{stream=await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:true,noiseSuppression:true,autoGainControl:true,channelCount:1}})}
 catch(x){startPending=false;mic.classList.remove('on');window.STToast&&STToast('Allow the microphone to talk.');return}
 if(!startPending){stopStream();return}  // let go while the permission box was up
 startPending=false;talking=true;
 sid=Date.now().toString(36)+'_'+info.uid;seq=0;pend=[];pendLen=0;frac=0;ratio=c.sampleRate/RATE;
 const ref=firebase.database().ref(base+'/'+sid);
 ref.set({u:info.uid,n:info.name,at:firebase.database.ServerValue.TIMESTAMP,done:false}).catch(()=>{});
 src=c.createMediaStreamSource(stream);proc=c.createScriptProcessor(2048,1,1);mute=c.createGain();mute.gain.value=0;
 proc.onaudioprocess=ev=>{if(!talking)return;const inp=ev.inputBuffer.getChannelData(0);const out=[];
  for(let p=frac;p<inp.length;p+=ratio)out.push(muEnc(inp[Math.floor(p)]*1.6));frac=(frac-inp.length)%ratio;if(frac<0)frac+=ratio;
  const u=Uint8Array.from(out);pend.push(u);pendLen+=u.length};
 src.connect(proc);proc.connect(mute);mute.connect(c.destination);
 clearInterval(flushT);flushT=setInterval(flush,CHUNK_MS);
 t0=performance.now();$('#vcRec').hidden=false;$('#vcT').textContent='0s';clearInterval(timerT);
 timerT=setInterval(()=>{const ms=performance.now()-t0;$('#vcT').textContent=Math.floor(ms/1000)+'s';if(ms>=MAX_MS)abort()},250);
 try{navigator.vibrate&&navigator.vibrate(25)}catch(x){}}
function flush(){if(!pendLen||!sid)return;const u=new Uint8Array(pendLen);let o=0;for(const p of pend){u.set(p,o);o+=p.length}pend=[];pendLen=0;
 firebase.database().ref(base+'/'+sid+'/c/'+String(seq++).padStart(4,'0')).set(b64(u)).catch(()=>{})}
function stopStream(){try{src&&src.disconnect();proc&&proc.disconnect();mute&&mute.disconnect()}catch(x){}src=proc=mute=null;if(stream){stream.getTracks().forEach(t=>t.stop());stream=null}}
function up(){const mic=$('#vcMic');if(mic)mic.classList.remove('on');if(startPending){startPending=false;return}if(!talking)return;talking=false;
 clearInterval(timerT);clearInterval(flushT);$('#vcRec').hidden=true;flush();stopStream();
 const id=sid,ref=firebase.database().ref(base+'/'+id);sid='';
 ref.child('done').set(true).catch(()=>{});setTimeout(()=>ref.remove().catch(()=>{}),6000)}

/* ---------- listening ---------- */
const live={};
let lref=null;
function listen(){const lr=lref=firebase.database().ref(base);
 lr.on('child_added',s=>{const id=s.key,v=s.val()||{};const info=me();if(info&&v.u===info.uid)return;if(live[id])return;
  if(v.done||(v.at&&Math.abs(Date.now()-v.at)>60000))return;startPlay(id,v)});
 lr.on('child_removed',s=>endPlay(s.key))}
function startPlay(id,v){const L=live[id]={n:v.n||'Someone',next:0,cref:null,last:Date.now(),seen:new Set()};showBub();
 const cr=firebase.database().ref(base+'/'+id+'/c');L.cref=cr;
 L.onChunk=s=>{if(L.seen.has(s.key))return;L.seen.add(s.key);L.last=Date.now();playChunk(L,s.val())};cr.on('child_added',L.onChunk);
 const dr=firebase.database().ref(base+'/'+id+'/done');L.dref=dr;L.onDone=s=>{if(s.val()===true)setTimeout(()=>endPlay(id),Math.max(0,(L.next-(ctx()?ctx().currentTime:0))*1000)+300)};dr.on('value',L.onDone);
 L.watch=setInterval(()=>{if(Date.now()-L.last>4000)endPlay(id)},1000)}
function playChunk(L,t){if(window.STSoundOn&&!STSoundOn())return;const c=ctx();if(!c||!t)return;const u=unb64(t),sr=c.sampleRate,r=sr/RATE,n=Math.floor(u.length*r);
 const buf=c.createBuffer(1,n,sr),d=buf.getChannelData(0);for(let i=0;i<n;i++){const p=i/r,a=Math.floor(p),f=p-a,x=MU[u[a]],y=MU[u[Math.min(u.length-1,a+1)]];d[i]=x+(y-x)*f}
 const s=c.createBufferSource(),g=c.createGain();g.gain.value=1;s.buffer=buf;s.connect(g).connect(c.destination);
 const now=c.currentTime;if(L.next<now+0.05)L.next=now+0.2;s.start(L.next);L.next+=buf.duration}
function endPlay(id){const L=live[id];if(!L)return;delete live[id];clearInterval(L.watch);try{L.cref.off('child_added',L.onChunk);L.dref.off('value',L.onDone)}catch(x){}showBub()}
function showBub(){const b=$('#vcBub');if(!b)return;const names=Object.values(live).map(l=>l.n);
 if(!names.length){b.classList.remove('on');return}
 b.innerHTML=`<span class="mic"></span><b>${names.map(esc).join(' & ')}</b><span class="vcwave"><i></i><i></i><i></i><i></i><i></i></span>`;b.classList.add('on')}

let started=false;
function start(code,meFn){if(meFn)me=meFn;if(!window.firebase||!firebase.apps.length)return;
 if(started){try{lref&&lref.off()}catch(x){}Object.keys(live).forEach(endPlay);base='rooms/'+code+'/live';listen();return}
 if(!buildUI())return;started=true;base='rooms/'+code+'/live';listen()}
window.STVoice={start};
})();
