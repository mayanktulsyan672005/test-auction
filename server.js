const express=require('express'),http=require('http'),path=require('path'),{Server}=require('socket.io'),crypto=require('crypto'),{Pool}=require('pg');
const app=express(),server=http.createServer(app),io=new Server(server,{cors:{origin:true,credentials:true}}),rooms=new Map();
const dbPool=process.env.DATABASE_URL?new Pool({connectionString:process.env.DATABASE_URL,max:5,connectionTimeoutMillis:10000,idleTimeoutMillis:30000}):null;
const persistQueues=new Map();
const TEAMS=['Chennai Super Kings','Mumbai Indians','Royal Challengers Bengaluru','Kolkata Knight Riders','Sunrisers Hyderabad','Rajasthan Royals','Delhi Capitals','Punjab Kings','Gujarat Titans','Lucknow Super Giants'];
const validTeam=t=>TEAMS.includes(String(t||'')),teamTaken=(r,t,x)=>[...r.players.values()].some(p=>p.id!==x&&p.team===t);
app.get('/',(req,res)=>{
 if(req.query.room)return res.redirect(302,'/friends?room='+encodeURIComponent(String(req.query.room).toUpperCase()));
 res.sendFile(path.join(__dirname,'home.html'));
});
app.get('/ai',(_q,res)=>res.sendFile(path.join(__dirname,'index.html')));
app.get('/friends',(_q,res)=>res.sendFile(path.join(__dirname,'multiplayer.html')));
app.get('/multiplayer',(req,res)=>res.redirect(302,'/friends'+(req.url.includes('?')?req.url.slice(req.url.indexOf('?')):'')));
app.get('/robots.txt',(_req,res)=>{res.set('Cache-Control','no-store, no-cache, must-revalidate, proxy-revalidate');res.set('Pragma','no-cache');res.set('Expires','0');res.type('text/plain').send('User-agent: *\nAllow: /\nSitemap: https://test-auction-multiplayer-fix.onrender.com/sitemap.xml\n');});
app.get('/sitemap.xml',(_req,res)=>res.type('application/xml').send('<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"><url><loc>https://test-auction-multiplayer-fix.onrender.com/</loc></url><url><loc>https://test-auction-multiplayer-fix.onrender.com/ai</loc></url><url><loc>https://test-auction-multiplayer-fix.onrender.com/friends</loc></url></urlset>'));
app.use(express.static(__dirname));app.get('/health',(_q,s)=>s.json({ok:true,service:'test-auction-multiplayer',rooms:rooms.size,persistence:dbPool?'postgres-configured':'disabled'}));
const makeCode=()=>crypto.randomBytes(3).toString('hex').toUpperCase();
const clean=r=>({code:r.code,name:r.name,hostId:r.hostId,hostConnected:!!r.hostSocket,maxPlayers:10,teams:TEAMS,aiTeams:r.aiTeams,poolSize:r.poolSize||300,timer:r.auction?.timer||r.timer||10,status:r.status,chat:r.chat||[],activity:r.activity||[],players:[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:p.ready,connected:p.connected,host:p.id===r.hostId})),auction:r.auction?publicAuction(r):null});
function roomSnapshot(r){
 const players=[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:!!p.ready,passedLot:p.passedLot,connected:false,socketId:null}));
 const kickedPlayers=[...r.kickedPlayers.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:!!p.ready,passedLot:p.passedLot,connected:false,socketId:null}));
 const a=r.auction;
 const auction=a?{status:a.status,pool:a.pool,idx:a.idx,current:a.current,high:a.high,highBid:a.highBid,timer:a.timer,deadline:a.deadline,pausedRemaining:a.pausedRemaining,teams:a.teams,feed:a.feed,lastResult:a.lastResult,unsoldPlayers:a.unsoldPlayers||[],waitingNext:!!a.waitingNext}:null;
 return {code:r.code,name:r.name,hostId:r.hostId,chat:r.chat||[],activity:r.activity||[],aiTeams:r.aiTeams,poolSize:r.poolSize||300,timer:r.auction?.timer||r.timer||10,status:r.status,players,kickedPlayers,auction};
}
function persistRoom(r){
 if(!dbPool)return;
 let snapshot;
 try{snapshot=JSON.stringify(roomSnapshot(r));}catch(e){console.error('Room snapshot failed:',e.message);return;}
 const previous=persistQueues.get(r.code)||Promise.resolve();
 const next=previous.catch(()=>{}).then(()=>dbPool.query('INSERT INTO auction_rooms(code,state,updated_at) VALUES($1,$2::jsonb,NOW()) ON CONFLICT(code) DO UPDATE SET state=EXCLUDED.state,updated_at=NOW()',[r.code,snapshot])).catch(e=>console.error('Room persistence failed for '+r.code+':',e.message));
 persistQueues.set(r.code,next);
}
async function restoreRooms(){
 if(!dbPool)return;
 await dbPool.query('CREATE TABLE IF NOT EXISTS auction_rooms(code TEXT PRIMARY KEY,state JSONB NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())');
 const result=await dbPool.query('SELECT state FROM auction_rooms');
 for(const row of result.rows){
  const x=typeof row.state==='string'?JSON.parse(row.state):row.state;
  if(!x?.code)continue;
  const players=(x.players||[]).map(p=>[p.id,{...p,connected:false,socketId:null}]);
  const kicked=(x.kickedPlayers||[]).map(p=>[p.id,{...p,connected:false,socketId:null}]);
  const a=x.auction?{...x.auction,interval:null,nextTimeout:null}:null;
  const r={code:x.code,name:x.name||'Test Cricket Auction Room',chat:Array.isArray(x.chat)?x.chat.slice(-100):[],activity:Array.isArray(x.activity)?x.activity.slice(-100):[],hostId:x.hostId,hostSocket:null,aiTeams:x.aiTeams!==false,poolSize:[100,150,200,250,300,400,500].includes(+x.poolSize)?+x.poolSize:300,timer:[5,10,15,20].includes(+(a?.timer||x.timer))?+(a?.timer||x.timer):10,status:x.status||'lobby',players:new Map(players),kickedPlayers:new Map(kicked),auction:a};
  rooms.set(r.code,r);
 }
 for(const r of rooms.values())resumeAuction(r);
 console.log('Restored '+rooms.size+' auction rooms from PostgreSQL');
}
function resumeAuction(r){
 const a=r.auction;
 if(!a||a.status!=='live'||r.status!=='auction')return;
 if(a.current){
  if(!Number.isFinite(a.deadline)||a.deadline<=Date.now()){finishLot(r);return;}
  a.interval=setInterval(()=>tick(r),200);
  if(r.aiTeams)setTimeout(()=>aiBid(r),900);
 }else if(a.waitingNext){
  a.nextTimeout=setTimeout(()=>{a.nextTimeout=null;if(a.status==='live'){a.waitingNext=false;nextLot(r);}},1700);
 }else nextLot(r);
}

function publicAuction(r){let a=r.auction;return {status:a.status,lot:a.idx+1,total:a.pool.length,player:a.current,bid:a.highBid,nextBid:a.high?a.highBid+step(a.current||{},a.highBid):(a.current?.base||0),leader:a.high?{id:a.high.id,name:a.high.name,team:a.high.team}:null,seconds:a.status==='paused'?Math.max(0,Math.ceil((a.pausedRemaining||0)/1000)):Math.max(0,Math.ceil((a.deadline-Date.now())/1000)),timer:a.timer,teams:a.teams.map(t=>({...t,playerName:r.players.get(t.id)?.name||null})),feed:a.feed.slice(-100),activity:(r.activity||[]).slice(-100),remainingIds:a.pool.slice(a.idx).map(p=>p.id),unsoldPlayers:a.unsoldPlayers||[],lastResult:a.lastResult||null}}
function publish(r){persistRoom(r);io.to(r.code).emit('room:update',clean(r));}
function recordActivity(r,message){const item={text:String(message),createdAt:Date.now()};r.activity=r.activity||[];r.activity.push(item);if(r.activity.length>100)r.activity.shift();if(r.auction){r.auction.feed.push(item.text);if(r.auction.feed.length>100)r.auction.feed.shift();io.to(r.code).emit('auction:state',publicAuction(r));}persistRoom(r);}
function log(r,m){recordActivity(r,m);}
function stopTimer(a){if(a.interval)clearInterval(a.interval);a.interval=null;}
function finishLot(r){let a=r.auction;if(!a||a.status!=='live'||!a.current)return;stopTimer(a);if(a.high){let t=a.teams.find(x=>x.id===a.high.id);if(t){t.purse-=a.highBid;t.squad.push({...a.current,price:a.highBid});a.lastResult={player:a.current,sold:true,team:t.team,amount:a.highBid};log(r,'SOLD: '+a.current.name+' → '+t.team+' for ₹'+a.highBid.toFixed(2)+' Cr');}}else{a.lastResult={player:a.current,sold:false,team:null,amount:0};a.unsoldPlayers=a.unsoldPlayers||[];a.unsoldPlayers.push({...a.current});log(r,a.current.name+' went UNSOLD');}a.idx++;a.current=null;a.high=null;a.highBid=0;a.waitingNext=true;persistRoom(r);a.nextTimeout=setTimeout(()=>{a.nextTimeout=null;if(a.status==='live'){a.waitingNext=false;nextLot(r);}},1700);}
function tick(r){let a=r.auction;if(!a||a.status!=='live')return;if(Date.now()>=a.deadline){finishLot(r);return;}io.to(r.code).emit('auction:tick',{seconds:Math.max(0,Math.ceil((a.deadline-Date.now())/1000))});}
function shuffle(xs){let z=xs.slice();for(let i=z.length-1;i>0;i--){let j=crypto.randomInt(i+1);[z[i],z[j]]=[z[j],z[i]];}return z;}
function shuffleCappedByRole(players){const sections=[['Wicketkeeper'],['Batter'],['Fast bowler','Spinner'],['All-rounder']];const ordered=sections.flatMap(roles=>shuffle(players.filter(p=>p.status==='Capped'&&roles.includes(p.role))));const known=new Set(ordered.map(p=>p.id));ordered.push(...shuffle(players.filter(p=>p.status==='Capped'&&!known.has(p.id))));return ordered;}
function nextLot(r){let a=r.auction;if(!a||a.status!=='live')return;a.lastResult=null;if(a.idx>=a.pool.length){a.status='complete';publish(r);io.to(r.code).emit('auction:complete');return;}a.current=a.pool[a.idx];a.high=null;a.highBid=a.current.base;a.deadline=Date.now()+a.timer*1000;log(r,'LOT '+(a.idx+1)+': '+a.current.name+' ('+a.current.role+', '+a.current.country+') · Base ₹'+a.current.base+' Cr');stopTimer(a);a.interval=setInterval(()=>tick(r),200);if(a.aiTeams)setTimeout(()=>aiBid(r),900);publish(r);}
function step(p,b){return p.status==='Uncapped'?.10:(b>=5?.25:.20)}
function canBuy(t,p){return t.squad.length<t.limit&&(p.country==='India'||t.squad.filter(x=>x.country!=='India').length<8);}
function aiBid(r){
 const a=r.auction;
 if(!a||a.status!=='live'||!a.current)return;
 const player=a.current;
 const base=Math.max(0.1,+player.base||0.1);
 const amount=a.high?a.highBid+step(player,a.highBid):base;
 const role=player.role==='Fast bowler'||player.role==='Spinner'?'Bowler':player.role;
 const targets={Batter:5,Wicketkeeper:2,'All-rounder':3,Bowler:5};
 const rating=Number(player.rating||player.overall||player.skillRating||0);
 const tier=String(player.tier||player.category||'').toLowerCase();
 const elite=rating>=88||/marquee|elite|legend|platinum|gold|tier.?s|tier.?a/.test(tier);
 const quality=player.status==='Uncapped'?3.0:(elite?5.0:4.2);
 const teams=a.teams.filter(t=>t.ai&&a.high?.id!==t.id&&canBuy(t,player)&&t.purse>=amount).map(t=>{
  const slotsLeft=t.limit-t.squad.length;
  if(slotsLeft<=0)return null;
  const roleCount=t.squad.filter(p=>(p.role==='Fast bowler'||p.role==='Spinner'?'Bowler':p.role)===role).length;
  const need=Math.max(0,(targets[role]||3)-roleCount);
  if(!need)return null;
  const originalPurse=Math.max(1,Number(t.initialPurse)||100);
  const avgSlotBudget=t.purse/Math.max(1,slotsLeft);
  const reserve=Math.max(0,slotsLeft-1)*avgSlotBudget*.75;
  const spendable=Math.max(0,t.purse-reserve);
  const needFactor=need>=4?1.18:need===3?1.10:need===2?1.0:.88;
  const persona=Math.max(.8,Math.min(1.15,Number(t.aiAggression)||1));
  const valuation=base*quality*needFactor*persona;
  // Hard ceiling is independent of AI aggression: no player can consume more than 10% of opening purse.
  const hardCap=originalPurse*.10;
  const maxBid=Math.min(spendable,hardCap,Math.max(base,valuation));
  return {t,need,maxBid};
 }).filter(x=>x&&amount<=x.maxBid)
 .sort((x,y)=>(y.need-x.need)||(y.maxBid-x.maxBid));
 if(!teams.length)return;
 const choice=teams[0];
 const pressure=amount/Math.max(.01,choice.maxBid);
 const remaining=Math.max(0,(choice.maxBid-amount)/Math.max(.01,choice.maxBid));
 const chance=Math.max(.03,Math.min(.62,.10+choice.need*.065+remaining*.18-pressure*.10));
 const delay=1100+Math.floor(Math.random()*2200);
 const wait=Math.max(0,Math.min(delay,Math.max(0,a.deadline-Date.now()-250)));
 setTimeout(()=>{
  if(a.status!=='live'||a.current?.id!==player.id)return;
  const nextAmount=a.high?a.highBid+step(player,a.highBid):base;
  if(a.high?.id===choice.t.id||nextAmount>choice.maxBid||!canBuy(choice.t,player)||choice.t.purse<nextAmount)return;
  const clutch=Date.now()>=a.deadline-2200;
  if(Math.random()<(clutch?Math.min(.72,chance+.08):chance)){
   a.high={id:choice.t.id,name:choice.t.team,team:choice.t.team};
   a.highBid=nextAmount;
   a.deadline=Math.max(a.deadline,Date.now()+Math.min(a.timer*1000,3000));
   log(r,choice.t.team+' bids ₹'+nextAmount.toFixed(2)+' Cr for '+player.name);
   setTimeout(()=>aiBid(r),900);
  }
 },wait);
}
function leave(s){const c=s.data.roomCode;if(!c)return;const r=rooms.get(c);if(!r)return;const p=r.players.get(s.data.playerId);if(p&&p.socketId===s.id){p.connected=false;p.socketId=null;recordActivity(r,p.name+' disconnected');}s.leave(c);s.data.roomCode=null;if(r.hostId===s.data.playerId)r.hostSocket=null;publish(r);}
io.on('connection',s=>{
s.on('room:create',(d={},ack=()=>{})=>{if(!validTeam(d.team))return ack({ok:false,error:'Please select an IPL team'});let c=makeCode();while(rooms.has(c))c=makeCode();let id=crypto.randomUUID(),r={code:c,name:'Test Cricket Auction Room',hostId:id,hostSocket:s.id,aiTeams:d.aiTeams!==false,poolSize:[100,150,200,250,300,400,500].includes(+d.poolSize)?+d.poolSize:300,timer:[5,10,15,20].includes(+d.timer)?+d.timer:10,status:'lobby',players:new Map(),kickedPlayers:new Map(),chat:[],activity:[],auction:null};r.players.set(id,{id,name:String(d.playerName||'Host').slice(0,24),team:d.team,ready:false,connected:true,socketId:s.id});rooms.set(c,r);s.join(c);s.data.roomCode=c;s.data.playerId=id;recordActivity(r,String(d.playerName||'Host')+' created the room and joined');ack({ok:true,code:c,playerId:id,hostToken:id,room:clean(r)});publish(r);io.to(s.id).emit('chat:history',r.chat||[]);});
s.on('room:join',(d={},ack=()=>{})=>{let r=rooms.get(String(d.code||'').toUpperCase());if(!r)return ack({ok:false,error:'Room not found. It may have expired after a server restart.'});if(r.status==='ended')return ack({ok:false,error:'Room has ended'});let old=d.playerId&&r.players.get(d.playerId);if(!old&&d.playerId&&r.kickedPlayers.has(d.playerId))old=r.kickedPlayers.get(d.playerId);if(!old&&r.status!=='lobby'){const cleanName=v=>String(v||'').trim().toLowerCase().replace(/\\s+/g,' ');const sameName=[...r.players.values()].filter(p=>!p.connected&&cleanName(p.name)===cleanName(d.playerName));const sameTeam=sameName.filter(p=>p.team===d.team);if(sameTeam.length===1)old=sameTeam[0];else if(sameName.length===1)old=sameName[0];}if(!old&&r.players.size>=10)return ack({ok:false,error:'Room is full (maximum 10 players)'});const isNewPlayer=!old;let id=old?old.id:crypto.randomUUID(),team=String(r.status!=='lobby'&&old?old.team:(d.team||old?.team||''));if(!validTeam(team))return ack({ok:false,error:'Please select an available IPL team'});if(teamTaken(r,team,id))return ack({ok:false,error:team+' is already taken. Choose another team.'});if(old&&r.kickedPlayers.has(id))r.kickedPlayers.delete(id);let p=old||{id,name:'',team:'',ready:false,connected:false,socketId:null};p.name=String(d.playerName||p.name||'Player').slice(0,24);p.team=team;p.connected=true;p.socketId=s.id;r.players.set(id,p);if(isNewPlayer&&r.auction&&['live','paused'].includes(r.auction.status)){const a=r.auction;let teamSlot=a.teams.find(t=>t.ai&&t.team===team);if(teamSlot){if(a.high?.id===teamSlot.id){r.players.delete(id);return ack({ok:false,error:'That team is currently leading the bid. Please choose another team.'});}teamSlot.id=id;teamSlot.ai=false;teamSlot.playerName=p.name;}else{const reference=a.teams.find(t=>!t.ai)||a.teams[0];const spent=reference?reference.squad.reduce((v,x)=>v+(+x.price||0),0):0;const purse=reference?reference.purse+spent:100;const limit=reference?.limit||25;a.teams.push({id,team,purse,limit,squad:[],ai:false,playerName:p.name});}recordActivity(r,p.name+' joined the live auction and took '+team);}if(id===r.hostId)r.hostSocket=s.id;s.join(r.code);s.data.roomCode=r.code;s.data.playerId=id;recordActivity(r,p.name+' joined the room · '+p.team);ack({ok:true,code:r.code,playerId:id,hostToken:id,room:clean(r)});publish(r);io.to(s.id).emit('chat:history',r.chat||[]);});
s.on('room:sync',(d={},ack=()=>{})=>{const r=rooms.get(s.data.roomCode);if(!r||!s.data.playerId||!r.players.has(s.data.playerId))return ack({ok:false});ack({ok:true,room:clean(r)});});
s.on('chat:send',(raw,ack=()=>{})=>{const r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);if(!r||!p||!p.connected)return ack({ok:false,error:'Join a room before chatting'});const isGif=!!raw&&typeof raw==='object'&&raw.type==='gif';let item;if(isGif){let gifUrl;try{gifUrl=new URL(String(raw.url||''));}catch{return ack({ok:false,error:'Invalid GIF link'});}if(gifUrl.protocol!=='https:'||gifUrl.href.length>2000)return ack({ok:false,error:'GIF must use a valid HTTPS link'});item={id:crypto.randomUUID(),type:'gif',url:gifUrl.href,title:String(raw.title||'GIF').replace(/[\\u0000-\\u001f\\u007f]/g,' ').trim().slice(0,120),source:String(raw.source||'').slice(0,120),name:p.name,team:p.team,time:new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}),createdAt:Date.now()};}else{const message=String(raw||'').replace(/[\\u0000-\\u001f\\u007f]/g,' ').trim().slice(0,250);if(!message)return ack({ok:false,error:'Type a message first'});item={id:crypto.randomUUID(),type:'text',name:p.name,team:p.team,text:message,time:new Date().toLocaleTimeString('en-IN',{hour:'2-digit',minute:'2-digit'}),createdAt:Date.now()};}r.chat=r.chat||[];r.chat.push(item);if(r.chat.length>100)r.chat.shift();persistRoom(r);io.to(r.code).emit('chat:message',item);ack({ok:true});});
s.on('player:ready',(v,ack=()=>{})=>{let r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);if(!p)return ack({ok:false,error:'Not in a room'});p.ready=!!v;recordActivity(r,p.name+(p.ready?' is ready':' is not ready'));publish(r);ack({ok:true});});
s.on('player:team',(team,ack=()=>{})=>{let r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);if(!p||r.status!=='lobby')return ack({ok:false,error:'Team selection unavailable'});if(!validTeam(team)||teamTaken(r,team,p.id))return ack({ok:false,error:'Team unavailable'});p.team=team;p.ready=false;recordActivity(r,p.name+' selected '+team);publish(r);ack({ok:true});});
s.on('host:settings',(d={},ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});if(r.status!=='lobby')return ack({ok:false,error:'Settings locked'});if(typeof d.aiTeams==='boolean')r.aiTeams=d.aiTeams;if(d.timer!==undefined){const n=+d.timer;if(![5,10,15,20].includes(n))return ack({ok:false,error:'Invalid timer'});r.timer=n;}publish(r);ack({ok:true});});
s.on('host:kick',(id,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let p=r.players.get(id);if(!p||id===r.hostId)return ack({ok:false,error:'Player unavailable'});let target=p.socketId&&io.sockets.sockets.get(p.socketId);if(target){target.emit('room:kicked');target.leave(r.code);target.data.roomCode=null;}p.connected=false;p.socketId=null;r.players.delete(id);r.kickedPlayers.set(id,p);recordActivity(r,p.name+' was removed from the room by the host');publish(r);ack({ok:true});});
s.on('host:start',(d={},ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});if(r.status!=='lobby')return ack({ok:false,error:'Not in lobby'});if([...r.players.values()].some(p=>p.connected&&(!p.ready||!validTeam(p.team))))return ack({ok:false,error:'Everyone connected must be ready'});let available=Array.isArray(d.pool)?d.pool:[];if(available.length<1)return ack({ok:false,error:'Player pool missing'});const poolSize=[100,150,200,250,300,400,500].includes(+r.poolSize)?+r.poolSize:300;let pool;if(poolSize>=available.length){pool=shuffle(available);}else{const indian=available.filter(p=>p.country==='India'),overseas=available.filter(p=>p.country!=='India'),indianCount=Math.round(poolSize*3/5),overseasCount=poolSize-indianCount;if(indian.length<indianCount||overseas.length<overseasCount)return ack({ok:false,error:'This player pool cannot meet the 3:2 Indian-to-Overseas ratio. Choose a smaller pool.'});pool=[...shuffle(indian).slice(0,indianCount),...shuffle(overseas).slice(0,overseasCount)];}const purse=[75,100,150,200].includes(+d.purse)?+d.purse:100,squadSize=[15,18,25].includes(+d.squadSize)?+d.squadSize:25;const teams=[...r.players.values()].map((p,i)=>({id:p.id,team:p.team,purse:purse,initialPurse:purse,limit:squadSize,squad:[],ai:false}));if(r.aiTeams){for(const team of TEAMS.filter(t=>!teams.some(x=>x.team===t)))teams.push({id:'AI-'+team,team,purse:purse,initialPurse:purse,aiAggression:0.88+Math.random()*0.28,limit:squadSize,squad:[],ai:true});}r.auction={status:'live',pool:[...shuffleCappedByRole(pool),...shuffle(pool.filter(p=>p.status==='Uncapped'))],idx:0,current:null,high:null,highBid:0,timer:[5,10,15,20].includes(+d.timer)?+d.timer:(r.timer||10),deadline:0,teams,feed:(r.activity||[]).slice(-100),unsoldPlayers:[],interval:null};r.timer=r.auction.timer;r.status='auction';recordActivity(r,'Auction has started');publish(r);io.to(r.code).emit('auction:started');nextLot(r);ack({ok:true});});
s.on('auction:bid',(d,ack=()=>{})=>{if(typeof d==='function')ack=d;let r=rooms.get(s.data.roomCode),a=r?.auction,p=r?.players.get(s.data.playerId);if(!a||a.status!=='live'||!a.current)return ack({ok:false,error:'Auction is not live'});let t=a.teams.find(x=>x.id===p?.id);if(!t)return ack({ok:false,error:'Your team is not in this auction'});if(p.passedLot===a.idx)return ack({ok:false,error:'You passed this lot and cannot bid again'});if(a.high?.id===t.id)return ack({ok:false,error:'Another team must outbid you first'});let amount=a.high?a.highBid+step(a.current,a.highBid):a.current.base;if(!canBuy(t,a.current)||t.purse<amount)return ack({ok:false,error:'Purse, squad limit or overseas limit reached'});a.high={id:t.id,name:t.team,team:t.team};a.highBid=amount;a.deadline=Date.now()+a.timer*1000;log(r,t.team+' bids ₹'+amount.toFixed(2)+' Cr for '+a.current.name);if(r.aiTeams)setTimeout(()=>aiBid(r),700);ack({ok:true});});
s.on('auction:pass',(d,ack=()=>{})=>{if(typeof d==='function')ack=d;let r=rooms.get(s.data.roomCode),a=r?.auction;if(!a||a.status!=='live'||!a.current)return ack({ok:false,error:'Auction is not live'});let p=r.players.get(s.data.playerId);if(!p)return ack({ok:false,error:'Not in room'});p.passedLot=a.idx;persistRoom(r);ack({ok:true});});
s.on('host:timer',(v,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let n=+v;if(![5,10,15,20].includes(n))return ack({ok:false,error:'Invalid timer'});let a=r.auction;if(!a)return ack({ok:false,error:'No auction'});a.timer=n;r.timer=n;if(a.status==='paused'&&a.current)a.pausedRemaining=n*1000;else if(a.current)a.deadline=Date.now()+n*1000;log(r,'Host changed timer to '+n+' seconds');ack({ok:true});});
s.on('host:auction-rules',(d={},ack=()=>{})=>{const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});const a=r.auction;if(!a||!['live','paused'].includes(a.status))return ack({ok:false,error:'Auction settings are unavailable'});const purse=+d.purse,squadSize=+d.squadSize;if(![75,100,150,200].includes(purse))return ack({ok:false,error:'Choose a valid team purse'});if(![15,18,25].includes(squadSize))return ack({ok:false,error:'Choose a valid squad size'});for(const t of a.teams){const spent=t.squad.reduce((v,p)=>v+(+p.price||0),0);if(t.squad.length>squadSize)return ack({ok:false,error:t.team+' already has more players than this squad limit'});if(spent>purse)return ack({ok:false,error:t.team+' has already spent more than this purse'});if(a.high?.id===t.id&&a.highBid>purse-spent)return ack({ok:false,error:t.team+' has a live bid above this purse'});}for(const t of a.teams){const spent=t.squad.reduce((v,p)=>v+(+p.price||0),0);t.purse=purse-spent;t.limit=squadSize;}log(r,'Host updated team purse to ₹'+purse+' Cr and squad limit to '+squadSize+' players');publish(r);ack({ok:true});});
s.on('host:pause',(paused,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let a=r.auction;if(!a)return ack({ok:false,error:'No auction'});if(paused){a.pausedRemaining=a.current?Math.max(0,a.deadline-Date.now()):null;stopTimer(a);if(a.nextTimeout){clearTimeout(a.nextTimeout);a.nextTimeout=null;a.waitingNext=true;}a.status='paused';}else{a.status='live';if(a.current){a.deadline=Date.now()+(a.pausedRemaining??a.timer*1000);a.pausedRemaining=null;a.interval=setInterval(()=>tick(r),200);if(r.aiTeams)setTimeout(()=>aiBid(r),700);}else if(a.waitingNext){a.waitingNext=false;nextLot(r);}}recordActivity(r,paused?'Auction paused by room creator':'Auction resumed');publish(r);ack({ok:true});});
s.on('host:end',(d,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});r.status='ended';if(r.auction){r.auction.status='ended';stopTimer(r.auction);if(r.auction.nextTimeout)clearTimeout(r.auction.nextTimeout);}recordActivity(r,'Auction ended by room creator');publish(r);io.to(r.code).emit('auction:ended');ack({ok:true});});
s.on('disconnect',()=>leave(s));
});
async function shutdown(){console.log('Saving auction rooms before shutdown…');try{await Promise.all([...persistQueues.values()]);if(dbPool)await dbPool.end();}catch(e){console.error('Shutdown save failed:',e.message);}server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),5000).unref();}
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
async function start(){if(dbPool){await restoreRooms();}else console.warn('DATABASE_URL is not set; room persistence is disabled.');server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('Test Auction multiplayer listening'));}
start().catch(e=>{console.error('Database startup failed:',e);process.exit(1);});
