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
app.use(express.static(__dirname));app.get('/health',(_q,s)=>s.json({ok:true,service:'test-auction-multiplayer',rooms:rooms.size,persistence:dbPool?'postgres-configured':'disabled'}));
const makeCode=()=>crypto.randomBytes(3).toString('hex').toUpperCase();
const clean=r=>({code:r.code,name:r.name,hostId:r.hostId,hostConnected:!!r.hostSocket,maxPlayers:10,teams:TEAMS,aiTeams:r.aiTeams,poolSize:r.poolSize||300,timer:r.auction?.timer||r.timer||10,status:r.status,players:[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:p.ready,connected:p.connected,host:p.id===r.hostId})),auction:r.auction?publicAuction(r):null});
function roomSnapshot(r){
 const players=[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:!!p.ready,passedLot:p.passedLot,connected:false,socketId:null}));
 const kickedPlayers=[...r.kickedPlayers.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:!!p.ready,passedLot:p.passedLot,connected:false,socketId:null}));
 const a=r.auction;
 const auction=a?{status:a.status,pool:a.pool,idx:a.idx,current:a.current,high:a.high,highBid:a.highBid,timer:a.timer,deadline:a.deadline,pausedRemaining:a.pausedRemaining,teams:a.teams,feed:a.feed,lastResult:a.lastResult,waitingNext:!!a.waitingNext}:null;
 return {code:r.code,name:r.name,hostId:r.hostId,aiTeams:r.aiTeams,poolSize:r.poolSize||300,timer:r.auction?.timer||r.timer||10,status:r.status,players,kickedPlayers,auction};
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
  const r={code:x.code,name:x.name||'Test Cricket Auction Room',hostId:x.hostId,hostSocket:null,aiTeams:x.aiTeams!==false,poolSize:[100,150,200,250,300,400,500].includes(+x.poolSize)?+x.poolSize:300,timer:[5,10,15,20].includes(+(a?.timer||x.timer))?+(a?.timer||x.timer):10,status:x.status||'lobby',players:new Map(players),kickedPlayers:new Map(kicked),auction:a};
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

function publicAuction(r){let a=r.auction;return {status:a.status,lot:a.idx+1,total:a.pool.length,player:a.current,bid:a.highBid,nextBid:a.high?a.highBid+step(a.current||{},a.highBid):(a.current?.base||0),leader:a.high?{id:a.high.id,name:a.high.name,team:a.high.team}:null,seconds:a.status==='paused'?Math.max(0,Math.ceil((a.pausedRemaining||0)/1000)):Math.max(0,Math.ceil((a.deadline-Date.now())/1000)),timer:a.timer,teams:a.teams,feed:a.feed.slice(-30),remainingIds:a.pool.slice(a.idx).map(p=>p.id),lastResult:a.lastResult||null}}
function publish(r){persistRoom(r);io.to(r.code).emit('room:update',clean(r));}
function log(r,m){r.auction.feed.push(m);if(r.auction.feed.length>100)r.auction.feed.shift();persistRoom(r);io.to(r.code).emit('auction:state',publicAuction(r));}
function stopTimer(a){if(a.interval)clearInterval(a.interval);a.interval=null;}
function finishLot(r){let a=r.auction;if(!a||a.status!=='live'||!a.current)return;stopTimer(a);if(a.high){let t=a.teams.find(x=>x.id===a.high.id);if(t){t.purse-=a.highBid;t.squad.push({...a.current,price:a.highBid});a.lastResult={player:a.current,sold:true,team:t.team,amount:a.highBid};log(r,'SOLD: '+a.current.name+' → '+t.team+' for ₹'+a.highBid.toFixed(2)+' Cr');}}else{a.lastResult={player:a.current,sold:false,team:null,amount:0};log(r,a.current.name+' went UNSOLD');}a.idx++;a.current=null;a.high=null;a.highBid=0;a.waitingNext=true;persistRoom(r);a.nextTimeout=setTimeout(()=>{a.nextTimeout=null;if(a.status==='live'){a.waitingNext=false;nextLot(r);}},1700);}
function tick(r){let a=r.auction;if(!a||a.status!=='live')return;if(Date.now()>=a.deadline){finishLot(r);return;}io.to(r.code).emit('auction:tick',{seconds:Math.max(0,Math.ceil((a.deadline-Date.now())/1000))});}
function shuffle(xs){let z=xs.slice();for(let i=z.length-1;i>0;i--){let j=crypto.randomInt(i+1);[z[i],z[j]]=[z[j],z[i]];}return z;}
function nextLot(r){let a=r.auction;if(!a||a.status!=='live')return;a.lastResult=null;if(a.idx>=a.pool.length){a.status='complete';publish(r);io.to(r.code).emit('auction:complete');return;}a.current=a.pool[a.idx];a.high=null;a.highBid=a.current.base;a.deadline=Date.now()+a.timer*1000;log(r,'LOT '+(a.idx+1)+': '+a.current.name+' ('+a.current.role+', '+a.current.country+') · Base ₹'+a.current.base+' Cr');stopTimer(a);a.interval=setInterval(()=>tick(r),200);if(a.aiTeams)setTimeout(()=>aiBid(r),900);publish(r);}
function step(p,b){return p.status==='Uncapped'?.10:(b>=5?.25:.20)}
function canBuy(t,p){return t.squad.length<t.limit&&(p.country==='India'||t.squad.filter(x=>x.country!=='India').length<8);}
function aiBid(r){let a=r.auction;if(!a||a.status!=='live'||!a.current)return;const amount=a.high?a.highBid+step(a.current,a.highBid):a.current.base;let opts=a.teams.filter(t=>t.ai&&a.high?.id!==t.id).filter(t=>canBuy(t,a.current)&&t.purse>=amount);if(!opts.length)return;const role=a.current.role==='Fast bowler'||a.current.role==='Spinner'?'Bowler':a.current.role;const t=opts.map(t=>({t,need:Math.max(0,({Batter:5,'Wicketkeeper':2,'All-rounder':3,Bowler:5}[role]||3)-t.squad.filter(p=>(p.role==='Fast bowler'||p.role==='Spinner'?'Bowler':p.role)===role).length)})).sort((x,y)=>y.need-x.need)[0];if(t&&t.need>0&&Math.random()<Math.min(.55,.12+t.need*.09)&&a.high?.id!==t.t.id){a.high={id:t.t.id,name:t.t.team,team:t.t.team};a.highBid=amount;a.deadline=Date.now()+a.timer*1000;log(r,t.t.team+' bids ₹'+amount.toFixed(2)+' Cr');setTimeout(()=>aiBid(r),900);}}
function leave(s){const c=s.data.roomCode;if(!c)return;const r=rooms.get(c);if(!r)return;const p=r.players.get(s.data.playerId);if(p&&p.socketId===s.id){p.connected=false;p.socketId=null;}s.leave(c);s.data.roomCode=null;if(r.hostId===s.data.playerId)r.hostSocket=null;publish(r);}
io.on('connection',s=>{
s.on('room:create',(d={},ack=()=>{})=>{if(!validTeam(d.team))return ack({ok:false,error:'Please select an IPL team'});let c=makeCode();while(rooms.has(c))c=makeCode();let id=crypto.randomUUID(),r={code:c,name:'Test Cricket Auction Room',hostId:id,hostSocket:s.id,aiTeams:d.aiTeams!==false,poolSize:[100,150,200,250,300,400,500].includes(+d.poolSize)?+d.poolSize:300,timer:[5,10,15,20].includes(+d.timer)?+d.timer:10,status:'lobby',players:new Map(),kickedPlayers:new Map(),auction:null};r.players.set(id,{id,name:String(d.playerName||'Host').slice(0,24),team:d.team,ready:false,connected:true,socketId:s.id});rooms.set(c,r);s.join(c);s.data.roomCode=c;s.data.playerId=id;ack({ok:true,code:c,playerId:id,hostToken:id,room:clean(r)});publish(r);});
s.on('room:join',(d={},ack=()=>{})=>{let r=rooms.get(String(d.code||'').toUpperCase());if(!r)return ack({ok:false,error:'Room not found. It may have expired after a server restart.'});if(r.status==='ended')return ack({ok:false,error:'Room has ended'});let old=d.playerId&&r.players.get(d.playerId);if(!old&&d.playerId&&r.kickedPlayers.has(d.playerId))old=r.kickedPlayers.get(d.playerId);if(!old&&r.status!=='lobby'){const cleanName=v=>String(v||'').trim().toLowerCase().replace(/\\s+/g,' ');const sameName=[...r.players.values()].filter(p=>!p.connected&&cleanName(p.name)===cleanName(d.playerName));const sameTeam=sameName.filter(p=>p.team===d.team);if(sameTeam.length===1)old=sameTeam[0];else if(sameName.length===1)old=sameName[0];}if(!old&&r.status!=='lobby')return ack({ok:false,error:'Auction already started. Rejoin using the same saved player name and team that you used in this room.'});if(!old&&r.players.size>=10)return ack({ok:false,error:'Room is full (maximum 10 players)'});let id=old?old.id:crypto.randomUUID(),team=String(r.status!=='lobby'&&old?old.team:(d.team||old?.team||''));if(!validTeam(team))return ack({ok:false,error:'Please select an available IPL team'});if(teamTaken(r,team,id))return ack({ok:false,error:team+' is already taken. Choose another team.'});if(old&&r.kickedPlayers.has(id))r.kickedPlayers.delete(id);let p=old||{id,name:'',team:'',ready:false,connected:false,socketId:null};p.name=String(d.playerName||p.name||'Player').slice(0,24);p.team=team;p.connected=true;p.socketId=s.id;r.players.set(id,p);if(id===r.hostId)r.hostSocket=s.id;s.join(r.code);s.data.roomCode=r.code;s.data.playerId=id;ack({ok:true,code:r.code,playerId:id,hostToken:id,room:clean(r)});publish(r);if(r.auction)io.to(s.id).emit('auction:state',publicAuction(r));});
s.on('player:ready',(v,ack=()=>{})=>{let r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);if(!p)return ack({ok:false,error:'Not in a room'});p.ready=!!v;publish(r);ack({ok:true});});
s.on('player:team',(team,ack=()=>{})=>{let r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);if(!p||r.status!=='lobby')return ack({ok:false,error:'Team selection unavailable'});if(!validTeam(team)||teamTaken(r,team,p.id))return ack({ok:false,error:'Team unavailable'});p.team=team;p.ready=false;publish(r);ack({ok:true});});
s.on('host:settings',(d={},ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});if(r.status!=='lobby')return ack({ok:false,error:'Settings locked'});if(typeof d.aiTeams==='boolean')r.aiTeams=d.aiTeams;if(d.timer!==undefined){const n=+d.timer;if(![5,10,15,20].includes(n))return ack({ok:false,error:'Invalid timer'});r.timer=n;}publish(r);ack({ok:true});});
s.on('host:kick',(id,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let p=r.players.get(id);if(!p||id===r.hostId)return ack({ok:false,error:'Player unavailable'});let target=p.socketId&&io.sockets.sockets.get(p.socketId);if(target){target.emit('room:kicked');target.leave(r.code);target.data.roomCode=null;}p.connected=false;p.socketId=null;r.players.delete(id);r.kickedPlayers.set(id,p);publish(r);ack({ok:true});});
s.on('host:start',(d={},ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});if(r.status!=='lobby')return ack({ok:false,error:'Not in lobby'});if([...r.players.values()].some(p=>p.connected&&(!p.ready||!validTeam(p.team))))return ack({ok:false,error:'Everyone connected must be ready'});let available=Array.isArray(d.pool)?d.pool:[];if(available.length<1)return ack({ok:false,error:'Player pool missing'});const poolSize=[100,150,200,250,300,400,500].includes(+r.poolSize)?+r.poolSize:300;let pool;if(poolSize>=available.length){pool=shuffle(available);}else{const indian=available.filter(p=>p.country==='India'),overseas=available.filter(p=>p.country!=='India'),indianCount=Math.round(poolSize*3/5),overseasCount=poolSize-indianCount;if(indian.length<indianCount||overseas.length<overseasCount)return ack({ok:false,error:'This player pool cannot meet the 3:2 Indian-to-Overseas ratio. Choose a smaller pool.'});pool=[...shuffle(indian).slice(0,indianCount),...shuffle(overseas).slice(0,overseasCount)];}const purse=[75,100,150,200].includes(+d.purse)?+d.purse:100,squadSize=[15,18,25].includes(+d.squadSize)?+d.squadSize:25;const teams=[...r.players.values()].map((p,i)=>({id:p.id,team:p.team,purse:purse,limit:squadSize,squad:[],ai:false}));if(r.aiTeams){for(const team of TEAMS.filter(t=>!teams.some(x=>x.team===t)))teams.push({id:'AI-'+team,team,purse:purse,limit:squadSize,squad:[],ai:true});}r.auction={status:'live',pool:[...shuffle(pool.filter(p=>p.status==='Capped')),...shuffle(pool.filter(p=>p.status==='Uncapped'))],idx:0,current:null,high:null,highBid:0,timer:[5,10,15,20].includes(+d.timer)?+d.timer:(r.timer||10),deadline:0,teams,feed:[],interval:null};r.timer=r.auction.timer;r.status='auction';publish(r);io.to(r.code).emit('auction:started');nextLot(r);ack({ok:true});});
s.on('auction:bid',(d,ack=()=>{})=>{if(typeof d==='function')ack=d;let r=rooms.get(s.data.roomCode),a=r?.auction,p=r?.players.get(s.data.playerId);if(!a||a.status!=='live'||!a.current)return ack({ok:false,error:'Auction is not live'});let t=a.teams.find(x=>x.id===p?.id);if(!t)return ack({ok:false,error:'Your team is not in this auction'});if(p.passedLot===a.idx)return ack({ok:false,error:'You passed this lot and cannot bid again'});if(a.high?.id===t.id)return ack({ok:false,error:'Another team must outbid you first'});let amount=a.high?a.highBid+step(a.current,a.highBid):a.current.base;if(!canBuy(t,a.current)||t.purse<amount)return ack({ok:false,error:'Purse, squad limit or overseas limit reached'});a.high={id:t.id,name:t.team,team:t.team};a.highBid=amount;a.deadline=Date.now()+a.timer*1000;log(r,t.team+' bids ₹'+amount.toFixed(2)+' Cr for '+a.current.name);if(r.aiTeams)setTimeout(()=>aiBid(r),700);ack({ok:true});});
s.on('auction:pass',(d,ack=()=>{})=>{if(typeof d==='function')ack=d;let r=rooms.get(s.data.roomCode),a=r?.auction;if(!a||a.status!=='live'||!a.current)return ack({ok:false,error:'Auction is not live'});let p=r.players.get(s.data.playerId);if(!p)return ack({ok:false,error:'Not in room'});p.passedLot=a.idx;persistRoom(r);ack({ok:true});});
s.on('host:timer',(v,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let n=+v;if(![5,10,15,20].includes(n))return ack({ok:false,error:'Invalid timer'});let a=r.auction;if(!a)return ack({ok:false,error:'No auction'});a.timer=n;r.timer=n;if(a.status==='paused'&&a.current)a.pausedRemaining=n*1000;else if(a.current)a.deadline=Date.now()+n*1000;log(r,'Host changed timer to '+n+' seconds');ack({ok:true});});
s.on('host:pause',(paused,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});let a=r.auction;if(!a)return ack({ok:false,error:'No auction'});if(paused){a.pausedRemaining=a.current?Math.max(0,a.deadline-Date.now()):null;stopTimer(a);if(a.nextTimeout){clearTimeout(a.nextTimeout);a.nextTimeout=null;a.waitingNext=true;}a.status='paused';}else{a.status='live';if(a.current){a.deadline=Date.now()+(a.pausedRemaining??a.timer*1000);a.pausedRemaining=null;a.interval=setInterval(()=>tick(r),200);if(r.aiTeams)setTimeout(()=>aiBid(r),700);}else if(a.waitingNext){a.waitingNext=false;nextLot(r);}}publish(r);ack({ok:true});});
s.on('host:end',(d,ack=()=>{})=>{let r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});r.status='ended';if(r.auction){r.auction.status='ended';stopTimer(r.auction);if(r.auction.nextTimeout)clearTimeout(r.auction.nextTimeout);}publish(r);io.to(r.code).emit('auction:ended');ack({ok:true});});
s.on('disconnect',()=>leave(s));
});
async function shutdown(){console.log('Saving auction rooms before shutdown…');try{await Promise.all([...persistQueues.values()]);if(dbPool)await dbPool.end();}catch(e){console.error('Shutdown save failed:',e.message);}server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),5000).unref();}
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
async function start(){if(dbPool){await restoreRooms();}else console.warn('DATABASE_URL is not set; room persistence is disabled.');server.listen(process.env.PORT||3000,'0.0.0.0',()=>console.log('Test Auction multiplayer listening'));}
start().catch(e=>{console.error('Database startup failed:',e);process.exit(1);});
