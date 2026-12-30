const express=require('express');
const http=require('http');
const {Server}=require('socket.io');
const crypto=require('crypto');
const app=express(),server=http.createServer(app),io=new Server(server,{cors:{origin:true,credentials:true}});
const rooms=new Map();
const TEAMS=['Chennai Super Kings','Mumbai Indians','Royal Challengers Bengaluru','Kolkata Knight Riders','Sunrisers Hyderabad','Rajasthan Royals','Delhi Capitals','Punjab Kings','Gujarat Titans','Lucknow Super Giants'];
const validTeam=t=>TEAMS.includes(String(t||''));
const teamTaken=(r,team,exceptId)=>[...r.players.values()].some(p=>p.id!==exceptId&&p.team===team);
app.use(express.static(__dirname));
app.get('/health',(_q,s)=>s.json({ok:true,service:'test-auction-multiplayer',rooms:rooms.size}));
const makeCode=()=>crypto.randomBytes(3).toString('hex').toUpperCase();
const clean=r=>({code:r.code,name:r.name,hostId:r.hostId,hostConnected:!!r.hostSocket,maxPlayers:10,teams:TEAMS,aiTeams:r.aiTeams,status:r.status,players:[...r.players.values()].map(p=>({id:p.id,name:p.name,team:p.team,ready:p.ready,connected:p.connected,host:p.id===r.hostId}))});
function publish(r){io.to(r.code).emit('room:update',clean(r));}
function leave(s){
 const c=s.data.roomCode;if(!c)return;const r=rooms.get(c);if(!r)return;
 const p=r.players.get(s.data.playerId);if(p&&p.socketId===s.id){p.connected=false;p.socketId=null;}
 s.leave(c);s.data.roomCode=null;
 if(r.hostId===s.data.playerId){r.hostSocket=null;r.hostDisconnectedAt=Date.now();}
 publish(r);
}
io.on('connection',s=>{
 s.on('room:create',(d={},ack=()=>{})=>{
  if(!validTeam(d.team))return ack({ok:false,error:'Please select an IPL team'});
  let c=makeCode();while(rooms.has(c))c=makeCode();
  const id=crypto.randomUUID();
  const r={code:c,name:'Test Cricket Auction Room',hostId:id,hostSocket:s.id,aiTeams:d.aiTeams!==false,status:'lobby',players:new Map(),kickedPlayers:new Map()};
  r.players.set(id,{id,name:String(d.playerName||'Host').slice(0,24),team:d.team,ready:false,connected:true,socketId:s.id});
  rooms.set(c,r);s.join(c);s.data.roomCode=c;s.data.playerId=id;
  ack({ok:true,code:c,playerId:id,hostToken:id,room:clean(r)});publish(r);
 });
 s.on('room:join',(d={},ack=()=>{})=>{
  const r=rooms.get(String(d.code||'').toUpperCase());
  if(!r)return ack({ok:false,error:'Room not found'});
  if(r.status==='ended')return ack({ok:false,error:'Room has ended'});
  let old=d.playerId&&r.players.get(d.playerId);
  if(!old&&d.playerId&&r.kickedPlayers.has(d.playerId))old=r.kickedPlayers.get(d.playerId);
  if(!old&&r.players.size>=10)return ack({ok:false,error:'Room is full (maximum 10 players)'});
  const id=old?old.id:crypto.randomUUID(),team=String(d.team||old?.team||'');
  if(!validTeam(team))return ack({ok:false,error:'Please select an available IPL team'});
  if(teamTaken(r,team,id))return ack({ok:false,error:team+' is already taken. Choose another team.'});
  if(old&&r.kickedPlayers.has(id))r.kickedPlayers.delete(id);
  const p=old||{id,name:'',team:'',ready:false,connected:false,socketId:null};
  p.name=String(d.playerName||p.name||'Player').slice(0,24);p.team=team;p.connected=true;p.socketId=s.id;
  r.players.set(id,p);if(id===r.hostId)r.hostSocket=s.id;
  s.join(r.code);s.data.roomCode=r.code;s.data.playerId=id;
  ack({ok:true,code:r.code,playerId:id,hostToken:id,room:clean(r)});publish(r);
 });
 s.on('player:ready',(v,ack=()=>{})=>{
  const r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);
  if(!p)return ack({ok:false,error:'Not in a room'});
  p.ready=!!v;publish(r);ack({ok:true});
 });
 s.on('player:team',(team,ack=()=>{})=>{
  const r=rooms.get(s.data.roomCode),p=r?.players.get(s.data.playerId);
  if(!p||r.status!=='lobby')return ack({ok:false,error:'Team selection unavailable'});
  if(!validTeam(team))return ack({ok:false,error:'Select a valid IPL team'});
  if(teamTaken(r,team,p.id))return ack({ok:false,error:team+' is already taken. Choose another team.'});
  p.team=team;p.ready=false;publish(r);ack({ok:true});
 });
 s.on('host:settings',(d={},ack=()=>{})=>{
  const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});
  if(r.status!=='lobby')return ack({ok:false,error:'Settings are locked after start'});
  if(typeof d.aiTeams==='boolean')r.aiTeams=d.aiTeams;publish(r);ack({ok:true});
 });
 s.on('host:kick',(id,ack=()=>{})=>{
  const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});
  if(id===r.hostId)return ack({ok:false,error:'Cannot kick host'});
  const p=r.players.get(id);if(!p)return ack({ok:false,error:'Player not found'});
  const target=p.socketId&&io.sockets.sockets.get(p.socketId);
  if(target){target.emit('room:kicked',{code:r.code});target.leave(r.code);target.data.roomCode=null;}
  p.connected=false;p.socketId=null;r.players.delete(id);r.kickedPlayers.set(id,p);publish(r);ack({ok:true});
 });
 s.on('host:start',(data,ack)=>{if(typeof data==='function'){ack=data;data={}}if(typeof ack!=='function')ack=()=>{};
  const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});
  if(r.status!=='lobby')return ack({ok:false,error:'Room is not in lobby'});
  if([...r.players.values()].some(p=>p.connected&&(!p.ready||!validTeam(p.team))))return ack({ok:false,error:'Everyone connected must select a unique team and be ready'});
  r.status='auction';publish(r);io.to(r.code).emit('auction:begin',{code:r.code,aiTeams:r.aiTeams});ack({ok:true});
 });
 s.on('host:pause',(paused,ack)=>{if(typeof paused==='function'){ack=paused;paused=false}if(typeof ack!=='function')ack=()=>{};
  const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});
  io.to(r.code).emit('auction:pause',!!paused);ack({ok:true});
 });
 s.on('host:end',(data,ack)=>{if(typeof data==='function'){ack=data;data={}}if(typeof ack!=='function')ack=()=>{};
  const r=rooms.get(s.data.roomCode);if(!r||r.hostId!==s.data.playerId)return ack({ok:false,error:'Host only'});
  r.status='ended';publish(r);io.to(r.code).emit('auction:ended');ack({ok:true});
 });
 s.on('disconnect',()=>leave(s));
});
const port=process.env.PORT||3000;
server.listen(port,'0.0.0.0',()=>console.log('Test Auction multiplayer listening on '+port));
