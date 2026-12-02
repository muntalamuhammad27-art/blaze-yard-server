const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200, {"content-type":"text/plain"});
  res.end("BLAZE YARD 1v1 server is running");
});
const wss = new WebSocket.Server({ server, maxPayload: 2048 });
const rooms = new Map();
const LIMIT = 25;
const SPAWNS = [{x:-25,z:0},{x:25,z:0},{x:0,z:-25},{x:0,z:25}];

function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function broadcast(room, data, except) {
  for (const p of room.players.values()) if (p.ws !== except) send(p.ws, data);
}
function code6() { return crypto.randomBytes(4).toString("hex").slice(0,6).toUpperCase(); }
function safeState(s) {
  if (!s || ![s.x,s.y,s.z,s.yaw,s.pitch].every(Number.isFinite)) return null;
  return {x:Math.max(-33,Math.min(33,s.x)), y:Math.max(0,Math.min(8,s.y)),
          z:Math.max(-33,Math.min(33,s.z)), yaw:s.yaw, pitch:s.pitch};
}
wss.on("connection", ws => {
  ws.roomCode = null; ws.playerId = crypto.randomUUID(); ws.lastHit = 0;
  ws.on("message", raw => {
    let m; try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.type !== "string") return;

    if (m.type === "create") {
      let code; do { code = code6(); } while (rooms.has(code));
      const room = {code, players:new Map(), scores:new Map(), finished:false};
      rooms.set(code, room);
      room.players.set(ws.playerId, {ws, id:ws.playerId, state:{x:-25,y:1.7,z:0,yaw:0,pitch:0}});
      room.scores.set(ws.playerId,0);
      ws.roomCode=code;
      send(ws,{type:"created",code,playerId:ws.playerId,spawnIndex:0});
      return;
    }

    if (m.type === "join") {
      const code = String(m.code || "").toUpperCase();
      const room = rooms.get(code);
      if (!room) return send(ws,{type:"error",message:"Room not found. Check the code."});
      if (room.players.size >= 2) return send(ws,{type:"error",message:"This room already has two players."});
      if (room.finished) { room.finished=false; room.scores.clear(); }
      room.players.set(ws.playerId,{ws,id:ws.playerId,state:{x:25,y:1.7,z:0,yaw:Math.PI,pitch:0}});
      room.scores.set(ws.playerId,0);
      ws.roomCode=code;
      send(ws,{type:"joined",code,playerId:ws.playerId,spawnIndex:1});
      broadcast(room,{type:"peer-joined"},ws);
      for (const p of room.players.values()) if (p.id !== ws.playerId && p.state)
        send(ws,{type:"state",playerId:p.id,state:{...p.state,playerId:p.id}});
      return;
    }

    const room = rooms.get(ws.roomCode);
    if (!room || !room.players.has(ws.playerId)) return;

    if (m.type === "state") {
      const state=safeState(m.state); if (!state) return;
      const player=room.players.get(ws.playerId); player.state=state;
      broadcast(room,{type:"state",playerId:ws.playerId,state:{...state,playerId:ws.playerId}},ws);
      return;
    }

    if (m.type === "hit") {
      const now=Date.now();
      if (room.finished || now-ws.lastHit<300) return;
      ws.lastHit=now;
      const targetId=String(m.targetId||"");
      if (targetId===ws.playerId || !room.players.has(targetId)) return;
      const killerScore=(room.scores.get(ws.playerId)||0)+1;
      room.scores.set(ws.playerId,killerScore);
      const victim=room.players.get(targetId);
      const spawn=SPAWNS[Math.floor(Math.random()*SPAWNS.length)];
      const winnerId=killerScore>=LIMIT?ws.playerId:null;
      if (winnerId) room.finished=true;
      const event={type:"eliminated",killerId:ws.playerId,victimId:targetId,
        killerKills:killerScore,spawn,winnerId};
      broadcast(room,event);
      return;
    }
  });

  ws.on("close", () => {
    const room=rooms.get(ws.roomCode); if(!room) return;
    room.players.delete(ws.playerId); room.scores.delete(ws.playerId);
    broadcast(room,{type:"peer-left"});
    if(room.players.size===0) rooms.delete(room.code);
    else room.finished=false;
  });
});
server.listen(PORT, () => console.log("BLAZE YARD server listening on",PORT));
