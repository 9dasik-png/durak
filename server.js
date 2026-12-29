const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Durak Multiplayer Server (2-5 players) is running');
});

const wss = new WebSocketServer({ server });
// code -> { maxPlayers, players: [{ id, name, ws }], hostId, lastState: null }
const rooms = new Map();

function send(ws, data) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, excludeWs = null) {
  room.players.forEach(p => {
    if (p.ws && p.ws !== excludeWs && p.ws.readyState === 1) {
      p.ws.send(JSON.stringify(data));
    }
  });
}

function getLobbyPayload(room) {
  return {
    type: 'lobbyUpdate',
    code: room.code,
    maxPlayers: room.maxPlayers,
    hostId: room.hostId,
    players: room.players.map(p => ({ id: p.id, name: p.name }))
  };
}

wss.on('connection', (ws) => {
  let currentRoomCode = null;
  let myId = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    if (msg.type === 'ping') {
      send(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'create') {
      const code = (msg.code || '').toUpperCase();
      const maxPlayers = Math.min(5, Math.max(2, Number(msg.maxPlayers) || 2));
      currentRoomCode = code;
      myId = 0;
      const room = {
        code,
        maxPlayers,
        hostId: 0,
        players: [{ id: 0, name: msg.name || 'Хост', ws }],
        lastState: null
      };
      rooms.set(code, room);
      send(ws, { type: 'roomCreated', code, playerId: 0, maxPlayers });
      broadcast(room, getLobbyPayload(room));
      return;
    }

    if (msg.type === 'join') {
      const code = (msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: 'Комната не найдена' });
        return;
      }

      // Проверяем переподключение по имени, если слот был потерян
      const existing = room.players.find(p => p.name === msg.name && (!p.ws || p.ws.readyState !== 1));
      if (existing) {
        existing.ws = ws;
        currentRoomCode = code;
        myId = existing.id;
        send(ws, { type: 'joined', code, playerId: myId, maxPlayers: room.maxPlayers, isHost: myId === room.hostId });
        if (room.lastState) {
          send(ws, { type: 'data', payload: { type: 'state', state: room.lastState } });
        }
        broadcast(room, getLobbyPayload(room));
        return;
      }

      if (room.players.length >= room.maxPlayers) {
        send(ws, { type: 'error', message: 'Комната уже заполнена' });
        return;
      }

      const newId = room.players.length;
      currentRoomCode = code;
      myId = newId;
      room.players.push({ id: newId, name: msg.name || `Игрок ${newId + 1}`, ws });

      send(ws, { type: 'joined', code, playerId: newId, maxPlayers: room.maxPlayers, isHost: false });
      broadcast(room, getLobbyPayload(room));

      // Если все места заняты, уведомляем хоста, что можно стартовать автоматически
      if (room.players.length === room.maxPlayers) {
        const host = room.players.find(p => p.id === room.hostId);
        if (host) send(host.ws, { type: 'roomFull' });
      }
      return;
    }

    if (msg.type === 'relay' && currentRoomCode) {
      const room = rooms.get(currentRoomCode);
      if (!room) return;
      if (msg.payload && (msg.payload.type === 'state' || msg.payload.type === 'start')) {
        room.lastState = msg.payload.state;
      }
      if (msg.to === 'host') {
        const host = room.players.find(p => p.id === room.hostId);
        if (host) send(host.ws, { type: 'data', payload: msg.payload });
      } else {
        broadcast(room, { type: 'data', payload: msg.payload }, ws);
      }
    }
  });

  ws.on('close', () => {
    if (!currentRoomCode) return;
    const room = rooms.get(currentRoomCode);
    if (!room) return;
    const p = room.players.find(x => x.id === myId);
    if (p) p.ws = null;
    broadcast(room, { type: 'peerDisconnected', playerId: myId });
    const anyoneOnline = room.players.some(x => x.ws && x.ws.readyState === 1);
    if (!anyoneOnline) rooms.delete(currentRoomCode);
  });
});

server.listen(PORT, () => {});
