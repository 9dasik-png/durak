const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;

// Обычный HTTP-ответ, чтобы хостинг знал, что сервер жив
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Durak WebSocket server is running');
});

const wss = new WebSocketServer({ server });
const rooms = new Map(); // code -> { host: ws, guest: ws, lastState: null }

function send(ws, data) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

wss.on('connection', (ws) => {
  let currentRoom = null;
  let role = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // Keep-alive пинг, чтобы соединение и сервер не засыпали
    if (msg.type === 'ping') {
      send(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'create') {
      const code = (msg.code || '').toUpperCase();
      currentRoom = code;
      role = 'host';
      rooms.set(code, { host: ws, guest: null, lastState: null });
      send(ws, { type: 'roomCreated', code });
      return;
    }

    if (msg.type === 'join') {
      const code = (msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: 'Комната не найдена' });
        return;
      }
      currentRoom = code;
      role = 'guest';
      room.guest = ws;

      // Сообщаем обоим о подключении
      send(room.host, { type: 'connected', isHost: true });
      send(room.guest, { type: 'connected', isHost: false });

      // Если игра уже шла (переподключение), сразу возвращаем состояние
      if (room.lastState) {
        send(room.guest, { type: 'data', payload: { type: 'state', state: room.lastState } });
      }
      return;
    }

    // Пересылка игровых данных между хостом и гостем
    if (msg.type === 'relay' && currentRoom) {
      const room = rooms.get(currentRoom);
      if (!room) return;
      if (msg.payload && (msg.payload.type === 'state' || msg.payload.type === 'start')) {
        room.lastState = msg.payload.state;
      }
      const target = role === 'host' ? room.guest : room.host;
      send(target, { type: 'data', payload: msg.payload });
    }
  });

  ws.on('close', () => {
    if (!currentRoom) return;
    const room = rooms.get(currentRoom);
    if (!room) return;
    const target = role === 'host' ? room.guest : room.host;
    send(target, { type: 'peerDisconnected' });
    // Удаляем комнату, только если оба вышли
    if (role === 'host') room.host = null;
    if (role === 'guest') room.guest = null;
    if (!room.host && !room.guest) rooms.delete(currentRoom);
  });
});

server.listen(PORT, () => {});
