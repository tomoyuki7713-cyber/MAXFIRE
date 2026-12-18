// Node.js + Socket.IO の最小DJルームサーバー
const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.use(express.static(path.join(__dirname, 'public')));

const rooms = new Map();

function getRoom(name) {
  if (!rooms.has(name)) {
    rooms.set(name, { name, users: new Map(), queue: [], now: null, timer: null, seq: 0 });
  }
  return rooms.get(name);
}

function publicState(room) {
  const n = room.now;
  let up = 0, down = 0;
  if (n) for (const v of n.votes.values()) v > 0 ? up++ : down++;
  return {
    listeners: room.users.size,
    queue: room.queue.map(id => ({ id, name: room.users.get(id).name })),
    now: n && { djId: n.djId, djName: n.djName, video: n.video, up, down },
  };
}

function broadcast(room) {
  io.to(room.name).emit('state', publicState(room));
}

// 次のDJの曲を流す。再生した曲はその人のプレイリストの末尾に回る
function playNext(room) {
  clearTimeout(room.timer);
  room.now = null;
  while (room.queue.length) {
    const id = room.queue[0];
    const u = room.users.get(id);
    if (!u || !u.playlist.length) {
      room.queue.shift();
      if (u) io.to(id).emit('notice', 'プレイリストが空なので、DJ待ちから外れました');
      continue;
    }
    const video = u.playlist.shift();
    u.playlist.push(video);
    io.to(id).emit('playlist', u.playlist);
    const seq = ++room.seq;
    room.now = { djId: id, djName: u.name, video, startedAt: Date.now(), votes: new Map(), seq };
    room.timer = setTimeout(() => advance(room, seq), 15 * 60 * 1000); // 保険
    io.to(room.name).emit('play', { video, djId: id, elapsed: 0, seq });
    break;
  }
  if (!room.now) io.to(room.name).emit('stop');
  broadcast(room);
}

function advance(room, seq) {
  if (!room.now || room.now.seq !== seq) return;
  if (room.queue[0] === room.now.djId) room.queue.push(room.queue.shift());
  playNext(room);
}

function leaveQueue(room, id) {
  const wasCurrent = room.now && room.now.djId === id;
  room.queue = room.queue.filter(q => q !== id);
  if (wasCurrent) playNext(room);
  else broadcast(room);
}

io.on('connection', socket => {
  let room = null;
  let lastChat = 0;
  const me = () => room && room.users.get(socket.id);

  socket.on('join', ({ room: rn, name }) => {
    if (room) return;
    rn = String(rn || 'main').replace(/[^\w-]/g, '').slice(0, 30) || 'main';
    name = String(name || '名無し').trim().slice(0, 20) || '名無し';
    room = getRoom(rn);
    room.users.set(socket.id, { name, playlist: [] });
    socket.join(rn);
    socket.emit('joined', { id: socket.id, room: rn });
    if (room.now) {
      socket.emit('play', {
        video: room.now.video,
        djId: room.now.djId,
        elapsed: (Date.now() - room.now.startedAt) / 1000,
        seq: room.now.seq,
      });
    }
    io.to(rn).emit('notice', `${name} さんが入室しました`);
    broadcast(room);
  });

  socket.on('playlist:set', list => {
    if (!me() || !Array.isArray(list)) return;
    me().playlist = list.slice(0, 100)
      .filter(v => v && /^[\w-]{11}$/.test(v.id))
      .map(v => ({ id: v.id, title: String(v.title || v.id).slice(0, 100) }));
  });

  socket.on('queue:join', () => {
    if (!me() || room.queue.includes(socket.id)) return;
    room.queue.push(socket.id);
    if (!room.now) playNext(room);
    else broadcast(room);
  });

  socket.on('queue:leave', () => { if (me()) leaveQueue(room, socket.id); });

  socket.on('skip', () => {
    if (room && room.now && room.now.djId === socket.id) advance(room, room.now.seq);
  });

  // DJ本人の再生が終わった／再生できなかった
  const finished = ({ seq }) => {
    if (room && room.now && room.now.djId === socket.id && room.now.seq === seq) advance(room, seq);
  };
  socket.on('ended', finished);
  socket.on('song:error', finished);

  // 曲の長さが分かったら、終了通知が来なくても進めるためのタイマーを張り直す
  socket.on('duration', ({ seq, sec }) => {
    if (!room || !room.now || room.now.djId !== socket.id || room.now.seq !== seq) return;
    sec = Number(sec);
    if (!(sec > 0) || sec > 7200) return;
    clearTimeout(room.timer);
    room.timer = setTimeout(() => advance(room, seq), sec * 1000 + 8000);
  });

  socket.on('vote', v => {
    if (!room || !room.now || room.now.djId === socket.id) return;
    room.now.votes.set(socket.id, v > 0 ? 1 : -1);
    broadcast(room);
  });

  socket.on('chat', text => {
    if (!me()) return;
    const now = Date.now();
    if (now - lastChat < 500) return;
    lastChat = now;
    text = String(text || '').trim().slice(0, 300);
    if (text) io.to(room.name).emit('chat', { name: me().name, text });
  });

  socket.on('disconnect', () => {
    if (!room) return;
    const u = me();
    leaveQueue(room, socket.id);
    room.users.delete(socket.id);
    if (u) io.to(room.name).emit('notice', `${u.name} さんが退室しました`);
    if (room.users.size === 0) { clearTimeout(room.timer); rooms.delete(room.name); }
    else broadcast(room);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`http://localhost:${PORT}`));
