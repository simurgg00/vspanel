const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const lib = require('tiktok-live-connector');
const path = require('path');

// tiktok-live-connector 2.x: sınıf adı TikTokLiveConnection
const TikTokLiveConnection = lib.TikTokLiveConnection || lib.WebcastPushConnection;
const EV = {
  CHAT: (lib.WebcastEvent && lib.WebcastEvent.CHAT) || 'chat',
  LIKE: (lib.WebcastEvent && lib.WebcastEvent.LIKE) || 'like',
  GIFT: (lib.WebcastEvent && lib.WebcastEvent.GIFT) || 'gift',
  STREAM_END: (lib.WebcastEvent && lib.WebcastEvent.STREAM_END) || 'streamEnd',
  DISCONNECTED: (lib.ControlEvent && lib.ControlEvent.DISCONNECTED) || 'disconnected',
  ERROR: (lib.ControlEvent && lib.ControlEvent.ERROR) || 'error'
};

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*' }
});

app.use(express.static(path.join(__dirname, 'public')));

// Puan kuralları
const RULES = {
  POINTS_PER_COIN: 50,      // 1 jeton = 50 P (Nazar 5 = 250 P, Kalp 10 = 500 P)
  COMMENT_POINTS: 2,        // Her yorum = 2 P
  LIKES_PER_POINT: 10       // 10 beğeni = 1 P
};

// Durum (Bellekte tutulur)
let tiktokConnection = null;
let currentUsername = null;
const players = new Map(); // uniqueId -> { uniqueId, nickname, points, likesRemainder, inQueue, avatar }

// Eski (1.x) ve yeni (2.x) veri biçimlerini ikisini de destekler
function userOf(data) {
  const u = data.user || {};
  const pic = u.profilePicture && u.profilePicture.url && u.profilePicture.url[0];
  return {
    uniqueId: u.uniqueId || data.uniqueId,
    nickname: u.nickname || data.nickname,
    profilePictureUrl: pic || data.profilePictureUrl || ''
  };
}

function getSortedQueue() {
  return Array.from(players.values())
    .filter(p => p.inQueue || p.points > 0)
    .sort((a, b) => b.points - a.points)
    .slice(0, 10);
}

function getOrCreatePlayer(data) {
  const info = userOf(data);
  const id = info.uniqueId;
  if (!id) return null;
  if (!players.has(id)) {
    players.set(id, {
      uniqueId: id,
      nickname: info.nickname || id,
      points: 0,
      likesRemainder: 0,
      inQueue: false,
      avatar: info.profilePictureUrl || ''
    });
  }
  return players.get(id);
}

function broadcastState() {
  io.emit('state_update', {
    connected: Boolean(tiktokConnection && currentUsername),
    username: currentUsername,
    queue: getSortedQueue()
  });
}

function connectToTikTok(username) {
  const cleanUser = String(username || '').replace(/^@/, '').trim();
  if (!cleanUser) return;

  if (tiktokConnection) {
    try { tiktokConnection.disconnect(); } catch (_) {}
    tiktokConnection = null;
  }

  currentUsername = cleanUser;
  io.emit('status', { state: 'connecting', message: `@${cleanUser} yayınına bağlanılıyor...` });

  const options = {
    processInitialData: false,
    enableExtendedGiftInfo: true
  };
  // Euler Stream anahtarı: Render > Environment bölümünde SIGN_API_KEY olarak ekle
  if (process.env.SIGN_API_KEY) options.signApiKey = process.env.SIGN_API_KEY;

  const conn = new TikTokLiveConnection(cleanUser, options);
  tiktokConnection = conn;

  conn.connect()
    .then(state => {
      console.log(`TikTok bağlandı: @${cleanUser} (roomId: ${state && state.roomId})`);
      io.emit('status', { state: 'connected', message: `@${cleanUser} yayınına bağlandı!` });
      broadcastState();
    })
    .catch(err => {
      console.error('Bağlantı hatası:', err && err.message);
      let msg = `Bağlantı hatası: ${err && err.message}`;
      if (/sign/i.test(msg) && !process.env.SIGN_API_KEY) {
        msg += ' (İpucu: Render ortam değişkenlerine SIGN_API_KEY ekle)';
      }
      io.emit('status', { state: 'error', message: msg });
      if (tiktokConnection === conn) tiktokConnection = null;
      broadcastState();
    });

  // Yakalanmayan 'error' olayı sunucuyu çökertmesin
  conn.on(EV.ERROR, err => {
    console.error('TikTok hata olayı:', err && (err.message || err));
  });

  // 1) YORUM -> 2 P + "vs" yazarsa sıraya al
  conn.on(EV.CHAT, data => {
    const p = getOrCreatePlayer(data);
    if (!p) return;
    p.points += RULES.COMMENT_POINTS;

    const text = (data.comment || '').toLowerCase();
    if (/\bvs\b/.test(text)) {
      p.inQueue = true;
    }

    io.emit('event_log', { type: 'chat', user: p.nickname, text: data.comment, points: RULES.COMMENT_POINTS });
    broadcastState();
  });

  // 2) BEĞENİ -> 10 beğeni = 1 P
  conn.on(EV.LIKE, data => {
    const p = getOrCreatePlayer(data);
    if (!p) return;
    const totalLikes = p.likesRemainder + (data.likeCount || 1);
    const earnedPoints = Math.floor(totalLikes / RULES.LIKES_PER_POINT);
    p.likesRemainder = totalLikes % RULES.LIKES_PER_POINT;

    if (earnedPoints > 0) {
      p.points += earnedPoints;
      broadcastState();
    }
  });

  // 3) HEDİYE -> 1 jeton = 50 P (Nazar=250 P, Kalp=500 P)
  conn.on(EV.GIFT, data => {
    const details = data.giftDetails || {};
    const giftType = details.giftType !== undefined ? details.giftType : data.giftType;

    // Streak (ardışık) hediyelerde sadece bitiş anında puan yaz ki çift saymasın
    if (giftType === 1 && !data.repeatEnd) return;

    const p = getOrCreatePlayer(data);
    if (!p) return;
    const repeat = data.repeatCount || 1;
    const coinValue = Number(details.diamondCount !== undefined ? details.diamondCount : (data.diamondCount || 0));
    const rawName = details.giftName || data.giftName || '';
    const giftName = rawName.toLowerCase();

    let totalCoins = coinValue * repeat;

    // İsim bazlı garanti eşleştirme (Blue Bead / Nazar = 5 jeton, Kalp = 10 jeton)
    if (totalCoins === 0) {
      if (giftName.includes('bead') || giftName.includes('nazar') || giftName.includes('evil')) {
        totalCoins = 5 * repeat;
      } else if (giftName.includes('heart') || giftName.includes('kalp')) {
        totalCoins = 10 * repeat;
      } else {
        totalCoins = 1 * repeat;
      }
    }

    const addedPoints = totalCoins * RULES.POINTS_PER_COIN;
    p.points += addedPoints;
    p.inQueue = true; // Hediye atan otomatik VS sırasına girer

    io.emit('event_log', {
      type: 'gift',
      user: p.nickname,
      giftName: rawName || `${coinValue} Jeton`,
      coins: totalCoins,
      points: addedPoints
    });
    broadcastState();
  });

  conn.on(EV.STREAM_END, () => {
    io.emit('status', { state: 'disconnected', message: 'Yayın sona erdi.' });
    broadcastState();
  });

  conn.on(EV.DISCONNECTED, () => {
    io.emit('status', { state: 'disconnected', message: 'TikTok bağlantısı koptu.' });
  });
}

// Panel (index.html) <-> Sunucu iletişimi
io.on('connection', socket => {
  broadcastState();

  socket.on('connect_tiktok', username => {
    connectToTikTok(username);
  });

  socket.on('disconnect_tiktok', () => {
    if (tiktokConnection) {
      try { tiktokConnection.disconnect(); } catch (_) {}
      tiktokConnection = null;
    }
    currentUsername = null;
    io.emit('status', { state: 'disconnected', message: 'Bağlantı kesildi.' });
    broadcastState();
  });

  // Sıradaki ilk kişiyi çıkar (maç bittiğinde)
  socket.on('pop_first', () => {
    const queue = getSortedQueue();
    if (queue.length > 0) {
      players.delete(queue[0].uniqueId);
      broadcastState();
    }
  });

  // Tüm listeyi sıfırla
  socket.on('reset_queue', () => {
    players.clear();
    broadcastState();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GAME ON LIVE sunucusu çalışıyor: http://localhost:${PORT}`);
});
