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

// Yönetici şifresi: Render > Environment bölümünde ADMIN_TOKEN olarak ekle.
// Boş bırakılırsa herkes paneli yönetebilir (eski davranış).
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || '';
if (!ADMIN_TOKEN) {
  console.warn('UYARI: ADMIN_TOKEN tanımlı değil, panel kontrolü herkese açık.');
}

// Puan kuralları
const RULES = {
  POINTS_PER_COIN: 50,      // 1 jeton = 50 P (Nazar 5 = 250 P, Kalp 10 = 500 P)
  COMMENT_POINTS: 2,        // Her yorum = 2 P
  LIKES_PER_POINT: 10       // 10 beğeni = 1 P
};

// Durum (Bellekte tutulur)
let tiktokConnection = null;
let currentUsername = null;
let manualStop = false;
let reconnectTimer = null;
let reconnectAttempts = 0;
const players = new Map(); // uniqueId -> { uniqueId, nickname, points, likesRemainder, inQueue, avatar }
const scores = { y: 0, t: 0 };

// Eski (1.x) ve yeni (2.x) veri biçimlerini ikisini de destekler
function userOf(data) {
  const u = data.user || {};
  const pic = (u.profilePicture && u.profilePicture.url && u.profilePicture.url[0]) ||
              (u.avatarThumb && u.avatarThumb.urlList && u.avatarThumb.urlList[0]);
  const nickname = u.nickname || data.nickname || '';
  // Kullanıcı kimliği farklı sürümlerde farklı alanda gelebilir: sırayla dene
  const rawId = u.uniqueId || u.displayId || data.uniqueId || data.displayId ||
                u.userId || data.userId || u.idStr || u.id || u.secUid || data.secUid;
  let uniqueId = rawId !== undefined && rawId !== null && rawId !== '' ? String(rawId) : '';
  if (!uniqueId && nickname) uniqueId = 'nick:' + nickname; // son çare: takma ad
  return {
    uniqueId,
    nickname,
    profilePictureUrl: pic || data.profilePictureUrl || ''
  };
}

// Sadece "vs" yazan ya da hediye atanlar sıraya girer
function getSortedQueue() {
  return Array.from(players.values())
    .filter(p => p.inQueue)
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

function buildState() {
  return {
    connected: Boolean(tiktokConnection && currentUsername),
    username: currentUsername,
    queue: getSortedQueue(),
    scores: { y: scores.y, t: scores.t }
  };
}

// Yoğun yayında her olayda tam liste göndermemek için en fazla ~5 kez/sn yayın yapılır
let broadcastTimer = null;
function broadcastState(immediate) {
  if (immediate) {
    if (broadcastTimer) { clearTimeout(broadcastTimer); broadcastTimer = null; }
    io.emit('state_update', buildState());
    return;
  }
  if (broadcastTimer) return;
  broadcastTimer = setTimeout(() => {
    broadcastTimer = null;
    io.emit('state_update', buildState());
  }, 200);
}

// ---- Olay işleyicileri (TikTok ve test yorumu aynı yolu kullanır) ----

function handleChat(data) {
  const p = getOrCreatePlayer(data);
  if (!p) {
    // Teşhis için: kullanıcı nesnesinin alanlarını ve yorumu yaz (common kısmı atlanır)
    const u = data && data.user;
    console.log('[chat] kullanıcı kimliği okunamadı. Üst alanlar:', Object.keys(data || {}).join(','),
      '| user:', u ? JSON.stringify(u).slice(0, 600) : 'YOK', '| comment:', data && data.comment);
    return;
  }
  p.points += RULES.COMMENT_POINTS;

  // tiktok-live-connector 1.x ve 2.x sürümlerindeki tüm olası yorum alanlarını dene
  const comment = String(
    data.comment ||
    data.text ||
    data.content ||
    data.message ||
    (data.common && data.common.describe) ||
    ''
  ).trim();

  // Teşhis için: yorum yine boş gelirse hangi alanların geldiğini logla
  if (!comment) {
    console.log('[chat-DEBUG] Yorum boş! Gelen alanlar:', Object.keys(data || {}).join(','));
  }

  const text = comment.toLowerCase();
  if (/\bvs\b/.test(text)) {
    p.inQueue = true;
  }

  console.log(`[chat] ${p.nickname} (@${p.uniqueId}): ${comment}${p.inQueue ? '  [sırada]' : ''}`);
  io.emit('event_log', { type: 'chat', user: p.nickname, text: comment, points: RULES.COMMENT_POINTS, inQueue: p.inQueue });
  broadcastState();
}

function handleLike(data) {
  const p = getOrCreatePlayer(data);
  if (!p) return;
  const totalLikes = p.likesRemainder + (data.likeCount || 1);
  const earnedPoints = Math.floor(totalLikes / RULES.LIKES_PER_POINT);
  p.likesRemainder = totalLikes % RULES.LIKES_PER_POINT;

  if (earnedPoints > 0) {
    p.points += earnedPoints;
    broadcastState();
  }
}

function handleGift(data) {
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

  console.log(`[gift] ${p.nickname}: ${rawName || coinValue + ' jeton'} x${repeat} = ${addedPoints} P`);
  io.emit('event_log', {
    type: 'gift',
    user: p.nickname,
    giftName: rawName || `${coinValue} Jeton`,
    coins: totalCoins,
    points: addedPoints
  });
  broadcastState();
}

// ---- TikTok bağlantısı ----

function clearReconnect() {
  if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
}

function scheduleReconnect() {
  if (manualStop || !currentUsername) return;
  clearReconnect();
  reconnectAttempts += 1;
  const delay = Math.min(30000, 5000 * reconnectAttempts);
  io.emit('status', { state: 'connecting', message: `Bağlantı koptu, ${Math.round(delay / 1000)} sn sonra yeniden denenecek...` });
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    if (!manualStop && currentUsername) connectToTikTok(currentUsername, true);
  }, delay);
}

function connectToTikTok(username, isRetry) {
  const cleanUser = String(username || '').replace(/^@/, '').trim();
  if (!cleanUser) return;

  clearReconnect();
  manualStop = false;
  if (!isRetry) reconnectAttempts = 0;

  if (tiktokConnection) {
    const old = tiktokConnection;
    tiktokConnection = null; // eski bağlantının olayları yeni bağlantıyı etkilemesin
    try { old.disconnect(); } catch (_) {}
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
  const isCurrent = () => tiktokConnection === conn;

  // Olay dinleyicileri bağlanmadan ÖNCE kaydedilir ki ilk olaylar kaçmasın
  conn.on(EV.ERROR, err => {
    console.error('TikTok hata olayı:', err && (err.message || err));
  });
  conn.on(EV.CHAT, data => { if (isCurrent()) handleChat(data); });
  conn.on(EV.LIKE, data => { if (isCurrent()) handleLike(data); });
  conn.on(EV.GIFT, data => { if (isCurrent()) handleGift(data); });

  conn.on(EV.STREAM_END, () => {
    if (!isCurrent()) return;
    io.emit('status', { state: 'disconnected', message: 'Yayın sona erdi.' });
    broadcastState(true);
  });

  conn.on(EV.DISCONNECTED, () => {
    if (!isCurrent()) return;
    console.log('TikTok bağlantısı koptu.');
    tiktokConnection = null;
    broadcastState(true);
    scheduleReconnect();
  });

  conn.connect()
    .then(state => {
      if (!isCurrent()) return;
      reconnectAttempts = 0;
      console.log(`TikTok bağlandı: @${cleanUser} (roomId: ${state && state.roomId})`);
      io.emit('status', { state: 'connected', message: `@${cleanUser} yayınına bağlandı!` });
      broadcastState(true);
    })
    .catch(err => {
      if (!isCurrent()) return;
      console.error('Bağlantı hatası:', err && err.message);
      let msg = `Bağlantı hatası: ${err && err.message}`;
      if (/sign/i.test(msg) && !process.env.SIGN_API_KEY) {
        msg += ' (İpucu: Render ortam değişkenlerine SIGN_API_KEY ekle)';
      }
      io.emit('status', { state: 'error', message: msg });
      tiktokConnection = null;
      broadcastState(true);
      // Yayın kapalıysa (henüz canlıya çıkılmadıysa) arada bir tekrar dene
      scheduleReconnect();
    });
}

function stopTikTok() {
  manualStop = true;
  clearReconnect();
  if (tiktokConnection) {
    const old = tiktokConnection;
    tiktokConnection = null;
    try { old.disconnect(); } catch (_) {}
  }
  currentUsername = null;
}

// ---- Panel (index.html) <-> Sunucu iletişimi ----

// Yönetici şifresi doğrulaması: izleyen ekran şifresiz de görebilir, ama yönetemez
io.use((socket, next) => {
  const token = socket.handshake.auth && socket.handshake.auth.token;
  socket.isAdmin = !ADMIN_TOKEN || token === ADMIN_TOKEN;
  next();
});

io.on('connection', socket => {
  socket.emit('state_update', buildState());
  socket.emit('auth', { admin: socket.isAdmin, tokenRequired: Boolean(ADMIN_TOKEN) });

  // Yönetici gerektiren olayları sarmalar
  const admin = (handler) => (...args) => {
    if (!socket.isAdmin) {
      socket.emit('status', { state: 'error', message: 'Yetkisiz: Ayarlar > Yönetici şifresi alanına şifreyi gir.' });
      return;
    }
    handler(...args);
  };

  socket.on('connect_tiktok', admin(username => {
    connectToTikTok(username);
  }));

  socket.on('disconnect_tiktok', admin(() => {
    stopTikTok();
    io.emit('status', { state: 'disconnected', message: 'Bağlantı kesildi.' });
    broadcastState(true);
  }));

  // Sıradaki ilk kişiyi çıkar (maç bittiğinde)
  socket.on('pop_first', admin(() => {
    const queue = getSortedQueue();
    if (queue.length > 0) {
      players.delete(queue[0].uniqueId);
      broadcastState(true);
    }
  }));

  // Tüm listeyi sıfırla
  socket.on('reset_queue', admin(() => {
    players.clear();
    broadcastState(true);
  }));

  // Skorlar sunucuda tutulur: sayfa yenilense de, başka ekranda açık olsa da aynı kalır
  socket.on('score_add', admin(side => {
    if (side === 'y' || side === 't') {
      scores[side] += 1;
      broadcastState(true);
    }
  }));

  socket.on('score_reset', admin(() => {
    scores.y = 0;
    scores.t = 0;
    broadcastState(true);
  }));

  // Test yorumu: TikTok'a hiç bağlanmadan paneli uçtan uca dener
  socket.on('test_chat', admin(text => {
    handleChat({
      user: { uniqueId: 'test_kullanici', nickname: 'Test' },
      comment: String(text || 'vs').slice(0, 100)
    });
  }));
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`GAME ON LIVE sunucusu çalışıyor: http://localhost:${PORT}`);
});
