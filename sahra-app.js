/* سهرة — online domino (2 or 4 players) and skrew (4 players).
   Rooms live on a public MQTT broker: every move is one small message on a
   per-room topic, and both phones rebuild the same state from the same log. */
(function () {
  'use strict';

  var E = window.GameEngine;
  var D = E.Domino;
  var BROKERS = [
    { id: 'H', url: 'wss://broker.hivemq.com:8884/mqtt' },
    { id: 'E', url: 'wss://broker.emqx.io:8084/mqtt' },
    { id: 'M', url: 'wss://test.mosquitto.org:8081/mqtt' }
  ];
  var ALPHA = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  var PIPS = { 0: [], 1: [4], 2: [0, 8], 3: [0, 4, 8], 4: [0, 2, 6, 8], 5: [0, 2, 4, 6, 8], 6: [0, 2, 3, 5, 6, 8] };
  var GAMES = {
    d2: { game: 'domino', mode: 2, max: 2, name: 'دومينو · لاعبين', desc: '٢٨ تيلة، ٧ لكل واحد، والباقي مكدس' },
    d4: { game: 'domino', mode: 4, max: 4, name: 'دومينو · ٤ لاعبين', desc: '٢٨ تيلة، ٧ لكل واحد، من غير مكدس' }
  };

  var S = {
    screen: 'home', name: '', codeDraft: '', room: null, role: null,
    config: null, evts: [], seen: {}, maxN: 0, state: null,
    mq: null, conn: 'idle', peerLast: {}, sel: null, gotSnap: false, snapWait: null, outbox: [],
    broker: null, finding: false, trouble: false, troubleTimer: null, claiming: false,
    err: '', lastScreen: null, pingTimer: null, retry: 0, reconnecting: false,
    joinWait: null
  };

  /* ---------------- helpers ---------------- */
  function $(id) { return document.getElementById(id); }
  function esc(s) {
    return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
      return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
    });
  }
  function rnd() { return Math.floor(Math.random() * 2147483647); }
  function code5(prefix) {
    var s = String(prefix || 'H');
    for (var i = 0; i < 4; i++) s += ALPHA[Math.floor(Math.random() * ALPHA.length)];
    return s;
  }
  /* the first character of a room code says which relay the room lives on,
     so both phones always end up on the same one */
  function brokerFor(code) {
    var id = String(code || '').charAt(0).toUpperCase();
    for (var i = 0; i < BROKERS.length; i++) if (BROKERS[i].id === id) return BROKERS[i];
    return null;
  }
  function probeBroker(url, cb) {
    var done = false, ws;
    function finish(ok) {
      if (done) return; done = true;
      try { ws.close(); } catch (e) {}
      cb(ok);
    }
    try { ws = new WebSocket(url, ['mqtt']); } catch (e) { return cb(false); }
    var t = setTimeout(function () { finish(false); }, 5000);
    ws.onopen = function () { clearTimeout(t); finish(true); };
    ws.onerror = function () { clearTimeout(t); finish(false); };
  }
  function pickBroker(cb) {
    var i = 0;
    (function next() {
      if (i >= BROKERS.length) return cb(null);
      var b = BROKERS[i++];
      probeBroker(b.url, function (ok) { if (ok) cb(b); else next(); });
    })();
  }
  var toastTimer = null;
  function toast(msg) {
    var t = $('toast');
    t.textContent = msg;
    t.classList.add('show');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { t.classList.remove('show'); }, 2200);
  }
  function buzz(ms) { try { if (navigator.vibrate && document.visibilityState === 'visible') navigator.vibrate(ms || 20); } catch (e) {} }

  function tileHtml(t, opt) {
    opt = opt || {};
    var cls = 'tile ' + (opt.v ? 'v' : 'h') + ' ' + (opt.cls || '');
    return '<div class="' + cls + '">' +
      '<span class="half">' + pipsHtml(t[0]) + '</span>' +
      '<span class="bar"></span>' +
      '<span class="half">' + pipsHtml(t[1]) + '</span>' +
      '</div>';
  }
  function pipsHtml(v) {
    var on = PIPS[v] || [];
    var h = '<span class="pips">';
    for (var i = 0; i < 9; i++) h += '<i class="' + (on.indexOf(i) >= 0 ? 'on' : '') + '"></i>';
    return h + '</span>';
  }

/* ---------------- transport (MQTT over WebSocket) ---------------- */
  function tGame() { return 'sahra/' + S.room + '/g'; }
  function tSnap() { return 'sahra/' + S.room + '/s'; }
  function tPres() { return 'sahra/' + S.room + '/p/' + S.role; }
  function tPresAll() { return 'sahra/' + S.room + '/p/+'; }

  function setConn(v) {
    S.conn = v;
    var el = $('connDot');
    if (el) {
      el.className = 'conn ' + (v === 'live' ? 'live' : v === 'down' ? 'down' : '');
      var t = el.querySelector('span.t');
      if (t) t.textContent = v === 'live' ? 'متصل' : v === 'down' ? 'بنوصل…' : '…';
    }
  }

  function pub(topic, payload, retain) {
    if (S.mq && S.mq.publish(topic, payload, retain)) return true;
    S.outbox.push([topic, payload, retain]);
    if (S.outbox.length > 60) S.outbox.shift();
    return false;
  }

  function flushOutbox() {
    var q = S.outbox; S.outbox = [];
    for (var i = 0; i < q.length; i++) {
      if (S.mq) S.mq.publish(q[i][0], q[i][1], q[i][2]);
    }
  }

  function openSockets() {
    if (!S.room) return;
    closeSockets();
    S.gotSnap = false;
    var will = null;
    if (S.role) will = { topic: tPres(), payload: JSON.stringify({ role: S.role, off: true, at: 0 }), retain: true };
    S.mq = new MqttMini({
      url: (S.broker || BROKERS[0]).url,
      clientId: 'sahra-' + Math.random().toString(36).slice(2, 10),
      keepalive: 45,
      will: will,
      onConnect: function () {
        setConn('live');
        S.trouble = false;
        clearTimeout(S.troubleTimer);
        S.mq.subscribe(tPresAll());
        S.mq.subscribe(tSnap());
        S.mq.subscribe(tGame());
        flushOutbox();
        ping();
        if (S.role) S.mq.publish(tGame(), JSON.stringify({ t: 'sync', by: S.role }), false);
        clearTimeout(S.snapWait);
        if (!S.gotSnap) {
          S.snapWait = setTimeout(function () {
            if (!S.gotSnap && !S.evts.length && !S.config) noRoom();
          }, 5000);
        }
      },
      onMessage: function (topic, payload) { onWire(topic, payload); },
      onClose: function () { setConn('down'); }
    });
    S.mq.open();
    clearTimeout(S.troubleTimer);
    S.troubleTimer = setTimeout(function () {
      if (!S.mq || !S.mq.connected) { S.trouble = true; render(); }
    }, 9000);
  }

  function closeSockets() {
    if (S.mq) { try { S.mq.close(); } catch (e) {} S.mq = null; }
  }

  function noRoom() {
    if (S.role === 'A') return;
    S.err = 'مفيش غرفة بالكود ده. اتأكد من الكود أو خلّي صاحب الغرفة يبعتهولك تاني.';
    S.room = null; S.screen = 'home'; closeSockets(); render();
  }

  function onWire(topic, payload) {
    var o;
    try { o = JSON.parse(payload); } catch (e) { return; }
    if (!o) return;
    if (o.t === 'snap') { mergeSnap(o); return; }
    if (o.t === 'sync') {
      if (S.role && S.evts.length && o.by !== S.role) { publishSnap(false); }
      return;
    }
    if (topic.indexOf('/p/') >= 0) { onPres(o); return; }
    onGame(o);
  }

  function mergeSnap(o) {
    if (!o || !Array.isArray(o.events)) return;
    S.gotSnap = true;
    clearTimeout(S.snapWait);
    var added = 0;
    for (var i = 0; i < o.events.length; i++) {
      var e = o.events[i];
      if (!e || !e.cid || S.seen[e.cid]) continue;
      S.seen[e.cid] = 1;
      S.evts.push(e);
      if (typeof e.n === 'number' && e.n + 1 > S.maxN) S.maxN = e.n + 1;
      if (e.t === 'config' && !S.config) S.config = cfgOf(e);
      added++;
    }
    if (!S.role && S.config) claimSeat();
    else if (added) rebuild();
  }

  function publishSnap(retain) {
    if (!S.evts.length) return;
    pub(tSnap(), JSON.stringify({ t: 'snap', events: S.evts }), retain !== false);
  }

  function ping() {
    if (!S.room || !S.role) return;
    pub(tPres(), JSON.stringify({ role: S.role, name: S.name || '', at: Date.now() }), true);
  }

  function onPres(o) {
    if (!o || !o.role || o.role === S.role) return;
    var was = !!S.peerLast[o.role];
    if (o.off) delete S.peerLast[o.role];
    else S.peerLast[o.role] = o.at || Date.now();
    if (was !== !!S.peerLast[o.role]) render();
  }

  /* ---------------- game log ---------------- */
  function onGame(o) {
    if (!o || !o.cid || S.seen[o.cid]) return;
    S.seen[o.cid] = 1;
    S.evts.push(o);
    if (typeof o.n === 'number' && o.n + 1 > S.maxN) S.maxN = o.n + 1;
    if (o.t === 'config' && !S.config && o.by === S.role) S.config = cfgOf(o);
    if (o.t === 'config' && !S.config) S.config = cfgOf(o);
    if (!S.role && S.config) { claimSeat(); return; }
    rebuild();
  }

  function cfgOf(o) { return { game: o.game, mode: o.mode, max: o.max, key: o.key }; }

  function send(ev) {
    ev.cid = S.role + Date.now().toString(36) + Math.random().toString(36).slice(2, 7);
    ev.n = S.maxN++;
    if (!ev.by) ev.by = S.role;
    onGame(ev);
    pub(tGame(), JSON.stringify(ev), false);
    publishSnap(true);
  }

  function rebuild() {
    S.state = E.reduce(S.evts);
    if (!S.config) {
      for (var i = 0; i < S.evts.length; i++) {
        if (S.evts[i].t === 'config') { S.config = cfgOf(S.evts[i]); break; }
      }
    }
    render();
  }

  /* ---------------- session ---------------- */
  function saveSession() {
    try { sessionStorage.setItem('sahra', JSON.stringify({ room: S.room, role: S.role, name: S.name })); } catch (e) {}
  }
  function loadSession() {
    try { return JSON.parse(sessionStorage.getItem('sahra') || 'null'); } catch (e) { return null; }
  }

  function presentRoles() {
    var now = Date.now(), out = [S.role];
    Object.keys(S.peerLast).forEach(function (r) {
      if (now - S.peerLast[r] < 70000 && out.indexOf(r) < 0) out.push(r);
    });
    return out;
  }

  function createRoom(key) {
    var cfg = GAMES[key];
    if (!cfg) return;
    S.name = ($('nameInput') || {}).value || S.name || 'لاعب';
    S.err = '';
    S.finding = true;
    S.screen = 'lobby';
    render();
    pickBroker(function (b) {
      S.finding = false;
      if (!b) {
        S.err = 'مش قادر أوصل بأي سيرفر دلوقتي — اتأكد من النت وجرب تاني.';
        S.screen = 'home';
        render();
        return;
      }
      S.broker = b;
      S.room = code5(b.id);
      S.role = 'A';
      S.config = { game: cfg.game, mode: cfg.mode, max: cfg.max, key: key };
      S.evts = []; S.seen = {}; S.maxN = 0; S.state = null; S.peerLast = {};
      S.trouble = false;
      saveSession();
      openSockets();
      send({ t: 'config', game: cfg.game, mode: cfg.mode, max: cfg.max, key: key });
      send({ t: 'name', by: 'A', name: S.name });
      setTimeout(ping, 600);
      render();
    });
  }

  function joinRoom(code) {
    code = String(code || '').trim().toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (code.length < 4) { S.err = 'اكتب كود الغرفة صح'; render(); return; }
    var br = brokerFor(code);
    if (!br) { S.err = 'الكود ده مش صح — خد الكود من صاحب الغرفة تاني.'; render(); return; }
    S.broker = br;
    S.trouble = false;
    S.name = ($('nameInput') || {}).value || S.name || 'لاعب';
    S.room = code;
    S.role = null;
    S.config = null;
    S.evts = []; S.seen = {}; S.maxN = 0; S.state = null; S.peerLast = {};
    S.err = '';
    S.screen = 'lobby';
    render();
    openSockets();
    clearTimeout(S.joinWait);
    S.joinWait = setTimeout(function () {
      if (S.config) return;
      if (S.mq && !S.mq.connected) {
        S.trouble = true;
        S.err = 'مش قادر أوصل بالسيرفر — اتأكد من النت وجرب تاني.';
        render();
        return;
      }
      S.err = 'مفيش غرفة بالكود ده. اتأكد من الكود أو خلّي صاحب الغرفة يبعتهولك تاني.';
      S.room = null; S.screen = 'home'; closeSockets(); render();
    }, 6000);
  }

  function claimSeat() {
    if (S.role || !S.config || S.claiming) return;
    S.claiming = true;
    setTimeout(doClaimSeat, 1300);
  }

  function doClaimSeat() {
    S.claiming = false;
    if (S.role || !S.config) return;
    var now = Date.now(), used = {};
    Object.keys(S.peerLast).forEach(function (r) { if (now - S.peerLast[r] < 70000) used[r] = 1; });
    var order = ['A', 'B', 'C', 'D'].slice(0, S.config.max).filter(function (r) { return r !== 'A'; });
    var pick = null;
    for (var i = 0; i < order.length; i++) if (!used[order[i]]) { pick = order[i]; break; }
    if (!pick) { S.err = 'الغرفة كاملة'; render(); return; }
    S.role = pick;
    saveSession();
    clearTimeout(S.snapWait);
    openSockets();
    setTimeout(function () { send({ t: 'name', by: pick, name: S.name }); ping(); }, 700);
    render();
  }

  function leave() {
    closeSockets();
    try { sessionStorage.removeItem('sahra'); } catch (e) {}
    S.room = null; S.role = null; S.config = null; S.evts = []; S.seen = {}; S.maxN = 0;
    S.state = null; S.sel = null; S.peerLast = {}; S.screen = 'home'; S.err = '';
    render();
  }

  /* ---------------- actions ---------------- */
  function myState() { return S.state; }
  function myHand() { return (S.state && S.state.hands && S.state.hands[S.role]) || []; }
  function isMyTurn() { return S.state && S.state.phase === 'playing' && S.state.turn === S.role; }

  function tapTile(key) {
    if (!isMyTurn()) return;
    var hand = myHand(), t = null;
    for (var i = 0; i < hand.length; i++) if (D.tileKey(hand[i]) === key) { t = hand[i]; break; }
    if (!t) return;
    var ends = D.endsOf(S.state.chain);
    var vs = D.playableEnds(t, ends);
    if (!vs.length) { toast('التيلة دي مش بتنفع على الأطراف'); return; }
    if (!S.state.chain.length && S.state.openerTile && D.tileKey(t) !== D.tileKey(S.state.openerTile)) {
      toast('لازم تبدأ بتيلة ' + S.state.openerTile[0] + '-' + S.state.openerTile[1]);
      return;
    }
    S.sel = { tile: t, ends: vs };
    render();
  }

  function playSelected(end) {
    if (!S.sel) return;
    var t = S.sel.tile;
    S.sel = null;
    send({ t: 'play', tile: t, end: end });
  }

  function drawTile() { if (!isMyTurn()) return; send({ t: 'draw' }); }
  function nextRound() { if (!S.state || S.state.phase !== 'roundOver') return; send({ t: 'next', seed: rnd() }); }

  function startGame() {
    if (S.role !== 'A' || !S.config) return;
    var present = presentRoles();
    var players = ['A', 'B', 'C', 'D'].filter(function (p) { return present.indexOf(p) >= 0; }).slice(0, S.config.max);
    if (players.length < S.config.max) { toast('لسه مستنيين لاعبين'); return; }
    send({ t: 'start', game: S.config.game, mode: S.config.mode, players: players, seed: rnd(), by: 'A' });
  }

  /* ---------------- render ---------------- */
  function render() {
    var app = $('app');
    if (S.finding) { app.innerHTML = findingHtml(); S.lastScreen = 'finding'; return; }
    var scr = S.room ? (S.state && S.state.phase && S.state.phase !== 'waiting' && S.state.round > 0 ? 'game' : 'lobby') : S.screen;
    if (scr === 'game' && (!S.state || S.state.phase === 'waiting')) scr = 'lobby';

    if (scr === 'home') app.innerHTML = homeHtml();
    else if (scr === 'pick') app.innerHTML = pickHtml();
    else if (scr === 'lobby') app.innerHTML = lobbyHtml();
    else app.innerHTML = gameHtml();

    if (scr !== 'home') { /* nothing to restore */ }
    else {
      if ($('nameInput') && S.name) $('nameInput').value = S.name;
    }
    S.lastScreen = scr;
  }

  function findingHtml() {
    return '<div class="wrap center"><div class="brand">' +
      '<div class="mark"><svg viewBox="0 0 64 64"><rect x="16" y="6" width="32" height="52" rx="8" fill="#f8f1e1"/><circle cx="26" cy="20" r="4" fill="#1e2c29"/><circle cx="38" cy="20" r="4" fill="#1e2c29"/><circle cx="26" cy="44" r="4" fill="#1e2c29"/><circle cx="38" cy="44" r="4" fill="#1e2c29"/></svg></div>' +
      '<h1>بندور على سيرفر</h1><p>ثانية واحدة…</p></div></div>';
  }

  function homeHtml() {
    return '<div class="wrap center">' +
      '<div class="brand">' +
        '<div class="mark"><svg viewBox="0 0 64 64"><rect x="16" y="6" width="32" height="52" rx="8" fill="#f8f1e1"/><circle cx="26" cy="20" r="4" fill="#1e2c29"/><circle cx="38" cy="20" r="4" fill="#1e2c29"/><circle cx="26" cy="44" r="4" fill="#1e2c29"/><circle cx="38" cy="44" r="4" fill="#1e2c29"/><rect x="20" y="31" width="24" height="2" rx="1" fill="#c9b489"/></svg></div>' +
        '<h1>سهرة</h1><p>دومينو وسكرو · كل واحد على موبايله</p>' +
      '</div>' +
      '<label class="field"><span>اسمك</span>' +
        '<input class="input" id="nameInput" maxlength="18" placeholder="اكتب اسمك" value="' + esc(S.name) + '" autocomplete="off"></label>' +
      '<button class="btn primary" data-act="pick">اعمل غرفة</button>' +
      '<div class="or">أو ادخل بكود</div>' +
      '<div class="join">' +
        '<input class="input code" id="codeInput" maxlength="5" placeholder="كود" autocapitalize="characters" autocomplete="off" spellcheck="false">' +
        '<button class="btn" data-act="join">دخول</button>' +
      '</div>' +
      '<p class="err">' + esc(S.err) + '</p>' +
      '<p class="hint">لاعب واحد بيعمل غرفة ويبعت الكود للباقي.</p>' +
    '</div>';
  }

  function pickHtml() {
    function card(k, ic, off) {
      var g = GAMES[k];
      if (!g) return '';
      return '<button class="gcard' + (off ? ' off' : '') + '" data-act="create" data-key="' + k + '"' + (off ? ' disabled' : '') + '>' +
        '<span class="ic">' + ic + '</span>' +
        '<span class="tx"><b>' + g.name + '</b><small>' + g.desc + '</small></span>' +
        '<span class="go">›</span></button>';
    }
    return '<div class="wrap">' +
      '<div class="pick-title">اختار اللعبة</div>' +
      '<p class="pick-sub">اللي بيعمل الغرفة هو اللي بيختار</p>' +
      '<div class="gcards">' + card('d2', '🁫') + card('d4', '🁫') + '</div>' +
      '<button class="btn ghost" style="margin-top:18px" data-act="home">رجوع</button>' +
    '</div>';
  }

  function lobbyHtml() {
    var cfg = S.config;
    var max = cfg ? cfg.max : 2;
    var gname = cfg ? (cfg.key && GAMES[cfg.key] ? GAMES[cfg.key].name : 'لعبة') : '';
    var present = presentRoles();
    var names = (S.state && S.state.names) || {};
    var slots = '';
    for (var i = 0; i < max; i++) {
      var r = 'ABCD'[i];
      var on = present.indexOf(r) >= 0;
      var nm = names[r] || (r === S.role ? (S.name || 'أنت') : '');
      if (on && !nm) nm = r === S.role ? 'أنت' : 'لاعب';
      slots += '<li class="slot' + (on ? ' on' : '') + '">' +
        '<span class="dot"></span>' +
        '<span class="nm">' + (on ? esc(nm) : 'مستنيين…') + '</span>' +
        (r === S.role ? '<span class="tag">أنت</span>' : (on ? '<span class="tag">موجود</span>' : '')) +
        '</li>';
    }
    var full = present.length >= max;
    var canStart = S.role === 'A' && full;
    var btn = S.role === 'A'
      ? '<button class="btn primary" data-act="start"' + (canStart ? '' : ' disabled') + '>' + (canStart ? 'يلا نلعب' : 'مستنيين ' + (max - present.length) + ' لاعب') + '</button>'
      : '<button class="btn" disabled>مستنيين صاحب الغرفة يبدأ</button>';
    return '<div class="wrap">' +
      '<div style="text-align:center">' + (gname ? '<span class="game-tag">' + esc(gname) + '</span>' : '') + '</div>' +
      '<div class="lobby-code">' +
        '<div class="lab">كود الغرفة</div>' +
        '<div class="big">' + esc(S.room || '') + '</div>' +
        '<div class="row">' +
          '<button class="btn small" data-act="copy">انسخ الكود</button>' +
          '<button class="btn small" data-act="share">ابعت الدعوة</button>' +
        '</div>' +
      '</div>' +
      '<ul class="slots">' + slots + '</ul>' +
      btn +
      (S.trouble ? '<p class="err">مش قادر أوصل بالسيرفر. اتأكد من النت.</p><div style="text-align:center"><button class="btn small" data-act="retry">جرب تاني</button></div>' : '') +
      '<p class="err">' + esc(S.err) + '</p>' +
      '<p class="hint">لازم تكونوا ' + max + ' على نفس الكود. سيبوا الشاشة مفتوحة.</p>' +
      '<button class="btn ghost small" style="margin-top:10px" data-act="leave">خروج</button>' +
    '</div>';
  }

  function gameHtml() {
    var st = S.state;
    var me = S.role;
    var hand = myHand();
    var ends = D.endsOf(st.chain);
    var myTurn = isMyTurn();
    var names = st.names || {};
    function nm(p) { return names[p] || (p === me ? 'أنت' : 'لاعب ' + p); }

    /* opponents strip */
    var opps = st.players.filter(function (p) { return p !== me; });
    var oppHtml = opps.map(function (p) {
      var n = (st.hands[p] || []).length;
      var tiles = '';
      for (var i = 0; i < n; i++) tiles += '<i></i>';
      return '<div class="opp' + (st.turn === p ? ' turn' : '') + '">' +
        '<div class="nm">' + esc(nm(p)) + '</div>' +
        '<div class="mt"><span class="tiles">' + tiles + '</span><span class="sc">' + (st.scores[p] || 0) + '</span></div>' +
      '</div>';
    }).join('');

    /* board */
    var freshIdx = -1;
    if (st.last && st.last.type === 'play' && st.chain.length) freshIdx = st.last.end === 'L' ? 0 : st.chain.length - 1;
    var board = st.chain.length
      ? st.chain.map(function (t, i) {
          return tileHtml(t, { v: t[0] === t[1], cls: 'bd' + (i === freshIdx ? ' fresh' : '') });
        }).join('')
      : '<div class="empty">الطاولة فاضية — أول تيلة بتفتح اللعب</div>';

    var endsBar = st.chain.length
      ? '<div class="ends-bar"><span>الأطراف المتاحة: <b>' + ends.L + '</b> و <b>' + ends.R + '</b></span>' +
        (st.boneyard.length ? '<span>· المكدس: <b>' + st.boneyard.length + '</b></span>' : '<span>· مفيش مكدس</span>') + '</div>'
      : '';

    /* status */
    var status = '', cls = '';
    if (st.phase === 'roundOver') status = 'خلصت الجولة';
    else if (myTurn) {
      cls = ' mine';
      if (st.openerTile && !st.chain.length) status = 'افتح بتيلة ' + st.openerTile[0] + '-' + st.openerTile[1];
      else if (D.hasMove(hand, ends)) status = S.sel ? 'اختار تحطها فين' : 'دورك — دوس على تيلة';
      else status = st.boneyard.length ? 'مفيش تيلة تنفع — اسحب من المكدس' : 'مفيش تيلة تنفع';
    } else {
      status = 'دور ' + nm(st.turn);
    }

    /* actions */
    var actions = '';
    if (myTurn && S.sel) {
      if (S.sel.ends.length > 1) {
        actions = '<button class="btn primary small" data-act="play" data-end="L">← الشمال</button>' +
          '<button class="btn primary small" data-act="play" data-end="R">اليمين →</button>' +
          '<button class="btn small" data-act="cancel">إلغاء</button>';
      } else {
        actions = '<button class="btn primary small" data-act="play" data-end="' + S.sel.ends[0] + '">العب دي</button>' +
          '<button class="btn small" data-act="cancel">إلغاء</button>';
      }
    } else if (myTurn && !D.hasMove(hand, ends) && st.boneyard.length) {
      actions = '<button class="btn primary small" data-act="draw">اسحب تيلة</button>';
    }

    /* hand */
    var sorted = hand.slice().sort(function (a, b) { return (a[0] + a[1]) - (b[0] + b[1]) || a[1] - b[1]; });
    var handHtml = sorted.map(function (t) {
      var k = D.tileKey(t);
      var playable = myTurn && D.playableEnds(t, ends).length > 0;
      var isSel = S.sel && D.tileKey(S.sel.tile) === k;
      return '<button class="tile hd h' + (playable ? ' playable' : '') + (isSel ? ' sel' : '') + (myTurn && !playable ? ' dead' : '') +
        '" data-act="tap" data-key="' + k + '">' +
        '<span class="half">' + pipsHtml(t[0]) + '</span><span class="bar"></span><span class="half">' + pipsHtml(t[1]) + '</span></button>';
    }).join('');

    var over = '';
    if (st.phase === 'roundOver' && st.result) {
      var r = st.result;
      var title = r.winner === null ? 'اتقفلت — مفيش نقاط' : (r.winner === me ? 'كسبت الجولة!' : nm(r.winner) + ' كسب الجولة');
      var rows = st.players.map(function (p) {
        var pipCount = D.pips(st.hands[p] || []);
        return '<div class="r' + (r.winner === p ? ' win' : '') + '">' + esc(nm(p)) +
          '<span style="color:var(--muted);font-size:12px">(' + pipCount + ' في إيده)</span>' +
          '<b>' + (st.scores[p] || 0) + '</b></div>';
      }).join('');
      over = '<div class="overlay"><div class="sheet">' +
        '<h2>' + esc(title) + '</h2>' +
        '<p class="sub">' + (r.reason === 'blocked' ? 'الاتنين/الكل مقفول — أقل عين بيكسب' : 'اللي خلّص تيله بيكسب مجموع عين الباقي') +
          (r.points ? ' · +' + r.points + ' نقطة' : '') + '</p>' +
        '<div class="rows">' + rows + '</div>' +
        '<button class="btn primary" data-act="next">الجولة الجاية</button>' +
        '</div></div>';
    }

    return '<div class="game">' +
      '<div class="topbar">' +
        '<span class="room">' + esc(S.room || '') + '</span>' +
        '<span class="conn' + (S.conn === 'live' ? ' live' : S.conn === 'down' ? ' down' : '') + '" id="connDot"><span class="d"></span><span class="t">' + (S.conn === 'live' ? 'متصل' : S.conn === 'down' ? 'بنوصل…' : '…') + '</span></span>' +
        '<span class="spacer"></span>' +
        '<button class="iconbtn" data-act="leave">✕</button>' +
      '</div>' +
      '<div class="opps">' + oppHtml + '</div>' +
      '<div id="board">' + board + '</div>' +
      endsBar +
      '<div class="foot">' +
        '<div class="me-row"><span class="nm">' + esc(nm(me)) + ' <span class="you">(أنت)</span></span>' +
          '<span class="sc">نقطك: ' + (st.scores[me] || 0) + '</span></div>' +
        '<div class="status' + cls + '">' + esc(status) + '</div>' +
        (actions ? '<div class="actions">' + actions + '</div>' : '') +
        '<div class="hand-row">' + handHtml + '</div>' +
      '</div>' +
      over +
    '</div>';
  }

  /* ---------------- events ---------------- */
  document.addEventListener('click', function (e) {
    var el = e.target.closest('[data-act]');
    if (!el) return;
    var act = el.getAttribute('data-act');
    if (act === 'pick') {
      S.name = ($('nameInput') || {}).value || '';
      S.screen = 'pick'; render();
    } else if (act === 'home') { S.screen = 'home'; render(); }
    else if (act === 'create') { createRoom(el.getAttribute('data-key')); }
    else if (act === 'join') { joinRoom(($('codeInput') || {}).value); }
    else if (act === 'copy') {
      var txt = (S.room || '') + '';
      if (navigator.clipboard) navigator.clipboard.writeText(txt).then(function () { toast('اتنسخ الكود'); }, function () { toast('الكود: ' + txt); });
      else toast('الكود: ' + txt);
    } else if (act === 'share') {
      var link = location.origin + location.pathname + '?room=' + (S.room || '');
      var msg = 'يلا نلعب ' + ((S.config && GAMES[S.config.key]) ? GAMES[S.config.key].name : '') + ' 🁫\n' + link + '\nالكود: ' + S.room;
      window.open('https://wa.me/?text=' + encodeURIComponent(msg), '_blank');
    }
    else if (act === 'retry') { S.err = ''; S.trouble = false; openSockets(); render(); }
    else if (act === 'start') { startGame(); }
    else if (act === 'leave') { leave(); }
    else if (act === 'tap') { tapTile(el.getAttribute('data-key')); }
    else if (act === 'play') { playSelected(el.getAttribute('data-end')); }
    else if (act === 'cancel') { S.sel = null; render(); }
    else if (act === 'draw') { drawTile(); }
    else if (act === 'next') { nextRound(); }
  });

  document.addEventListener('visibilitychange', function () {
    if (document.visibilityState === 'visible' && S.room && S.conn !== 'live') openSockets();
    if (document.visibilityState === 'visible') ping();
  });
  window.addEventListener('online', function () { if (S.room) openSockets(); });
  window.addEventListener('pagehide', function () {
    if (S.mq && S.role) S.mq.publish(tPres(), JSON.stringify({ role: S.role, off: true, at: 0 }), true);
  });

  setInterval(function () {
    if (!S.room) return;
    ping();
    var now = Date.now(), changed = false;
    Object.keys(S.peerLast).forEach(function (r) { if (now - S.peerLast[r] > 75000) { delete S.peerLast[r]; changed = true; } });
    if (changed) render();
  }, 20000);

  /* ---------------- boot ---------------- */
  (function boot() {
    var sess = loadSession();
    var params = new URLSearchParams(location.search);
    var roomParam = params.get('room');
    if (sess && sess.room && sess.role) {
      S.broker = brokerFor(sess.room);
      if (!S.broker) { try { sessionStorage.removeItem('sahra'); } catch (e) {} render(); return; }
      S.room = sess.room; S.role = sess.role; S.name = sess.name || '';
      openSockets();
      setTimeout(ping, 500);
      render();
      return;
    }
    if (roomParam) {
      S.codeDraft = roomParam.toUpperCase();
      S.screen = 'home';
      render();
      setTimeout(function () {
        var ci = $('codeInput'); if (ci) ci.value = S.codeDraft;
        joinRoom(S.codeDraft);
      }, 60);
      return;
    }
    render();
  })();
})();
