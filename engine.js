/* Rules engines for the two games. Pure functions, no DOM.
   A whole match is a deterministic reduction over an ordered event list,
   so every phone rebuilds exactly the same state from the same log. */
(function (global, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else global.GameEngine = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  /* ---------------- shared helpers ---------------- */

  function mulberry32(seed) {
    var a = seed >>> 0;
    return function () {
      a = (a + 0x6D2B79F5) >>> 0;
      var t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  function shuffle(arr, rnd) {
    for (var i = arr.length - 1; i > 0; i--) {
      var j = Math.floor(rnd() * (i + 1));
      var tmp = arr[i]; arr[i] = arr[j]; arr[j] = tmp;
    }
    return arr;
  }

  function cmp(a, b) {
    var an = typeof a.n === 'number' ? a.n : 0;
    var bn = typeof b.n === 'number' ? b.n : 0;
    if (an !== bn) return an - bn;
    var ac = String(a.cid || ''), bc = String(b.cid || '');
    return ac < bc ? -1 : ac > bc ? 1 : 0;
  }

  /* ---------------- domino ---------------- */

  var Domino = (function () {
    var ALL_TILES = (function () {
      var t = [];
      for (var a = 0; a <= 6; a++) for (var b = a; b <= 6; b++) t.push([a, b]);
      return t;
    })();

    function pips(hand) {
      return hand.reduce(function (s, t) { return s + t[0] + t[1]; }, 0);
    }
    function tileKey(t) { return Math.min(t[0], t[1]) + ':' + Math.max(t[0], t[1]); }

    function deal(seed, playerCount) {
      var rnd = mulberry32(seed);
      var deck = shuffle(ALL_TILES.map(function (t) { return [t[0], t[1]]; }), rnd);
      var hands = {};
      for (var i = 0; i < playerCount; i++) hands['ABCD'[i]] = deck.slice(i * 7, i * 7 + 7);
      return { hands: hands, boneyard: deck.slice(playerCount * 7) };
    }

    /* chain entries are [leftValue, rightValue] */
    function endsOf(chain) {
      if (!chain.length) return null;
      return { L: chain[0][0], R: chain[chain.length - 1][1] };
    }

    function playableEnds(tile, ends) {
      if (!ends) return ['L'];
      var res = [];
      if (tile[0] === ends.L || tile[1] === ends.L) res.push('L');
      if (tile[0] === ends.R || tile[1] === ends.R) res.push('R');
      return res;
    }

    function hasMove(hand, ends) {
      if (!ends) return hand.length > 0;
      for (var i = 0; i < hand.length; i++) {
        var t = hand[i];
        if (t[0] === ends.L || t[1] === ends.L || t[0] === ends.R || t[1] === ends.R) return true;
      }
      return false;
    }

    /* the opening tile of a round: the highest double, else the heaviest tile */
    function findOpener(hands, players) {
      var best = null;
      for (var i = 0; i < players.length; i++) {
        var p = players[i];
        for (var j = 0; j < hands[p].length; j++) {
          var t = hands[p][j];
          var score = (t[0] === t[1]) ? 1000 + t[0] : (t[0] + t[1]) * 10 + t[1];
          if (!best || score > best.score) best = { player: p, tile: t, score: score };
        }
      }
      return best;
    }

    function initialState(cfg) {
      var s = {
        game: 'domino',
        mode: cfg.mode,
        players: cfg.players.slice(),
        names: cfg.names || {},
        round: 0,
        seed: null,
        hands: {},
        boneyard: [],
        chain: [],
        turn: null,
        starter: null,
        openerTile: null,
        scores: {},
        phase: 'playing',
        result: null,
        prevWinner: null,
        last: null,
        skipped: []
      };
      s.players.forEach(function (p) { s.scores[p] = 0; s.hands[p] = []; });
      return s;
    }

    function startRound(s, seed) {
      var d = deal(seed, s.players.length);
      s.seed = seed;
      s.hands = d.hands;
      s.boneyard = d.boneyard;
      s.chain = [];
      s.result = null;
      s.phase = 'playing';
      s.skipped = [];
      var op = findOpener(s.hands, s.players);
      s.starter = op.player;
      s.turn = op.player;
      s.openerTile = (s.round <= 1) ? op.tile.slice() : null;
    }

    function nextPlayer(s, p) {
      var i = s.players.indexOf(p);
      return s.players[(i + 1) % s.players.length];
    }

    function finishRound(s, winner, reason) {
      var points = 0;
      s.players.forEach(function (p) { if (p !== winner) points += pips(s.hands[p]); });
      s.scores[winner] += points;
      s.result = { winner: winner, reason: reason, points: points };
      s.prevWinner = winner;
      s.phase = 'roundOver';
      s.turn = null;
    }

    function finishBlocked(s) {
      var low = null, tie = false;
      s.players.forEach(function (p) {
        var v = pips(s.hands[p]);
        if (low === null || v < low) { low = v; tie = false; s.blockWinner = p; }
        else if (v === low) tie = true;
      });
      if (tie) {
        s.result = { winner: null, reason: 'blocked', points: 0 };
        s.prevWinner = null;
        s.phase = 'roundOver';
        s.turn = null;
      } else {
        finishRound(s, s.blockWinner, 'blocked');
      }
      s.blockWinner = null;
    }

    /* after every change: nobody can move and nothing left to draw -> round over;
       with no boneyard a player who cannot move is skipped on to the next one */
    function settle(s) {
      if (s.phase !== 'playing') return;
      var guard = 0;
      while (guard++ < 12) {
        var ends = endsOf(s.chain);
        if (hasMove(s.hands[s.turn], ends)) return;
        if (s.boneyard.length) return; // that player still has to draw
        var movers = s.players.filter(function (p) { return hasMove(s.hands[p], ends); });
        if (!movers.length) { finishBlocked(s); return; }
        s.skipped.push(s.turn);
        s.last = { type: 'skip', by: s.turn };
        s.turn = nextPlayer(s, s.turn);
      }
    }

    function apply(s, e) {
      if (e.t === 'play') {
        if (s.phase !== 'playing' || e.by !== s.turn) return;
        var tile = e.tile;
        if (!Array.isArray(tile) || tile.length !== 2) return;
        var hand = s.hands[e.by];
        var idx = -1;
        for (var i = 0; i < hand.length; i++) if (tileKey(hand[i]) === tileKey(tile)) { idx = i; break; }
        if (idx < 0) return;
        var t = hand[idx];
        var ends = endsOf(s.chain);
        var valid = playableEnds(t, ends);
        if (!valid.length) return;
        if (!s.chain.length && s.openerTile && tileKey(t) !== tileKey(s.openerTile)) return;

        var end = e.end === 'R' ? 'R' : 'L';
        if (valid.indexOf(end) < 0) end = valid[0];

        hand.splice(idx, 1);
        if (!s.chain.length) {
          s.chain.push([t[0], t[1]]);
          s.openerTile = null;
        } else if (end === 'L') {
          if (t[1] === ends.L) s.chain.unshift([t[0], t[1]]);
          else s.chain.unshift([t[1], t[0]]);
        } else {
          if (t[0] === ends.R) s.chain.push([t[0], t[1]]);
          else s.chain.push([t[1], t[0]]);
        }

        s.last = { type: 'play', by: e.by, tile: t.slice(), end: end };
        if (hand.length === 0) { finishRound(s, e.by, 'empty'); return; }
        s.turn = nextPlayer(s, e.by);
        settle(s);
        return;
      }

      if (e.t === 'draw') {
        if (s.phase !== 'playing' || e.by !== s.turn) return;
        if (!s.boneyard.length) return;
        if (hasMove(s.hands[e.by], endsOf(s.chain))) return; // you must play if you can
        var drawn = s.boneyard.shift();
        s.hands[e.by].push(drawn);
        s.last = { type: 'draw', by: e.by, tile: drawn.slice() };
        settle(s);
        return;
      }

      if (e.t === 'next') {
        if (s.phase !== 'roundOver') return;
        var starter = s.prevWinner || s.starter || s.players[0];
        s.round += 1;
        startRound(s, e.seed);
        s.starter = starter;
        s.turn = starter;
        s.openerTile = null;
        s.last = { type: 'start', by: starter };
        return;
      }
    }

    function build(sorted) {
      var start = null;
      for (var i = 0; i < sorted.length; i++) if (sorted[i].t === 'start') { start = sorted[i]; break; }
      if (!start) {
        var w = initialState({ mode: 2, players: [], names: {} });
        w.phase = 'waiting';
        for (var q = 0; q < sorted.length; q++) {
          var qe = sorted[q];
          if (qe.t === 'name' && qe.by && typeof qe.name === 'string' && qe.name.trim()) {
            w.names[qe.by] = qe.name.trim().slice(0, 18);
          }
        }
        return w;
      }
      var cfg = {
        mode: start.mode === 4 ? 4 : 2,
        players: Array.isArray(start.players) && start.players.length ? start.players.slice() : ['A', 'B'],
        names: {}
      };
      var s = initialState(cfg);
      s.round = 0;
      var began = false;
      for (var k = 0; k < sorted.length; k++) {
        var e = sorted[k];
        if (e.t === 'name') {
          if ((e.by && s.players.indexOf(e.by) >= 0) && typeof e.name === 'string' && e.name.trim()) {
            s.names[e.by] = e.name.trim().slice(0, 18);
          }
          continue;
        }
        if (e.t === 'start' && !began) {
          began = true;
          s.round = 1;
          s.scores = {};
          s.players.forEach(function (p) { s.scores[p] = 0; });
          startRound(s, e.seed);
          s.last = { type: 'start', by: s.starter };
          continue;
        }
        if (!began) continue;
        apply(s, e);
      }
      if (!began) s.phase = 'waiting';
      return s;
    }

    return {
      ALL_TILES: ALL_TILES,
      pips: pips,
      tileKey: tileKey,
      endsOf: endsOf,
      playableEnds: playableEnds,
      hasMove: hasMove,
      findOpener: findOpener,
      build: build,
      deal: deal
    };
  })();

  /* ---------------- top level ---------------- */

  function reduce(events) {
    var sorted = (events || []).slice().sort(cmp);
    var game = null;
    for (var i = 0; i < sorted.length; i++) {
      if (sorted[i].t === 'start' && sorted[i].game) { game = sorted[i].game; break; }
      if (sorted[i].t === 'config' && sorted[i].game) { game = sorted[i].game; break; }
    }
    if (game === 'domino') return Domino.build(sorted);
    return {
      game: game, phase: 'waiting', players: [], hands: {}, chain: [], boneyard: [],
      scores: {}, names: {}, turn: null, round: 0, result: null
    };
  }

  return { Domino: Domino, reduce: reduce, cmp: cmp };
});
