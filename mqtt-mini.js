/* Minimal MQTT 3.1.1 client over WebSocket — QoS 0, retained messages, will.
   Small enough to keep the game self-contained, and testable in node. */
(function (global, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else global.MqttMini = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  function utf8(s) { return new TextEncoder().encode(s); }
  function str(s) {
    var b = utf8(s), out = new Uint8Array(2 + b.length);
    out[0] = (b.length >> 8) & 255; out[1] = b.length & 255;
    out.set(b, 2);
    return out;
  }
  function varint(n) {
    var out = [];
    do { var d = n % 128; n = Math.floor(n / 128); if (n > 0) d |= 128; out.push(d); } while (n > 0);
    return new Uint8Array(out);
  }
  function concat(parts) {
    var len = 0, i;
    for (i = 0; i < parts.length; i++) len += parts[i].length;
    var out = new Uint8Array(len), off = 0;
    for (i = 0; i < parts.length; i++) { out.set(parts[i], off); off += parts[i].length; }
    return out;
  }
  function packet(header, body) {
    return concat([new Uint8Array([header]), varint(body.length), body]);
  }

  function Mqtt(opts) {
    this.url = opts.url;
    this.clientId = opts.clientId || ('sahra' + Math.random().toString(36).slice(2, 10));
    this.keepalive = opts.keepalive || 45;
    this.will = opts.will || null;
    this.onConnect = opts.onConnect || function () {};
    this.onMessage = opts.onMessage || function () {};
    this.onClose = opts.onClose || function () {};
    this.subs = [];
    this.ws = null;
    this.connected = false;
    this.attempt = 0;
    this.closed = false;
    this.buf = new Uint8Array(0);
    this.pingTimer = null;
    this.pingWait = null;
    this.pid = 1;
  }

  Mqtt.prototype.open = function () {
    var self = this;
    if (self.closed) return;
    var ws;
    try { ws = new WebSocket(self.url, ['mqtt']); } catch (e) { return self.retry(); }
    ws.binaryType = 'arraybuffer';
    self.ws = ws;
    ws.onopen = function () {
      var flags = 0x02; // clean session
      var parts = [str('MQTT'), new Uint8Array([4])];
      if (self.will) {
        flags |= 0x04;
        if (self.will.retain) flags |= 0x20;
      }
      parts.push(new Uint8Array([flags, (self.keepalive >> 8) & 255, self.keepalive & 255]));
      parts.push(str(self.clientId));
      if (self.will) { parts.push(str(self.will.topic)); parts.push(str(self.will.payload)); }
      ws.send(packet(0x10, concat(parts)));
    };
    ws.onmessage = function (ev) {
      var data = new Uint8Array(ev.data);
      self.buf = concat([self.buf, data]);
      self.drain();
    };
    ws.onclose = function () { self.down(); };
    ws.onerror = function () { try { ws.close(); } catch (e) {} };
  };

  Mqtt.prototype.drain = function () {
    var self = this;
    while (self.buf.length >= 2) {
      var i = 1, mult = 1, rem = 0, b;
      do {
        if (i >= self.buf.length) return;
        b = self.buf[i++];
        rem += (b & 127) * mult;
        mult *= 128;
      } while (b & 128);
      if (self.buf.length < i + rem) return;
      var head = self.buf[0], body = self.buf.slice(i, i + rem);
      self.buf = self.buf.slice(i + rem);
      self.handle(head, body);
    }
  };

  Mqtt.prototype.handle = function (head, body) {
    var type = head >> 4, self = this;
    if (type === 2) { // CONNACK
      if (body[1] === 0) {
        self.connected = true; self.attempt = 0;
        self.subs.forEach(function (t) { self.subscribe(t); });
        self.startPing();
        self.onConnect();
      }
      return;
    }
    if (type === 3) { // PUBLISH
      var tl = (body[0] << 8) | body[1];
      var topic = new TextDecoder().decode(body.slice(2, 2 + tl));
      var payload = new TextDecoder().decode(body.slice(2 + tl));
      self.onMessage(topic, payload);
      return;
    }
    if (type === 13) { clearTimeout(self.pingWait); return; } // PINGRESP
  };

  Mqtt.prototype.subscribe = function (topic) {
    if (this.subs.indexOf(topic) < 0) this.subs.push(topic);
    if (!this.connected) return;
    var id = this.pid = (this.pid % 65535) + 1;
    var body = concat([new Uint8Array([(id >> 8) & 255, id & 255]), str(topic), new Uint8Array([0])]);
    this.ws.send(packet(0x82, body));
  };

  Mqtt.prototype.publish = function (topic, payload, retain) {
    if (!this.connected || !this.ws) return false;
    var body = concat([str(topic), utf8(payload)]);
    try { this.ws.send(packet(0x30 | (retain ? 1 : 0), body)); return true; }
    catch (e) { return false; }
  };

  Mqtt.prototype.startPing = function () {
    var self = this;
    clearInterval(self.pingTimer);
    self.pingTimer = setInterval(function () {
      if (!self.connected) return;
      try { self.ws.send(new Uint8Array([0xC0, 0x00])); } catch (e) { return; }
      clearTimeout(self.pingWait);
      self.pingWait = setTimeout(function () { try { self.ws.close(); } catch (e) {} }, 15000);
    }, Math.max(15, self.keepalive / 2) * 1000);
  };

  Mqtt.prototype.down = function () {
    this.connected = false;
    clearInterval(this.pingTimer);
    clearTimeout(this.pingWait);
    this.onClose();
    this.retry();
  };

  Mqtt.prototype.retry = function () {
    var self = this;
    if (self.closed) return;
    var wait = Math.min(1200 * Math.pow(1.6, self.attempt++), 10000);
    setTimeout(function () { if (!self.closed) self.open(); }, wait);
  };

  Mqtt.prototype.close = function () {
    this.closed = true;
    clearInterval(this.pingTimer);
    clearTimeout(this.pingWait);
    try { if (this.ws && this.connected) this.ws.send(new Uint8Array([0xE0, 0x00])); } catch (e) {}
    try { if (this.ws) this.ws.close(); } catch (e) {}
  };

  return Mqtt;
});
