// ============================================================
//  Minimal zero-dependency WebSocket client (WSS only)
//  Node 18+ par chalta hai — koi npm package nahi.
//
//  Sirf utna hi jo is project ko chahiye:
//    - TLS connect + HTTP Upgrade handshake (RFC 6455)
//    - Text frames receive (7/16/64-bit length), fragmentation
//    - Ping -> Pong auto reply
//    - Masked text frames send (client -> server mandatory masking)
//    - Close handling
// ============================================================
'use strict';

const tls = require('tls');
const crypto = require('crypto');
const { URL } = require('url');
const { EventEmitter } = require('events');

class SimpleWS extends EventEmitter {
  constructor(urlStr, opts = {}) {
    super();
    this.url = new URL(urlStr);
    this.connectTimeoutMs = opts.connectTimeoutMs ?? 8000;
    this.sock = null;
    this.closed = false;
    this.handshakeDone = false;
    this.buffer = Buffer.alloc(0);
    this.fragments = null;
    this.fragOpcode = 0;
    this._timer = null;
  }

  connect() {
    const u = this.url;
    const port = Number(u.port || 443);
    const key = crypto.randomBytes(16).toString('base64');

    this.sock = tls.connect(
      { host: u.hostname, port, servername: u.hostname, rejectUnauthorized: true },
      () => {
        const p = (u.pathname || '/') + (u.search || '');
        const req = [
          `GET ${p} HTTP/1.1`,
          `Host: ${u.hostname}:${port}`,
          'Upgrade: websocket',
          'Connection: Upgrade',
          `Sec-WebSocket-Key: ${key}`,
          'Sec-WebSocket-Version: 13',
          '',
          '',
        ].join('\r\n');
        this.sock.write(req);
      }
    );

    this.sock.on('data', (chunk) => this._onData(chunk));
    this.sock.on('error', (err) => this._emitClose(err));
    this.sock.on('close', () => this._emitClose(new Error('socket closed')));

    // Handshake timeout — warna blackholed host par connect hamesha hang rehta hai
    this._timer = setTimeout(() => {
      if (!this.handshakeDone) {
        this._emitClose(new Error('connect timeout'));
        try { this.sock.destroy(); } catch {}
      }
    }, this.connectTimeoutMs);
    this._timer.unref?.();

    return this;
  }

  _emitClose(err) {
    if (this.closed) return;
    this.closed = true;
    if (this._timer) { clearTimeout(this._timer); this._timer = null; }
    this.emit('close', err || new Error('closed'));
  }

  _onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);

    if (!this.handshakeDone) {
      const i = this.buffer.indexOf('\r\n\r\n');
      if (i === -1) {
        if (this.buffer.length > 16384) this._emitClose(new Error('handshake too large'));
        return;
      }
      const head = this.buffer.slice(0, i).toString('latin1');
      this.buffer = this.buffer.slice(i + 4);
      const status = head.split('\r\n')[0] || '';
      if (!/\s101\s/.test(status)) {
        this._emitClose(new Error('WS handshake failed: ' + status));
        try { this.sock.destroy(); } catch {}
        return;
      }
      this.handshakeDone = true;
      if (this._timer) { clearTimeout(this._timer); this._timer = null; }
      this.emit('open');
    }

    // Parse as many frames as complete in the buffer
    for (;;) {
      const f = this._parseFrame();
      if (!f) break;
      this._handleFrame(f);
      if (this.closed) break;
    }
  }

  _parseFrame() {
    const buf = this.buffer;
    if (buf.length < 2) return null;

    const b0 = buf[0];
    const b1 = buf[1];
    const fin = (b0 & 0x80) !== 0;
    const opcode = b0 & 0x0f;
    const masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f;
    let offset = 2;

    if (len === 126) {
      if (buf.length < 4) return null;
      len = buf.readUInt16BE(2);
      offset = 4;
    } else if (len === 127) {
      if (buf.length < 10) return null;
      const big = buf.readBigUInt64BE(2);
      if (big > BigInt(16 * 1024 * 1024)) { this._emitClose(new Error('frame too large')); return null; }
      len = Number(big);
      offset = 10;
    }

    let maskKey = null;
    if (masked) {
      if (buf.length < offset + 4) return null;
      maskKey = buf.slice(offset, offset + 4);
      offset += 4;
    }

    if (buf.length < offset + len) return null;

    let payload = buf.slice(offset, offset + len);
    if (masked) {
      payload = Buffer.from(payload);
      for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i & 3];
    }

    this.buffer = buf.slice(offset + len);
    return { fin, opcode, payload };
  }

  _handleFrame(f) {
    // Control frames
    if (f.opcode === 0x9) { this._sendFrame(0xA, f.payload); return; }      // ping -> pong
    if (f.opcode === 0xA) return;                                          // pong
    if (f.opcode === 0x8) {                                                // close
      this._emitClose(new Error('server sent close frame'));
      try { this.sock.end(); } catch {}
      return;
    }

    // Data frames
    if (f.opcode === 0x1 || f.opcode === 0x2) {
      if (f.fin) {
        if (f.opcode === 0x1) this.emit('message', f.payload.toString('utf8'));
      } else {
        this.fragments = [f.payload];
        this.fragOpcode = f.opcode;
      }
      return;
    }

    if (f.opcode === 0x0 && this.fragments) {                              // continuation
      this.fragments.push(f.payload);
      if (f.fin) {
        const full = Buffer.concat(this.fragments);
        this.fragments = null;
        if (this.fragOpcode === 0x1) this.emit('message', full.toString('utf8'));
      }
    }
  }

  send(text) {
    if (!this.handshakeDone || this.closed) return false;
    this._sendFrame(0x1, Buffer.from(String(text), 'utf8'));
    return true;
  }

  _sendFrame(opcode, payload) {
    if (!this.sock || this.sock.destroyed) return;
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let header;

    if (len < 126) {
      header = Buffer.from([0x80 | opcode, 0x80 | len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }

    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i & 3];

    try { this.sock.write(Buffer.concat([header, mask, masked])); } catch {}
  }

  close() {
    if (this.closed) return;
    try { this._sendFrame(0x8, Buffer.alloc(0)); } catch {}
    try { this.sock.end(); } catch {}
    this._emitClose(new Error('closed by client'));
  }
}

module.exports = { SimpleWS };
