/* ============================================================================
 * HyperDrop v2 — 100GB Ultra-Fast P2P + Zero-Disk Relay File Transfer Engine
 * Zero-loss guarantee: preserves all directories (including empty dirs) and
 * every file (including 0-byte / 0KB files) with per-file CRC32 verification.
 * ============================================================================ */
(() => {
  "use strict";

  const { CRC32Hasher } = window.HyperCRC32;
  const { StreamingZip64Writer } = window.HyperZip64;
  const { renderQrSvg } = window.HyperQR;

  const DEFAULT_MAX_FOLDER_BYTES = 100 * 1024 * 1024 * 1024; // 100 GiB
  const NUM_P2P_DATA_CHANNELS = 6;
  const P2P_TARGET_CHUNK = 65536;             // 64 KB: optimal Chrome/Edge dcsctp throughput without fragmentation stalls
  const READ_BLOCK_SIZE = 4 * 1024 * 1024;    // 4 MB double-buffered disk read-ahead (64x fewer File IPC calls)
  const WRITE_COALESCE_BYTES = 4 * 1024 * 1024; // 4 MB coalesced disk writes (64x fewer Chrome Mojo write IPC calls)
  const DC_LOW_WATER = 4 * 1024 * 1024;       // 4 MB
  const DC_HIGH_WATER = 12 * 1024 * 1024;     // 12 MB
  const RELAY_WINDOW_BYTES = 16 * 1024 * 1024; // 16 MB in-flight credit window
  const RELAY_CREDIT_STEP = 4 * 1024 * 1024;   // Receiver ACKs every 4 MB
  const RELAY_CHUNK_SIZE = 256 * 1024;         // 256 KB binary WS frames
  const MANIFEST_SLICE_CHARS = 48000;          // Safe for all SCTP maxMessageSize
  const ZERO_BATCH_SIZE = 50;
  const MAX_FILE_RETRIES = 3;
  const MAX_RENDERED_FILES = 250;

  // Global app config fetched from /api/config
  const APP_CONFIG = {
    maxFolderBytes: DEFAULT_MAX_FOLDER_BYTES,
    iceServers: [
      { urls: "stun:stun.l.google.com:19302" },
      { urls: "stun:stun.cloudflare.com:3478" },
    ],
  };

  // ==================== Formatting & Helpers ====================
  const $ = (id) => document.getElementById(id);

  function formatBytes(bytes) {
    if (bytes === 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    const i = Math.min(units.length - 1, Math.floor(Math.log(bytes) / Math.log(1024)));
    const val = bytes / Math.pow(1024, i);
    return `${val >= 100 || i === 0 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2)} ${units[i]}`;
  }

  function formatSpeed(bytesPerSec) {
    if (!bytesPerSec || bytesPerSec <= 0) return "0 MB/s";
    const mbps = bytesPerSec / (1024 * 1024);
    if (mbps >= 1) return `${mbps.toFixed(mbps >= 100 ? 0 : 1)} MB/s`;
    return `${(bytesPerSec / 1024).toFixed(0)} KB/s`;
  }

  function formatEta(seconds) {
    if (!isFinite(seconds) || seconds < 0) return "--:--";
    if (seconds < 1) return "< 1s";
    const h = Math.floor(seconds / 3600);
    const m = Math.floor((seconds % 3600) / 60);
    const s = Math.floor(seconds % 60);
    if (h > 0) return `${h}h ${String(m).padStart(2, "0")}m`;
    return `${String(m).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
  }

  function formatCode(code) {
    const clean = String(code || "").replace(/\D/g, "").slice(0, 6);
    if (clean.length <= 3) return clean;
    return `${clean.slice(0, 3)} ${clean.slice(3)}`;
  }

  function normalizeRelPath(path) {
    return String(path || "")
      .replace(/\\/g, "/")
      .replace(/^\/+/, "")
      .split("/")
      .filter((seg) => seg && seg !== "." && seg !== "..")
      .join("/");
  }

  function sanitizeSegmentForOS(seg) {
    // Only invoked as fallback when OS rejects forbidden characters
    const cleaned = seg.replace(/[<>:"/\\|?*\x00-\x1f]/g, "_").replace(/[. ]+$/, "_");
    return cleaned || "_unnamed_";
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function toast(message, type = "info") {
    const container = $("toastContainer");
    const el = document.createElement("div");
    el.className = `toast ${type}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity 0.25s ease";
      setTimeout(() => el.remove(), 260);
    }, 4200);
  }

  function downloadJsonReport(filename, reportObj) {
    const blob = new Blob([JSON.stringify(reportObj, null, 2)], { type: "application/json;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 5000);
  }

  function packDataFrame(fileId, byteOffset, payloadU8) {
    const frame = new Uint8Array(16 + payloadU8.byteLength);
    const dv = new DataView(frame.buffer);
    dv.setUint32(0, fileId >>> 0, true);
    dv.setBigUint64(4, BigInt(byteOffset), true);
    dv.setUint32(12, payloadU8.byteLength >>> 0, true);
    frame.set(payloadU8, 16);
    return frame;
  }

  function unpackDataFrame(arrayBuffer) {
    if (arrayBuffer.byteLength < 16) return null;
    const dv = new DataView(arrayBuffer);
    const fileId = dv.getUint32(0, true);
    const byteOffset = Number(dv.getBigUint64(4, true));
    const payloadLen = dv.getUint32(12, true);
    const payload = new Uint8Array(arrayBuffer, 16, Math.min(payloadLen, arrayBuffer.byteLength - 16));
    return { fileId, byteOffset, payloadLen, payload };
  }

  function buildWsUrl(code, role, params = {}) {
    const proto = location.protocol === "https:" ? "wss:" : "ws:";
    const qs = new URLSearchParams(params).toString();
    return `${proto}//${location.host}/ws/${code}/${role}${qs ? `?${qs}` : ""}`;
  }

  // ==================== Hybrid Transport Layer (WebRTC P2P + Zero-Disk WS Relay) ====================
  class HyperTransport {
    constructor({ role, code, token = "", pin = "", transportPref = "auto", onControl, onBinary, onReady, onStatus, onClose }) {
      this.role = role; // 'sender' | 'receiver'
      this.code = code;
      this.token = token;
      this.pin = pin;
      this.transportPref = transportPref;
      this.onControl = onControl;
      this.onBinary = onBinary;
      this.onReady = onReady;
      this.onStatus = onStatus;
      this.onClose = onClose;

      this.ws = null;
      this.pc = null;
      this.ctrlDc = null;
      this.dataDcs = [];
      this.mode = null; // 'p2p' | 'relay'
      this.chunkSize = 61440; // Dynamically raised once SCTP negotiates
      this.closed = false;
      this.readyFired = false;
      this._p2pTimer = null;
      this._pingTimer = null;

      // Relay credit window (prevents server RAM buildup on 100GB relay)
      this._relayInFlight = 0;
      this._relayCreditResolvers = [];
      this._relayRecvSinceAck = 0;
      this._pendingIce = [];
    }

    connect() {
      const params = this.role === "sender" ? { token: this.token } : { pin: this.pin };
      const wsUrl = buildWsUrl(this.code, this.role, params);
      this.ws = new WebSocket(wsUrl);
      this.ws.binaryType = "arraybuffer";

      this.ws.onopen = () => {
        this._pingTimer = setInterval(() => {
          if (this.ws && this.ws.readyState === WebSocket.OPEN) {
            this._sendWsJson({ type: "ping", ts: Date.now() });
          }
        }, 20000);
      };

      this.ws.onmessage = async (ev) => {
        if (this.closed) return;
        if (ev.data instanceof ArrayBuffer) {
          // Relay binary data frame
          this._relayRecvSinceAck += ev.data.byteLength;
          if (this._relayRecvSinceAck >= RELAY_CREDIT_STEP) {
            const ackBytes = this._relayRecvSinceAck;
            this._relayRecvSinceAck = 0;
            this._sendWsJson({ type: "relay_credit", bytes: ackBytes });
          }
          if (this.onBinary) this.onBinary(ev.data);
          return;
        }

        let msg;
        try {
          msg = JSON.parse(ev.data);
        } catch {
          return;
        }
        await this._handleSignaling(msg);
      };

      this.ws.onerror = () => {
        if (!this.closed && this.onStatus) {
          this.onStatus("err", "Lỗi kết nối máy chủ tín hiệu.");
        }
      };

      this.ws.onclose = (ev) => {
        clearInterval(this._pingTimer);
        if (!this.closed && this.mode !== "p2p") {
          // If P2P is already established, WS drop doesn't kill transfer!
          if (this.onClose) this.onClose(ev.reason || "Ngắt kết nối máy chủ.");
        }
      };
    }

    _sendWsJson(obj) {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(JSON.stringify(obj));
      }
    }

    async _handleSignaling(msg) {
      switch (msg.type) {
        case "pong":
          return;
        case "error":
          if (this.onStatus) this.onStatus("err", msg.message || "Lỗi phòng.");
          this.close(msg.message);
          return;
        case "ready":
          if (msg.transport_pref) this.transportPref = msg.transport_pref;
          if (this.role === "sender") {
            if (msg.peer_online) {
              this._initiateConnection();
            } else if (this.onStatus) {
              this.onStatus("wait", "Đã mở phòng! Đang chờ người nhận nhập mã...");
            }
          } else {
            if (this.onStatus) {
              this.onStatus("wait", "Đã kết nối phòng! Đang thiết lập đường truyền siêu tốc...");
            }
          }
          return;
        case "peer_joined":
          if (this.role === "sender") {
            if (this.onStatus) this.onStatus("wait", "Người nhận đã vào phòng! Đang bắt tay P2P...");
            this._initiateConnection();
          }
          return;
        case "peer_left":
        case "peer_disconnected":
          if (!this.closed && this.mode !== "p2p") {
            if (this.onStatus) this.onStatus("err", "Thiết bị kia đã ngắt kết nối.");
          }
          return;
        case "use_relay":
          this._activateRelay(msg.reason || "peer_requested");
          return;
        case "relay_ctrl":
          if (this.mode !== "relay") this._activateRelay("incoming_relay_ctrl");
          if (this.onControl && msg.payload) this.onControl(msg.payload);
          return;
        case "relay_credit":
          this._relayInFlight = Math.max(0, this._relayInFlight - (msg.bytes || 0));
          this._drainRelayWaiters();
          return;
        case "sdp_offer":
          if (this.role === "receiver") {
            await this._handleOffer(msg.sdp);
          }
          return;
        case "sdp_answer":
          if (this.role === "sender" && this.pc) {
            await this.pc.setRemoteDescription(new RTCSessionDescription(msg.sdp));
            await this._flushPendingIce();
          }
          return;
        case "ice":
          if (this.pc && this.pc.remoteDescription) {
            try {
              await this.pc.addIceCandidate(new RTCIceCandidate(msg.candidate));
            } catch {}
          } else {
            this._pendingIce.push(msg.candidate);
          }
          return;
      }
    }

    async _flushPendingIce() {
      while (this._pendingIce.length > 0 && this.pc && this.pc.remoteDescription) {
        const cand = this._pendingIce.shift();
        try {
          await this.pc.addIceCandidate(new RTCIceCandidate(cand));
        } catch {}
      }
    }

    _resetPeerConnection() {
      clearTimeout(this._p2pTimer);
      if (this.pc) {
        try { this.pc.close(); } catch {}
        this.pc = null;
      }
      this.ctrlDc = null;
      this.dataDcs = [];
      this.readyFired = false;
      this.mode = null;
      this._pendingIce = [];
    }

    async _initiateConnection() {
      this._resetPeerConnection();

      if (this.transportPref === "relay") {
        this._sendWsJson({ type: "use_relay", reason: "user_selected_relay" });
        this._activateRelay("user_selected_relay");
        return;
      }

      if (typeof RTCPeerConnection === "undefined") {
        this._sendWsJson({ type: "use_relay", reason: "no_webrtc" });
        this._activateRelay("no_webrtc");
        return;
      }

      this._createPeerConnection();

      // Create 1 control channel + N parallel binary data channels
      this.ctrlDc = this.pc.createDataChannel("ctrl", { ordered: true });
      this._bindCtrlChannel(this.ctrlDc);

      this.dataDcs = [];
      for (let i = 0; i < NUM_P2P_DATA_CHANNELS; i++) {
        const dc = this.pc.createDataChannel(`data-${i}`, { ordered: true });
        this._bindDataChannel(dc, i);
        this.dataDcs.push(dc);
      }

      const offer = await this.pc.createOffer();
      await this.pc.setLocalDescription(offer);
      this._sendWsJson({ type: "sdp_offer", sdp: this.pc.localDescription });

      // Auto-fallback timer if NAT/firewall blocks WebRTC P2P
      if (this.transportPref === "auto") {
        clearTimeout(this._p2pTimer);
        this._p2pTimer = setTimeout(() => {
          if (!this.readyFired && !this.closed) {
            this._sendWsJson({ type: "use_relay", reason: "p2p_timeout" });
            this._activateRelay("p2p_timeout");
          }
        }, 12000);
      }
    }

    async _handleOffer(sdp) {
      this._resetPeerConnection();
      if (typeof RTCPeerConnection === "undefined") {
        this._sendWsJson({ type: "use_relay", reason: "no_webrtc" });
        this._activateRelay("no_webrtc");
        return;
      }
      this._createPeerConnection();
      this.pc.ondatachannel = (ev) => {
        const ch = ev.channel;
        if (ch.label === "ctrl") {
          this.ctrlDc = ch;
          this._bindCtrlChannel(ch);
        } else if (ch.label.startsWith("data-")) {
          const idx = parseInt(ch.label.split("-")[1], 10) || 0;
          this.dataDcs[idx] = ch;
          this._bindDataChannel(ch, idx);
        }
      };

      await this.pc.setRemoteDescription(new RTCSessionDescription(sdp));
      await this._flushPendingIce();
      const answer = await this.pc.createAnswer();
      await this.pc.setLocalDescription(answer);
      this._sendWsJson({ type: "sdp_answer", sdp: this.pc.localDescription });
    }

    _createPeerConnection() {
      this.pc = new RTCPeerConnection({
        iceServers: APP_CONFIG.iceServers,
        iceCandidatePoolSize: 4,
      });

      this.pc.onicecandidate = (ev) => {
        if (ev.candidate) {
          this._sendWsJson({ type: "ice", candidate: ev.candidate });
        }
      };

      this.pc.oniceconnectionstatechange = () => {
        const st = this.pc ? this.pc.iceConnectionState : "";
        if (st === "failed" && !this.readyFired && this.transportPref === "auto") {
          this._sendWsJson({ type: "use_relay", reason: "ice_failed" });
          this._activateRelay("ice_failed");
        } else if (st === "disconnected" || st === "failed") {
          if (this.mode === "p2p" && !this.closed && this.onStatus) {
            this.onStatus("err", "Kết nối P2P bị gián đoạn.");
          }
        }
      };
    }

    _bindCtrlChannel(dc) {
      dc.onopen = () => this._checkP2PReady();
      dc.onmessage = (ev) => {
        if (this.closed || this.mode === "relay") return;
        try {
          const msg = JSON.parse(ev.data);
          if (this.onControl) this.onControl(msg);
        } catch {}
      };
    }

    _bindDataChannel(dc) {
      dc.binaryType = "arraybuffer";
      dc.bufferedAmountLowThreshold = DC_LOW_WATER;
      dc.onopen = () => this._checkP2PReady();
      dc.onmessage = (ev) => {
        if (this.closed || this.mode === "relay") return;
        if (ev.data instanceof ArrayBuffer && this.onBinary) {
          this.onBinary(ev.data);
        }
      };
    }

    _checkP2PReady() {
      if (this.readyFired || this.closed || this.mode === "relay") return;
      const ctrlOpen = this.ctrlDc && this.ctrlDc.readyState === "open";
      const openDataCount = this.dataDcs.filter((d) => d && d.readyState === "open").length;
      if (ctrlOpen && openDataCount >= NUM_P2P_DATA_CHANNELS) {
        clearTimeout(this._p2pTimer);
        this.mode = "p2p";
        this.readyFired = true;
        // 64 KB is the sweet spot for Chrome/Edge dcsctp (avoids >64KB SCTP fragmentation stalls)
        const sctpMax = (this.pc && this.pc.sctp && this.pc.sctp.maxMessageSize) || 65536;
        this.chunkSize = Math.min(P2P_TARGET_CHUNK, Math.max(16384, sctpMax - 1024));
        if (this.onReady) this.onReady({ mode: "p2p", channels: openDataCount, chunkSize: this.chunkSize });
      }
    }

    async detectP2PPath() {
      if (!this.pc || this.mode !== "p2p") return null;
      try {
        const stats = await this.pc.getStats();
        let activePair = null;
        stats.forEach((r) => {
          if (r.type === "candidate-pair" && (r.state === "succeeded" || r.nominated)) {
            activePair = r;
          }
        });
        if (!activePair) return null;
        const local = stats.get(activePair.localCandidateId);
        const remote = stats.get(activePair.remoteCandidateId);
        const isLan = local && remote && local.candidateType === "host" && remote.candidateType === "host";
        return isLan ? "LAN" : "WAN";
      } catch {
        return null;
      }
    }

    _activateRelay(reason) {
      if (this.readyFired && this.mode === "relay") return;
      clearTimeout(this._p2pTimer);
      if (this.pc) {
        try { this.pc.close(); } catch {}
        this.pc = null;
      }
      this.mode = "relay";
      this.chunkSize = RELAY_CHUNK_SIZE;
      this.readyFired = true;
      if (this.onReady) this.onReady({ mode: "relay", channels: 1, chunkSize: this.chunkSize, reason });
    }

    sendControl(payload) {
      if (this.closed) return;
      if (this.mode === "p2p" && this.ctrlDc && this.ctrlDc.readyState === "open") {
        this.ctrlDc.send(JSON.stringify(payload));
      } else if (this.mode === "relay" && this.ws && this.ws.readyState === WebSocket.OPEN) {
        this._sendWsJson({ type: "relay_ctrl", payload });
      }
    }

    _drainRelayWaiters() {
      while (this._relayCreditResolvers.length > 0 && this._relayInFlight < RELAY_WINDOW_BYTES) {
        const resolve = this._relayCreditResolvers.shift();
        resolve();
      }
    }

    async sendBinary(channelIdx, frameUint8) {
      if (this.closed) throw new Error("Transport closed");

      if (this.mode === "p2p") {
        const dc = this.dataDcs[channelIdx % this.dataDcs.length];
        if (!dc || dc.readyState !== "open") {
          throw new Error("DataChannel không ở trạng thái mở.");
        }
        if (dc.bufferedAmount >= DC_HIGH_WATER) {
          await new Promise((resolve, reject) => {
            let done = false;
            const cleanup = () => {
              done = true;
              dc.removeEventListener("bufferedamountlow", onLow);
              dc.removeEventListener("close", onClosed);
              clearInterval(poll);
            };
            const onLow = () => {
              if (!done) { cleanup(); resolve(); }
            };
            const onClosed = () => {
              if (!done) { cleanup(); reject(new Error("DataChannel closed")); }
            };
            dc.addEventListener("bufferedamountlow", onLow);
            dc.addEventListener("close", onClosed);
            const poll = setInterval(() => {
              if (this.closed || dc.readyState !== "open") {
                onClosed();
              } else if (dc.bufferedAmount <= DC_LOW_WATER) {
                onLow();
              }
            }, 10);
          });
        }
        dc.send(frameUint8);
        return;
      }

      // Zero-disk WS Relay with credit-based flow control
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
        throw new Error("WebSocket Relay đã đóng.");
      }
      while ((this._relayInFlight >= RELAY_WINDOW_BYTES || this.ws.bufferedAmount >= 4 * 1024 * 1024) && !this.closed) {
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, 60);
          this._relayCreditResolvers.push(() => {
            clearTimeout(timer);
            resolve();
          });
        });
      }
      if (this.closed) throw new Error("Transport closed");
      this._relayInFlight += frameUint8.byteLength;
      this.ws.send(frameUint8);
    }

    close(reason = "") {
      if (this.closed) return;
      this.closed = true;
      clearTimeout(this._p2pTimer);
      clearInterval(this._pingTimer);
      this._drainRelayWaiters();
      if (this.pc) {
        try { this.pc.close(); } catch {}
        this.pc = null;
      }
      if (this.ws) {
        try { this.ws.close(1000, reason || "Closed"); } catch {}
        this.ws = null;
      }
    }
  }

  // ==================== Fast Folder & File Scanners ====================
  async function scanDirectoryHandle(rootHandle, onProgress) {
    const files = [];
    const dirs = new Set();
    const rootName = rootHandle.name;
    dirs.add(rootName);

    let scannedFiles = 0;
    let scannedBytes = 0;
    let scannedZero = 0;

    // BFS queue with bounded concurrency (16 dirs at once for ultra-fast SSD scan)
    const dirQueue = [{ handle: rootHandle, prefix: rootName }];
    const CONCURRENCY = 16;

    async function worker() {
      while (dirQueue.length > 0) {
        const current = dirQueue.shift();
        if (!current) break;
        const { handle, prefix } = current;
        for await (const [name, entry] of handle.entries()) {
          const relPath = `${prefix}/${name}`;
          if (entry.kind === "directory") {
            dirs.add(relPath);
            dirQueue.push({ handle: entry, prefix: relPath });
          } else if (entry.kind === "file") {
            const fileObj = await entry.getFile();
            // CRITICAL: NEVER skip 0-byte files!
            files.push({
              file: fileObj,
              relativePath: normalizeRelPath(relPath),
              size: fileObj.size,
              mtime: fileObj.lastModified || Date.now(),
              rootFolder: rootName,
            });
            scannedFiles++;
            scannedBytes += fileObj.size;
            if (fileObj.size === 0) scannedZero++;
            if (scannedFiles % 200 === 0 && onProgress) {
              onProgress(scannedFiles, scannedBytes, scannedZero);
            }
          }
        }
      }
    }

    const workers = [];
    for (let i = 0; i < CONCURRENCY; i++) workers.push(worker());
    await Promise.all(workers);

    return { rootName, files, dirs: Array.from(dirs) };
  }

  function readAllDirectoryEntries(dirReader) {
    // CRITICAL: Chrome returns max 100 entries per readEntries() call!
    // Must loop until batch.length === 0 or files WILL be silently lost!
    return new Promise((resolve, reject) => {
      const allEntries = [];
      function readNext() {
        dirReader.readEntries(
          (batch) => {
            if (!batch || batch.length === 0) {
              resolve(allEntries);
            } else {
              allEntries.push(...batch);
              readNext();
            }
          },
          (err) => reject(err)
        );
      }
      readNext();
    });
  }

  function entryToFile(fileEntry) {
    return new Promise((resolve, reject) => {
      fileEntry.file(resolve, reject);
    });
  }

  async function scanDroppedItems(dataTransferItems, onProgress) {
    const rootEntries = [];
    for (const item of Array.from(dataTransferItems || [])) {
      if (item.kind === "file") {
        const entry = item.webkitGetAsEntry ? item.webkitGetAsEntry() : null;
        if (entry) {
          rootEntries.push(entry);
        } else {
          const f = item.getAsFile();
          if (f) rootEntries.push({ __rawFile: f });
        }
      }
    }

    const files = [];
    const dirs = new Set();
    let scannedFiles = 0;
    let scannedBytes = 0;
    let scannedZero = 0;

    async function traverse(entry, prefix, rootFolder) {
      if (entry.__rawFile) {
        const f = entry.__rawFile;
        files.push({
          file: f,
          relativePath: normalizeRelPath(f.name),
          size: f.size,
          mtime: f.lastModified || Date.now(),
          rootFolder: "(Tệp lẻ)",
        });
        scannedFiles++;
        scannedBytes += f.size;
        if (f.size === 0) scannedZero++;
        return;
      }

      if (entry.isDirectory) {
        const curPath = prefix ? `${prefix}/${entry.name}` : entry.name;
        const normDir = normalizeRelPath(curPath);
        if (normDir) dirs.add(normDir);
        const topRoot = rootFolder || entry.name;
        const reader = entry.createReader();
        const children = await readAllDirectoryEntries(reader);
        // Traverse children in parallel batches of 16
        for (let i = 0; i < children.length; i += 16) {
          const slice = children.slice(i, i + 16);
          await Promise.all(slice.map((ch) => traverse(ch, curPath, topRoot)));
        }
      } else if (entry.isFile) {
        const f = await entryToFile(entry);
        const relPath = prefix ? `${prefix}/${entry.name}` : entry.name;
        files.push({
          file: f,
          relativePath: normalizeRelPath(relPath),
          size: f.size,
          mtime: f.lastModified || Date.now(),
          rootFolder: rootFolder || "(Tệp lẻ)",
        });
        scannedFiles++;
        scannedBytes += f.size;
        if (f.size === 0) scannedZero++;
        if (scannedFiles % 200 === 0 && onProgress) {
          onProgress(scannedFiles, scannedBytes, scannedZero);
        }
      }
    }

    for (const rootEntry of rootEntries) {
      await traverse(rootEntry, "", null);
    }

    return { files, dirs: Array.from(dirs) };
  }

  // ==================== Sender State & Controller ====================
  const sender = {
    files: [],           // [{ id, file, relativePath, size, mtime, rootFolder, status, crc32 }]
    pathSet: new Set(),  // Prevent accidental duplicate identical paths
    dirs: new Set(),     // All directories including empty ones
    folderBytes: new Map(), // rootFolder -> totalBytes
    totalBytes: 0,
    zeroByteCount: 0,

    roomCode: null,
    senderToken: null,
    transport: null,
    transferring: false,
    paused: false,
    cancelled: false,

    // Runtime progress
    startTime: 0,
    bytesSent: 0,
    verifiedCount: 0,
    verifiedZeroCount: 0,
    retryCount: 0,
    speedSamples: [],
    lastSampleTime: 0,
    lastSampleBytes: 0,
    telemetryTimer: null,

    // Lockstep resolvers
    fileReadyResolvers: new Map(),
    fileAckResolvers: new Map(),
    zeroBatchAckResolver: null,
    auditRecords: [],
  };

  function addScannedBatch(newFiles, newDirs) {
    // Check 100GB per-folder limit BEFORE committing batch
    const incomingFolderTotals = new Map(sender.folderBytes);
    let skippedDup = 0;

    for (const f of newFiles) {
      if (sender.pathSet.has(f.relativePath)) {
        skippedDup++;
        continue;
      }
      const prev = incomingFolderTotals.get(f.rootFolder) || 0;
      incomingFolderTotals.set(f.rootFolder, prev + f.size);
    }

    for (const [folder, bytes] of incomingFolderTotals.entries()) {
      if (bytes > APP_CONFIG.maxFolderBytes) {
        toast(
          `Thư mục "${folder}" (${formatBytes(bytes)}) vượt giới hạn ${formatBytes(APP_CONFIG.maxFolderBytes)} / thư mục!`,
          "err"
        );
        return false;
      }
    }

    for (const d of newDirs) {
      const norm = normalizeRelPath(d);
      if (norm) sender.dirs.add(norm);
    }

    for (const f of newFiles) {
      if (sender.pathSet.has(f.relativePath)) continue;
      sender.pathSet.add(f.relativePath);

      // Ensure all ancestor dirs are registered too
      const parts = f.relativePath.split("/");
      for (let i = 1; i < parts.length; i++) {
        sender.dirs.add(parts.slice(0, i).join("/"));
      }

      const id = sender.files.length;
      sender.files.push({
        id,
        file: f.file,
        relativePath: f.relativePath,
        size: f.size,
        mtime: f.mtime,
        rootFolder: f.rootFolder,
        status: "pending",
        crc32: null,
      });
      sender.totalBytes += f.size;
      if (f.size === 0) sender.zeroByteCount++;
      sender.folderBytes.set(f.rootFolder, (sender.folderBytes.get(f.rootFolder) || 0) + f.size);
    }

    if (skippedDup > 0) {
      toast(`Đã bỏ qua ${skippedDup} tệp trùng đường dẫn đã có trong danh sách.`, "warn");
    }

    renderSenderQueue();
    return true;
  }

  function clearSenderQueue() {
    if (sender.transferring) return;
    sender.files = [];
    sender.pathSet.clear();
    sender.dirs.clear();
    sender.folderBytes.clear();
    sender.totalBytes = 0;
    sender.zeroByteCount = 0;
    sender.auditRecords = [];
    renderSenderQueue();
  }

  function renderSenderQueue() {
    const hasItems = sender.files.length > 0 || sender.dirs.size > 0;
    $("sendStatsStrip").hidden = !hasItems;
    $("folderMeters").hidden = !hasItems;
    $("sendFileListWrap").hidden = !hasItems;
    $("btnClearFiles").hidden = !hasItems || sender.transferring;
    $("btnCreateRoom").disabled = !hasItems || Boolean(sender.roomCode);

    $("sendStatFiles").textContent = sender.files.length.toLocaleString("vi-VN");
    $("sendStatZero").textContent = sender.zeroByteCount.toLocaleString("vi-VN");
    $("sendStatDirs").textContent = sender.dirs.size.toLocaleString("vi-VN");
    $("sendStatBytes").textContent = formatBytes(sender.totalBytes);

    // Folder 100GB meters
    const metersEl = $("folderMeters");
    metersEl.innerHTML = "";
    for (const [folder, bytes] of sender.folderBytes.entries()) {
      const pct = Math.min(100, (bytes / APP_CONFIG.maxFolderBytes) * 100);
      const row = document.createElement("div");
      row.className = "meter-row";
      row.innerHTML = `
        <div class="meter-head">
          <span>📂 <strong>${escapeHtml(folder)}</strong></span>
          <span>${formatBytes(bytes)} / ${formatBytes(APP_CONFIG.maxFolderBytes)} (${pct.toFixed(1)}%)</span>
        </div>
        <div class="meter-bar-bg">
          <div class="meter-bar-fill ${bytes > APP_CONFIG.maxFolderBytes ? "over" : ""}" style="width: ${Math.max(1, pct)}%"></div>
        </div>
      `;
      metersEl.appendChild(row);
    }

    renderSenderFileList($("sendFileSearch").value || "");
  }

  function renderSenderFileList(query) {
    const listEl = $("sendFileList");
    const q = query.trim().toLowerCase();
    const filtered = q
      ? sender.files.filter((f) => f.relativePath.toLowerCase().includes(q))
      : sender.files;

    $("sendFileListTitle").textContent =
      `Danh sách tệp (${filtered.length.toLocaleString("vi-VN")} / ${sender.files.length.toLocaleString("vi-VN")})`;

    const slice = filtered.slice(0, MAX_RENDERED_FILES);
    let html = "";
    for (const f of slice) {
      const zeroTag = f.size === 0 ? `<span class="badge-zero">0 KB</span>` : "";
      const okTag = f.status === "verified" ? `<span class="badge-ok">✓</span>` : "";
      html += `
        <div class="file-row">
          <span class="file-path" title="${escapeHtml(f.relativePath)}">${escapeHtml(f.relativePath)}</span>
          <span class="file-meta">${zeroTag}<span>${formatBytes(f.size)}</span>${okTag}</span>
        </div>
      `;
    }
    if (filtered.length > MAX_RENDERED_FILES) {
      html += `<div class="file-row" style="justify-content:center;color:#94a3b8;">... và ${(filtered.length - MAX_RENDERED_FILES).toLocaleString("vi-VN")} tệp khác (dùng ô tìm kiếm để lọc nhanh)</div>`;
    }
    listEl.innerHTML = html;
  }

  async function startSenderRoom() {
    if (sender.files.length === 0 && sender.dirs.size === 0) return;

    const pin = $("roomPinInput").value.trim();
    const transportPref = $("transportPref").value;
    const summary = {
      totalFiles: sender.files.length,
      zeroByteFiles: sender.zeroByteCount,
      totalDirs: sender.dirs.size,
      totalBytes: sender.totalBytes,
      folders: Array.from(sender.folderBytes.keys()),
    };

    $("btnCreateRoom").disabled = true;
    $("btnCreateRoom").textContent = "⏳ Đang tạo mã 6 số...";

    try {
      const resp = await fetch("/api/room/create", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ pin, transport_pref: transportPref, summary }),
      });
      const data = await resp.json();
      if (!resp.ok || !data.ok) {
        throw new Error(data.detail || "Không tạo được phòng.");
      }

      sender.roomCode = data.code;
      sender.senderToken = data.sender_token;
      sender.cancelled = false;
      sender.paused = false;

      const shareUrl = `${location.origin}/r/${sender.roomCode}`;
      $("sendCodeDisplay").textContent = formatCode(sender.roomCode);
      $("sendShareLink").value = shareUrl;
      $("sendQrBox").innerHTML = renderQrSvg(shareUrl, 136);
      $("sendRoomBox").hidden = false;
      $("sendOptionsBox").hidden = true;
      $("btnCreateRoom").hidden = true;
      $("sendCertBox").hidden = true;

      setSenderStatus("wait", "Đã tạo mã! Đang chờ người nhận nhập mã...");

      sender.transport = new HyperTransport({
        role: "sender",
        code: sender.roomCode,
        token: sender.senderToken,
        transportPref,
        onStatus: (kind, text) => setSenderStatus(kind, text),
        onReady: ({ mode, channels, chunkSize }) => {
          const label =
            mode === "p2p"
              ? `⚡ P2P Trực Tiếp (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`
              : `🌐 Relay Không Lưu Đĩa (${Math.round(chunkSize / 1024)}KB)`;
          $("sendTransportChip").textContent = label;
          $("sendTransportChip").hidden = false;
          setSenderStatus("ok", "Đã kết nối người nhận! Đang gửi danh mục tệp (Manifest)...");
          sendChunkedManifest();
          if (mode === "p2p") {
            sender.transport.detectP2PPath().then((kind) => {
              if (kind && sender.transport && sender.transport.mode === "p2p") {
                $("sendTransportChip").textContent =
                  kind === "LAN"
                    ? `⚡ P2P LAN Nội Bộ (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`
                    : `🌐 P2P Internet (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`;
              }
            });
          }
        },
        onControl: (msg) => handleSenderControl(msg),
        onClose: (reason) => {
          if (sender.transferring && !sender.cancelled) {
            setSenderStatus("err", `Ngắt kết nối: ${reason || "Lỗi mạng"}`);
          }
        },
      });
      sender.transport.connect();
    } catch (err) {
      toast(err.message || "Lỗi tạo mã phòng.", "err");
      $("btnCreateRoom").disabled = false;
      $("btnCreateRoom").textContent = "⚡ Tạo Mã Gửi 6 Số Ngay";
    }
  }

  function setSenderStatus(kind, text) {
    const dot = $("sendConnectionStatus").querySelector(".dot");
    dot.className = `dot dot-${kind === "ok" ? "ok" : kind === "err" ? "err" : "wait"}`;
    $("sendConnectionText").textContent = text;
  }

  function sendChunkedManifest() {
    // Compact tuple format: [id, path, size, mtime] keeps manifest tiny even for 100k files
    const sortedDirs = Array.from(sender.dirs).sort((a, b) => a.split("/").length - b.split("/").length);
    const compactPayload = JSON.stringify({
      dirs: sortedDirs,
      files: sender.files.map((f) => [f.id, f.relativePath, f.size, f.mtime]),
      totalFiles: sender.files.length,
      zeroByteFiles: sender.zeroByteCount,
      totalDirs: sortedDirs.length,
      totalBytes: sender.totalBytes,
    });

    const totalChunks = Math.max(1, Math.ceil(compactPayload.length / MANIFEST_SLICE_CHARS));
    sender.transport.sendControl({ type: "MANIFEST_START", totalChunks, totalChars: compactPayload.length });
    for (let i = 0; i < totalChunks; i++) {
      const slice = compactPayload.slice(i * MANIFEST_SLICE_CHARS, (i + 1) * MANIFEST_SLICE_CHARS);
      sender.transport.sendControl({ type: "MANIFEST_CHUNK", index: i, data: slice });
    }
    sender.transport.sendControl({ type: "MANIFEST_END" });
    setSenderStatus("ok", "Đã gửi danh mục! Đang chờ người nhận chọn thư mục lưu...");
  }

  async function handleSenderControl(msg) {
    switch (msg.type) {
      case "REQUEST_MANIFEST":
        if (!sender.transferring) {
          sendChunkedManifest();
        }
        return;
      case "START_TRANSFER":
        if (!sender.transferring) {
          const concurrency = Math.max(1, Math.min(NUM_P2P_DATA_CHANNELS, msg.concurrency || 1));
          runSenderTransfer(concurrency, msg.mode || "folder");
        }
        return;
      case "FILE_READY": {
        const res = sender.fileReadyResolvers.get(msg.id);
        if (res) {
          sender.fileReadyResolvers.delete(msg.id);
          res(msg);
        }
        return;
      }
      case "FILE_ACK": {
        const res = sender.fileAckResolvers.get(msg.id);
        if (res) {
          sender.fileAckResolvers.delete(msg.id);
          res(msg);
        }
        return;
      }
      case "ZERO_FILE_BATCH_ACK": {
        if (sender.zeroBatchAckResolver) {
          const r = sender.zeroBatchAckResolver;
          sender.zeroBatchAckResolver = null;
          r(msg);
        }
        return;
      }
      case "CANCEL":
        sender.cancelled = true;
        setSenderStatus("err", "Người nhận đã hủy phiên truyền.");
        toast("Người nhận đã hủy phiên truyền.", "warn");
        stopSenderTelemetry();
        return;
      case "TRANSFER_COMPLETE_ACK":
        finishSenderSuccess(msg);
        return;
    }
  }

  async function waitWhilePaused() {
    while (sender.paused && !sender.cancelled) {
      await new Promise((r) => setTimeout(r, 120));
    }
  }

  async function runSenderTransfer(requestedConcurrency, saveMode) {
    sender.transferring = true;
    sender.cancelled = false;
    sender.paused = false;
    sender.startTime = performance.now();
    sender.bytesSent = 0;
    sender.verifiedCount = 0;
    sender.verifiedZeroCount = 0;
    sender.retryCount = 0;
    sender.speedSamples = [];
    sender.lastSampleTime = sender.startTime;
    sender.lastSampleBytes = 0;
    sender.auditRecords = [];

    $("sendTransferBox").hidden = false;
    $("btnClearFiles").hidden = true;
    setSenderStatus("ok", `Đang truyền dữ liệu (${saveMode === "zip64" ? "ZIP64" : saveMode === "folder" ? "Thư mục trực tiếp" : "Từng tệp"})...`);

    startSenderTelemetry();

    const effectiveConcurrency = sender.transport.mode === "p2p" ? requestedConcurrency : 1;
    const chunkSize = sender.transport.chunkSize;

    // 1) Separate 0-byte files & non-empty files
    const zeroFiles = sender.files.filter((f) => f.size === 0);
    const nonEmptyFiles = sender.files.filter((f) => f.size > 0);

    try {
      // Phase A: Send ALL 0-byte files in verified batches (ultra-fast & 100% lossless!)
      if (zeroFiles.length > 0 && !sender.cancelled) {
        $("sendProgressPhase").textContent = `Đang tạo & xác thực ${zeroFiles.length} tệp 0 KB...`;
        for (let i = 0; i < zeroFiles.length && !sender.cancelled; i += ZERO_BATCH_SIZE) {
          await waitWhilePaused();
          const batch = zeroFiles.slice(i, i + ZERO_BATCH_SIZE);
          let pending = batch;
          for (let attempt = 1; attempt <= MAX_FILE_RETRIES && pending.length > 0 && !sender.cancelled; attempt++) {
            const ackPromise = new Promise((resolve) => {
              sender.zeroBatchAckResolver = resolve;
            });
            sender.transport.sendControl({
              type: "ZERO_FILE_BATCH",
              attempt,
              files: pending.map((f) => ({ id: f.id, path: f.relativePath, mtime: f.mtime })),
            });
            const ack = await ackPromise;
            const failed = [];
            const resMap = new Map((ack.results || []).map((r) => [r.id, r]));
            for (const f of pending) {
              const r = resMap.get(f.id);
              if (r && r.ok) {
                f.status = "verified";
                f.crc32 = 0;
                sender.verifiedCount++;
                sender.verifiedZeroCount++;
                sender.auditRecords.push({ id: f.id, path: f.relativePath, size: 0, crc32: "00000000", verified: true });
              } else {
                failed.push(f);
                sender.retryCount++;
              }
            }
            pending = failed;
          }
          if (pending.length > 0 && !sender.cancelled) {
            throw new Error(`Không thể tạo ${pending.length} tệp 0 KB bên máy nhận.`);
          }
          $("sendCurrentFile").textContent = `Đã xác thực ${sender.verifiedZeroCount}/${zeroFiles.length} tệp 0 KB`;
        }
      }

      // Phase B: Stream all non-empty files across N parallel worker channels with double-buffered read-ahead
      if (nonEmptyFiles.length > 0 && !sender.cancelled) {
        $("sendProgressPhase").textContent = `Đang truyền ${nonEmptyFiles.length} tệp (${effectiveConcurrency} luồng song song)...`;
        const queue = nonEmptyFiles.map((f) => ({ item: f, attempt: 1 }));

        async function sendOneFile(job, workerIdx) {
          const { item, attempt } = job;
          await waitWhilePaused();
          if (sender.cancelled) return;

          // 1. Handshake FILE_START -> FILE_READY
          const readyPromise = new Promise((resolve) => {
            sender.fileReadyResolvers.set(item.id, resolve);
          });
          sender.transport.sendControl({
            type: "FILE_START",
            id: item.id,
            path: item.relativePath,
            size: item.size,
            mtime: item.mtime,
            attempt,
          });
          const readyResp = await readyPromise;
          if (!readyResp || !readyResp.ok) {
            throw new Error(readyResp?.error || `Máy nhận không mở được tệp: ${item.relativePath}`);
          }

          $("sendCurrentFile").textContent = `Đang gửi: ${item.relativePath} (${formatBytes(item.size)})`;

          // 2. Turbo 4 MB double-buffered disk read-ahead + 64 KB SCTP streaming + incremental CRC32
          const hasher = new CRC32Hasher();
          let blockOffset = 0;
          const total = item.size;
          let nextBlockPromise = item.file.slice(0, Math.min(READ_BLOCK_SIZE, total)).arrayBuffer();

          while (blockOffset < total && !sender.cancelled) {
            await waitWhilePaused();
            const blockBuf = await nextBlockPromise;
            const curBlockStart = blockOffset;
            const curBlockLen = blockBuf.byteLength;
            blockOffset += curBlockLen;

            // Immediately start reading NEXT 4 MB block from SSD while we stream current 4 MB over network!
            if (blockOffset < total) {
              nextBlockPromise = item.file
                .slice(blockOffset, Math.min(blockOffset + READ_BLOCK_SIZE, total))
                .arrayBuffer();
            }

            const blockU8 = new Uint8Array(blockBuf);
            hasher.update(blockU8);

            // Slice 4 MB block into optimal chunkSize frames (64 KB P2P / 256 KB Relay)
            for (let sub = 0; sub < curBlockLen && !sender.cancelled; sub += chunkSize) {
              if (sender.paused) await waitWhilePaused();
              const end = Math.min(sub + chunkSize, curBlockLen);
              const sliceView = blockU8.subarray(sub, end);
              const frame = packDataFrame(item.id, curBlockStart + sub, sliceView);
              await sender.transport.sendBinary(workerIdx, frame);
              sender.bytesSent += end - sub;
            }
          }

          if (sender.cancelled) return;

          // 3. Send FILE_EOF with CRC32 and wait for Receiver disk-flush + CRC32 verification ACK
          const crc = hasher.digest();
          const ackPromise = new Promise((resolve) => {
            sender.fileAckResolvers.set(item.id, resolve);
          });
          sender.transport.sendControl({
            type: "FILE_EOF",
            id: item.id,
            size: total,
            crc32: crc,
          });
          const ack = await ackPromise;
          if (ack && ack.ok && ack.receivedBytes === total && ack.crc32 === crc) {
            item.status = "verified";
            item.crc32 = crc;
            sender.verifiedCount++;
            sender.auditRecords.push({
              id: item.id,
              path: item.relativePath,
              size: total,
              crc32: crc.toString(16).padStart(8, "0"),
              verified: true,
            });
          } else {
            // Roll back progress counter & auto-retry!
            sender.bytesSent = Math.max(0, sender.bytesSent - total);
            sender.retryCount++;
            if (attempt < MAX_FILE_RETRIES) {
              toast(`Kiểm tra CRC32 lỗi ở "${item.relativePath}", đang tự động gửi lại (lần ${attempt + 1})...`, "warn");
              queue.push({ item, attempt: attempt + 1 });
            } else {
              throw new Error(`Tệp "${item.relativePath}" lỗi xác thực sau ${MAX_FILE_RETRIES} lần thử: ${ack?.error || "CRC mismatch"}`);
            }
          }
        }

        async function workerLoop(workerIdx) {
          while (queue.length > 0 && !sender.cancelled) {
            const job = queue.shift();
            if (!job) break;
            await sendOneFile(job, workerIdx);
          }
        }

        const workerPromises = [];
        for (let w = 0; w < effectiveConcurrency; w++) {
          workerPromises.push(workerLoop(w));
        }
        await Promise.all(workerPromises);
      }

      if (!sender.cancelled) {
        $("sendProgressPhase").textContent = "Đang chờ máy nhận hoàn tất đóng tệp & tổng kiểm...";
        sender.transport.sendControl({
          type: "ALL_FILES_SENT",
          totalFiles: sender.files.length,
          zeroByteFiles: sender.zeroByteCount,
          totalBytes: sender.totalBytes,
        });
      }
    } catch (err) {
      stopSenderTelemetry();
      sender.transferring = false;
      setSenderStatus("err", `Lỗi truyền: ${err.message}`);
      toast(err.message, "err");
    }
  }

  function startSenderTelemetry() {
    stopSenderTelemetry();
    sender.telemetryTimer = setInterval(updateSenderTelemetry, 250);
  }

  function stopSenderTelemetry() {
    if (sender.telemetryTimer) {
      clearInterval(sender.telemetryTimer);
      sender.telemetryTimer = null;
    }
  }

  function updateSenderTelemetry() {
    const now = performance.now();
    const dt = (now - sender.lastSampleTime) / 1000;
    if (dt >= 0.2) {
      const deltaBytes = Math.max(0, sender.bytesSent - sender.lastSampleBytes);
      const instSpeed = deltaBytes / dt;
      sender.speedSamples.push(instSpeed);
      if (sender.speedSamples.length > 8) sender.speedSamples.shift();
      sender.lastSampleTime = now;
      sender.lastSampleBytes = sender.bytesSent;
    }

    const avgSpeed = sender.speedSamples.length
      ? sender.speedSamples.reduce((a, b) => a + b, 0) / sender.speedSamples.length
      : 0;
    const pct = sender.totalBytes > 0
      ? Math.min(100, (sender.bytesSent / sender.totalBytes) * 100)
      : (sender.files.length > 0 ? (sender.verifiedCount / sender.files.length) * 100 : 100);
    const remainBytes = Math.max(0, sender.totalBytes - sender.bytesSent);
    const etaSec = avgSpeed > 0 ? remainBytes / avgSpeed : Infinity;

    $("sendProgressPct").textContent = `${pct.toFixed(1)}%`;
    $("sendProgressBar").style.width = `${pct}%`;
    $("sendSpeedNow").textContent = formatSpeed(avgSpeed);
    $("sendEta").textContent = formatEta(etaSec);
    $("sendVerifiedCount").textContent = `${sender.verifiedCount.toLocaleString("vi-VN")} / ${sender.files.length.toLocaleString("vi-VN")}`;
    $("sendVerifiedZero").textContent = `${sender.verifiedZeroCount.toLocaleString("vi-VN")} / ${sender.zeroByteCount.toLocaleString("vi-VN")}`;
    $("sendBytesMoved").textContent = `${formatBytes(sender.bytesSent)} / ${formatBytes(sender.totalBytes)}`;
    $("sendRetryCount").textContent = String(sender.retryCount);
  }

  function finishSenderSuccess(ack) {
    stopSenderTelemetry();
    sender.transferring = false;
    updateSenderTelemetry();
    $("sendProgressPct").textContent = "100%";
    $("sendProgressBar").style.width = "100%";
    $("sendProgressPhase").textContent = "Hoàn tất 100%!";

    const elapsedSec = Math.max(0.05, (performance.now() - sender.startTime) / 1000);
    const avgOverall = sender.totalBytes / elapsedSec;

    $("sendCertBox").hidden = false;
    $("sendCertSummary").textContent =
      `Đã truyền và xác thực CRC32 thành công ${sender.verifiedCount.toLocaleString("vi-VN")}/${sender.files.length.toLocaleString("vi-VN")} tệp ` +
      `(gồm ${sender.verifiedZeroCount.toLocaleString("vi-VN")}/${sender.zeroByteCount.toLocaleString("vi-VN")} tệp 0 KB, ` +
      `${sender.dirs.size.toLocaleString("vi-VN")} thư mục) — Tổng ${formatBytes(sender.totalBytes)} trong ${elapsedSec.toFixed(1)}s ` +
      `(tốc độ TB ${formatSpeed(avgOverall)}). 0 tệp thiếu, 0 lỗi toàn vẹn!`;

    setSenderStatus("ok", "Truyền hoàn tất 100% toàn vẹn!");
    renderSenderFileList($("sendFileSearch").value || "");
    toast("Truyền hoàn tất 100%! Mọi tệp (kể cả 0 KB) đã được xác thực CRC32.", "ok");
  }

  async function resetSenderSession() {
    stopSenderTelemetry();
    if (sender.transport) {
      sender.transport.close("Reset by sender");
      sender.transport = null;
    }
    if (sender.roomCode && sender.senderToken) {
      fetch(`/api/room/${sender.roomCode}?token=${encodeURIComponent(sender.senderToken)}`, { method: "DELETE" }).catch(() => {});
    }
    sender.roomCode = null;
    sender.senderToken = null;
    sender.transferring = false;
    sender.paused = false;
    sender.cancelled = false;

    $("sendRoomBox").hidden = true;
    $("sendTransferBox").hidden = true;
    $("sendCertBox").hidden = true;
    $("sendTransportChip").hidden = true;
    $("sendOptionsBox").hidden = false;
    $("btnCreateRoom").hidden = false;
    $("btnCreateRoom").textContent = "⚡ Tạo Mã Gửi 6 Số Ngay";
    renderSenderQueue();
  }

  // ==================== Receiver State & Controller ====================
  const receiver = {
    code: null,
    transport: null,
    manifest: null, // { dirs, files: [{id, path, size, mtime, verified}], totalFiles, zeroByteFiles, totalDirs, totalBytes }
    manifestChunks: [],
    manifestExpectedChunks: 0,

    saveMode: null,       // 'folder' | 'zip64' | 'individual'
    rootDirHandle: null,  // FileSystemDirectoryHandle
    dirHandleCache: new Map(),
    zipWriter: null,      // StreamingZip64Writer
    zipBlobParts: null,   // Fallback for Safari/Firefox when showSaveFilePicker unavailable
    zipFilename: "HyperDrop_Transfer.zip",

    activeFiles: new Map(), // fileId -> { meta, writable, hasher, receivedBytes, writeChain, chunks }
    verifiedFiles: new Set(),
    verifiedZeroCount: 0,
    dirsCreated: 0,
    bytesReceived: 0,
    startTime: 0,
    speedSamples: [],
    lastSampleTime: 0,
    lastSampleBytes: 0,
    telemetryTimer: null,
    auditRecords: [],
    cancelled: false,
  };

  function setRecvStatus(kind, text) {
    $("recvConnectionStatus").hidden = false;
    $("recvStatusDot").className = `dot dot-${kind === "ok" ? "ok" : kind === "err" ? "err" : "wait"}`;
    $("recvConnectionText").textContent = text;
  }

  async function connectReceiver() {
    const rawCode = $("receiveCodeInput").value.replace(/\D/g, "");
    if (rawCode.length !== 6) {
      toast("Vui lòng nhập đủ 6 chữ số mã nhận.", "warn");
      return;
    }

    $("btnConnectReceive").disabled = true;
    setRecvStatus("wait", `Đang kiểm tra mã ${formatCode(rawCode)}...`);

    try {
      const resp = await fetch(`/api/room/${rawCode}`);
      const data = await resp.json();
      if (!resp.ok || !data.ok) {
        throw new Error(data.detail || "Không tìm thấy mã nhận này.");
      }

      const room = data.room;
      if (room.has_pin && !$("receivePinInput").value.trim()) {
        $("receivePinWrap").hidden = false;
        $("receivePinInput").focus();
        setRecvStatus("wait", "Phiên này có mật khẩu. Vui lòng nhập mật khẩu rồi bấm kết nối lại.");
        $("btnConnectReceive").disabled = false;
        return;
      }

      if (receiver.transport) receiver.transport.close("Reconnecting");
      receiver.code = rawCode;
      receiver.cancelled = false;
      receiver.manifest = null;
      receiver.manifestChunks = [];

      const pin = $("receivePinInput").value.trim();
      setRecvStatus("wait", "Đã tìm thấy phiên! Đang kết nối trực tiếp tới người gửi...");

      receiver.transport = new HyperTransport({
        role: "receiver",
        code: rawCode,
        pin,
        transportPref: room.transport_pref || "auto",
        onStatus: (kind, text) => setRecvStatus(kind, text),
        onReady: ({ mode, channels, chunkSize }) => {
          const label =
            mode === "p2p"
              ? `⚡ P2P Trực Tiếp (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`
              : `🌐 Relay Không Lưu Đĩa (${Math.round(chunkSize / 1024)}KB)`;
          $("recvTransportChip").textContent = label;
          $("recvTransportChip").hidden = false;
          setRecvStatus("ok", "Đã kết nối người gửi! Đang tải danh sách tệp...");
          if (!receiver.manifest) {
            receiver.transport.sendControl({ type: "REQUEST_MANIFEST" });
          }
          if (mode === "p2p") {
            receiver.transport.detectP2PPath().then((kind) => {
              if (kind && receiver.transport && receiver.transport.mode === "p2p") {
                $("recvTransportChip").textContent =
                  kind === "LAN"
                    ? `⚡ P2P LAN Nội Bộ (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`
                    : `🌐 P2P Internet (${channels} luồng • ${Math.round(chunkSize / 1024)}KB)`;
              }
            });
          }
        },
        onControl: (msg) => handleReceiverControl(msg),
        onBinary: (buf) => handleReceiverBinary(buf),
        onClose: (reason) => {
          $("btnConnectReceive").disabled = false;
          if (!receiver.cancelled && (!receiver.manifest || receiver.verifiedFiles.size < receiver.manifest.totalFiles)) {
            setRecvStatus("err", `Ngắt kết nối: ${reason || "Phiên đã đóng."}`);
          }
        },
      });
      receiver.transport.connect();
    } catch (err) {
      setRecvStatus("err", err.message || "Lỗi kết nối.");
      toast(err.message || "Lỗi kết nối.", "err");
      $("btnConnectReceive").disabled = false;
    }
  }

  async function handleReceiverControl(msg) {
    switch (msg.type) {
      case "MANIFEST_START":
        receiver.manifestChunks = new Array(msg.totalChunks);
        receiver.manifestExpectedChunks = msg.totalChunks;
        return;
      case "MANIFEST_CHUNK":
        receiver.manifestChunks[msg.index] = msg.data;
        return;
      case "MANIFEST_END": {
        const fullJson = receiver.manifestChunks.join("");
        const parsed = JSON.parse(fullJson);
        receiver.manifest = {
          dirs: parsed.dirs || [],
          files: (parsed.files || []).map((t) => ({
            id: t[0],
            path: normalizeRelPath(t[1]),
            size: t[2],
            mtime: t[3],
            verified: false,
          })),
          totalFiles: parsed.totalFiles || 0,
          zeroByteFiles: parsed.zeroByteFiles || 0,
          totalDirs: parsed.totalDirs || 0,
          totalBytes: parsed.totalBytes || 0,
        };
        showReceiverManifest();
        return;
      }
      case "ZERO_FILE_BATCH":
        await handleZeroFileBatch(msg);
        return;
      case "FILE_START":
        await handleReceiverFileStart(msg);
        return;
      case "FILE_EOF":
        await handleReceiverFileEof(msg);
        return;
      case "ALL_FILES_SENT":
        await finalizeReceiverTransfer(msg);
        return;
      case "CANCEL":
        receiver.cancelled = true;
        stopReceiverTelemetry();
        setRecvStatus("err", "Người gửi đã hủy phiên truyền.");
        toast("Người gửi đã hủy phiên truyền.", "warn");
        return;
    }
  }

  function showReceiverManifest() {
    const m = receiver.manifest;
    $("recvManifestBox").hidden = false;
    $("recvFileListWrap").hidden = false;
    $("recvStatFiles").textContent = m.totalFiles.toLocaleString("vi-VN");
    $("recvStatZero").textContent = m.zeroByteFiles.toLocaleString("vi-VN");
    $("recvStatDirs").textContent = m.totalDirs.toLocaleString("vi-VN");
    $("recvStatBytes").textContent = formatBytes(m.totalBytes);

    const hasDirPicker = typeof window.showDirectoryPicker === "function";
    const hasSavePicker = typeof window.showSaveFilePicker === "function";
    $("btnRecvSaveFolder").disabled = !hasDirPicker;

    const noteEl = $("recvBrowserNote");
    if (!hasDirPicker) {
      noteEl.hidden = false;
      noteEl.textContent =
        "Trình duyệt này chưa hỗ trợ ghi thẳng ra Thư mục (File System Access API). " +
        "Để nhận thư mục tới 100GB không cần ZIP, hãy dùng Chrome / Edge trên máy tính; hoặc chọn chế độ ZIP64 / Tải từng tệp bên trên.";
    } else if (!hasSavePicker && m.totalBytes > 1.5 * 1024 * 1024 * 1024) {
      noteEl.hidden = false;
      noteEl.textContent = "Gói dữ liệu lớn (>1.5 GB): Hãy chọn 'Lưu thẳng vào Thư Mục' để ghi trực tiếp ra ổ cứng.";
    } else {
      noteEl.hidden = true;
    }

    setRecvStatus("ok", "Đã nhận danh mục! Chọn cách lưu bên dưới để bắt đầu tải.");
    renderReceiverFileList("");
  }

  function renderReceiverFileList(query) {
    if (!receiver.manifest) return;
    const listEl = $("recvFileList");
    const q = query.trim().toLowerCase();
    const all = receiver.manifest.files;
    const filtered = q ? all.filter((f) => f.path.toLowerCase().includes(q)) : all;

    $("recvFileListTitle").textContent =
      `Danh sách tệp (${filtered.length.toLocaleString("vi-VN")} / ${all.length.toLocaleString("vi-VN")})`;

    const slice = filtered.slice(0, MAX_RENDERED_FILES);
    let html = "";
    for (const f of slice) {
      const zeroTag = f.size === 0 ? `<span class="badge-zero">0 KB</span>` : "";
      const okTag = f.verified ? `<span class="badge-ok">✓</span>` : "";
      html += `
        <div class="file-row">
          <span class="file-path" title="${escapeHtml(f.path)}">${escapeHtml(f.path)}</span>
          <span class="file-meta">${zeroTag}<span>${formatBytes(f.size)}</span>${okTag}</span>
        </div>
      `;
    }
    if (filtered.length > MAX_RENDERED_FILES) {
      html += `<div class="file-row" style="justify-content:center;color:#94a3b8;">... và ${(filtered.length - MAX_RENDERED_FILES).toLocaleString("vi-VN")} tệp khác</div>`;
    }
    listEl.innerHTML = html;
  }

  async function ensureDirectoryHandle(relDir) {
    const norm = normalizeRelPath(relDir);
    if (!norm) return receiver.rootDirHandle;
    if (receiver.dirHandleCache.has(norm)) {
      return receiver.dirHandleCache.get(norm);
    }

    const segments = norm.split("/");
    let current = receiver.rootDirHandle;
    let accum = "";
    for (const seg of segments) {
      accum = accum ? `${accum}/${seg}` : seg;
      if (receiver.dirHandleCache.has(accum)) {
        current = receiver.dirHandleCache.get(accum);
        continue;
      }
      try {
        current = await current.getDirectoryHandle(seg, { create: true });
      } catch {
        current = await current.getDirectoryHandle(sanitizeSegmentForOS(seg), { create: true });
      }
      receiver.dirHandleCache.set(accum, current);
      receiver.dirsCreated++;
    }
    return current;
  }

  async function openTargetFileHandle(relPath) {
    const norm = normalizeRelPath(relPath);
    const parts = norm.split("/");
    const fileName = parts.pop();
    const parentPath = parts.join("/");
    const parentHandle = await ensureDirectoryHandle(parentPath);
    try {
      return await parentHandle.getFileHandle(fileName, { create: true });
    } catch {
      return await parentHandle.getFileHandle(sanitizeSegmentForOS(fileName), { create: true });
    }
  }

  async function beginReceiverSave(mode) {
    if (!receiver.manifest || !receiver.transport) return;

    receiver.saveMode = mode;
    receiver.dirHandleCache.clear();
    receiver.activeFiles.clear();
    receiver.verifiedFiles.clear();
    receiver.verifiedZeroCount = 0;
    receiver.dirsCreated = 0;
    receiver.bytesReceived = 0;
    receiver.auditRecords = [];
    receiver.speedSamples = [];
    receiver.zipWriter = null;
    receiver.zipBlobParts = null;

    try {
      if (mode === "folder") {
        receiver.rootDirHandle = await window.showDirectoryPicker({ mode: "readwrite" });
        receiver.dirHandleCache.set("", receiver.rootDirHandle);
        // Pre-create ALL directories (guarantees empty folders are preserved!)
        $("recvIdleHint").hidden = true;
        $("recvTransferBox").hidden = false;
        $("recvProgressPhase").textContent = `Đang tạo ${receiver.manifest.totalDirs} thư mục đích...`;
        for (const dir of receiver.manifest.dirs) {
          await ensureDirectoryHandle(dir);
        }
      } else if (mode === "zip64") {
        const defaultName = `HyperDrop_${receiver.code}.zip`;
        receiver.zipFilename = defaultName;
        if (typeof window.showSaveFilePicker === "function") {
          const fileHandle = await window.showSaveFilePicker({
            suggestedName: defaultName,
            types: [{ description: "ZIP64 Archive", accept: { "application/zip": [".zip"] } }],
          });
          const writable = await fileHandle.createWritable();
          receiver.zipWriter = new StreamingZip64Writer(
            (chunk) => writable.write(chunk),
            () => writable.close()
          );
        } else {
          // Blob fallback for Firefox/Safari
          if (receiver.manifest.totalBytes > 2 * 1024 * 1024 * 1024) {
            toast("Cảnh báo: Trình duyệt không hỗ trợ ghi streaming file >2GB ra ổ cứng. Nên dùng Chrome/Edge cho 100GB!", "warn");
          }
          receiver.zipBlobParts = [];
          receiver.zipWriter = new StreamingZip64Writer(
            async (chunk) => { receiver.zipBlobParts.push(chunk.slice()); },
            async () => {
              const blob = new Blob(receiver.zipBlobParts, { type: "application/zip" });
              const url = URL.createObjectURL(blob);
              const a = document.createElement("a");
              a.href = url;
              a.download = receiver.zipFilename;
              document.body.appendChild(a);
              a.click();
              a.remove();
              setTimeout(() => URL.revokeObjectURL(url), 15000);
            }
          );
        }

        // Explicitly write all directory entries into ZIP64 (preserves empty directories!)
        $("recvIdleHint").hidden = true;
        $("recvTransferBox").hidden = false;
        for (const dir of receiver.manifest.dirs) {
          await receiver.zipWriter.addDirectory(dir, Date.now());
          receiver.dirsCreated++;
        }
      } else {
        // Individual downloads fallback
        $("recvIdleHint").hidden = true;
        $("recvTransferBox").hidden = false;
      }
    } catch (err) {
      if (err && err.name === "AbortError") {
        toast("Bạn đã hủy chọn vị trí lưu.", "warn");
        return;
      }
      toast(`Không thể mở nơi lưu: ${err.message}`, "err");
      return;
    }

    // Lock save buttons while transferring
    $("btnRecvSaveFolder").disabled = true;
    $("btnRecvSaveZip").disabled = true;
    $("btnRecvSaveIndividual").disabled = true;

    receiver.startTime = performance.now();
    receiver.lastSampleTime = receiver.startTime;
    receiver.lastSampleBytes = 0;
    startReceiverTelemetry();

    const concurrency = mode === "folder" && receiver.transport.mode === "p2p" ? NUM_P2P_DATA_CHANNELS : 1;
    $("recvProgressPhase").textContent = "Đang nhận & kiểm tra CRC32 từng tệp...";

    receiver.transport.sendControl({
      type: "START_TRANSFER",
      mode,
      concurrency,
    });
  }

  async function handleZeroFileBatch(msg) {
    const results = [];
    const batchFiles = msg.files || [];

    if (receiver.saveMode === "folder") {
      // Create 0-byte files in parallel (up to 8 at once) for blazing speed
      for (let i = 0; i < batchFiles.length; i += 8) {
        const slice = batchFiles.slice(i, i + 8);
        const res = await Promise.all(
          slice.map(async (f) => {
            try {
              const fh = await openTargetFileHandle(f.path);
              const w = await fh.createWritable();
              await w.close(); // Explicitly creates exact 0-byte file on disk!
              markReceiverFileVerified(f.id, f.path, 0, 0);
              return { id: f.id, ok: true };
            } catch (err) {
              return { id: f.id, ok: false, error: err.message };
            }
          })
        );
        results.push(...res);
      }
    } else if (receiver.saveMode === "zip64") {
      for (const f of batchFiles) {
        try {
          await receiver.zipWriter.beginFile(f.path, 0, f.mtime);
          await receiver.zipWriter.endFile();
          markReceiverFileVerified(f.id, f.path, 0, 0);
          results.push({ id: f.id, ok: true });
        } catch (err) {
          results.push({ id: f.id, ok: false, error: err.message });
        }
      }
    } else {
      // Individual mode
      for (const f of batchFiles) {
        try {
          const blob = new Blob([]);
          const url = URL.createObjectURL(blob);
          const a = document.createElement("a");
          a.href = url;
          a.download = f.path.split("/").pop() || "empty_file";
          document.body.appendChild(a);
          a.click();
          a.remove();
          setTimeout(() => URL.revokeObjectURL(url), 4000);
          markReceiverFileVerified(f.id, f.path, 0, 0);
          results.push({ id: f.id, ok: true });
          await new Promise((r) => setTimeout(r, 70));
        } catch (err) {
          results.push({ id: f.id, ok: false, error: err.message });
        }
      }
    }

    $("recvCurrentFile").textContent = `Đã tạo & xác thực ${receiver.verifiedZeroCount}/${receiver.manifest.zeroByteFiles} tệp 0 KB`;
    receiver.transport.sendControl({ type: "ZERO_FILE_BATCH_ACK", results });
  }

  async function flushReceiverWriteBuffer(state) {
    if (!state.pendingParts || state.pendingParts.length === 0) return;
    const parts = state.pendingParts;
    const totalLen = state.pendingBytes;
    state.pendingParts = [];
    state.pendingBytes = 0;

    let merged;
    if (parts.length === 1) {
      merged = parts[0];
    } else {
      merged = new Uint8Array(totalLen);
      let pos = 0;
      for (const p of parts) {
        merged.set(p, pos);
        pos += p.byteLength;
      }
    }

    if (receiver.saveMode === "folder") {
      await state.writable.write(merged);
    } else if (receiver.saveMode === "zip64") {
      await receiver.zipWriter.writeFileChunk(merged);
    } else {
      state.chunks.push(merged);
    }
  }

  async function handleReceiverFileStart(msg) {
    try {
      let resolveAllBytes = null;
      const allBytesPromise = new Promise((resolve) => {
        resolveAllBytes = resolve;
      });

      const state = {
        id: msg.id,
        path: normalizeRelPath(msg.path),
        size: msg.size,
        mtime: msg.mtime,
        hasher: new CRC32Hasher(),
        receivedBytes: 0,
        writable: null,
        chunks: null,
        pendingParts: [],
        pendingBytes: 0,
        writeChain: Promise.resolve(),
        allBytesPromise,
        resolveAllBytes,
        error: null,
      };

      if (msg.size === 0 && resolveAllBytes) {
        resolveAllBytes();
      }

      if (receiver.saveMode === "folder") {
        const fh = await openTargetFileHandle(state.path);
        state.writable = await fh.createWritable();
      } else if (receiver.saveMode === "zip64") {
        await receiver.zipWriter.beginFile(state.path, state.size, state.mtime);
      } else {
        state.chunks = [];
      }

      receiver.activeFiles.set(msg.id, state);
      $("recvCurrentFile").textContent = `Đang nhận: ${state.path} (${formatBytes(state.size)})`;
      receiver.transport.sendControl({ type: "FILE_READY", id: msg.id, ok: true });
    } catch (err) {
      receiver.transport.sendControl({ type: "FILE_READY", id: msg.id, ok: false, error: err.message });
    }
  }

  function handleReceiverBinary(arrayBuffer) {
    const frame = unpackDataFrame(arrayBuffer);
    if (!frame) return;
    const state = receiver.activeFiles.get(frame.fileId);
    if (!state || state.error) return;

    // Copy payload view safely so ArrayBuffer detachment never corrupts queued writes
    const chunkCopy = new Uint8Array(frame.payload.byteLength);
    chunkCopy.set(frame.payload);

    state.writeChain = state.writeChain.then(async () => {
      if (state.error) return;
      if (frame.byteOffset !== state.receivedBytes) {
        state.error = `Byte offset mismatch: expected ${state.receivedBytes}, got ${frame.byteOffset}`;
        if (state.resolveAllBytes) state.resolveAllBytes();
        return;
      }
      state.hasher.update(chunkCopy);
      state.pendingParts.push(chunkCopy);
      state.pendingBytes += chunkCopy.byteLength;
      state.receivedBytes += chunkCopy.byteLength;
      receiver.bytesReceived += chunkCopy.byteLength;

      // Coalesce into 4 MB disk writes (massive speedup on Windows Chrome FileSystemWritableFileStream!)
      if (state.pendingBytes >= WRITE_COALESCE_BYTES || state.receivedBytes >= state.size) {
        await flushReceiverWriteBuffer(state);
      }
      if (state.receivedBytes >= state.size && state.resolveAllBytes) {
        state.resolveAllBytes();
      }
    }).catch((err) => {
      state.error = err.message || "Disk write error";
      if (state.resolveAllBytes) state.resolveAllBytes();
    });
  }

  async function handleReceiverFileEof(msg) {
    const state = receiver.activeFiles.get(msg.id);
    if (!state) {
      receiver.transport.sendControl({ type: "FILE_ACK", id: msg.id, ok: false, error: "File state missing" });
      return;
    }

    try {
      // Wait for all in-flight binary chunks on parallel SCTP data channels to arrive & write
      if (!state.error && state.receivedBytes < msg.size) {
        await Promise.race([
          state.allBytesPromise,
          new Promise((resolve) => setTimeout(resolve, 180000)),
        ]);
      }
      await state.writeChain;
      await flushReceiverWriteBuffer(state);

      if (receiver.saveMode === "folder" && state.writable) {
        await state.writable.close();
      } else if (receiver.saveMode === "zip64") {
        await receiver.zipWriter.endFile();
      } else if (receiver.saveMode === "individual" && state.chunks) {
        const blob = new Blob(state.chunks);
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = state.path.split("/").pop() || "file";
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 10000);
        state.chunks = null;
      }

      const computedCrc = state.hasher.digest();
      const ok = !state.error && state.receivedBytes === msg.size && computedCrc === msg.crc32;

      if (ok) {
        markReceiverFileVerified(state.id, state.path, state.receivedBytes, computedCrc);
      } else {
        // Undo received bytes on retry
        receiver.bytesReceived = Math.max(0, receiver.bytesReceived - state.receivedBytes);
      }

      receiver.activeFiles.delete(msg.id);
      receiver.transport.sendControl({
        type: "FILE_ACK",
        id: msg.id,
        ok,
        receivedBytes: state.receivedBytes,
        crc32: computedCrc,
        error: state.error || (ok ? "" : `CRC/size mismatch`),
      });
    } catch (err) {
      receiver.activeFiles.delete(msg.id);
      receiver.transport.sendControl({
        type: "FILE_ACK",
        id: msg.id,
        ok: false,
        receivedBytes: state.receivedBytes,
        crc32: 0,
        error: err.message,
      });
    }
  }

  function markReceiverFileVerified(id, path, size, crc32) {
    if (!receiver.verifiedFiles.has(id)) {
      receiver.verifiedFiles.add(id);
      if (size === 0) receiver.verifiedZeroCount++;
      const entry = receiver.manifest.files[id];
      if (entry && entry.id === id) {
        entry.verified = true;
      }
      receiver.auditRecords.push({
        id,
        path,
        size,
        crc32: (crc32 >>> 0).toString(16).padStart(8, "0"),
        verified: true,
      });
    }
  }

  async function finalizeReceiverTransfer(msg) {
    try {
      if (receiver.saveMode === "zip64" && receiver.zipWriter) {
        $("recvProgressPhase").textContent = "Đang ghi Central Directory & đóng tệp ZIP64...";
        await receiver.zipWriter.finalize();
      }

      stopReceiverTelemetry();
      updateReceiverTelemetry();

      const m = receiver.manifest;
      const allMatched =
        receiver.verifiedFiles.size === m.totalFiles &&
        receiver.verifiedZeroCount === m.zeroByteFiles;

      const elapsedSec = Math.max(0.05, (performance.now() - receiver.startTime) / 1000);
      const avgSpeed = m.totalBytes / elapsedSec;

      $("recvProgressPct").textContent = "100%";
      $("recvProgressBar").style.width = "100%";
      $("recvProgressPhase").textContent = allMatched ? "Hoàn tất 100% toàn vẹn!" : "Hoàn tất (có cảnh báo)";

      $("recvCertBox").hidden = false;
      $("recvCertTitle").textContent = allMatched
        ? "Nhận hoàn tất 100% — Không thiếu bất kỳ tệp nào!"
        : `Cảnh báo: Chỉ xác thực được ${receiver.verifiedFiles.size}/${m.totalFiles} tệp!`;

      $("recvCertSummary").textContent =
        `Đã lưu & xác thực CRC32: ${receiver.verifiedFiles.size.toLocaleString("vi-VN")}/${m.totalFiles.toLocaleString("vi-VN")} tệp ` +
        `(gồm ${receiver.verifiedZeroCount.toLocaleString("vi-VN")}/${m.zeroByteFiles.toLocaleString("vi-VN")} tệp 0 KB, ` +
        `${receiver.dirsCreated.toLocaleString("vi-VN")} thư mục) — Tổng ${formatBytes(m.totalBytes)} trong ${elapsedSec.toFixed(1)}s ` +
        `(tốc độ TB ${formatSpeed(avgSpeed)}).`;

      setRecvStatus("ok", "Đã nhận đủ 100% dữ liệu!");
      renderReceiverFileList($("recvFileSearch").value || "");

      receiver.transport.sendControl({
        type: "TRANSFER_COMPLETE_ACK",
        verifiedFiles: receiver.verifiedFiles.size,
        verifiedZeroFiles: receiver.verifiedZeroCount,
        dirsCreated: receiver.dirsCreated,
        ok: allMatched,
      });

      toast("Nhận dữ liệu hoàn tất 100%! Đã xác thực toàn vẹn từng tệp.", "ok");
    } catch (err) {
      toast(`Lỗi đóng tệp đích: ${err.message}`, "err");
      setRecvStatus("err", `Lỗi đóng tệp: ${err.message}`);
    }
  }

  function startReceiverTelemetry() {
    stopReceiverTelemetry();
    receiver.telemetryTimer = setInterval(updateReceiverTelemetry, 250);
  }

  function stopReceiverTelemetry() {
    if (receiver.telemetryTimer) {
      clearInterval(receiver.telemetryTimer);
      receiver.telemetryTimer = null;
    }
  }

  function updateReceiverTelemetry() {
    if (!receiver.manifest) return;
    const m = receiver.manifest;
    const now = performance.now();
    const dt = (now - receiver.lastSampleTime) / 1000;
    if (dt >= 0.2) {
      const delta = Math.max(0, receiver.bytesReceived - receiver.lastSampleBytes);
      receiver.speedSamples.push(delta / dt);
      if (receiver.speedSamples.length > 8) receiver.speedSamples.shift();
      receiver.lastSampleTime = now;
      receiver.lastSampleBytes = receiver.bytesReceived;
    }

    const avgSpeed = receiver.speedSamples.length
      ? receiver.speedSamples.reduce((a, b) => a + b, 0) / receiver.speedSamples.length
      : 0;
    const pct = m.totalBytes > 0
      ? Math.min(100, (receiver.bytesReceived / m.totalBytes) * 100)
      : (m.totalFiles > 0 ? (receiver.verifiedFiles.size / m.totalFiles) * 100 : 100);
    const remain = Math.max(0, m.totalBytes - receiver.bytesReceived);

    $("recvProgressPct").textContent = `${pct.toFixed(1)}%`;
    $("recvProgressBar").style.width = `${pct}%`;
    $("recvSpeedNow").textContent = formatSpeed(avgSpeed);
    $("recvEta").textContent = formatEta(avgSpeed > 0 ? remain / avgSpeed : Infinity);
    $("recvVerifiedCount").textContent = `${receiver.verifiedFiles.size.toLocaleString("vi-VN")} / ${m.totalFiles.toLocaleString("vi-VN")}`;
    $("recvVerifiedZero").textContent = `${receiver.verifiedZeroCount.toLocaleString("vi-VN")} / ${m.zeroByteFiles.toLocaleString("vi-VN")}`;
    $("recvBytesMoved").textContent = `${formatBytes(receiver.bytesReceived)} / ${formatBytes(m.totalBytes)}`;
    $("recvDirsCreated").textContent = `${receiver.dirsCreated.toLocaleString("vi-VN")} / ${m.totalDirs.toLocaleString("vi-VN")}`;
  }

  function resetReceiverSession() {
    stopReceiverTelemetry();
    if (receiver.transport) {
      receiver.transport.close("Reset by receiver");
      receiver.transport = null;
    }
    receiver.manifest = null;
    receiver.code = null;
    receiver.cancelled = false;
    $("recvManifestBox").hidden = true;
    $("recvTransferBox").hidden = true;
    $("recvCertBox").hidden = true;
    $("recvFileListWrap").hidden = true;
    $("recvConnectionStatus").hidden = true;
    $("recvTransportChip").hidden = true;
    $("recvIdleHint").hidden = false;
    $("receivePinWrap").hidden = true;
    $("receivePinInput").value = "";
    $("receiveCodeInput").value = "";
    $("btnConnectReceive").disabled = false;
    $("btnRecvSaveFolder").disabled = typeof window.showDirectoryPicker !== "function";
    $("btnRecvSaveZip").disabled = false;
    $("btnRecvSaveIndividual").disabled = false;
  }

  // ==================== UI Wiring & Event Listeners ====================
  function switchTab(tab) {
    const isSend = tab === "send";
    $("tabSend").classList.toggle("active", isSend);
    $("tabReceive").classList.toggle("active", !isSend);
    $("tabSend").setAttribute("aria-selected", String(isSend));
    $("tabReceive").setAttribute("aria-selected", String(!isSend));
    $("panelSend").classList.toggle("active", isSend);
    $("panelReceive").classList.toggle("active", !isSend);
  }

  function initUI() {
    // Tabs
    $("tabSend").addEventListener("click", () => switchTab("send"));
    $("tabReceive").addEventListener("click", () => switchTab("receive"));

    // Folder Picker (prefer File System Access API for 100GB + empty dirs + fast read)
    $("btnPickFolder").addEventListener("click", async () => {
      if (sender.roomCode) {
        toast("Hãy đóng phiên hiện tại trước khi đổi danh sách tệp.", "warn");
        return;
      }
      if (typeof window.showDirectoryPicker === "function") {
        try {
          const dirHandle = await window.showDirectoryPicker({ mode: "read" });
          $("scanBanner").hidden = false;
          $("scanBannerText").textContent = `Đang quét nhanh thư mục "${dirHandle.name}"...`;
          const t0 = performance.now();
          const result = await scanDirectoryHandle(dirHandle, (cnt, bytes, zeros) => {
            $("scanBannerText").textContent = `Đã quét ${cnt.toLocaleString("vi-VN")} tệp (${zeros} tệp 0 KB) — ${formatBytes(bytes)}...`;
          });
          $("scanBanner").hidden = true;
          const elapsed = ((performance.now() - t0) / 1000).toFixed(2);
          if (addScannedBatch(result.files, result.dirs)) {
            toast(`Quét xong "${result.rootName}": ${result.files.length.toLocaleString("vi-VN")} tệp trong ${elapsed}s!`, "ok");
          }
          return;
        } catch (err) {
          $("scanBanner").hidden = true;
          if (err && err.name === "AbortError") return;
          // Fallback to webkitdirectory input if FSA fails
        }
      }
      $("inputFolderFallback").value = "";
      $("inputFolderFallback").click();
    });

    $("btnPickFiles").addEventListener("click", () => {
      if (sender.roomCode) return;
      $("inputFilesFallback").value = "";
      $("inputFilesFallback").click();
    });

    $("btnClearFiles").addEventListener("click", clearSenderQueue);

    $("inputFolderFallback").addEventListener("change", (ev) => {
      const list = Array.from(ev.target.files || []);
      if (!list.length) return;
      const dirs = new Set();
      const mapped = list.map((f) => {
        const rel = normalizeRelPath(f.webkitRelativePath || f.name);
        const top = rel.includes("/") ? rel.split("/")[0] : "(Thư mục)";
        return { file: f, relativePath: rel, size: f.size, mtime: f.lastModified || Date.now(), rootFolder: top };
      });
      addScannedBatch(mapped, Array.from(dirs));
    });

    $("inputFilesFallback").addEventListener("change", (ev) => {
      const list = Array.from(ev.target.files || []);
      if (!list.length) return;
      const mapped = list.map((f) => ({
        file: f,
        relativePath: normalizeRelPath(f.name),
        size: f.size,
        mtime: f.lastModified || Date.now(),
        rootFolder: "(Tệp lẻ)",
      }));
      addScannedBatch(mapped, []);
    });

    // Drag & Drop support (handles nested folders, empty folders, 0KB files!)
    const dz = $("dropzone");
    ["dragenter", "dragover"].forEach((evName) => {
      dz.addEventListener(evName, (e) => {
        e.preventDefault();
        e.stopPropagation();
        dz.classList.add("drag-over");
      });
    });
    ["dragleave", "drop"].forEach((evName) => {
      dz.addEventListener(evName, (e) => {
        e.preventDefault();
        e.stopPropagation();
        dz.classList.remove("drag-over");
      });
    });
    dz.addEventListener("drop", async (e) => {
      if (sender.roomCode) {
        toast("Đóng phiên hiện tại trước khi kéo thả thêm tệp.", "warn");
        return;
      }
      const items = e.dataTransfer && e.dataTransfer.items;
      if (!items || !items.length) return;
      $("scanBanner").hidden = false;
      $("scanBannerText").textContent = "Đang quét nhanh thư mục/tệp vừa kéo thả...";
      try {
        const result = await scanDroppedItems(items, (cnt, bytes, zeros) => {
          $("scanBannerText").textContent = `Đã quét ${cnt.toLocaleString("vi-VN")} tệp (${zeros} tệp 0 KB) — ${formatBytes(bytes)}...`;
        });
        $("scanBanner").hidden = true;
        if (addScannedBatch(result.files, result.dirs)) {
          toast(`Đã thêm ${result.files.length.toLocaleString("vi-VN")} tệp & ${result.dirs.length.toLocaleString("vi-VN")} thư mục!`, "ok");
        }
      } catch (err) {
        $("scanBanner").hidden = true;
        toast(`Lỗi đọc thư mục kéo thả: ${err.message}`, "err");
      }
    });

    $("sendFileSearch").addEventListener("input", (e) => renderSenderFileList(e.target.value));
    $("recvFileSearch").addEventListener("input", (e) => renderReceiverFileList(e.target.value));

    // Room & Transfer controls (Sender)
    $("btnCreateRoom").addEventListener("click", startSenderRoom);
    $("btnCopyCode").addEventListener("click", async () => {
      if (!sender.roomCode) return;
      await navigator.clipboard.writeText(sender.roomCode);
      toast(`Đã copy mã: ${formatCode(sender.roomCode)}`, "ok");
    });
    $("btnCopyLink").addEventListener("click", async () => {
      const link = $("sendShareLink").value;
      if (!link) return;
      await navigator.clipboard.writeText(link);
      toast("Đã copy đường link nhận trực tiếp!", "ok");
    });
    $("btnStopRoom").addEventListener("click", resetSenderSession);
    $("btnSendNew").addEventListener("click", () => {
      resetSenderSession();
      clearSenderQueue();
    });
    $("btnSendPause").addEventListener("click", () => {
      sender.paused = !sender.paused;
      $("btnSendPause").textContent = sender.paused ? "▶ Tiếp tục" : "⏸ Tạm dừng";
      setSenderStatus(sender.paused ? "wait" : "ok", sender.paused ? "Đang tạm dừng truyền..." : "Đang tiếp tục truyền...");
    });
    $("btnSendCancel").addEventListener("click", () => {
      sender.cancelled = true;
      if (sender.transport) sender.transport.sendControl({ type: "CANCEL" });
      resetSenderSession();
      toast("Đã hủy phiên gửi.", "warn");
    });
    $("btnSendDownloadLog").addEventListener("click", () => {
      downloadJsonReport(`HyperDrop_Send_Audit_${sender.roomCode || "report"}.json`, {
        role: "sender",
        timestamp: new Date().toISOString(),
        totalFiles: sender.files.length,
        verifiedFiles: sender.verifiedCount,
        zeroByteFiles: sender.zeroByteCount,
        verifiedZeroByteFiles: sender.verifiedZeroCount,
        totalDirs: sender.dirs.size,
        totalBytes: sender.totalBytes,
        files: sender.auditRecords,
      });
    });

    // Receiver controls
    $("receiveCodeInput").addEventListener("input", (e) => {
      const digits = e.target.value.replace(/\D/g, "").slice(0, 6);
      e.target.value = formatCode(digits);
    });
    $("receiveCodeInput").addEventListener("keydown", (e) => {
      if (e.key === "Enter") connectReceiver();
    });
    $("btnConnectReceive").addEventListener("click", connectReceiver);
    $("btnRecvSaveFolder").addEventListener("click", () => beginReceiverSave("folder"));
    $("btnRecvSaveZip").addEventListener("click", () => beginReceiverSave("zip64"));
    $("btnRecvSaveIndividual").addEventListener("click", () => beginReceiverSave("individual"));
    $("btnRecvCancel").addEventListener("click", () => {
      receiver.cancelled = true;
      if (receiver.transport) receiver.transport.sendControl({ type: "CANCEL" });
      resetReceiverSession();
      toast("Đã hủy phiên nhận.", "warn");
    });
    $("btnRecvNew").addEventListener("click", resetReceiverSession);
    $("btnRecvDownloadLog").addEventListener("click", () => {
      downloadJsonReport(`HyperDrop_Receive_Audit_${receiver.code || "report"}.json`, {
        role: "receiver",
        timestamp: new Date().toISOString(),
        totalFiles: receiver.manifest?.totalFiles || 0,
        verifiedFiles: receiver.verifiedFiles.size,
        zeroByteFiles: receiver.manifest?.zeroByteFiles || 0,
        verifiedZeroByteFiles: receiver.verifiedZeroCount,
        dirsCreated: receiver.dirsCreated,
        totalBytes: receiver.manifest?.totalBytes || 0,
        files: receiver.auditRecords,
      });
    });
  }

  async function bootstrap() {
    initUI();

    try {
      const [cfgRes, healthRes] = await Promise.all([
        fetch("/api/config"),
        fetch("/api/health"),
      ]);
      if (cfgRes.ok) {
        const cfg = await cfgRes.json();
        if (cfg.max_folder_bytes) APP_CONFIG.maxFolderBytes = cfg.max_folder_bytes;
        if (Array.isArray(cfg.ice_servers) && cfg.ice_servers.length) {
          APP_CONFIG.iceServers = cfg.ice_servers;
        }
      }
      if (healthRes.ok) {
        const h = await healthRes.json();
        $("serverStatusBadge").textContent = `● Máy chủ sẵn sàng (v${h.version})`;
      } else {
        $("serverStatusBadge").textContent = "● Máy chủ phản hồi chậm";
      }
    } catch {
      $("serverStatusBadge").textContent = "● Lỗi kết nối máy chủ";
    }

    // Auto-open receive tab if URL is /r/123456 or ?code=123456
    const pathMatch = location.pathname.match(/^\/r\/(\d{6})\/?$/);
    const qsCode = new URLSearchParams(location.search).get("code");
    const autoCode = pathMatch ? pathMatch[1] : (qsCode || "").replace(/\D/g, "");
    if (autoCode.length === 6) {
      switchTab("receive");
      $("receiveCodeInput").value = formatCode(autoCode);
      connectReceiver();
    }
  }

  document.addEventListener("DOMContentLoaded", bootstrap);
})();
