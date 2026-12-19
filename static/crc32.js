/**
 * Ultra-fast table-driven IEEE 802.3 CRC32 (matches Python zlib.crc32 / ZIP CRC32).
 * Handles 0-byte inputs cleanly (digest === 0).
 */
(function (root) {
  const CRC_TABLE = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) {
      c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
    }
    CRC_TABLE[i] = c >>> 0;
  }

  class CRC32Hasher {
    constructor() {
      this._crc = 0xffffffff;
    }

    update(chunk) {
      if (!chunk || chunk.byteLength === 0) return this;
      const bytes = chunk instanceof Uint8Array
        ? chunk
        : new Uint8Array(chunk.buffer || chunk, chunk.byteOffset || 0, chunk.byteLength);
      let crc = this._crc;
      const len = bytes.length;
      for (let i = 0; i < len; i++) {
        crc = CRC_TABLE[(crc ^ bytes[i]) & 0xff] ^ (crc >>> 8);
      }
      this._crc = crc;
      return this;
    }

    digest() {
      return (this._crc ^ 0xffffffff) >>> 0;
    }

    digestHex() {
      return this.digest().toString(16).padStart(8, "0");
    }
  }

  function crc32Bytes(chunk) {
    return new CRC32Hasher().update(chunk).digest();
  }

  root.HyperCRC32 = { CRC32Hasher, crc32Bytes };
  if (typeof module !== "undefined" && module.exports) {
    module.exports = root.HyperCRC32;
  }
})(typeof window !== "undefined" ? window : globalThis);
