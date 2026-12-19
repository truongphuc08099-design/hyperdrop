/**
 * HyperDrop Streaming ZIP64 Writer (Store Mode = 0, Zero RAM Overflow, 100GB+ Ready)
 *
 * Guarantees:
 * - Preserves full UTF-8 paths (Vietnamese/Unicode safe via flag bit 11 = 0x0800)
 * - Explicitly writes 0-byte files AND empty directory entries
 * - Streams directly to a WritableStream / FileSystemWritableFileStream (or chunk callback)
 * - Uses standard ZIP64 headers/descriptors when files >= 4 GiB, archive >= 4 GiB, or entries >= 65535
 * - Fully compatible with Windows Explorer, 7-Zip, WinRAR, macOS Archive Utility, and Python zipfile
 */
(function (root) {
  const MAX_UINT32 = 0xffffffff;
  const MAX_UINT16 = 0xffff;
  const textEncoder = new TextEncoder();

  function dateToDos(mtimeMs) {
    const d = mtimeMs ? new Date(mtimeMs) : new Date();
    const year = Math.max(1980, Math.min(2107, d.getFullYear()));
    const dosDate = ((year - 1980) << 9) | ((d.getMonth() + 1) << 5) | d.getDate();
    const dosTime = (d.getHours() << 11) | (d.getMinutes() << 5) | (d.getSeconds() >> 1);
    return { dosDate, dosTime };
  }

  function normalizeZipPath(path, isDir) {
    let clean = String(path || "")
      .replace(/\\/g, "/")
      .replace(/^\/+/, "")
      .replace(/\/+/g, "/");
    // Strip any traversal segments safely
    const parts = clean.split("/").filter((p) => p && p !== "." && p !== "..");
    clean = parts.join("/");
    if (isDir && clean && !clean.endsWith("/")) {
      clean += "/";
    }
    return clean;
  }

  class StreamingZip64Writer {
    /**
     * @param {Function} writeChunkFn async (Uint8Array) => void
     * @param {Function} closeFn async () => void
     */
    constructor(writeChunkFn, closeFn) {
      this._writeChunk = writeChunkFn;
      this._close = closeFn || (async () => {});
      this._offset = 0n;
      this._entries = [];
      this._activeEntry = null;
      this._usedZip64 = false;
      this._closed = false;
    }

    async _emit(u8) {
      if (u8.byteLength === 0) return;
      await this._writeChunk(u8);
      this._offset += BigInt(u8.byteLength);
    }

    /**
     * Write an empty directory entry (explicitly preserved!)
     */
    async addDirectory(dirPath, mtimeMs) {
      if (this._activeEntry) {
        throw new Error("Cannot add directory while a file entry is still open.");
      }
      const norm = normalizeZipPath(dirPath, true);
      if (!norm) return;
      const nameBytes = textEncoder.encode(norm);
      const { dosDate, dosTime } = dateToDos(mtimeMs);
      const localHeaderOffset = this._offset;

      const header = new Uint8Array(30 + nameBytes.length);
      const dv = new DataView(header.buffer);
      dv.setUint32(0, 0x04034b50, true); // Local file header signature
      dv.setUint16(4, 20, true);         // Version needed 2.0
      dv.setUint16(6, 0x0800, true);     // UTF-8 flag only (known 0 size/crc)
      dv.setUint16(8, 0, true);          // Store (no compression)
      dv.setUint16(10, dosTime, true);
      dv.setUint16(12, dosDate, true);
      dv.setUint32(14, 0, true);         // CRC32 = 0
      dv.setUint32(18, 0, true);         // Comp size = 0
      dv.setUint32(22, 0, true);         // Uncomp size = 0
      dv.setUint16(26, nameBytes.length, true);
      dv.setUint16(28, 0, true);         // Extra length
      header.set(nameBytes, 30);

      await this._emit(header);

      this._entries.push({
        nameBytes,
        dosDate,
        dosTime,
        flags: 0x0800,
        crc32: 0,
        size: 0n,
        localHeaderOffset,
        isDir: true,
        needsZip64Size: false,
      });
    }

    /**
     * Begin a file entry (works identically for 0-byte files AND >4GB files!)
     */
    async beginFile(filePath, expectedSize, mtimeMs) {
      if (this._activeEntry) {
        throw new Error("Previous file entry was not finalized.");
      }
      const norm = normalizeZipPath(filePath, false);
      if (!norm) {
        throw new Error("Empty file path.");
      }
      const sizeBig = BigInt(expectedSize || 0);
      const nameBytes = textEncoder.encode(norm);
      const { dosDate, dosTime } = dateToDos(mtimeMs);
      const localHeaderOffset = this._offset;

      const isZeroByte = sizeBig === 0n;
      const needsZip64Size = sizeBig >= BigInt(MAX_UINT32);
      if (needsZip64Size) {
        this._usedZip64 = true;
      }

      if (isZeroByte) {
        // Known size=0, crc=0 -> no data descriptor needed! 100% universal compatibility.
        const header = new Uint8Array(30 + nameBytes.length);
        const dv = new DataView(header.buffer);
        dv.setUint32(0, 0x04034b50, true);
        dv.setUint16(4, 20, true);
        dv.setUint16(6, 0x0800, true);
        dv.setUint16(8, 0, true);
        dv.setUint16(10, dosTime, true);
        dv.setUint16(12, dosDate, true);
        dv.setUint32(14, 0, true);
        dv.setUint32(18, 0, true);
        dv.setUint32(22, 0, true);
        dv.setUint16(26, nameBytes.length, true);
        dv.setUint16(28, 0, true);
        header.set(nameBytes, 30);
        await this._emit(header);

        this._activeEntry = {
          nameBytes,
          dosDate,
          dosTime,
          flags: 0x0800,
          localHeaderOffset,
          isDir: false,
          isZeroByte: true,
          needsZip64Size: false,
          writtenBytes: 0n,
          hasher: new root.HyperCRC32.CRC32Hasher(),
        };
        return;
      }

      // Non-empty file: use Data Descriptor (bit 3 = 0x0008) + UTF-8 (bit 11 = 0x0800)
      const flags = 0x0808;
      const versionNeeded = needsZip64Size ? 45 : 20;
      const extraLen = needsZip64Size ? 20 : 0;

      const header = new Uint8Array(30 + nameBytes.length + extraLen);
      const dv = new DataView(header.buffer);
      dv.setUint32(0, 0x04034b50, true);
      dv.setUint16(4, versionNeeded, true);
      dv.setUint16(6, flags, true);
      dv.setUint16(8, 0, true); // Store
      dv.setUint16(10, dosTime, true);
      dv.setUint16(12, dosDate, true);
      dv.setUint32(14, 0, true); // CRC in data descriptor
      dv.setUint32(18, needsZip64Size ? MAX_UINT32 : 0, true);
      dv.setUint32(22, needsZip64Size ? MAX_UINT32 : 0, true);
      dv.setUint16(26, nameBytes.length, true);
      dv.setUint16(28, extraLen, true);
      header.set(nameBytes, 30);

      if (needsZip64Size) {
        const off = 30 + nameBytes.length;
        dv.setUint16(off, 0x0001, true);     // ZIP64 extended info tag
        dv.setUint16(off + 2, 16, true);     // Data size = 16 bytes
        dv.setBigUint64(off + 4, sizeBig, true);  // Uncompressed size
        dv.setBigUint64(off + 12, sizeBig, true); // Compressed size
      }

      await this._emit(header);

      this._activeEntry = {
        nameBytes,
        dosDate,
        dosTime,
        flags,
        localHeaderOffset,
        isDir: false,
        isZeroByte: false,
        needsZip64Size,
        writtenBytes: 0n,
        hasher: new root.HyperCRC32.CRC32Hasher(),
      };
    }

    async writeFileChunk(chunk) {
      if (!this._activeEntry) {
        throw new Error("No active file entry.");
      }
      if (!chunk || chunk.byteLength === 0) return;
      const u8 = chunk instanceof Uint8Array
        ? chunk
        : new Uint8Array(chunk.buffer || chunk, chunk.byteOffset || 0, chunk.byteLength);
      this._activeEntry.hasher.update(u8);
      this._activeEntry.writtenBytes += BigInt(u8.byteLength);
      await this._emit(u8);
    }

    async endFile() {
      const entry = this._activeEntry;
      if (!entry) return { size: 0, crc32: 0 };
      this._activeEntry = null;

      const crc32 = entry.hasher.digest();
      const size = entry.writtenBytes;

      if (!entry.isZeroByte) {
        if (entry.needsZip64Size) {
          // 24-byte ZIP64 Data Descriptor
          const dd = new Uint8Array(24);
          const dv = new DataView(dd.buffer);
          dv.setUint32(0, 0x08074b50, true);
          dv.setUint32(4, crc32, true);
          dv.setBigUint64(8, size, true);
          dv.setBigUint64(16, size, true);
          await this._emit(dd);
        } else {
          // 16-byte standard Data Descriptor
          const dd = new Uint8Array(16);
          const dv = new DataView(dd.buffer);
          dv.setUint32(0, 0x08074b50, true);
          dv.setUint32(4, crc32, true);
          dv.setUint32(8, Number(size), true);
          dv.setUint32(12, Number(size), true);
          await this._emit(dd);
        }
      }

      this._entries.push({
        nameBytes: entry.nameBytes,
        dosDate: entry.dosDate,
        dosTime: entry.dosTime,
        flags: entry.flags,
        crc32,
        size,
        localHeaderOffset: entry.localHeaderOffset,
        isDir: false,
        needsZip64Size: entry.needsZip64Size || size >= BigInt(MAX_UINT32),
      });

      return { size: Number(size), crc32 };
    }

    async finalize() {
      if (this._closed) return;
      if (this._activeEntry) {
        await this.endFile();
      }
      this._closed = true;

      const cdStartOffset = this._offset;
      const entryCount = BigInt(this._entries.length);

      for (const e of this._entries) {
        const needSize64 = e.needsZip64Size || e.size >= BigInt(MAX_UINT32);
        const needOffset64 = e.localHeaderOffset >= BigInt(MAX_UINT32);
        const needExtra = needSize64 || needOffset64;
        if (needExtra) this._usedZip64 = true;

        let extraDataBytes = 0;
        if (needSize64) extraDataBytes += 16; // uncomp64 + comp64
        if (needOffset64) extraDataBytes += 8; // offset64
        const extraTotalLen = needExtra ? 4 + extraDataBytes : 0;

        const cd = new Uint8Array(46 + e.nameBytes.length + extraTotalLen);
        const dv = new DataView(cd.buffer);
        dv.setUint32(0, 0x02014b50, true); // Central directory signature
        dv.setUint16(4, (3 << 8) | (needExtra ? 45 : 20), true); // Version made by: Unix + 2.0/4.5
        dv.setUint16(6, needExtra ? 45 : 20, true);              // Version needed
        dv.setUint16(8, e.flags, true);
        dv.setUint16(10, 0, true);                               // Store
        dv.setUint16(12, e.dosTime, true);
        dv.setUint16(14, e.dosDate, true);
        dv.setUint32(16, e.crc32, true);
        dv.setUint32(20, needSize64 ? MAX_UINT32 : Number(e.size), true);
        dv.setUint32(24, needSize64 ? MAX_UINT32 : Number(e.size), true);
        dv.setUint16(28, e.nameBytes.length, true);
        dv.setUint16(30, extraTotalLen, true);
        dv.setUint16(32, 0, true); // Comment len
        dv.setUint16(34, 0, true); // Disk number start
        dv.setUint16(36, 0, true); // Internal attrs
        // External attrs: Unix permissions in high 16 bits + DOS dir flag in low byte
        const extAttr = e.isDir ? ((0o40755 << 16) | 0x10) >>> 0 : ((0o100644 << 16) >>> 0);
        dv.setUint32(38, extAttr, true);
        dv.setUint32(42, needOffset64 ? MAX_UINT32 : Number(e.localHeaderOffset), true);

        cd.set(e.nameBytes, 46);
        if (needExtra) {
          let p = 46 + e.nameBytes.length;
          dv.setUint16(p, 0x0001, true);
          dv.setUint16(p + 2, extraDataBytes, true);
          p += 4;
          if (needSize64) {
            dv.setBigUint64(p, e.size, true);
            dv.setBigUint64(p + 8, e.size, true);
            p += 16;
          }
          if (needOffset64) {
            dv.setBigUint64(p, e.localHeaderOffset, true);
          }
        }
        await this._emit(cd);
      }

      const cdSize = this._offset - cdStartOffset;
      const needZip64Eocd =
        this._usedZip64 ||
        entryCount >= BigInt(MAX_UINT16) ||
        cdSize >= BigInt(MAX_UINT32) ||
        cdStartOffset >= BigInt(MAX_UINT32);

      if (needZip64Eocd) {
        const zip64EocdOffset = this._offset;
        const z64 = new Uint8Array(56);
        const zdv = new DataView(z64.buffer);
        zdv.setUint32(0, 0x06064b50, true); // ZIP64 EOCD signature
        zdv.setBigUint64(4, 44n, true);     // Size of remaining record
        zdv.setUint16(12, 45, true);        // Version made by
        zdv.setUint16(14, 45, true);        // Version needed
        zdv.setUint32(16, 0, true);         // Disk number
        zdv.setUint32(20, 0, true);         // Start disk
        zdv.setBigUint64(24, entryCount, true);
        zdv.setBigUint64(32, entryCount, true);
        zdv.setBigUint64(40, cdSize, true);
        zdv.setBigUint64(48, cdStartOffset, true);
        await this._emit(z64);

        const loc = new Uint8Array(20);
        const ldv = new DataView(loc.buffer);
        ldv.setUint32(0, 0x07064b50, true); // ZIP64 EOCD Locator signature
        ldv.setUint32(4, 0, true);          // Disk with ZIP64 EOCD
        ldv.setBigUint64(8, zip64EocdOffset, true);
        ldv.setUint32(16, 1, true);         // Total disks
        await this._emit(loc);
      }

      const eocd = new Uint8Array(22);
      const edv = new DataView(eocd.buffer);
      edv.setUint32(0, 0x06054b50, true);
      edv.setUint16(4, 0, true);
      edv.setUint16(6, 0, true);
      edv.setUint16(8, entryCount >= BigInt(MAX_UINT16) ? MAX_UINT16 : Number(entryCount), true);
      edv.setUint16(10, entryCount >= BigInt(MAX_UINT16) ? MAX_UINT16 : Number(entryCount), true);
      edv.setUint32(12, cdSize >= BigInt(MAX_UINT32) ? MAX_UINT32 : Number(cdSize), true);
      edv.setUint32(16, cdStartOffset >= BigInt(MAX_UINT32) ? MAX_UINT32 : Number(cdStartOffset), true);
      edv.setUint16(20, 0, true); // Comment length
      await this._emit(eocd);

      await this._close();
    }
  }

  root.HyperZip64 = { StreamingZip64Writer, normalizeZipPath };
  if (typeof module !== "undefined" && module.exports) {
    module.exports = root.HyperZip64;
  }
})(typeof window !== "undefined" ? window : globalThis);
