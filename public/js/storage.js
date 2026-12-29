// Disk-backed storage pipeline for huge P2P file transfers & resume support.
// Tier 1: Origin Private File System (OPFS) -> streams chunks straight to disk with resume
// Tier 2: Direct File System Access API (when user picks save location)
// Tier 3: Memory Blob fallback for browsers/contexts without OPFS

import { sha256File } from './sha256.js';

const OPFS_DIR = 'filerelay-transfers';
const RESUME_META_PREFIX = 'filerelay_resume_v1_';

const EXT_MIME_MAP = {
  // Video
  mp4: 'video/mp4',
  m4v: 'video/mp4',
  mov: 'video/quicktime',
  webm: 'video/webm',
  mkv: 'video/x-matroska',
  avi: 'video/x-msvideo',
  '3gp': 'video/3gpp',
  flv: 'video/x-flv',
  wmv: 'video/x-ms-wmv',
  // Audio
  mp3: 'audio/mpeg',
  m4a: 'audio/mp4',
  aac: 'audio/aac',
  wav: 'audio/wav',
  ogg: 'audio/ogg',
  opus: 'audio/opus',
  flac: 'audio/flac',
  // Images
  png: 'image/png',
  jpg: 'image/jpeg',
  jpeg: 'image/jpeg',
  webp: 'image/webp',
  gif: 'image/gif',
  svg: 'image/svg+xml',
  bmp: 'image/bmp',
  ico: 'image/x-icon',
  heic: 'image/heic',
  heif: 'image/heif',
  avif: 'image/avif',
  // Documents
  pdf: 'application/pdf',
  doc: 'application/msword',
  docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
  xls: 'application/vnd.ms-excel',
  xlsx: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
  ppt: 'application/vnd.ms-powerpoint',
  pptx: 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
  // Archives & Packages
  zip: 'application/zip',
  gz: 'application/gzip',
  tar: 'application/x-tar',
  '7z': 'application/x-7z-compressed',
  rar: 'application/vnd.rar',
  bz2: 'application/x-bzip2',
  xz: 'application/x-xz',
  apk: 'application/vnd.android.package-archive',
  ipa: 'application/octet-stream',
  deb: 'application/vnd.debian.binary-package',
  rpm: 'application/x-rpm',
  exe: 'application/vnd.microsoft.portable-executable',
  msi: 'application/x-msi',
  dmg: 'application/x-apple-diskimage',
  iso: 'application/x-iso9660-image',
  epub: 'application/epub+zip',
  rtf: 'application/rtf',
  odt: 'application/vnd.oasis.opendocument.text',
  ods: 'application/vnd.oasis.opendocument.spreadsheet',
  odp: 'application/vnd.oasis.opendocument.presentation',
  // Text & Code
  json: 'application/json',
  xml: 'application/xml',
  txt: 'text/plain;charset=utf-8',
  csv: 'text/csv;charset=utf-8',
  tsv: 'text/tab-separated-values;charset=utf-8',
  md: 'text/markdown;charset=utf-8',
  html: 'text/html;charset=utf-8',
  css: 'text/css;charset=utf-8',
  js: 'application/javascript;charset=utf-8',
  ts: 'application/typescript;charset=utf-8',
  py: 'text/x-python;charset=utf-8',
  sql: 'application/sql;charset=utf-8',
  yaml: 'application/yaml;charset=utf-8',
  yml: 'application/yaml;charset=utf-8',
};

export function inferMimeType(filename = '', declaredMime = '') {
  const match = String(filename).toLowerCase().match(/\.([a-z0-9]{1,6})$/);
  if (match && EXT_MIME_MAP[match[1]]) {
    return EXT_MIME_MAP[match[1]];
  }
  const cleanDeclared = (declaredMime || '').trim();
  if (cleanDeclared && cleanDeclared !== 'application/octet-stream') {
    return cleanDeclared;
  }
  return cleanDeclared || 'application/octet-stream';
}

export function isOpfsSupported() {
  return Boolean(navigator.storage && typeof navigator.storage.getDirectory === 'function');
}

export function isDirectSaveSupported() {
  return typeof window.showSaveFilePicker === 'function';
}

export async function registerDownloadServiceWorker() {
  if (!('serviceWorker' in navigator)) return null;
  try {
    const regs = await navigator.serviceWorker.getRegistrations();
    await Promise.all(regs.map((r) => r.unregister().catch(() => false)));
  } catch {}
  return null;
}

function makeTransferKey(fileMeta) {
  const extMatch = String(fileMeta.name || '').match(/(\.[a-zA-Z0-9]{1,8})$/);
  const ext = extMatch ? extMatch[1] : '';
  const base = `${fileMeta.fingerprint || fileMeta.name}_${fileMeta.size}_${fileMeta.lastModified || 0}`
    .replace(/[^a-zA-Z0-9._-]/g, '_')
    .slice(0, 110);
  return ext && !base.endsWith(ext) ? `${base}${ext}` : base;
}

async function getOpfsFolder() {
  const root = await navigator.storage.getDirectory();
  return root.getDirectoryHandle(OPFS_DIR, { create: true });
}

export async function getResumeOffset(fileMeta) {
  const key = makeTransferKey(fileMeta);
  if (isOpfsSupported()) {
    try {
      const dir = await getOpfsFolder();
      const handle = await dir.getFileHandle(key, { create: false });
      const file = await handle.getFile();
      if (file.size > 0 && file.size < fileMeta.size) {
        return file.size;
      }
      if (file.size === fileMeta.size) {
        return file.size;
      }
    } catch {
      // No partial file yet
    }
  }
  return 0;
}

export async function clearPartialFile(fileMeta) {
  const key = makeTransferKey(fileMeta);
  try {
    localStorage.removeItem(RESUME_META_PREFIX + key);
  } catch {}
  if (isOpfsSupported()) {
    try {
      const dir = await getOpfsFolder();
      await dir.removeEntry(key);
    } catch {}
  }
}

export class ReceiverFileWriter {
  constructor(fileMeta, options = {}) {
    this.fileMeta = fileMeta;
    this.key = makeTransferKey(fileMeta);
    this.directHandle = options.directHandle || null;
    this.mode = 'memory';
    this.opfsHandle = null;
    this.writable = null;
    this.bytesWritten = 0;
    this.memoryChunks = [];
    this.closed = false;
  }

  async init(resumeFrom = 0) {
    if (this.directHandle) {
      this.mode = 'direct';
      this.writable = await this.directHandle.createWritable({ keepExistingData: resumeFrom > 0 });
      if (resumeFrom > 0) {
        await this.writable.seek(resumeFrom);
      }
      this.bytesWritten = resumeFrom;
      return { mode: this.mode, offset: this.bytesWritten };
    }

    if (isOpfsSupported()) {
      try {
        const dir = await getOpfsFolder();
        this.opfsHandle = await dir.getFileHandle(this.key, { create: true });
        const existing = await this.opfsHandle.getFile();
        const validResume = resumeFrom > 0 && existing.size >= resumeFrom ? resumeFrom : 0;

        this.writable = await this.opfsHandle.createWritable({ keepExistingData: validResume > 0 });
        if (validResume > 0) {
          await this.writable.seek(validResume);
        } else if (existing.size > 0) {
          await this.writable.truncate(0);
        }
        this.mode = 'opfs';
        this.bytesWritten = validResume;
        return { mode: this.mode, offset: this.bytesWritten };
      } catch (err) {
        console.warn('OPFS unavailable, falling back to memory stream:', err);
      }
    }

    this.mode = 'memory';
    this.memoryChunks = [];
    this.bytesWritten = 0;
    return { mode: this.mode, offset: 0 };
  }

  async writeChunk(uint8Array) {
    if (this.closed) return;
    if (this.mode === 'opfs' || this.mode === 'direct') {
      await this.writable.write(uint8Array);
    } else {
      this.memoryChunks.push(new Uint8Array(uint8Array));
    }
    this.bytesWritten += uint8Array.byteLength;
  }

  async pause() {
    if (this.writable && !this.closed) {
      await this.writable.close();
      this.writable = null;
    }
  }

  async finalize(expectedSha256 = null, onVerifyProgress = null) {
    if (this.closed) return { verified: null, file: null };
    this.closed = true;

    if (this.writable) {
      await this.writable.close();
      this.writable = null;
    }

    const mime = inferMimeType(this.fileMeta.name, this.fileMeta.mime);
    let fileObj = null;

    if (this.mode === 'opfs' && this.opfsHandle) {
      const opfsFile = await this.opfsHandle.getFile();
      // Zero-copy File wrapper preserving both original filename and inferred MIME type
      fileObj = new File([opfsFile], this.fileMeta.name, {
        type: mime,
        lastModified: this.fileMeta.lastModified || Date.now(),
      });
    } else if (this.mode === 'direct' && this.directHandle) {
      fileObj = await this.directHandle.getFile();
    } else {
      fileObj = new File(this.memoryChunks, this.fileMeta.name, {
        type: mime,
        lastModified: this.fileMeta.lastModified || Date.now(),
      });
      this.memoryChunks = [];
    }

    let verified = null;
    let actualSha256 = null;
    if (expectedSha256 && fileObj) {
      actualSha256 = await sha256File(fileObj, onVerifyProgress);
      verified = actualSha256.toLowerCase() === expectedSha256.toLowerCase();
    }

    return {
      mode: this.mode,
      file: fileObj,
      mime,
      verified,
      actualSha256,
      alreadySavedToDisk: this.mode === 'direct',
    };
  }

  async cleanup() {
    await this.pause();
    this.memoryChunks = [];
    if (this.mode === 'opfs') {
      await clearPartialFile(this.fileMeta);
    }
  }
}

const objectUrlCache = new WeakMap();
const activeObjectUrls = new Set();

if (typeof window !== 'undefined') {
  window.addEventListener('pagehide', () => {
    for (const url of activeObjectUrls) {
      try { URL.revokeObjectURL(url); } catch {}
    }
    activeObjectUrls.clear();
  });
}

export function sanitizeDownloadFilename(filename = 'download') {
  const leaf = String(filename || 'download').split(/[\\/]/).pop() || 'download';
  return leaf.replace(/[\x00-\x1f<>:"|?*]/g, '_').trim() || 'download';
}

export function getDownloadDescriptor(blobOrFile, filename, declaredMime = '') {
  const safeName = sanitizeDownloadFilename(filename);
  const mime = inferMimeType(safeName, declaredMime || blobOrFile?.type);

  if (blobOrFile && typeof blobOrFile === 'object' && objectUrlCache.has(blobOrFile)) {
    const cached = objectUrlCache.get(blobOrFile);
    if (cached && cached.safeName === safeName && cached.mime === mime) {
      return cached;
    }
  }

  const typedFile = (blobOrFile instanceof File && blobOrFile.name === safeName && blobOrFile.type === mime)
    ? blobOrFile
    : new File([blobOrFile], safeName, { type: mime });

  const url = URL.createObjectURL(typedFile);
  activeObjectUrls.add(url);

  const descriptor = { url, safeName, mime, file: typedFile };
  if (blobOrFile && typeof blobOrFile === 'object') {
    objectUrlCache.set(blobOrFile, descriptor);
  }
  return descriptor;
}

export async function triggerBrowserDownload(blobOrFile, filename, declaredMime = '') {
  const { url, safeName, mime } = getDownloadDescriptor(blobOrFile, filename, declaredMime);
  const a = document.createElement('a');
  a.href = url;
  a.download = safeName;
  a.type = mime;
  a.style.display = 'none';
  document.body.appendChild(a);
  a.click();
  setTimeout(() => a.remove(), 1500);
  return { url, filename: safeName, mime };
}

export function canNativeShareFile(blobOrFile, filename, declaredMime = '') {
  try {
    if (typeof navigator.share !== 'function' || typeof navigator.canShare !== 'function') return false;
    if (!blobOrFile || blobOrFile.size > 512 * 1024 * 1024) return false;
    const mime = inferMimeType(filename, declaredMime || blobOrFile.type);
    const f = new File([blobOrFile], filename, { type: mime });
    return navigator.canShare({ files: [f] });
  } catch {
    return false;
  }
}

export async function shareFileNatively(blobOrFile, filename, declaredMime = '') {
  const mime = inferMimeType(filename, declaredMime || blobOrFile?.type);
  const f = new File([blobOrFile], filename, { type: mime });
  await navigator.share({ files: [f], title: filename });
}

// Cleanup stale OPFS partials older than 24h on startup
export async function sweepOldOpfsPartials() {
  if (!isOpfsSupported()) return;
  try {
    const dir = await getOpfsFolder();
    const cutoff = Date.now() - 24 * 60 * 60 * 1000;
    for await (const [name, handle] of dir.entries()) {
      if (handle.kind === 'file') {
        const f = await handle.getFile();
        if (f.lastModified && f.lastModified < cutoff) {
          await dir.removeEntry(name);
        }
      }
    }
  } catch {
    // Ignore cleanup errors
  }
}
