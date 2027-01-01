// A folder on the visitor's computer, mounted in the machine, so a workflow can
// read and write their real files. The page asks for it with the File System Access
// API, and serves it to the guest over 9p as an unkernel `Fs` (its handlers run on
// this thread, even when the kernel is in a worker). Nothing is uploaded: the bytes
// go from the disk to the machine in this tab.
import { FsError } from "./unkernel/web.mjs";
import { inAnotherSite } from "./embed.js";

const hasPicker = () => typeof globalThis.showDirectoryPicker === "function";
export const canOpenFolder = () => hasPicker() && !inAnotherSite(); // browsers refuse it there

// What everyone should know before they open one: `rm` in the terminal is the real thing.
export const LIVE_FOLDER = "A live folder: what you change or delete in the demo is changed or deleted in your real folder too. Nothing is uploaded.";
const BOTH_WAYS = "What you change or delete in the demo is then changed or deleted there too.";

// Where it does work, for the browsers where it doesn't: those have picked.js. Every
// browser on an iPhone or an iPad is Safari underneath, Chrome and Edge included, so
// this says "on a computer", which "Chrome and Edge" alone did not.
export const whereFolderWorks = hasPicker() && inAnotherSite()
  ? `To work in a real folder on your device, open the demo in its own tab. ${BOTH_WAYS}`
  : `To work in a real folder on your device, open this page in <a href="https://caniuse.com/native-filesystem-api" target="_blank" rel="noopener">Chrome or Edge on a computer, or Chrome on Android</a>. ${BOTH_WAYS}`;

// The browser's errors, as the guest's
const CODES = {
  NotFoundError: "ENOENT", TypeMismatchError: "ENOTDIR", InvalidModificationError: "ENOTEMPTY",
  NotAllowedError: "EACCES", NoModificationAllowedError: "EACCES", QuotaExceededError: "ENOSPC",
  SecurityError: "EACCES", InvalidStateError: "EBUSY", AbortError: "EINTR",
};
function asFsError(err, fallback = "EIO") {
  if (err instanceof FsError) return err;
  return new FsError(CODES[err?.name] ?? fallback, err?.message);
}
const parts = (path) => path.split("/").filter(Boolean);
const EMPTY = new Uint8Array(0);

// A file the guest is writing: its whole content is held here and written out as one
// file when the guest syncs or closes it, so a read sees what was just written. The
// browser's writable streams only reach the file at close, and have no shared view.
class Pending {
  constructor(bytes) {
    this.bytes = bytes;
    this.length = bytes.length;
    this.mtimeMs = Date.now();
  }
  room(size) {
    if (size <= this.bytes.length) return;
    const bigger = new Uint8Array(Math.max(size, this.bytes.length * 2, 64 * 1024));
    bigger.set(this.bytes.subarray(0, this.length));
    this.bytes = bigger;
  }
  write(offset, data) {
    this.room(offset + data.length);
    if (offset > this.length) this.bytes.fill(0, this.length, offset);
    this.bytes.set(data, offset);
    this.length = Math.max(this.length, offset + data.length);
    this.mtimeMs = Date.now();
    return data.length;
  }
  truncate(size) {
    this.room(size);
    if (size > this.length) this.bytes.fill(0, this.length, size);
    this.length = size;
    this.mtimeMs = Date.now();
  }
  read(offset, length) {
    if (offset >= this.length) return EMPTY;
    return this.bytes.slice(offset, Math.min(this.length, offset + length));
  }
  get content() {
    return this.bytes.subarray(0, this.length);
  }
}

export class FolderFs {
  // `root` is a FileSystemDirectoryHandle the visitor picked.
  constructor(root) {
    this.root = root;
    this.handles = new Map([["/", root]]); // handles stay valid; our own changes clear them
    this.pending = new Map(); // path -> Pending, while the guest has it open for writing
    this.open_ = new Map(); // path -> how many of the guest's files are open for writing
  }
  forget(path) {
    const under = `${path}/`;
    for (const key of this.handles.keys()) if (key === path || key.startsWith(under)) this.handles.delete(key);
  }
  async find(path, kind) {
    const known = this.handles.get(path);
    if (known && (!kind || known.kind === kind)) return known;
    const names = parts(path);
    let at = this.root;
    try {
      for (const [i, name] of names.entries()) {
        const last = i === names.length - 1;
        at = last && kind === "file" ? await at.getFileHandle(name)
          : last && !kind ? await at.getFileHandle(name).catch((err) => {
            if (err?.name === "TypeMismatchError") return at.getDirectoryHandle(name);
            throw err;
          })
          : await at.getDirectoryHandle(name);
      }
    } catch (err) {
      throw asFsError(err, "ENOENT");
    }
    if (kind && at.kind !== (kind === "dir" ? "directory" : "file")) throw new FsError(kind === "file" ? "EISDIR" : "ENOTDIR");
    this.handles.set(path, at);
    return at;
  }
  // The directory a path is in, and the last name
  async parent(path) {
    const names = parts(path);
    if (!names.length) throw new FsError("EBUSY"); // the mount point itself
    const name = names.pop();
    if (name === "." || name === "..") throw new FsError("EINVAL");
    return [await this.find(`/${names.join("/")}`, "dir"), name];
  }

  async getattr(path) {
    const waiting = this.pending.get(path);
    if (waiting) return { type: "file", mode: 0o644, size: waiting.length, mtimeMs: waiting.mtimeMs, version: waiting.mtimeMs };
    const handle = await this.find(path);
    if (handle.kind === "directory") return { type: "dir", mode: 0o755, size: 4096 };
    const file = await handle.getFile().catch((err) => {
      throw asFsError(err);
    });
    return { type: "file", mode: 0o644, size: file.size, mtimeMs: file.lastModified, ctimeMs: file.lastModified };
  }
  async readdir(path) {
    const dir = await this.find(path, "dir"), list = [];
    try {
      for await (const [name, handle] of dir.entries()) list.push({ name, type: handle.kind === "directory" ? "dir" : "file" });
    } catch (err) {
      throw asFsError(err);
    }
    return list;
  }
  async open(path, flags) {
    const handle = await this.find(path, "file");
    if (!flags.write) return this.readOnly(path, handle);
    let waiting = this.pending.get(path);
    if (!waiting) {
      const bytes = flags.truncate ? EMPTY : new Uint8Array(await (await handle.getFile()).arrayBuffer());
      this.pending.set(path, waiting = new Pending(bytes));
    } else if (flags.truncate) waiting.truncate(0);
    this.open_.set(path, (this.open_.get(path) ?? 0) + 1);
    return this.writable(path, handle, waiting, flags.append);
  }
  readOnly(path, handle) {
    const fs = this;
    return {
      async read(offset, length) {
        const waiting = fs.pending.get(path); // another open file is writing it
        if (waiting) return waiting.read(offset, length);
        const file = await handle.getFile().catch((err) => {
          throw asFsError(err);
        });
        if (offset >= file.size) return EMPTY;
        return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
      },
      getattr: () => fs.getattr(path),
    };
  }
  writable(path, handle, waiting, append) {
    const fs = this;
    let shut = false;
    return {
      read: (offset, length) => waiting.read(offset, length),
      write: (offset, data) => waiting.write(append ? waiting.length : offset, data),
      getattr: () => ({ type: "file", mode: 0o644, size: waiting.length, mtimeMs: waiting.mtimeMs, version: waiting.mtimeMs }),
      setattr: (attr) => attr.size !== undefined && waiting.truncate(attr.size),
      fsync: () => fs.put(path, handle, waiting),
      async close() {
        if (shut) return;
        shut = true;
        const left = (fs.open_.get(path) ?? 1) - 1;
        fs.open_.set(path, left);
        await fs.put(path, handle, waiting);
        if (left <= 0) {
          fs.open_.delete(path);
          fs.pending.delete(path);
        }
      },
    };
  }
  // Write what the guest has put in the file out to the real one
  async put(path, handle, waiting) {
    try {
      const out = await handle.createWritable({ keepExistingData: false });
      await out.write(waiting.content);
      await out.close();
    } catch (err) {
      throw asFsError(err);
    }
  }

  async create(path, _mode) {
    const [dir, name] = await this.parent(path);
    if (await dir.getFileHandle(name).then(() => true, () => dir.getDirectoryHandle(name).then(() => true, () => false))) throw new FsError("EEXIST");
    let handle;
    try {
      handle = await dir.getFileHandle(name, { create: true });
    } catch (err) {
      throw asFsError(err);
    }
    this.handles.set(path, handle);
    const waiting = new Pending(EMPTY);
    this.pending.set(path, waiting);
    this.open_.set(path, (this.open_.get(path) ?? 0) + 1);
    await this.put(path, handle, waiting);
    return this.writable(path, handle, waiting, false);
  }
  async mkdir(path, _mode) {
    const [dir, name] = await this.parent(path);
    if (await dir.getDirectoryHandle(name).then(() => true, () => dir.getFileHandle(name).then(() => true, () => false))) throw new FsError("EEXIST");
    try {
      this.handles.set(path, await dir.getDirectoryHandle(name, { create: true }));
    } catch (err) {
      throw asFsError(err);
    }
  }
  async remove(path, dir) {
    const [where, name] = await this.parent(path);
    try {
      await where.removeEntry(name, { recursive: false });
    } catch (err) {
      throw asFsError(err);
    }
    this.pending.delete(path);
    this.open_.delete(path);
    this.forget(path);
  }
  async rename(from, to) {
    const handle = await this.find(from);
    const [dir, name] = await this.parent(to);
    if (typeof handle.move !== "function") throw new FsError("EXDEV", "this browser cannot rename in a folder it was given");
    try {
      await handle.move(dir, name);
    } catch (err) {
      throw asFsError(err);
    }
    const waiting = this.pending.get(from);
    if (waiting) {
      this.pending.delete(from);
      this.pending.set(to, waiting);
    }
    this.forget(from);
    this.forget(to);
  }
  async setattr(path, attr) {
    if (attr.size === undefined) return; // times and modes are not the browser's to set
    const handle = await this.find(path, "file");
    const waiting = this.pending.get(path);
    if (waiting) {
      waiting.truncate(attr.size);
      await this.put(path, handle, waiting);
      return;
    }
    try {
      const out = await handle.createWritable({ keepExistingData: true });
      await out.truncate(attr.size);
      await out.close();
    } catch (err) {
      throw asFsError(err);
    }
  }
  statfs() {
    return { bsize: 4096, blocks: 1 << 22, bfree: 1 << 21, files: 1 << 20, ffree: 1 << 19 };
  }
}

// The Fs the mount gets: own methods, not a class's prototype.
export function folderFs(root) {
  const fs = new FolderFs(root);
  const own = {};
  for (const name of ["getattr", "readdir", "open", "create", "mkdir", "remove", "rename", "setattr", "statfs"]) own[name] = (...args) => fs[name](...args);
  own.inner = fs;
  return own;
}

// Ask for a folder. Resolves to null if the visitor changes their mind.
export async function askForFolder() {
  try {
    return await showDirectoryPicker({ id: "nf-ga4gh-demo", mode: "readwrite", startIn: "documents" });
  } catch (err) {
    if (err?.name === "AbortError") return null;
    throw err;
  }
}

// A name for it in the machine: the folder's own, where that works as a file name
export function placeFor(handle, home) {
  const name = (handle.name || "folder").replace(/[^A-Za-z0-9._-]+/g, "-").replace(/^[-.]+/, "").slice(0, 40) || "folder";
  return `${home}/${name === "files" ? "files-folder" : name}`; // ~/files has the files they pick (picked.js)
}
