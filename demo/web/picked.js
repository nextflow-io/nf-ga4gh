// Files the visitor uploads to the machine. A plain file input works in every browser, and
// gives the page `File`s: a view of the files as they were when they were picked, which
// cannot be written to. So this is a read-only `Fs`, at ~/files, and nothing that the demo
// does can change theirs. The bytes go from the file to the machine in this tab, and
// nowhere else.
import { FsError } from "./unkernel/web.mjs";

export const PLACE = "files"; // in the home folder

const EMPTY = new Uint8Array(0);
const isDir = (node) => node instanceof Map;
// The names in a path the browser gives, as the machine can hold them: no control characters
const parts = (path) => path.split("/").filter((name) => name && name !== "." && name !== "..").map((name) => name.replace(/[\x00-\x1f\x7f]+/g, "_"));
// The same file, picked again
const same = (a, b) => a instanceof File && b instanceof File && a.size === b.size && a.lastModified === b.lastModified;

export class FilesFs {
  constructor() {
    this.clear();
  }
  // What the guest has open stays open: it has the File
  clear() {
    this.root = new Map(); // name -> a File, or a Map of the same for a folder
    this.count = 0;
    this.changed = Date.now();
  }
  // Every photo an iPhone hands over may be called image.jpg, so a name that is taken gets
  // a number, and nothing is replaced. A folder's files stay together, under one name.
  add(files) {
    const names = new Map(); // the top name it came with -> the one it has here
    for (const file of files) {
      const [first, ...rest] = parts(file.webkitRelativePath || file.name);
      if (!first) continue;
      if (!rest.length) {
        const name = this.free(first, file);
        if (!this.root.has(name)) this.count++;
        this.root.set(name, file);
        continue;
      }
      if (!names.has(first)) {
        names.set(first, this.free(first));
        this.root.set(names.get(first), new Map());
      }
      let at = this.root.get(names.get(first));
      const last = rest.pop();
      for (const name of rest) {
        if (!at.has(name)) at.set(name, new Map());
        at = at.get(name);
      }
      at.set(last, file);
      this.count++;
    }
    this.changed = Date.now();
  }
  free(name, file) {
    const dot = name.indexOf(".", 1), end = dot < 0 || !file ? name.length : dot; // reads.fq.gz -> reads-2.fq.gz
    let to = name;
    for (let n = 2; this.root.has(to) && !same(this.root.get(to), file); n++) to = `${name.slice(0, end)}-${n}${name.slice(end)}`;
    return to;
  }
  // How much of it there is
  size(at = this.root) {
    let bytes = 0;
    for (const node of at.values()) bytes += isDir(node) ? this.size(node) : node.size;
    return bytes;
  }
  find(path) {
    let at = this.root;
    for (const name of path.split("/").filter(Boolean)) {
      if (!isDir(at)) throw new FsError("ENOTDIR");
      at = at.get(name);
      if (!at) throw new FsError("ENOENT");
    }
    return at;
  }
  attr(node) {
    return isDir(node)
      ? { type: "dir", mode: 0o555, size: 4096, mtimeMs: this.changed }
      : { type: "file", mode: 0o444, size: node.size, mtimeMs: node.lastModified, ctimeMs: node.lastModified };
  }

  getattr(path) {
    return this.attr(this.find(path));
  }
  readdir(path) {
    const dir = this.find(path);
    if (!isDir(dir)) throw new FsError("ENOTDIR");
    return [...dir].map(([name, node]) => ({ name, type: isDir(node) ? "dir" : "file" }));
  }
  open(path, flags) {
    const file = this.find(path);
    if (isDir(file)) throw new FsError("EISDIR");
    if (flags.write || flags.truncate) throw new FsError("EROFS");
    return {
      async read(offset, length) {
        if (offset >= file.size) return EMPTY;
        try {
          return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
        } catch (err) { // it has changed or gone since it was picked, and browsers then refuse it
          throw new FsError("EIO", `${path}: ${err?.message}`);
        }
      },
      getattr: () => this.attr(file),
    };
  }
  statfs() {
    return { bsize: 4096, blocks: Math.ceil(this.size() / 4096) + 1, bfree: 0, files: this.count, ffree: 0 };
  }
}

// The Fs the mount gets: own methods, not a class's prototype. The ones that change
// something are missing, which unkernel answers with EROFS.
export function filesFs(fs) {
  const own = {};
  for (const name of ["getattr", "readdir", "open", "statfs"]) own[name] = (...args) => fs[name](...args);
  return own;
}

// A folder's files can come in this way too, on a computer. Phones have the attribute
// in some versions, and not always a picker behind it.
const HANDHELD = () => /iPad|iPhone|iPod|Android/.test(navigator.userAgent)
  || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1); // an iPad says it is a Mac
export const canPickFolder = () => "webkitdirectory" in HTMLInputElement.prototype && !HANDHELD();

// Ask for files, or for all of a folder's. Resolves to none if the visitor changes their
// mind. Call it straight from a click, which is when a browser allows it.
export function askForFiles(folder = false) {
  return new Promise((resolve) => {
    const input = Object.assign(document.createElement("input"), { type: "file", multiple: true, hidden: true });
    if (folder) input.webkitdirectory = true;
    const done = () => {
      resolve([...input.files]);
      input.remove();
    };
    input.addEventListener("change", done);
    input.addEventListener("cancel", done);
    document.body.append(input); // Safari may forget one that is not in the page
    input.click();
  });
}

// A size, in words
export function saySize(bytes) {
  const [name, unit] = [["GiB", 2 ** 30], ["MiB", 2 ** 20], ["KiB", 1024]].find(([, unit]) => bytes >= unit) ?? [bytes === 1 ? "byte" : "bytes", 1];
  const much = bytes / unit;
  return `${much < 10 && unit > 1 ? much.toFixed(1) : Math.round(much)} ${name}`;
}

// What the upload is, as the visitor needs to know it before they pick anything
const NOTES = [
  "Your files stay on your device. They aren't sent to a server.",
  "The demo in this tab gets a read-only copy.",
  "Nothing here can change or delete the originals.",
];

// The box to upload files with, for the panel (menu.js) and the Files tab (main.js).
// Files and folders have a button each, as a browser's picker takes one or the other.
// `before` is called as one is pressed.
export function uploadBox(picked, before = () => {}) {
  const make = (tag, className = "", text = "") => Object.assign(document.createElement(tag), { className, textContent: text });
  const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
  const box = make("div", "upload"), buttons = make("div", "upload-buttons"), has = make("p", "upload-has"), note = make("div", "notice");
  const button = (name, words, title, act, about = "") => {
    const el = Object.assign(make("button"), { type: "button", title, innerHTML: icon(name) });
    const says = make("span");
    says.append(make("b", "", words), ...(about ? [make("small", "", about)] : []));
    el.append(says);
    el.onclick = () => {
      before();
      act();
    };
    buttons.append(el);
    return el;
  };
  button("upload", "Upload files", "Pick one or more files", () => picked.add(), "To use in your workflows");
  button("folder", "Upload a folder", "Pick a folder, with everything in it", () => picked.add(true), "With everything in it").hidden = !canPickFolder();
  const clear = button("x", "Remove all", "Take the files out of the demo. Yours stay as they are", () => picked.clear());
  clear.className = "upload-clear";
  note.setAttribute("role", "note");
  note.innerHTML = `<p class="notice-title">${icon("info-circle")} Note</p>`;
  const notes = make("ul");
  notes.append(...NOTES.map((words) => make("li", "", words)));
  note.append(notes);
  box.append(buttons, has, note);
  picked.watch(() => {
    const { count } = picked.fs;
    has.textContent = `${count} ${count === 1 ? "file" : "files"} (${saySize(picked.fs.size())}) in ~/${picked.name}`;
    has.hidden = clear.hidden = !count;
  });
  return box;
}
