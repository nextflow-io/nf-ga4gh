// Serves out/site for trying the page locally, with the headers it needs:
// cross-origin isolation (COOP and COEP, for the machine's several CPUs) and
// range requests (unkernel reads the Alpine image in pieces).
//
//   node serve.mjs [--port 8080] [--dir out/site] [--plain]
//
// --plain leaves out the cross-origin isolation headers, as GitHub Pages
// does: enough for a machine built with --cpus 1.
import { createServer } from "node:http";
import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { dirname, extname, join, normalize, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";

const here = dirname(fileURLToPath(import.meta.url));
const { values: args } = parseArgs({
  options: {
    port: { type: "string", default: "8080" },
    dir: { type: "string", default: join(here, "out/site") },
    plain: { type: "boolean", default: false },
  },
});
const root = resolve(args.dir);
const types = {
  ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".mjs": "text/javascript",
  ".css": "text/css", ".json": "application/json", ".wasm": "application/wasm", ".svg": "image/svg+xml",
  ".gz": "application/octet-stream", ".erofs": "application/octet-stream",
};

createServer(async (req, res) => {
  const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname)).replace(/^(\.\.[/\\])+/, "");
  let file = join(root, path);
  if (!file.startsWith(root)) return res.writeHead(403).end();
  let st = await stat(file).catch(() => null);
  if (st?.isDirectory()) {
    file = join(file, "index.html");
    st = await stat(file).catch(() => null);
  }
  if (!st) return res.writeHead(404).end("not found");
  const headers = {
    "Content-Type": types[extname(file)] ?? "application/octet-stream",
    ...(args.plain ? {} : {
      "Cross-Origin-Opener-Policy": "same-origin",
      "Cross-Origin-Embedder-Policy": "require-corp",
      "Cross-Origin-Resource-Policy": "same-origin",
    }),
    "Accept-Ranges": "bytes",
    "Cache-Control": "no-cache",
  };
  const range = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range ?? "");
  if (range) {
    const start = range[1] ? Number(range[1]) : st.size - Number(range[2]);
    const end = range[1] && range[2] ? Math.min(Number(range[2]), st.size - 1) : st.size - 1;
    res.writeHead(206, { ...headers, "Content-Range": `bytes ${start}-${end}/${st.size}`, "Content-Length": end - start + 1 });
    return createReadStream(file, { start, end }).pipe(res);
  }
  res.writeHead(200, { ...headers, "Content-Length": st.size });
  if (req.method === "HEAD") return res.end();
  createReadStream(file).pipe(res);
}).listen(Number(args.port), () => console.log(`http://localhost:${args.port}/`));
