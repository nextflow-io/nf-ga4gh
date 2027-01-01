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
import { extname, join, normalize, resolve } from "node:path";
import { parseArgs } from "node:util";

const types = {
  ".html": "text/html; charset=utf-8", ".js": "text/javascript", ".mjs": "text/javascript",
  ".css": "text/css", ".json": "application/json", ".wasm": "application/wasm", ".svg": "image/svg+xml", ".png": "image/png",
  ".gz": "application/octet-stream", ".erofs": "application/octet-stream",
};

// `dirs` are looked in one after the other. `before(path)` may return a page of its own.
export function serve({ port, dirs, plain = false, before = async () => {} }) {
  const find = async (path) => {
    for (const dir of dirs) {
      let file = join(dir, path), st = await stat(file).catch(() => null);
      if (st?.isDirectory()) st = await stat(file = join(file, "index.html")).catch(() => null);
      if (st) return [file, st];
    }
    return [];
  };
  createServer(async (req, res) => {
    const path = normalize(decodeURIComponent(new URL(req.url, "http://x").pathname)).replace(/^(\.\.[/\\])+/, "");
    if (/(^|[/\\])\.\.([/\\]|$)/.test(path)) return res.writeHead(403).end();
    const headers = {
      ...(plain ? {} : {
        "Cross-Origin-Opener-Policy": "same-origin",
        "Cross-Origin-Embedder-Policy": "require-corp",
        "Cross-Origin-Resource-Policy": "cross-origin", // so that an isolated page can have it in a frame
      }),
      "Accept-Ranges": "bytes",
      "Cache-Control": "no-cache",
    };
    let page;
    try {
      page = await before(path);
    } catch (err) {
      console.error(err.message);
      return res.writeHead(502, headers).end(err.message);
    }
    if (page !== undefined) return res.writeHead(200, { ...headers, "Content-Type": types[".html"] }).end(page);
    const [file, st] = await find(path);
    if (!st) return res.writeHead(404).end("not found");
    headers["Content-Type"] = types[extname(file)] ?? "application/octet-stream";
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
  }).listen(Number(port), () => console.log(`http://localhost:${port}/`));
}

if (import.meta.main) {
  const { values: args } = parseArgs({
    options: {
      port: { type: "string", default: "8080" },
      dir: { type: "string", default: join(import.meta.dirname, "out/site") },
      plain: { type: "boolean", default: false },
    },
  });
  serve({ port: args.port, dirs: [resolve(args.dir)], plain: args.plain });
}
