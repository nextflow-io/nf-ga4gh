// Reads the machine's disk in few, large requests, and keeps what it has read.
//
// GitHub Pages limits how many requests a visitor may make, and lets browsers
// keep a file for only ten minutes. unkernel asks for the disk 256 KiB or so at
// a time, all over it: over a hundred requests a visit. So site.mjs puts the
// pieces that the machine's start and the examples read at the front of the
// file, in the order they are read, and one request here gets many that are
// wanted next. Each piece is handed over as soon as it has arrived, and kept in
// the browser's storage for the next visit.
//
// The disk's address says how it is laid out, after `#disk=`: its size, then how many
// of the pieces at the front the machine's start reads, then the numbers of those
// pieces, in base 36. The others follow in order. A request never crosses from the
// start's pieces into the examples', or out of the front: so a visit fetches what the
// start needs, and an example's pieces wait until it is run.
// unkernel puts a ?kwb= that changes before that, for the browser's own cache.
//
// site.mjs also puts this function's source in unkernel's worker, as steady.js':
// it can't use anything outside itself, " or \.
export function diskReader(get) {
  const PIECE = 262144;
  const FRONT = 48; // pieces a request: 12 MiB of what the start reads,
  const NEXT = 8; // 2 MiB of what the examples read, which it may reach into,
  const REST = 4; // and 1 MiB where they are in no order
  const HELD = 128; // pieces in memory at most, where the browser won't keep any
  const NAME = `nf-ga4gh-disk-`;
  let disk;
  const open = (file, layout) => {
    const [size, start, ...front] = layout.split(`.`).map((n) => parseInt(n, 36));
    const count = Math.ceil(size / PIECE);
    const first = new Set(front);
    const order = [...front];
    for (let i = 0; i < count; i++) if (!first.has(i)) order.push(i);
    const place = [];
    order.forEach((piece, at) => (place[piece] = at));
    // another disk's pieces are of no use any more: its name has its hash
    const name = NAME + file.split(`/`).pop();
    const kept = (async () => {
      for (const old of await caches.keys()) if (old.startsWith(NAME) && old !== name) await caches.delete(old);
      return caches.open(name);
    })().catch(() => null);
    return { file, size, count, start, front: front.length, order, place, kept, held: new Map(), coming: new Map() };
  };
  const length = (piece) => Math.min(PIECE, disk.size - piece * PIECE);
  const key = (piece) => `${disk.file}?piece=${piece}`;

  // Asks for the pieces around one. They are in disk.coming until they are here.
  const request = (piece) => {
    const { order, place, start, front, count, coming, held, kept, file } = disk;
    const at = place[piece];
    // where this piece's own stretch begins and ends: the start's, the examples', the rest
    const begins = at < start ? 0 : at < front ? start : front;
    const ends = at < start ? start : at < front ? front : count;
    const step = at < start ? FRONT : at < front ? NEXT : REST;
    const from = begins + Math.floor((at - begins) / step) * step;
    const to = Math.min(from + step, ends);
    const wanted = order.slice(from, to).map((number) => {
      const it = { number };
      it.promise = new Promise((done, fail) => Object.assign(it, { done, fail }));
      it.promise.catch(() => {}); // it may be that nobody asked for this one
      coming.set(number, it.promise);
      return it;
    });
    const arrived = async ({ number, done }, bytes) => {
      held.set(number, bytes);
      if (held.size > HELD) held.delete(held.keys().next().value);
      coming.delete(number);
      done(bytes);
      const store = await kept;
      // once it is kept, it needn't be in memory
      await store?.put(key(number), new Response(bytes)).then(() => held.delete(number), () => {});
    };
    (async () => {
      const left = [...wanted];
      try {
        const res = await get(file, { headers: { range: `bytes=${from * PIECE}-${to * PIECE - 1}` }, cache: `no-store` });
        if (res.status !== 206) throw new Error(`the disk: HTTP ${res.status}`);
        const reader = res.body.getReader();
        let bytes = new Uint8Array(PIECE), full = 0;
        while (left.length) {
          const { done, value } = await reader.read();
          if (done) throw new Error(`the disk: too short`);
          for (let used = 0; used < value.length && left.length;) {
            const part = value.subarray(used, used + PIECE - full);
            bytes.set(part, full);
            used += part.length;
            full += part.length;
            if (full < PIECE) break;
            arrived(left[0], bytes.slice(0, length(left[0].number)));
            left.shift();
            full = 0;
          }
        }
      } catch (err) {
        for (const { number, fail } of left) {
          coming.delete(number);
          fail(err);
        }
      }
    })();
    return coming.get(piece);
  };

  const read = async (piece) => {
    const here = () => disk.held.get(piece) ?? disk.coming.get(piece);
    if (here()) return here();
    const had = await disk.kept.then((store) => store?.match(key(piece))).then((res) => res?.arrayBuffer()).catch(() => null);
    if (had?.byteLength === length(piece)) return new Uint8Array(had);
    return here() ?? request(piece);
  };

  return async (url, init = {}) => {
    const [address, layout] = String(url).split(`#disk=`);
    if (!layout) return get(url, init);
    const [file] = address.split(`?`);
    if (disk?.file !== file) disk = open(file, layout);
    const [, first, last] = /^bytes=([0-9]+)-([0-9]+)$/.exec(new Headers(init.headers).get(`range`)).map(Number);
    const end = Math.min(last, disk.size - 1);
    const numbers = [];
    for (let i = Math.floor(first / PIECE); i * PIECE <= end; i++) numbers.push(i);
    const pieces = await Promise.all(numbers.map(read));
    const start = first - numbers[0] * PIECE;
    return new Response(new Blob(pieces).slice(start, start + end - first + 1), {
      status: 206,
      headers: { [`content-range`]: `bytes ${first}-${end}/${disk.size}`, [`content-length`]: end - first + 1 },
    });
  };
}
