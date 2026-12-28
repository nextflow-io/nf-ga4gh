// A fetch whose downloads outlive the network: phones cut a page's connections
// when it is left for another app, and mobile networks come and go. When one
// fails, or goes quiet, it asks again and passes on only the rest, so whoever
// reads the response sees only a pause. It gives up after `tries` in a row with
// nothing to show for them; those while the page is hidden don't count.
//
// A server that says it gets too many requests (429, as GitHub Pages can) is left
// alone for as long as it asks, or for longer each time. `waiting` gets the seconds.
//
// `seen` gets each request: when it is made, once it is answered, and at its end.
//
// site.mjs also puts this function's source in unkernel's worker, for its reads
// of the machine's disk: it can't use anything outside itself, " or \.
export function steady({ tries = 12, quiet = 20000, waiting = () => {}, seen = () => {} } = {}) {
  const get = globalThis.fetch.bind(globalThis);
  const hidden = () => globalThis.document?.visibilityState === `hidden`;
  return async (url, init = {}) => {
    const headers = new Headers(init.headers);
    const [, first, last] = /^bytes=([0-9]+)-([0-9]*)$/.exec(headers.get(`range`)) ?? [];
    let sent = 0; // the bytes passed on
    let size = Infinity; // of the body, where the server says
    let failures = 0;
    let reader, stop, over;
    let asked = null; // the request under way, for `seen`
    const tell = (more) => asked && seen(Object.assign(asked, more));
    const ended = () => {
      tell({ ms: Date.now() - (asked?.at ?? 0), ...(asked?.packed && { bytes: asked.packed }) });
      asked = null;
    };
    // rejects if what it waits for takes too long
    const soon = (promise) => {
      let timer;
      const late = new Promise((_, reject) => {
        timer = setTimeout(() => {
          stop?.abort();
          reject(new Error(`the connection went quiet`));
        }, quiet);
      });
      return Promise.race([promise, late]).finally(() => clearTimeout(timer));
    };
    const again = async (err) => {
      ended();
      stop?.abort();
      reader = null;
      if (over) throw err; // nobody is reading any more
      failures = hidden() ? 0 : failures + 1;
      if (failures >= tries) throw err;
      const limited = err.limited && Math.min(err.limited > 0 ? err.limited : 10 * 2 ** Math.max(failures - 1, 0), 120);
      if (limited || failures > 1) waiting(limited);
      await new Promise((resolve) => setTimeout(resolve, limited ? limited * 1000 : Math.min(failures, 5) * 1000 || 1000));
    };
    // What arrives a second time. Only a request for a range asks for just the
    // rest: GitHub Pages compresses whole files, and counts in compressed bytes.
    let skip = 0;
    const open = async () => {
      stop = new AbortController();
      if (first !== undefined) headers.set(`range`, `bytes=${Number(first) + sent}-${last}`);
      const at = Date.now();
      asked = { id: `${at}-${Math.random()}`, url: String(url), at, status: 0, bytes: 0 };
      tell();
      const res = await soon(get(url, { ...init, headers, signal: stop.signal }));
      // compressed on the way, what is read is more than what came
      asked.packed = res.headers.has(`content-encoding`) ? Number(res.headers.get(`content-length`)) || 0 : 0;
      tell({ status: res.status });
      if (res.status === 429) throw Object.assign(new Error(`429, too many requests`), { limited: Number(res.headers.get(`retry-after`)) || -1 });
      if (res.status >= 500) throw new Error(`${res.status} ${res.statusText}`);
      if (sent && !res.ok) throw new Error(`${res.status} ${res.statusText}`);
      skip = first !== undefined && res.status === 206 ? 0 : sent;
      reader = res.body?.getReader();
      return res;
    };
    let res;
    while (!res) res = await open().catch(again);
    if (!res.ok || !reader) ended();
    if (!res.ok || !reader) return new Response(res.body && new ReadableStream({ start: (to) => to.close() }), res);
    // compressed on the way, its length isn't that of what is read
    if (!res.headers.has(`content-encoding`)) size = Number(res.headers.get(`content-length`)) || Infinity;
    return new Response(new ReadableStream({
      async pull(to) {
        for (;;) {
          try {
            if (!reader) await open();
            let { done, value } = await soon(reader.read());
            if (done && sent < size && size !== Infinity) throw new Error(`the connection closed early`);
            if (done) {
              ended();
              return to.close();
            }
            asked.bytes += value.length;
            const old = Math.min(skip, value.length);
            skip -= old;
            value = value.subarray(old);
            if (!value.length) continue;
            sent += value.length;
            failures = 0;
            return to.enqueue(value);
          } catch (err) {
            if (sent === size) {
              ended();
              return to.close();
            }
            await again(err);
          }
        }
      },
      cancel() {
        over = true;
        ended();
        stop?.abort();
      },
    }), res);
  };
}
