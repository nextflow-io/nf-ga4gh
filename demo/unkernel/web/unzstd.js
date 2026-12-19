// Decompresses one zstd part of the snapshot for main.js.
import { decompress } from "./fzstd.mjs";

onmessage = ({ data: { bytes, size } }) => {
  try {
    // without an output buffer: fzstd is several times faster that way
    const out = decompress(bytes);
    if (out.length !== size) throw new Error(`decompressed to ${out.length} bytes, not ${size}`);
    postMessage({ out }, [out.buffer]);
  } catch (err) {
    postMessage({ error: err.message });
  }
};
