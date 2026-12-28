// The guide's words, from web/guide.md, as HTML for web/index.html, which has them where
// it says <!-- guide.md -->. That file is plain Markdown, with three kinds of links more:
//
//   - [Run it](<run:nextflow run hello.nf> "player-play") What it does
//         in a list: a button that runs a command, with an icon of site.mjs's
//   [TES tasks](#tab/tes)               opens a tab
//   [more examples](#button/more-examples)     a button that main.js knows by this name
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { Marked } from "marked";

const esc = (text) => text.replaceAll("&", "&amp;").replaceAll('"', "&quot;").replaceAll("<", "&lt;");
const icon = (name) => `<svg class="icon" aria-hidden="true"><use href="icons.svg#${name}"/></svg>`;
const starts = (item) => item.tokens[0]?.tokens?.[0]?.href?.startsWith("run:");

const renderer = {
  paragraph({ tokens }) {
    return `<p class="hint">${this.parser.parseInline(tokens)}</p>\n`;
  },
  heading({ tokens, depth }) {
    return `<h${depth + 1}>${this.parser.parseInline(tokens)}</h${depth + 1}>\n`;
  },
  link({ href, tokens }) {
    const text = this.parser.parseInline(tokens), [, kind, name] = /^#(tab|button)\/([\w-]+)$/.exec(href) ?? [];
    if (kind) return `<button type="button" class="link" ${kind === "tab" ? "data-show" : "id"}="${name}">${text}</button>`;
    if (/^(run:|#)/.test(href)) throw new Error(`guide.md: what is the link to ${href}?`);
    return `<a href="${esc(href)}" target="_blank" rel="noopener">${text}</a>`;
  },
  list(list) {
    if (!list.items.every(starts)) return false; // an ordinary one
    return `<div class="starts">${list.items.map(({ tokens: [{ tokens: [link, ...rest] }] }) => `
      <button type="button" class="start${link.title === "bug" ? " chaos" : ""}" data-cmd="${esc(link.href.slice(4))}">
        ${icon(link.title ?? "player-play")}
        <span><b>${this.parser.parseInline(link.tokens)}</b><span class="hint">${this.parser.parseInline(rest).trim()}</span></span>
      </button>`).join("")}\n</div>\n`;
  },
  // > [!IMPORTANT], as on GitHub
  blockquote({ text }) {
    const [, kind, words] = /^\[!(\w+)\]\s*([^]*)$/.exec(text) ?? [];
    if (!kind) return false;
    const inner = words.split(/\n\s*\n/).map((p) => `<p>${marked.parseInline(p)}</p>`).join("\n");
    return `<div class="notice" role="note" aria-labelledby="notice-title">
      <p id="notice-title" class="notice-title">${icon("message-report")} ${kind[0]}${kind.slice(1).toLowerCase()}</p>
      ${inner}\n</div>\n`;
  },
};
const marked = new Marked({ renderer });

// `web/index.html` with the guide in it; `dir` is where both are
export async function withGuide(dir) {
  const [page, words] = await Promise.all(["index.html", "guide.md"].map((file) => readFile(join(dir, file), "utf8")));
  const parts = page.split("<!-- guide.md -->");
  if (parts.length !== 2) throw new Error("index.html should say <!-- guide.md --> once");
  return parts.join(marked.parse(words.replace(/^<!--[^]*?-->\s*/, "")));
}
