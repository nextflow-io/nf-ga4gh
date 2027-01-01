// The examples' code, coloured as GitHub does it: just enough of Nextflow's
// language, WDL, Python and sh for the files in examples/, and JSON for what the
// compliance tests send.
const STRINGS = String.raw`"""[^]*?"""|'''[^]*?'''|"(?:\\[^]|[^"\\])*"|'(?:\\[^]|[^'\\])*'`;
const LANGUAGES = {
  nf: {
    comment: String.raw`//.*|/\*[^]*?\*/`,
    string: STRINGS,
    keyword: String.raw`\b(?:process|workflow|include|from|def|if|else|for|in|return|new|true|false|null)\b`,
    constant: String.raw`\b(?:input|output|script|shell|exec|when|stub|take|main|emit)(?=:)|\b\d[\d.]*(?:MB|GB)?\b`,
    variable: String.raw`\b(?:params|task|it)\b`,
    function: String.raw`\b[A-Z][A-Z\d_]+\b|\b\w+(?=\()`,
  },
  wdl: {
    comment: String.raw`#.*`,
    string: STRINGS,
    keyword: String.raw`\b(?:version|task|workflow|input|output|command|requirements|runtime|scatter|call|in|if|then|else|import|as)\b`,
    constant: String.raw`\b(?:String|Int|Float|Boolean|File|Array|Map|Pair|Object)\b|\b\d[\d.]*\b|\b(?:true|false)\b`,
    variable: String.raw`~\{[^}]*\}`,
    function: String.raw`\b\w+(?=\()`,
  },
  py: {
    comment: String.raw`#.*`,
    string: STRINGS,
    keyword: String.raw`\b(?:import|from|as|def|return|if|else|elif|for|in|while|not|and|or|with|None|True|False)\b`,
    constant: String.raw`\b\d[\d.]*\b`,
    function: String.raw`\b\w+(?=\()`,
  },
  json: {
    function: String.raw`"(?:\\[^]|[^"\\])*"(?=\s*:)`,
    string: String.raw`"(?:\\[^]|[^"\\])*"`,
    constant: String.raw`-?\b\d[\d.]*\b|\b(?:true|false|null)\b`,
  },
  sh: {
    comment: String.raw`^[ \t]*#.*`,
    string: String.raw`"(?:\\[^]|[^"\\])*"|'[^']*'`,
    keyword: String.raw`\b(?:for|in|do|done|if|then|else|fi|case|esac|while|break)\b`,
    variable: String.raw`\$\{[^}]*\}|\$\w+|\b\w+(?==)`,
    constant: String.raw`\s-{1,2}[a-zA-Z][\w-]*|\b\d+(?:\.\d+)?\b`,
  },
};
const WITHIN = /\\[^]|\$\{[^}]*\}|\$\w+/g; // what a string in double quotes fills in, and what it escapes
const esc = (s) => s.replace(/[&<>]/g, (c) => `&#${c.charCodeAt()};`);
const span = (kind, html) => `<span class="code-${kind}">${html}</span>`;

export function highlight(code, file) {
  const language = LANGUAGES[file.split(".").pop()];
  if (!language) return esc(code);
  const tokens = new RegExp(Object.entries(language).map(([kind, pattern]) => `(?<${kind}>${pattern})`).join("|"), "gm");
  let html = "", at = 0;
  for (const found of code.matchAll(tokens)) {
    const [text] = found, kind = Object.keys(language).find((k) => found.groups[k] !== undefined);
    html += esc(code.slice(at, found.index)) + (kind === "string" && text[0] === '"' ? string(text) : span(kind, esc(text)));
    at = found.index + text.length;
  }
  return html + esc(code.slice(at));
}

function string(text) {
  let html = "", at = 0;
  for (const { 0: part, index } of text.matchAll(WITHIN)) {
    html += esc(text.slice(at, index)) + (part[0] === "\\" ? esc(part) : span("variable", esc(part)));
    at = index + part.length;
  }
  return span("string", html + esc(text.slice(at)));
}
