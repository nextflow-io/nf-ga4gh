// The TES server in the machine. demo.json says which one it is, under `tes`
// (build.mjs); machines built before it did have Funnel.
import { text } from "./files.js";

export const tes = {
  name: "Funnel",
  endpoint: "http://localhost:8000", // as in Nextflow's tes.endpoint: the API is at /v1/ under it
  dashboard: true,                   // it has a web page of its own, at /tasks
  tasksRunIn: "nocontainer",         // for the diagram
};
export const known = text("demo.json").then((info) => Object.assign(tes, JSON.parse(info).tes)).catch(() => tes);

// The diagram is drawn with Funnel: what it says of another server
const says = {
  "Funnel": () => tes.name,
  "tes.endpoint = 'http://localhost:8000'": () => `tes.endpoint = '${tes.endpoint}'`,
  "  'http://localhost:8000'": () => `  '${tes.endpoint}'`,
  "run by nocontainer, on the machine itself": () => (tes.tasksRunIn === "nocontainer" ? "run by nocontainer, on the machine itself" : `run in ${tes.tasksRunIn}`),
  "or TESK, Poiesis, …": () => `or ${["Funnel", "TESK", "Poiesis"].filter((name) => name !== tes.name).slice(-2).join(", ")}, …`,
  "nocontainer": () => tes.tasksRunIn,
};
const esc = (s) => s.replace(/[&<>]/g, (c) => `&#${c.charCodeAt()};`);
export const named = (svg) => svg.replace(/(<text[^>]*>)([^<]*)/g, (all, tag, text) => {
  const other = says[text.replaceAll("&#x27;", "'").replaceAll("&#39;", "'")];
  return other ? tag + esc(other()) : all;
});
