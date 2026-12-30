// What the machine's network can reach, and where the page gets it.
//
// The machine has no proxy to the internet: these are the hosts the page fetches for it,
// and nothing else. A host is here only if it lets web pages read it. Two of them need
// more than passing the request on, so they go through sw.js: NCI's server says its files
// are in storage that pages may not read, and GitHub says a compressed length that isn't
// the length of what the machine gets. Where sw.js cannot answer for the machine --
// Firefox does not give a worker made from a blob: URL, which is how the kernel's workers
// are made, its page's service worker -- those two are left out, and run() says so.
import { routes as drsRoutes } from "./drs.js";

// Sites that answer the machine as they are
const PLAIN = ["1000genomes.s3.amazonaws.com", "ftp.sra.ebi.ac.uk", "hgdownload.soe.ucsc.edu", "api.gdc.cancer.gov"];

// Why each of the two needs the page, in a line, and where to read why this browser
// will not let it: the specification has a worker made from a blob: URL inherit its
// owner's service worker, and w3c/ServiceWorker#1554 is where the browsers that do
// not are kept.
export const WHY = {
  "tcga.nf": "It reads NCI's server through the page, which this browser will not let the page do for the machine.",
  "genome.nf": "It reads GitHub through the page, which this browser will not let the page do for the machine.",
};
export const SOURCES = [
  ["specification", "https://w3c.github.io/ServiceWorker/#control-and-use"],
  ["W3C support", "https://github.com/w3c/ServiceWorker/issues/1554"],
];
export const NEEDS_WORKER = Object.keys(WHY);

export const hostRoutes = (viaWorker) => ({
  ...Object.fromEntries(PLAIN.map((host) => [host, `https://${host}`])),
  ...drsRoutes(),
  ...(viaWorker ? {
    "nci-crdc.datacommons.io": new URL("crdc", location.href).href,
    "raw.githubusercontent.com": new URL("github", location.href).href,
  } : {}),
});
