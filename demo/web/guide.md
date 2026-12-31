<!-- The words of the guide that opens with the page. ../guide.mjs says how the links work; `node preview.mjs` shows it. -->

## Start here

- [Run hello.nf](<run:nextflow run hello.nf> "player-play") Two tasks, over the GA4GH TES API
- [Run drs.nf](<run:nextflow run drs.nf> "database") Reads and publishes GA4GH DRS objects

See [more examples](#tab/examples), some with real data, or [which TES server fits you](matrix/).

Your own files can go in too: **Open a folder** in the menu hands the machine a folder from your computer, which a workflow then reads and writes where it sits. Nothing is uploaded, and nothing leaves the tab. It needs the [File System API](https://developer.mozilla.org/en-US/docs/Web/API/File_System_API), which [Chrome and Edge have](https://caniuse.com/native-filesystem-api).

> [!TIP]
> **This page is a demo.** For real work, run Nextflow with the plugin installed on your own machine or cluster, against a TES server you can reach.
