<!-- The words of the guide that opens with the page. ../guide.mjs says how the links work; `node preview.mjs` shows it. -->

## Start here

- [Run hello.nf](<run:nextflow run hello.nf> "player-play") Two tasks, over the GA4GH TES API
- [Run drs.nf](<run:nextflow run drs.nf> "database") Reads and publishes GA4GH DRS objects

See [more examples](#tab/examples), some with real data, or [which TES server fits you](matrix/).

Your own files can go in too, from the menu. **Add files** gives the machine a read-only copy of the files you pick, in any browser, on a phone too. **Open a folder** hands it a live folder from your computer, which a workflow then reads and writes where it sits; that requires the [File System API](https://developer.mozilla.org/en-US/docs/Web/API/File_System_API) ([Chrome and Edge](https://caniuse.com/native-filesystem-api)). Nothing is uploaded, and nothing leaves the tab.

> [!TIP]
> **This page is a demo.** For real work, run Nextflow with the plugin installed on your own machine or cluster, against a TES server you can reach.
