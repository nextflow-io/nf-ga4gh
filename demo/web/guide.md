<!-- The words of the guide that opens with the page. ../guide.mjs says how the links work; `node preview.mjs` shows it. -->

## Start here

- [Run hello.nf](<run:nextflow run hello.nf> "player-play") Two tasks, sent to a TES server over the GA4GH TES API
- [Run drs.nf](<run:nextflow run drs.nf> "database") Reads a GA4GH DRS object and publishes a new one

The same TES server takes tasks from other clients too:

- [Run with Sprocket](<run:sprocket run hello.wdl --target hello> "settings") The two tasks of hello.nf, as a WDL workflow
- [Run with Python](<run:python3 py-tes.py> "brand-python") One task, sent with the py-tes library

Then watch the results in the [TES tasks](#tab/tes), [DRS objects](#tab/drs) and [Diagram](#tab/live) tabs,
or try [more examples](#button/more-examples).

Choosing a TES server of your own? See [which one fits your data and your compute](matrix/).

Arranged it the way you like? [Copy a link to it](#button/share-this), to share or to keep.

> [!IMPORTANT]
> **Don't enter real passwords, keys or tokens.** The demo doesn't need any, and they could end up
> in logs or in a diagram you export.
>
> **This machine has no network access,** so `s3://`, `https://` and outside `drs://` files won't load.
> Try the sample files in `~/drs` instead.
