# GA4GH conformance checks

`ga4gh_conformance.py` checks what a [TES](https://github.com/ga4gh/task-execution-schemas) or [DRS](https://github.com/ga4gh/data-repository-service-schemas) server does: that exit codes are right, files arrive where they should, and bytes match their checksums. It is one file for Python 3.8 or later, with nothing to install. It needs neither Nextflow nor nf-ga4gh.

```bash
curl -O https://raw.githubusercontent.com/nextflow-io/nf-ga4gh/main/conformance/ga4gh_conformance.py
```

## TES

```bash
python3 ga4gh_conformance.py tes http://localhost:8000
```

This runs about 15 small tasks, with the `alpine` image. Add `--storage` to check input and output files too:

```bash
python3 ga4gh_conformance.py tes http://localhost:8000 --storage s3://my-bucket/tmp
```

The files, a few bytes each, go in a folder of their own there. The checker has no access to the storage, so it can't delete them.

## DRS

Give it the ID of an object to read, and of a bundle if the server has any:

```bash
python3 ga4gh_conformance.py drs https://locate.be-md.ncbi.nlm.nih.gov --object 1ef2f97c5c2a8ac0bdb670a6773d2b0d
```

For [GA4GH Passports](https://ga4gh.github.io/data-security/ga4gh-passport), add an object that needs one and a file with a Passport for it. It checks that the object opens with the Passport, and doesn't without it or with a false signature:

```bash
python3 ga4gh_conformance.py drs https://drs.example.org --object ID --controlled ID --passport passport.txt
```

## Results

| | |
|---|---|
| `PASS` | The server does it |
| `FAIL` | It doesn't, and the specification requires it |
| `MISS` | It doesn't, and it is optional or the specification isn't clear |
| `SKIP` | Not checked, with the reason |

The exit status is 0 if nothing failed, 1 if something did, and 2 if the server didn't answer. `--json FILE` writes the results to a file, and `table.py FILE...` makes a table of several.

For a server that needs a login, set `GA4GH_TOKEN` to a bearer token, or use `--user` with the password in `GA4GH_PASSWORD`. They go only to the server itself, not to where a DRS object's bytes are.

## Each week

[`compatibility.yml`](../.github/workflows/compatibility.yml) checks the servers that nf-ga4gh is tested with, and puts the table on the [`compatibility`](https://github.com/nextflow-io/nf-ga4gh/tree/compatibility) branch.

## Other suites

These check the shape of every answer against the API's schemas, which this doesn't:

- TES: ELIXIR's [openapi-test-runner](https://github.com/elixir-cloud-aai/openapi-test-runner)
- DRS: GA4GH's [drs-compliance-suite](https://github.com/ga4gh/drs-compliance-suite)

[`tests/tes-conformance`](../tests/tes-conformance) checks the plugin: that Nextflow and a server agree on what happened to each task.
