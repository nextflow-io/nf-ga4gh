# TES conformance tests

A small Nextflow pipeline (`main.nf`) plus a checker (`verify.py`) that run
the nf-ga4gh TES executor against a **real** TES server and confirm that
Nextflow and the server agree on what happened to every task.

CI runs it against four TES servers on every pull request
(`.github/workflows/tes.yml`):

| Server | Version | Deployment | Work directory |
|---|---|---|---|
| [Funnel](https://github.com/calypr/funnel) | v0.12.3 | binary, local Docker worker | local filesystem |
| [TESK](https://github.com/elixir-cloud-aai/TESK) | chart v0.5.0 (tesk-api 2.1.0) | Helm on kind | S3 (MinIO) |
| [Poiesis](https://github.com/jaeaeich/poiesis) | `main`@c506d9d (v0.2.0 has an input-mount bug, see `tes.yml`) | Helm on kind | S3 (MinIO) |
| [Gen3 Workflow](https://github.com/uc-cdis/gen3-workflow) | 2026.11, with mock authentication | container in front of Funnel | S3 (MinIO), through Gen3 Workflow |

## What is checked

| Task | Behaviour | Checked |
|---|---|---|
| `SUCCESS` | exits 0, has `resourceLabels` and an output with `type: 'file'` | `COMPLETE`; process labels and global `tes.tags` merged into the TES task's tags |
| `CONSUME` | reads `SUCCESS`'s output | outputs and inputs are staged between tasks |
| `EXIT_CODE` | exits 42 (`errorStrategy 'ignore'`) | `EXECUTOR_ERROR`; Nextflow reports exactly 42, not a generic 1 |
| `RETRY` | exits 7 twice, then 0 | three distinct TES tasks; Nextflow exit status and attempt number match each one |
| `BRACE` | writes `a1.txt` to `a3.txt`, declares `*{1,2}.txt` | Nextflow collects exactly `a1.txt` and `a2.txt`, although TES doesn't support brace groups |
| `OPTIONAL` | declares an optional output and `{x,y}.txt`, writes only `x.txt` | the missing files don't fail the task; Nextflow collects `x.txt` |
| `DIRECTORY` | creates the directories of its outputs with `mkdir`: `chunks/*.txt`, `stats/count`, `results` (`type: 'dir'`) and `index` (a directory without a `type`) | the server hasn't created them before; Nextflow collects all of them |
| `STORE` | has a `storeDir` | its outputs, a file and a glob, land in the `storeDir`, where Nextflow looks for them |

For every task attempt, the trace's `native_id` must be the TES task ID,
and `GET /v1/tasks/{id}?view=FULL` must report the expected state with an
exit code, in the last executor log of the last task log, equal to the one
Nextflow recorded.

## Running it yourself

Install the plugin (`make install`), start a TES server, then:

```bash
# Funnel (or any TES server that can read the local work directory)
tests/tes-conformance/run.sh http://localhost:8000
```

```bash
# TES servers that stage files through S3, e.g. TESK or Poiesis
export S3_ENDPOINT=http://localhost:9000 S3_BUCKET=my-bucket
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
tests/tes-conformance/run.sh http://localhost:8080/ga4gh/tes -c tests/tes-conformance/s3.config
```

Set `TES_USER`/`TES_PASSWORD` or `TES_TOKEN` for servers that need auth
when `verify.py` queries them (configure the plugin's own credentials with
an extra `-c` config file; `token.config` is one, for `TES_TOKEN`).

The Gen3 Workflow job covers the plugin's `tes.oauthToken` and a work
directory behind Gen3 Workflow's S3 endpoint. It doesn't cover real Gen3
tokens, permissions or DPoP, which need a Gen3 deployment.
