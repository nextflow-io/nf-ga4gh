# GA4GH plugin for Nextflow
 
## Summary
 
This plugin implements the support for GA4GH APIs for Nextflow.

It currently supports the [Task Execution Service (TES) API](https://github.com/ga4gh/task-execution-schemas) and the [Data Repository Service (DRS) API](https://github.com/ga4gh/data-repository-service-schemas).

The [Task Execution Schema](https://github.com/ga4gh/task-execution-schemas) (TES) project by the [GA4GH](https://www.ga4gh.org) standardization initiative is an effort to define a standardized schema and API for describing batch execution tasks in a portable manner.

The [Data Repository Service](https://github.com/ga4gh/data-repository-service-schemas) (DRS) API by the [GA4GH](https://www.ga4gh.org) standardization initiative provides a generic interface for retrieving scientific data objects (genomic files, etc.) via a persistent, resolvable identifier, regardless of which repository hosts them.

## Try it in your browser

[The demo](https://nextflow-io.github.io/nf-ga4gh/) runs Nextflow with this plugin, a TES server ([Funnel](https://github.com/calypr/funnel)) and a small DRS server in a browser tab, with nothing to install. It is a prototype: don't enter real credentials. How it works is in [`demo/`](demo/README.md).

Choosing a TES server? [The compatibility matrix](https://nextflow-io.github.io/nf-ga4gh/matrix/) shows which ones work with your storage, compute and database.

## Get Started

To use this plugin, add it to your `nextflow.config`:

```groovy
plugins {
    id 'nf-ga4gh'
}
```

Configure the TES executor:

```groovy
process.executor = 'tes'
```

> [!NOTE]
>
> While the TES API is designed to abstract workflow managers from direct storage access, Nextflow still needs to access the shared work directory used by your TES endpoint.
> 
> For example, if your TES endpoint is located in Azure and uses Azure Blob storage to store the work directory, you still need to provide the necessary Azure credentials for Nextflow to access the Blob storage.

> [!TIP]
>
> Declare directory outputs with `type: 'dir'`, for example `path 'results', type: 'dir'`. A TES task has to say before it runs whether each output is a file or a directory, so the plugin sends outputs of the default type (`any`) as files. TES servers that upload outputs to object storage, such as S3, can then fail on outputs that turn out to be directories (see [#11](https://github.com/nextflow-io/nf-ga4gh/issues/11)).

## Examples

These examples need a TES server at `http://localhost:8000`, for example [Funnel](#tes-server) on your own machine.

### Run a pipeline on a TES server

`nextflow.config`:

```groovy
plugins {
    id 'nf-ga4gh'
}

process {
    executor  = 'tes'
    container = 'ubuntu:24.04'
}

tes.endpoint = 'http://localhost:8000'
```

`main.nf`:

```groovy
process HELLO {
    input:
    val name

    output:
    path "${name}.txt"

    script:
    """
    echo 'Hello, ${name}!' > ${name}.txt
    """
}

workflow {
    HELLO(Channel.of('TES', 'DRS')).view { it.text }
}
```

Each greeting is a TES task:

```bash
nextflow run main.nf
```

### Read a file from a DRS server

With the same `nextflow.config`, this pipeline counts the lines of an open-access file from the US National Cancer Institute's DRS server:

```groovy
process COUNT_LINES {
    input:
    path maf

    output:
    stdout

    script:
    """
    gzip -dc ${maf} | wc -l
    """
}

workflow {
    COUNT_LINES(file('drs://nci-crdc.datacommons.io/085615ac-a63a-4092-81c6-7763dfc548a0')).view()
}
```

## Configuration

```groovy
plugins {
    id 'nf-ga4gh'
}

process {
    executor = 'tes'
    container = 'quay.io/nextflow/bash'
}

tes {
    // See `Authentication` section
    endpoint = 'http://localhost:8000'

    // Connect/read/write timeout duration (in seconds) to TES endpoint. Default 10s.
    timeout = 30

    // Override the default task polling interval (5s)
    pollInterval = '10s'

    // TES task tags
    tags {
        tag1 = 'abc'
        tag2 = 'xyz'
    }
}
```

### Endpoint

The default endpoint is `http://localhost:8000`. Trailing slashes are ignored.

```groovy
tes {
    endpoint = '<endpoint>'
}
```

### Authentication

The TES API supports multiple forms of authentication:

#### Basic

```groovy
tes {
    basicUsername = '<username>'
    basicPassword = '<password>'
}
```

#### API key

```groovy
tes {
    apiKeyParamMode = '<mode>' // 'query' or 'header'
    apiKeyParamName = '<param-name>'
    apiKey = '<key>'
}
```

#### OAuth

```groovy
tes {
    oauthToken = '<token>'
}
```

### Server errors

When the TES server can't be reached or answers with status 429, 500, 502, 503 or 504 to a request for the status of a task, the plugin tries again at the next poll, and the run only fails if a task's status can't be read for 5 minutes. After three such errors in a row, it stops polling all tasks for 10 seconds, then checks with a single request whether the server is back. Other errors, for example 401 or 404, fail at once. The plugin doesn't retry a failed task submission, because the server may have created the task even if the response was lost, so a submission that fails during an outage still ends the run.

### Task failures

When a task script fails (`EXECUTOR_ERROR`), the task has the exit code that the TES server reports. When the server fails or cancels the task itself (`SYSTEM_ERROR` or `CANCELED`), for example because it can't pull the image or upload an output, Nextflow reports that instead, with the TES task ID and the end of the server's system logs. The exit status is then missing: it shows as `-`, and `task.exitStatus` is `Integer.MAX_VALUE`. The same holds if the server reports no exit code for an `EXECUTOR_ERROR`. If a command fails with an exit code and the server then ends the task as `SYSTEM_ERROR`, for example because an output is missing, `task.exitStatus` is that exit code.

`errorStrategy` and `maxRetries` apply as usual, so a process can retry only the failures without an exit status:

```groovy
process {
    errorStrategy = { task.exitStatus == Integer.MAX_VALUE ? 'retry' : 'finish' }
    maxRetries = 3
}
```

The plugin removes query strings from the URLs in the logs that it shows, because they can hold the signature of a presigned URL.

### Output globs

TES only supports the wildcards `*`, `?` and `[ ]` in output paths. The plugin sends them as they are, apart from the first directory (see below), and declares one TES output for each alternative of a brace group, for example `*.bam` and `*.bai` for `*.{bam,bai}`. In a wildcard path, it sends an escaped `*`, `?`, `[` or `\` as a bracket expression (`[*]`, `[?]`, `[[]`, `[\\]`), because servers handle backslash escapes differently. What to know about outputs:

- The `url` of a wildcard path is a directory, not a file, as TES 1.1 requires: the server puts each match there, at its path without the `path_prefix`. For `split.*.tsv`, the task has the path `/work/split.*.tsv`, the prefix `/work` and the URL of the task's work directory.
- `**` isn't supported by TES. The plugin sends it unchanged and logs a warning: how many directory levels it matches depends on the server, so files in subdirectories may be missing.
- Some servers only support part of the wildcards. Funnel v0.12.3 only expands paths that contain `*`, so it takes `[ab].txt` and `a?.txt` for file names, and it doesn't support `[!ab]`. Poiesis takes a path with `[ ]` for a wildcard even without a path prefix, so it doesn't find a file whose name has brackets, for example `a[1].txt`. Funnel v0.11.8 also percent-encodes spaces and other special characters in the names of files that match a wildcard, for example `a%20b.txt`; Funnel v0.12.3 doesn't. TES on Azure only supports `*` and `?`, so the plugin doesn't add the wildcards described below when the work directory is in Azure Blob storage.
- Servers may fail a task when an output file is missing, but not when a wildcard matches nothing. The plugin therefore declares file names that may be missing, those of `optional` outputs and alternatives such as `x.txt` in `{x,y}.txt`, as wildcards that only match this name, for example `x.tx[*t]`.
- Servers create the directories of an output before the task runs, up to the first wildcard, so a script that creates them with `mkdir` would fail. The plugin therefore declares an output's first directory, or an output with `type: 'dir'`, as a wildcard that only matches this name, for example `chunk[*s]/*.txt` for `chunks/*.txt`.
- Funnel creates an empty directory with the name of such a wildcard, for example `chunk[*s]`, which the script sees in its work directory. If an output without `type: 'dir'` also matches this name, such as `path 'chunk*'`, Funnel v0.11.8 returns the empty directory too or fails the task, and Funnel v0.12.3 fails the task, as it does for any directory that such an output matches.

### Resource options

The plugin sends the `cpus`, `memory` and `disk` directives to the TES server. Set the other [TES resources](https://ga4gh.github.io/task-execution-schemas/docs/) for the whole run in the `tes` scope, and for a process with the `ext` directive, in the process or in the config:

```groovy
tes {
    zones = ['us-west-1', 'us-west-2']
    backendParameters {
        vm_size = 'Standard_D4s_v3'
    }
    // Ask the server to fail tasks with parameters it doesn't support. Default false.
    backendParametersStrict = true
}

process {
    withLabel: spot {
        // On a preemptible instance first, then on a standard one
        ext.tesPreemptible = { task.attempt == 1 }
    }
    withName: TRAIN {
        ext.tesBackendParameters = [vm_size: 'Standard_NC6s_v3']
    }
}
```

| Run-wide | Process | TES resource |
|---|---|---|
| `tes.preemptible` | `ext.tesPreemptible` | `preemptible` |
| `tes.zones` | `ext.tesZones` | `zones` |
| `tes.backendParameters` | `ext.tesBackendParameters` | `backend_parameters` |
| `tes.backendParametersStrict` | `ext.tesBackendParametersStrict` | `backend_parameters_strict` |

A process value replaces the run-wide one, except that backend parameters are merged by key, whatever its case; `null` removes a run-wide parameter. If several places set the same `ext` option for a process, for example two selectors, Nextflow only keeps one of them, without merging. What to know about servers:

- An option that isn't set isn't sent, and the server's default applies: TES on Azure runs such tasks on preemptible instances, so set `preemptible = false` there to avoid them.
- The backend parameters depend on the server and its compute backend, for example `vm_size` for TES on Azure and `gpu_count` for some backends of Funnel. `GET /service-info` lists them as `tesResources_backend_parameters`.
- Servers may ignore `preemptible` and `zones`.

### Ignored directives

These process directives have no effect with the TES executor. The plugin logs a warning when a process sets one:

| Directive | What to use instead |
|---|---|
| `accelerator`, `machineType`, `clusterOptions` | `ext.tesBackendParameters`, if the server has an equivalent |
| `queue` | `ext.tesBackendParameters` or `ext.tesZones`, if the server has an equivalent |
| `containerOptions` | TES has no equivalent |
| `time` | TES has no equivalent: tasks have no time limit, unless the server sets one |

The warning appears once per process and directive, except for `time`, which pipelines often set for every process: it appears once per run. A process that also sets the `ext` option in the table gets no warning, so it can keep the directive for other executors. To remove a directive for TES only, set it to `null` in a config profile, for example `process.withName: TRAIN { containerOptions = null }`.

### Task metrics

When Nextflow collects task metrics (with `trace`, `report` or `timeline` enabled, or a plugin that asks for them), the plugin declares `.command.trace` as a TES output and creates it at the start of the task, so that the metrics measured inside the container (`%cpu`, `peak_rss`, `peak_vmem`, `rss`, `vmem`, I/O counters, `cpu_model` and `realtime`) reach the trace and the report. Without metrics, the file isn't declared. Some things to know:

- Nextflow's task wrapper needs `ps` in the task image to collect metrics; without it, the task fails with exit status 1. It also uses `awk`, `grep`, `sed`, `tr` and `head`.
- `realtime` from the trace file is the run time of the task script alone. If a task fails before its script starts, the trace file stays empty, and `realtime` is the time between the polls that saw the task start (`INITIALIZING` counts) and finish, which includes the server's file transfers.
- With the `scratch` directive, the wrapper writes the trace file in the scratch directory, which the plugin doesn't copy back, so no metrics are reported. The same holds with Fusion and its own trace on (Nextflow 26.10.7 then skips the wrapper's trace).

### Preempted tasks

When the TES server reports a task as `PREEMPTED`, for example because a spot instance was reclaimed, Nextflow submits it again, whatever its `errorStrategy`. There is no limit on these retries. They don't change `task.attempt`, but they do count towards `maxRetries` if the task later fails for another reason.

## Tested against

Every pull request runs the plugin against real GA4GH servers, not just mocks:

| API | Server | What is verified | Workflow |
|---|---|---|---|
| TES | [Funnel](https://github.com/calypr/funnel) v0.12.3 | [TES conformance suite](tests/tes-conformance): exit codes, retries, tags, task IDs, file staging | [`tes.yml`](.github/workflows/tes.yml) |
| TES | [TESK](https://github.com/elixir-cloud-aai/TESK) v0.5.0 (Kubernetes, S3 work dir) | same suite | [`tes.yml`](.github/workflows/tes.yml) |
| TES | [Poiesis](https://github.com/jaeaeich/poiesis) `main`@c506d9d (Kubernetes, S3 work dir) | same suite | [`tes.yml`](.github/workflows/tes.yml) |
| TES | [Gen3 Workflow](https://github.com/uc-cdis/gen3-workflow) 2026.11 in front of Funnel (bearer token, S3 work dir; mock authentication) | same suite | [`tes.yml`](.github/workflows/tes.yml) |
| TES | Funnel | [nf-canary](https://github.com/seqeralabs/nf-canary) end-to-end pipeline | [`build.yml`](.github/workflows/build.yml) |
| DRS | [Syfon](https://github.com/calypr/syfon) + MinIO | `drs://` resolution, metadata and reads through presigned S3 URLs; registering published files and reading them back | [`drs.yml`](.github/workflows/drs.yml) |
| DRS | [GA4GH Starter Kit DRS](https://github.com/ga4gh/ga4gh-starter-kit-drs) 0.3.2 | Controlled-access reads with GA4GH Passports from the Starter Kit's [Passport broker](https://github.com/ga4gh/ga4gh-starter-kit-passport-broker), and refusals without the right visa | [`drs.yml`](.github/workflows/drs.yml) |

See [`tests/tes-conformance`](tests/tes-conformance) to run the TES suite against your own server.

## TES Server

You can deploy a local [Funnel](https://ohsu-comp-bio.github.io/funnel) server using the following commands:

```bash
curl -fsSL https://ohsu-comp-bio.github.io/funnel/install.sh | bash

funnel server run
```

## DRS (Data Repository Service)

`drs://` URIs can be used directly as process inputs, without any extra configuration:

```groovy
workflow {
    align(file("drs://drs.example.org/object-id"))
}
```

The plugin resolves each URI with the DRS API: `GET /ga4gh/drs/v1/objects/{id}`, then, when the chosen access method has an `access_id`, `GET .../access/{access_id}` for its URL. It prefers `https` access methods, then `s3`, `gs` and `ftp`. It reads the object from the URL it gets: over HTTP(S) with any headers the DRS server returns, from `ftp://` and `file://` URLs directly, and from `s3://`, `gs://` or `az://` URLs through Nextflow's own file systems, which need the matching plugin in your config (`nf-amazon`, `nf-google` or `nf-azure`).

As with other remote files, Nextflow copies a `drs://` input into the pipeline's work directory before the task runs (`stage-*` directories), and the task reads that copy. With the TES executor, the TES server therefore receives the copy in the work directory, not the `drs://` URI, and doesn't need to support DRS itself.

### Configuration

```groovy
drs {
    // Credentials for each DRS host, sent only to that host
    hosts {
        // Bearer token. Takes precedence over username/password if both are set.
        'drs.example.org' {
            accessToken = '<token>'
        }

        // HTTP Basic auth credentials, for DRS servers that gate access this way
        // instead of (or in addition to) a bearer token.
        'drs.example.com:8443' {
            username = '<username>'
            password = '<password>'
        }

        // GA4GH Passport, or a list of them, for controlled-access data.
        'drs.example.net' {
            passport = secrets.GA4GH_PASSPORT
        }
    }

    // Scheme used to contact the DRS metadata API. Defaults to 'https';
    // set to 'http' to target a plain-HTTP DRS server (e.g. local development).
    metadataScheme = 'https'
}
```

Put host names in quotes. They have to match the host of the `drs://` URI exactly, apart from upper and lower case; wildcards and subdomains don't match. With a port, the credentials are only for that port; without one, they are for any port on the host.

If you use a single DRS server, you can also set `accessToken`, or `username` and `password`, directly in the `drs` scope:

```groovy
drs {
    accessToken = '<token>'
}
```

> [!WARNING]
>
> Credentials set directly in the `drs` scope are sent to every host that a `drs://` URI names, including URIs in a samplesheet you got from someone else. Nextflow warns when they go to more than one host. Set `drs.hosts` instead if you don't control every `drs://` URI in your inputs: once it is set, a host it doesn't list gets no credentials, not even those set directly in the `drs` scope.

### Passports

A [GA4GH Passport](https://ga4gh.github.io/data-security/ga4gh-passport) is a signed token that says which controlled-access data its holder may use. Set `passport` for a host in `drs.hosts` to read such data. It is tested against the GA4GH Starter Kit, but not yet against a production server: please report how it goes in [#141](https://github.com/nextflow-io/nf-ga4gh/issues/141).

- Keep it out of your config with a [secret](https://docs.seqera.io/nextflow/secrets): `nextflow secrets set GA4GH_PASSPORT <passport>`.
- The plugin sends it in the body of `POST /objects/{id}` and `POST /objects/{id}/access/{access_id}`, as DRS has it, with the host's token or password if it has those too. If the server doesn't take the `POST` (status 405 or 501), it reads the object without the Passport.
- It is only sent to that host. There is no `drs.passport` for all hosts.
- The plugin doesn't renew a Passport. If a server refuses one that has expired, the error says so.

> [!NOTE]
>
> The DRS filesystem is read-only — write operations (`newOutputStream`, `delete`, `copy`, `move`, etc.) are not supported, so `drs://` URIs can't be used as `publishDir` targets or process outputs. To give published files a `drs://` URI, register them as below.

### Registering published files

> [!NOTE]
>
> This is experimental. It uses `POST /objects/register`, which is in the [draft of DRS 1.6](https://ga4gh.github.io/data-repository-service-schemas/preview/feature/issue-416-drs-upload/docs/) and optional there, so many servers don't have it. It is tested against [Syfon](https://github.com/calypr/syfon).

The plugin can register each file that a pipeline publishes, with `publishDir` or a workflow output, with a DRS server. It sends the file's name, size, SHA-256 checksum and URL, not its bytes: they stay where you publish them, and the server has to be able to read them there.

```groovy
drs {
    hosts {
        'drs.example.org' { accessToken = '<token>' }
    }

    publish {
        // Host name, with an optional port. Nothing is registered without it.
        server = 'drs.example.org'

        // Only these files. Default: all.
        include = ['*.bam', '*.vcf.gz']

        // Other fields of the DRS objects, sent as they are
        fields = [description: 'RNA-seq of sample 1', controlled_access: ['/organization/my-org/project/my-project']]

        // A table of the `drs://` URIs and the files they are for
        index = 'results/drs.tsv'

        // Carry on when a file can't be registered. Default: true, the run fails.
        failOnError = false
    }
}
```

What to know:

- Each file of a published directory is registered on its own, not as a bundle.
- The plugin reads each file once for its checksum, which for object storage is a download.
- DRS has access methods for `s3://`, `gs://`, `https://`, `ftp://` and local files, but not for `az://`. The URL of a local file is only of use where that path exists.
- With `-resume`, files that are published again are registered again. Syfon gives the same file the same ID; other servers may not.

## Resources

- [GA4GH Homepage](https://www.ga4gh.org)
- [Task Execution Service (TES)](https://www.ga4gh.org/product/task-execution-service-tes)
- [Data Repository Service (DRS)](https://github.com/ga4gh/data-repository-service-schemas)

## License

[Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0)
