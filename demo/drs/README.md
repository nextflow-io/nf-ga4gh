# drs-lite

A small [GA4GH DRS](https://ga4gh.github.io/data-repository-service-schemas/) 1.4 server, written for the in-browser demo. Every regular file under a directory is a DRS object, and its ID is its path under that directory: `files/inputs/sequences.fa` is `drs://localhost:5000/inputs/sequences.fa`.

It's two Go files using only the standard library, so it's also handy for trying `drs://` inputs with nf-ga4gh on your own machine.

> [!WARNING]
>
> drs-lite is for demos and local testing only. It serves every file under its directory to anyone who can reach it, except those in `controlled/`, for which it gives a Passport to anyone who asks. It hasn't been checked against the DRS conformance tests. Keep it on `localhost`.

## Run it

With Go 1.22 or later, from this directory:

```bash
mkdir -p files/inputs
cp inputs/sequences.fa files/inputs/
go run . -root files
# drs-lite: serving /…/files at drs://localhost:5000/
```

| Flag | Default | What it is |
| --- | --- | --- |
| `-root` | `drs` | The directory whose files are the DRS objects (created if missing) |
| `-addr` | `localhost:5000` | The address to listen on |
| `-host` | the value of `-addr` | The `host:port` used in the `drs://` and `http://` URLs it hands out. Set it when clients reach the server by another name, e.g. `-addr :5000 -host drs.local:5000` |

A file written under the directory, for example by a `publishDir`, is an object straight away. There is no upload API.

## Try it with curl

A DRS client takes two steps: it asks for the object, then for the URL of one of its access methods.

```bash
curl -s localhost:5000/ga4gh/drs/v1/objects/inputs/sequences.fa
# {"id": "inputs/sequences.fa", "size": …, "checksums": [{"checksum": "…", "type": "sha-256"}],
#  "access_methods": [{"type": "https", "access_id": "https"}, {"type": "file", "access_url": {"url": "file:///…"}}], …}

curl -s localhost:5000/ga4gh/drs/v1/objects/inputs/sequences.fa/access/https
# {"url": "http://localhost:5000/data/inputs/sequences.fa"}

curl -s localhost:5000/data/inputs/sequences.fa
```

| Endpoint | What it returns |
| --- | --- |
| `GET /ga4gh/drs/v1/service-info` | The service's description |
| `GET /ga4gh/drs/v1/objects/{id}` | The object: size, times (the file's modification time), SHA-256, MIME type (when the extension is a known one) and two access methods |
| `GET /ga4gh/drs/v1/objects/{id}/access/https` | The URL of the object's bytes |
| `GET /ga4gh/drs/v1/objects` | Every object. Not part of DRS 1.4: the demo page's **DRS objects** tab uses it |
| `GET /data/{id}` | The bytes (with HTTP range requests) |

| `GET /passport` | A GA4GH Passport, valid for an hour. With `?visa=none`, one without the visa for `controlled/` |
| `OPTIONS /ga4gh/drs/v1/objects/{id}` | For an object that needs a Passport, whose Passports it takes |
| `POST /ga4gh/drs/v1/objects/{id}` and `…/access/https` | The same as with `GET`, for a body of `{"passports": ["…"]}` |
| `GET /.well-known/jwks.json` | The public key of its Passports |

The two access methods:

- `https`, resolved through `/access/https`. Despite its type, the URL it returns is plain `http://`: the server has no TLS.
- `file`, a `file://` URL for a client on the same machine. nf-ga4gh reads `https` first.

## Controlled access

An object under `controlled/` needs a [GA4GH Passport](https://ga4gh.github.io/data-security/ga4gh-passport), a signed token with *visas* that say what its holder may use. drs-lite issues Passports as well as checking them (`passport.go`):

```bash
id=localhost:5000/ga4gh/drs/v1/objects/controlled/variants.tsv
curl -s $id   # 401: this object needs a GA4GH Passport
passport=$(curl -s localhost:5000/passport)
curl -s -H 'Content-Type: application/json' -d "{\"passports\": [\"$passport\"]}" $id
```

- The object has only the `https` access method, and the URL that it leads to works for 5 minutes.
- A Passport that is expired, changed or from another issuer gets a 401, and one without the visa a 403.
- It makes a new key each time it starts, so older Passports stop working then.

What isn't real is who gets one: anyone who asks. A real broker has people sign in, and a data access committee decides on each visa.

Errors use DRS's error object, for example `{"msg": "no object x", "status_code": 404}`.

## Use it with nf-ga4gh

Point the plugin at the server over plain HTTP, since drs-lite has no TLS, in `nextflow.config`:

```groovy
plugins {
    id 'nf-ga4gh'
}

drs {
    metadataScheme = 'http'
}
```

Then use a `drs://` URI as an input:

```groovy
process count_sequences {
    input:
    path fasta

    output:
    stdout

    script:
    """
    grep -c '>' ${fasta}
    """
}

workflow {
    count_sequences(file('drs://localhost:5000/inputs/sequences.fa')) | view
}
```

Nextflow resolves the URI through the plugin and copies the object into the work directory before the task runs, with any executor. With the TES executor, the TES server then gets an ordinary file. drs-lite is read-only to Nextflow: publish results into its directory with `publishDir` to make them objects.

## In the demo

`../build.mjs` builds it for linux/arm64 (`../fetch-assets.sh`) and runs it on the demo machine with `-root /home/user/drs`. See the **DRS** section of [the demo's README](../README.md#drs) for how `drs.nf` uses it, and why the demo doesn't use an existing DRS server.
