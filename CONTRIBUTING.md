# nf-ga4gh

Contributions are welcome. Fork [this repository](https://github.com/nextflow-io/nf-ga4gh) and open a pull request to propose changes. Consider submitting an [issue](https://github.com/nextflow-io/nf-ga4gh/issues/new) to discuss any proposed changes with the maintainers before submitting a pull request.

## Development

Build and install the plugin to your local Nextflow installation:

```bash
make install
```

Run with Nextflow as usual:

```bash
nextflow run seqeralabs/nf-canary -plugins nf-ga4gh@<version>
```

## Pull Requests

Community contributions must adhere to the following standards:

- Every change must be proposed through a **pull request (PR)**

- All functionality (e.g. config options) must be **documented** in the README (or the `docs` folder if needed)

- Every PR must be **approved** by at least one maintainer or a delegated reviewer

- Every PR must **pass** the required CI checks, which include building the plugin, unit tests, and an end-to-end test with a Nextflow pipeline

- PRs must be **squashed** when merged to `main`

- Community PRs must **not** update the version file -- the version should only be updated in a separate release commit when making a release

## Publishing

The plugin follows semantic versioning -- `major.minor.patch`, where `major` is bumped for breaking changes, `minor` is bumped for new functionality, and `patch` is bumped for bug fixes.

In practice, it is acceptable to bump only the minor version for small breaking changes (e.g. removing an old feature). Users can pin a minor version in their config to receive the latest patch release without breaking changes:

```groovy
plugins {
    // use the latest 1.4.x release
    id 'nf-ga4gh@~1.4.0'
}
```

To publish a new plugin version:

1. Make sure everything for the release is merged to `main`, and that CI is green there.

2. Bump the [version file](./VERSION) on a `release-<version>` branch and open a PR titled `release: <version>` (e.g. `release: 1.6.2`). Squash-merge it once CI passes.

3. Create a [registry access token](https://docs.seqera.io/nextflow/plugins/plugin-registry) for this release, as the plugin's owner, with the shortest expiry on offer. Add it as the [repository secret](https://github.com/nextflow-io/nf-ga4gh/settings/secrets/actions) `NPR_API_KEY`. The GitHub CLI asks for the value, which keeps it out of your shell history:

    ```bash
    gh secret set NPR_API_KEY --repo nextflow-io/nf-ga4gh
    ```

4. Make a [GitHub release](https://github.com/nextflow-io/nf-ga4gh/releases) titled `Version <version>`, with a new tag `<version>` on `main` (e.g. `1.6.2`). With the GitHub CLI:

    ```bash
    gh release create <version> --target main --title "Version <version>" --notes-file <notes.md>
    ```

    This starts the [`Publish a release`](.github/workflows/release.yml) workflow, which tests the plugin, publishes it to the [Nextflow registry](https://registry.nextflow.io/plugins/nf-ga4gh), and builds the demo again. Pre-releases aren't published until they become full releases.

    If a job fails, fix the cause and re-run the failed jobs. A version that is already in the registry is left as it is.

    The README becomes the plugin's description in the registry, which rejects the release with `INVALID_DESCRIPTION` unless it has the sections `Summary`, `Get Started`, `Examples` and `License`. Changing it, or anything else, after the tag was made needs a new version.

5. Once the publish job has finished, revoke the token in the registry, and then delete the secret. Do both even if the release failed and you won't retry it soon:

    ```bash
    gh secret delete NPR_API_KEY --repo nextflow-io/nf-ga4gh
    ```

6. Check that the new version installs, and close the release's [milestone](https://github.com/nextflow-io/nf-ga4gh/milestones):

    ```bash
    nextflow plugin install nf-ga4gh@<version>
    ```

### The registry token

Use a new token for each release, and don't keep one in GitHub. Anyone who can push a branch here can run a workflow that reads a repository secret, and so can a compromised action in a workflow that uses it. Revoking the token is what makes it useless: deleting the secret only removes GitHub's copy.

A repository admin can also add required reviewers to the `nextflow-registry` [environment](https://github.com/nextflow-io/nf-ga4gh/settings/environments), so that each publish waits for an approval. That doesn't stop other workflows from reading a repository secret.

The plugin's provider in `release.yml` has to be the one that the registry has on file for the owner, so change both when the owner changes.

### Publishing by hand

If the workflow can't be used, check out the release's tag and publish it from there (the build needs Java 21):

```bash
git fetch --tags && git checkout <version>
export NPR_API_KEY=<registry token>
./gradlew releasePlugin -PpluginProvider='Oregon Health & Science University (Ellrott Lab)'
```

Revoke the token afterwards here too.

An `npr.apiKey` in `~/.gradle/gradle.properties` takes precedence over `NPR_API_KEY`. If it reports `BUILD FAILED`, check the registry page before retrying: the upload may have gone through. A retry that fails with `409 DUPLICATE_PLUGIN` means the version is already published.

### Ownership

See the [Nextflow documentation](https://docs.seqera.io/nextflow/plugins/plugin-registry) to learn how to authenticate with the Nextflow registry. Currently, only one person at a time can "own" the plugin and publish new versions.
