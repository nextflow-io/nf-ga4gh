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

3. Check out the release commit and run the tests (the build needs Java 21):

    ```bash
    git checkout main && git pull
    cat VERSION
    ./gradlew test
    ```

4. Set the plugin's provider to the one the Nextflow registry has on file for you, as the plugin's current owner. The registry rejects a release whose provider doesn't match. Set it once per machine in `~/.gradle/gradle.properties` (outside the repository), for example:

    ```properties
    pluginProvider=Oregon Health & Science University (Ellrott Lab)
    ```

    Or pass it to a single build with `./gradlew releasePlugin -PpluginProvider='...'`, or in CI with the `ORG_GRADLE_PROJECT_pluginProvider` environment variable. Without it, the provider is `nextflow`.

5. Build and publish the plugin with your [registry access token](https://docs.seqera.io/nextflow/plugins/plugin-registry):

    ```bash
    export NPR_API_KEY=<your registry token>
    make release
    ```

    The README becomes the plugin's description in the registry, which rejects the release with `INVALID_DESCRIPTION` unless it has the sections `Summary`, `Get Started`, `Examples` and `License`.

    If it reports `BUILD FAILED`, check the [registry page](https://registry.nextflow.io/plugins/nf-ga4gh) before retrying: the upload may have gone through. A retry that fails with `409 DUPLICATE_PLUGIN` means the version is already published.

6. Make a [GitHub release](https://github.com/nextflow-io/nf-ga4gh/releases) titled `Version <version>`, with a new tag `<version>` on `main` (e.g. `1.6.2`), and close the release's [milestone](https://github.com/nextflow-io/nf-ga4gh/milestones). With the GitHub CLI:

    ```bash
    gh release create <version> --target main --title "Version <version>" --notes-file <notes.md>
    ```

7. Check that the new version installs:

    ```bash
    nextflow plugin install nf-ga4gh@<version>
    ```

See the [Nextflow documentation](https://docs.seqera.io/nextflow/plugins/plugin-registry) to learn how to authenticate with the Nextflow registry. Currently, only one person at a time can "own" the plugin and publish new versions.
