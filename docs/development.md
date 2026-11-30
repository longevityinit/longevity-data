# Local development

## Python environment

This setup is verified with stable Python 3.10 on Linux. The scripts require
Python 3.10 or newer syntax; other versions have not yet been checked with the
pinned dependencies. Node.js is not required for the current static charts.

From the repository root:

```bash
python3 --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt -r requirements.lock.txt
```

Use `python3.10` explicitly if `python3` points to another interpreter. Select
`.venv/bin/python` as your editor's interpreter. Activate the environment in each
new shell, or use `.venv/bin/python` directly.

`requirements.txt` declares direct dependency ranges. `requirements.lock.txt`
records resolved direct and transitive versions for this environment. For an
intentional update, install `requirements.txt` in a clean virtual environment,
regenerate the version list using `python -m pip freeze`, and verify it before
replacing the lock file. This list has no package hashes and does not guarantee
compatibility across operating systems.

## Configuration

Local builds and verification need no `.env` file. For bucket access only,
create it if it does not already exist:

```bash
test -e .env || cp env.example .env
```

Fill in the `B2_*` values only when bucket access is needed. `.env` and `.venv/` are gitignored.

## Verify the environment

These checks do not download data or upload anything:

```bash
python -m pip check
python -m compileall -q src
python -c "import boto3, dotenv, requests, xxhash, yaml, pandas; print('Dependency imports OK')"
python src/pipeline/download/ingest_manual.py --help
```

Run the regression tests (fixture downloads; no network or bucket access):

```bash
python -m unittest discover -s tests -v
```

These cover local pipeline execution and storage isolation, not the scientific
validity of upstream data.

## Build locally

Run the stages in order from the repository root:

```bash
python src/pipeline/download/owid/life_expectancy.py
python src/pipeline/standardise/owid/life_expectancy.py
python src/pipeline/charts/life_expectancy.py
```

All build stages save artifacts and publication manifests without bucket access.
All stages always use `output/`; the former `--local` option has been removed.
It is not an offline flag: downloading needs access to OWID, and the chart stage
fetches pinned D3/Observable Plot assets on its first run. Once those assets and
the snapshot are present, standardisation and chart generation can run offline.
All local outputs, including snapshot metadata, live under the fully ignored
`output/` directory:

```text
output/data/snapshots/
output/data/standardised/
output/charts/vendor/
output/charts/lib/longevityplot.js
output/charts/life-expectancy/
```

The chart build copies our tracked `src/charts/longevityplot.js` into the preview
on each build. Rebuild after changing that source file. Tracked provenance in `data/` is updated only by the preparation command below.

Manual imports use the same output directory:

```bash
python src/pipeline/download/ingest_manual.py \
  --source ihme --dataset all_cause_deaths \
  --zip /path/to/export.zip --url 'https://example.org/source-permalink'
```

Builds never modify the tracked snapshots in `data/`.

## Publish explicitly

Each successful stage writes `publish.json` beside its artifacts:

- Snapshot: `output/data/snapshots/<source>/<dataset>/<date>/publish.json`
- Standardised data: `output/data/standardised/<source>/<dataset>/publish.json`
- Chart: `output/charts/life-expectancy/publish.json`

A chart manifest publishes
only the chart and browser assets, not the source snapshot. Publish each stage's
manifest separately if you need its artifacts in the bucket.

Validate a build and inspect its destination keys without credentials:

```bash
python src/pipeline/publish.py --manifest output/charts/life-expectancy/publish.json --dry-run
```

Before uploading, prepare the snapshot metadata for Git review. This works with
snapshot, standardised-data, or chart manifests; derived manifests follow their
hash-pinned dependencies to the source snapshot:

```bash
python src/pipeline/record_metadata.py --manifest output/charts/life-expectancy/publish.json
```

This copies snapshot metadata, any bundled licence, and the selected snapshot
pointer into `data/snapshots/`. It never copies CSVs, stages changes, or commits.
Review the Git diff, stage the intended provenance files, and commit them.
Existing versioned records with different content are rejected; use a new
snapshot version. Updating `current.yaml` is allowed and must also be reviewed.

Snapshot metadata, licences, and frozen pointers are normalized to LF before
manifest hashes are recorded, matching Git normalization on every platform.
Raw CSV and upstream JSON bytes are preserved. Regenerate older manifests and
downstream builds if their provenance used CRLF line endings.

Publishing requires matching bytes in the working tree, Git index, and `HEAD`.
Unrelated uncommitted code does not block it. A chart's source provenance is
checked too, although publishing a chart does not upload its raw snapshot.
The Git pointer means the selected snapshot; the bucket pointer means the
published snapshot. They can differ until publication completes.

Old manifests without provenance links must be regenerated. Rerun
standardisation and the chart build; standardisation also prepares the snapshot
manifest. The dry run above checks artifacts but deliberately does not require
committed provenance, so it can be used before review.

To upload, configure `.env` using `env.example`, then run:

```bash
python src/pipeline/publish.py --manifest output/charts/life-expectancy/publish.json
```

Publishing an `output/` manifest targets the configured bucket's normal object
keys; it is not a separate remote development environment. Use a development
bucket if appropriate. The key needs object read and write permissions.

The publisher checks every file's SHA-256 and size before remote access. It
uploads files with checksum metadata and content types, verifies them using
object HEAD requests, and writes `publish.receipt.json` after each success.
Retry the same command after failure: matching remote objects are skipped;
missing or changed remote objects are uploaded again. Remote state, not the
receipt alone, determines what can be skipped. Objects from older uploads
without checksum metadata are uploaded once by the new publisher.

Snapshot manifests freeze `current.yaml` and publish that pointer last. Retrying
an older snapshot intentionally selects that version; avoid concurrent publishers
targeting the same dataset. Completed existing snapshots can gain a manifest by
rerunning their importer (manual imports can use the original `--date`). No
re-download is needed when the dated snapshot already exists.

Do not edit or rebuild artifacts during publication. If files change, validation
fails; rebuild the manifest before retrying. Manifests, receipts, and frozen
pointer copies are generated and gitignored. Receipts contain no credentials.

Chart HTML is uploaded after its assets, but chart paths are still mutable:
this is resumable publication, not atomic chart releases. Versioned chart assets
and concurrent-publisher coordination remain future work.

A fresh clone contains metadata but no source CSVs or generated charts. The
IHME snapshot is not needed for the OWID chart. Remote snapshot restoration
remains to be implemented.

## Preview

Once chart artifacts and their JavaScript dependencies have been generated,
preview them over HTTP:

```bash
python -m http.server 8000 --bind 127.0.0.1 --directory output/charts
```

Open <http://127.0.0.1:8000/life-expectancy/>. Starting the server does not build
the chart; that URL is unavailable until its output exists. Stop with Ctrl+C.

## Headline graph (first version)

```bash
python src/pipeline/download/owid/headline.py
python src/pipeline/indicators/headline.py
python src/pipeline/charts/headline.py
python -m http.server 8000 --bind 127.0.0.1 --directory output/charts
```

Open <http://127.0.0.1:8000/headline-life-expectancy/>. Rebuild after changing
the headline modules, CSS, or template. No new runtime libraries are required;
the renderer uses the existing pinned D3 asset. The old Plot chart is unchanged.

The generated JSON records input snapshot versions, source descriptions, and
Git revision/dirty status. A dirty revision is not a reproducible code release;
commit and rebuild before publication. CSV downloads contain standardized input
observations; JSON includes calculated series and frontier winners.

Use `output/charts/headline-life-expectancy/publish.json` with the existing dry-run
and metadata preparation commands. This first version is for local review;
source licences and historical geographic alignment still
need confirmation before public release.

For data sources, calculation rules, coverage, URL parameters, and chart interactions, see [Headline graph](headline-graph.md).

## JavaScript checks

Node.js 22.13+ and npm are needed only for JavaScript development checks; building
and serving the static charts still uses Python, with no JavaScript bundler.
Install the development tools from the committed `package-lock.json`, which
records exact direct and transitive versions and package integrity hashes:

```bash
npm ci
npm test
npm run lint
npm run format:check
npx playwright install chromium
npm run test:browser
```

The browser suite serves source modules and deterministic fixture observations on
port 8765. It uses the pinned D3 asset under `output/charts/vendor/`, so build a
chart first to prepare that asset. It does not download production datasets or
access bucket credentials. The server command uses `python` from your active
virtual environment; set `PYTHON` to an interpreter path if needed. Linux CI may
need `npx playwright install --with-deps chromium` for browser system libraries.

To run the same suite in WebKit (useful for Safari compatibility checks):

```sh
npx playwright install webkit
npm run test:browser -- --browser=webkit --workers=1
```

On supported Linux systems, `npx playwright install --with-deps webkit` also
installs its system libraries. Playwright WebKit is not the Safari application;
checks on macOS Safari and a physical iPhone remain useful for release testing.
The default browser command and CI continue to use Chromium.

Run `npm run format` after editing the headline JavaScript or CSS. New modules
and CSS must be included in the chart builder's asset list and publication
manifest. Browser dependencies are development-only; the published page loads
native ES modules and the existing D3 asset directly.

## Continuous integration

`.github/workflows/checks.yml` runs Python tests, JavaScript tests, ESLint,
read-only Prettier checks, and Chromium browser tests on pull requests and pushes
to `main`. It can also be run manually from GitHub Actions. Python, JavaScript,
and browser checks run as three independent jobs on standard Ubuntu runners.
Python uses version 3.10; JavaScript checks use Node.js 22. Superseded runs are
cancelled and each job has a 15-minute timeout.

The browser job runs in the official Playwright 1.64.1 Noble container, pinned
by image digest. It uses the image's Node.js and preinstalled browsers/system
libraries, plus Python 3.10 for the standard-library fixture server. It installs
locked npm dependencies and checks that the Playwright package matches the image
version. Browser tests use one worker in CI and a five-minute suite timeout,
within the job's 15-minute limit. There is no per-run apt or browser installation.
The only chart input download is pinned D3, verified with SHA-256, for deterministic fixture tests.
When updating Playwright, update its package/lockfile, image tag/digest, and
version check together. Measure complete job time, including the image pull,
on the next Actions run; local test timings do not establish a CI speedup.
It does not download production datasets, run publication commands, or use
repository secrets or bucket credentials. Checkout credentials are not persisted;
the workflow token has read-only repository access.

Standard GitHub-hosted runners are free for this public repository. No caches or
artifacts are uploaded. See [GitHub Actions billing](https://docs.github.com/en/billing/concepts/product-billing/github-actions).

## Share graphs online

See [Graph hosting](graph-hosting.md) for graph preparation on merges, deliberate data
refresh/adoption, manual GitHub Pages deployment, and local site preview.
## Age-65 graph

The age-65 graph shares the headline controls, renderer, styles, and publication
utilities. Its percentiles use sex-specific population aged 65+, and its values
are remaining years rather than expected age at death. See
[age-65 definitions](age-65-graph.md) for sources and limitations.

After preparing the birth chart's input snapshots with the existing headline
commands, download the two additional snapshots and build locally:

```bash
python src/pipeline/download/owid/headline.py headline_age65_female headline_age65_male
python src/pipeline/indicators/age65.py
python src/pipeline/charts/headline.py --age 65
```

Preview `/headline-life-expectancy-age-65/` using the same server serving
`output/charts/`. The original `python src/pipeline/charts/headline.py` command
still builds the birth chart. No upload is performed by these commands. The
age-65 chart has its own publication manifest at
`output/charts/headline-life-expectancy-age-65/publish.json`; the existing explicit
publication command and committed-provenance requirements apply to it too.

## Life-expectancy change previews

After building the corresponding headline indicators, build the change pages with:

```sh
.venv/bin/python src/pipeline/charts/change.py
.venv/bin/python src/pipeline/charts/change.py --age 65
```

Serve `output/charts` as above, then open `/life-expectancy-change/`.
Both measures are shown together. The earlier `--age 65` preview path also builds
the combined chart so existing local links continue to work. These previews are not yet part of the Pages release.
See [change graph](change-graph.md) for the calculations.
