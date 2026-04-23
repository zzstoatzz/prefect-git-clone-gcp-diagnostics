# prefect git clone → GCP Cloud Run Jobs diagnostic

Tooling to reproduce and diagnose `prefect` deployments failing with

```
RuntimeError: Failed to clone repository '...' with exit code 1.
```

inside GCP Cloud Run Jobs. Prefect currently discards `git`'s stderr on clone
failure unless it matches one of a handful of hardcoded substrings, so by
default users hit this failure mode with no signal about what git actually
complained about. This repo installs a lightweight monkey-patch to surface
that stderr, plus `/tmp` usage snapshots to rule out tmpfs exhaustion.

Related upstream PRs:

- [PrefectHQ/prefect#21687](https://github.com/PrefectHQ/prefect/pull/21687) — fixes a shared-storage race in concurrent `to_deployment()` (gather)
- [PrefectHQ/prefect#21689](https://github.com/PrefectHQ/prefect/pull/21689) — surfaces the same sanitized git stderr upstream, so eventually this patch won't be needed

## What the script does

`diagnose.py`

- Monkey-patches `GitRepository._clone_repo` to print git's raw stderr on
  failure, with inline basic-auth credentials scrubbed from URL-like
  substrings
- Runs `Flow.afrom_source` in a configurable pattern (sequential or
  `asyncio.gather`)
- Logs per-iteration cumulative state — `/tmp` usage, process RSS,
  `len(sys.modules)`, and open file descriptor count — so you can tell
  apart "tmpfs filling up", "memory growing from retained imports", and
  "file descriptor leak"

Configuration (all env vars):

| var | default | meaning |
|-----|---------|---------|
| `REPO` | *(required)* | git URL to clone. Include auth inline, e.g. `https://x-access-token:<PAT>@github.com/<org>/<repo>.git` |
| `ENTRYPOINT` | *(required)* | entrypoint passed to `Flow.afrom_source`. If it doesn't resolve, we still measure the clone — any post-clone load error is reported but not treated as a clone failure |
| `MODE` | `sequential` | `sequential` or `gather` |
| `N_ITERATIONS` | `20` | how many iterations |
| `SNAPSHOT_TMP` | `1` | `1` to log `/tmp` usage each iteration, `0` to skip |

## Running in GCP Cloud Run Jobs

```bash
# 1. Set your project + region
PROJECT=<your-gcp-project>
REGION=us-central1
REPO_HOST=us-central1-docker.pkg.dev

# 2. Build and push the image
gcloud auth configure-docker ${REPO_HOST} --quiet
docker buildx build --platform=linux/amd64 \
  -t ${REPO_HOST}/${PROJECT}/<artifact-repo>/prefect-clone-diag:v1 \
  --push .

# 3. Create the Cloud Run Job. Replace REPO with your (possibly private) URL.
#    The PAT in the URL is just for testing -- rotate after. For production
#    use a prefect GitHubCredentials block instead.
gcloud run jobs create prefect-clone-diag \
  --image=${REPO_HOST}/${PROJECT}/<artifact-repo>/prefect-clone-diag:v1 \
  --region=${REGION} \
  --task-timeout=600s \
  --max-retries=0 \
  --memory=512Mi \
  --set-env-vars='MODE=sequential,N_ITERATIONS=20,REPO=https://x-access-token:<PAT>@github.com/<org>/<repo>.git,ENTRYPOINT=path/to/file.py:flow_fn'

# 4. Run it and watch logs
gcloud run jobs execute prefect-clone-diag --region=${REGION} --wait

gcloud logging read \
  'resource.type=cloud_run_job AND resource.labels.job_name="prefect-clone-diag"' \
  --limit=500 --format='value(textPayload)' --freshness=10m | tac
```

## What we're looking for

Each iteration prints a line like:

```
[before_08] tmp used=1MB free=510MB entries=0 rss=182MB sys.modules=1247 open_fds=11
```

Diagnostic signal:

- **`/tmp` usage grows each iteration** → tmpfs exhaustion (cleanup isn't
  running). Bump `--memory` while investigating.
- **`rss` grows each iteration** → memory pressure. One theory: loaded
  flow modules stay pinned in `sys.modules` even after the tmpdir is
  removed (the files are gone but module objects / code objects /
  closures remain referenced). Independent, but worth watching.
- **`sys.modules` grows each iteration** → same root cause as above.
  Expected a bit on the first couple of loads; steady growth across
  many iterations is the flag.
- **`open_fds` grows each iteration** → fd leak somewhere (less likely
  but cheap to rule out).

Then, whenever git fails, the `[git-stderr]` line tells you which
category the failure falls in:

- `HTTP 429` / `secondary rate limit` / `abuse detection` → GitHub rate
  limiting. Mitigation: slow down, use a GitHub App token, or cache the
  clone outside `afrom_source`.
- `RPC failed` / `early EOF` / `index-pack failed` → transient network
  at the TCP/HTTPS layer. Retry with backoff; consider a different
  egress path.
- `Authentication failed` / `repository not found` / `Permission denied`
  → auth or permissions.

## Running locally (not in GCP)

```bash
docker build -t prefect-clone-diag:local .
docker run --rm \
  -e REPO='https://x-access-token:<PAT>@github.com/<org>/<repo>.git' \
  -e ENTRYPOINT='path/to/file.py:flow_fn' \
  -e N_ITERATIONS=20 \
  prefect-clone-diag:local
```

## License

MIT — do whatever is useful.
