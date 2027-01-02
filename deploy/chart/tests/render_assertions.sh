#!/usr/bin/env bash
# Golden helm-render assertions for the loom chart. Requires `helm` on PATH — the
# repo's pinned build is v4.2.1 (`buck2 build deploy//buck2/bin:helm`).
# Not run in CI (the deploy// cell is off the //src sweep and needs the homelab
# external cell); run locally / in the release path:
#   bash deploy/chart/tests/render_assertions.sh
set -euo pipefail
CHART="$(cd "$(dirname "$0")/../chart" && pwd)"
fail() { echo "ASSERT FAIL: $*" >&2; exit 1; }
# Every stage of these pipelines must read its input to EOF. Under `pipefail` a
# reader that stops early (`grep -q` on its first match, an awk `exit`) closes
# the pipe while the stage upstream is still writing; that writer dies of
# SIGPIPE, the pipeline reports 141, and `set -e` ends the script silently —
# no ASSERT FAIL, no ALL ASSERTIONS PASSED. So: no `grep -q`, and the awk
# extractors below stop PRINTING at their boundary (a `done` flag) rather than
# exiting.
has()  { grep "$1" >/dev/null || fail "expected to find: $1"; }
hasnt() { if grep "$1" >/dev/null; then fail "expected NOT to find: $1"; fi; }

# Extract just the Job document (from its `kind: Job` to the next `---`).
job() { echo "$1" | awk '/^kind: Job$/{f=1} f && !x; /^---$/{if(f)x=1}'; }
# Extract the query-api Deployment document (podAffinity lives only there, but the
# `component: query-api` label also tags the Service — scope to the Deployment).
qapi_deploy() { echo "$1" | awk '/^kind: Deployment$/{d=1} d && /component: query-api/{p=1} p && !x; /^---$/{if(p)x=1}'; }
# Extract the ingest Deployment document. `component: ingest` also appears in the
# query-api / worker podAffinity selectors, so scope on the Deployment's own
# metadata name (2-space indent) rather than on the component label.
ingest_deploy() { echo "$1" | awk '/^kind: Deployment$/{d=1} d && /^  name: .*-ingest$/{p=1} p && !x; /^---$/{if(p)x=1}'; }
# Extract the allow-s3 / allow-otlp NetworkPolicy documents (scope, don't rely on
# a fixed window).
allow_s3() { echo "$1" | awk '/name: .*-allow-s3$/{f=1} f && !x; /^---$/{if(f)x=1}'; }
allow_otlp() { echo "$1" | awk '/name: .*-allow-otlp$/{f=1} f && !x; /^---$/{if(f)x=1}'; }
# Extract ONE container's block from a Deployment document piped in on stdin.
# Containers sit at 8 spaces of indent and nested keys are deeper, so the next
# `- name: ` at that exact indent is the next container's boundary. Stop at an
# 8-space comment too, not just `- name:` — otherwise a sidecar's leading comment
# block lands inside "this container" and a stray mention of an env var in prose
# satisfies an assertion that should have failed.
container() { awk -v n="$1" '$0 == "        - name: " n && !x {f=1;next} f && (/^        - name: /||/^        #/){f=0;x=1} f'; }
# ONE probe block from a container block piped in on stdin: from `<kind>Probe:` at
# 10 spaces of indent to the next key at that same indent. Like the extractors
# above it stops PRINTING at the boundary (pipefail), and
# `!x` keeps a second `<kind>Probe:` from re-opening the window.
# Two more boundaries, both for the same reason container() stops at an 8-space
# `#`: a 10-space COMMENT (the probe comment blocks sit right after these
# includes, and prose mentioning `path: /whatever` must not satisfy a `has`), and
# any non-blank line indented LESS than 10 spaces (when a probe is a container's
# last key there is nothing at 10 spaces after it, and without this the window
# runs on to container()'s own boundary and emits the pod-spec tail).
probe() { awk -v k="$1" '$0 == "          " k "Probe:" && !x {f=1;next} f && (/^          [a-zA-Z#]/ || (/[^ ]/ && match($0, /^ */) && RLENGTH < 10)) {f=0;x=1} f'; }
# Assert one container's startupProbe: non-empty, on the given path+port, with the
# boot budget — and that its LIVENESS probe names the same path+port, so the two
# cannot drift onto different listeners. Also pins the steady-state liveness
# cadence (spec item 2): the startup budget is the knob for a slow boot, so a
# future slow-boot "fix" must not inflate initialDelaySeconds/periodSeconds here.
assert_startup() {
  sp="$(echo "$2" | probe startup)"
  [ -n "$sp" ] || fail "$1: no startupProbe block"
  echo "$sp" | has "path: $3"
  echo "$sp" | has "port: $4"
  echo "$sp" | has 'periodSeconds: 5'
  # Not the kubelet's 1s default: the gate that decides whether a booting
  # container is killed must not be stingier than the liveness probe it guards
  # (ingest/query-api liveness is 3s; on a throttled node a 1s startup poll
  # would time out on a /livez that is in fact answering).
  echo "$sp" | has 'timeoutSeconds: 3'
  echo "$sp" | has "failureThreshold: $5"
  lp="$(echo "$2" | probe liveness)"
  [ -n "$lp" ] || fail "$1: no livenessProbe block"
  echo "$lp" | has "path: $3"
  echo "$lp" | has "port: $4"
  echo "$lp" | has 'initialDelaySeconds: 15'
  echo "$lp" | has 'periodSeconds: 20'
}
# The LOOM_ADMIN_ADDR value(s) in whatever is piped in, one bare host:port per
# line. `grep -A1` emits `--` group separators, hence the second filter.
admin_addr() { grep -A1 'name: LOOM_ADMIN_ADDR' | grep -E '^ +value:' | tr -d ' "' | sed 's/^value://'; }
# Every rendered doc EXCEPT the worker Deployment. The worker is the one workload
# that legitimately carries LOOM_WAREHOUSE_URI in file:// mode (it is postgres-free,
# so parse_from_env has no data_path fallback — see loom.workerWarehouseEnv); every
# OTHER container must still fall back to LOOM_DATA_PATH.
without_worker() { echo "$1" | awk 'BEGIN{RS="\n---\n"} !/component: worker/{print "---"; print}'; }

echo "== helm lint =="
helm lint "$CHART"

echo "== migrations.mode=job (default): hook Job present, no on-boot env =="
OUT="$(helm template loom "$CHART")"
job "$OUT" | has '"helm.sh/hook": post-install,pre-upgrade'
job "$OUT" | has 'name: LOOM_MIGRATE'
job "$OUT" | has 'restartPolicy: Never'
echo "$OUT" | hasnt 'LOOM_DB_MIGRATE_ON_BOOT'

echo "== migrations.mode=<invalid>: render fails loudly =="
if helm template loom "$CHART" --set migrations.mode=bogus >/dev/null 2>&1; then
  fail "an invalid migrations.mode should fail rendering"
fi

echo "== migrations.mode=onBoot: env on the service Deployments, no Job =="
OUT="$(helm template loom "$CHART" --set migrations.mode=onBoot)"
echo "$OUT" | hasnt 'kind: Job'
# Both service Deployments carry the flag (ingest + query-api, plus the engine
# sidecar makes 3). Assert at least the two Deployments.
[ "$(echo "$OUT" | grep -c 'LOOM_DB_MIGRATE_ON_BOOT')" -ge 2 ] || fail "on-boot flag missing on Deployments"

echo "== migrations.mode=external: neither Job nor on-boot env =="
OUT="$(helm template loom "$CHART" --set migrations.mode=external)"
echo "$OUT" | hasnt 'kind: Job'
echo "$OUT" | hasnt 'LOOM_DB_MIGRATE_ON_BOOT'

echo "== default (no S3): PVC + co-scheduling affinity present =="
OUT="$(helm template loom "$CHART")"
echo "$OUT" | has 'kind: PersistentVolumeClaim'
qapi_deploy "$OUT" | has 'podAffinity'
# loom.objectStoreEnv must NOT emit LOOM_WAREHOUSE_URI in file:// mode — every
# pooled service derives the warehouse from LOOM_DATA_PATH instead. Scoped to
# exclude the worker, which is the documented exception (see without_worker).
without_worker "$OUT" | hasnt 'LOOM_WAREHOUSE_URI'

echo "== objectStore.s3.enabled: S3 env on all 5 containers, no PVC, relaxed affinity, egress =="
OUT="$(helm template loom "$CHART" \
  --set objectStore.s3.enabled=true \
  --set objectStore.s3.bucket=loomwh \
  --set objectStore.s3.endpoint=http://minio:9000 \
  --set objectStore.s3.port=9000 \
  --set objectStore.s3.credentialsSecret=loom-s3)"
echo "$OUT" | hasnt 'kind: PersistentVolumeClaim'
echo "$OUT" | hasnt 'claimName:'
# five containers each get the warehouse URI: ingest, query-api + its engine
# sidecar, and the worker + its engine sidecar. (Under S3 the worker gets it from
# loom.objectStoreEnv like everyone else — loom.workerWarehouseEnv only fires in
# the file:// case, so it adds nothing here.)
[ "$(echo "$OUT" | grep -c 'name: LOOM_WAREHOUSE_URI')" = "5" ] || fail "expected 5 LOOM_WAREHOUSE_URI"
echo "$OUT" | has 's3://loomwh'
echo "$OUT" | has 'name: AWS_ENDPOINT_URL'
echo "$OUT" | has 'name: AWS_ACCESS_KEY_ID'
# NOTE: we deliberately do NOT assert the *absence* of LOOM_DATA_PATH here — the
# binary's Config::from_env requires it, so it stays set (inert) even under S3.
# "no local path" is realised as no PVC + no data-volume mount (asserted above).
# co-scheduling affinity is gone
qapi_deploy "$OUT" | hasnt 'podAffinity'
# egress NetworkPolicy to the S3 port
allow_s3 "$OUT" | has 'port: 9000'

echo "== ui default: LOOM_UI_DIR on query-api, no config.js override =="
OUT="$(helm template loom "$CHART")"
qapi_deploy "$OUT" | has 'LOOM_UI_DIR'
echo "$OUT" | hasnt 'ui-config'

echo "== ui.apiBase: ConfigMap config.js + subPath mount over the bundle =="
OUT="$(helm template loom "$CHART" --set ui.apiBase=/app/loom)"
echo "$OUT" | has 'window.LOOM_CONFIG = { apiBase: "/app/loom" };'
qapi_deploy "$OUT" | has 'subPath: config.js'
qapi_deploy "$OUT" | has 'mountPath: "/usr/share/loom/ui/config.js"'

echo "== ui.enabled=false: no UI env, no override even with apiBase =="
OUT="$(helm template loom "$CHART" --set ui.enabled=false --set ui.apiBase=/x)"
echo "$OUT" | hasnt 'LOOM_UI_DIR'
echo "$OUT" | hasnt 'ui-config'

echo "== ingest + query-api: httpGet probes on /livez and /readyz =="
OUT="$(helm template loom "$CHART")"
for scope in ingest_deploy qapi_deploy; do
  "$scope" "$OUT" | has 'httpGet'
  "$scope" "$OUT" | has 'path: /readyz'
  "$scope" "$OUT" | has 'path: /livez'
  "$scope" "$OUT" | hasnt 'tcpSocket'
done
# The loop above only proves both paths appear SOMEWHERE in each Deployment, so
# swapping /livez and /readyz between the two probes would still pass it. Anchor
# each path to the probe it actually sits under: from `<kind>Probe:` to that
# block's first `path:` line (the probe's own, since httpGet.path leads the
# block; `mountPath:`/`matchPath:` lines are all further down the document).
probe_path() { "$1" "$2" | awk -v p="$3" '$0 ~ p"Probe:"{f=1} f && !x && /path:/{print; x=1}'; }
for scope in ingest_deploy qapi_deploy; do
  probe_path "$scope" "$OUT" readiness | has 'path: /readyz'
  probe_path "$scope" "$OUT" liveness | has 'path: /livez'
done
# The probe budget must exceed the service's own worst-case readiness wait
# (n_deps x READY_CHECK_TIMEOUT: 2s for query-api's two checks, 1s for ingest's
# one). Assert BOTH: ingest's single check makes its worst case exactly 1s, so an
# edit dropping it to `timeoutSeconds: 1` would have the kubelet give up at the
# very instant the handler gives up — and with only query-api asserted here,
# nothing would notice.
qapi_deploy "$OUT" | has 'timeoutSeconds: 3'
ingest_deploy "$OUT" | has 'timeoutSeconds: 3'

echo "== query-api pod: the service probes its own port, the engine sidecar its admin port =="
# Six probes in the pod: query-api's three on the main port (startup, /livez,
# /readyz, #694) and the engine sidecar's three on its admin listener (#612;
# asserted by path further down). Count rather than scope: `Probe:` (capital P)
# matches only `startupProbe:`/`readinessProbe:`/`livenessProbe:`, never a
# comment that mentions a probe.
[ "$(qapi_deploy "$OUT" | grep -c 'Probe:')" = "6" ] \
  || fail "query-api Deployment must carry exactly 6 probes (3 query-api, 3 engine sidecar)"
# The service's own probes must stay on the main port: /livez is not served by
# the admin listener and /healthz is not served by the main one. query-api's
# container now carries two /livez probes (liveness + the startup probe that
# gates it).
[ "$(qapi_deploy "$OUT" | container query-api | grep -c 'path: /livez')" = "2" ] \
  || fail "query-api container must carry exactly two /livez probes (liveness + startup)"
qapi_deploy "$OUT" | container engine | hasnt 'path: /livez'

# --- worker -------------------------------------------------------------------
# Extract the worker Deployment, and the worker CONTAINER within it (containers sit
# at 8 spaces of indent; nested keys are deeper, so the next `- name: ` at that exact
# indent is the sidecar boundary).
worker_deploy() { echo "$1" | awk '/^kind: Deployment$/{d=1} d && /component: worker/{p=1} p && !x; /^---$/{if(p)x=1}'; }
# Stop at the sidecar's leading comment block too, not just its `- name:` — otherwise
# those 8-space `#` lines land inside "the worker container" and a future comment
# mentioning LOOM_DB_ would fail the zero-pool assertion spuriously. (That rule is
# shared with every other container extractor, so it lives in container() above.)
worker_container() { worker_deploy "$1" | container worker; }

echo "== worker: Deployment renders with worker + engine containers =="
OUT="$(helm template loom "$CHART")"
S3OUT="$(helm template loom "$CHART" \
  --set objectStore.s3.enabled=true \
  --set objectStore.s3.bucket=b \
  --set objectStore.s3.credentialsSecret=s)"
worker_deploy "$OUT" | has 'name: worker'
worker_deploy "$OUT" | has 'name: engine'

echo "== worker: LOOM_WAREHOUSE_URI is set in BOTH warehouse modes =="
# Default (file:// PVC): loom.objectStoreEnv omits LOOM_WAREHOUSE_URI, so the worker
# needs it injected — worker-bin's parse_from_env is eager and REQUIRES it, so
# without this the container crash-loops on a default install.
worker_container "$OUT" | has 'LOOM_WAREHOUSE_URI'
worker_container "$OUT" | has 'file:///var/lib/loom/data'
worker_container "$S3OUT" | has 's3://b'

echo "== worker: workerWarehouseEnv did not leak onto the pod's engine sidecar =="
# The `without_worker` guard above drops the WHOLE worker document, so it cannot
# see this pod's own engine sidecar — which is pooled and must still fall back to
# LOOM_DATA_PATH. Exactly one LOOM_WAREHOUSE_URI in the file:// worker pod: the
# worker container's. Without this, pasting the helper onto the sidecar would
# render the var on a pooled container and no assertion would fail.
[ "$(worker_deploy "$OUT" | grep -c 'name: LOOM_WAREHOUSE_URI')" = "1" ] \
  || fail "workerWarehouseEnv leaked past the worker container"

echo "== worker: container carries NO DB credentials (zero-pool) =="
# Only the engine sidecar talks to PG.
worker_container "$OUT" | hasnt 'LOOM_DB_'

echo "== worker: httpGet probes on the admin port (it finally has a port to probe) =="
# Inverted from the old "no probes" assertion: the worker now serves an admin
# listener, which is the only thing in this container the kubelet can reach. The
# image is still binary-only, so exec probes remain impossible — hence httpGet.
worker_container "$OUT" | has 'readinessProbe'
worker_container "$OUT" | has 'livenessProbe'
worker_container "$OUT" | has 'path: /readyz'
worker_container "$OUT" | has 'path: /healthz'
worker_container "$OUT" | has 'port: admin'

echo "== worker: stable per-pod lease identity from the pod name =="
worker_container "$OUT" | has 'LOOM_WORKER_ID'
worker_container "$OUT" | has 'fieldPath: metadata.name'

echo "== worker: data mount + podAffinity only when !s3 =="
worker_deploy "$OUT" | has 'persistentVolumeClaim'
worker_deploy "$OUT" | has 'podAffinity'
worker_deploy "$S3OUT" | hasnt 'persistentVolumeClaim'
worker_deploy "$S3OUT" | hasnt 'podAffinity'

# The guard that loom.workerWarehouseEnv stayed worker-scoped — i.e. that it was
# NOT folded into loom.objectStoreEnv, which would have changed the rendered env of
# ingest/query-api/engine — is the `without_worker … hasnt LOOM_WAREHOUSE_URI`
# assertion in the "default (no S3)" block above.

# --- admin listener + observability -------------------------------------------
OUT="$(helm template loom "$CHART")"

echo "== admin listener: admin port + LOOM_ADMIN_ADDR on the four service containers =="
ingest_deploy "$OUT" | container ingest | has 'name: admin'
[ "$(ingest_deploy "$OUT" | container ingest | admin_addr)" = "0.0.0.0:9090" ] \
  || fail "ingest admin addr"
qapi_deploy "$OUT" | container query-api | has 'name: admin'
[ "$(qapi_deploy "$OUT" | container query-api | admin_addr)" = "0.0.0.0:9090" ] \
  || fail "query-api admin addr"
worker_container "$OUT" | has 'name: admin'
[ "$(worker_container "$OUT" | admin_addr)" = "0.0.0.0:9090" ] \
  || fail "worker admin addr"
# The engine sidecar, in BOTH the query-api and the worker pod.
qapi_deploy "$OUT" | container engine | has 'name: engine-admin'
[ "$(qapi_deploy "$OUT" | container engine | admin_addr)" = "0.0.0.0:9091" ] \
  || fail "query-api pod engine admin addr"
worker_deploy "$OUT" | container engine | has 'name: engine-admin'
[ "$(worker_deploy "$OUT" | container engine | admin_addr)" = "0.0.0.0:9091" ] \
  || fail "worker pod engine admin addr"
# Those five containers and nothing else — in particular, not the migrate Job.
[ "$(echo "$OUT" | grep -c 'name: LOOM_ADMIN_ADDR')" = "5" ] || fail "expected 5 LOOM_ADMIN_ADDR"

echo "== admin listener: the engine sidecar never shares its pod-mate's admin port =="
# Containers in a pod share one network namespace, so two of them binding the same
# admin port means the second crash-loops. Assert two DISTINCT admin addresses in
# each engine-bearing pod rather than hard-coding "9091 != 9090" in one more place.
[ "$(qapi_deploy "$OUT" | admin_addr | sort -u | wc -l)" = "2" ] \
  || fail "query-api pod: engine admin port clashes with query-api's"
[ "$(worker_deploy "$OUT" | admin_addr | sort -u | wc -l)" = "2" ] \
  || fail "worker pod: engine admin port clashes with the worker's"
# ContainerPort.name is documented as unique within the POD, not just within the
# container, so the two admin ports must differ by name as well as by number.
[ "$(qapi_deploy "$OUT" | grep -E '^            - name: .*admin$' | sort -u | wc -l)" = "2" ] \
  || fail "query-api pod: duplicate admin containerPort name"
[ "$(worker_deploy "$OUT" | grep -E '^            - name: .*admin$' | sort -u | wc -l)" = "2" ] \
  || fail "worker pod: duplicate admin containerPort name"

echo "== engine sidecar: httpGet probes on its admin port, in BOTH pods =="
qapi_deploy "$OUT" | container engine | has 'path: /readyz'
qapi_deploy "$OUT" | container engine | has 'path: /healthz'
qapi_deploy "$OUT" | container engine | has 'port: engine-admin'
worker_deploy "$OUT" | container engine | has 'path: /readyz'
worker_deploy "$OUT" | container engine | has 'path: /healthz'
worker_deploy "$OUT" | container engine | has 'port: engine-admin'

echo "== startupProbe: one per probed container, on that container's liveness path/port =="
# Migrations under `migrations.mode=onBoot` run inside bootstrap BEFORE any
# listener binds, so without a startup gate liveness fails by connection-refused
# at ~15s/35s/55s and the kubelet restarts the container mid-migration (#715).
# Always rendered, not gated on the mode — harmless otherwise.
assert_startup ingest    "$(ingest_deploy "$OUT" | container ingest)"    /livez   http         60
assert_startup query-api "$(qapi_deploy "$OUT" | container query-api)"   /livez   http         60
assert_startup qapi-engine "$(qapi_deploy "$OUT" | container engine)"    /healthz engine-admin 60
assert_startup worker    "$(worker_container "$OUT")"                    /healthz admin        60
assert_startup worker-engine "$(worker_deploy "$OUT" | container engine)" /healthz engine-admin 60
# All five, and nothing else — in particular not the migrate Job, a one-shot
# migrator that returns before it ever serves.
[ "$(echo "$OUT" | grep -c 'startupProbe:')" = "5" ] || fail "expected 5 startupProbe"
job "$OUT" | has 'name: LOOM_MIGRATE'
job "$OUT" | hasnt 'Probe:'

echo "== startupProbe.failureThreshold: the boot budget is a values field, not a literal =="
SPOUT="$(helm template loom "$CHART" --set startupProbe.failureThreshold=3)"
# Anchored: an unanchored `failureThreshold: 3` also matches 30/300, so a future
# edit rendering either anywhere in the chart would inflate this count.
[ "$(echo "$SPOUT" | grep -c 'failureThreshold: 3$')" = "5" ] \
  || fail "startupProbe.failureThreshold is not wired to all five containers"

echo "== startupProbe.failureThreshold=<invalid>: render fails loudly =="
# Same contract as migrations.mode above: the chart rejects a bad value at render
# time rather than letting the API server reject it at apply. `true` and `2.5`
# are the cases a bare `lt (int …) 1` guard MISSES — sprig's `int true` is 1 and
# `int 2.5` is 2, so the guard passes while the value is emitted verbatim — hence
# the regex half of the guard in loom.startupProbe.
for bad in abc 0 -1 true 2.5; do
  if helm template loom "$CHART" --set "startupProbe.failureThreshold=$bad" >/dev/null 2>&1; then
    fail "an invalid startupProbe.failureThreshold ($bad) should fail rendering"
  fi
done
# …and the guard must not reject VALID budgets: the default, and the ~110 ceiling
# the progressDeadlineSeconds caveat in docs/deploy.md names.
for ok in 60 110; do
  [ "$(helm template loom "$CHART" --set "startupProbe.failureThreshold=$ok" | grep -c "failureThreshold: $ok\$")" = "5" ] \
    || fail "a valid startupProbe.failureThreshold ($ok) must render on all five containers"
done

echo "== observability: metrics OFF by default (no OTLP env, no egress hole) =="
# Absent LOOM_OTLP_ENDPOINT is what keeps the exporter, reader thread and socket
# from existing at all — an empty-valued var would not.
echo "$OUT" | hasnt 'LOOM_OTLP'
echo "$OUT" | hasnt 'allow-otlp'

echo "== observability.otlpEndpoint: OTLP env on the four service containers + egress hole =="
OTLPOUT="$(helm template loom "$CHART" --set observability.otlpEndpoint=http://collector:4317)"
[ "$(echo "$OTLPOUT" | grep -c 'name: LOOM_OTLP_ENDPOINT')" = "5" ] \
  || fail "expected 5 LOOM_OTLP_ENDPOINT"
[ "$(echo "$OTLPOUT" | grep -c 'name: LOOM_OTLP_INTERVAL_MS')" = "5" ] \
  || fail "expected 5 LOOM_OTLP_INTERVAL_MS"
ingest_deploy "$OTLPOUT" | container ingest | has 'value: "http://collector:4317"'
qapi_deploy "$OTLPOUT" | container query-api | has 'value: "http://collector:4317"'
qapi_deploy "$OTLPOUT" | container engine | has 'value: "http://collector:4317"'
worker_container "$OTLPOUT" | has 'value: "http://collector:4317"'
worker_deploy "$OTLPOUT" | container engine | has 'value: "http://collector:4317"'
# The chart is default-deny on EGRESS, so without this policy setting an endpoint
# yields zero metrics and — export failures being logged and otherwise ignored —
# near-zero diagnostics. Its port tracks observability.otlpPort.
allow_otlp "$OTLPOUT" | has 'port: 4317'
allow_otlp "$(helm template loom "$CHART" \
  --set observability.otlpEndpoint=http://collector:4318 \
  --set observability.otlpPort=4318)" | has 'port: 4318'

echo "== migrate Job: neither an admin listener nor an OTLP exporter =="
# The Job runs the ingest image as a one-shot migrator that returns before it ever
# serves — an admin port it would never bind and an exporter it would never flush.
# Its env list is explicit (no shared include), so omitting both is a decision; this
# locks it in. The `has LOOM_MIGRATE` guards the extractor itself: a job() that
# silently matched nothing would make both hasnt's vacuously true.
job "$OUT" | has 'name: LOOM_MIGRATE'
job "$OUT" | hasnt 'LOOM_ADMIN_ADDR'
job "$OTLPOUT" | has 'name: LOOM_MIGRATE'
job "$OTLPOUT" | hasnt 'LOOM_ADMIN_ADDR'
job "$OTLPOUT" | hasnt 'LOOM_OTLP'

env_value() { grep -A1 "name: $1\$" | grep -E '^ +value:' | tr -d ' "' | sed 's/^value://'; }

echo "== graceful shutdown: delay on the two HTTP services only, bound on all five =="
OUT="$(helm template loom "$CHART")"
[ "$(ingest_deploy "$OUT" | container ingest | env_value LOOM_SHUTDOWN_DELAY_MS)" = "5000" ] \
  || fail "ingest shutdown delay"
[ "$(qapi_deploy "$OUT" | container query-api | env_value LOOM_SHUTDOWN_DELAY_MS)" = "5000" ] \
  || fail "query-api shutdown delay"
# Only ingest + query-api: nothing routes to the worker or the engine sidecar on
# readiness, so a pre-drain delay there would just lengthen every rollout.
[ "$(echo "$OUT" | grep -c 'name: LOOM_SHUTDOWN_DELAY_MS')" = "2" ] \
  || fail "expected exactly 2 LOOM_SHUTDOWN_DELAY_MS"
[ "$(echo "$OUT" | grep -c 'name: LOOM_SHUTDOWN_TIMEOUT_MS')" = "5" ] \
  || fail "expected 5 LOOM_SHUTDOWN_TIMEOUT_MS"
# Pin the bound's VALUE on the three main service containers, not just its
# arity above — the arity count alone would still pass if a wiring bug
# substituted the wrong source value (e.g. lockTimeoutMs for
# shutdown.timeoutMs): both are non-empty, so only a value check catches it.
[ "$(ingest_deploy "$OUT" | container ingest | env_value LOOM_SHUTDOWN_TIMEOUT_MS)" = "20000" ] \
  || fail "ingest shutdown bound value"
[ "$(qapi_deploy "$OUT" | container query-api | env_value LOOM_SHUTDOWN_TIMEOUT_MS)" = "20000" ] \
  || fail "query-api shutdown bound value"
[ "$(worker_container "$OUT" | env_value LOOM_SHUTDOWN_TIMEOUT_MS)" = "20000" ] \
  || fail "worker shutdown bound value"
# The one-shot migrator never serves, so it drains nothing.
job "$OUT" | has 'name: LOOM_MIGRATE'
job "$OUT" | hasnt 'LOOM_SHUTDOWN_'

echo "== graceful shutdown: the grace period covers delay + bound =="
# The env MUST be read through container(), not off the whole Deployment: the
# query-api pod has TWO containers carrying LOOM_SHUTDOWN_TIMEOUT_MS (query-api
# and its engine sidecar), so a Deployment-scoped `grep -A1 | tr -dc '0-9'`
# deletes the newline between them and yields "2000020000". `| head -1` is NOT
# the fix — it violates the read-to-EOF rule at the top of this file.
# terminationGracePeriodSeconds is pod-level, so one per Deployment document.
assert_grace() { # $1 = deployment extractor fn, $2 = main container name
  local grace delay bound
  grace="$("$1" "$OUT" | grep 'terminationGracePeriodSeconds:' | tr -dc '0-9')"
  [ -n "$grace" ] || fail "$2: no terminationGracePeriodSeconds"
  # `|| true` on both: the worker legitimately has NO LOOM_SHUTDOWN_DELAY_MS
  # match (only the two routed HTTP services get the pre-drain delay, see
  # loom.shutdownEnv), so env_value's internal grep finds nothing and the
  # pipeline exits non-zero under pipefail. Without `|| true` that non-zero
  # status propagates through the bare assignment and `set -e` kills the
  # script right here — silently, with no ASSERT FAIL, same failure shape the
  # read-to-EOF rule above warns about, just via -e-on-assignment rather than
  # SIGPIPE. The explicit checks below (not this exit code) are what must catch
  # a genuinely missing bound.
  delay="$("$1" "$OUT" | container "$2" | env_value LOOM_SHUTDOWN_DELAY_MS)" || true
  bound="$("$1" "$OUT" | container "$2" | env_value LOOM_SHUTDOWN_TIMEOUT_MS)" || true
  delay="${delay:-0}"
  [ -n "$bound" ] || fail "$2: missing shutdown bound env"
  [ "$(( grace * 1000 ))" -ge "$(( delay + bound ))" ] \
    || fail "$2: terminationGracePeriodSeconds ${grace}s is shorter than delay+bound $(( delay + bound ))ms"
}
assert_grace ingest_deploy ingest
assert_grace qapi_deploy query-api
# The worker takes no delay, but its pod must still declare the grace period
# explicitly rather than inheriting Kubernetes' implicit default — otherwise
# raising shutdown.terminationGracePeriodSeconds would silently skip it. Cross-
# check it against the worker's own bound too (30s grace vs. 20s bound, no
# delay), not just bare presence.
assert_grace worker_deploy worker

echo "== graceful shutdown: an over-long delay+bound is caught at render time =="
# Capture stderr rather than discarding it: an exit-status-only check would be
# satisfied by ANY render failure, not specifically the shutdown guard's — pin
# it to the guard's own message.
RENDER_ERR="$(helm template loom "$CHART" --set shutdown.delayMs=20000 2>&1 >/dev/null)" \
  && fail "delayMs + timeoutMs exceeding the grace period should fail rendering"
echo "$RENDER_ERR" | has 'must not meet or exceed'

echo "ALL ASSERTIONS PASSED"
