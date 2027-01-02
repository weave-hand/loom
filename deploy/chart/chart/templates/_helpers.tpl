{{/*
Chart name / fullname helpers (standard Helm idiom).
*/}}
{{- define "loom.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "loom.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "loom.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common + selector labels. selectorLabels are also what the NetworkPolicy
podSelector matches on, so every loom workload pod carries them.
*/}}
{{- define "loom.labels" -}}
helm.sh/chart: {{ include "loom.chart" . }}
{{ include "loom.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "loom.selectorLabels" -}}
app.kubernetes.io/name: {{ include "loom.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/part-of: loom
{{- end -}}

{{- define "loom.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "loom.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
CNPG cluster name and the app-secret it generates (<cluster>-app).
*/}}
{{- define "loom.pgClusterName" -}}
{{- /* trunc the base to 60 so "<base>-pg" stays <=63 — it is used as the
       cnpg.io/cluster label VALUE (63-char max) in the NetworkPolicy and by CNPG. */ -}}
{{- printf "%s-pg" (include "loom.fullname" . | trunc 60 | trimSuffix "-") -}}
{{- end -}}

{{/*
Resolve the Postgres connection secret name + per-field keys, whether bundled
(CNPG) or external. Emits a dict-ish via two helpers used by loom.dbEnv.
*/}}
{{- define "loom.dbSecretName" -}}
{{- if .Values.postgres.enabled -}}
{{- printf "%s-app" (include "loom.pgClusterName" .) -}}
{{- else -}}
{{- required "postgres.external.existingSecret is required when postgres.enabled=false" .Values.postgres.external.existingSecret -}}
{{- end -}}
{{- end -}}

{{/*
DB env block: maps LOOM_DB_* to secretKeyRefs. CNPG's app secret uses the keys
host/port/username/password/dbname; external secrets are mapped via
postgres.external.keys.
*/}}
{{- define "loom.dbEnv" -}}
{{- $secret := include "loom.dbSecretName" . -}}
{{- $k := dict "host" "host" "port" "port" "user" "username" "password" "password" "dbname" "dbname" -}}
{{- if not .Values.postgres.enabled -}}
{{- $k = .Values.postgres.external.keys -}}
{{- end }}
- name: LOOM_DB_HOST
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $k.host }}
- name: LOOM_DB_PORT
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $k.port }}
- name: LOOM_DB_USER
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $k.user }}
- name: LOOM_DB_PASSWORD
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $k.password }}
- name: LOOM_DB_NAME
  valueFrom:
    secretKeyRef:
      name: {{ $secret }}
      key: {{ $k.dbname }}
{{- with .Values.postgres.maxConnections }}
- name: LOOM_DB_MAX_CONNECTIONS
  value: {{ . | quote }}
{{- end }}
{{- end -}}

{{/*
Object-store env for the service containers. Default (no S3) emits the local
LOOM_DATA_PATH warehouse. With objectStore.s3.enabled it emits the S3 warehouse
URI + region + optional endpoint + credentials-from-secret; LOOM_DATA_PATH stays
set (Config::from_env requires it) but is overridden by LOOM_WAREHOUSE_URI.
*/}}
{{- define "loom.objectStoreEnv" -}}
- name: LOOM_DATA_PATH
  value: {{ .Values.objectStore.mountPath | quote }}
{{- if .Values.objectStore.s3.enabled }}
{{- $s3 := .Values.objectStore.s3 }}
- name: LOOM_WAREHOUSE_URI
  value: {{ printf "s3://%s%s" (required "objectStore.s3.bucket is required when s3.enabled" $s3.bucket) (empty $s3.prefix | ternary "" (printf "/%s" $s3.prefix)) | quote }}
- name: AWS_REGION
  value: {{ $s3.region | quote }}
{{- with $s3.endpoint }}
- name: AWS_ENDPOINT_URL
  value: {{ . | quote }}
{{- end }}
- name: AWS_ACCESS_KEY_ID
  valueFrom:
    secretKeyRef:
      name: {{ required "objectStore.s3.credentialsSecret is required when s3.enabled" $s3.credentialsSecret }}
      key: {{ $s3.credentialsKeys.accessKeyId }}
- name: AWS_SECRET_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ $s3.credentialsSecret }}
      key: {{ $s3.credentialsKeys.secretAccessKey }}
{{- end }}
{{- end -}}

{{/*
Worker-only warehouse env. `loom.objectStoreEnv` emits LOOM_WAREHOUSE_URI only in
the S3 case; the zero-pool worker's `ObjectStoreConfig::parse_from_env` REQUIRES it
(it is postgres-free, so it has no Config/data_path to fall back on — see
src/services/store-config/src/lib.rs), and worker-bin parses it EAGERLY at startup.
So a file://-warehouse worker must be handed it explicitly or the container
crash-loops on a default install. Emitted only when S3 is off — with S3 on,
objectStoreEnv already set it.

Deliberately a separate helper rather than a branch inside loom.objectStoreEnv:
folding it in there would change the rendered env of ingest/query-api/engine.
*/}}
{{- define "loom.workerWarehouseEnv" -}}
{{- if not .Values.objectStore.s3.enabled }}
- name: LOOM_WAREHOUSE_URI
  value: {{ printf "file://%s" .Values.objectStore.mountPath | quote }}
{{- end }}
{{- end -}}

{{/*
On-boot migration env: emitted on the service containers only when
migrations.mode == onBoot. Each pod applies the schema at startup (sqlx advisory
lock serialises concurrent pods).
*/}}
{{- define "loom.migrateOnBootEnv" -}}
{{- if eq .Values.migrations.mode "onBoot" }}
- name: LOOM_DB_MIGRATE_ON_BOOT
  value: "true"
{{- end }}
{{- end -}}

{{/*
OTLP metrics env for the service containers. Emitted ONLY when
observability.otlpEndpoint is non-empty — absent LOOM_OTLP_ENDPOINT is precisely
what keeps metrics off (no exporter, no reader thread, no socket), so the chart
must not emit the var with an empty value.

Deliberately NOT included by templates/migrations-job.yaml: that Job runs the
ingest image as a one-shot migrator which returns before it ever serves, so an
exporter there would be built and never flushed. Its env list is explicit (no
shared include) precisely so this stays a decision rather than an accident.
*/}}
{{- define "loom.observabilityEnv" -}}
{{- with .Values.observability.otlpEndpoint }}
- name: LOOM_OTLP_ENDPOINT
  value: {{ . | quote }}
- name: LOOM_OTLP_INTERVAL_MS
  value: {{ $.Values.observability.otlpIntervalMs | quote }}
{{- end }}
{{- end -}}

{{/*
Graceful-shutdown drain-bound env, shared by all five service containers
(ingest; query-api + its engine sidecar; worker + its engine sidecar): emits
LOOM_SHUTDOWN_TIMEOUT_MS from shutdown.timeoutMs. Deliberately does NOT emit
LOOM_SHUTDOWN_DELAY_MS — the pre-drain delay is wired inline on the ingest and
query-api containers only (see their templates), since only those two are
routed HTTP services that need to cover kube-proxy/the gateway lagging behind
a pod's removal from ready endpoints. The worker's engine sidecar takes no
delay because nothing ever routes to it on readiness, full stop — the worker
itself has no routing-lag window either. The query-api pod's engine sidecar
is different: its consumer is query-api, in the same pod, which IS still
accepting during the window by design — but the sidecar itself is still not a
routed Service endpoint, so it takes no delay of its own; adding one here
would just lengthen every rollout for no benefit.

Deliberately NOT included by templates/migrations-job.yaml: that Job runs the
ingest image as a one-shot migrator which returns before it ever serves, so it
has no drain to bound — same reasoning, and the same explicit-env-list
decision, as loom.observabilityEnv's omission there.

Also fails the render when delayMs + timeoutMs would not fit strictly inside
terminationGracePeriodSeconds — a mis-set value must be a loud render error, not
a pod that gets SIGKILLed by the kubelet mid-drain. The guard rejects equality
too (`ge`, not `gt`): delay + timeout landing exactly on the grace period puts
the drain's own give-up at the very same instant as the SIGKILL, which is a
coin flip, not a guarantee the process exits on its own terms.
*/}}
{{- define "loom.shutdownEnv" -}}
{{- /* int64-cast: values.yaml defaults decode as float64 (via the YAML->JSON
       intermediate helm uses), while --set overrides decode as int64 — mixing
       the two into a bare %d verb misrenders the float64 side (e.g.
       "%!d(float64=20000)"), so every operand is cast before either the
       arithmetic or the message. */ -}}
{{- $delay := .Values.shutdown.delayMs | int64 -}}
{{- $timeout := .Values.shutdown.timeoutMs | int64 -}}
{{- $grace := .Values.shutdown.terminationGracePeriodSeconds | int64 -}}
{{- if ge (add $delay $timeout) (mul $grace 1000) -}}
{{- fail (printf "shutdown.delayMs (%d) + shutdown.timeoutMs (%d) must not meet or exceed shutdown.terminationGracePeriodSeconds * 1000 (%d)" $delay $timeout (mul $grace 1000)) -}}
{{- end }}
- name: LOOM_SHUTDOWN_TIMEOUT_MS
  value: {{ $timeout | quote }}
{{- end -}}

{{/*
Render a service container image ref: digest-pinned when .digest is set
(release builds), else repository:tag.
*/}}
{{- define "loom.image" -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else -}}
{{- printf "%s:%s" .repository .tag -}}
{{- end -}}
{{- end -}}

{{/*
Render a startupProbe: httpGet against the SAME path/port as the container's own
livenessProbe. The kubelet suspends liveness/readiness until this succeeds, so it
gates the #715 restart-mid-migration window (migrations.mode=onBoot runs before
any listener binds) without touching the steady-state liveness cadence. Takes a
dict: path, port (the containerPort name), failureThreshold.

timeoutSeconds matches the ingest/query-api liveness probes (3s) rather than
taking the kubelet's 1s default: this probe is the gate deciding whether a
genuinely-booting container is killed, so being stingier than the liveness probe
it guards would be backwards — on a CPU-throttled node a /livez answering in >1s
would time out every poll and the container would still be restarted. For the
worker and the two engine sidecars it is deliberately MORE generous than their
own liveness probes, which set no timeoutSeconds at all and take the kubelet's
1s default; that costs nothing and keeps one number here instead of five.

failureThreshold is validated here, not just by the API server at apply time: a
value that is not a whole number >= 1 would otherwise render and pass
`helm lint`, then be rejected at apply. Both halves of the guard are needed:
the regex rejects what `int` silently coerces (`int "abc"` is 0, `int true` is
1, `int 2.5` is 2 — and `true`/`2.5` would RENDER verbatim, since the value is
emitted as-is below), and the `lt` rejects 0 itself.
*/}}
{{- define "loom.startupProbe" -}}
{{- if or (not (regexMatch "^[0-9]+$" (printf "%v" .failureThreshold))) (lt (int .failureThreshold) 1) -}}
{{- fail (printf "startupProbe.failureThreshold must be a whole number >= 1 (the boot budget is 5s x this), got %v" .failureThreshold) -}}
{{- end -}}
startupProbe:
  httpGet:
    path: {{ .path }}
    port: {{ .port }}
  periodSeconds: 5
  timeoutSeconds: 3
  failureThreshold: {{ .failureThreshold }}
{{- end -}}
