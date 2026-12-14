{{/*
Common helpers for the Talon chart.
*/}}

{{- define "talon.name" -}}
talon
{{- end -}}

{{/*
Standard labels applied to every object.
*/}}
{{- define "talon.labels" -}}
app.kubernetes.io/name: talon
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: talon-{{ .Chart.Version }}
{{- with .Values.commonLabels }}
{{ toYaml . }}
{{- end }}
{{- end -}}

{{/*
Component selector labels (name + component only — stable across upgrades).
*/}}
{{- define "talon.selectorLabels" -}}
app.kubernetes.io/name: talon
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{/*
Resolve the image tag: explicit override or the chart appVersion.
*/}}
{{- define "talon.imageTag" -}}
{{- .Values.image.tag | default .Chart.AppVersion -}}
{{- end -}}

{{- define "talon.coordinatorImage" -}}
{{ .Values.image.registry }}/{{ .Values.image.coordinator }}:{{ include "talon.imageTag" . }}
{{- end -}}

{{- define "talon.workerImage" -}}
{{ .Values.image.registry }}/{{ .Values.image.worker }}:{{ include "talon.imageTag" . }}
{{- end -}}

{{/* Helm decodes YAML numbers as floats. JSON keeps safe byte counts in decimal and preserves fractions. */}}
{{- define "talon.workerByteEnv" -}}
{{- if kindIs "float64" . -}}
{{- if ge . 9007199254740992.0 -}}
{{- fail "static worker byte counts of 2^53 or more must be passed as quoted decimal strings to preserve precision" -}}
{{- end -}}
{{- mustToJson . | quote -}}
{{- else -}}
{{- . | quote -}}
{{- end -}}
{{- end -}}

{{/*
Validate the state backend and HA/replica invariants once, early.
*/}}
{{- define "talon.validateBackend" -}}
{{- $b := .Values.coordinator.backend -}}
{{- if not (has $b (list "memory" "kubernetes" "etcd")) -}}
{{- fail (printf "coordinator.backend must be one of memory|kubernetes|etcd, got %q" $b) -}}
{{- end -}}
{{- if and (eq $b "memory") (gt (int .Values.coordinator.replicas) 1) -}}
{{- fail "coordinator.backend=memory does not support HA; set coordinator.replicas=1 or choose kubernetes/etcd" -}}
{{- end -}}
{{- end -}}

{{/*
Effective coordinator replica count (memory backend is single-node).
*/}}
{{- define "talon.coordinatorReplicas" -}}
{{- if eq .Values.coordinator.backend "memory" -}}1{{- else -}}{{ .Values.coordinator.replicas }}{{- end -}}
{{- end -}}

{{/* Shared zone placement; selectors count only this release's component. */}}
{{- define "talon.zoneSpread" -}}
- maxSkew: 1
  {{- if .root.Values.multiAz.strictSpread }}
  minDomains: {{ len .root.Values.multiAz.zones }}
  whenUnsatisfiable: DoNotSchedule
  {{- else }}
  whenUnsatisfiable: ScheduleAnyway
  {{- end }}
  topologyKey: topology.kubernetes.io/zone
  labelSelector:
    matchLabels:
      app.kubernetes.io/instance: {{ .root.Release.Name }}
      {{- include "talon.selectorLabels" (dict "component" .component) | nindent 6 }}
{{- end -}}

{{- define "talon.zoneNodeAffinity" -}}
nodeAffinity:
  requiredDuringSchedulingIgnoredDuringExecution:
    nodeSelectorTerms:
      - matchExpressions:
          - key: topology.kubernetes.io/zone
            operator: In
            values:
              {{- toYaml .Values.multiAz.zones | nindent 14 }}
{{- end -}}

{{- define "talon.validateMultiAz" -}}
{{- if .Values.multiAz.enabled -}}
{{- if or (eq .Values.coordinator.backend "memory") (lt (int .Values.coordinator.replicas) 1) -}}
{{- fail "multiAz requires an HA backend and at least one coordinator" -}}
{{- end -}}
{{- $zones := .Values.multiAz.zones -}}
{{- if not (kindIs "slice" $zones) -}}
{{- fail "multiAz.zones must be a list" -}}
{{- end -}}
{{- range $zone := $zones -}}
{{- if or (not (kindIs "string" $zone)) (not (regexMatch "^[A-Za-z0-9]([A-Za-z0-9_.-]{0,61}[A-Za-z0-9])?$" $zone)) -}}
{{- fail "multiAz.zones entries must be valid nonempty Kubernetes label values" -}}
{{- end -}}
{{- end -}}
{{- if ne (len $zones) (len (uniq $zones)) -}}
{{- fail "multiAz.zones entries must be distinct" -}}
{{- end -}}
{{- if .Values.multiAz.strictSpread -}}
{{- if not (semverCompare ">=1.30-0" .Capabilities.KubeVersion.Version) -}}
{{- fail "multiAz.strictSpread requires Kubernetes 1.30+ (minDomains)" -}}
{{- end -}}
{{- if lt (len $zones) 2 -}}
{{- fail "multiAz.strictSpread requires at least two zones" -}}
{{- end -}}
{{- if lt (int .Values.coordinator.replicas) (len $zones) -}}
{{- fail "multiAz.strictSpread requires at least one coordinator per zone" -}}
{{- end -}}
{{- if and .Values.worker.enabled (lt (int .Values.worker.replicas) (len $zones)) -}}
{{- fail "multiAz.strictSpread requires at least one worker per zone" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
