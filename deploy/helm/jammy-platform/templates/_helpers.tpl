{{- define "jammy.namespace" -}}
{{- if eq .Release.Namespace "default" -}}jammy{{- else -}}{{ .Release.Namespace }}{{- end -}}
{{- end -}}

{{- define "jammy.name" -}}
{{- $prefixLength := int (sub 62 (len .component)) -}}
{{- printf "%s-%s" (.root.Release.Name | trunc $prefixLength | trimSuffix "-") .component -}}
{{- end -}}

{{- define "jammy.selector" -}}
app.kubernetes.io/name: jammy-platform
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .component | quote }}
{{- end -}}

{{- define "jammy.image" -}}
{{- $tag := required "global.image.tag is required" .root.Values.global.image.tag -}}
{{- if not (regexMatch "^[0-9]+[.][0-9]+[.][0-9]+(-[a-f0-9]{7})?$" $tag) -}}
{{- fail "global.image.tag must be a version or version-sha7" -}}
{{- end -}}
{{- printf "%s/%s:%s" (.root.Values.global.image.registry | trimSuffix "/") .image $tag -}}
{{- end -}}

{{- define "jammy.security" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}

{{- define "jammy.podSettings" -}}
{{- with .serviceAccount }}
serviceAccountName: {{ . | quote }}
automountServiceAccountToken: true
{{- else }}
automountServiceAccountToken: false
{{- end }}
securityContext:
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault
  {{- if .stageDir }}
  fsGroup: 65532
  {{- end }}
{{- with .root.Values.global.imagePullSecrets }}
imagePullSecrets:
  {{- range . }}
  - name: {{ . | quote }}
  {{- end }}
{{- end }}
{{- with .nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- $tolerations := .app.tolerations -}}
{{- if hasKey . "tolerations" -}}
{{- $tolerations = .tolerations -}}
{{- end -}}
{{- with $tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{- define "jammy.secretEnv" -}}
{{- $secretName := .secretName -}}
{{- if not $secretName -}}
  {{- $secretName = required "global.existingSecret is required for the enabled services" .global.existingSecret -}}
{{- end -}}
- name: {{ default .key .envKey }}
  valueFrom:
    secretKeyRef:
      name: {{ $secretName | quote }}
      key: {{ .key }}
      {{- if .optional }}
      optional: true
      {{- end }}
{{- end -}}

{{- define "jammy.validateSecretEnv" -}}
{{- range $key := list "DATABASE_URL" "HMAC_KEYS" "DASHBOARD_USERS" "DASHBOARD_HMAC_SECRET" "NATS_CREDS" "AWS_ACCESS_KEY_ID" "AWS_SECRET_ACCESS_KEY" }}
  {{- if hasKey $.env $key }}
    {{- fail (printf "%s.env.%s must be supplied through a Secret" $.service $key) }}
  {{- end }}
{{- end }}
{{- end -}}

{{- define "jammy.httpPort" -}}8080{{- end -}}
{{- define "jammy.adminPort" -}}9090{{- end -}}

{{- define "jammy.serviceCapabilities" -}}
{{- $services := dict
  "ingest" (dict "pipeline" true "http" true)
  "processor" (dict "pipeline" true "database" true)
  "archiver" (dict "pipeline" true "s3" true)
  "instruction-api" (dict "database" true "hmac" true "http" true)
  "operator-dashboard" (dict "database" true "http" true "dashboard" true)
  "dispatcher" (dict "database" true)
  "portal-publisher" (dict "database" true "s3" true)
  "plantsim" (dict "http" true)
  "evt-relay" (dict "database" true "nats" true)
-}}
{{- index $services . | toJson -}}
{{- end -}}

{{- define "jammy.workload" -}}
{{- $root := .root -}}
{{- $global := $root.Values.global -}}
{{- $svc := .service -}}
{{- $app := .app -}}
{{- $natsUrlSecretKey := default $global.nats.urlSecretKey .natsUrlSecretKey -}}
{{- $capabilities := include "jammy.serviceCapabilities" $svc | fromJson -}}
{{- $pipeline := $capabilities.pipeline -}}
{{- $jetstream := and $pipeline (eq $global.pipelineMode "jetstream") -}}
{{- $database := or $capabilities.database (and $pipeline (not $jetstream)) -}}
{{- $s3 := $capabilities.s3 -}}
{{- $archiveAws := and (eq $svc "archiver") (eq (toString $global.archive.store) "aws") -}}
{{- $s3Ca := and $s3 $global.s3.caConfigMap (not $archiveAws) -}}
{{- $hmac := $capabilities.hmac -}}
{{- $dashboard := $capabilities.dashboard -}}
{{- $controlEvents := $global.controlEvents.enabled -}}
{{- $dispatcherEvents := and $controlEvents (eq $svc "dispatcher") -}}
{{- $nats := or $jetstream $dispatcherEvents $capabilities.nats -}}
{{- $natsCreds := and $nats $global.nats.existingSecret -}}
{{- $http := $capabilities.http -}}
{{- $dispatcherHA := and (eq $svc "dispatcher") (gt (int $app.replicas) 1) -}}
{{- $apiHA := and (eq $svc "instruction-api") (gt (int $app.replicas) 1) -}}
{{- $image := $svc -}}
{{- if $pipeline }}
  {{- $image = printf "%s-%s" $svc $app.impl }}
{{- end }}
{{- $httpPort := include "jammy.httpPort" . -}}
{{- $adminPort := include "jammy.adminPort" . -}}
{{- $env := deepCopy $app.env -}}
{{- include "jammy.validateSecretEnv" (dict "service" $svc "env" $env) -}}
{{- if and (hasKey $env "SHUTDOWN_TIMEOUT_SECONDS") (not (regexMatch "^0*([0-9]|[12][0-9])$" (toString $env.SHUTDOWN_TIMEOUT_SECONDS))) -}}
  {{- fail (printf "%s.env.SHUTDOWN_TIMEOUT_SECONDS must be an integer from 0 to 29" $svc) -}}
{{- end -}}
{{- if eq $svc "ingest" }}
  {{- range $key := list "JS_REPLICAS" "JS_RETENTION" "JS_DISCARD" "QUARANTINE_REPLICAS" "QUARANTINE_MAX_AGE" "QUARANTINE_MAX_BYTES" }}
    {{- if hasKey $env $key }}
      {{- fail (printf "set %s through ingest.jetstream, not ingest.env" $key) }}
    {{- end }}
  {{- end }}
{{- end }}
{{- if and $pipeline (eq $app.impl "go") $app.goMemLimit }}
  {{- $_ := set $env "GOMEMLIMIT" $app.goMemLimit }}
{{- end }}
{{- $_ := set $env "ADMIN_PORT" $adminPort -}}
{{- $_ := set $env "OTEL_RESOURCE_ATTRIBUTES" (printf "service.version=%s,deployment.environment=%s" $global.image.tag $global.environment) -}}
{{- if $http }}
  {{- $_ := set $env "HTTP_PORT" $httpPort }}
{{- end }}
{{- if $pipeline }}
  {{- $_ := set $env "PIPELINE_MODE" $global.pipelineMode }}
{{- end }}
{{- if $jetstream }}
  {{- if not $natsUrlSecretKey }}
    {{- $_ := set $env "NATS_URL" (required "global.nats.url is required in jetstream mode" $global.nats.url) }}
  {{- else }}
    {{- $_ := unset $env "NATS_URL" }}
  {{- end }}
  {{- if eq $svc "ingest" }}
    {{- $_ := set $env "INGEST_STREAM" (required "each ingest instance needs a stream in jetstream mode" .stream) }}
    {{- $js := $app.jetstream }}
    {{- $_ := set $env "JS_REPLICAS" $js.replicas }}
    {{- if and (or $js.retention $js.discard) (ne $app.impl "go") }}
      {{- fail "ingest.jetstream retention and discard require ingest.impl=go" }}
    {{- end }}
    {{- with $js.retention }}
      {{- $_ := set $env "JS_RETENTION" . }}
    {{- end }}
    {{- with $js.discard }}
      {{- $_ := set $env "JS_DISCARD" . }}
    {{- end }}
    {{- with $js.maxAge }}
      {{- if not (hasKey $env "JS_MAX_AGE") }}
        {{- $_ := set $env "JS_MAX_AGE" . }}
      {{- end }}
    {{- end }}
    {{- with $js.maxBytes }}
      {{- if not (hasKey $env "JS_MAX_BYTES") }}
        {{- $_ := set $env "JS_MAX_BYTES" . }}
      {{- end }}
    {{- end }}
    {{- with $js.quarantine.replicas }}
      {{- $_ := set $env "QUARANTINE_REPLICAS" . }}
    {{- end }}
    {{- with $js.quarantine.maxAge }}
      {{- $_ := set $env "QUARANTINE_MAX_AGE" . }}
    {{- end }}
    {{- with $js.quarantine.maxBytes }}
      {{- $_ := set $env "QUARANTINE_MAX_BYTES" . }}
    {{- end }}
  {{- else if .stream }}
    {{- $_ := set $env "NATS_STREAMS" .stream }}
  {{- else }}
    {{- $streams := list }}
    {{- range $root.Values.ingest.instances }}
      {{- $streams = append $streams (required "each ingest instance needs a stream in jetstream mode" .stream) }}
    {{- end }}
    {{- $_ := set $env "NATS_STREAMS" (join "," $streams) }}
  {{- end }}
{{- end }}
{{- if $capabilities.nats }}
  {{- if not $natsUrlSecretKey }}
    {{- $_ := set $env "NATS_URL" (required (printf "global.nats.url is required for %s" $svc) $global.nats.url) }}
  {{- else }}
    {{- $_ := unset $env "NATS_URL" }}
  {{- end }}
{{- end }}
{{- if and $controlEvents (has $svc (list "instruction-api" "dispatcher")) }}
  {{- $_ := set $env "CONTROL_EVENTS_ENABLED" "true" }}
{{- end }}
{{- if and $global.writeFence (or (eq $svc "instruction-api") (eq $svc "processor") (and (eq $svc "ingest") (not $jetstream))) }}
  {{- if not (hasKey $env "WRITE_FENCE") }}
    {{- $_ := set $env "WRITE_FENCE" "true" }}
  {{- end }}
{{- end }}
{{- if $dispatcherEvents }}
  {{- if not $natsUrlSecretKey }}
    {{- $_ := set $env "NATS_URL" (required "global.nats.url is required when global.controlEvents.enabled" $global.nats.url) }}
  {{- else }}
    {{- $_ := unset $env "NATS_URL" }}
  {{- end }}
  {{- $_ := set $env "CONTROL_EVENTS_STREAM" (default (printf "control-%s" $global.siteId) $global.controlEvents.stream) }}
  {{- with $global.controlEvents.replicas }}
    {{- $_ := set $env "CONTROL_EVENTS_REPLICAS" . }}
  {{- end }}
  {{- with $global.controlEvents.maxAge }}
    {{- $_ := set $env "CONTROL_EVENTS_MAX_AGE" . }}
  {{- end }}
  {{- with $global.controlEvents.maxBytes }}
    {{- $_ := set $env "CONTROL_EVENTS_MAX_BYTES" . }}
  {{- end }}
{{- end }}
{{- if $natsCreds }}
  {{- $_ := set $env "NATS_CREDS_FILE" "/var/run/jammy/nats/credentials" }}
{{- end }}
{{- if $s3 }}
  {{- $_ := set $env "S3_BUCKET" (required "global.s3.bucket is required for S3 services" $global.s3.bucket) }}
  {{- with $global.s3.prefix }}
    {{- $_ := set $env "S3_PREFIX" . }}
  {{- else }}
    {{- $_ := unset $env "S3_PREFIX" }}
  {{- end }}
  {{- if and $global.s3.endpoint (not $archiveAws) }}
    {{- $_ := set $env "S3_ENDPOINT" $global.s3.endpoint }}
  {{- else }}
    {{- $_ := unset $env "S3_ENDPOINT" }}
  {{- end }}
  {{- $_ := set $env "S3_REGION" (ternary "ap-northeast-2" $global.s3.region $archiveAws) }}
  {{- $_ := set $env "S3_FORCE_PATH_STYLE" (ternary false $global.s3.forcePathStyle $archiveAws) }}
  {{- if $s3Ca }}
    {{- $_ := set $env "AWS_CA_BUNDLE" "/var/run/jammy/s3-ca/ca.crt" }}
  {{- end }}
{{- end }}
{{- if eq $svc "dispatcher" }}
  {{- if and (hasKey $env "ALLOCATION_MODE") (not (has $env.ALLOCATION_MODE (list "proportional" "ranking"))) }}
    {{- fail "dispatcher.env.ALLOCATION_MODE must be proportional or ranking" }}
  {{- end }}
  {{- $mode := required "dispatcher.env.LEASE_MODE is required" $app.env.LEASE_MODE }}
  {{- if not (has $mode (list "disabled" "dynamodb")) }}
    {{- fail "dispatcher.env.LEASE_MODE must be disabled or dynamodb" }}
  {{- end }}
  {{- $_ := required "dispatcher.env.PLANT_GATEWAY_URL is required" $app.env.PLANT_GATEWAY_URL }}
  {{- if eq $mode "dynamodb" }}
    {{- $_ := required "dispatcher.env.LEASE_TABLE is required in dynamodb mode" $app.env.LEASE_TABLE }}
    {{- if not (has (toString $app.env.LEASE_AUTO_ACQUIRE) (list "true" "false")) }}
      {{- fail "dispatcher.env.LEASE_AUTO_ACQUIRE must be true or false in dynamodb mode" }}
    {{- end }}
  {{- end }}
{{- end }}
{{- if $hmac }}
  {{- $_ := set $env "HMAC_KEYS_FILE" "/var/run/jammy/hmac/keys.json" }}
{{- end }}
{{- if $dashboard }}
  {{- if not (index $root.Values "instruction-api").enabled }}
    {{- fail "operator-dashboard requires instruction-api" }}
  {{- end }}
  {{- $upstream := include "jammy.name" (dict "root" $root "component" "instruction-api") }}
  {{- $_ := set $env "INSTRUCTION_API_URL" (printf "http://%s:%s" $upstream $httpPort) }}
  {{- $_ := set $env "DASHBOARD_USERS_FILE" "/var/run/jammy/dashboard/users.json" }}
  {{- $_ := set $env "DASHBOARD_HMAC_SECRET_FILE" "/var/run/jammy/dashboard/hmac-secret" }}
{{- end }}
{{- $stageDir := "" -}}
{{- if eq $svc "archiver" }}
  {{- $stageDir = default "/stage" $app.env.STAGE_DIR }}
  {{- $_ := set $env "STAGE_DIR" $stageDir }}
{{- end }}
{{- $lease := and (eq $svc "dispatcher") (eq (toString $app.env.LEASE_MODE) "dynamodb") -}}
{{- $leaderElection := has $svc (list "portal-publisher" "plantsim") -}}
{{- $serviceAccount := "" -}}
{{- if $leaderElection }}
  {{- $serviceAccount = include "jammy.name" . }}
  {{- $_ := set $env "LEADER_ELECTION" "kubernetes" }}
  {{- $_ := set $env "LEADER_ELECTION_LEASE" (include "jammy.name" .) }}
  {{- if eq $svc "plantsim" }}
    {{- $_ := set $env "PLANTSIM_STATE_CONFIGMAP" (include "jammy.name" (dict "root" $root "component" "plantsim-state")) }}
  {{- end }}
{{- end }}
{{- $tolerations := concat (default list $app.tolerations) (list (dict "key" "node.kubernetes.io/not-ready" "operator" "Exists" "effect" "NoExecute" "tolerationSeconds" 30) (dict "key" "node.kubernetes.io/unreachable" "operator" "Exists" "effect" "NoExecute" "tolerationSeconds" 30)) -}}
{{- $priorityClass := "" -}}
{{- if has $svc (list "instruction-api" "dispatcher") }}
  {{- $priorityClass = "jammy-control" }}
{{- else if has $svc (list "ingest" "processor" "archiver") }}
  {{- $priorityClass = "jammy-data" }}
{{- end }}
{{- with $app.priorityClassName }}
  {{- $priorityClass = . }}
{{- end }}
{{- if and (eq $svc "evt-relay") (ne (int $app.replicas) 1) }}
  {{- fail "evt-relay.replicas must be 1" }}
{{- end }}
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ include "jammy.name" . }}
  namespace: {{ include "jammy.namespace" $root }}
  labels:
    {{- include "jammy.selector" . | nindent 4 }}
spec:
  replicas: {{ $app.replicas }}
  selector:
    matchLabels:
      {{- include "jammy.selector" . | nindent 6 }}
  {{- if or (eq $svc "ingest") (and (eq $svc "archiver") .stream) (eq $svc "evt-relay") }}
  strategy:
    type: Recreate
  {{- else if $leaderElection }}
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  {{- else if $dispatcherHA }}
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 0
      maxUnavailable: 1
  {{- else }}
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  {{- end }}
  template:
    metadata:
      labels:
        {{- include "jammy.selector" . | nindent 8 }}
        jammy.io/service: {{ $image | quote }}
      annotations:
        jammy.io/site: {{ required "global.siteId is required" $global.siteId | quote }}
        jammy.io/scrape: "true"
        jammy.io/port: {{ $adminPort | quote }}
        checksum/config: {{ include "jammy.configData" $root | sha256sum }}
    spec:
      {{- include "jammy.podSettings" (merge (dict "stageDir" $stageDir "tolerations" $tolerations "serviceAccount" $serviceAccount) .) | nindent 6 }}
      {{- with $priorityClass }}
      priorityClassName: {{ . }}
      {{- end }}
      terminationGracePeriodSeconds: {{ if $http }}35{{ else }}30{{ end }}
      {{- if $app.spread }}
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: ScheduleAnyway
          labelSelector:
            matchLabels:
              {{- include "jammy.selector" . | nindent 14 }}
      {{- end }}
      {{- if $dispatcherHA }}
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - topologyKey: kubernetes.io/hostname
              labelSelector:
                matchLabels:
                  {{- include "jammy.selector" . | nindent 18 }}
      {{- else if and $apiHA (not $app.spread) }}
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    {{- include "jammy.selector" . | nindent 20 }}
      {{- end }}
      containers:
        - name: {{ $svc }}
          image: {{ include "jammy.image" (dict "root" $root "image" $image) | quote }}
          securityContext:
            {{- include "jammy.security" . | nindent 12 }}
          resources:
            {{- toYaml $app.resources | nindent 12 }}
          ports:
            {{- if $http }}
            - {name: http, containerPort: {{ $httpPort }}}
            {{- end }}
            - {name: admin, containerPort: {{ $adminPort }}}
          readinessProbe:
            httpGet: {path: /readyz, port: {{ $adminPort }}}
          livenessProbe:
            httpGet: {path: /livez, port: {{ $adminPort }}}
            {{- if eq $svc "dispatcher" }}
            periodSeconds: 5
            failureThreshold: 3
            terminationGracePeriodSeconds: 5
            {{- end }}
          {{- if $http }}
          lifecycle:
            preStop:
              sleep: {seconds: 5}
          {{- end }}
          envFrom:
            - configMapRef:
                name: {{ include "jammy.name" (dict "root" $root "component" "config") }}
          env:
            {{- range $key, $value := $env }}
            - name: {{ $key }}
              value: {{ $value | toString | quote }}
            {{- end }}
            {{- if $leaderElection }}
            - name: POD_NAMESPACE
              valueFrom: {fieldRef: {fieldPath: metadata.namespace}}
            {{- if eq $svc "plantsim" }}
            - name: POD_IP
              valueFrom: {fieldRef: {fieldPath: status.podIP}}
            {{- end }}
            {{- end }}
            {{- if $database }}
            {{- include "jammy.secretEnv" (dict "key" "DATABASE_URL" "global" $global) | nindent 12 }}
            {{- end }}
            {{- if and $nats $natsUrlSecretKey }}
            {{- include "jammy.secretEnv" (dict "envKey" "NATS_URL" "key" $natsUrlSecretKey "global" $global) | nindent 12 }}
            {{- end }}
            {{- if $s3 }}
            {{- $s3Secret := $global.s3.existingSecret }}
            {{- range list "AWS_ACCESS_KEY_ID" "AWS_SECRET_ACCESS_KEY" }}
            {{- include "jammy.secretEnv" (dict "key" . "global" $global "secretName" $s3Secret "optional" (not $s3Secret)) | nindent 12 }}
            {{- end }}
            {{- else if or $lease (and (eq $svc "dispatcher") $app.env.SQS_QUEUE_URL) }}
            {{- range list "AWS_ACCESS_KEY_ID" "AWS_SECRET_ACCESS_KEY" }}
            {{- include "jammy.secretEnv" (dict "key" . "global" $global "optional" true) | nindent 12 }}
            {{- end }}
            {{- end }}
          volumeMounts:
            - {name: tmp, mountPath: /tmp}
            {{- if $stageDir }}
            - {name: stage, mountPath: {{ $stageDir | quote }}}
            {{- end }}
            {{- if $hmac }}
            - {name: hmac, mountPath: /var/run/jammy/hmac, readOnly: true}
            {{- end }}
            {{- if $dashboard }}
            - {name: dashboard, mountPath: /var/run/jammy/dashboard, readOnly: true}
            {{- end }}
            {{- if $natsCreds }}
            - {name: nats, mountPath: /var/run/jammy/nats, readOnly: true}
            {{- end }}
            {{- if $s3Ca }}
            - {name: s3-ca, mountPath: /var/run/jammy/s3-ca, readOnly: true}
            {{- end }}
      volumes:
        - name: tmp
          emptyDir: {}
        {{- if $stageDir }}
        - name: stage
          emptyDir: {}
        {{- end }}
        {{- if $hmac }}
        - name: hmac
          secret:
            secretName: {{ required "global.existingSecret is required for instruction-api" $global.existingSecret | quote }}
            items:
              - {key: HMAC_KEYS, path: keys.json}
        {{- end }}
        {{- if $dashboard }}
        - name: dashboard
          secret:
            secretName: {{ required "global.existingSecret is required for operator-dashboard" $global.existingSecret | quote }}
            items:
              - {key: DASHBOARD_USERS, path: users.json}
              - {key: DASHBOARD_HMAC_SECRET, path: hmac-secret}
        {{- end }}
        {{- if $natsCreds }}
        - name: nats
          secret:
            secretName: {{ $global.nats.existingSecret | quote }}
            items:
              - {key: NATS_CREDS, path: credentials}
        {{- end }}
        {{- if $s3Ca }}
        - name: s3-ca
          configMap:
            name: {{ $global.s3.caConfigMap | quote }}
            items:
              - {key: {{ default "ca.crt" $global.s3.caConfigMapKey | quote }}, path: ca.crt}
        {{- end }}
{{- end -}}

{{- define "jammy.service" -}}
{{- $capabilities := include "jammy.serviceCapabilities" .service | fromJson -}}
apiVersion: v1
kind: Service
metadata:
  name: {{ include "jammy.name" . }}
  namespace: {{ include "jammy.namespace" .root }}
  labels:
    {{- include "jammy.selector" . | nindent 4 }}
spec:
  type: {{ .type }}
  selector:
    {{- include "jammy.selector" . | nindent 4 }}
  ports:
    {{- if $capabilities.http }}
    - name: http
      port: {{ include "jammy.httpPort" . }}
      targetPort: http
      {{- with .nodePort }}
      nodePort: {{ . }}
      {{- end }}
    {{- end }}
    {{- if eq .type "ClusterIP" }}
    - name: admin
      port: {{ include "jammy.adminPort" . }}
      targetPort: admin
    {{- end }}
{{- end -}}

{{- define "jammy.pdb" -}}
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: {{ include "jammy.name" . }}
  namespace: {{ include "jammy.namespace" .root }}
  labels:
    {{- include "jammy.selector" . | nindent 4 }}
spec:
  maxUnavailable: 1
  selector:
    matchLabels:
      {{- include "jammy.selector" . | nindent 6 }}
{{- end -}}

{{- define "jammy.configData" -}}
SITE_ID: {{ required "global.siteId is required" .Values.global.siteId | quote }}
LOG_LEVEL: "info"
SHUTDOWN_TIMEOUT_SECONDS: "25"
OTEL_EXPORTER_OTLP_ENDPOINT: {{ .Values.global.otlpEndpoint | quote }}
{{- end -}}
