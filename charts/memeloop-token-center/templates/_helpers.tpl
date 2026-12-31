{{- define "memeloop-token-center.name" -}}
memeloop-token-center
{{- end -}}
{{- define "memeloop-token-center.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name (default (include "memeloop-token-center.name" .) .Values.nameOverride) | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- define "memeloop-token-center.roleName" -}}
{{- printf "%s-%s" (include "memeloop-token-center.fullname" .root) .role | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- define "memeloop-token-center.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "memeloop-token-center.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}
{{- define "memeloop-token-center.labels" -}}
app.kubernetes.io/name: {{ include "memeloop-token-center.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "memeloop-token-center.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s@%s" .Values.image.repository .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository .Values.image.tag -}}
{{- end -}}
{{- end -}}

{{- define "memeloop-token-center.roleImage" -}}
{{- $role := index .root.Values.roles .role -}}
{{- if $role.image -}}
{{- printf "%s@%s" $role.image.repository $role.image.digest -}}
{{- else -}}
{{- include "memeloop-token-center.image" .root -}}
{{- end -}}
{{- end -}}

{{- define "memeloop-token-center.env" -}}
{{- $role := .role -}}
{{- $projector := eq $role "conversation-projector" -}}
{{- with .root -}}
{{- $limits := .Values.config -}}
{{- if $projector -}}
{{- $limits = merge (dict) (index .Values.roles $role) .Values.config -}}
{{- end -}}
- name: MTC_DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.config.databaseUrlSecret.name }}
      key: {{ .Values.config.databaseUrlSecret.key }}
- name: MTC_DATABASE_MAX_CONNECTIONS
  value: {{ printf "%d" (int64 $limits.databaseMaxConnections) | quote }}
- name: MTC_DATABASE_AUX_POOL_MAX_CONNECTIONS
  value: {{ printf "%d" (int64 $limits.databaseAuxPoolMaxConnections) | quote }}
{{- if not $projector }}
{{- if hasKey .Values.config "terminalNamespace" }}
- name: MTC_TERMINAL_NAMESPACE
  value: {{ .Values.config.terminalNamespace | quote }}
{{- end }}
{{- with .Values.config.terminalHistoryNamespaces }}
{{- if has $.root.Values.config.terminalNamespace . }}
{{- fail "terminalHistoryNamespaces must not include terminalNamespace" }}
{{- end }}
- name: MTC_TERMINAL_HISTORY_NAMESPACES
  value: {{ join "," . | quote }}
{{- end }}
{{- end }}
{{- if hasKey $limits "projectionBatchLimit" }}
- name: MTC_PROJECTION_BATCH_LIMIT
  value: {{ printf "%d" (int64 $limits.projectionBatchLimit) | quote }}
{{- end }}
{{- if hasKey $limits "conversationProjectionConcurrency" }}
- name: MTC_CONVERSATION_PROJECTION_CONCURRENCY
  value: {{ printf "%d" (int64 $limits.conversationProjectionConcurrency) | quote }}
{{- end }}
{{- if not $projector }}
{{- if hasKey .Values.config "maxTcpConnections" }}
- name: MTC_MAX_TCP_CONNECTIONS
  value: {{ printf "%d" (int64 .Values.config.maxTcpConnections) | quote }}
{{- end }}
{{- if hasKey .Values.config "maxTcpConnectionsPerIp" }}
- name: MTC_MAX_TCP_CONNECTIONS_PER_IP
  value: {{ printf "%d" (int64 .Values.config.maxTcpConnectionsPerIp) | quote }}
{{- end }}
{{- if hasKey .Values.config "oauthRefreshAtPercent" }}
- name: MTC_OAUTH_REFRESH_AT_PERCENT
  value: {{ printf "%d" (int64 .Values.config.oauthRefreshAtPercent) | quote }}
{{- end }}
{{- if hasKey .Values.config "maxHttp2ConcurrentStreams" }}
- name: MTC_MAX_HTTP2_CONCURRENT_STREAMS
  value: {{ printf "%d" (int64 .Values.config.maxHttp2ConcurrentStreams) | quote }}
{{- end }}
- name: MTC_PROXY_MEMORY_BUDGET_BYTES
  value: {{ printf "%d" (int64 .Values.config.proxyMemoryBudgetBytes) | quote }}
- name: MTC_GATEWAY_BODY_READ_CONCURRENCY
  value: {{ .Values.config.gatewayBodyReadConcurrency | quote }}
- name: MTC_RESPONSES_BODY_MAX_BYTES
  value: {{ printf "%d" (int64 .Values.config.responsesBodyMaxBytes) | quote }}
- name: MTC_RESPONSES_BODY_READ_CONCURRENCY
  value: {{ .Values.config.responsesBodyReadConcurrency | quote }}
- name: MTC_AUDIO_BODY_MAX_BYTES
  value: {{ printf "%d" (int64 .Values.config.audioBodyMaxBytes) | quote }}
{{- end }}
- name: MTC_RAW_BODY_BACKUP_ENABLED
  value: {{ ternary "1" "0" .Values.config.rawBodyBackup.enabled | quote }}
- name: MTC_ARCHIVE_SPOOL_COMPRESSION_ENABLED
  value: {{ .Values.config.archiveSpoolCompression.enabled | quote }}
- name: MTC_ARCHIVE_OBJECT_COMPRESSION_ENABLED
  value: {{ .Values.config.archiveObjectCompression.enabled | quote }}
{{- if not $projector }}
- name: MTC_UPSTREAM_HEALTH_PROBE_LEASE_MILLIS
  value: {{ .Values.config.upstreamHealth.probeLeaseMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_PROBE_HEARTBEAT_MILLIS
  value: {{ .Values.config.upstreamHealth.probeHeartbeatMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_RATE_LIMITED_COOLDOWN_MILLIS
  value: {{ .Values.config.upstreamHealth.rateLimitedCooldownMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_UNAVAILABLE_COOLDOWN_MILLIS
  value: {{ .Values.config.upstreamHealth.unavailableCooldownMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_INVALID_RESPONSE_COOLDOWN_MILLIS
  value: {{ .Values.config.upstreamHealth.invalidResponseCooldownMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_CONNECTION_COOLDOWN_MILLIS
  value: {{ .Values.config.upstreamHealth.connectionCooldownMillis | quote }}
- name: MTC_UPSTREAM_HEALTH_FAILURE_DOMAIN_ENFORCEMENT_ENABLED
  value: {{ .Values.config.upstreamHealth.failureDomainEnforcementEnabled | quote }}
{{- end }}
- name: MTC_KEY_PEPPER
  valueFrom:
    secretKeyRef:
      name: {{ .Values.config.keyPepperSecret.name }}
      key: {{ .Values.config.keyPepperSecret.key }}
- name: MTC_ARCHIVE_BACKEND
  value: {{ .Values.config.archiveBackend | quote }}
{{- $primary := deepCopy .Values.config.s3 }}
{{- if .Values.rustfs.connectArchive }}
{{- $_ := set $primary "endpoint" (printf "http://%s:9000" (include "memeloop-token-center.rustfsName" .)) }}
{{- $_ := set $primary "allowHttp" true }}
{{- end }}
{{- $stores := dict "S3" $primary "ARCHIVE_OBJECT_S3" .Values.config.archiveObjectS3 "ARCHIVE_STAGING_S3" .Values.config.archiveStagingS3 "ARCHIVE_HISTORICAL_OBJECT_S3" .Values.config.archiveHistoricalObjectS3 }}
{{- $seen := dict }}
{{- range $kind := list "S3" "ARCHIVE_OBJECT_S3" "ARCHIVE_STAGING_S3" "ARCHIVE_HISTORICAL_OBJECT_S3" }}
{{- with index $stores $kind }}
{{- if or $.root.Values.config.archiveStagingS3 $.root.Values.config.archiveHistoricalObjectS3 }}
{{- $identity := toJson (list (regexReplaceAll "/+$" .endpoint "") .bucket) }}
{{- if hasKey $seen $identity }}{{ fail "split archive stores must use distinct endpoint/bucket pairs" }}{{ end }}
{{- $_ := set $seen $identity true }}
{{- end }}
- name: MTC_{{ $kind }}_BUCKET
  value: {{ .bucket | quote }}
{{- if eq $kind "S3" }}
- name: MTC_S3_CONNECT_TIMEOUT_MILLIS
  value: {{ .connectTimeoutMillis | quote }}
- name: MTC_S3_REQUEST_TIMEOUT_MILLIS
  value: {{ .requestTimeoutMillis | quote }}
- name: MTC_S3_READINESS_DEADLINE_MILLIS
  value: {{ .readinessDeadlineMillis | quote }}
{{- end }}
- name: MTC_{{ $kind }}_ENDPOINT
  value: {{ .endpoint | quote }}
- name: MTC_{{ $kind }}_REGION
  value: {{ .region | quote }}
- name: MTC_{{ $kind }}_ALLOW_HTTP
  value: {{ .allowHttp | quote }}
- name: MTC_{{ $kind }}_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .credentialsSecret.name | quote }}
      key: {{ .credentialsSecret.accessKey | quote }}
- name: MTC_{{ $kind }}_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .credentialsSecret.name | quote }}
      key: {{ .credentialsSecret.secretKey | quote }}
{{- end }}
{{- end }}
{{- with .Values.config.archiveResponseWriteRulesSecret }}
- name: MTC_ARCHIVE_RESPONSE_WRITE_RULES
  valueFrom:
    secretKeyRef:
      name: {{ .name | quote }}
      key: {{ .key | quote }}
{{- end }}
{{- if and .Values.config.archiveStagingS3 (not .Values.config.archiveResponseWriteRulesSecret) }}
{{- fail "config.archiveStagingS3 requires config.archiveResponseWriteRulesSecret" }}
{{- end }}
{{- if not $projector }}
- name: MTC_UPSTREAM_OPENAI_URL
  value: {{ .Values.config.upstream.openaiUrl | quote }}
- name: MTC_UPSTREAM_ANTHROPIC_URL
  value: {{ .Values.config.upstream.anthropicUrl | quote }}
{{- if .Values.plugins.enabled }}
- name: MTC_PLUGIN_DIR
  value: {{ .Values.plugins.mountPath | quote }}
{{- end }}
{{- end }}
{{- if .Values.history.enabled }}
- name: MTC_REQUEST_HISTORY_URL
  value: {{ .Values.history.url | quote }}
- name: MTC_REQUEST_HISTORY_DATABASE
  value: {{ .Values.history.database | quote }}
{{- $credentials := list "reader" }}
{{- if eq $role "worker" }}{{- $credentials = list "writer" }}{{- end }}
{{- if eq $role "all" }}{{- $credentials = list "reader" "writer" }}{{- end }}
{{- range $kind := $credentials }}
{{- $credential := index $.root.Values.history $kind }}
{{- $secret := required (printf "history.%s.existingSecret is required for role %s" $kind $role) $credential.existingSecret }}
- name: {{ printf "MTC_REQUEST_HISTORY_%s_USER" (upper $kind) }}
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ required (printf "history.%s.userKey is required for role %s" $kind $role) $credential.userKey | quote }}
- name: {{ printf "MTC_REQUEST_HISTORY_%s_PASSWORD" (upper $kind) }}
  valueFrom:
    secretKeyRef:
      name: {{ $secret | quote }}
      key: {{ required (printf "history.%s.passwordKey is required for role %s" $kind $role) $credential.passwordKey | quote }}
{{- end }}
{{- end }}
{{- end }}
{{- end -}}

{{/* Policies are additive: exclude the projector from every general client policy. */}}
{{- define "memeloop-token-center.clientSelector" -}}
matchLabels:
  app.kubernetes.io/name: {{ include "memeloop-token-center.name" . }}
  app.kubernetes.io/instance: {{ .Release.Name }}
{{- if (index .Values.roles "conversation-projector" | default dict).enabled }}
matchExpressions:
  - key: app.kubernetes.io/component
    operator: NotIn
    values: [conversation-projector]
{{- end }}
{{- end -}}

{{- define "memeloop-token-center.proxyEnv" -}}
{{- with .Values.config.outboundProxy }}
{{- if .url }}
- name: HTTP_PROXY
  value: {{ .url | quote }}
- name: HTTPS_PROXY
  value: {{ .url | quote }}
- name: NO_PROXY
  value: {{ .noProxy | quote }}
- name: http_proxy
  value: {{ .url | quote }}
- name: https_proxy
  value: {{ .url | quote }}
- name: no_proxy
  value: {{ .noProxy | quote }}
{{- end }}
{{- end }}
{{- end -}}
{{/* Parse supported Kubernetes memory quantities for the hard workload budget gate. */}}
{{- define "memeloop-token-center.memoryBytes" -}}
{{- $value := toString . -}}
{{- if not (regexMatch "^[0-9]+(\\.[0-9]+)?(Ki|Mi|Gi|Ti|k|M|G|T)?$" $value) -}}
{{- fail "memory limit must be numeric bytes or a Ki/Mi/Gi/Ti/k/M/G/T quantity" -}}
{{- end -}}
{{- $suffix := regexFind "[A-Za-z]+$" $value -}}
{{- $amount := float64 (trimSuffix $suffix $value) -}}
{{- $scale := dict "" 1 "Ki" 1024 "Mi" 1048576 "Gi" 1073741824 "Ti" 1099511627776 "k" 1000 "M" 1000000 "G" 1000000000 "T" 1000000000000 -}}
{{- printf "%d" (int64 (mulf $amount (index $scale $suffix))) -}}
{{- end -}}
