{{/* 完整名称 */}}
{{- define "gpu-descheduler-webhook.fullname" -}}
{{- default .Chart.Name .Values.fullnameOverride -}}
{{- end -}}

{{/* 基础标签 */}}
{{- define "gpu-descheduler-webhook.labels" -}}
app: {{ include "gpu-descheduler-webhook.fullname" . }}
chart: {{ .Chart.Name }}-{{ .Chart.Version }}
release: {{ .Release.Name }}
{{- end -}}

{{/* Pod选择器标签 */}}
{{- define "gpu-descheduler-webhook.selectorLabels" -}}
app: {{ include "gpu-descheduler-webhook.fullname" . }}
release: {{ .Release.Name }}
{{- end -}}

{{/* Namespace for all namespaced resources: values.namespace, or the release namespace */}}
{{- define "gpu-descheduler-webhook.namespace" -}}
{{- default .Release.Namespace .Values.namespace -}}
{{- end -}}

{{/* Webhook container image */}}
{{- define "gpu-descheduler-webhook.image" -}}
{{- $repo := .Values.image.repository | default "projecthami/gpu-descheduler-webhook" -}}
{{- $tag := .Values.image.tag | default (printf "v%s" (trimPrefix "v" .Chart.AppVersion)) -}}
{{- if regexMatch "^v?0\\.0\\.[1-3]$" (.Values.image.tag | default "" | toString) -}}
{{- fail (printf "image.tag %s is older than this chart and does not know its flags, upgrade with --reset-then-reuse-values --set image.tag=" $tag) -}}
{{- end -}}
{{- if .Values.image.registry -}}
{{ .Values.image.registry }}/{{ $repo }}:{{ $tag }}
{{- else -}}
{{ $repo }}:{{ $tag }}
{{- end -}}
{{- end -}}

{{/* Secret that holds the webhook certificate */}}
{{- define "gpu-descheduler-webhook.certSecret" -}}
{{- if and .Values.certManager .Values.certManager.enabled -}}
{{ .Values.certManager.secretName | default "gpu-descheduler-webhook-tls" }}
{{- else -}}
{{ include "gpu-descheduler-webhook.fullname" . }}-cert
{{- end -}}
{{- end -}}

{{/* true when the descheduler issues its own certificate */}}
{{- define "gpu-descheduler-webhook.manageCerts" -}}
{{- if not (and .Values.certManager .Values.certManager.enabled) }}true{{ end -}}
{{- end -}}

{{/* Set when auto-defrag runs. A release upgraded with --reuse-values has no defrag values. */}}
{{- define "gpu-descheduler-webhook.defrag" -}}
{{- $mode := (.Values.defrag | default dict).mode | default "Disabled" -}}
{{- if not (has $mode (list "Disabled" "DryRun" "Execute")) -}}
{{- fail (printf "defrag.mode %s is not supported, use Disabled, DryRun or Execute" $mode) -}}
{{- end -}}
{{- if ne $mode "Disabled" -}}
{{- if not .Values.defrag.interval -}}
{{- fail "the defrag defaults are missing, upgrade with --reset-then-reuse-values instead of --reuse-values" -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/* Value of a flag in .Values.args, in every form the binary accepts: list $ "flag" "default" */}}
{{- define "gpu-descheduler-webhook.arg" -}}
{{- $name := index . 1 -}}
{{- $value := index . 2 -}}
{{- $next := false -}}
{{- range (index . 0).Values.args -}}
{{- $arg := toString . -}}
{{- if $next -}}
{{- $value = $arg -}}
{{- $next = false -}}
{{- else if regexMatch (printf "^--?%s$" $name) $arg -}}
{{- $next = true -}}
{{- else if regexMatch (printf "^--?%s=" $name) $arg -}}
{{- $value = regexReplaceAll "^[^=]*=" $arg "" -}}
{{- end -}}
{{- end -}}
{{- $value -}}
{{- end -}}
