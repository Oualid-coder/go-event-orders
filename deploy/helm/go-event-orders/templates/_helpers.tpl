{{/* Labels shared by every object of the release. */}}
{{- define "go-event-orders.labels" -}}
app.kubernetes.io/part-of: go-event-orders
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end }}

{{/* Labels selecting the pods of the release. */}}
{{- define "go-event-orders.partOf" -}}
app.kubernetes.io/part-of: go-event-orders
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}
