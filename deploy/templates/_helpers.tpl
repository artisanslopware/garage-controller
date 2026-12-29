{{- define "garage-controller.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "garage-controller.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- include "garage-controller.name" . }}
{{- end }}
{{- end }}

{{- define "garage-controller.image" -}}
{{- with .Values.controller.image -}}
{{- if .digest -}}
{{- printf "%s@%s" .repository .digest -}}
{{- else -}}
{{- printf "%s:%s" .repository (default $.Chart.AppVersion .tag) -}}
{{- end -}}
{{- end -}}
{{- end }}

{{- define "garage-controller.scheduling" -}}
{{- with .Values.controller.nodeSelector }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .Values.controller.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{- define "garage-controller.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "garage-controller.labels" -}}
helm.sh/chart: {{ include "garage-controller.chart" . }}
{{ include "garage-controller.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "garage-controller.selectorLabels" -}}
app.kubernetes.io/name: {{ include "garage-controller.name" . }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end }}

{{- define "garage-controller.serviceAccountName" -}}
{{- default (include "garage-controller.fullname" .) .Values.controller.serviceAccount.name }}
{{- end }}

{{- define "garage-controller.bootstrapPrefix" -}}
{{- $prefix := default "garage-operator" .Values.fullnameOverride | trunc 38 | trimSuffix "-" -}}
{{- if eq $prefix "" -}}
{{- fail "bootstrap resource prefix is empty; choose a different fullnameOverride" -}}
{{- end -}}
{{- $fullname := include "garage-controller.fullname" . -}}
{{- $serviceAccount := include "garage-controller.serviceAccountName" . -}}
{{- range $sa := list (printf "%s-bootstrap" $prefix) (printf "%s-bootstrap-cleanup" $prefix) -}}
{{- if eq $sa $serviceAccount -}}
{{- fail (printf "bootstrap ServiceAccount name %q collides with the controller ServiceAccount name; choose a shorter or distinct fullnameOverride" $sa) -}}
{{- end -}}
{{- end -}}
{{- $layoutClusterRole := printf "%s-bootstrap-layout" $prefix -}}
{{- $cleanupLayoutClusterRole := printf "%s-bootstrap-cleanup-layout" $prefix -}}
{{- range $cr := list $layoutClusterRole $cleanupLayoutClusterRole -}}
{{- if eq $cr $fullname -}}
{{- fail (printf "bootstrap ClusterRole name %q collides with a controller ClusterRole name; choose a shorter or distinct fullnameOverride" $cr) -}}
{{- end -}}
{{- end -}}
{{- $prefix -}}
{{- end }}

{{- define "garage-controller.bootstrapServiceAccountName" -}}
{{- printf "%s-bootstrap" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapGarageRoleName" -}}
{{- printf "%s-bootstrap-garage" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapSecretRoleName" -}}
{{- printf "%s-bootstrap-secret" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapLayoutClusterRoleName" -}}
{{- printf "%s-bootstrap-layout" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapLayoutClusterRoleBindingName" -}}
{{- printf "%s-bootstrap-layout" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapCleanupSecretRoleName" -}}
{{- printf "%s-bootstrap-cleanup-secret" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapCleanupJobName" -}}
{{- printf "%s-bootstrap-cleanup" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapReleaseNameAnnotation" -}}
garage.artisanslopware.github.io/bootstrap-release-name
{{- end }}

{{- define "garage-controller.bootstrapReleaseNamespaceAnnotation" -}}
garage.artisanslopware.github.io/bootstrap-release-namespace
{{- end }}

{{- define "garage-controller.garagePodSelector" -}}
{{- $labels := list }}
{{- range $key, $value := .Values.garage.podSelector }}
{{- $labels = append $labels (printf "%s=%s" $key $value) }}
{{- end }}
{{- join "," $labels }}
{{- end }}

{{- define "garage-controller.adminTokenSecretName" -}}
{{- $tokenSecret := .Values.garage.tokenSecret | default dict }}
{{- required "garage.tokenSecret.name is required" $tokenSecret.name }}
{{- end }}

{{- define "garage-controller.adminTokenSecretKey" -}}
{{- $tokenSecret := .Values.garage.tokenSecret | default dict }}
{{- required "garage.tokenSecret.key is required" $tokenSecret.key }}
{{- end }}

{{- define "garage-controller.bootstrapEnv" -}}
- name: GARAGE_BOOTSTRAP_OPERATOR_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
- name: GARAGE_BOOTSTRAP_SECRET_NAME
  value: {{ include "garage-controller.adminTokenSecretName" . | quote }}
- name: GARAGE_BOOTSTRAP_SECRET_KEY
  value: {{ include "garage-controller.adminTokenSecretKey" . | quote }}
- name: GARAGE_BOOTSTRAP_GARAGE_NAMESPACE
  value: {{ .Values.garage.namespace | quote }}
- name: GARAGE_BOOTSTRAP_GARAGE_SELECTOR
  value: {{ required "garage.podSelector is required when admin token bootstrapping is enabled" (include "garage-controller.garagePodSelector" .) | quote }}
- name: GARAGE_BOOTSTRAP_GARAGE_CONTAINER
  value: {{ .Values.garage.containerName | quote }}
- name: GARAGE_BOOTSTRAP_RELEASE_NAME
  value: {{ .Release.Name | quote }}
- name: GARAGE_BOOTSTRAP_RELEASE_NAMESPACE
  value: {{ .Release.Namespace | quote }}
{{- end }}

{{- define "garage-controller.bootstrapCleanupGarageRoleName" -}}
{{- printf "%s-bootstrap-cleanup-garage" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.bootstrapCleanupLayoutClusterRoleName" -}}
{{- printf "%s-bootstrap-cleanup-layout" (include "garage-controller.bootstrapPrefix" .) }}
{{- end }}

{{- define "garage-controller.metricsAddress" -}}
{{- if .Values.metrics.enabled -}}
{{- $metricsPort := int .Values.metrics.port -}}
{{- if eq $metricsPort 8080 -}}
{{- fail (printf "metrics.port (%d) must differ from the controller HTTP port (8080)" $metricsPort) -}}
{{- end -}}
{{- printf ":%d" $metricsPort -}}
{{- else -}}
0
{{- end -}}
{{- end }}

{{- define "garage-controller.metricsServiceName" -}}
{{- $fullname := include "garage-controller.fullname" . -}}
{{- $name := printf "%s-metrics" ($fullname | trunc 55 | trimSuffix "-") -}}
{{- if eq $name $fullname -}}
{{- fail (printf "metrics Service name %q collides with the controller Service name; choose a shorter nameOverride or fullnameOverride" $name) -}}
{{- end -}}
{{- $name -}}
{{- end }}
