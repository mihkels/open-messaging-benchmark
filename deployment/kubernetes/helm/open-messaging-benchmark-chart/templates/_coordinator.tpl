#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

{{- define "omb.coordinatorPod" -}}
metadata:
  labels:
    {{- include "omb.selectorLabels" . | nindent 4 }}
    app.kubernetes.io/component: coordinator
  {{- with .Values.coordinator.podAnnotations }}
  annotations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
spec:
  serviceAccountName: {{ include "omb.serviceAccountName" . }}
  automountServiceAccountToken: false
  {{- if eq .Values.coordinator.mode "job" }}
  restartPolicy: Never
  {{- end }}
  {{- with .Values.imagePullSecrets }}
  imagePullSecrets:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  securityContext:
    {{- toYaml .Values.podSecurityContext | nindent 4 }}
  containers:
    - name: coordinator
      image: {{ include "omb.image" . }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      securityContext:
        {{- toYaml .Values.securityContext | nindent 8 }}
      env:
        - name: WORKERS
          value: {{ include "omb.workers" . | quote }}
        - name: EXPECTED_WORKERS
          value: {{ .Values.workers.replicas | quote }}
        - name: DRIVER
          value: {{ include "omb.driverPath" . | quote }}
        - name: WORKLOAD
          value: {{ include "omb.workloadPath" . | quote }}
        - name: SUPERVISOR_HEAP_OPTS
          value: {{ .Values.coordinator.heapOpts | quote }}
        {{- with include "omb.authEnv" . }}
        {{- . | nindent 8 }}
        {{- end }}
        {{- if .Values.workers.tls.enabled }}
        # dns:// discovery then reaches the workers over https://
        - name: OMB_WORKER_CA_FILE
          value: /tls/tls.crt
        {{- end }}
        {{- with .Values.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      command: ["bash", "-c"]
      {{- if eq .Values.coordinator.mode "job" }}
      args:
        - |
          set -euo pipefail
          benchmark --drivers "$DRIVER" --workers "$WORKERS" --expected-workers "$EXPECTED_WORKERS" -o /results/result.json "$@" "$WORKLOAD"
          if [ -f /results/result.json ]; then
            result_file=/results/result.json
          elif [ -f /results/result-summary.json ]; then
            result_file=/results/result-summary.json
          else
            echo "Expected /results/result.json or /results/result-summary.json" >&2
            exit 1
          fi
          echo "----- OMB RESULT BEGIN -----"
          cat "$result_file"
          echo
          echo "----- OMB RESULT END -----"
        - benchmark
        {{- range .Values.coordinator.extraArgs }}
        - {{ . | quote }}
        {{- end }}
      {{- else }}
      args:
        - |
          echo "Start a run with:"
          echo '  benchmark --drivers "$DRIVER" --workers "$WORKERS" --expected-workers "$EXPECTED_WORKERS" -o /results/result.json "$WORKLOAD"'
          exec sleep infinity
      {{- end }}
      resources:
        {{- toYaml .Values.coordinator.resources | nindent 8 }}
      volumeMounts:
        {{- include "omb.volumeMounts" . | nindent 8 }}
        {{- if .Values.workers.tls.enabled }}
        - name: worker-tls
          mountPath: /tls
          readOnly: true
        {{- end }}
  volumes:
    {{- include "omb.volumes" . | nindent 4 }}
    {{- if .Values.workers.tls.enabled }}
    # Only the certificate: the coordinator never needs the workers' private key
    - name: worker-tls
      secret:
        secretName: {{ include "omb.tlsSecretName" . }}
        items:
          - key: tls.crt
            path: tls.crt
    {{- end }}
  {{- with .Values.coordinator.nodeSelector }}
  nodeSelector:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.coordinator.tolerations }}
  tolerations:
    {{- toYaml . | nindent 4 }}
  {{- end }}
  {{- with .Values.coordinator.affinity }}
  affinity:
    {{- toYaml . | nindent 4 }}
  {{- end }}
{{- end }}
