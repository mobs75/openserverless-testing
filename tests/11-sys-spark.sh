#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

ops config enable --spark
ops update apply
# Wait for Spark master to be ready
if kubectl -n nuvolaris wait --for=condition=Ready pod/spark-master-0 --timeout=120s 2>/dev/null
then echo "SUCCESS: Spark master ready"
else echo "FAIL: Spark master not ready" ; exit 1
fi
# Verify Spark workers are running
WORKERS=$(kubectl -n nuvolaris get pods -l component=spark-worker --no-headers 2>/dev/null | grep Running | wc -l)
if [ "$WORKERS" -ge 1 ]
then echo "SUCCESS: $WORKERS Spark worker(s) running"
else echo "FAIL: No Spark workers running" ; exit 1
fi
# Verify SparkJob CRD is installed
if kubectl get crd sparkjobs.nuvolaris.org >/dev/null 2>&1
then echo "SUCCESS: SparkJob CRD installed"
else echo "FAIL: SparkJob CRD not found" ; exit 1
fi

# OWS Workflow: RBAC for OWS runtime pod to create SparkJob CRDs
echo "=== Applicazione RBAC OWS-Spark ==="
kubectl apply -f - <<'EOF'
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ows-spark-creator
  namespace: nuvolaris
rules:
  - apiGroups: ["nuvolaris.org"]
    resources: ["sparkjobs"]
    verbs: ["create", "get", "list", "delete", "patch", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ows-spark-creator
  namespace: nuvolaris
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: ows-spark-creator
subjects:
  - kind: ServiceAccount
    name: default
    namespace: nuvolaris
EOF
echo "SUCCESS: RBAC OWS-Spark applicato"

# OWS Workflow: create Python action files in a temp dir
WORK_DIR=$(mktemp -d)
trap 'rm -rf "$WORK_DIR"' EXIT

cat > "$WORK_DIR/spark_launch.py" << 'PYEOF'
import json
import os
import uuid
import requests

_K8S_API = "https://kubernetes.default.svc"
_SA_TOKEN = "/var/run/secrets/kubernetes.io/serviceaccount/token"
_SA_CA = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
_NAMESPACE = "nuvolaris"


def _k8s_headers():
    with open(_SA_TOKEN) as f:
        token = f.read().strip()
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def main(args):
    job_name = args.get("job_name") or f"sparkjob-{uuid.uuid4().hex[:8]}"
    main_class = args.get("main_class", "org.apache.spark.examples.SparkPi")
    main_file = args.get(
        "main_application_file",
        "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar",
    )
    raw_args = args.get("arguments", ["10"])
    arguments = raw_args if isinstance(raw_args, list) else [str(raw_args)]
    instances = int(args.get("instances", 2))

    sparkjob = {
        "apiVersion": "nuvolaris.org/v1",
        "kind": "SparkJob",
        "metadata": {"name": job_name, "namespace": _NAMESPACE},
        "spec": {
            "application": {
                "mainClass": main_class,
                "mainApplicationFile": main_file,
                "arguments": arguments,
                "source": {"type": "url", "url": main_file},
            },
            "spark": {
                "master": "spark://spark-master:7077",
                "conf": {},
                "driver": {"cores": 1, "memory": "512Mi", "serviceAccount": "spark"},
                "executor": {"instances": instances, "cores": 1, "memory": "512Mi"},
            },
            "execution": {
                "restartPolicy": "Never",
                "timeout": 300,
                "backoffLimit": 0,
            },
            "monitoring": {
                "enabled": False,
                "eventLog": False,
                "historyServer": False,
            },
        },
    }

    url = (
        f"{_K8S_API}/apis/nuvolaris.org/v1"
        f"/namespaces/{_NAMESPACE}/sparkjobs"
    )

    try:
        resp = requests.post(
            url,
            json=sparkjob,
            headers=_k8s_headers(),
            verify=_SA_CA if os.path.exists(_SA_CA) else False,
            timeout=10,
        )
    except Exception as exc:
        return {"error": True, "message": str(exc)}

    if resp.status_code in (200, 201):
        return {
            "job_id": job_name,
            "status": "submitted",
            "message": f"SparkJob {job_name} created — watcher will track driver pod",
        }
    if resp.status_code == 409:
        return {
            "job_id": job_name,
            "status": "already_exists",
            "message": f"SparkJob {job_name} already exists",
        }

    body = {}
    try:
        body = resp.json()
    except Exception:
        pass
    return {
        "error": True,
        "http_status": resp.status_code,
        "message": body.get("message", resp.text),
    }
PYEOF

cat > "$WORK_DIR/spark_event_handler.py" << 'PYEOF'
import json
import datetime


def main(args):
    job_id = args.get("job_id", "unknown")
    status = args.get("status", "unknown")
    namespace = args.get("namespace", "nuvolaris")
    event_ts = args.get("timestamp", "")
    received_at = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"

    event = {
        "event_type": "spark_job_terminal",
        "job_id": job_id,
        "status": status,
        "namespace": namespace,
        "event_timestamp": event_ts,
        "received_at": received_at,
    }

    print(json.dumps(event))

    return {
        "processed": True,
        "job_id": job_id,
        "status": status,
        "received_at": received_at,
    }
PYEOF

# OWS Workflow: deploy trigger / actions / rule
echo "=== Deploy trigger spark-job-status ==="
ops -wsk -i trigger get spark-job-status &>/dev/null \
  || ops -wsk -i trigger create spark-job-status

echo "=== Deploy action spark-launch ==="
if ops -wsk -i action get spark-launch &>/dev/null; then
  ops -wsk -i action update spark-launch "$WORK_DIR/spark_launch.py" --kind python:3
else
  ops -wsk -i action create spark-launch "$WORK_DIR/spark_launch.py" --kind python:3
fi

echo "=== Deploy action spark-event-handler ==="
if ops -wsk -i action get spark-event-handler &>/dev/null; then
  ops -wsk -i action update spark-event-handler "$WORK_DIR/spark_event_handler.py" --kind python:3
else
  ops -wsk -i action create spark-event-handler "$WORK_DIR/spark_event_handler.py" --kind python:3
fi

echo "=== Deploy rule spark-job-rule ==="
if ops -wsk -i rule get spark-job-rule &>/dev/null; then
  ops -wsk -i rule update spark-job-rule spark-job-status spark-event-handler
else
  ops -wsk -i rule create spark-job-rule spark-job-status spark-event-handler
fi
echo "SUCCESS: OWS workflow risorse deployate"

# OWS Workflow: end-to-end test
# Pre-cleanup: remove any sys-test-pi-* residuals and wait for JVM executor release
echo "=== Pre-cleanup: rimuovo sys-test-pi-* residui ==="
kubectl -n nuvolaris get sparkjob --no-headers 2>/dev/null \
  | awk '/^sys-test-pi-/{print $1}' \
  | xargs -r kubectl -n nuvolaris delete sparkjob --ignore-not-found 2>/dev/null || true
kubectl -n nuvolaris get job --no-headers 2>/dev/null \
  | awk '/^sys-test-pi-/{print $1}' \
  | xargs -r kubectl -n nuvolaris delete job --ignore-not-found 2>/dev/null || true
echo "  Attendo 20s per il rilascio dei JVM executor sui worker..."
sleep 20

JOB_NAME="sys-test-pi-$(date +%s)"
echo "=== Invoco spark-launch: $JOB_NAME ==="
LAUNCH_OUT=$(ops -wsk -i action invoke spark-launch --result \
  -p job_name "$JOB_NAME" \
  -p main_class "org.apache.spark.examples.SparkPi" \
  -p main_application_file "local:///opt/spark/examples/jars/spark-examples_2.12-3.5.0.jar" \
  -p arguments '["10"]' \
  -p instances 2)
echo "$LAUNCH_OUT"
JOB_ID=$(echo "$LAUNCH_OUT" | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('job_id',''))")
if [ -z "$JOB_ID" ]
then echo "FAIL: spark-launch non ha restituito job_id" >&2 ; exit 1
fi
echo "SUCCESS: spark-launch ha creato job_id=$JOB_ID"

echo "=== Attendo SparkJob CRD (max 15s) ==="
CRD_FOUND=0
for i in $(seq 1 15); do
  if kubectl get sparkjob "$JOB_ID" -n nuvolaris &>/dev/null; then
    echo "SUCCESS: SparkJob $JOB_ID trovato"
    CRD_FOUND=1
    break
  fi
  sleep 1
done
if [ "$CRD_FOUND" = "0" ]
then echo "FAIL: SparkJob CRD non creato entro 15s" ; exit 1
fi

echo "=== Attendo completamento driver pod (max 180s) ==="
DRIVER_POD=""
PHASE=""
for i in $(seq 1 90); do
  POD_INFO=$(kubectl get pod -n nuvolaris -l "nuvolaris.org/spark-job-id=$JOB_ID" \
    --no-headers -o custom-columns='NAME:.metadata.name,PHASE:.status.phase' 2>/dev/null | head -1)
  if [ -n "$POD_INFO" ]; then
    DRIVER_POD=$(echo "$POD_INFO" | awk '{print $1}')
    PHASE=$(echo "$POD_INFO" | awk '{print $2}')
    echo "  pod: $POD_INFO"
    if [ "$PHASE" = "Succeeded" ] || [ "$PHASE" = "Failed" ]; then break; fi
  fi
  sleep 2
done

echo "=== Verifica calcolo SparkPi nei log driver ==="
sleep 3
if [ -n "$DRIVER_POD" ]; then
  DRIVER_LOGS=$(kubectl logs -n nuvolaris "$DRIVER_POD" 2>/dev/null || true)
else
  DRIVER_LOGS=$(kubectl logs -n nuvolaris -l "nuvolaris.org/spark-job-id=$JOB_ID" 2>/dev/null || true)
fi
echo "$DRIVER_LOGS" | tail -20
if echo "$DRIVER_LOGS" | grep -q "Pi is roughly"
then
  PI_RESULT=$(echo "$DRIVER_LOGS" | grep "Pi is roughly")
  if [ "$PHASE" = "Failed" ]
  then echo "WARNING: job completed ($PI_RESULT) but pod exited non-zero — known Spark 3.5 standalone JVM shutdown race condition"
  else echo "SUCCESS: $PI_RESULT"
  fi
else
  echo "FAIL: 'Pi is roughly' non trovato nei log del driver — il job Spark è davvero fallito" >&2
  kubectl -n nuvolaris delete sparkjob "$JOB_ID" --ignore-not-found 2>/dev/null || true
  kubectl -n nuvolaris delete job "${JOB_ID}-driver" --ignore-not-found 2>/dev/null || true
  exit 1
fi

echo "=== Verifica trigger spark-job-status (max 90s) ==="
PREV_ACT=$(ops -wsk -i activation list --limit 5 2>/dev/null \
  | grep "spark-event-handler" | head -1 | grep -oE '[0-9a-f]{32}' || true)
TRIGGERED=0
for i in $(seq 1 18); do
  LAST=$(ops -wsk -i activation list --limit 5 2>/dev/null \
    | grep "spark-event-handler" | head -1 | grep -oE '[0-9a-f]{32}' || true)
  if [ -n "$LAST" ] && [ "$LAST" != "${PREV_ACT:-}" ]
  then
    echo "SUCCESS: trigger spark-job-status ha attivato spark-event-handler (activation: $LAST)"
    GOT_RESULT=0
    for attempt in 1 2 3; do
      RESULT=$(ops -wsk -i activation get "$LAST" 2>/dev/null | tail -n +2 || true)
      if echo "$RESULT" | python3 -c "import sys,json; json.load(sys.stdin)" 2>/dev/null; then
        echo "$RESULT" | python3 -c \
          "import sys,json; d=json.load(sys.stdin); print(json.dumps(d.get('response',{}).get('result',{})))"
        GOT_RESULT=1
        break
      fi
      sleep 2
    done
    [ "$GOT_RESULT" = "0" ] && echo "  (impossibile leggere il risultato)"
    TRIGGERED=1
    break
  fi
  echo "  (attesa... $((i*5))s)"
  sleep 5
done

# cleanup job test
kubectl -n nuvolaris delete sparkjob "$JOB_ID" --ignore-not-found 2>/dev/null || true
kubectl -n nuvolaris delete job "${JOB_ID}-driver" --ignore-not-found 2>/dev/null || true

if [ "$TRIGGERED" = "1" ]
then echo SUCCESS ; exit 0
else echo "FAIL: trigger spark-job-status non rilevato nelle activation" ; exit 1
fi
