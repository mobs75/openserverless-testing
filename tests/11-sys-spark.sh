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
echo SUCCESS ; exit 0
