#!/usr/bin/env bash
# Query 4 - κλιμάκωση της ταχύτερης εκδοχής
# 2 executors x 3 GB, με 1, 2 ή 4 cores ο καθένας (σταθερή μνήμη), driver 2 GB
# Χρήση: ./run_q4_scaling.sh <cores> [version] [run]
#   cores   : 1 | 2 | 4   cores ανά executor (σύνολο 2, 4 ή 8)
#   version : with | without   η ταχύτερη εκδοχή              (default: with)
#   run     : 1, 2, 3 — κάθε φορά νέα εφαρμογή                 (default: 1)
# Παράδειγμα: for C in 1 2 4; do for R in 1 2 3; do ./run_q4_scaling.sh $C with $R; done; done

CORES="${1:?Δώσε cores ανά executor: 1, 2 ή 4}"
VERSION="${2:-with}"
RUN="${3:-1}"

case "$CORES" in 1|2|4) ;; *) echo "cores: 1, 2 ή 4"; exit 1 ;; esac
case "$VERSION" in with|without) ;; *) echo "version: with | without"; exit 1 ;; esac

TOTAL=$((2 * CORES))
SCRIPT=~/ergasia_spark/src/task4/query4${VERSION}.py
OUT=~/ergasia_spark/logs/out4_scaling_${VERSION}_2x${CORES}c_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

$SPARK_HOME/bin/spark-submit \
  --master spark://192.168.2.16:7077 \
  --driver-memory 2g \
  --executor-cores $CORES \
  --executor-memory 3g \
  --total-executor-cores $TOTAL \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///Users/nonedelizisi/ergasia_spark/spark-events \
  --conf spark.eventLog.logBlockUpdates.enabled=true \
  --conf spark.driver.port=5050 \
  --conf spark.blockManager.port=5051 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
  "$SCRIPT" 2>&1 | tee "$OUT"
