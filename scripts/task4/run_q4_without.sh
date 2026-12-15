#!/usr/bin/env bash
# Query 4 (α) - χωρίς NEAREST BY, 2 executors x 3 GB, driver 2 GB
# Η μνήμη μένει σταθερή, αλλάζει μόνο το πλήθος των cores ανά executor.
# Χρήση: ./run_q4_without.sh <cores> [run]
#   cores : 1 | 2 | 4  -> 2 executors x (cores, 3 GB), total-executor-cores = 2*cores
#   run   : 1, 2, 3 — κάθε φορά νέα εφαρμογή                    (default: 1)
# Παράδειγμα: for C in 1 2 4; do for R in 1 2 3; do ./run_q4_without.sh $C $R; done; done

CORES="${1:?Δώσε cores ανά executor: 1, 2 ή 4}"
RUN="${2:-1}"

case "$CORES" in
  1|2|4) ;;
  *) echo "cores: 1 | 2 | 4"; exit 1 ;;
esac

NUM_EXEC=2
TOTAL_CORES=$((NUM_EXEC * CORES))

SCRIPT=~/ergasia_spark/src/task4/query4without.py
OUT=~/ergasia_spark/logs/out4_without_2x${CORES}c_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

$SPARK_HOME/bin/spark-submit \
  --master spark://192.168.2.16:7077 \
  --name "Query4_Without_2x${CORES}c_run${RUN}" \
  --driver-memory 2g \
  --executor-cores $CORES \
  --executor-memory 3g \
  --total-executor-cores $TOTAL_CORES \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///Users/nonedelizisi/ergasia_spark/spark-events \
  --conf spark.eventLog.logBlockUpdates.enabled=true \
  --conf spark.driver.port=5050 \
  --conf spark.blockManager.port=5051 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
  "$SCRIPT" 2>&1 | tee "$OUT"
