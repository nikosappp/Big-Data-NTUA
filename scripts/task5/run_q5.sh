#!/usr/bin/env bash
# Query 5 - SQL API, συνολικοί πόροι 4 cores / 4 GB σε τρεις διαμορφώσεις, driver 2 GB
# (διαμορφώσεις σύμφωνα με την απάντηση του διδάσκοντα: 1x4c/4GB, 2x2c/2GB, 4x1c/1GB)
# Χρήση: ./run_q5.sh <config> [mode] [run]
#   config : 1x4 -> 1 executor  x (4 cores, 4 GB)
#            2x2 -> 2 executors x (2 cores, 2 GB)
#            4x1 -> 4 executors x (1 core,  1 GB)
#   mode   : run | explain | stats                              (default: run)
#            stats: τα νούμερα για την αναφορά (εξαιρεθέντες ΤΚ, εισόδημα 250001, top/bottom 10)
#   run    : 1, 2, 3 — κάθε φορά νέα εφαρμογή                    (default: 1)
# Παράδειγμα: for C in 1x4 2x2 4x1; do for R in 1 2 3; do ./run_q5.sh $C run $R; done; done

CONFIG="${1:?Δώσε config: 1x4, 2x2 ή 4x1}"
MODE="${2:-run}"
RUN="${3:-1}"

case "$CONFIG" in
  1x4) EXEC_CORES=4; EXEC_MEM=4g ;;
  2x2) EXEC_CORES=2; EXEC_MEM=2g ;;
  4x1) EXEC_CORES=1; EXEC_MEM=1g ;;
  *) echo "config: 1x4 | 2x2 | 4x1"; exit 1 ;;
esac
case "$MODE" in run|explain|stats) ;; *) echo "mode: run | explain | stats"; exit 1 ;; esac

SCRIPT=~/ergasia_spark/src/task5/q5_sql.py
OUT=~/ergasia_spark/logs/out5_${CONFIG}_${MODE}_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

$SPARK_HOME/bin/spark-submit \
  --master spark://192.168.2.16:7077 \
  --driver-memory 2g \
  --executor-cores $EXEC_CORES \
  --executor-memory $EXEC_MEM \
  --total-executor-cores 4 \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///Users/nonedelizisi/ergasia_spark/spark-events \
  --conf spark.eventLog.logBlockUpdates.enabled=true \
  --conf spark.driver.port=5050 \
  --conf spark.blockManager.port=5051 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
  "$SCRIPT" "$MODE" 2>&1 | tee "$OUT"
