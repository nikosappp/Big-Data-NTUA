#!/usr/bin/env bash
# Query 3 - SQL API (hints ως /*+ HINT(u) */)
# 4 executors x (1 core, 2 GB), driver 2 GB
#
# Χρήση: ./run_q3_sql.sh [hint] [mode] [aqe] [run]
#   hint : none | broadcast | merge | shuffle_hash | shuffle_replicate_nl   (default: none)
#          εφαρμόζεται μόνο στο review JOIN user
#   mode : run | explain | sample                                           (default: run)
#   aqe  : on | off                                                         (default: on)
#   run  : αριθμός επανάληψης 1, 2, 3 — κάθε φορά νέα εφαρμογή              (default: 1)
#
# Παραδείγματα:
#   ./run_q3_sql.sh none run on 1
#   ./run_q3_sql.sh broadcast run on 2
#   ./run_q3_sql.sh shuffle_replicate_nl explain
#   ./run_q3_sql.sh shuffle_replicate_nl sample
#   ./run_q3_sql.sh shuffle_hash run off 3

HINT="${1:-none}"
MODE="${2:-run}"
AQE="${3:-on}"
RUN="${4:-1}"

case "$AQE" in
  on)  AQE_CONF=true ;;
  off) AQE_CONF=false ;;
  *)   echo "aqe πρέπει να είναι on ή off"; exit 1 ;;
esac

# Το SHUFFLE_REPLICATE_NL σε όλα τα δεδομένα είναι καρτεσιανό γινόμενο: μόνο explain ή sample
if [ "$HINT" = "shuffle_replicate_nl" ] && [ "$MODE" = "run" ]; then
  echo "Το shuffle_replicate_nl τρέχει μόνο με mode explain ή sample"; exit 1
fi

SCRIPT=~/ergasia_spark/src/task3/q3_sql.py
OUT=~/ergasia_spark/logs/out3_sql_${HINT}_${MODE}_aqe${AQE}_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

$SPARK_HOME/bin/spark-submit \
  --master spark://192.168.2.16:7077 \
  --driver-memory 2g \
  --executor-cores 1 \
  --executor-memory 2g \
  --total-executor-cores 4 \
  --conf spark.sql.adaptive.enabled=$AQE_CONF \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///Users/nonedelizisi/ergasia_spark/spark-events \
  --conf spark.eventLog.logBlockUpdates.enabled=true \
  --conf spark.driver.port=5050 \
  --conf spark.blockManager.port=5051 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
  "$SCRIPT" "$HINT" "$MODE" 2>&1 | tee "$OUT"
