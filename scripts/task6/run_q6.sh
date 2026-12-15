#!/usr/bin/env bash
# Query 6 - μία εκτέλεση, 4 executors x (1 core, 2 GB), driver 2 GB
# Χρήση: ./run_q6.sh <variant> [run]
#   variant : a          -> (α) 10 πλησιέστερες λέξεις, NEAREST BY        (src/task6/query6a.py)
#             a_orderby  -> (α) "coffee" με ORDER BY ... LIMIT             (src/task6/query6a_orderby.py)
#             b          -> (β) 5 πλησιέστερες κατηγορίες, NEAREST BY      (src/task6/query6b.py)
#             b_orderby  -> (β) "coffee" με ORDER BY ... LIMIT             (src/task6/query6b_orderby.py)
#   run     : 1, 2, 3 — κάθε φορά νέα εφαρμογή                              (default: 1)
# Έξοδος: ~/ergasia_spark/logs/out6_<variant>_run<run>.txt

VARIANT="${1:?Δώσε variant: a, a_orderby, b ή b_orderby}"
RUN="${2:-1}"

case "$VARIANT" in
  a)         SCRIPT=~/ergasia_spark/src/task6/query6a.py ;;
  a_orderby) SCRIPT=~/ergasia_spark/src/task6/query6a_orderby.py ;;
  b)         SCRIPT=~/ergasia_spark/src/task6/query6b.py ;;
  b_orderby) SCRIPT=~/ergasia_spark/src/task6/query6b_orderby.py ;;
  *) echo "variant: a | a_orderby | b | b_orderby"; exit 1 ;;
esac

# IP του master (Mac). Αλλάζει αν αλλάξει δίκτυο: MASTER_IP=x.x.x.x ./run_q6.sh ...
MASTER_IP="${MASTER_IP:-10.57.201.168}"

OUT=~/ergasia_spark/logs/out6_${VARIANT}_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

# minRegisteredResourcesRatio=1.0 + maxRegisteredResourcesWaitingTime=120s:
# το query ξεκινά μόνο όταν δοθούν ΟΛΟΙ οι executors, με αναμονή έως 120 s.
$SPARK_HOME/bin/spark-submit \
  --master spark://${MASTER_IP}:7077 \
  --driver-memory 2g \
  --executor-cores 1 \
  --executor-memory 2g \
  --total-executor-cores 4 \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///Users/nonedelizisi/ergasia_spark/spark-events \
  --conf spark.eventLog.logBlockUpdates.enabled=true \
  --conf spark.driver.port=5050 \
  --conf spark.blockManager.port=5051 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=120s \
  "$SCRIPT" 2>&1 | tee "$OUT"
