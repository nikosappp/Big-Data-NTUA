#!/usr/bin/env bash
# Query 4 - μία εκτέλεση, 2 executors x 3 GB, driver 2 GB
# Η μνήμη μένει σταθερή, αλλάζει μόνο το πλήθος των cores ανά executor.
# Χρήση: ./run_q4.sh <version> <cores> [run]
#   version : without -> (α) χωρίς NEAREST BY  (src/task4/query4without.py)
#             with    -> (β) με NEAREST BY     (src/task4/query4with.py)
#   cores   : 1 | 2 | 4  -> 2 executors x (cores, 3 GB), total-executor-cores = 2*cores
#   run     : 1, 2, 3 — κάθε φορά νέα εφαρμογή                    (default: 1)
# Έξοδος: ~/ergasia_spark/logs/out4_<version>_2x<cores>c_run<run>.txt

VERSION="${1:?Δώσε version: with ή without}"
CORES="${2:?Δώσε cores ανά executor: 1, 2 ή 4}"
RUN="${3:-1}"

case "$VERSION" in
  without) SCRIPT=~/ergasia_spark/src/task4/query4without.py ;;
  with)    SCRIPT=~/ergasia_spark/src/task4/query4with.py ;;
  *) echo "version: with | without"; exit 1 ;;
esac
case "$CORES" in 1|2|4) ;; *) echo "cores: 1 | 2 | 4"; exit 1 ;; esac

# IP του master (Mac). Αλλάζει αν αλλάξει δίκτυο: MASTER_IP=x.x.x.x ./run_q4.sh ...
MASTER_IP="${MASTER_IP:-10.57.201.168}"

NUM_EXEC=2
TOTAL_CORES=$((NUM_EXEC * CORES))
OUT=~/ergasia_spark/logs/out4_${VERSION}_2x${CORES}c_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

# minRegisteredResourcesRatio=1.0 + maxRegisteredResourcesWaitingTime=120s:
# το query ξεκινά μόνο όταν δοθούν ΟΛΟΙ οι executors (και του 2ου laptop), με αναμονή έως 120 s,
# όπως στα σκριπτ των άλλων tasks.
$SPARK_HOME/bin/spark-submit \
  --master spark://${MASTER_IP}:7077 \
  --name "Query4_${VERSION}_2x${CORES}c_run${RUN}" \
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
