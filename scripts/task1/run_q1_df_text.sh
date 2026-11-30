#!/usr/bin/env bash
# Query 1 - DataFrame, cache ολόκληρου του πίνακα κριτικών (με text)
# 4 executors x (1 core, 2 GB), driver 2 GB
# Χρήση: ./run_q1_df_text.sh 1      (μετά 2, μετά 3 — κάθε φορά νέα εφαρμογή)

RUN="${1:-1}"

SCRIPT=~/ergasia_spark/src/task1/query1_df_text.py
OUT=~/ergasia_spark/logs/out1_df_text_run${RUN}.txt

mkdir -p ~/ergasia_spark/logs

$SPARK_HOME/bin/spark-submit \
  --master spark://192.168.2.16:7077 \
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
