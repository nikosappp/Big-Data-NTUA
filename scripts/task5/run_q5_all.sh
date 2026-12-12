#!/usr/bin/env bash
# Query 5 - όλες οι εκτελέσεις, συνολικοί πόροι 4 cores / 4 GB σε τρεις διαμορφώσεις
# (σύμφωνα με την απάντηση του διδάσκοντα: 1x4c/4GB, 2x2c/2GB, 4x1c/1GB)
#   1x4 -> 1 executor  x (4 cores, 4 GB)
#   2x2 -> 2 executors x (2 cores, 2 GB)
#   4x1 -> 4 executors x (1 core,  1 GB)
#
# Χρήση: ./run_q5_all.sh
#
# Βήματα:
#   1. explain (4x1): στρατηγικές join + PartitionFilters 2017-2019
#   2. stats   (4x1): εξαιρεθέντες ΤΚ, εισόδημα 250001, top/bottom 10
#   3. run: 1x4, 2x2 και 4x1, 3 επαναλήψεις η καθεμία (κάθε φορά νέα εφαρμογή)
#   Σύνολο: 11 εφαρμογές

# Ctrl+C σταματά ΟΛΟ το script, όχι μόνο την τρέχουσα εκτέλεση
trap "echo; echo Διακοπή.; exit 130" INT

DIR="$(cd "$(dirname "$0")" && pwd)"
RUNNER="$DIR/run_q5.sh"

[ -f "$RUNNER" ] || { echo "Δεν βρέθηκε το $RUNNER"; exit 1; }

# 1. explain
bash "$RUNNER" 4x1 explain 1

# 2. stats
bash "$RUNNER" 4x1 stats 1

# 3. μετρήσεις
for C in 1x4 2x2 4x1; do
  for R in 1 2 3; do
    bash "$RUNNER" "$C" run "$R"
  done
done

# Σύνοψη χρόνων
echo
echo "========== ΣΥΝΟΨΗ QUERY 5 =========="
for C in 1x4 2x2 4x1; do
  for R in 1 2 3; do
    F=~/ergasia_spark/logs/out5_${C}_run_run${R}.txt
    [ -f "$F" ] && echo "$C run$R: $(grep -h '^RESULT' "$F")"
  done
done
