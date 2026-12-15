#!/usr/bin/env bash
# Query 4 (α) - χωρίς NEAREST BY: κλιμάκωση με τους πυρήνες
# 2 executors x 3 GB, με 1, 2 και 4 cores ο καθένας, 3 επαναλήψεις η καθεμία
# (κάθε φορά νέα εφαρμογή). Σύνολο: 9 εφαρμογές.
#   2x1c -> 2 executors x (1 core,  3 GB), total 2 cores
#   2x2c -> 2 executors x (2 cores, 3 GB), total 4 cores
#   2x4c -> 2 executors x (4 cores, 3 GB), total 8 cores
#
# Χρήση: ./run_q4_without_all.sh
#
# Έξοδοι: ~/ergasia_spark/logs/out4_without_2x<C>c_run<R>.txt
# Manifest: ~/ergasia_spark/logs/q4_without_manifest.txt (εκτέλεση -> app ID -> χρόνος)

# Ctrl+C σταματά ΟΛΟ το script, όχι μόνο την τρέχουσα εκτέλεση
trap "echo; echo Διακοπή.; exit 130" INT

DIR="$(cd "$(dirname "$0")" && pwd)"
RUNNER="$DIR/run_q4_without.sh"
LOGS=~/ergasia_spark/logs
MANIFEST="$LOGS/q4_without_manifest.txt"

[ -f "$RUNNER" ] || { echo "Δεν βρέθηκε το $RUNNER"; exit 1; }
mkdir -p "$LOGS"

printf "%-8s %-4s %-28s %s\n" "config" "run" "app_id" "time_s" > "$MANIFEST"

# Χρόνος collect() από το αρχείο εξόδου
time_of() {
  grep -h 'Execution time for result.collect()' "$1" 2>/dev/null \
    | grep -oE '[0-9]+\.[0-9]+' | tail -1
}

# Μετρήσεις
for C in 1 2 4; do
  for R in 1 2 3; do
    echo
    echo "=================================================================="
    echo ">>> Query 4 without NEAREST BY: 2 executors x ($C cores, 3 GB), run $R"
    echo "=================================================================="
    bash "$RUNNER" "$C" "$R"
    OUT="$LOGS/out4_without_2x${C}c_run${R}.txt"
    APP=$(grep -o 'app-[0-9]*-[0-9]*' "$OUT" | head -1)
    T=$(time_of "$OUT")
    printf "%-8s %-4s %-28s %s\n" "2x${C}c" "$R" "${APP:-?}" "${T:-ΑΠΟΤΥΧΙΑ}" >> "$MANIFEST"
  done
done

# Σύνοψη: διάμεσος και εύρος ανά διαμόρφωση
echo
echo "========== ΣΥΝΟΨΗ QUERY 4 (χωρίς NEAREST BY) =========="
cat "$MANIFEST"
echo
printf "%-8s %-6s %-10s %-10s %-10s\n" "config" "runs" "median_s" "min_s" "max_s"
for C in 1 2 4; do
  for R in 1 2 3; do
    time_of "$LOGS/out4_without_2x${C}c_run${R}.txt"
  done | sort -n | awk -v c="2x${C}c" '
    {a[NR]=$1}
    END {
      if (NR==0) { printf "%-8s %-6s %s\n", c, "0/3", "καμία επιτυχής εκτέλεση"; exit }
      printf "%-8s %-6s %-10s %-10s %-10s\n", c, NR"/3", a[int((NR+1)/2)], a[1], a[NR]
    }'
done | tee -a "$MANIFEST"
