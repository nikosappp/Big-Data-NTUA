#!/usr/bin/env bash
# Query 4 - όλα τα πειράματα της εκφώνησης με μία εντολή
# Πόροι: 2 executors x 3 GB, driver 2 GB, κάθε εκτέλεση είναι νέα εφαρμογή
#
# Χρήση: ./run_q4_all.sh
#
# Βήματα:
#   1. Σύγκριση (α) without vs (β) with NEAREST BY σε 2 executors x (2 cores, 3 GB),
#      3 φορές η καθεμία, εναλλάξ (without, with, without, with, ...) ώστε η cache
#      του λειτουργικού να μην ευνοεί μία εκδοχή.
#   2. Αυτόματη επιλογή της ταχύτερης: μικρότερος διάμεσος χρόνος του βήματος 1.
#   3. Η ταχύτερη σε 2 executors x 3 GB με 1 και 4 cores, 3 φορές η καθεμία.
#      Οι 3 εκτελέσεις με 2 cores υπάρχουν ήδη από το βήμα 1 και επαναχρησιμοποιούνται.
#   4. Σύνοψη: διάμεσος / min / max ανά διαμόρφωση.
#   Σύνολο: 12 εφαρμογές.
#
# Έξοδοι:   ~/ergasia_spark/logs/out4_<version>_2x<C>c_run<R>.txt
# Manifest: ~/ergasia_spark/logs/q4_manifest.txt (εκτέλεση -> app ID -> χρόνος)
# Το 2x4c χρειάζεται worker με >= 8 cores και >= 6 GB (SPARK_WORKER_CORES / SPARK_WORKER_MEMORY).

# Ctrl+C σταματά ΟΛΟ το script, όχι μόνο την τρέχουσα εκτέλεση
trap "echo; echo Διακοπή.; exit 130" INT

DIR="$(cd "$(dirname "$0")" && pwd)"
RUNNER="$DIR/run_q4.sh"
LOGS=~/ergasia_spark/logs
MANIFEST="$LOGS/q4_manifest.txt"

[ -f "$RUNNER" ] || { echo "Δεν βρέθηκε το $RUNNER"; exit 1; }
mkdir -p "$LOGS"

echo ">>> Master: spark://${MASTER_IP:-10.57.201.168}:7077 (αλλαγή με MASTER_IP=x.x.x.x)"

printf "%-8s %-8s %-4s %-28s %s\n" "version" "config" "run" "app_id" "time_s" > "$MANIFEST"

out_of() { echo "$LOGS/out4_$1_2x$2c_run$3.txt"; }

# Χρόνος collect() από το αρχείο εξόδου. Πιάνει και τις δύο μορφές:
#   "Execution time for result.collect(): 12.34 seconds"  (query4without.py)
#   "Execution time: 12.34 seconds"                        (query4with.py)
time_of() {
  grep -hE '^Execution time.*: [0-9]+\.[0-9]+ seconds' "$1" 2>/dev/null \
    | grep -oE '[0-9]+\.[0-9]+ seconds' | tail -1 | cut -d' ' -f1
}

# Μία εκτέλεση: run <version> <cores> <run>
run() {
  local v=$1 c=$2 r=$3
  echo
  echo "=================================================================="
  echo ">>> Query 4 $v NEAREST BY: 2 executors x ($c cores, 3 GB), run $r"
  echo "=================================================================="
  bash "$RUNNER" "$v" "$c" "$r"
  local out app t
  out=$(out_of "$v" "$c" "$r")
  app=$(grep -o 'app-[0-9]*-[0-9]*' "$out" | head -1)
  t=$(time_of "$out")
  printf "%-8s %-8s %-4s %-28s %s\n" "$v" "2x${c}c" "$r" "${app:-?}" "${t:-ΑΠΟΤΥΧΙΑ}" >> "$MANIFEST"
}

# Στατιστικά από τις 3 εκτελέσεις: stats <version> <cores> -> "n median min max" (κενό αν καμία επιτυχής)
stats() {
  local v=$1 c=$2
  for r in 1 2 3; do time_of "$(out_of "$v" "$c" "$r")"; done \
    | sort -n | awk 'NF {a[++n]=$1} END {if (n>0) print n, a[int((n+1)/2)], a[1], a[n]}'
}

# 1. Σύγκριση των δύο εκδοχών στο 2x2c, εναλλάξ
for R in 1 2 3; do
  run without 2 "$R"
  run with    2 "$R"
done

# 2. Επιλογή της ταχύτερης
echo
echo "=================================================================="
echo ">>> Σύγκριση στο 2x2c (διάμεσος χρόνος)"
BEST=""; BEST_T=""
for V in without with; do
  read -r N M MIN MAX <<< "$(stats "$V" 2)"
  echo "    $V: διάμεσος=${M:-—} s, εύρος=[${MIN:-—}, ${MAX:-—}] (επιτυχείς: ${N:-0}/3)"
  [ "${N:-0}" -lt 3 ] && echo "    ΠΡΟΣΟΧΗ: η εκδοχή $V δεν ολοκληρώθηκε και τις 3 φορές"
  if [ -n "$M" ] && { [ -z "$BEST_T" ] || awk "BEGIN{exit !($M < $BEST_T)}"; }; then
    BEST=$V; BEST_T=$M
  fi
done
if [ -z "$BEST" ]; then
  echo "Καμία εκδοχή δεν ολοκληρώθηκε. Διακοπή."; exit 1
fi
echo ">>> Ταχύτερη εκδοχή: $BEST (διάμεσος $BEST_T s)"
echo "fastest=$BEST median_2x2c=$BEST_T" >> "$MANIFEST"

# 3. Κλιμάκωση της ταχύτερης: 1 και 4 cores (τα 2 cores υπάρχουν από το βήμα 1)
for C in 1 4; do
  for R in 1 2 3; do
    run "$BEST" "$C" "$R"
  done
done

# 4. Σύνοψη
{
  echo
  echo "========== ΣΥΝΟΨΗ QUERY 4 =========="
  printf "%-8s %-8s %-6s %-10s %-10s %-10s\n" "version" "config" "runs" "median_s" "min_s" "max_s"
  for V in without with; do
    for C in 1 2 4; do
      # Η μη ταχύτερη εκδοχή έτρεξε μόνο στο 2x2c
      [ "$V" != "$BEST" ] && [ "$C" != 2 ] && continue
      read -r N M MIN MAX <<< "$(stats "$V" "$C")"
      printf "%-8s %-8s %-6s %-10s %-10s %-10s\n" "$V" "2x${C}c" "${N:-0}/3" "${M:-—}" "${MIN:-—}" "${MAX:-—}"
    done
  done
} | tee -a "$MANIFEST"

echo
echo ">>> Πλήρες manifest: $MANIFEST"
cat "$MANIFEST"
