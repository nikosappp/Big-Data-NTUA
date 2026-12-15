#!/usr/bin/env bash
# Query 6 - όλες οι εκτελέσεις του Ζητούμενου 6 με μία εντολή
# 4 executors x (1 core, 2 GB), driver 2 GB — κάθε εκτέλεση είναι νέα εφαρμογή
#
# Χρήση: ./run_q6_all.sh
#
# Υλοποιήσεις (3 επαναλήψεις η καθεμία):
#   a          (α) NEAREST BY, 5 λέξεις x 10 γείτονες
#   a_orderby  (α) ORDER BY ... LIMIT για τη λέξη "coffee"  -> σύγκριση φυσικών πλάνων με το a
#   b          (β) NEAREST BY, 5 λέξεις x 5 κατηγορίες + κατηγορίες χωρίς διάνυσμα
#   b_orderby  (β) ORDER BY ... LIMIT για τη λέξη "coffee"
# Οι εκτελέσεις γίνονται εναλλάξ (a, a_orderby, b, b_orderby, a, ...) ώστε η cache
# του λειτουργικού να μην ευνοεί μία υλοποίηση.
# Σύνολο: 12 εφαρμογές.
#
# Έξοδοι:   ~/ergasia_spark/logs/out6_<variant>_run<R>.txt (περιέχουν και το explain)
# Manifest: ~/ergasia_spark/logs/q6_manifest.txt (εκτέλεση -> app ID -> χρόνος)

# Ctrl+C σταματά ΟΛΟ το script, όχι μόνο την τρέχουσα εκτέλεση
trap "echo; echo Διακοπή.; exit 130" INT

DIR="$(cd "$(dirname "$0")" && pwd)"
RUNNER="$DIR/run_q6.sh"
LOGS=~/ergasia_spark/logs
MANIFEST="$LOGS/q6_manifest.txt"
VARIANTS="a a_orderby b b_orderby"

[ -f "$RUNNER" ] || { echo "Δεν βρέθηκε το $RUNNER"; exit 1; }
mkdir -p "$LOGS"

echo ">>> Master: spark://${MASTER_IP:-10.57.201.168}:7077 (αλλαγή με MASTER_IP=x.x.x.x)"

printf "%-10s %-4s %-28s %s\n" "variant" "run" "app_id" "time_s" > "$MANIFEST"

out_of() { echo "$LOGS/out6_$1_run$2.txt"; }

# Χρόνος collect() από τη γραμμή "Execution time: 12.345 seconds"
time_of() {
  grep -hE '^Execution time: [0-9]+\.[0-9]+ seconds' "$1" 2>/dev/null \
    | grep -oE '[0-9]+\.[0-9]+' | tail -1
}

# Μία εκτέλεση: run <variant> <run>
run() {
  local v=$1 r=$2
  echo
  echo "=================================================================="
  echo ">>> Query 6 $v: 4 executors x (1 core, 2 GB), run $r"
  echo "=================================================================="
  bash "$RUNNER" "$v" "$r"
  local out app t
  out=$(out_of "$v" "$r")
  app=$(grep -o 'app-[0-9]*-[0-9]*' "$out" | head -1)
  t=$(time_of "$out")
  printf "%-10s %-4s %-28s %s\n" "$v" "$r" "${app:-?}" "${t:-ΑΠΟΤΥΧΙΑ}" >> "$MANIFEST"
}

# Στατιστικά από τις 3 εκτελέσεις: stats <variant> -> "n median min max"
stats() {
  local v=$1
  for r in 1 2 3; do time_of "$(out_of "$v" "$r")"; done \
    | sort -n | awk 'NF {a[++n]=$1} END {if (n>0) print n, a[int((n+1)/2)], a[1], a[n]}'
}

# Εκτελέσεις, εναλλάξ
for R in 1 2 3; do
  for V in $VARIANTS; do
    run "$V" "$R"
  done
done

# Σύνοψη
{
  echo
  echo "========== ΣΥΝΟΨΗ QUERY 6 (4 x 1c/2GB) =========="
  printf "%-10s %-6s %-10s %-10s %-10s\n" "variant" "runs" "median_s" "min_s" "max_s"
  for V in $VARIANTS; do
    read -r N M MIN MAX <<< "$(stats "$V")"
    printf "%-10s %-6s %-10s %-10s %-10s\n" "$V" "${N:-0}/3" "${M:-—}" "${MIN:-—}" "${MAX:-—}"
  done
  # Κατηγορίες χωρίς διάνυσμα (από την 1η εκτέλεση του b)
  NOVEC=$(grep -h 'Number of categories without a vector' "$(out_of b 1)" 2>/dev/null | grep -oE '[0-9]+$' | head -1)
  echo
  echo "Κατηγορίες Yelp χωρίς διάνυσμα: ${NOVEC:-—}"
} | tee -a "$MANIFEST"

echo
echo ">>> Πλήρες manifest: $MANIFEST"
cat "$MANIFEST"
