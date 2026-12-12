#!/usr/bin/env bash
# Query 3 - όλα τα πειράματα της εκφώνησης με μία εντολή (SQL API + 1 εκτέλεση DataFrame)
# 4 executors x (1 core, 2 GB), driver 2 GB — κάθε εκτέλεση είναι νέα εφαρμογή
#
# Χρήση: ./run_q3_all.sh
#
# Βήματα:
#   1. SHUFFLE_REPLICATE_NL: μόνο explain (σε όλα τα δεδομένα θα ήταν καρτεσιανό γινόμενο)
#   2. none / broadcast / merge / shuffle_hash με AQE on, 3 φορές το καθένα
#      (σε mode run τυπώνεται πρώτα το explain και μετά εκτελείται το query)
#   3. SHUFFLE_REPLICATE_NL σε δείγμα 0,1% (προαιρετικό στην εκφώνηση)
#   4. Αυτόματη επιλογή της καλύτερης στρατηγικής: μικρότερος διάμεσος χρόνος του βήματος 2
#   5. Η καλύτερη στρατηγική με AQE off, 3 φορές (οι 3 με AQE on υπάρχουν από το βήμα 2)
#   6. DataFrame υλοποίηση, χωρίς hint, AQE on, 1 φορά
#
# Οι έξοδοι γράφονται στο ~/ergasia_spark/logs/out3_<api>_<hint>_<mode>_aqe<on|off>_run<N>.txt
# Στο τέλος γράφεται το ~/ergasia_spark/logs/q3_manifest.txt: ποια εκτέλεση αντιστοιχεί σε ποιο app ID,
# ώστε να ξέρετε ποιο event log είναι ποιο.

# Ctrl+C σταματά ΟΛΟ το script, όχι μόνο την τρέχουσα εκτέλεση
trap "echo; echo Διακοπή.; exit 130" INT

DIR="$(cd "$(dirname "$0")" && pwd)"
LOGS=~/ergasia_spark/logs
MANIFEST="$LOGS/q3_manifest.txt"
mkdir -p "$LOGS"

printf "%-6s %-22s %-8s %-5s %-4s %-28s %s\n" "api" "hint" "mode" "aqe" "run" "app_id" "time_s" > "$MANIFEST"

# Μία εκτέλεση: run <api> <hint> <mode> <aqe> <run>
run() {
  local api=$1 hint=$2 mode=$3 aqe=$4 r=$5
  local out="$LOGS/out3_${api}_${hint}_${mode}_aqe${aqe}_run${r}.txt"
  echo
  echo "=================================================================="
  echo ">>> api=$api hint=$hint mode=$mode aqe=$aqe run=$r"
  echo "=================================================================="
  "$DIR/run_q3_${api}.sh" "$hint" "$mode" "$aqe" "$r"
  local app t
  app=$(grep -o 'app-[0-9]*-[0-9]*' "$out" | head -1)
  t=$(grep '^RESULT' "$out" | grep -o 'time=[0-9.]*' | cut -d= -f2)
  [ "$mode" = "explain" ] && t="explain"
  [ -z "$t" ] && t="ΑΠΟΤΥΧΙΑ"
  printf "%-6s %-22s %-8s %-5s %-4s %-28s %s\n" "$api" "$hint" "$mode" "$aqe" "$r" "${app:-?}" "$t" >> "$MANIFEST"
}

# Διάμεσος χρόνος μιας στρατηγικής από τις 3 εκτελέσεις του βήματος 2 (κενό αν απέτυχαν όλες)
median_of() {
  local hint=$1
  for r in 1 2 3; do
    grep '^RESULT' "$LOGS/out3_sql_${hint}_run_aqeon_run${r}.txt" 2>/dev/null \
      | grep -o 'time=[0-9.]*' | cut -d= -f2
  done | sort -n | awk '{a[NR]=$1} END {if (NR>0) print a[int((NR+1)/2)]}'
}

# 1. SHUFFLE_REPLICATE_NL: μόνο explain
run sql shuffle_replicate_nl explain on 1

# 2. Οι στρατηγικές με AQE on, 3 φορές η καθεμία
for H in none broadcast merge shuffle_hash; do
  for R in 1 2 3; do
    run sql "$H" run on "$R"
  done
done

# 3. SHUFFLE_REPLICATE_NL σε δείγμα 0,1%
run sql shuffle_replicate_nl sample on 1

# 4. Επιλογή της καλύτερης στρατηγικής (μικρότερος διάμεσος)
echo
echo "=================================================================="
echo ">>> Διάμεσοι χρόνοι με AQE on"
BEST=""; BEST_T=""
for H in none broadcast merge shuffle_hash; do
  N=$(for r in 1 2 3; do grep -l '^RESULT' "$LOGS/out3_sql_${H}_run_aqeon_run${r}.txt" 2>/dev/null; done | wc -l | tr -d ' ')
  M=$(median_of "$H")
  echo "    $H: διάμεσος=${M:-—} s (επιτυχείς εκτελέσεις: $N/3)"
  [ "$N" -lt 3 ] && echo "    ΠΡΟΣΟΧΗ: η $H δεν ολοκληρώθηκε και τις 3 φορές"
  if [ -n "$M" ] && { [ -z "$BEST_T" ] || awk "BEGIN{exit !($M < $BEST_T)}"; }; then
    BEST=$H; BEST_T=$M
  fi
done
if [ -z "$BEST" ]; then
  echo "Καμία στρατηγική δεν ολοκληρώθηκε. Διακοπή."; exit 1
fi
echo ">>> Καλύτερη στρατηγική: $BEST (διάμεσος $BEST_T s)"
echo "best_strategy=$BEST median_aqe_on=$BEST_T" >> "$MANIFEST"

# 5. Η καλύτερη στρατηγική με AQE off
for R in 1 2 3; do
  run sql "$BEST" run off "$R"
done

# 6. DataFrame υλοποίηση
run df none run on 1

# Σύνοψη
echo
echo "=================================================================="
echo ">>> Σύνοψη ($MANIFEST)"
cat "$MANIFEST"
