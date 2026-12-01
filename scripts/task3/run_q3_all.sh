#!/usr/bin/env bash
# Query 3 - όλα τα πειράματα της εκφώνησης, 3 επαναλήψεις ανά διαμόρφωση
# 4 executors x (1 core, 2 GB), driver 2 GB
#
# Χρήση: ./run_q3_all.sh [api] [best_hint]
#   api       : df | sql            (default: sql)
#   best_hint : η καλύτερη στρατηγική για το βήμα AQE on/off (default: none)
#               τρέξε πρώτα τα βήματα 1-3, δες τους χρόνους, και μετά δώσε την καλύτερη
#
# Βήματα:
#   1. explain για όλα τα hints (ποιες στρατηγικές join επιλέγει ο optimizer)
#   2. none / broadcast / merge / shuffle_hash με AQE on, 3 φορές το καθένα
#   3. shuffle_replicate_nl μόνο explain + δείγμα 0,1%
#   4. η καλύτερη στρατηγική με AQE on και off, 3 φορές το καθένα

API="${1:-sql}"
BEST="${2:-none}"
DIR="$(cd "$(dirname "$0")" && pwd)"
RUNNER="$DIR/run_q3_${API}.sh"

[ -x "$RUNNER" ] || { echo "Δεν βρέθηκε το $RUNNER (api: df ή sql)"; exit 1; }

# 1. explain για όλα
for H in none broadcast merge shuffle_hash shuffle_replicate_nl; do
  "$RUNNER" "$H" explain on 1
done

# 2. εκτελέσεις με AQE on
for H in none broadcast merge shuffle_hash; do
  for R in 1 2 3; do
    "$RUNNER" "$H" run on "$R"
  done
done

# 3. shuffle_replicate_nl σε δείγμα 0,1% (προαιρετικό στην εκφώνηση)
"$RUNNER" shuffle_replicate_nl sample on 1

# 4. καλύτερη στρατηγική με AQE off (τα on υπάρχουν ήδη από το βήμα 2)
for R in 1 2 3; do
  "$RUNNER" "$BEST" run off "$R"
done

# Σύνοψη χρόνων
grep -h "^RESULT" ~/ergasia_spark/logs/out3_${API}_*.txt | sort
