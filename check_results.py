"""Recalculate summary figures from either published table. Python 3, standard library."""
import csv
import sys

if len(sys.argv) != 2:
    sys.exit("Usage: python3 check_results.py behaviour.csv OR validation.csv")
with open(sys.argv[1], encoding="utf-8", newline="") as source:
    rows = list(csv.DictReader(source))
if rows and "Expected" in rows[0]:
    counts = [sum(int(v) for k, v in row.items() if k != "Expected") for row in rows]
    total = sum(counts)
    correct = sum(int(row[row["Expected"]]) for row in rows)
    failed = sum(int(row["Parse failed"]) for row in rows)
    print(f"Behaviour accuracy: {correct}/{total} = {correct/total:.1%}")
    print(f"Parse success: {(total-failed)/total:.1%}")
    for row, n in zip(rows, counts):
        label = row["Expected"]
        print(f"{label}: {row[label]}/{n} = {int(row[label])/n:.1%}")
elif rows and "Accuracy_pct" in rows[0]:
    scores = {r["Method"]: float(r["Accuracy_pct"]) for r in rows}
    for base in ("Single agent", "Self-refinement"):
        delta = scores["Verified critique"] - scores[base]
        print(f"Verified critique vs {base}: {delta:+g} percentage points")
else:
    sys.exit("Expected behaviour.csv or validation.csv")
