"""Check coverage and semantic agreement of committed benchmark CSV files."""
import csv
from collections import Counter

with open('results/raw.csv', newline='') as f:
    rows = list(csv.DictReader(f))
with open('results/local_spill.csv', newline='') as f:
    spill = list(csv.DictReader(f))
engines = {'aura-eager', 'aura-adapter', 'daft', 'ray', 'duckdb'}
rates = {'0.1', '0.3', '0.5', '0.7', '1.0'}
counts = Counter((r['engine'], r['selectivity']) for r in rows)
assert set(counts) == {(e, s) for e in engines for s in rates}
assert all(v == 3 for v in counts.values())
counts = Counter((r['mode'], r['selectivity']) for r in spill)
assert set(counts) == {(e, s) for e in ('eager', 'handle') for s in rates}
assert all(v == 3 for v in counts.values())
for rate in rates:
    group = [r for r in rows + spill if r['selectivity'] == rate]
    signatures = {(r['selected'], r['decoded_bytes'], r['digest']) for r in group}
    assert len(signatures) == 1, (rate, signatures)
    assert all(float(r['elapsed_s']) > 0 for r in group)
    for mode in ('eager', 'handle'):
        sizes = {int(r['intermediate_bytes']) for r in spill if r['selectivity'] == rate and r['mode'] == mode}
        assert len(sizes) == 1 and next(iter(sizes)) > 0
print('PASS: 75 engine trials + 30 local-serialization trials, coverage and signatures')
