"""Run serialized local intermediates in isolated processes and verify outputs."""
import csv, json, subprocess, sys
from pathlib import Path
rows=[]
existing=list(csv.DictReader(open('results/raw.csv', newline='')))
for threshold in (1,3,5,7,10):
    for mode in ('eager','handle'):
        for trial in range(1,4):
            cmd=[sys.executable,'bench/local_spill.py','--mode',mode,'--threshold',str(threshold)]
            proc=subprocess.run(cmd,capture_output=True,text=True,timeout=120,check=True)
            row=json.loads(proc.stdout); row['trial']=trial
            expected=next(x for x in existing if float(x['selectivity'])==row['selectivity'])
            for field in ('selected','decoded_bytes','digest'):
                if str(row[field]) != expected[field]: raise ValueError(f'mismatch: {field}: {row} vs {expected}')
            rows.append(row)
            print(threshold, mode, trial, round(row['elapsed_s'],3), row['intermediate_bytes'], flush=True)
with Path('results/local_spill.csv').open('w',newline='') as f:
    w=csv.DictWriter(f,fieldnames=rows[0]); w.writeheader(); w.writerows(rows)
