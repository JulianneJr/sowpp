"""Run isolated trials, retain failures, and validate outputs across engines."""
import csv, json, os, subprocess, sys
from pathlib import Path
engines=['aura-eager','aura-adapter','daft','ray','duckdb']
Path('results').mkdir(exist_ok=True)
rows=[]; failures=[]
for t in [1,3,5,7,10]:
    for engine in engines:
        for trial in range(1,4):
            cmd=[sys.executable,'bench/run_one.py','--engine',engine,'--threshold',str(t)]
            try:
                p=subprocess.run(cmd,text=True,capture_output=True,timeout=120,env={**os.environ,'RAY_DATA_DISABLE_PROGRESS_BARS':'1'})
                lines=[s[7:] for s in p.stdout.splitlines() if s.startswith('RESULT ')]
                if p.returncode or not lines: raise RuntimeError(f'exit={p.returncode}\n{p.stderr[-4000:]}')
                row=json.loads(lines[-1]); row['trial']=trial; rows.append(row)
                print(t,engine,trial,round(row['elapsed_s'],3),flush=True)
            except Exception as e:
                failures.append({'engine':engine,'threshold':t,'trial':trial,'error':str(e)})
                print('FAILED',t,engine,trial,str(e)[:200],flush=True)
            if rows:
                with open('results/raw.csv','w',newline='') as f:
                    writer=csv.DictWriter(f,fieldnames=rows[0].keys()); writer.writeheader(); writer.writerows(rows)
            Path('results/failures.json').write_text(json.dumps(failures,indent=2))
for t in [0.1,0.3,0.5,0.7,1.0]:
    subset=[r for r in rows if r['selectivity']==t]
    signatures={(r['selected'],r['decoded_bytes'],r['digest']) for r in subset}
    if len(signatures)>1: raise SystemExit(f'Output mismatch at {t}: {signatures}')
if failures: raise SystemExit(f'{len(failures)} failed runs; see results/failures.json')
