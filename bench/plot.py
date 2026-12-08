import csv, statistics
from collections import defaultdict
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
r=list(csv.DictReader(open('results/raw.csv')))
engines=['aura-eager','aura-adapter','daft','ray','duckdb']; sels=[.1,.3,.5,.7,1.]
styles={'aura-eager':('#666666','o'),'aura-adapter':('#0072B2','s'),'daft':('#D55E00','^'),'ray':('#CC79A7','D'),'duckdb':('#009E73','v')}
fig,ax=plt.subplots(figsize=(6.4,3.1))
for e in engines:
 means=[]; lo=[]; hi=[]
 for s in sels:
  vals=[float(x['elapsed_s']) for x in r if x['engine']==e and float(x['selectivity'])==s]; med=statistics.median(vals); means.append(med); lo.append(med-min(vals));hi.append(max(vals)-med)
 color,marker=styles[e]; ax.errorbar([100*x for x in sels],means,yerr=[lo,hi],label=e,color=color,marker=marker,linewidth=1.4,capsize=2)
ax.set_yscale('log');ax.set_xlabel('Selection rate (%)');ax.set_ylabel('Wall time (s, log scale)');ax.grid(alpha=.25,which='both');ax.legend(ncol=3,fontsize=7); fig.tight_layout();fig.savefig('paper/latency.pdf');fig.savefig('paper/latency.png',dpi=180)
fig,ax=plt.subplots(figsize=(6.4,2.6)); vals=[1230095,1740]; ax.barh(['Eager logical payload','Handle logical metadata'],vals,color=['#888888','#0072B2']);ax.set_xscale('log');ax.set_xlabel('Estimated logical bytes (log scale; not measured I/O)');ax.grid(axis='x',alpha=.25);fig.tight_layout();fig.savefig('paper/proxy.pdf');fig.savefig('paper/proxy.png',dpi=180)
# Actual on-filesystem Arrow IPC sizes; excludes retained payload store.
spill=list(csv.DictReader(open('results/local_spill.csv')))
fig,ax=plt.subplots(figsize=(6.4,2.6))
labels=['Eager intermediate','Handle intermediate']; vals=[int(next(r['intermediate_bytes'] for r in spill if r['mode']==mode)) for mode in ('eager','handle')]
ax.barh(labels,vals,color=['#888888','#0072B2']); ax.set_xscale('log'); ax.set_xlabel('Arrow IPC file size (bytes, log scale)'); ax.grid(axis='x',alpha=.25)
for i,v in enumerate(vals): ax.text(v*1.1,i,f'{v:,}',va='center',fontsize=8)
ax.set_xlim(1000,5000000);fig.tight_layout();fig.savefig('paper/local_spill.pdf');fig.savefig('paper/local_spill.png',dpi=180)
