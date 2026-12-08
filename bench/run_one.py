"""One fresh process per engine/trial; identical sort, filter and decode semantics."""
import argparse, hashlib, io, json, os, resource, tempfile, time, wave
from pathlib import Path
os.environ.setdefault('RAY_DEDUP_LOGS','0')

def decode(kind, payload):
    if kind == 'image':
        from PIL import Image
        with Image.open(io.BytesIO(payload)) as im: return len(im.convert('RGB').tobytes())
    if kind == 'audio':
        with wave.open(io.BytesIO(payload),'rb') as w: return len(w.readframes(w.getnframes()))
    import imageio.v2 as imageio
    with tempfile.TemporaryDirectory() as d:
        p=Path(d)/'clip.mp4'; p.write_bytes(payload)
        reader=imageio.get_reader(str(p),'ffmpeg')
        try: return sum(frame.nbytes for frame in reader)
        finally: reader.close()

def run(engine,path,threshold):
    import pyarrow.parquet as pq
    start=time.perf_counter(); proxy=None
    if engine in ('aura-adapter','aura-eager'):
        # In-process offset handles model pointer semantics, NOT Aura's runtime/refcount.
        rows=pq.read_table(path).to_pylist(); store=[r.pop('payload') for r in rows]
        if engine=='aura-adapter':
            for n,r in enumerate(rows): r['handle']=n
            shuffled=sorted(rows,key=lambda r:(r['key'],r['id']))
            proxy=sum(8+8+8+len(r['kind'].encode()) for r in shuffled)
            selected=[(r['id'],r['kind'],store[r['handle']]) for r in shuffled if r['bucket']<threshold]
        else:
            for n,r in enumerate(rows): r['payload']=store[n]
            shuffled=sorted(rows,key=lambda r:(r['key'],r['id']))
            proxy=sum(8+8+8+len(r['kind'].encode())+len(r['payload']) for r in shuffled)
            selected=[(r['id'],r['kind'],r['payload']) for r in shuffled if r['bucket']<threshold]
    elif engine=='duckdb':
        import duckdb
        con=duckdb.connect(); con.execute('SET threads=2'); con.execute('SET preserve_insertion_order=true')
        # Subquery expresses the workload, but optimizers may push filter through sort.
        selected=con.execute('SELECT id, kind, payload FROM (SELECT * FROM read_parquet(?) ORDER BY key, id) WHERE bucket < ?', [path,threshold]).fetchall()
    elif engine=='daft':
        import daft
        df=daft.read_parquet(path).sort(['key','id']).where(daft.col('bucket') < threshold).select('id','kind','payload')
        d=df.to_pydict(); selected=list(zip(d['id'],d['kind'],d['payload']))
    elif engine=='ray':
        import ray
        ray.init(num_cpus=2,include_dashboard=False,log_to_driver=False,object_store_memory=100*1024*1024, _memory=400*1024*1024)
        ds=ray.data.read_parquet(path).sort(['key','id']).filter(lambda r: r['bucket'] < threshold)
        selected=[(r['id'],r['kind'],r['payload']) for r in ds.iter_rows()]
    else: raise ValueError(engine)
    digest=hashlib.sha256(); decoded=0
    for rid,kind,payload in sorted(selected):
        decoded+=decode(kind,payload); digest.update(str(rid).encode()+b':'+hashlib.sha256(payload).digest())
    elapsed=time.perf_counter()-start
    result={'engine':engine,'selectivity':threshold/10,'elapsed_s':elapsed,'peak_rss_mb':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,'selected':len(selected),'decoded_bytes':decoded,'digest':digest.hexdigest(),'logical_shuffle_bytes_proxy':proxy}
    print('RESULT '+json.dumps(result),flush=True)
    if engine=='ray': ray.shutdown()

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--engine',required=True); p.add_argument('--data',default='data/synthetic.parquet'); p.add_argument('--threshold',type=int,default=3); a=p.parse_args(); run(a.engine,os.path.abspath(a.data),a.threshold)
