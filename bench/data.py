"""Generate deterministic, self-contained synthetic multimedia Parquet."""
import io, math, wave, tempfile
from pathlib import Path
import numpy as np, pyarrow as pa, pyarrow.parquet as pq
from PIL import Image
import imageio.v2 as imageio

def generate(path, per_kind=30):
    rng = np.random.default_rng(17)
    rows=[]
    for i in range(per_kind):
        rgb=rng.integers(0,256,(128,128,3),dtype=np.uint8)
        buf=io.BytesIO(); Image.fromarray(rgb).save(buf, format='JPEG', quality=90)
        rows.append(('image',i,buf.getvalue()))
        buf=io.BytesIO()
        with wave.open(buf,'wb') as w:
            w.setparams((1,2,16000,0,'NONE','not compressed'))
            samples=(np.sin(np.arange(16000)*2*math.pi*(220+i)/16000)*16000).astype('<i2')
            w.writeframes(samples.tobytes())
        rows.append(('audio',i,buf.getvalue()))
        with tempfile.TemporaryDirectory() as tmp:
            target=str(Path(tmp)/'sample.mp4')
            writer=imageio.get_writer(target,fps=8,codec='libx264',macro_block_size=1,ffmpeg_log_level='error')
            for j in range(4): writer.append_data(np.roll(rgb,j*2,axis=1))
            writer.close(); payload=Path(target).read_bytes()
        rows.append(('video',i,payload))
    records=[{'id':n,'kind':kind,'key':(n*37)%101,'bucket':n%10,'payload':payload} for n,(kind,i,payload) in enumerate(rows)]
    Path(path).parent.mkdir(parents=True,exist_ok=True)
    pq.write_table(pa.Table.from_pylist(records),path,compression='NONE')
    print(f'{len(records)} records, {sum(len(r["payload"]) for r in records)} payload bytes -> {path}')
if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(); p.add_argument('--out',default='data/synthetic.parquet'); p.add_argument('--per-kind',type=int,default=30); a=p.parse_args(); generate(a.out,a.per_kind)
