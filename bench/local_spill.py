"""Local serialized-reorder microbenchmark, NOT Aura or a distributed shuffle.

Both arms load all input first, then write and read an Arrow IPC intermediate.
The handle arm retains the payload store in process. Timing includes reading,
serialization, filtering, and decoding; dataset generation is excluded.
"""
import argparse, hashlib, json, os, tempfile, time
from pathlib import Path
import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
from run_one import decode

def run(path, mode, threshold):
    start = time.perf_counter()
    original = pq.read_table(path).to_pylist()
    payloads = [row.pop('payload') for row in original]
    for i, row in enumerate(original):
        if mode == 'handle':
            row['handle'] = i
        else:
            row['payload'] = payloads[i]
    rows = sorted(original, key=lambda r: (r['key'], r['id']))
    table = pa.Table.from_pylist(rows)
    with tempfile.TemporaryDirectory(prefix='local-spill-') as tmp:
        file = Path(tmp) / 'intermediate.arrow'
        with pa.OSFile(str(file), 'wb') as sink:
            with ipc.new_file(sink, table.schema) as writer:
                writer.write_table(table)
        size = file.stat().st_size
        with pa.memory_map(str(file), 'r') as source:
            restored = ipc.open_file(source).read_all().to_pylist()
    selected = []
    for row in restored:
        if row['bucket'] < threshold:
            payload = payloads[row['handle']] if mode == 'handle' else row['payload']
            selected.append((row['id'], row['kind'], payload))
    digest = hashlib.sha256(); decoded = 0
    for rid, kind, payload in sorted(selected):
        decoded += decode(kind, payload)
        digest.update(str(rid).encode() + b':' + hashlib.sha256(payload).digest())
    return {'mode':mode, 'selectivity':threshold/10, 'elapsed_s':time.perf_counter()-start,
            'intermediate_bytes':size, 'selected':len(selected), 'decoded_bytes':decoded,
            'digest':digest.hexdigest()}

if __name__ == '__main__':
    p = argparse.ArgumentParser()
    p.add_argument('--data', default='data/synthetic.parquet')
    p.add_argument('--mode', choices=['eager','handle'], required=True)
    p.add_argument('--threshold', type=int, choices=[1,3,5,7,10], required=True)
    a = p.parse_args()
    print(json.dumps(run(os.path.abspath(a.data), a.mode, a.threshold)))
