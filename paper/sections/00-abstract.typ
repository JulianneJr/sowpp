Multimodal data lakes store images, audio and video as opaque binary payloads
that are one to three orders of magnitude larger than the metadata describing
them. When such a table flows through a _shuffle_---a hash repartition, or a
reducer that needs a partition-local statistic---general-purpose engines move
the payload column itself. Worse, block-granular engines materialise every
block that arrives at a reducer before the predicate is evaluated, so under a
selective filter the engine pays disk, network and memory for bytes it is about
to discard. We observe that the redundancy is structural rather than
incidental: none of the engines we study exposes a value-level handle to a
payload that can travel through an exchange, so "move the pointer, filter, then
fetch" is not expressible in their public APIs.

This paper presents _pointer-first shuffle_, a shuffle representation in which
the exchange carries a 40-byte (key, global pointer, metadata) tuple per row and
the reducer evaluates the predicate on metadata *before* dereferencing the
payload. The design rests on two primitives we prototyped on Aura, a multimodal
engine: a _global blob pointer_ that is valid across executors, and _reference
counting_ that lets a dropped row release its payload immediately, without a
global GC pass. We implement the operator-layer semantics of both
configurations and evaluate them against three external engines (Daft, Ray
Data, Dask) on real COCO images, ESC-50 audio and MP4 video, over selection
rates from 10% to 100%, two predicate classes (pushable and partition-adaptive),
and a memory-pressure ladder up to 1.06 GB of payload on a 3.85 GB node.

Pointer-first shuffle reduces exchange volume by up to 24,000#sym.times and peak
memory by 3.8#sym.times, and it is the only configuration that completes the
1.06 GB ladder: Daft exhausts a 3.85 GB node at 1,600 rows and Ray Data at 800.
We also show where the technique does _not_ help, and say so explicitly: for
predicates a mature optimiser can push below the exchange, Daft's push-down plan
matches pointer-first on both time and bytes moved, so the contribution is
confined to (i) non-pushable predicates and (ii) engines without a
payload-aware exchange. We argue that this is precisely the growing class of
multimodal pipelines, and we quantify the boundary.
