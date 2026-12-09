// Abstract.  Numbers are interpolated from paper/numbers.typ so that the abstract
// cannot drift from the measurements (see paper/make_figures.py).
#import "../numbers.typ": n

#let v(k) = if k in n { n.at(k) } else { "--" }
#let x(a, b) = if a in n and b in n {
  let r = float(n.at(a)) / float(n.at(b))
  let mag = calc.pow(10, calc.floor(calc.log(r, base: 10)) - 2)
  str(calc.round(r / mag) * mag)
} else { "--" }

A curation job scans 50k audio clips for loudness and keeps a tenth of them. The
test reads a few hundred samples per clip; the engine nevertheless writes and
re-reads every one of the #v("p50kb_audio") KB, because the payload is a column of
the rows being repartitioned. A moderation pipeline keeping the top decile of each
_shard_ cannot filter any earlier, because the threshold does not exist until the
rows have been routed. A nightly job over #v("mb_images_x32") MB of images does
not finish at all on a #v("node_gb") GB node in any general-purpose engine we
tested.

These are the same defect. Multimodal payloads are one to three orders of
magnitude larger than the metadata describing them, and a shuffle serialises
whatever the child produced: under a selective filter the engine pays disk,
network and memory for bytes it is about to discard. The redundancy is structural
rather than incidental---none of the engines we study exposes a value-level handle
to a payload that can travel through an exchange, so "move the pointer, filter,
then fetch" is not expressible in their public APIs.

This paper presents _pointer-first shuffle_, a shuffle representation in which the
exchange carries a pointer frame per row and the reducer evaluates the predicate
on metadata *before* dereferencing the payload. The design rests on two primitives
we prototyped on Aura, a multimodal engine: a _global blob pointer_ that is valid
across executors, and _reference counting_ that lets a dropped row release its
payload immediately, without a global GC pass. We implement the operator-layer
semantics of both configurations and evaluate them against three external engines
(Daft, Ray Data, Dask) on real COCO images, ESC-50 audio and MP4 video, over
selection rates from 10% to 100%, two predicate classes (pushable and
partition-adaptive), and a memory-pressure ladder up to
#v("mb_images_x32") MB of payload on a #v("node_gb") GB node.

Against an engine that ships the payload column, pointer-first shuffle cuts
exchange volume by
#x("baseexch_global_images_x32_05", "ptrexch_global_images_x32_05")#sym.times at
#v("mb_images_x32") MB of payload, and holds peak memory at
#v("ladder_ptr_rss_x32") MB while the
baseline grows to #v("ladder_base_rss_x32") MB. It is the only configuration that
completes the whole ladder: Daft and Ray Data produce no result at
#v("mb_images_x32") MB of payload, having last completed at
#v("ladder_daft_lastmb") MB, and Dask stops at #v("ladder_dask_lastmb") MB. We
also show where the technique does _not_ help, and say so explicitly. On
pushable predicates an early filter is semantically legal, and the bytes it
still moves are the surviving payload (Daft, no byte counter: time
#v("daftpwall_global_images_x2_01") s vs #v("ptrwall_global_images_x2_01") s).
Row-wise push-down is *not* free at scale, however: on the same predicate Aura's
own push-down plan still moves #v("pushexch_global_images_x32_05") MB and holds
#v("pushrss_global_images_x32_05") MB where pointer-first moves #v("ptrexch_global_images_x32_05") MB
and holds #v("ptrrss_global_images_x32_05") MB. The contribution is therefore
narrower than "faster shuffles" and wider than "only non-pushable predicates",
and we delimit it precisely.

The most important delimitation is a baseline a reviewer will ask for. Standard
*column pruning* reaches the same result more cheaply whenever a planner can drop
the payload column: measured on the same arena it matches pointer-first to within
noise (#v("a3_images_x32_adaptive_05_exch_mb") MB of exchange,
#v("a3_images_x32_adaptive_05_wall") s against
#v("a3_images_x32_adaptive_05_ptr_wall") s). We report that first, not last.
Pointer-first is what recovers the same exchange volume in the cases pruning
cannot reach: payloads stored inline in the row, payloads consumed by more than
one operator (a pruned projection re-reads; a pointer keeps the bytes live and
releases them deterministically), and any shuffle that must answer who owns a
payload after its producer is gone.

In the units a team plans in: the curation backlog drops from
#v("sc_backlog_base_s_10") s to #v("sc_backlog_ptr_s_10") s, and the same node
holds #v("sc_imgptr_slots") concurrent #v("mb_images_x32") MB tasks instead of
#v("sc_imgbase_slots")---#v("sc_imgptr_thr")#sym.times the throughput without new
hardware.
