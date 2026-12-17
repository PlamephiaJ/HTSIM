#!/usr/bin/env python3
"""Recover HTSIM metadata from Atlas NCCL GOAL text and its matching binary.

Usage: python3 metadata_recover.py Llama7B_N4_GPU16_TP1_PP1_DP16_BS32
The tag suffix must use Atlas widths (2 channel, 4 sequence, 1 type, 2 comm).
Iterations are inferred communication cycles, not verified training boundaries.
"""
import argparse
import hashlib
import json
import math
import mmap
from pathlib import Path
import sqlite3
import struct
import tempfile
from itertools import groupby

NODE = struct.Struct("<IBIQIBBIIII")
TYPES = ("AllReduce", "Broadcast", "AllGather", "ReduceScatter", "Reduce", "SendRecv")
MASK = 0xFFFFFFFF


def decode_tag(raw):
    if len(raw) < 10 or not raw.isdigit() or int(raw[-3:-2]) >= len(TYPES):
        raise ValueError(f"unsupported Atlas NCCL tag {raw!r}")
    return (int(raw[-2:]), int(raw[-3:-2]), int(raw[-7:-3]),
            int(raw[-9:-7]), int(raw[:-9]))


def endpoints(goal, binary):
    """Use binary node offsets, independent of GOAL labels and dependency lines."""
    magic, ranks = struct.unpack_from("<QI", binary)
    if magic != 4223 or goal.readline().split() != [b"num_ranks", str(ranks).encode()]:
        raise ValueError("bad binary cookie or inconsistent GOAL rank count")
    seen = set()
    rank = None
    for line_no, line in enumerate(goal, 2):
        if line.startswith(b"rank "):
            rank = int(line.split()[1])
            if rank in seen or not 0 <= rank < ranks:
                raise ValueError(f"invalid or repeated rank {rank}")
            seen.add(rank)
            start, end = struct.unpack_from("<QQ", binary, 14 + rank * 16)
            count, roots = struct.unpack_from("<II", binary, start + 8)
            base = start + 16 + roots * 4
            if base + count * NODE.size > end + 8 or end + 8 > len(binary):
                raise ValueError(f"invalid binary bounds for rank {rank}")
            index = 0
        elif line.startswith(b"}"):
            if rank is None or index != count:
                raise ValueError(f"task count mismatch at line {line_no}")
            rank = None
        elif b":" in line:
            if rank is None or index >= count:
                raise ValueError(f"unexpected task at line {line_no}")
            offset = base + index * NODE.size
            task = index
            index += 1
            if b": calc " in line:
                if binary[offset + 4] != 3:
                    raise ValueError(f"expected binary calc at line {line_no}")
                continue
            _, op, size, direction, peer, label, raw, *_ = line.split()
            kind = {(b"send", b"to"): 1, (b"recv", b"from"): 2}.get((op, direction))
            peer = int(peer)
            if not kind or label != b"tag" or not size.endswith(b"b") or not 0 <= peer < ranks:
                raise ValueError(f"invalid communication at line {line_no}")
            size = int(size[:-1])
            if NODE.unpack_from(binary, offset)[1:5] != (kind, peer, size, int(raw) & MASK):
                raise ValueError(f"GOAL/binary mismatch at line {line_no}, rank {rank}, task {task}")
            src, dst = (rank, peer) if kind == 1 else (peer, rank)
            comm, event, seq, channel, msg = decode_tag(raw)
            # Atlas P2P sequence counters are peer-specific.
            pair = src * ranks + dst if event == 5 else -1
            yield comm, event, pair, seq, channel, msg, src, dst, kind, task, size, raw
    if rank is not None or len(seen) != ranks:
        raise ValueError("incomplete GOAL rank blocks")


def pairs(db):
    rows = iter(db.execute("SELECT * FROM endpoints ORDER BY comm,event,pair,seq,ch,msg,src,dst,op"))
    for send in rows:
        recv = next(rows, None)
        if (recv is None or send[8] != 1 or recv[8] != 2 or
                send[:8] != recv[:8] or send[10:] != recv[10:]):
            raise ValueError(f"unmatched or inconsistent communication near {send}")
        yield send[:4], (*send[4:8], send[10], send[9], recv[9], send[11])


def infer_cycles(db, requested):
    """Require an exact common repetition count across all communication streams."""
    streams = {}
    count = 0
    for key, rows in groupby(pairs(db), key=lambda row: row[0]):
        signature = hashlib.sha256()
        for _, (ch, msg, src, dst, size, *_) in rows:
            signature.update(struct.pack("<5Q", ch, msg, src, dst, size))
            count += 1
        streams.setdefault(key[:3], []).append(signature.digest())
    if not count:
        raise ValueError("no communication found")
    common = math.gcd(*(len(s) for s in streams.values()))
    candidates = [requested] if requested is not None else range(common, 0, -1)
    for cycles in candidates:
        if cycles > 0 and common % cycles == 0 and all(
            s == s[:len(s) // cycles] * cycles for s in streams.values()
        ):
            return count, cycles, {k: len(s) // cycles for k, s in streams.items()}
    raise ValueError("requested cycle count does not match communication signatures")


def write_metadata(out, db, ranks, requested):
    count, cycles, periods = infer_cycles(db, requested)
    templates = sum(periods.values())
    info = dict(dag_id=0, world_size=ranks, p2p_flows=count,
                collective_instances=templates * cycles, collective_templates=templates,
                communication_cycles=cycles, iteration_source="communication_signatures")
    out.write('{"schema_version":1,"workload":' + json.dumps(info) + ',"flows":{\n')
    first = True
    base = 0
    for stream, groups in groupby(pairs(db), key=lambda row: row[0][:3]):
        comm, event, _ = stream
        for i, (key, rows) in enumerate(groupby(groups, key=lambda row: row[0])):
            iteration, slot = divmod(i, periods[stream])
            template = base + slot
            for pos, (_, row) in enumerate(rows):
                ch, msg, src, dst, size, send, recv, raw = row
                fid = (src << 32) | send
                flow = dict(flow_id=fid, dag_id=0, src=src, dst=dst, bytes=size,
                            tag=int(raw) & MASK, original_tag=raw.decode("ascii"),
                            send_task=dict(rank=src, task_id=send),
                            recv_task=dict(rank=dst, task_id=recv),
                            collective_id=template, collective_instance_id=iteration * templates + template,
                            comm_position=pos, type=TYPES[event], comm_index=comm,
                            event_seq=key[3], channel=ch, message_sequence=msg)
                if cycles > 1:
                    flow["iteration"] = iteration
                if not first:
                    out.write(",\n")
                first = False
                out.write(f'"{fid}":' + json.dumps(flow, separators=(",", ":")))
        base += periods[stream]
    out.write("\n}}\n")
    return info


def recover(goal, cycles=None):
    dest = goal.with_suffix(".meta.json")
    # Keep multi-GB workloads off the Python heap. Publish only after validation.
    with tempfile.TemporaryDirectory(dir=goal.parent) as tmp:
        db = sqlite3.connect(Path(tmp) / "index.db")
        try:
            db.execute("PRAGMA cache_size=-131072")
            db.execute("PRAGMA journal_mode=OFF")
            db.execute("""CREATE TABLE endpoints(
                comm,event,pair,seq,ch,msg,src,dst,op,task,size,raw,
                PRIMARY KEY(comm,event,pair,seq,ch,msg,src,dst,op)
            ) WITHOUT ROWID""")
            with goal.open("rb") as text, goal.with_suffix(".bin").open("rb") as binary, \
                    mmap.mmap(binary.fileno(), 0, access=mmap.ACCESS_READ) as data:
                ranks = struct.unpack_from("<I", data, 8)[0]
                db.executemany("INSERT INTO endpoints VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                               endpoints(text, data))
            db.commit()
            output = Path(tmp) / dest.name
            with output.open("w", encoding="utf-8") as out:
                info = write_metadata(out, db, ranks, cycles)
            output.replace(dest)
            return dest, info
        finally:
            db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workload", type=Path, help="directory name beside this script, directory path or .goal file")
    parser.add_argument("--cycles", type=int, help="validate a specific repetition count (1 disables reuse)")
    args = parser.parse_args()
    path = args.workload
    if not path.is_absolute() and (Path(__file__).resolve().parent / path).exists():
        path = Path(__file__).resolve().parent / path
    if path.is_dir():
        goals = list(path.glob("*.goal"))
        if len(goals) != 1:
            parser.error("expected one .goal file in directory, or specify the .goal path")
        path = goals[0]
    if path.suffix != ".goal":
        parser.error(f"expected a workload directory or .goal file: {path}")
    try:
        dest, info = recover(path, args.cycles)
    except (OSError, ValueError, sqlite3.Error, struct.error) as exc:
        parser.error(str(exc))
    print(dest)
    print(json.dumps(info))


if __name__ == "__main__":
    main()
