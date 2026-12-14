"""Stream kpi_5min.csv, clean it with several workers, write report.json.
Usage: python pipeline.py --workers 4"""
import argparse, csv, json, pickle, time, zlib
from datetime import datetime, timedelta
from multiprocessing import Process, Queue

SLOTS = 576          # 48 h of 5-minute intervals
DAY = 288
HOLD = 25            # rows arrive at most 2 h late (R2), so older slots are final
MIN_SLEEP = 12       # sleeping = at least 1 h of silence
MIN_DOWN = 3         # down intervals in a row that make an incident
MIN_USERS = 2        # ...at a time when day 1 averaged this many users
START = datetime(2026, 12, 7)
REF = ""             # handover_ref value, added to the JSON only if set


def slot(ts):
    t = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")
    return int((t - START).total_seconds()) // 300


def stamp(i):
    return (START + timedelta(minutes=5 * i)).strftime("%Y-%m-%d %H:%MZ")


def runs(flags):
    """(start, end) of each stretch of True values; end is exclusive."""
    start = None
    for i, f in enumerate(list(flags) + [False]):
        if f and start is None:
            start = i
        elif not f and start is not None:
            yield start, i
            start = None


def new_cell():
    return {"pending": {}, "prev": None, "vol": [None] * SLOTS, "avail": [None] * SLOTS,
            "rrc": [None] * SLOTS, "seq": [None] * SLOTS, "dl": [None] * SLOTS, "prb": [None] * SLOTS}


def finalise(c, upto):
    """Process buffered slots <= upto in time order (R3)."""
    for i in sorted(k for k in c["pending"] if k <= upto):
        seq, dl, prb, rrc, avail = c["pending"].pop(i)
        c["seq"][i], c["dl"][i] = seq, dl
        prev = c["prev"]
        c["vol"][i] = 0 if prev is None else dl - prev if dl >= prev else dl
        c["prev"] = dl
        c["avail"][i], c["rrc"][i], c["prb"][i] = avail, rrc, prb


def worker(inbox, outbox):
    cells, newest = {}, 0
    while (batch := inbox.get()) is not None:
        for cid, i, seq, dl, prb, rrc, avail in batch:
            c = cells.setdefault(cid, new_cell())
            old = c["pending"].get(i)
            if old is None or seq > old[0]:          # R1: highest ingest_seq wins
                c["pending"][i] = (seq, dl, prb, rrc, avail)
            newest = max(newest, i)
        for c in cells.values():
            finalise(c, newest - HOLD)
    for c in cells.values():
        finalise(c, SLOTS)
        del c["pending"]
    outbox.put(cells)


def stream(path, meta, n):
    """Read row by row; all 3 cells of a site go to the same worker."""
    inboxes, outbox = [Queue(maxsize=20) for _ in range(n)], Queue()
    procs = [Process(target=worker, args=(q, outbox)) for q in inboxes]
    for p in procs:
        p.start()
    batches, rows = [[] for _ in range(n)], 0
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            cid = r["cell_id"]
            w = zlib.crc32(meta[cid]["site_id"].encode()) % n
            prb = float(r["prb_util"]) if r["prb_util"] else None
            if prb is not None and meta[cid]["vendor"] == "CHARLIE":
                prb *= 100      # CHARLIE sends a ratio (the dictionary says BRAVO)
            batches[w].append((cid, slot(r["ts"]), int(r["ingest_seq"]),
                               int(r["dl_bytes_total"]), prb, int(r["rrc_conn"]),
                               int(r["avail_sec"])))
            rows += 1
            if len(batches[w]) == 2000:
                inboxes[w].put(batches[w])
                batches[w] = []
    for q, b in zip(inboxes, batches):
        q.put(b)
        q.put(None)
    cells = {}
    for _ in procs:
        cells.update(outbox.get())
    for p in procs:
        p.join()
    return cells, rows


def apply_late(path, cells, meta):
    """Patch saved state with late rows; recompute traffic only for touched cells."""
    touched, rows = set(), 0
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            cid, i, seq = r["cell_id"], slot(r["ts"]), int(r["ingest_seq"])
            c = cells.setdefault(cid, new_cell())
            rows += 1
            if c["seq"][i] is not None and c["seq"][i] > seq:    # R1
                continue
            prb = float(r["prb_util"]) if r["prb_util"] else None
            if prb is not None and meta[cid]["vendor"] == "CHARLIE":
                prb *= 100
            c["seq"][i], c["dl"][i], c["prb"][i] = seq, int(r["dl_bytes_total"]), prb
            c["rrc"][i], c["avail"][i] = int(r["rrc_conn"]), int(r["avail_sec"])
            touched.add(cid)
    for cid in touched:
        c, prev = cells[cid], None
        for i, dl in enumerate(c["dl"]):                         # R3, in time order
            if dl is not None:
                c["vol"][i] = 0 if prev is None else dl - prev if dl >= prev else dl
                prev = dl
    return rows


def incidents(cells, meta):
    windows = {}
    with open("maintenance.csv", newline="") as f:
        for m in csv.DictReader(f):
            a, b = (datetime.strptime(m[k], "%Y-%m-%d %H:%M") - timedelta(hours=5, minutes=30)
                    for k in ("start_ist", "end_ist"))
            windows.setdefault(m["site_id"], []).append((a, b, m["ticket"]))
    by_site = {}
    for cid, c in cells.items():
        for s, e in runs(a == 0 for a in c["avail"]):   # R4: missing row is not down
            if e - s >= MIN_DOWN:                               # R5
                by_site.setdefault(meta[cid]["site_id"], []).append((s, e, cid))
    out = []
    for site, found in by_site.items():
        merged = []
        for s, e, cid in sorted(found):
            if merged and s < merged[-1][1]:             # overlap on the same site
                merged[-1][1] = max(merged[-1][1], e)
                merged[-1][2].add(cid)
            else:
                merged.append([s, e, {cid}])
        for s, e, ids in merged:
            a, b = START + timedelta(minutes=5 * s), START + timedelta(minutes=5 * e)
            ticket = next((t for x, y, t in windows.get(site, []) if x <= a and b <= y), None)
            out.append({"site": site, "cells": sorted(ids), "start": stamp(s), "end": stamp(e),
                        "minutes": (e - s) * 5, "planned": ticket is not None, "ticket": ticket})
    return sorted(out, key=lambda x: x["start"])


def sleeping(cells):
    """Day 2: available, zero users and bytes, though busy at the same time on day 1."""
    out = []
    for cid, c in cells.items():
        quiet = [c["avail"][i] == 300 and c["rrc"][i] == 0 and c["vol"][i] == 0
                 for i in range(DAY, SLOTS)]
        for s, e in runs(quiet):
            base = [i for i in range(s, e) if c["rrc"][i] is not None]
            if e - s < MIN_SLEEP or not base:
                continue
            users = sum(c["rrc"][i] for i in base) / len(base)
            if users >= MIN_USERS:
                gb = sum(c["vol"][i] for i in base) / 1e9
                out.append({"cell": cid, "start": stamp(s + DAY), "end": stamp(e + DAY),
                            "minutes": (e - s) * 5, "day1_users": round(users, 1),
                            "day1_gb": round(gb, 2)})
    return sorted(out, key=lambda x: -x["day1_gb"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--late", help="late rows to apply to the saved state")
    args = ap.parse_args()
    n = args.workers
    t0 = time.time()
    with open("cells.csv", newline="") as f:
        meta = {r["cell_id"]: r for r in csv.DictReader(f)}
    if args.late:
        with open("state.pkl", "rb") as f:
            cells, rows = pickle.load(f)
        rows += apply_late(args.late, cells, meta)
    else:
        cells, rows = stream("kpi_5min.csv", meta, n)
        with open("state.pkl", "wb") as f:
            pickle.dump((cells, rows), f)
    inc, sus = incidents(cells, meta), sleeping(cells)
    rate = None if args.late else round(rows / (time.time() - t0))
    prbs = [p for c in cells.values() for p in c["prb"] if p is not None]
    summary = {
        "rows_read": rows,
        "unique_readings": sum(a is not None for c in cells.values() for a in c["avail"]),
        "total_gb": round(sum(v or 0 for c in cells.values() for v in c["vol"]) / 1e9, 3),
        "avg_prb": round(sum(prbs) / len(prbs), 3),
        "incidents_unplanned": sum(not i["planned"] for i in inc),
        "incidents_planned": sum(i["planned"] for i in inc),
        "sleeping_suspects": len({s["cell"] for s in sus}),
        "rows_per_sec": rate, "workers": n}
    # map codes: 0 missing, 1 up, 2 down, 3 sleeping suspect
    grid = {cid: ["0" if a is None else "2" if a == 0 else "1" for a in c["avail"]]
            for cid, c in sorted(cells.items())}
    for s in sus:
        a, b = (slot(s[k].replace(" ", "T").replace("Z", ":00Z")) for k in ("start", "end"))
        grid[s["cell"]][a:b] = "3" * (b - a)
    report = {"summary": summary, "incidents": inc, "sleeping": sus,
              "grid": {k: "".join(v) for k, v in grid.items()}}
    report["evidence"] = {   # MB per 5 min, day 1 and day 2
        s["cell"]: [[None if v is None else v / 1e6 for v in cells[s["cell"]]["vol"][a:a + DAY]]
                    for a in (0, DAY)] for s in sus}
    if REF:
        report["handover_ref"] = REF
    with open("report.json", "w") as f:
        json.dump(report, f)
    print(json.dumps(summary, indent=2))
    for s in sus:
        print(s)


if __name__ == "__main__":
    main()
