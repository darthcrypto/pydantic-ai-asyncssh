"""Verify the recorded pairs and compute per-condition medians. Standard library only."""

import argparse
import csv
import hashlib
import math
import sys
from collections import defaultdict
from itertools import product
from pathlib import Path
from statistics import median

from payload import make_text

DIRECT = ["read_text", "write_text"]
MATRIX = {
    "utf8": ([4096, 65536, 65537, 131072, 1048576], [*DIRECT, "create_text"], 6),
    "tools": ([4096, 131072], ["read_file", "write_file"], 4),
    "tools_large": ([1048576], ["read_file", "write_file"], 4),
    "ascii": ([131072], DIRECT, 4),
    "optimized": ([4096, 131072, 1048576], DIRECT, 6),
}


def verify(ok, msg):
    if not ok:
        raise ValueError(msg)


def summarize(directory, label):
    sizes, ops, count = MATRIX[label]
    groups = defaultdict(dict)
    with (directory / (label + ".csv")).open(newline="") as file:
        for r in csv.DictReader(file):
            delay, n, op = int(r["delay_ms"]), int(r["size_bytes"]), r["operation"]
            k = delay, n, op
            sample = int(r["pair"]), r["backend"]
            verify(sample not in groups[k], f"duplicate {sample} in {k}")
            verify(math.isfinite(float(r["ms"])) and float(r["ms"]) > 0, "bad timing")
            verify(float(r["echo_rtt_ms"]) >= delay * 0.95, "link too fast")
            verify(r["baseline"] == "shared", "wrong transport")
            verify(r["kind"] == ("ASCII" if label == "ascii" else "UTF-8"), "wrong text type")
            body = make_text(n, sample[0], label == "ascii")
            verify(len(body) == int(r["chars"]), "bad character count")
            verify((r["backend"] == "SFTP") == (int(r["shell_calls"]) == 0), "wrong dispatch")
            verify(hashlib.sha256(body.encode()).hexdigest() == r["sha256"], "invalid digest")
            groups[k][sample] = r
    verify(set(groups) == set(product([0, 20], sizes, ops)), f"incomplete matrix for {label}")
    for (delay, n, op), pairs in groups.items():
        verify(set(pairs) == set(product(range(1, count + 1), ["shell", "SFTP"])), "missing pair")
        outcomes = []
        for i in range(1, count + 1):
            a, b = [pairs[i, key] for key in ("shell", "SFTP")]
            verify(a["sha256"] == b["sha256"] and a["chars"] == b["chars"], "not same content")
            verify({a["position"], b["position"]} == {"1", "2"}, "bad order")
            outcomes.append(float(b["ms"]) < float(a["ms"]))
        verify(
            sum(pairs[i, "shell"]["position"] == "1" for i in range(1, count + 1)) == count // 2,
            "order",
        )
        shell, sftp = ([float(pairs[i, k]["ms"]) for i in range(1, count + 1)] for k in ("shell", "SFTP"))
        calls = {int(pairs[i, "shell"]["shell_calls"]) for i in range(1, count + 1)}
        verify(len(calls) == 1, "variable command counts")
        if op == "read_text":
            verify(
                calls == {1 if label == "optimized" else 1 + math.ceil(n / 65536)},
                "unexpected read command count",
            )
        if op in ("write_text", "create_text"):
            verify(calls == {2 + math.ceil(4 * math.ceil(n / 3) / 65536)}, "unexpected write command count")
        s, t = median(shell), median(sftp)
        yield dict(
            run=label,
            delay_ms=delay,
            echo_rtt_ms=a["echo_rtt_ms"],
            size_bytes=n,
            operation=op,
            pairs=count,
            shell_calls=next(iter(calls)),
            shell_median_ms=round(s, 4),
            sftp_median_ms=round(t, 4),
            speedup=round(s / t, 4),
            saved_pct=round(100 * (1 - t / s), 2),
            sftp_pair_wins=sum(outcomes),
            shell_min_ms=min(shell),
            shell_max_ms=max(shell),
            sftp_min_ms=min(sftp),
            sftp_max_ms=max(sftp),
        )


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("directory", type=Path, nargs="?", default=Path(__file__).resolve().parent / "results")
    cli.add_argument("--runs", choices=list(MATRIX), nargs="+", default=list(MATRIX))
    opt = cli.parse_args()
    results = [r for label in opt.runs for r in summarize(opt.directory, label)]
    out = csv.DictWriter(sys.stdout, fieldnames=list(results[0]), lineterminator="\n")
    out.writeheader()
    out.writerows(results)
    print(
        f"{len(results)} conditions, {sum(r['pairs'] for r in results)} pairs, {sum(r['sftp_pair_wins'] for r in results)} SFTP wins",
        file=sys.stderr,
    )
