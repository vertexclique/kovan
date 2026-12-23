#!/usr/bin/env python3
"""Compare two result files of run.sh: is the second tree worse than the first?

    tools/perf-ab/compare.py <a.csv> <b.csv>

From each workload's mean the mean of the workload that runs no kovan is taken: `none`, or
`idle-threads` for `threads`. A counter is WORSE when b's net count is above a's by more
than the noise plus 0.5 percent of a's net count. The noise is the larger of the two sides'
spreads, each the spreads of the two means subtracted, in counts. Exit status 1 if anything
is WORSE.
"""

import csv
import sys

MARGIN = 0.005
BASELINES = {'idle-threads': 'none', 'threads': 'idle-threads', 'none': None}


def load(path):
    rows = {}
    with open(path, newline='') as f:
        for r in csv.DictReader(f):
            mean = None if r['mean'] == 'not measured' else float(r['mean'])
            noise = 0.0 if mean is None else mean * float(r['spread_percent'] or 0) / 100
            rows[r['workload'], r['counter']] = (mean, noise)
    if not rows:
        sys.exit(f'{path} has no rows')
    return rows


def net(rows, workload, counter):
    """The count of a workload without its baseline, and the noise of that difference."""
    mean, noise = rows[workload, counter]
    base = BASELINES.get(workload, 'none')
    if base is not None:
        base_mean, base_noise = rows[base, counter]
        if mean is None or base_mean is None:
            return None, 0.0
        mean, noise = mean - base_mean, noise + base_noise
    return mean, noise


def number(x):
    return 'not measured' if x is None else f'{x:,.0f}'


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    a, b = load(sys.argv[1]), load(sys.argv[2])
    if a.keys() != b.keys():
        sys.exit(f'the two files do not have the same rows: {sorted(a.keys() ^ b.keys())}')
    worse = 0
    print('| workload | counter | a | b | b - a | percent | tolerance | |')
    print('|---|---|---:|---:|---:|---:|---:|---|')
    for workload, counter in a:
        na, noise_a = net(a, workload, counter)
        nb, noise_b = net(b, workload, counter)
        diff = percent = tolerance = None
        mark = ''
        if na is not None and nb is not None:
            diff = nb - na
            tolerance = max(noise_a, noise_b) + MARGIN * abs(na)
            if na > 0:
                percent = diff / na * 100
            if diff > tolerance:
                mark = 'WORSE'
                worse += 1
        print(f"| {workload} | {counter} | {number(na)} | {number(nb)} | {number(diff)} | "
              f"{'n/a' if percent is None else f'{percent:+.2f}%'} | {number(tolerance)} | {mark} |")
    print(f'\n{worse} WORSE')
    sys.exit(1 if worse else 0)


if __name__ == '__main__':
    main()
