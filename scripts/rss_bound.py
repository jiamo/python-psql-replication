#!/usr/bin/env python3
"""Check that a soak run's resident memory stayed bounded.

Reads ``seconds<TAB>rss_kib`` samples and compares the peak of the last
quarter with the peak of the first quarter. The run fails when the late peak
exceeds ``early * PPSQL_SOAK_RSS_GROWTH + PPSQL_SOAK_RSS_SLACK_MIB``
(defaults 1.25 and 8 MiB): a process that keeps growing after warm-up leaks.

Usage: rss_bound.py SAMPLES.tsv LABEL   (exit 0 bounded, 1 grew, 2 no data)
"""

import os
import sys


def check(samples_kib, growth=1.25, slack_mib=8.0):
    """Return (ok, summary) for RSS samples in KiB, oldest first."""
    if len(samples_kib) < 4:
        return None, "fewer than 4 RSS samples"
    quarter = max(1, len(samples_kib) // 4)
    early = max(samples_kib[:quarter])
    late = max(samples_kib[-quarter:])
    limit = early * growth + slack_mib * 1024
    summary = ("samples=%d first=%.1fMiB early-peak=%.1fMiB late-peak=%.1fMiB "
               "max=%.1fMiB bound=%.1fMiB"
               % (len(samples_kib), samples_kib[0] / 1024, early / 1024,
                  late / 1024, max(samples_kib) / 1024, limit / 1024))
    return late <= limit, summary


def main(argv):
    if len(argv) != 3:
        print(__doc__.strip().splitlines()[-1], file=sys.stderr)
        return 2
    path, label = argv[1], argv[2]
    samples = []
    with open(path, encoding="utf-8") as handle:
        for line in handle:
            fields = line.split("\t")
            if len(fields) == 2 and fields[1].strip():
                samples.append(int(fields[1]))
    growth = float(os.environ.get("PPSQL_SOAK_RSS_GROWTH", "1.25"))
    slack = float(os.environ.get("PPSQL_SOAK_RSS_SLACK_MIB", "8"))
    ok, summary = check(samples, growth, slack)
    if ok is None:
        print(">> FAIL: %s RSS: %s" % (label, summary))
        return 2
    if not ok:
        print(">> FAIL: %s RSS grew past the bound: %s" % (label, summary))
        return 1
    print(">> %s RSS bounded: %s" % (label, summary))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
