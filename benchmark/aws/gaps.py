#!/usr/bin/env python3
from datetime import datetime
import heapq
import sys

FMT = "%Y-%m-%dT%H:%M:%S.%fZ"

def ts(line):
    return datetime.strptime(line.split()[0], FMT)

def largest_gaps(filename, n=10):
    heap = []
    prev_time = None
    prev_line = None
    with open(filename, encoding="utf-8") as f:
        for line_no, line in enumerate(f, 1):
            line = line.rstrip("\n")
            try:
                current_time = ts(line)
            except (ValueError, IndexError):
                continue
            if prev_time is not None:
                gap_ms = (current_time - prev_time).total_seconds() * 1000
                item = (gap_ms, line_no, prev_line, line)
                if len(heap) < n:
                    heapq.heappush(heap, item)
                elif gap_ms > heap[0][0]:
                    heapq.heapreplace(heap, item)
            prev_time = current_time
            prev_line = line
    for gap_ms, line_no, prev, current in sorted(heap, reverse=True):
        print(f"{gap_ms:12.3f} ms  line {line_no}")
        print(f"  {current}")

if __name__ == "__main__":
    largest_gaps(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 10)