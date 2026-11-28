from datetime import datetime
from glob import glob
from multiprocessing import Pool
from os.path import join
from re import findall, search
from statistics import mean
import json
import subprocess
from collections import defaultdict
import re
from pathlib import Path
from collections import defaultdict, Counter


class ParseError(Exception):
    pass


UNIT_TO_SECONDS = {
    "ns": 1e-9,
    "us": 1e-6,
    "µs": 1e-6,
    "μs": 1e-6,
    "ms": 1e-3,
    "s": 1.0,
    "m": 60.0,
    "h": 3600.0,
}

def parse_elapsed_to_seconds(t, d) -> float:
    value = float(t)
    unit = d.replace("μ", "µ")
    if unit not in UNIT_TO_SECONDS:
        raise ValueError(f"Unknown unit: {unit!r} in line: {t} {d}")
    return value * UNIT_TO_SECONDS[unit]

class LogParser:
    def __init__(self, clients, nodes, faults, verify, rate, duration, lats, directory, speculor, faulty, byzantine, delay):
        inputs = [clients, nodes]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert all(x for x in inputs)

        self.faults = faults
        self.verify = verify
        self.rate1 = rate
        self.duration = duration
        if isinstance(faults, int):
            self.committee_size = len(nodes) + int(faults)
        else:
            self.committee_size = '?'
        self.lats = lats
        self.directory = directory
        self.speculor = speculor
        self.byzantine = byzantine
        self.delay = delay

        # Parse the clients logs.
        try:
            with Pool(16) as p:
                results = p.map(self._parse_clients, clients)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse client logs: {e}')
        self.size, self.rate, self.start, misses, self.sent_samples \
            = zip(*results)
        self.misses = sum(misses)

        # Parse the nodes logs.
        try:
            with Pool(16) as p:
                results = p.map(self._parse_nodes, nodes)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to parse node logs: {e}')
        proposals, commits, sizes, self.received_samples, timeouts, self.configs, self.elapsed, rounds, payloadsByRound, payloadInRounds, self.verified, self.syncRequests, self.syncReplies, self.syncResolved, roundEvents, payloads, self.breakdowns \
            = zip(*results)
        self.proposals = self._merge_results([x.items() for x in proposals])
        self.commits = self._merge_results([x.items() for x in commits])
        self.sizes = {
            k: v for x in sizes for k, v in x.items() if k in self.commits
        }
        # print("min(self.sizes.values())", min(self.sizes.values()), "max(self.sizes.values())", max(self.sizes.values()))
        print("min(payloads)", min([x[0] for x in payloads]), "max(payloads)", max([x[1] for x in payloads]))
        print("Verify V", mean(self._merge_results([x['verify'].items() for x in roundEvents]).values()))

        gauges = {name: Counter() for name in ('BehindV', 'BehindL', 'VoteQueue')}
        for x in roundEvents:
            for name, counter in x['gauges'].items():
                gauges[name].update(counter)
        for name, counter in gauges.items():
            print(self.formatDistribution(name, counter))
        flags = {name: Counter() for name in ('parentValid', 'grandparentValid')}
        for x in roundEvents:
            for name, counter in x['flags'].items():
                flags[name].update(counter)
        for name, counter in flags.items():
            print(self.formatFlags(name, counter))

        tc = sorted(set(r for x in roundEvents for r, _ in x['assembledTc']))
        committed = sorted(set().union(*[x['committed'].keys() for x in roundEvents]))
        uncommitted = [r for r in range(1, max(max(tc, default=0), max(committed, default=0)) + 1) if r not in tc and r not in committed]
        print("tc                  ", tc)
        print("uncommitted         ", uncommitted)
        if faults > 0:
            invalid = sorted(set().union(*[x['invalid'] for x in roundEvents]))
            blacklist = sorted(set().union(*[x['blacklist'] for x in roundEvents]))
            explained = set(invalid) | set(blacklist)
            unexplained = sorted(set(tc) - explained)
            print("invalid             ", invalid, [x % self.committee_size for x in invalid])
            print("blacklisted in round", blacklist, float(len(blacklist) / len(nodes)))
            print("committed rounds    ", committed)
            print("unexplained         ", unexplained, [x % self.committee_size for x in unexplained])
        self.timeouts = max(timeouts)

        # Check whether clients missed their target rate.
        if self.misses != 0:
            print(
                f'Clients missed their target rate {self.misses:,} time(s)'
            )

        # Check whether the nodes timed out.
        # Note that nodes are expected to time out once at the beginning.
        if self.timeouts > 2:
            print(f'Nodes timed out {self.timeouts:,} time(s)')

        try:
            with Pool(16) as p:
                p.map(self.filterLines, nodes + faulty)
        except (ValueError, IndexError) as e:
            raise ParseError(f'Failed to filter node logs: {e}')
        # txsInRound = []
        # payloadsInRound = []
        # for i in range(len(payloadsByRound)):
        #     txsInRound.append({})
        #     payloadsInRound.append({})
        #     for r in rounds[i]:
        #         payloadsInRound[i][r] = len(payloadsByRound[i][r])
        #         txsInPayload = []
        #         for payload in payloadsByRound[i][r]:
        #             assert self.sizes[payload] % self.size[0] == 0
        #             txsInPayload.append(self.sizes[payload] // self.size[0])
        #         txsInRound[i][r] = sum(txsInPayload)
        # rounds = set().union(*rounds)
        # self.txsSum = {}
        # self.payloadsLen = {}
        # for r in rounds:
        #     self.txsSum[r] = set([node.get(r) for node in txsInRound if node.get(r) is not None])
        #     assert len(self.txsSum[r]) <= 1
        #     self.txsSum[r] = self.txsSum[r].pop() if self.txsSum[r] else 0
        #     self.payloadsLen[r] = set([node.get(r) for node in payloadsInRound if node.get(r) is not None])
        #     assert len(self.payloadsLen[r]) <= 1
        #     self.payloadsLen[r] = self.payloadsLen[r].pop() if self.payloadsLen[r] else 0
        # unified = defaultdict(set)
        # for node in payloadInRounds:
        #     for payload, r in node.items():
        #         assert len(r) >= 1
        #         l1 = len(unified[payload])
        #         unified[payload].update(r)
        #         l2 = len(unified[payload])
        #         if l1 != l2 and l1 != 0:
        #             Print.warn(f"{payload} {l1}->{l2} {r}")
        # self.payloadRepeated = mean(len(unified[x]) for x in unified)
        dwellTimes, moveLags, tcFormationLags, roundJumps = [], [], [], []
        qcByRound, created, creation, commit, receive, sync, verification = {}, {}, {}, defaultdict(lambda: (0.0, 0)), defaultdict(lambda: (0.0, 0)), defaultdict(lambda: (0.0, 0)), defaultdict(lambda: (0.0, 0))
        rounds = set()
        for events in roundEvents:
            for r, t in events['assembledQc'].items():
                if r in qcByRound:
                    print(f"qcByRound {r}")
                    qcByRound[r] = max(qcByRound[r], t)
                else:
                    qcByRound[r] = t
            for r, t in events['created'].items():
                if r in created:
                    print(f"created {r}")
                    created[r] = min(created[r], t)
                else:
                    created[r] = t
                rounds.add(r)
        for r in rounds:
            prev = r - 1
            if prev in qcByRound:
                creation[r] = created[r] - qcByRound[prev]
            for i, events in enumerate(roundEvents):
                commit[r] = max(commit[r], (events['committed'][r] - created[r], i)) if r in events['committed'] else commit[r]
                if r in events['processing']:
                    receive[r] = max(receive[r], (min(events['processing'][r]) - created[r], i))
                    sync[r] = max(sync[r], (max(events['processing'][r]) - min(events['processing'][r]), i))
                    verification[r] = max(verification[r], (events['moved'][r] - max(events['processing'][r]), i)) if r in events['moved'] else verification[r]
        print("creation (time it takes to create new block)")
        print(self.formatTop(sorted([(v, k) for k, v in creation.items()], key=lambda r: r[0], reverse=True)))
        for name, arr in {"commit (from creation to last commit)": commit, "receive (time to receive)": receive, "sync (time to sync history)": sync, "verification (from full chain to full verified chain)": verification}.items():
            print(f"{name}:")
            print(self.formatTop(sorted([(v[0], (k, Path(nodes[v[1]]).name)) for k, v in arr.items()], key=lambda r: r[0], reverse=True)))
        for (node, events) in zip(nodes, roundEvents):
            print(node)
            movedSorted = sorted(events['moved'].items())
            qcByRound = events['assembledQc']
            tcByRound = {}
            for r, t in events['assembledTc']:
                if r in qcByRound:
                    print(f"assembledQc assembledTc {r}")
                if r in tcByRound:
                    print(f"assembledTc {r}")
                    tcByRound[r] = max(tcByRound[r], t)
                else:
                    tcByRound[r] = t
            timeoutByRound = defaultdict(list)
            for r, t in events['timeoutBroadcast']:
                timeoutByRound[r].append(t)
                if len(timeoutByRound[r]) > 1:
                    print(f"len(timeoutByRound[{r}]) > 1")
            prevRound, prevTs = None, None
            for roundInto, ts in movedSorted:
                if roundInto == prevRound:
                    print(f"roundInto == prevRound {roundInto}")
                if prevRound is not None and roundInto == prevRound + 1:
                    dwellTimes.append((ts - prevTs, roundInto))
                    priorRound = prevRound
                    hadTimeout = priorRound in timeoutByRound and any(tt < ts for tt in timeoutByRound[priorRound])
                    if hadTimeout:
                        if priorRound in tcByRound and timeoutByRound[priorRound]:
                            tcFormationLags.append(tcByRound[priorRound] - min(timeoutByRound[priorRound]))
                            print(f"tcByRound[{priorRound}] - min(timeoutByRound[{priorRound}]) {tcFormationLags[-1]:.3f}")
                    else:
                        if priorRound in qcByRound:
                            lag = ts - qcByRound[priorRound]
                            if lag >= 0:
                                moveLags.append((lag, priorRound))
                elif prevRound is not None and roundInto > prevRound + 1:
                    roundJumps.append(roundInto - prevRound)
                    print(f"{roundInto} <- {prevRound}")
                prevRound, prevTs = roundInto, ts
            moveLags.sort(key=lambda r: r[0], reverse=True)
            print("moveLags", self.formatTop(moveLags))
            dwellTimes.sort(key=lambda r: r[0], reverse=True)
            print("dwellTimes", self.formatTop(dwellTimes))
            print()

    def formatTop(self, values, n=10, decimals=3):
        return [(f"{value:.{decimals}f}", round_) for value, round_ in values[:n]]

    def formatDistribution(self, name, counter):
        total = sum(counter.values())
        if not total:
            return f"{name}: no samples"
        values = sorted(counter)
        avg = sum(v * c for v, c in counter.items()) / total
        lines = [f"{name}: n={total:,} min={values[0]} mean={avg:.2f} max={values[-1]}"]
        for v in values:
            lines.append(f"  {v:>6}: {counter[v]:,} ({counter[v] / total:.1%})")
        return "\n".join(lines)

    def formatFlags(self, name, counter):
        total = sum(counter.values())
        if not total:
            return f"{name}: no samples"
        parts = [f"{k}={v:,} ({v / total:.1%})" for k, v in sorted(counter.items())]
        line = f"{name}: n={total:,} " + " ".join(parts)
        known = counter['true'] + counter['false']
        if counter['None'] and known:
            line += f" | true among known: {counter['true'] / known:.1%}"
        return line

    def _merge_results(self, input):
        # Keep the earliest timestamp.
        merged = {}
        for x in input:
            for k, v in x:
                if not k in merged or merged[k] > v:
                    merged[k] = v
        return merged

    def _parse_clients(self, filename):
        size = rate = start = None
        misses = 0
        samples = {}
        with open(filename, 'r') as f:
            for line in f:
                if search(r'Error', line):
                    raise ParseError('Client(s) panicked')

                tmp = search(r'Transactions size: (\d+)', line)
                if tmp:
                    size = int(tmp.group(1))
                    continue
                tmp = search(r'Transactions rate: (\d+)', line)
                if tmp:
                    rate = int(tmp.group(1))
                    continue

                tmp = search(r'(.*Z) .* Start ', line)
                if tmp:
                    start = self._to_posix(tmp.group(1))
                    continue

                if search(r'rate too high', line):
                    misses += 1
                    continue

                tmp = search(r'(.*Z) .* sample transaction (\d+)', line)
                if tmp:
                    t, s = tmp.groups()
                    samples[int(s)] = self._to_posix(t)
                    continue

        return size, rate, start, misses, samples

    def _parse_nodes(self, filename):
        proposals = []
        commits = []
        payloadsByRound = defaultdict(set)
        payloadInRounds = defaultdict(set)
        sizes = {}
        samples = {}
        timeouts = 0
        elapsed = 0.0
        verified = {"strict": 0, "batch": 0}
        syncRequests = 0
        syncReplies = defaultdict(int)
        syncResolved, timeoutBroadcast, assembledTc, assembledQc, moved = [], [], [], {}, {}
        tracePat = re.compile(r'.*Z TRACE ')
        consensus_timeout_delay, consensus_sync_retry_delay, mempool_gc_depth, mempool_sync_retry_delay, mempool_sync_retry_nodes, mempool_batch_size, mempool_max_batch_delay = None, None, None, None, None, None, None
        voted, created, processing, committed = {}, {}, {}, {}
        payloads = None
        invalid, blacklist = set(), set()
        verify = {}
        GAUGE_PAT = re.compile(r'\b(BehindV|BehindL|VoteQueue) (\d+)\b')
        gauges = {'BehindV': Counter(), 'BehindL': Counter(), 'VoteQueue': Counter()}
        FLAG_PAT = re.compile(r'\b(parentValid|grandparentValid)=(Some\(true\)|Some\(false\)|true|false|None)')
        flags = {'parentValid': Counter(), 'grandparentValid': Counter()}
        breakdown = None
        breakdownPat = re.compile(
            r'METRICS_BREAKDOWN networkNs=(\d+) consensusNs=(\d+) macNs=(\d+) '
            r'sigNs=(\d+) mempoolNs=(\d+) speculationNs=(\d+) dbNs=(\d+) '
            r'syncNs=(\d+) proposeNs=(\d+)'
            r'(?: quorumWaitNs=(\d+) specWaitNs=(\d+))?'
        )
        with open(filename, 'r') as f:
            for line in f:
                if 'METRICS_BREAKDOWN' in line:
                    m = breakdownPat.search(line)
                    if m:
                        breakdown = {
                            'networkNs': int(m.group(1)),
                            'consensusNs': int(m.group(2)),
                            'macNs': int(m.group(3)),
                            'sigNs': int(m.group(4)),
                            'mempoolNs': int(m.group(5)),
                            'speculationNs': int(m.group(6)),
                            'dbNs': int(m.group(7)),
                            'syncNs': int(m.group(8)),
                            'proposeNs': int(m.group(9)),
                            'quorumWaitNs': int(m.group(10)) if m.group(10) else 0,
                            'specWaitNs': int(m.group(11)) if m.group(11) else 0,
                        }
                    continue
                if 'Elapsed:' in line:
                    tmp = search(r"Elapsed:\s*([0-9]*\.?[0-9]+)\s*([a-zµμ]+) (strict|batch)", line)
                    if tmp:
                        t, d, v = tmp.groups()
                        elapsed += parse_elapsed_to_seconds(t, d)
                        verified[v] += 1
                        continue
                if 'Z TRACE ' in line:
                    if tracePat.search(line):
                        continue
                if 'Behind' in line or 'VoteQueue' in line:
                    tmp = GAUGE_PAT.search(line)
                    if tmp:
                        name, value = tmp.groups()
                        gauges[name][int(value)] += 1
                        continue
                if 'Valid=' in line:
                    tmp = FLAG_PAT.search(line)
                    if tmp:
                        name, value = tmp.groups()
                        value = value.replace('Some(', '').replace(')', '')  # Some(true) -> true
                        flags[name][value] += 1
                        continue
                if 'panic' in line:
                    if search(r'panic', line) is not None:
                        print(f"panic {line}")
                        # raise ParseError('Node(s) panicked')

                if ' Created B' in line:
                    tmp = search(r'(.*Z) .* Created B\d+ -> ([^ ]+=)', line)
                    if tmp:
                        t, d = tmp.groups()
                        proposals.append((d, self._to_posix(t)))
                        continue

                if ' Committed B' in line:
                    tmp = search(r'(.*Z) .* Committed B\d+ -> ([^ ]+=)', line)
                    if tmp:
                        t, d = tmp.groups()
                        commits.append((d, self._to_posix(t)))
                    tmp = search(r'(.*Z) .* Committed B(\d+)$', line)
                    if tmp:
                        t, r = tmp.groups()
                        if int(r) in committed:
                            print("committed", filename, r)
                            committed[int(r)] = max(committed[int(r)], self._to_posix(t))
                        else:
                            committed[int(r)] = self._to_posix(t)
                        continue

                    # tmp = search(r'.*Z .* Committed B(\d+)\(([^ ]+)\)', line)
                    # if tmp:
                    #     r, payload = tmp.groups()
                    #     payloadsByRound[r].add(payload)
                    #     payloadInRounds[payload].add(r)
                    #     continue

                if ' contains ' in line:
                    tmp = search(r'Batch ([^ ]+) contains (\d+) B', line)
                    if tmp:
                        d, s = tmp.groups()
                        sizes[d] = int(s)
                        continue

                if ' contains sample tx ' in line:
                    tmp = search(r'Batch ([^ ]+) contains sample tx (\d+)', line)
                    if tmp:
                        d, s = tmp.groups()
                        samples[int(s)] = d
                        continue

                if ' Timeout' in line:
                    if search(r'.* WARN .* Timeout', line):
                        timeouts += 1
                        continue

                if 'Requesting sync for block ' in line:
                    tmp = search(r'Requesting sync for block [^ ]+', line)
                    if tmp:
                        syncRequests += 1
                        continue
                if 'Replying to sync request for ' in line:
                    tmp = search(r'Replying to sync request for [^ ]+ from ([^ ]+)', line)
                    if tmp:
                        syncReplies[tmp.group(1)] += 1
                        continue
                if ' resolved after ' in line:
                    tmp = search(r'Sync for block [^ ]+ resolved after ([0-9]+)ms', line)
                    if tmp:
                        syncResolved.append(float(tmp.group(1)))
                        continue
                if ' Assembled QC(h=' in line:
                    tmp = search(r'(.*Z) .* Assembled QC\(h=[^ ]+, r=(\d+)\)', line)
                    if tmp:
                        t, r = tmp.groups()
                        if int(r) in assembledQc:
                            print("assembledQc", filename, r)
                            assembledQc[int(r)] = max(assembledQc[int(r)], self._to_posix(t))
                        else:
                            assembledQc[int(r)] = self._to_posix(t)
                        continue
                # if ' Sending V(a=' in line:
                #     tmp = search(r'(.*Z) .* Sending V\(a=[^ ]+, r=(\d+)', line)
                #     if tmp:
                #         t, r = tmp.groups()
                #         if int(r) in voted:
                #             print("voted", filename, r)
                #             voted[int(r)] = max(voted[int(r)], self._to_posix(t))
                #         else:
                #             voted[int(r)] = self._to_posix(t)
                #         continue
                if ' Broadcasting ' in line:
                    tmp = search(r'(.*Z) .* Broadcasting .* B\(a=.*, r=(\d+), .*, p=(\d+)', line)
                    if tmp:
                        t, r, p = tmp.groups()
                        if int(r) in created:
                            print("created", filename, r)
                            created[int(r)] = min(created[int(r)], self._to_posix(t))
                        else:
                            created[int(r)] = self._to_posix(t)
                        payloads = ((int(p), int(r)), (int(p), int(r))) if payloads is None else (min(payloads[0], (int(p), int(r))), max(payloads[1], (int(p), int(r))))
                        continue
                if ' Verify V(a=' in line:
                    tmp = search(r'Verify V\(a=.*, r=(\d+)', line)
                    if tmp:
                        r = int(tmp.group(1))
                        if r in verify:
                            verify[r] += 1
                        else:
                            verify[r] = 1
                        continue
                if ' Processing ' in line:
                    tmp = search(r'(.*Z) .* Processing .* B\(a=.*, r=(\d+)', line)
                    if tmp:
                        t, r = tmp.groups()
                        if int(r) in processing:
                            processing[int(r)].append(self._to_posix(t))
                        else:
                            processing[int(r)] = [self._to_posix(t)]
                        continue
                if ' Broadcasting TV(a=' in line:
                    tmp = search(r'(.*Z) .* Broadcasting TV\(a=[^ ]+, r=(\d+)', line)
                    if tmp:
                        t, r = tmp.groups()
                        timeoutBroadcast.append((int(r), self._to_posix(t)))
                        continue
                if 'Invalid=B(' in line:
                    tmp = search(r'Invalid=B\(.* r=(\d+)', line)
                    if tmp:
                        invalid.add(int(tmp.group(1)))
                        continue
                if 'Blacklisted ' in line:
                    tmp = search(r'Blacklisted .* Some\((\d+)\)', line)
                    if tmp:
                        blacklist.add(int(tmp.group(1)))
                        continue
                if ' Assembled TC(r=' in line:
                    tmp = search(r'(.*Z) .* Assembled TC\(r=(\d+)', line)
                    if tmp:
                        t, r = tmp.groups()
                        assembledTc.append((int(r), self._to_posix(t)))
                        continue
                if ' Moved to round ' in line:
                    tmp = search(r'(.*Z) .* Moved to round (\d+)', line)
                    if tmp:
                        t, r = tmp.groups()
                        if int(r) in moved:
                            print("moved", filename, r)
                            moved[int(r)] = max(moved[int(r)], self._to_posix(t))
                        else:
                            moved[int(r)] = self._to_posix(t)
                        continue

                if consensus_timeout_delay is None or consensus_sync_retry_delay is None or mempool_gc_depth is None or mempool_sync_retry_delay is None or mempool_sync_retry_nodes is None or mempool_batch_size is None or mempool_max_batch_delay is None:
                    if 'Timeout delay ' in line:
                        tmp = search(r'Timeout delay .* (\d+)', line)
                        if tmp:
                            consensus_timeout_delay = int(tmp.group(1))
                            continue
                    if ' Sync retry delay ' in line:
                        tmp = search(r'consensus.* Sync retry delay .* (\d+)', line)
                        if tmp:
                            consensus_sync_retry_delay = int(tmp.group(1))
                            continue
                    if 'Garbage collection ' in line:
                        tmp = search(r'Garbage collection .* (\d+)', line)
                        if tmp:
                            mempool_gc_depth = int(tmp.group(1))
                            continue
                    if ' Sync retry delay ' in line:
                        tmp = search(r'mempool.* Sync retry delay .* (\d+)', line)
                        if tmp:
                            mempool_sync_retry_delay = int(tmp.group(1))
                            continue
                    if 'Sync retry nodes ' in line:
                        tmp = search(r'Sync retry nodes .* (\d+)', line)
                        if tmp:
                            mempool_sync_retry_nodes = int(tmp.group(1))
                            continue
                    if 'Batch size ' in line:
                        tmp = search(r'Batch size .* (\d+)', line)
                        if tmp:
                            mempool_batch_size = int(tmp.group(1))
                            continue
                    if 'Max batch delay ' in line:
                        tmp = search(r'Max batch delay .* (\d+)', line)
                        if tmp:
                            mempool_max_batch_delay = int(tmp.group(1))
                            continue
            proposals = self._merge_results([proposals])
            commits = self._merge_results([commits])
            configs = {
                'consensus': {
                    'timeout_delay': consensus_timeout_delay,
                    'sync_retry_delay': consensus_sync_retry_delay,
                },
                'mempool': {
                    'gc_depth': mempool_gc_depth,
                    'sync_retry_delay': mempool_sync_retry_delay,
                    'sync_retry_nodes': mempool_sync_retry_nodes,
                    'batch_size': mempool_batch_size,
                    'max_batch_delay': mempool_max_batch_delay,
                }
            }
            rounds = set()
            # for tx in samples:
            #     for r in payloadInRounds.get(samples[tx], []):
            #         rounds.add(r)
            roundEvents = {
                'assembledQc': assembledQc,
                'timeoutBroadcast': timeoutBroadcast,
                'assembledTc': assembledTc,
                'moved': moved,
                'voted': voted, 'created': created, 'processing': processing, 'committed': committed,
                'invalid': invalid, 'blacklist': blacklist,
                'verify': verify,
                'gauges': gauges,
                'flags': flags,
            }

            return proposals, commits, sizes, samples, timeouts, configs, elapsed, rounds, payloadsByRound, payloadInRounds, verified, syncRequests, dict(syncReplies), self.syncResolutionStats(syncResolved), roundEvents, payloads, breakdown

    def syncResolutionStats(self, syncResolved):
        if not syncResolved:
            return [0, 0, 0, 0]
        return [min(syncResolved), mean(syncResolved), max(syncResolved), len(syncResolved)]

    def _to_posix(self, string):
        x = datetime.strptime(string.replace('Z', '+0000'), "%Y-%m-%dT%H:%M:%S.%f%z")
        # x = datetime.fromisoformat(string.replace('Z', '+00:00'))
        return datetime.timestamp(x)

    def _consensus_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.proposals.values()), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _consensus_latency(self):
        latency = [c - self.proposals[d] for d, c in self.commits.items() if d in self.proposals] #exclude faulty nodes proposals
        return (mean(latency) if latency else 0, len(latency), sum(latency))

    def _end_to_end_throughput(self):
        if not self.commits:
            return 0, 0, 0
        start, end = min(self.start), max(self.commits.values())
        duration = end - start
        bytes = sum(self.sizes.values())
        bps = bytes / duration
        tps = bps / self.size[0]
        return tps, bps, duration

    def _end_to_end_latency(self):
        latency = []
        records = []
        for sent, received in zip(self.sent_samples, self.received_samples):
            for tx_id, batch_id in received.items():
                if batch_id in self.commits:
                    assert tx_id in sent  # We receive txs that we sent.
                    start = sent[tx_id]
                    end = self.commits[batch_id]
                    latency += [end-start]
                    records.append((tx_id, (end - start) * 1000, batch_id))
        records.sort(key=lambda r: r[1], reverse=True)
        print(records[:10])
        return (mean(latency) if latency else 0, len(latency), sum(latency))

    def result(self):
        (consensus_latency, lenConsensusLatency, sumConsensusLatency) = self._consensus_latency()
        consensus_latency = consensus_latency * 1000
        consensus_tps, consensus_bps, _ = self._consensus_throughput()
        end_to_end_tps, end_to_end_bps, duration = self._end_to_end_throughput()
        (end_to_end_latency, lenEndToEndLatency, sumEndToEndLatency) = self._end_to_end_latency()
        end_to_end_latency = end_to_end_latency * 1000

        consensus_timeout_delay = self.configs[0]['consensus']['timeout_delay']
        consensus_sync_retry_delay = self.configs[0]['consensus']['sync_retry_delay']
        mempool_gc_depth = self.configs[0]['mempool']['gc_depth']
        mempool_sync_retry_delay = self.configs[0]['mempool']['sync_retry_delay']
        mempool_sync_retry_nodes = self.configs[0]['mempool']['sync_retry_nodes']
        mempool_batch_size = self.configs[0]['mempool']['batch_size']
        mempool_max_batch_delay = self.configs[0]['mempool']['max_batch_delay']

        # result = subprocess.check_output(["ping", "-c", "5", "localhost"], text=True)
        # match = search(r'=\s+([\d.]+)/([\d.]+)/([\d.]+)/', result)
        # avg_lat = match.group(2)

        validBreakdowns = [b for b in self.breakdowns if b is not None]
        breakdownCount = len(validBreakdowns)
        totalNodes = len(self.breakdowns)
        breakdownCountText = (f' ({breakdownCount}/{totalNodes})' if breakdownCount < totalNodes else '')
        activeKeys = (
            ('consensusNs', 'Consensus'),
            ('macNs', 'MAC'),
            ('sigNs', 'Signature'),
            ('mempoolNs', 'Mempool'),
            ('speculationNs', 'Speculation wait'),
            ('dbNs', 'DB'),
            ('syncNs', 'Synchronization'),
            ('proposeNs', 'Propose'),
        )
        waitKeys = (
            ('networkNs', 'Network'),
            ('quorumWaitNs', 'QuorumWait'),
            ('specWaitNs', 'SpecWait'),
        )
        allKeys = activeKeys + waitKeys
        totalsNs = {k: sum(b.get(k, 0) for b in validBreakdowns) for k, _ in allKeys}
        totalAttributedNs = sum(totalsNs[k] for k, _ in activeKeys)
        fractionsPct = {
            k[:-2]: (100.0 * totalsNs[k] / totalAttributedNs if totalAttributedNs > 0 else 0.0)
            for k, _ in activeKeys
        }

        a_dict = {
            'committee_size': self.committee_size,  # 4,7
            'rate': self.rate1,  # 1000, 10000
            'actual_rate': sum(self.rate),
            'consensus_latency': consensus_latency,
            'end_to_end_latency': end_to_end_latency,
            # 'duration': self.duration,  # 20, 60
            'actual_duration': duration,
            'verify': self.verify,  # True, False
            'delay': self.delay,  # 0,1,2,3,4,5
            # 'avg_lat': avg_lat,
            'lats': mean(self.lats) if len(self.lats) > 0 else None,
            'elapsed': self.elapsed,
            'lenConsensusLatency': lenConsensusLatency,
            'sumConsensusLatency': sumConsensusLatency,
            'lenEndToEndLatency': lenEndToEndLatency,
            'sumEndToEndLatency': sumEndToEndLatency,
            # "payloadRepeatedInBlocks": self.payloadRepeated,
            # "txsInBlock": mean(self.txsSum.values()),
            # "payloadsInBlock": mean(self.payloadsLen.values()),
            # "txsInPayload": sum(self.txsSum.values()) / sum(self.payloadsLen.values()),
            "verified": self.verified,
            "verifiedAvg": {'strict': mean([x['strict'] for x in self.verified]), 'batch': mean([x['batch'] for x in self.verified])},
            "syncRequests": self.syncRequests,
            "syncReplies": self.syncReplies,
            "syncResolved": self.syncResolved,
            "breakdown": {
                "totalsNs": totalsNs,
                "totalAttributedNs": totalAttributedNs,
                "fractionsPct": fractionsPct,
                "nodes": validBreakdowns,
            },
        }
        try:
            with open(join(self.directory, 'test.json')) as f:
                data = json.load(f)
        except OSError:
            data = []
        data.append(a_dict)
        with open(join(self.directory, 'test.json'), 'w') as f:
            json.dump(data, f, indent=4)
        breakdownLines = '\n'.join(
            f' {label}: {fractionsPct[k[:-2]]:.2f}% ({totalsNs[k] / 1e9:.3f} s)'
            for k, label in activeKeys
        )
        waitLines = '\n'.join(
            f' {label}: {totalsNs[k] / 1e9:.3f} s'
            for k, label in waitKeys
        )
        return (
            '\n'
            '-----------------------------------------\n'
            ' SUMMARY:\n'
            '-----------------------------------------\n'
            ' + CONFIG:\n'
            f' Faults: {self.faults} nodes\n'
            f' Committee size: {self.committee_size} nodes\n'
            f' Input rate: {sum(self.rate):,} tx/s\n'
            f' Transaction size: {self.size[0]:,} B\n'
            f' Faults: {self.faults} nodes\n'
            f' Execution time: {round(duration):,} s\n'
            f' Verify: {"speculative" if self.speculor else ("True" if self.verify else "False")}\n'
            f' Delay: {self.delay} ms\n'
            f' Byzantine: {"True" if self.byzantine else "False"}\n'
            f' Lats: avg={mean(self.lats) if len(self.lats) > 0 else ""} min={min(self.lats)  if len(self.lats) > 0 else ""} max={max(self.lats) if len(self.lats) > 0 else ""}\n'
            '\n'
            f' Consensus timeout delay: {consensus_timeout_delay:,} ms\n'
            f' Consensus sync retry delay: {consensus_sync_retry_delay:,} ms\n'
            f' Mempool GC depth: {mempool_gc_depth:,} rounds\n'
            f' Mempool sync retry delay: {mempool_sync_retry_delay:,} ms\n'
            f' Mempool sync retry nodes: {mempool_sync_retry_nodes:,} nodes\n'
            f' Mempool batch size: {mempool_batch_size:,} B\n'
            f' Mempool max batch delay: {mempool_max_batch_delay:,} ms\n'
            '\n'
            ' + RESULTS:\n'
            f' Consensus TPS: {round(consensus_tps):,} tx/s\n'
            f' Consensus BPS: {round(consensus_bps):,} B/s\n'
            f' Consensus latency: {round(consensus_latency):,} ms\n'
            '\n'
            f' End-to-end TPS: {round(end_to_end_tps):,} tx/s\n'
            f' End-to-end BPS: {round(end_to_end_bps):,} B/s\n'
            f' End-to-end latency: {round(end_to_end_latency):,} ms\n'
            '\n'
            f' + ACTIVE PROCESSING BREAKDOWN:{breakdownCountText}\n'
            f'{breakdownLines}\n'
            f' + IO / WAIT (CUMULATIVE):{breakdownCountText}\n'
            f'{waitLines}\n'
            '-----------------------------------------\n'
        )

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'a') as f:
            f.write(self.result())

    def filterLines(self, inputPath):
        path = Path(inputPath)
        outputPath = path.with_name('filt_' + path.name)
        patterns = [r'Created B\d+ -> ([^ ]+=)',
            r'Committed B\d+ -> ([^ ]+=)',
            r'Batch ([^ ]+) contains (\d+) B',
            r'Batch ([^ ]+) contains sample tx (\d+)',
            r'.*Z TRACE ',]
        compiled = [re.compile(p) for p in patterns]
        with open(inputPath, 'r') as infile, open(outputPath, 'w') as outfile:
            for line in infile:
                if not any(p.search(line) for p in compiled):
                    outfile.write(line)

    @classmethod
    def process(cls, directory, faults, verify, rate, duration, speculor, byzantine, delay):
        assert isinstance(directory, str)

        clients = []
        for filename in sorted(glob(join(directory, 'client-*.log'))):
            clients += [filename]
        nodes = []
        for filename in sorted(glob(join(directory, 'node-*.log'))):
            nodes += [filename]
        faulty = []
        for filename in sorted(glob(join(directory, 'faulty', 'node-*.log'))):
            faulty += [filename]

        try:
            with open(join(directory, 'lat.json'), "r", encoding="utf-8") as f:
                data = json.load(f)
                lats = [float(lat) for x in data.values() for lat in x.values()]
        except Exception:
            lats = []

        return cls(clients, nodes, faults, verify, rate, duration, lats=lats, directory=directory, speculor=speculor, faulty=faulty, byzantine=byzantine, delay=delay)
