from re import search
from collections import defaultdict
from statistics import mean, stdev
from glob import glob
from copy import deepcopy
from os.path import join
import os
import matplotlib.pyplot as plt
import numpy as np

from benchmark.utils import PathMaker


class Setup:
    def __init__(self, nodes, rate, tx_size, faults, verify, delay=0.0):
        self.nodes = nodes
        self.rate = rate
        self.tx_size = tx_size
        self.faults = faults
        self.max_latency = 'any'
        self.verify = verify
        self.delay = delay

    def __str__(self):
        return (
            f' Faults: {self.faults} nodes\n'
            f' Committee size: {self.nodes} nodes\n'
            f' Input rate: {self.rate} tx/s\n'
            f' Transaction size: {self.tx_size} B\n'
            f' Max latency: {self.max_latency} ms\n'
            f' Verify: {self.verify}\n'
            f' Delay: {self.delay} ms\n'
        )

    def __eq__(self, other):
        return isinstance(other, Setup) and str(self) == str(other)

    def __hash__(self):
        return hash(str(self))

    @classmethod
    def from_str(cls, raw):
        nodes = int(search(r'.* Committee size: (\d+)', raw).group(1))
        rate = int(search(r'.* Input rate: (\d+)', raw).group(1))
        tx_size = int(search(r'.* Transaction size: (\d+)', raw).group(1))
        faults = int(search(r'.* Faults: (\d+)', raw).group(1))
        verify = search(r'.* Verify: (True|speculative|False)', raw).group(1)
        delayMatch = search(r'.* Delay: ([0-9.]+)', raw)
        delay = float(delayMatch.group(1)) if delayMatch else 0.0
        return cls(nodes, rate, tx_size, faults, verify, delay)


class Result:
    activeLabels = ('Consensus', 'MAC', 'Signature', 'Mempool', 'Speculation wait', 'DB', 'Synchronization', 'Propose')
    waitLabels = ('Network', 'QuorumWait', 'SpecWait')
    allBreakdownLabels = activeLabels + waitLabels

    def __init__(
        self,
        mean_tps,
        mean_latency,
        mean_cons,
        std_tps=0,
        std_latency=0,
        std_cons=0,
        breakdown=None,
        stdBreakdown=None,
        breakdownSec=None,
        stdBreakdownSec=None,
    ):
        self.mean_tps = mean_tps
        self.mean_latency = mean_latency
        self.mean_cons = mean_cons
        self.std_tps = std_tps
        self.std_latency = std_latency
        self.std_cons = std_cons
        self.breakdown = breakdown or {}
        self.stdBreakdown = stdBreakdown or {}
        self.breakdownSec = breakdownSec or {}
        self.stdBreakdownSec = stdBreakdownSec or {}

    def __str__(self):
        base = (
            f' TPS: {self.mean_tps} +/- {self.std_tps} tx/s\n'
            f' Latency: {self.mean_latency} +/- {self.std_latency} ms\n'
            f' Consensus latency: {self.mean_cons} +/- {self.std_cons} ms\n'
        )
        lines = []
        for label in self.activeLabels:
            if label in self.breakdownSec:
                pct = self.breakdown.get(label, 0.0)
                sec = self.breakdownSec[label]
                stdSec = self.stdBreakdownSec.get(label, 0.0)
                lines.append(f' {label}: {pct:.2f}% ({sec:.3f} +/- {stdSec:.3f} s)\n')
        for label in self.waitLabels:
            if label in self.breakdownSec:
                sec = self.breakdownSec[label]
                stdSec = self.stdBreakdownSec.get(label, 0.0)
                lines.append(f' {label}: {sec:.3f} +/- {stdSec:.3f} s\n')
        return base + ''.join(lines)

    @classmethod
    def from_str(cls, raw):
        tps = int(search(r'.* End-to-end TPS: (\d+)', raw).group(1))
        latency = int(search(r'.* End-to-end latency: (\d+)', raw).group(1))
        cons = int(search(r'.* Consensus latency: (\d+)', raw).group(1))

        breakdown = {}
        breakdownSec = {}
        for label in cls.activeLabels:
            m = search(rf'.* {label}: ([0-9.]+)%\s*\(([0-9.]+)\s*s\)', raw)
            if m:
                breakdown[label] = float(m.group(1))
                breakdownSec[label] = float(m.group(2))

        for label in cls.waitLabels:
            m = search(rf'.* {label}: ([0-9.]+)\s*s', raw)
            if m:
                breakdownSec[label] = float(m.group(1))

        return cls(tps, latency, cons, breakdown=breakdown, breakdownSec=breakdownSec)

    @classmethod
    def aggregate(cls, results):
        if len(results) == 1:
            return results[0]

        mean_tps = round(mean([x.mean_tps for x in results]))
        mean_latency = round(mean([x.mean_latency for x in results]))
        mean_cons = round(mean([x.mean_cons for x in results]))
        std_tps = round(stdev([x.mean_tps for x in results]))
        std_latency = round(stdev([x.mean_latency for x in results]))
        std_cons = round(stdev([x.mean_cons for x in results]))

        breakdown, stdBreakdown = {}, {}
        breakdownSec, stdBreakdownSec = {}, {}
        for label in cls.allBreakdownLabels:
            pctVals = [x.breakdown[label] for x in results if label in x.breakdown]
            if pctVals:
                breakdown[label] = mean(pctVals)
                stdBreakdown[label] = stdev(pctVals) if len(pctVals) > 1 else 0.0

            secVals = [x.breakdownSec[label] for x in results if label in x.breakdownSec]
            if secVals:
                breakdownSec[label] = mean(secVals)
                stdBreakdownSec[label] = stdev(secVals) if len(secVals) > 1 else 0.0

        return cls(
            mean_tps,
            mean_latency,
            mean_cons,
            std_tps,
            std_latency,
            std_cons,
            breakdown,
            stdBreakdown,
            breakdownSec,
            stdBreakdownSec,
        )


class LogAggregator:
    def __init__(self, max_latencies):
        assert isinstance(max_latencies, list)
        assert all(isinstance(x, int) for x in max_latencies)

        self.max_latencies = max_latencies

        data = ''
        for filename in glob(join(PathMaker.results_path(), '*.txt')):
            with open(filename, 'r') as f:
                data += f.read()

        records = defaultdict(list)
        for chunk in data.replace(',', '').split('SUMMARY')[1:]:
            if chunk:
                records[Setup.from_str(chunk)] += [Result.from_str(chunk)]

        self.records = {k: Result.aggregate(v) for k, v in records.items()}

    def print(self):
        if not os.path.exists(PathMaker.plots_path()):
            os.makedirs(PathMaker.plots_path())

        results = [
            self._print_latency(), self._print_tps(), self._print_robustness(), self._print_delay(),
        ]
        for name, records in results:
            for setup, values in records.items():
                data = '\n'.join(
                    f' Variable value: X={x}\n{y}' for x, y in values
                )
                string = (
                    '\n'
                    '-----------------------------------------\n'
                    ' RESULTS:\n'
                    '-----------------------------------------\n'
                    f'{setup}'
                    '\n'
                    f'{data}'
                    '-----------------------------------------\n'
                )
                filename = PathMaker.agg_file(
                    name,
                    setup.faults,
                    setup.nodes, 
                    setup.rate, 
                    setup.tx_size, 
                    max_latency=setup.max_latency,
                    verify=setup.verify
                )
                with open(filename, 'w') as f:
                    f.write(string)
        self._printLatencyTable(results[0][1])
        self.plotBreakdownHistograms()

    def _print_delay(self):
        records = deepcopy(self.records)
        organized = defaultdict(list)
        for setup, result in records.items():
            delay = setup.delay
            setup.delay = 'x'
            organized[setup] += [(delay, result)]
        for values in organized.values():
            values.sort(key=lambda x: x[0])
        return 'delay', organized

    @staticmethod
    def _formatImprovement(falseVal, optVal, verifyVal):
        if falseVal is None or optVal is None or verifyVal is None:
            return 'N/A'
        gap = verifyVal - falseVal
        if gap == 0:
            return 'N/A'
        return f'{(verifyVal - optVal) / gap * 100:.1f}%'

    def _printLatencyTable(self, latencyRecords):
        groups = defaultdict(lambda: defaultdict(dict))
        for setup, values in latencyRecords.items():
            key = (setup.faults, setup.nodes, setup.tx_size)
            for tps, result in values:
                roundedTps = round(tps, -3)
                groups[key][roundedTps][setup.verify] = result
        for (faults, nodes, txSize), tpsMap in sorted(groups.items()):
            print(f'\nFaults: {faults}, Nodes: {nodes}, Tx size: {txSize} B')
            print('TPS,E2E False,E2E Opt,E2E Verify,E2E Impr,Cons False,Cons Opt,Cons Verify,Cons Impr')
            for roundedTps in sorted(tpsMap):
                byVerify = tpsMap[roundedTps]
                rFalse = byVerify.get('False')
                rOpt = byVerify.get('speculative')
                rVerify = byVerify.get('True')
                e2eF = rFalse.mean_latency if rFalse else None
                e2eO = rOpt.mean_latency if rOpt else None
                e2eV = rVerify.mean_latency if rVerify else None
                e2eImpr = self._formatImprovement(e2eF, e2eO, e2eV)
                consF = rFalse.mean_cons if rFalse else None
                consO = rOpt.mean_cons if rOpt else None
                consV = rVerify.mean_cons if rVerify else None
                consImpr = self._formatImprovement(consF, consO, consV)
                fmt = lambda v: str(v) if v is not None else '-'
                print(
                    f'{roundedTps},{fmt(e2eF)},{fmt(e2eO)},{fmt(e2eV)},{e2eImpr},'
                    f'{fmt(consF)},{fmt(consO)},{fmt(consV)},{consImpr}'
                )

    def _print_latency(self):
        records = deepcopy(self.records)
        organized = defaultdict(list)
        for setup, result in records.items():
            rate = setup.rate
            setup.rate = 'any'
            organized[setup] += [(result.mean_tps, result, rate)]

        for setup, results in list(organized.items()):
            results.sort(key=lambda x: x[2])
            organized[setup] = [(x, y) for x, y, _ in results]

        return 'latency', organized

    def _print_tps(self):
        records = deepcopy(self.records)
        organized = defaultdict(list)
        for max_latency in self.max_latencies:
            for setup, result in records.items():
                setup = deepcopy(setup)
                if result.mean_latency <= max_latency:
                    nodes = setup.nodes
                    setup.nodes = 'x'
                    setup.rate = 'any'
                    setup.max_latency = max_latency

                    new_point = all(nodes != x[0] for x in organized[setup])
                    highest_tps = False
                    for w, r in organized[setup]:
                        if result.mean_tps > r.mean_tps and nodes == w:
                            organized[setup].remove((w, r))
                            highest_tps = True
                    if new_point or highest_tps:
                        organized[setup] += [(nodes, result)]

        [v.sort(key=lambda x: x[0]) for v in organized.values()]
        return 'tps', organized

    def _print_robustness(self):
        records = deepcopy(self.records)
        organized = defaultdict(list)
        for setup, result in records.items():
            rate = setup.rate
            setup.rate = 'x'
            organized[setup] += [(rate, result)]

        [v.sort(key=lambda x: x[0]) for v in organized.values()]
        return 'robustness', organized

    @staticmethod
    def _formatDuration(sec):
        if sec == 0:
            return '0 s'
        if sec < 1:
            return f'{sec * 1000:.1f} ms'
        if sec < 100:
            return f'{sec:.2f} s'
        if sec < 10_000:
            return f'{sec:,.1f} s'
        if sec < 1_000_000:
            return f'{sec / 1e3:,.1f}k s'
        return f'{sec / 1e6:.2f}M s'

    def plotBreakdownHistograms(self):
        groups = defaultdict(dict)
        for setup, result in self.records.items():
            if not result.breakdownSec:
                continue
            key = (setup.faults, setup.nodes, setup.rate, setup.tx_size)
            groups[key][setup.verify] = result
        modes = [
            ('False', 'No Verification', '#4C78A8'),
            ('speculative', 'Optimized', '#54A24B'),
            ('True', 'Verified', '#E45756'),
        ]
        for (faults, nodes, rate, txSize), byVerify in sorted(groups.items()):
            availableModes = [(k, lbl, col) for k, lbl, col in modes if k in byVerify]
            if not availableModes:
                continue
            metrics = list(Result.activeLabels) + ['Network', 'QuorumWait']
            hasNonZeroSpecWait = any(
                byVerify[k].breakdownSec.get('SpecWait', 0.0) > 0 for k, _, _ in availableModes
            )
            if hasNonZeroSpecWait:
                metrics.append('SpecWait')
            nMetrics = len(metrics)
            nCols = 4
            nRows = (nMetrics + nCols - 1) // nCols
            fig, axes = plt.subplots(nRows, nCols, figsize=(3.6 * nCols, 3.0 * nRows))
            axes = np.atleast_1d(axes).flatten()
            x = np.arange(len(availableModes))
            colors = [col for _, _, col in availableModes]
            shortLabels = ['Not verified', 'Speculative', 'Verified']
            tickLabels = [
                shortLabels[['False', 'speculative', 'True'].index(k)]
                for k, _, _ in availableModes
            ]
            for idx, metric in enumerate(metrics):
                ax = axes[idx]
                vals = [byVerify[k].breakdownSec.get(metric, 0.0) for k, _, _ in availableModes]
                errs = [byVerify[k].stdBreakdownSec.get(metric, 0.0) for k, _, _ in availableModes]
                bars = ax.bar(
                    x,
                    vals,
                    yerr=errs if any(e > 0 for e in errs) else None,
                    capsize=3,
                    color=colors,
                    width=0.62,
                    edgecolor='black',
                    linewidth=0.6,
                )
                top = max((v + e for v, e in zip(vals, errs)), default=0.0)
                ax.set_ylim(0, top * 1.28 if top > 0 else 1.0)
                ax.set_title(metric, fontsize=11, fontweight='bold', pad=6)
                ax.set_xticks(x)
                ax.set_xticklabels(tickLabels, fontsize=9)
                ax.tick_params(axis='y', labelsize=8)
                ax.grid(axis='y', linestyle='--', alpha=0.35)
                ax.spines['top'].set_visible(False)
                ax.spines['right'].set_visible(False)
                for bar, val, err in zip(bars, vals, errs):
                    yPos = val + err + (top * 0.03 if top > 0 else 0.03)
                    ax.text(
                        bar.get_x() + bar.get_width() / 2,
                        yPos,
                        self._formatDuration(val),
                        ha='center',
                        va='bottom',
                        fontsize=8.5,
                        fontweight='medium',
                    )
            for unusedAx in axes[nMetrics:]:
                unusedAx.set_visible(False)
            fig.suptitle(
                f'Latency Breakdown (f={faults}, n={nodes}, rate={rate:,} tx/s, tx={txSize} B)',
                fontsize=12,
                fontweight='bold',
                y=0.99,
            )
            plt.tight_layout(rect=[0, 0, 1, 0.95])
            outPath = join(
                PathMaker.plots_path(),
                f'breakdown{nodes}.pdf',
            )
            fig.savefig(outPath, dpi=300)
            plt.close(fig)


if __name__ == '__main__':
    LogAggregator([2000, 5000]).print()