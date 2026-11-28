from re import findall, search, split
import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter, LogLocator
from glob import glob
from itertools import cycle

from benchmark.utils import PathMaker
from benchmark.config import PlotParameters
from benchmark.aggregate import LogAggregator


class PlotError(Exception):
    pass


class Ploter:
    def __init__(self, filenames):
        if not filenames:
            raise PlotError('No data to plot')

        self.results = []
        try:
            for filename in filenames:
                with open(filename, 'r') as f:
                    self.results += [f.read().replace(',', '')]
        except OSError as e:
            raise PlotError(f'Failed to load log files: {e}')

    def _natural_keys(self, text):
        def try_cast(text): return int(text) if text.isdigit() else text
        return [try_cast(c) for c in split('(\d+)', text)]

    def _tps(self, data):
        values = findall(r' TPS: (\d+) \+/- (\d+)', data)
        values = [(int(x), int(y)) for x, y in values]
        return list(zip(*values))

    def _latency(self, data, scale=1):
        values = findall(r' Latency: (\d+) \+/- (\d+)', data)
        values = [(float(x)/scale, float(y)/scale) for x, y in values]
        return list(zip(*values))

    def _cons_latency(self, data, scale=1):
        values = findall(r' Consensus latency: (\d+) \+/- (\d+)', data)
        values = [(float(x) / scale, float(y) / scale) for x, y in values]
        return list(zip(*values))

    def _variable(self, data):
        return [float(x) for x in findall(r'Variable value: X=([0-9.]+)', data)]

    @staticmethod
    def verify_label(data):
        n = search(r'Committee size: (\d+)', data).group(1)
        f = search(r'Faults: (\d+)', data).group(1)
        v = search(r'Verify: (True|speculative|False)', data).group(1)
        faults = f' ({f} faulty)' if f != '0' else ''
        mode = 'Verified' if v == 'True' else ('Speculative' if v == 'speculative' else 'Not verified')
        return f'{mode} ({n} nodes{faults})'

    def _tps2bps(self, x):
        data = self.results[0]
        size = int(search(r'Transaction size: (\d+)', data).group(1))
        return x * size / 10**6

    def _bps2tps(self, x):
        data = self.results[0]
        size = int(search(r'Transaction size: (\d+)', data).group(1))
        return x * 10**6 / size

    def _plot(self, x_label, y_label, y_axis, z_axis, type, x_scale='linear', ticks=False):
        plt.figure()
        markers = cycle(['o', 'v', 's', 'p', 'D', 'P'])
        self.results.sort(key=self._natural_keys, reverse=(type == 'tps'))
        allxValues = set()
        allyValues = set()
        for result in self.results:
            y_values, y_err = y_axis(result)
            x_values = self._variable(result)
            if len(y_values) != len(y_err) or len(y_err) != len(x_values):
                raise PlotError('Unequal number of x, y, and y_err values')
            allxValues.update(x_values)
            allyValues.update(y_values)

            err = y_err if any(e > 0 for e in y_err) else None
            plt.errorbar(
                x_values, y_values, yerr=err, label=z_axis(result),
                linestyle='dotted', marker=next(markers), capsize=3
            )

        plt.legend(loc='lower center', bbox_to_anchor=(0.5, 1), ncol=2)
        ax = plt.gca()
        ax.set_xscale('linear')
        if 'linear' == 'log':
            plt.xlim(left=min(x for r in self.results for x in self._variable(r) if x > 0) * 0.9)
            ax.xaxis.set_major_locator(LogLocator(base=10.0, subs=(1.0, 2.0, 5.0)))
            ax.xaxis.set_minor_locator(LogLocator(base=10.0, subs='auto'))
        else:
            # plt.xlim(xmin=0)
            plt.xlim(left=min(allxValues) * 0.95, right=max(allxValues) * 1.05)
            if ticks:
                ax.set_xticks(sorted(list(allxValues)))
        # plt.ylim(bottom=0)
        ax.set_yscale(x_scale)
        plt.ylim(bottom=min(allyValues) * 0.9, top=max(allyValues) * 1.1)
        if x_scale == 'log':
            ax.yaxis.set_major_locator(LogLocator(base=10.0, subs=(1.0, 2.0, 5.0)))
            ax.yaxis.set_minor_locator(LogLocator(base=10.0, subs='auto'))
        else:
            if ticks:
                ax.set_yticks(sorted(list(allyValues)))
        plt.xlabel(x_label)
        plt.ylabel(y_label[0])
        plt.grid(True, which='both' if (x_scale == 'log') else 'major')
        ax.xaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
        ax.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
        if len(y_label) > 1:
            secaxy = ax.secondary_yaxis(
                'right', functions=(self._tps2bps, self._bps2tps)
            )
            secaxy.set_ylabel(y_label[1])
            secaxy.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))

        for x in ['pdf', 'png']:
            plt.savefig(PathMaker.plot_file(type, x), bbox_inches='tight')

    @staticmethod
    def nodes(data):
        x = search(r'Committee size: (\d+)', data).group(1)
        f = search(r'Faults: (\d+)', data).group(1)
        v = search(r'Verify: (True|speculative|False)', data).group(1)
        faults = f'({f} faulty)' if f != '0' else ''
        verify = '(verify)' if v == 'True' else ('(not verified)' if v == 'False' else v)
        return f'{x} nodes {faults}{verify}'

    @staticmethod
    def max_latency(data):
        x = search(r'Max latency: (\d+)', data).group(1)
        f = search(r'Faults: (\d+)', data).group(1)
        v = search(r'Verify: (True|speculative|False)', data).group(1)
        faults = f'({f} faulty)' if f != '0' else ''
        verify = '(verify)' if v == 'True' else ('(not verified)' if v == 'False' else v)
        return f'Max latency: {float(x) / 1000:,.1f} s {faults}{verify}'

    @classmethod
    def plot_robustness(cls, files):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        z_axis = cls.nodes
        x_label = 'Input rate (tx/s)'
        y_label = ['Throughput (tx/s)', 'Throughput (MB/s)']
        ploter = cls(files)
        ploter._plot(x_label, y_label, ploter._tps, z_axis, 'robustness')

    @classmethod
    def plot_latency(cls, files, n, scale, ticks):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        z_axis = cls.nodes
        x_label = 'Throughput (tx/s)'
        y_label = ['End-to-end latency (ms)']
        ploter = cls(files)
        ploter._plot(x_label, y_label, ploter._latency, z_axis, f'e2e_latency{n}', x_scale=scale, ticks=ticks)

    @classmethod
    def plot_cons_latency(cls, files, n, scale, ticks):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        z_axis = cls.nodes
        x_label = 'Throughput (tx/s)'
        y_label = ['Consensus latency (ms)']
        ploter = cls(files)
        ploter._plot(x_label, y_label, ploter._cons_latency, z_axis, f'cons_latency{n}', x_scale=scale, ticks=ticks)

    @classmethod
    def plot_delay_latency(cls, files, n, scale='linear', ticks=True):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        ploter = cls(files)
        ploter._plot('Network delay (ms)', ['End-to-end latency (ms)'], ploter._latency, cls.verify_label, f'delay_e2e_latency{n}', x_scale=scale, ticks=ticks)

    @classmethod
    def plot_delay_cons_latency(cls, files, n, scale='linear', ticks=True):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        ploter = cls(files)
        ploter._plot('Network delay (ms)', ['Consensus latency (ms)'], ploter._cons_latency, cls.verify_label, f'delay_cons_latency{n}', x_scale=scale, ticks=ticks)

    @classmethod
    def plot_tps(cls, files):
        assert isinstance(files, list)
        assert all(isinstance(x, str) for x in files)
        z_axis = cls.max_latency
        x_label = 'Committee size'
        y_label = ['Throughput (tx/s)', 'Throughput (MB/s)']
        ploter = cls(files)
        ploter._plot(x_label, y_label, ploter._tps, z_axis, 'tps')

    @classmethod
    def plot(cls, params_dict):
        try:
            params = PlotParameters(params_dict)
        except PlotError as e:
            raise PlotError('Invalid nodes or bench parameters', e)

        # Aggregate the logs.
        LogAggregator(params.max_latency).print()

        # Load the aggregated log files.
        robustness_files, latency_files, tps_files = [], [], []
        tx_size = params.tx_size
        
        for f in params.faults:
            for v in ["True", "False", "speculative"]:
                for n in params.nodes:
                    robustness_files += glob(
                        PathMaker.agg_file('robustness', f, n, 'x', tx_size, 'any', v)
                    )
                    latency_files += glob(
                        PathMaker.agg_file('latency', f, n, 'any', tx_size, 'any', v)
                    )
                for l in params.max_latency:
                    tps_files += glob(
                        PathMaker.agg_file('tps', f, 'x', 'any', tx_size, l, v)
                    )

        # Make the plots.
        # cls.plot_robustness(robustness_files)
        n = ','.join([str(x) for x in params.nodes])
        cls.plot_latency(latency_files, n, params.scale, params.ticks)
        cls.plot_cons_latency(latency_files, n, params.scale, params.ticks)
        # cls.plot_tps(tps_files)
        delay_files = []
        for f in params.faults:
            for v in ['speculative', 'True']:
                for n_nodes in params.nodes:
                    # for rate in params.rate:
                    delay_files += glob(PathMaker.agg_file('delay', f, n_nodes, '*', tx_size, 'any', v))
        n = ','.join([str(x) for x in params.nodes])
        if delay_files:
            cls.plot_delay_latency(delay_files, n, params.scale, params.ticks)
            cls.plot_delay_cons_latency(delay_files, n, params.scale, params.ticks)
