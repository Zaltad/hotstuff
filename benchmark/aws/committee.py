from json import dump, load
import re

class Committee:
    def __init__(self, names, consensus_addr, transactions_addr, mempool_addr, faults):
        inputs = [names, consensus_addr, transactions_addr, mempool_addr]
        assert all(isinstance(x, list) for x in inputs)
        assert all(isinstance(x, str) for y in inputs for x in y)
        assert len({len(x) for x in inputs}) == 1

        self.names = names
        self.consensus = consensus_addr
        self.front = transactions_addr
        self.mempool = mempool_addr
        self.faults = faults

        self.json = {
            'consensus': self._build_consensus(),
            'mempool': self._build_mempool()
        }

    def _build_consensus(self):
        node = []
        for idx, (a, n) in enumerate(zip(self.consensus, self.names)):
            node.append({'name': n, 'stake': 1, 'address': a, 'faulty': bool(idx >= len(self.names) - self.faults)})
        return {'authorities': node, 'epoch': 1}

    def _build_mempool(self):
        node = {}
        for n, f, m in zip(self.names, self.front, self.mempool):
            node[n] = {
                'name': n,
                'stake': 1,
                'transactions_address': f,
                'mempool_address': m
            }
        return {'authorities': node, 'epoch': 1}

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'w') as f:
            dump(self.json, f, indent=4)

    def size(self):
        return len(self.json['consensus']['authorities'])

    @classmethod
    def load(cls, filename):
        assert isinstance(filename, str)
        with open(filename, 'r') as f:
            data = load(f)

        consensus_authorities = data['consensus']['authorities']
        mempool_authorities = data['mempool']['authorities'].values()

        names = [x['name'] for x in consensus_authorities]
        consensus_addr = [x['address'] for x in consensus_authorities]
        transactions_addr = [
            x['transactions_address'] for x in mempool_authorities
        ]
        mempool_addr = [x['mempool_address'] for x in mempool_authorities]
        return cls(names, consensus_addr, transactions_addr, mempool_addr, faults=sum([x['faulty'] for x in consensus_authorities]))

class ConfigError(Exception):
    pass

class NodeParameters:
    def __init__(self, json):
        inputs = []
        try:
            inputs += [json['consensus']['timeout_delay']]
            inputs += [json['consensus']['sync_retry_delay']]
            inputs += [json['consensus']['verify']]
            inputs += [json['mempool']['gc_depth']]
            inputs += [json['mempool']['sync_retry_delay']]
            inputs += [json['mempool']['sync_retry_nodes']]
            inputs += [json['mempool']['batch_size']]
            inputs += [json['mempool']['max_batch_delay']]
            inputs += [json['mempool']['verify']]
            inputs += [json['mempool']['delay']]
            assert json['consensus']['verify'] == json['mempool']['verify']
            # assert json['consensus']['delay'] == json['mempool']['delay']
        except KeyError as e:
            raise ConfigError(f'Malformed parameters: missing key {e}')

        # if not all(isinstance(x, int) for x in inputs):
        #     raise ConfigError('Invalid parameters type')

        self.timeout_delay = json['consensus']['timeout_delay']
        self.verify = json['consensus']['verify']
        self.speculor = json['consensus']['speculor']
        self.inMemory = json['consensus']['inmemory']
        self.delay = float(json['mempool']['delay'])
        self.json = json

    def print(self, filename):
        assert isinstance(filename, str)
        with open(filename, 'w') as f:
            dump(self.json, f, indent=4, sort_keys=True)

class BenchParameters:
    def __init__(self, json):
        try:
            nodes = json['nodes']
            nodes = nodes if isinstance(nodes, list) else [nodes]
            if not nodes or any(x <= 0 for x in nodes):
                raise ConfigError('Missing or invalid number of nodes')

            rate = json['rate']
            rate = rate if isinstance(rate, list) else [rate]
            if not rate:
                raise ConfigError('Missing input rate')

            self.nodes = [int(x) for x in nodes]
            self.rate = [int(x) for x in rate]
            self.tx_size = int(json['tx_size'])
            self.faults = int(json['faults'])
            self.duration = int(json['duration'])
            self.runs = int(json['runs']) if 'runs' in json else 1
            self.clients = int(json['clients'])
            self.byzantine = json['byzantine']
        except KeyError as e:
            raise ConfigError(f'Malformed bench parameters: missing key {e}')

        except ValueError:
            raise ConfigError('Invalid parameters type')

        if min(self.nodes) <= self.faults:
            raise ConfigError('There should be more nodes than faults')

def progress_bar(iterable, prefix='', suffix='', decimals=1, length=30, fill='█', print_end='\r'):
    for i, item in enumerate(iterable):
        yield item
    print()

#"16(x2),8" means "first 2 nodes get 16 tasks each, next node gets 8.". flat list, one entry per host, in the same order as SLURM_JOB_NODELIST.
def parseTasksPerNode(tpn):
    counts = []
    for group in tpn.split(","):
        m = re.fullmatch(r"(\d+)\(x(\d+)\)", group)
        if m:
            n, k = int(m.group(1)), int(m.group(2))
            counts.extend([n] * k)
        else:
            counts.append(int(group))
    return counts