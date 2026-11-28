from pathlib import Path
from json import load
from committee import NodeParameters, BenchParameters
from logs import LogParser
import sys
from os import environ

def main(name):
    DAS_USER = environ["USER"]
    subdir = Path(f"/var/scratch/{DAS_USER}/{name}")
    print("process", subdir)
    with open(subdir.joinpath('bench.json'), 'r') as f:
        bench = load(f)
    bench_parameters = BenchParameters(bench)
    with open(subdir.joinpath('nodeParams.json'), 'r') as f:
        nodeParams = load(f)
    node_parameters = NodeParameters(nodeParams)
    LogParser.process(str(subdir.joinpath('logs')), verify=node_parameters.verify, rate=bench_parameters.rate[0], duration=bench_parameters.duration, faults=bench_parameters.faults, speculor=node_parameters.speculor, byzantine=bench_parameters.byzantine, delay=node_parameters.delay).print(
        str(subdir.joinpath('results', f'bench-{bench_parameters.faults}{"B" if bench_parameters.byzantine else ""}-{bench_parameters.nodes[0]}-{bench_parameters.rate[0]}-{"opt" if node_parameters.speculor else node_parameters.verify}{f"-{str(node_parameters.delay)}ms" if node_parameters.delay > 0.0 else ""}.txt')))

if __name__ == "__main__":
    main(sys.argv[1])