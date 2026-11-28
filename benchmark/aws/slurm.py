from subprocess import run, check_output
from json import load
import socket
import os
import re
from re import search
import json
from committee import Committee, NodeParameters, BenchParameters, parseTasksPerNode
import sys

DAS_USER = os.environ["USER"]
scratch = f"/var/scratch/{DAS_USER}"

class Key:
    def __init__(self, name, secret):
        self.name = name
        self.secret = secret

    @classmethod
    def from_file(cls, filename):
        assert isinstance(filename, str)
        with open(filename, 'r') as f:
            data = load(f)
        return cls(data['name'], data['secret'])

class Bench:
    def kill(self):
        run("apptainer instance stop 'speculor*'", check=True)

    def _config(self, hosts, node_parameters, nodes, faults, name):
        tpn = os.environ["SLURM_TASKS_PER_NODE"]
        taskCounts = parseTasksPerNode(tpn)
        tasksByHost = dict([(n, t) for n, t in zip(hosts, taskCounts)])
        tasks = sum(taskCounts)
        keys = []
        key_files = [ f'.node-{i}.json' for i in range(min(tasks, nodes))]
        for filename in key_files:
            keys += [Key.from_file(f"{scratch}/keys/{filename}")]
        names = [x.name for x in keys]
        consensus_addr = []
        front_addr = []
        mempool_addr = []
        for x in hosts:
            for j in range(tasksByHost[x]):
                if len(consensus_addr) == nodes:
                    break
                consensus_addr.append(f'{x}:{8000 + j}')
                front_addr.append(f'{x}:{6000 + j}')
                mempool_addr.append(f'{x}:{7001 + j}')
            else:
                continue
            break
        committee = Committee(names, consensus_addr, front_addr, mempool_addr, faults)
        committee.print(f'{scratch}/{name}/.committee.json')
        node_parameters.print(f'{scratch}/{name}/.parameters.json')
        return committee

    def execute(self, name):
        with open(f'{scratch}/{name}/bench.json', 'r') as f:
            bench = load(f)
        bench_parameters = BenchParameters(bench)
        with open(f'{scratch}/{name}/nodeParams.json', 'r') as f:
            nodeParams = load(f)
        node_parameters = NodeParameters(nodeParams)
        run(f'rm -r {scratch}/{name}/logs ; mkdir -p {scratch}/{name}/logs/faults ; rm -r {scratch}/{name}/results ; mkdir -p {scratch}/{name}/results', shell=True, check=True)
        run(f'rm -rf {scratch}/{name}/.db-* ; rm -f {scratch}/{name}/.*.json ; rm -f {scratch}/{name}/slurm-*.out', shell=True, check=True)
        open(f"{scratch}/{name}/slurm-{os.environ['SLURM_JOB_ID']}.out", "w").close()
        hostnames = check_output('scontrol show hostname $SLURM_JOB_NODELIST', shell=True).decode().strip().split()
        hosts = [socket.gethostbyname(h) for h in hostnames]#selected_hosts[:n]
        self._config(hosts, node_parameters, bench_parameters.nodes[0], bench_parameters.faults, name)

        # ping = {}
        # for i, host in enumerate(hostnames):
        #     ping[host] = {}
        #     for j, x in enumerate(hostnames):
        #         if j == i:
        #             continue
        #         result = check_output(["ssh", host, f"ping -c 5 {x}"]).decode()
        #         match = search(r'=\s+([\d.]+)/([\d.]+)/([\d.]+)/', result)
        #         avg_lat = match.group(2)
        #         ping[host][x] = avg_lat
        # with open(f"{scratch}/{name}/lat.json", "w", encoding="utf-8") as f:
        #     json.dump(ping, f, indent=2, sort_keys=True,)

        run(f"srun python3 single.py {name}", shell=True, check=True)

if __name__ == "__main__":
    Bench().execute(sys.argv[1])