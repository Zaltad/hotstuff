from os import environ
from time import sleep
from math import ceil
from os.path import join
from subprocess import run, Popen, check_output
import subprocess
from json import dump, load
import socket
import os
import re
from committee import Committee, NodeParameters, BenchParameters, progress_bar, parseTasksPerNode
import sys
import datetime

DAS_USER = environ["USER"]
scratch = f"/var/scratch/{DAS_USER}"
shm = f"/dev/shm/{DAS_USER}"

class Bench:
    def kill(self, name, idx):
        run(f"apptainer instance stop speculor{idx}", shell=True, check=False, stderr=subprocess.DEVNULL)
        # run(f"rm -rf {shm}", shell=True, check=False)
        if idx == '*':
            run(f"rm -rf {shm}/{name}", shell=True, check=False)
        else:
            run(f"rm -rf {shm}/{name}/.db-{idx}", shell=True, check=False)

    def _background_run(self, host, command, log_file, id, name):
        Popen(f"apptainer exec instance://speculor{id} bash -lc '{command} |& tee /scratch/{name}/{log_file} | grep --line-buffered -E \"(WARN|ERROR)\"'", shell=True)

    def splitEvenly(self, ar, k):
        n = len(ar)
        base, rem = divmod(n, k)
        parts = []
        start = 0
        for i in range(k):
            size = base + (1 if i < rem else 0)
            parts.append(ar[start:start + size])
            start += size
        return parts

    def _run_single(self, name, debug=True):
        with open(f'{scratch}/{name}/bench.json', 'r') as f:
            bench = load(f)
        bench_parameters = BenchParameters(bench)
        rate = bench_parameters.rate[0]
        nodes = bench_parameters.nodes[0]
        clients = bench_parameters.clients
        faults = bench_parameters.faults
        crash = 0 if bench_parameters.byzantine else faults
        with open(f'{scratch}/{name}/nodeParams.json', 'r') as f:
            nodeParams = load(f)
        node_parameters = NodeParameters(nodeParams)
        inMemory = node_parameters.inMemory
        host = check_output("hostname", shell=True).decode().strip()
        localId = int(environ["SLURM_LOCALID"])
        hostnames = check_output('scontrol show hostname $SLURM_JOB_NODELIST', shell=True).decode().strip().split()
        hosts = [socket.gethostbyname(h) for h in hostnames]  # selected_hosts[:n]
        hostIp = hosts[hostnames.index(host)]
        tpn = environ["SLURM_TASKS_PER_NODE"]
        taskCounts = parseTasksPerNode(tpn)
        tasksByHost = dict([(n, t) for n, t in zip(hosts, taskCounts)])
        addresses = []
        i = 0
        idx = -1
        for x in hosts:
            for j in range(tasksByHost[x]):
                if i == nodes:
                    break
                if x == hostIp and j == localId:
                    idx = i
                addresses.append(f'{x}:{6000 + j}')
                i += 1
            else:
                continue
            break
        print(f"host {host} localId {localId} idx {idx}", flush=True)
        if idx == -1:
            return
        if idx < clients: #TODO 1 < clients < nodes
            targets = self.splitEvenly(addresses, clients)[idx]
            if clients == nodes:
                assert len(targets) == 1
                assert targets[0] == addresses[idx]
                assert targets[0] == f'{hostIp}:{6000 + localId}'
        else:
            targets = []
        suffix = idx if tasksByHost[hostIp] > 1 else '*' #clean all, else remove specific
        try:
            self.kill(name, suffix)
            os.makedirs(f'{shm}/{name}', exist_ok=True)
            run(f"apptainer instance start --bind {scratch}:/scratch --bind {shm}:/shm /home/{DAS_USER}/.apptainer/speculor.sif speculor{idx}", shell=True, check=True)
            committee = Committee.load(f'{scratch}/{name}/.committee.json')
            rate_share = ceil(rate / (committee.size() - crash)) if clients == nodes else ceil(rate / clients)  # Take faults into account.
            timeout = node_parameters.timeout_delay
            addr, log_file = f'{hostIp}:{6000 + localId}', join('logs', '' if idx < clients - faults else 'faults', f'client-{idx}.log')
            targetsArg = f'--targets {" ".join(targets)}' if len(targets) else ''
            cmd = f'/root/final-binaries/client {addr} --size {bench_parameters.tx_size} --rate {rate_share} --timeout {timeout} --nodes {" ".join(addresses[: nodes - crash])} {targetsArg}'
            if idx < clients - crash:
                self._background_run(host, cmd, log_file, idx, name)
            key_file, macKeyFile, db, log_file = f'.node-{idx}.json', f'.mac-{idx}.json', f'.db-{idx}', join('logs', '' if idx < nodes - faults else 'faults', f"node-{idx}-{host}-{re.sub(r'[^A-Za-z0-9_.-]', '', committee.names[idx])[:6]}.log")
            v = '-vvvv' if debug else '-vv'
            cmd = f'RUST_BACKTRACE=full /root/final-binaries/node {v} run --keys {f"/scratch/keys/{key_file}"} --mac-keys {f"/scratch/keys/{macKeyFile}"} --committee /scratch/{name}/.committee.json --store {f"/shm/{name}/{db}" if inMemory else f"/scratch/{name}/{db}"} --parameters /scratch/{name}/.parameters.json'
            if idx < nodes - crash:
                self._background_run(host, cmd, log_file, idx, name)
            print('Waiting for the nodes to synchronize...', flush=True)
            sleep(2 * node_parameters.timeout_delay / 1000)
            duration = bench_parameters.duration
            for _ in progress_bar(range(20), prefix=f'Running benchmark ({duration} sec):'):
                sleep(ceil(duration / 20))
            print(datetime.datetime.now(), "kill", idx, host, committee.names[idx], flush=True)
            res = run(
                f"apptainer exec instance://speculor{idx} bash -lc "
                f"'for p in /proc/[0-9]*/comm; do "
                f"if [ \"$(cat \"$p\" 2>/dev/null)\" = \"node\" ]; then "
                f"pid=${{p#/proc/}}; pid=${{pid%/comm}}; kill -TERM \"$pid\"; "
                f"fi; done'",
                shell=True,
                check=False,
            )
            sleep(3)
            self.kill(name, suffix)
        except Exception as e:
            self.kill(name, suffix)
            raise e

if __name__ == "__main__":
    Bench()._run_single(sys.argv[1])