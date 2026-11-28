from subprocess import run, CalledProcessError
import json
import time
import os
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv
from pathlib import Path
import re

load_dotenv()
DAS_USER = os.getenv("DAS_USER")
ALLOWED_PENDING_USERS = {DAS_USER}

env = os.environ.copy()
env["PYTHONWARNINGS"] = "ignore"
cluster = f"{DAS_USER}@fs0.das5.cs.vu.nl"
scratch = f"/var/scratch/{DAS_USER}"
home = f"/home/{DAS_USER}"
rmAfter = True

def sshRun(remoteCmd, check=True):
    for attempt in range(5):
        try:
            return run(["ssh", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", cluster, remoteCmd], capture_output=True, text=True, check=check)
        except CalledProcessError as e:
            if e.returncode == 255 and attempt < 4:
                time.sleep(5)
                continue
            raise

def getJobStateScontrol(jobId):
    res = sshRun(f'scontrol show job {jobId}', check=False)
    if res.returncode != 0 or not res.stdout:
        return None, None
    statem = re.search(r"JobState=(\S+)", res.stdout)
    exitm = re.search(r"ExitCode=(\S+)", res.stdout)
    return statem.group(1) if statem else None, exitm.group(1) if exitm else None

def waitForClusterIdle(pollInterval=15):
    while True:
        res = sshRun('squeue --noheader --states=PENDING,RUNNING --format=\'%u\'')
        otherPending = [u.strip() for u in res.stdout.splitlines() if u.strip() and u.strip() not in ALLOWED_PENDING_USERS]
        if not otherPending:
            return
        print(f"{len(otherPending)} pending {set(otherPending)}")
        time.sleep(pollInterval)

def waitForJobCompletion(jobId, jobName, statusFile, pollInterval=15):
    while True:
        res = sshRun(f'squeue --user {DAS_USER} --noheader --format=\'%i %j %T\'', check=False,)
        if res.returncode == 0:
            active = [line for line in res.stdout.splitlines() if line.strip() and (line.split()[0] == str(jobId) or line.split()[1] == jobName)]
            if not active:
                break
        time.sleep(pollInterval)
    state, exit_code = getJobStateScontrol(jobId)
    if state is not None:
        print(f"Job {jobId} ({jobName}) finished: JobState={state}, ExitCode={exit_code}")
        if state != "COMPLETED" or exit_code != "0:0":
            return False
    res = sshRun(f'cat {statusFile} 2>/dev/null', check=False)
    code = res.stdout.strip()
    if code == "0":
        return True
    print(f"Job {jobId} ({jobName}) missing clean exit sentinel (got: {code!r}).")
    return False

def submitAndWait(name, nodes, tasks, exclude, nodeList):
    statusFile = f"{scratch}/{name}/.exit_slurm"
    maxRetries = 3
    pollInterval = 15
    for attempt in range(1, maxRetries + 1):
        jobName = f"spec{attempt}"
        waitForClusterIdle(pollInterval)
        sshRun(f'rm -f {statusFile}', check=False)
        excludeFlag = "--exclude=node035,node059,node061,node010,node015,node021,node044" if exclude else ""
        nodelistFlag = f"--nodelist=" if nodeList else ""
        cmd = (
            f"sbatch --parsable --no-requeue --job-name={jobName} "
            f"--nodes={nodes} --exclusive --ntasks-per-node={tasks} --cpus-per-task={32 // tasks} "
            f"--time=00:15:00 {excludeFlag} {nodelistFlag} "
            f"--wrap='python3 slurm.py {name}; echo $? > {statusFile}'"
        )
        jobId = sshRun(cmd).stdout.strip().split(";")[0]
        print(f"[Attempt {attempt}/{maxRetries}] Submitted {jobName} (jobId={jobId})")
        if waitForJobCompletion(jobId, jobName, statusFile, pollInterval):
            return jobId
        print(f"Job {jobId} ({jobName}) did not complete cleanly.")
        if attempt < maxRetries:
            print("Cleaning up partial artifacts before retry...")
            sshRun(f'rm -rf {scratch}/{name}/logs', check=False)
            time.sleep(10)
    raise RuntimeError(f"Job for {name} failed after {maxRetries} attempts.")

def waitForQueue(pollInterval, jobId=None):
    while True:
        if jobId:
            result = run(f'ssh {cluster} "squeue --job {jobId} --noheader --format=%T"', shell=True, capture_output=True, text=True, check=True)
            if not result.stdout.strip():
                return
        else:
            result = run(f'ssh {cluster} "squeue --user {DAS_USER} --noheader --format=\'%i %j %T\'"', shell=True, capture_output=True, text=True, check=True)
            jobs = [l for l in result.stdout.strip().splitlines() if l]
            if not jobs:
                return
        time.sleep(pollInterval)

def processRun(folder, name):
    print("process", folder)
    jobId = run(f"ssh {cluster} 'sbatch --parsable --job-name=specRes --nodes=1 --exclusive --ntasks-per-node=1 --cpus-per-task=32 --time=00:15:00 --wrap=\"python3 processJob.py {name}\"'",
        shell=True, capture_output=True, text=True, check=True).stdout.strip().split(";")[0]
    waitForQueue(15, jobId)
    run(f"mkdir {folder}/ ; scp -r {cluster}:{scratch}/{name}/results/ {folder}/results/", shell=True, check=True)
    run((
        f"for file in $(ls {folder}/results/); do "
        f"  cat {folder}/results/$file >> {folder}/../../results/$file ; "
        f"done"
    ), shell=True, check=True)
    run((
        f"for file in $(ssh {cluster} \"ls {scratch}/{name}/ | grep '.out$'\"); do "
        f"  scp {cluster}:{home}/$file {folder}/ ; "
        f"done"
    ), shell=True, check=True)
    run(f"scp {cluster}:{scratch}/{name}/logs/test.json {folder}/ || true", shell=True, check=True)
    run(f"scp {cluster}:{scratch}/{name}/lat.json {folder}/ || true", shell=True, check=True)
    run(f"scp {cluster}:{home}/slurm-{jobId}.out {folder}/", shell=True, check=True)
    run(f"cp bench.json nodeParams.json {folder}/", shell=True, check=True)
    folder = f"{scratch}/{name}/logs"
    print(run(f"ssh {cluster} 'python3 checker.py {folder}'", shell=True, capture_output=True, text=True, check=True).stdout)
    print(f"\033[91m{name}\033[0m")
    os.system("afplay /System/Library/Sounds/Glass.aiff")
    if rmAfter:
        run(f"ssh {cluster} 'rm -rf {scratch}/{name}/'", shell=True, text=True, check=True)

def raiseIfAnyFailed(pending):
    for fut in list(pending):
        if fut.done():
            pending.remove(fut)
            fut.result()

#time.busy=\d{2,3}((\.\d+ms)|(ms))
#time.idle=\d{1}((\.\d+s)|(s))
def main():
    pool = ThreadPoolExecutor(max_workers=1)
    pending = []
    i = 0
    mempool = True
    inMemory, nodeList, exclude, blockStore = True, "", False, True
    vrfThreads = 2
    bulkVerify = False
    oneAhead = True
    single = True
    grace = True
    faults, byzantine, duration = 0, False, 300
    maxBatchDelay, delay = 100, 0.0 #10
    for idx in range(3):
        # for (committee_size, rate) in [(46, 100_000), (48, 100_000)]:
        for (committee_size, rate) in [(46, 100_000)#(46, 200_000), (46, 190_000), (46, 180_000), (46, 140_000), (46, 100_000), (46, 50_000), (46, 80000), (46, 70000), (46, 90000),
        #                                # (20, 140_000), (20, 100_000), (20, 130000), (20, 135000), (20, 80000),
        #                                #(10, 120_000), (10, 85_000), (10, 100000), (10, 110000), (10, 90000)
        ]:
        # for (committee_size, rate) in [(20, 100_000), (10, 60_000)]: #f3
            for mode in ["False", "opt", "True"]:
                assert(not nodeList or (len(nodeList.split(',')) + 1 == committee_size))
                speculor = mode == "opt"
                verify = False if speculor else mode == "True"
                raiseIfAnyFailed(pending)
                name = f"n{committee_size}-{rate}txs-{mode}-{faults}f{'B' if byzantine else ''}{str(delay) if delay > 0.0 else ''}-{idx}"
                folder = str(Path(__file__).resolve().parent.parent / "logs" / name)
                if os.path.isdir(folder):
                    print(f"{name} exists, skipping")
                    continue
                else:
                    print("manager", folder)

                with open("nodeParams.json", "r") as f:
                    data = json.load(f)
                data["consensus"]["verify"] = verify
                data["consensus"]["mempool"] = mempool
                data["consensus"]["speculor"] = speculor
                data["consensus"]["inmemory"] = inMemory
                data["consensus"]["vrf_threads"] = vrfThreads
                data["consensus"]["bulk_verify"] = bulkVerify
                data["consensus"]["block_store"] = blockStore
                data["consensus"]["grace"] = grace
                data["consensus"]["one_ahead"] = oneAhead
                data["consensus"]["single"] = single
                data["mempool"]["verify"] = verify
                data["mempool"]["mempool"] = mempool
                data["mempool"]["grace"] = grace
                data["mempool"]["sync_retry_nodes"] = 3
                data["mempool"]["max_batch_delay"] = maxBatchDelay
                data["mempool"]["delay"] = delay
                with open("nodeParams.json", "w") as f:
                    json.dump(data, f, indent=2)
                with open("bench.json", "r") as f:
                    data = json.load(f)
                data["nodes"] = [committee_size]
                data["clients"] = committee_size
                data["tx_size"] = 512
                data["duration"] = duration
                data["rate"] = [rate]
                data["faults"] = faults
                data["byzantine"] = byzantine
                with open("bench.json", "w") as f:
                    json.dump(data, f, indent=2)
                nodes = min(committee_size, 49)
                tasks = (committee_size + nodes - 1) // nodes
                run(f"scp slurm.py single.py committee.py processJob.py ../benchmark/logs.py ../checker.py {cluster}:~/", shell=True, check=True)
                run(f"scp bench.json nodeParams.json {cluster}:{scratch}/{name}/", shell=True, check=True)
                jobId = submitAndWait(name, nodes, tasks, exclude, nodeList)
                print("jobId", jobId)

                fut = pool.submit(processRun, folder, name)
                pending.append(fut)
                i += 1
                if i % 3 == 0:
                    for j in range(2):
                        os.system("afplay /System/Library/Sounds/Submarine.aiff")
                    run(f"ssh {cluster} 'rm -rf ~/.apptainer/instances/app/* ~/.apptainer/instances/logs/*'", shell=True, text=True, check=True)
                    print(run(f"ssh {cluster} 'du -sh /home/{DAS_USER}/.vscode-server'", shell=True, capture_output=True, text=True, check=True).stdout.strip())
                    if not rmAfter:
                        input("Enter")
    for fut in pending:
        fut.result()
    pool.shutdown(wait=True)

if __name__ == "__main__":
    main()