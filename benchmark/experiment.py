import subprocess
import time
import os

env = os.environ.copy()
env["PYTHONWARNINGS"] = "ignore"

subprocess.run("rm -r logs ; mkdir -p logs", shell=True, check=True)
subprocess.run("rm -r .db-* ; rm .*.json ; mkdir -p results", shell=True, check=True)
subprocess.run("rm -f test.json", shell=True, check=True)
subprocess.run("rm -rf logsLocal", shell=True, check=True)
subprocess.run("mkdir logsLocal", shell=True, check=True)
duration = 300
faults = 0
for delay in range(1):
    # if delay != 0:
    #     subprocess.run(f"./delay.sh {delay}", shell=True, check=True)
    for mode in ["opt"]:
        speculor = mode == "opt"
        verify = False if speculor else mode == "True"
        # for committee_size in [4, 7, 10]:
        for committee_size in [7]:
            # for rate in [1000, 10000]:
            for rate in [25000]:
                subprocess.run(f"fab local --nodes={committee_size} --rate={rate} {'--verify' if verify else '--no-verify'} {'--speculor' if speculor else '--no-speculor'} --delay={delay} --duration={duration} --faults={faults}", shell=True, check=True)
                subprocess.run(f"mv logs logsLocal/n{committee_size}-{rate}txs-{verify}-{2*delay}ms-{duration}s", shell=True, check=True)
                time.sleep(2)
    # if delay != 0:
    #     subprocess.run("./delay1.sh", shell=True, check=True)