mkdir images
limactl shell apptainer -- mkdir -p ~/cargo-registry ~/cargo-target
#limactl shell apptainer -- apptainer build images/speculor-toolchain.sif "$PWD/toolchain.def"
#limactl shell apptainer -- apptainer build images/pure.sif "$PWD/pure.def"
limactl shell apptainer -- apptainer build --bind ~/cargo-registry:/cargo-cache --bind ~/cargo-target:/target-cache /tmp/lima/speculor.sif "$PWD/speculor.def"
scp /tmp/lima/speculor.sif "$1@fs0.das5.cs.vu.nl:~/.apptainer"
rm /tmp/lima/speculor.sif
echo "uploaded to cluster"
limactl stop apptainer
date