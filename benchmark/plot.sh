#
#rm -rf plots
#fab plot --nodes=10 --faults=0
#mv plots/cons_latency10.pdf untitled\ folder/
#mv plots/e2e_latency10.pdf untitled\ folder/
#
#rm -rf plots
#fab plot --nodes=20 --faults=0
#mv plots/cons_latency20.pdf untitled\ folder/
#mv plots/e2e_latency20.pdf untitled\ folder/
#
rm -rf plots
fab plot --nodes=46 --faults=0 --scale=linear
mv plots/cons_latency46.pdf untitled\ folder/
mv plots/e2e_latency46.pdf untitled\ folder/
#
#rm -rf plots
#fab plot --nodes=10 --nodes=20 --faults=3 --ticks
#mv plots/cons_latency10,20.pdf untitled\ folder/
#mv plots/e2e_latency10,20.pdf untitled\ folder/