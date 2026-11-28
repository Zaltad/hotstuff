sudo pfctl -E
(cat /etc/pf.conf && echo "dummynet-anchor \"mop\"" && echo "anchor \"mop\"") | sudo pfctl -f -

cat <<'EOF' | sudo pfctl -a mop -f -
dummynet in all pipe 1
dummynet out all pipe 2
EOF

sudo dnctl pipe 1 config delay $1
sudo dnctl pipe 2 config delay $1

#echo $'dummynet in all pipe 1' | sudo pfctl -a mop -f -
#echo $'dummynet out all pipe 2' | sudo pfctl -a mop -f -