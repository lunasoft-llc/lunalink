#!/bin/sh
# Runs Toxiproxy between each node and the master, drops every link for CUT_FOR seconds after CUT_AFTER
# seconds, restores it, and exits once the master has stopped.
set -eu

CUT_AFTER="${CUT_AFTER:-4}"
CUT_FOR="${CUT_FOR:-5}"
MASTER="${MASTER:-master:7788}"
# Space-separated name=listen-port pairs, one per node.
LINKS="${LINKS:-node-1=17001 node-2=17002}"

toxiproxy -host=0.0.0.0 >/dev/null 2>&1 &
until toxiproxy-cli list >/dev/null 2>&1; do sleep 0.1; done

names=""
for link in $LINKS; do
  name="${link%%=*}"
  port="${link#*=}"
  toxiproxy-cli create --listen "0.0.0.0:${port}" --upstream "$MASTER" "$name" >/dev/null
  names="$names $name"
done
echo "toxiproxy ready:$names -> $MASTER"

sleep "$CUT_AFTER"
for name in $names; do toxiproxy-cli toggle "$name" >/dev/null; done
printf '\033[31m%s\033[0m\n' ">>> NETWORK DOWN: links from$names to the master are cut for ${CUT_FOR}s"

sleep "$CUT_FOR"
for name in $names; do toxiproxy-cli toggle "$name" >/dev/null; done
printf '\033[32m%s\033[0m\n' ">>> NETWORK UP: links restored"

# Keep proxying until the master has finished and stopped listening.
host="${MASTER%%:*}"
port="${MASTER##*:}"
while nc -z -w 1 "$host" "$port" 2>/dev/null; do sleep 1; done
