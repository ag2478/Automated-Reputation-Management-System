#!/bin/bash
# Safe automatic start of a Galera node at boot. Never forces a bootstrap.
ME=$(hostname)
NODES="jxo-dev ag2478-test aks55-dev"
case "$ME" in jxo-dev) WAIT=30 ;; *) WAIT=180 ;; esac
peer_up() {
  for h in $NODES; do
    [ "$h" = "$ME" ] && continue
    timeout 2 bash -c "</dev/tcp/$h/4567" 2>/dev/null && return 0
  done
  return 1
}
end=$((SECONDS + WAIT))
while [ $SECONDS -lt $end ]; do
  peer_up && break
  sleep 5
done
exec /usr/local/sbin/galera_start.sh
