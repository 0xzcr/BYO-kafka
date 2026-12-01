#!/usr/bin/env bash
# Four rounds, each writing 5 messages per partition and then reading every partition back:
#   1. all brokers up
#   2. broker 1 stopped: its partitions must get new leaders, and round 1 must survive
#   3. broker 1 restarted: it rejoins as a follower and catches up on what it missed
#   4. broker 2 stopped: partition 0 is now read from broker 1, which only has the
#      data if the catch-up in round 3 worked
set -euo pipefail
cd "$(dirname "$0")"

docker compose --profile tools build --quiet   # brokers and the demo client share one image
docker compose up -d zookeeper broker1 broker2 broker3
sleep 8   # let the brokers register in ZooKeeper

echo "== round 1: all three brokers up"
docker compose run --rm demo 1

echo "== stopping broker 1"
docker compose stop broker1

echo "== round 2: broker 1 down"
docker compose run --rm demo 2

echo "== round 3: broker 1 back"
docker compose start broker1
sleep 8
docker compose run --rm demo 3

echo "== round 4: broker 2 stopped"
docker compose stop broker2
docker compose run --rm demo 4

echo "== what the brokers logged"
docker compose logs broker1 broker2 broker3 2>&1 | grep -E "New leaders|caught up" | sed 's/^.*INFO: //'
docker compose down -v
