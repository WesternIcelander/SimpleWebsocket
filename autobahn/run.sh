#!/bin/bash
# Runs the Autobahn WebSocket test suite (https://github.com/crossbario/autobahn-testsuite) against SimpleWebsocket,
# as a server and as a client, in four modes: blocking, nonblocking, and both again compressing what they send.
# Needs Docker. Takes a few minutes; under x86 emulation on Apple Silicon, sections 12 and 13 (compression) are the
# slow part.
#
# Usage: autobahn/run.sh [--quick]
#   --quick  skip sections 9 (large messages and throughput), 12 and 13 (compression)
#
# Reports go to autobahn/reports/{servers,clients}-<mode>/index.html. The script exits with 1 if any case FAILED.
# Sections 12 and 13 only run for the -deflate modes: compression is negotiated either way, and those modes cover
# both directions.
set -u
cd "$(dirname "$0")/.."
ROOT=$(pwd)
DIR=$ROOT/autobahn
IMAGE=crossbario/autobahn-testsuite
QUICK=0
[ "${1:-}" = "--quick" ] && QUICK=1

mvn -q test-compile dependency:build-classpath -Dmdep.outputFile=target/autobahn-classpath.txt -Dmdep.includeScope=test || exit 1
CP=target/classes:target/test-classes:$(cat target/autobahn-classpath.txt)

rm -rf "$DIR/reports" "$DIR/config"
mkdir -p "$DIR/reports" "$DIR/config"
SERVER_PORT=9002
java -cp "$CP" io.siggi.simplewebsocket.autobahn.AutobahnServer $SERVER_PORT > "$DIR/reports/server.log" 2>&1 &
SERVER_PID=$!
trap 'kill $SERVER_PID 2>/dev/null; docker ps -q --filter name=simplewebsocket-autobahn- | xargs docker rm -f >/dev/null 2>&1' EXIT
sleep 2

AGENTS="blocking nonblocking blocking-deflate nonblocking-deflate"
PIDS=""
i=0
for agent in $AGENTS; do
  i=$((i + 1))
  port=$((9010 + i))
  if [ $QUICK = 1 ]; then exclude='["9.*","12.*","13.*"]'
  elif [ "${agent%-deflate}" = "$agent" ]; then exclude='["12.*","13.*"]'
  else exclude='[]'; fi
  cat > "$DIR/config/servers-$agent.json" <<EOF
{"outdir": "/reports/servers-$agent", "cases": ["*"], "exclude-cases": $exclude, "exclude-agent-cases": {},
 "servers": [{"agent": "SimpleWebsocket-$agent", "url": "ws://host.docker.internal:$SERVER_PORT/$agent"}]}
EOF
  cat > "$DIR/config/clients-$agent.json" <<EOF
{"url": "ws://127.0.0.1:$port", "outdir": "/reports/clients-$agent", "cases": ["*"], "exclude-cases": $exclude,
 "exclude-agent-cases": {}}
EOF
  # Each mode gets its own containers, so they run in parallel and one connection timeout can't stop the others.
  docker run --rm --name simplewebsocket-autobahn-fc-$agent --add-host=host.docker.internal:host-gateway \
    -v "$DIR/config:/config" -v "$DIR/reports:/reports" $IMAGE \
    wstest -m fuzzingclient -s /config/servers-$agent.json > "$DIR/reports/fuzzingclient-$agent.log" 2>&1 &
  PIDS="$PIDS $!"
  docker run --rm --name simplewebsocket-autobahn-fs-$agent -p $port:$port \
    -v "$DIR/config:/config" -v "$DIR/reports:/reports" $IMAGE \
    wstest -m fuzzingserver -s /config/clients-$agent.json > "$DIR/reports/fuzzingserver-$agent.log" 2>&1 &
  ( for t in $(seq 1 60); do nc -z 127.0.0.1 $port 2>/dev/null && break; sleep 1; done; sleep 2
    java -cp "$CP" io.siggi.simplewebsocket.autobahn.AutobahnClient ws://127.0.0.1:$port $agent \
      > "$DIR/reports/client-$agent.log" 2>&1
    docker stop simplewebsocket-autobahn-fs-$agent >/dev/null 2>&1 ) &
  PIDS="$PIDS $!"
done
wait $PIDS

python3 - "$DIR/reports" $AGENTS <<'EOF'
import json, os, sys
from collections import Counter
reports, agents = sys.argv[1], sys.argv[2:]
failed = False
for side in ("servers", "clients"):
    for agent in agents:
        path = os.path.join(reports, "%s-%s" % (side, agent), "index.json")
        if not os.path.exists(path):
            print("%-7s %-20s no report" % (side, agent)); failed = True; continue
        cases = list(json.load(open(path)).values())[0]
        behavior = Counter(c["behavior"] for c in cases.values())
        close = Counter(c["behaviorClose"] for c in cases.values())
        print("%-7s %-20s %3d cases  %s  close: %s" % (side, agent, len(cases), dict(behavior), dict(close)))
        for case_id, c in sorted(cases.items(), key=lambda kv: [int(p) for p in kv[0].split(".")]):
            if "FAILED" in (c["behavior"], c["behaviorClose"]) or c["behaviorClose"] == "UNCLEAN":
                failed = True
                print("    %s %s %s" % (case_id, c["behavior"], c["behaviorClose"]))
for log in sorted(os.listdir(reports)):
    if log.startswith("fuzzingclient-"):
        for line in open(os.path.join(reports, log)):
            if "failed" in line:
                print("  note (%s): %s" % (log, line.strip()))
sys.exit(1 if failed else 0)
EOF
