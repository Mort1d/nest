#!/bin/bash
# Starts a fresh broker with its defaults and runs each app twice
set -u
docker rm -f kafka >/dev/null 2>&1
docker run -d --name kafka -p 9092:9092 "apache/kafka:$KAFKA" >/dev/null
for i in $(seq 1 60); do docker logs kafka 2>&1 | grep -q "Kafka Server started" && break; sleep 1; done
sleep 2
report() { echo "$1" | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"; echo >> "${GITHUB_STEP_SUMMARY:-/dev/null}"; }
for file in app.ts client.ts; do
  for run in 1 2; do
    timeout 90 node --import @swc-node/register/esm-register "$file" > out.log 2>&1
    code=$?
    line=$(sed 's/\x1b\[[0-9;]*m//g' out.log | grep -oE '^(listening|connected|KafkaJSProtocolError.*)$' | head -1)
    report "kafka $KAFKA, $LABEL, $file, start $run: exit $code, $line"
    [ -n "$line" ] || cat out.log
  done
done
report "kafka $KAFKA, $LABEL, $(timeout 170 node --import @swc-node/register/esm-register series.ts 2>&1 | tail -1)"
