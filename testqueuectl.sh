#!/usr/bin/env bash
# test_queuectl.sh — Automated functional tests for QueueCTL

set -e
Q=./queuectl.js
NODE=$(which node)

# Reset
rm -f queuectl.db
rm -rf logs
mkdir logs

echo "[1] Enqueue sample jobs"
$NODE $Q enqueue '{"id":"job-ok","command":"bash -c \"echo success\""}'
$NODE $Q enqueue '{"id":"job-fail","command":"bash -c \"exit 1\"","max_retries":2}'
$NODE $Q enqueue '{"id":"job-timeout","command":"bash -c \"sleep 5\"","max_retries":1}'

$NODE $Q config set timeout_sec 2

echo "[2] Start workers"
$NODE $Q worker --start --count 2 &
PID=$!
sleep 8
kill -INT $PID || true
sleep 1

echo "[3] Status and Results"
$NODE $Q status
$NODE $Q dlq:list

echo "[4] Logs:"
ls -l logs

echo "✅ Tests finished"
