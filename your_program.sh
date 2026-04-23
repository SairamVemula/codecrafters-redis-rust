#!/usr/bin/env bash

set -euo pipefail

# Start Rust server
cargo run > server.log 2>&1 &
SERVER_PID=$!

# Ensure cleanup on exit
trap "kill $SERVER_PID 2>/dev/null || true" EXIT

# Give server time to boot
sleep 1

echo "[test] BLPOP timeout test"
OUT=$(redis-cli BLPOP mango 0.3)

if [[ "$OUT" == "" ]]; then
  echo "❌ Expected nil reply, got empty"
else
  echo "✔ BLPOP timeout behaved (got: $OUT)"
fi

echo "[test] Concurrent BLPOP + RPUSH"

# Start blocking client
redis-cli BLPOP mango 0.3 > client1.log &
CLIENT1_PID=$!

# Let it block
sleep 0.1

# Push value
redis-cli RPUSH mango pear > client2.log

# Wait for unblock
wait $CLIENT1_PID

echo "✔ Concurrent test done"

echo "---- client1.log ----"
cat client1.log

echo "---- server.log ----"
cat server.log