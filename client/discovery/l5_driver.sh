#!/usr/bin/env bash
#
# The L5 driver for the l5-aws harness in aerospike-client-conformance (l5-aws/DRIVER.md there),
# run by client/discovery/l5-aws.manifest as L5_DRIVER once L5_BUILD has compiled the client and its
# tests, copied the driver's classes to target/l5-driver and written the test classpath. Runs
# L5Driver with this script's arguments, on the runner's JDK 21 when it is installed and on JAVA_HOME
# or PATH otherwise.
#
# Usage: client/discovery/l5_driver.sh --seed HOST:PORT --shape pass-through|port-map ...

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CLIENT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
CORRETTO=/usr/lib/jvm/java-21-amazon-corretto
CLASSPATH_FILE="$CLIENT_DIR/target/l5-driver.classpath"
DRIVER_DIR="$CLIENT_DIR/target/l5-driver"

if [ -d "$CORRETTO" ]; then
	JAVA_HOME="$CORRETTO"
fi

for required in "$CLASSPATH_FILE" "$DRIVER_DIR"; do
	if [ ! -e "$required" ]; then
		echo "ERROR: $required not found; run L5_BUILD first" >&2
		exit 1
	fi
done
exec "${JAVA_HOME:+$JAVA_HOME/bin/}java" -cp "$DRIVER_DIR:$CLIENT_DIR/target/classes:$(cat "$CLASSPATH_FILE")" \
	com.aerospike.client.sdk.discovery.L5Driver "$@"
