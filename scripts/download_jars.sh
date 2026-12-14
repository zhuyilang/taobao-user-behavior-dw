#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
MIRROR=${MAVEN_MIRROR:-https://repo.maven.apache.org/maven2}
mkdir -p "$ROOT/spark/jars"

download() {
  local url=$1 target=$2
  if [[ -s "$target" ]]; then
    echo "Using existing $(basename "$target")"
  else
    curl --fail --location --retry 3 --connect-timeout 20 "$url" -o "$target"
  fi
}

download "$MIRROR/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar" \
  "$ROOT/spark/jars/mysql-connector-j-8.0.33.jar"
echo "MySQL JDBC jar is ready. Build the Spark image after downloading it."

