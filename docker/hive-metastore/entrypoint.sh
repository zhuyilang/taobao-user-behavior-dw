#!/usr/bin/env bash
set -euo pipefail

for value in "${POSTGRES_DB:?}" "${POSTGRES_USER:?}" "${POSTGRES_PASSWORD:?}"; do
  if [[ ! "$value" =~ ^[[:alnum:]_.-]+$ ]]; then
    echo "PostgreSQL settings for this lab may contain only letters, numbers, dot, underscore, and hyphen."
    exit 1
  fi
done

template=/tmp/hive-site.xml.template
target=/opt/hive/conf/hive-site.xml
rendered=$(<"$template")
rendered=${rendered//__POSTGRES_DB__/$POSTGRES_DB}
rendered=${rendered//__POSTGRES_USER__/$POSTGRES_USER}
rendered=${rendered//__POSTGRES_PASSWORD__/$POSTGRES_PASSWORD}
temp_file=$(mktemp "${target}.XXXXXX")
printf '%s\n' "$rendered" > "$temp_file"
mv "$temp_file" "$target"

if /opt/hive/bin/schematool -dbType postgres -info >/dev/null 2>&1; then
  export IS_RESUME=true
fi

if (($# == 0)); then
  set -- /entrypoint.sh
fi
exec "$@"
