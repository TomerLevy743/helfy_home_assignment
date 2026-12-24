#!/usr/bin/env bash
set -euo pipefail

volume_name="helfy_home_assignment_mysql-data"

if ! docker volume inspect "$volume_name" >/dev/null 2>&1; then
  echo "Docker volume $volume_name does not exist" >&2
  exit 1
fi

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_dir"

docker compose down

docker volume rm "$volume_name"
printf 'Removed Docker volume %s. Other Docker volumes were preserved.\n' "$volume_name"
