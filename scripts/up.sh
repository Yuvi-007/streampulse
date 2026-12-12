#!/usr/bin/env sh
set -e
cd "$(dirname "$0")/.."
# First run on a fresh clone: create .env from the template (never overwrites an existing .env)
[ -f .env ] || cp .env.example .env
docker compose -f infra/docker-compose.yml --profile core --profile stream --profile app up -d --build
