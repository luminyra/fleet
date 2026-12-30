#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
unset FLEET_TEST_ATOLL_URL FLEET_TEST_ATOLL_TOKEN FLEET_TEST_ATOLL_TEMPLATE
password=$(openssl rand -hex 24)
container=$(docker run -d --rm -e POSTGRES_PASSWORD="$password" -p 127.0.0.1::5432 postgres:18-alpine)
trap 'docker rm -f "$container" >/dev/null' EXIT
attempts=0
until docker exec "$container" pg_isready -h 127.0.0.1 -U postgres >/dev/null; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 60 ]; then
        echo "PostgreSQL did not become ready" >&2
        exit 1
    fi
    sleep 1
done
address=$(docker port "$container" 5432/tcp)
export FLEET_TEST_DATABASE_URL="postgres://postgres:$password@$address/postgres?sslmode=disable"
export GOWORK=off
go test -race -count=1 -tags integration -run '^TestPostgres' ./internal/cluster
go test -race -count=1 -tags integration -run '^TestPostgres' ./cmd/fleet
go test -race -count=1 -tags integration -run 'Postgres' ./internal/taskhistory ./internal/adapter/persistence
node "test/cluster.mjs"
