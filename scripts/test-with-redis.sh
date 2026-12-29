#!/bin/sh
# Run all tests by default, or pass Maven arguments such as clean verify.
# For a single test use -Dtest=ReadLoadScopeTest -Dsurefire.failIfNoSpecifiedTests=false test
set -eu

CDPATH='' cd "$(dirname "$0")/.."
for tool in docker mvn; do
    command -v "$tool" >/dev/null 2>&1 || {
        echo "Required command not found: $tool" >&2
        exit 1
    }
done

container_id=''
cleanup() {
    status=$?
    trap - 0
    trap '' HUP INT TERM
    if [ -n "$container_id" ]; then
        docker rm --force --volumes "$container_id" >/dev/null 2>&1 ||
            echo "Could not remove test Redis container $container_id" >&2
    fi
    exit "$status"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Capture the ID before starting so a failed startup can also be cleaned up.
container_id=$(docker create --rm --publish 127.0.0.1::6379 redis:7-alpine \
    redis-server --save '' --appendonly no)
docker start "$container_id" >/dev/null

attempt=0
until [ "$(docker exec "$container_id" timeout 2 redis-cli ping 2>/dev/null)" = PONG ]; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge 30 ]; then
        echo "Redis did not respond to PING after $attempt attempts" >&2
        docker logs --tail 20 "$container_id" >&2 || :
        exit 1
    fi
    sleep 1
done

binding=$(docker port "$container_id" 6379/tcp)
port=${binding#127.0.0.1:}
case "$port" in
    ''|*[!0-9]*)
        echo "Unexpected Redis port binding: $binding" >&2
        exit 1
        ;;
esac
export JETCACHE_REDIS_INTEGRATION=true
export JETCACHE_REDIS_URI="redis://127.0.0.1:$port/0"
export JETCACHE_REDIS_KEY_PREFIX="it:jetcache:$port:$$:"

if [ "$#" -eq 0 ]; then
    set -- test
fi
mvn -f backend/JetCacheEnhancerProject/pom.xml -B -ntp "$@"
