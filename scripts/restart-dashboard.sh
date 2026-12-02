#!/usr/bin/env bash
# Mark one intentional dashboard restart for the independent watchdog.
set -euo pipefail

fail() { echo "Dashboard restart: $*" >&2; exit 1; }

(( $# == 0 )) || fail "run without arguments from the deployed checkout."
service=monad-ops.service
runtime_dir=${RUNTIME_DIRECTORY:-/run/monad-ops-watchdog}
marker="$runtime_dir/deploy"
result_file="$runtime_dir/deploy-result"
window_sec=120

systemctl is-active --quiet monad-ops-watchdog.timer || fail "watchdog timer is inactive."
[[ -d $runtime_dir && -w $runtime_dir ]] || fail "run as the watchdog user with access to $runtime_dir."
# Lock the directory so concurrent callers use the same inode, including
# when one caller is root and another is the watchdog service user.
exec 9<"$runtime_dir"
flock -n 9 || fail "another planned restart is running."
[[ ! -e $marker ]] || fail "the watchdog is still handling an earlier restart."

repo_dir=$(cd -- "$(dirname -- "$(readlink -f -- "$0")")/.." && pwd)
previous=$(systemctl show -p InvocationID --value "$service")
[[ $previous =~ ^[0-9a-f]{32}$ && ! $previous =~ ^0+$ ]] || fail "no running dashboard invocation."
target=$(git -C "$repo_dir" rev-parse --short HEAD)
[[ $target =~ ^[0-9a-f]{4,64}$ ]] || fail "unrecognised checkout commit."
start_seconds=$SECONDS
expires=$(( $(date +%s) + window_sec ))
request="$previous $target $expires"
if [[ -r $result_file && $(<"$result_file") == "$request "* ]]; then
    fail "a result already exists for this request; retry in one second."
fi
temporary=$(mktemp "$runtime_dir/.deploy.XXXXXXXX")
trap 'rm -f -- "$temporary"' EXIT
printf '%s\n' "$request" > "$temporary"
chmod 0644 "$temporary"
ln -T -- "$temporary" "$marker" || fail "could not publish the planned restart."

echo "Restarting Monad OPS at $target."
timeout "$window_sec" sudo -n systemctl restart "$service" ||
    fail "systemctl restart failed; the watchdog will check the service."

# Let the next timer tick report the outcome even if the service used the
# full window. Ignore results left behind by any previous invocation.
while (( SECONDS - start_seconds < window_sec + 30 )); do
    if [[ -r $result_file ]]; then
        outcome=$(<"$result_file")
        case $outcome in
            "$request complete") echo "Monad OPS $target is ready."; exit 0 ;;
            "$request failed") fail "the watchdog could not confirm a healthy deployment." ;;
        esac
    fi
    sleep 1
done
fail "timed out waiting for watchdog confirmation of $target."
