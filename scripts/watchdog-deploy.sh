# Functions sourced by watchdog.sh only while a planned dashboard restart
# is pending. The systemd oneshot is the sole writer of the receipts below.

write_deploy_receipt() {
    local path="$1" value="$2"
    printf '%s\n' "$value" > "$path.tmp" && mv -f -- "$path.tmp" "$path"
}

deploy_ready() {
    local current changes
    [[ "$observed" == healthy && "$observed_invocation" =~ ^[0-9a-f]{32}$ &&
       "$observed_invocation" != "$old_invocation" ]] || return 1
    changes=$(curl -fs --max-time 3 "${HEALTH_URL%/state}/changes") || return 1
    # Tie the two HTTP samples to the same systemd process, including when
    # the operator restarts the same revision or an automatic restart races us.
    current=$(systemctl show -p InvocationID --value "$SERVICE" 2>/dev/null)
    [[ "$current" == "$observed_invocation" ]] || return 1
    python3 -c '
import json, sys
changes = json.loads(sys.argv[1])
state = json.load(sys.stdin)
target, now_ms = sys.argv[2], int(sys.argv[3])
height, seen = state.get("last_block"), state.get("last_block_seen_ms")
count = state.get("blocks_seen")  # Process-local; excludes restored historical blocks.
ready = (changes.get("head") == changes.get("running", {}).get("commit") == target
         and changes.get("restart_pending") is False
         and type(height) is int and height > 0 and type(count) is int and count > 0
         and type(seen) is int and 0 <= now_ms - seen <= 30_000)
sys.exit(not ready)' "$changes" "$target" "$(date +%s%3N)" <<< "$http_body" 2>/dev/null
}

deploy_notice() {
    local stage="$1" text="$2"
    if send_telegram "$text"; then
        echo "deploy=$stage target=$target telegram=accepted"
        return 0
    fi
    echo "deploy=$stage target=$target telegram=failed"
    return 1
}

observe_deploy() {
    local marker old_invocation target expires now result
    local started_file="$deploy_file-started" verified_file="$deploy_file-verified"
    local result_file="$deploy_file-result"
    marker=$(cat -- "$deploy_file") || return
    read -r old_invocation target expires <<< "$marker"
    now=$(date +%s)
    # The helper publishes exactly this single-line record via an atomic link.
    # Bad input, including a deadline in the far future, cannot mute the timer.
    if [[ ! "$old_invocation" =~ ^[0-9a-f]{32}$ || ! "$target" =~ ^[0-9a-f]{4,64}$ ||
          ! "$expires" =~ ^[1-9][0-9]{9}$ || "$marker" != "$old_invocation $target $expires" ]] ||
          (( expires > now + 120 )); then
        echo "deploy=invalid; ignoring and removing invalid marker"
        rm -f -- "$deploy_file"
        return
    fi
    result=$(cat -- "$result_file" 2>/dev/null)
    if [[ "$result" == "$marker complete" || "$result" == "$marker failed" ]]; then
        # The last invocation may have exited after persisting the result.
        rm -f -- "$started_file" "$verified_file" "$deploy_file"
        return
    fi

    local verified=false started=false
    [[ "$(cat -- "$verified_file" 2>/dev/null)" == "$marker" ]] && verified=true
    [[ "$(cat -- "$started_file" 2>/dev/null)" == "$marker" ]] && started=true
    if (( now < expires )) && [[ "$verified" == false ]]; then
        if [[ "$prev_state" == healthy && -n "$unavailable_reason" &&
              "$degraded_reason" == "$unavailable_reason" ]]; then
            suppress_downtime=true
        elif deploy_ready; then
            write_deploy_receipt "$verified_file" "$marker" || return
            verified=true
            echo "deploy=verified target=$target"
        fi
    fi

    # Telegram can be unavailable while the upgrade itself succeeds. Retry
    # delivery on following ticks without muting subsequent health failures.
    if [[ "$started" == false ]] && (( now < expires )); then
        if deploy_notice start "Monad OPS deployment started ($target)."; then
            write_deploy_receipt "$started_file" "$marker" || return
            started=true
        fi
    fi
    if [[ "$verified" == true ]]; then
        if [[ "$started" == true ]] || (( now >= expires )); then
            if ! deploy_notice complete "Monad OPS deployment complete ($target). Block ingestion verified."; then
                (( now >= expires )) || return
            fi
        else
            return
        fi
        result=complete
    elif (( now >= expires )); then
        deploy_notice failed "Monad OPS deployment ($target) was not confirmed before the deadline. Check the service."
        result=failed
    else
        return
    fi
    write_deploy_receipt "$result_file" "$marker $result" || return
    rm -f -- "$started_file" "$verified_file" "$deploy_file"
}
