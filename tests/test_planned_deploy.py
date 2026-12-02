"""Exercise the dashboard restart and watchdog against fake systemd, HTTP and Telegram."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
OLD = "a" * 32
NEW = "b" * 32
TARGET = "abc1234"
NOW = 2_000_000_000


@pytest.fixture
def host(tmp_path):
    def command(name, body):
        path = tmp_path / name
        path.write_text("#!/bin/bash\nset -eu\n" + body)
        path.chmod(0o700)

    runtime = tmp_path / "run"
    runtime.mkdir()
    command("date", 'exec /bin/date -d "@$NOW" "$@"\n')
    command("curl", r'''
case " $* " in
    *' --config - '*)
        cat >/dev/null
        for arg in "$@"; do
            if [[ "$arg" = text=* ]]; then printf '%s\0' "$arg" >> "$RUNTIME_DIRECTORY/messages"; fi
        done
        printf '{"ok":%s}\n' "${TELEGRAM_OK:-true}";;
    *'/api/state'*)
        [[ "$HTTP" == 200 ]] || exit 7
        printf '{"last_block":%s,"last_block_seen_ms":%s,"blocks_seen":%s}' \
            "$BLOCK" "$SEEN" "$COUNT"
        [[ " $* " != *' -w '* ]] || printf '\n200';;
    *'/api/changes'*)
        printf '{"running":{"commit":"%s"},"head":"%s","restart_pending":false}' \
            "$RUNNING" "$TARGET"
        [[ " $* " != *' -w '* ]] || printf '\n200';;
    *'eth_blockNumber'*) printf '{"result":"0x9000"}';;
    *) exit 99;;
esac
''')
    command("systemctl", r'''
case " $* " in
    *' is-active '*) [[ "$TIMER" == active ]];;
    *' InvocationID '*) echo "$INVOCATION";;
    *' ActiveState '*) echo active;;
    *' SubState '*) echo running;;
    *' MemoryCurrent '*) echo "$MEMORY";;
    *' MemoryMax '*) echo 100;;
    *' ControlGroup '*) echo;;
    *) exit 99;;
esac
''')
    command("sudo", r'''
[[ " $* " == *' systemctl restart monad-ops.service '* ]] || exit 99
cat "$RUNTIME_DIRECTORY/deploy" > "$RUNTIME_DIRECTORY/restart-called"
if [[ "$RESULT" == complete ]]; then
    INVOCATION="$NEW_INVOCATION" bash "$WATCHDOG"
else
    NOW=$(( NOW + 121 )) HTTP=000 bash "$WATCHDOG"
fi
''')
    command("git", '[[ " $* " == *" rev-parse "* ]] && echo "$TARGET"\n')
    env = dict(PATH=f"{tmp_path}:/usr/bin:/bin", RUNTIME_DIRECTORY=str(runtime),
               NOW=str(NOW), BLOCK="1234", SEEN=str(NOW * 1000), COUNT="1", HTTP="200",
               INVOCATION=OLD, MEMORY="10", TARGET=TARGET, RUNNING=TARGET, RESULT="complete",
               TIMER="active", NEW_INVOCATION=NEW, WATCHDOG=str(SCRIPTS / "watchdog.sh"),
               TG_BOT_TOKEN="100:synthetic", TG_CHAT_ID="123", TG_TOPIC_ID="45")
    return runtime, env


def run(script, env, **changes):
    return subprocess.run(["bash", str(SCRIPTS / script)], env=env | changes,
                          capture_output=True, text=True, timeout=7)


def tick(env, **changes):
    result = run("watchdog.sh", env, **changes)
    assert result.returncode == 0, (result.stdout, result.stderr)


def messages(runtime):
    path = runtime / "messages"
    return path.read_text().lower().split("\0")[:-1] if path.exists() else []


def mark(runtime):
    marker = f"{OLD} {TARGET} {NOW + 120}"
    (runtime / "deploy").write_text(marker + "\n")
    return marker


@pytest.mark.parametrize("failed_polls", [0, 3])
def test_planned_restart_only_announces_start_and_verified_completion(host, failed_polls):
    runtime, env = host
    marker = mark(runtime)
    for _ in range(failed_polls):
        tick(env, HTTP="000")
    for _ in range(3):
        tick(env, INVOCATION=NEW)
    assert (runtime / "deploy-result").read_text().strip() == f"{marker} complete"
    assert not (runtime / "deploy").exists()
    sent = messages(runtime)
    assert len(sent) == 2
    assert "start" in sent[0] and "complete" in sent[1]
    assert all(TARGET in text and "unhealthy" not in text and "code " not in text for text in sent)


@pytest.mark.parametrize("observed", [
    {"INVOCATION": OLD}, {"INVOCATION": NEW, "RUNNING": "def5678"},
    {"INVOCATION": NEW, "BLOCK": "null", "SEEN": "null"},
    {"INVOCATION": NEW, "COUNT": "0"},
    {"INVOCATION": NEW, "SEEN": str((NOW - 90) * 1000)},
])
def test_unverified_restart_expires_and_monitoring_resumes(host, observed):
    runtime, env = host
    marker = mark(runtime)
    tick(env, **observed)
    assert not (runtime / "deploy-result").exists()
    tick(env, NOW=str(NOW + 121), **observed)
    assert (runtime / "deploy-result").read_text().strip() == f"{marker} failed"
    assert not (runtime / "deploy").exists()
    for _ in range(3):
        tick(env, NOW=str(NOW + 125), HTTP="000")
    sent = messages(runtime)
    assert all("complete" not in s for s in sent)
    assert any("unhealthy" in s for s in sent)


def test_real_watchdog_incident_survives_deploy(host):
    runtime, env = host
    for _ in range(3):
        tick(env, MEMORY="95", NOW=str(NOW - 400))
    mark(runtime)
    tick(env, MEMORY="95")
    sent = messages(runtime)
    assert "unhealthy" in sent[0] and "memory" in sent[0]
    assert any("still unhealthy" in s for s in sent)
    assert all("recovered" not in s for s in sent)


def test_unplanned_api_outage_alerts_and_recovers_once(host):
    runtime, env = host
    for code in ("000", "000", "000", "000", "200", "200", "200", "200"):
        tick(env, HTTP=code)
    sent = messages(runtime)
    assert len(sent) == 2 and "unhealthy" in sent[0] and "recovered" in sent[1]


def test_bot_api_rejection_does_not_turn_verified_deploy_into_service_failure(host):
    runtime, env = host
    marker = mark(runtime)
    tick(env, TELEGRAM_OK="false", INVOCATION=NEW)
    assert not (runtime / "deploy-result").exists()
    tick(env, TELEGRAM_OK="false", INVOCATION=NEW, NOW=str(NOW + 121))
    assert (runtime / "deploy-result").read_text().strip() == f"{marker} complete"
    assert not (runtime / "deploy").exists()
    assert all("not confirmed" not in msg and "unhealthy" not in msg for msg in messages(runtime))


@pytest.mark.parametrize("result,success", [("complete", True), ("failed", False)])
def test_restart_wrapper_waits_for_matching_outcome(host, result, success):
    runtime, env = host
    finished = run("restart-dashboard.sh", env, RESULT=result)
    assert (finished.returncode == 0) == success, (finished.stdout, finished.stderr)
    assert (runtime / "restart-called").read_text().strip() == f"{OLD} {TARGET} {NOW + 120}"


@pytest.mark.parametrize("busy", [False, True])
def test_restart_requires_timer_and_exclusive_marker(host, busy):
    runtime, env = host
    if busy:
        marker = mark(runtime)
    stopped = run("restart-dashboard.sh", env, TIMER="active" if busy else "inactive")
    assert stopped.returncode != 0
    assert not (runtime / "restart-called").exists()
    if busy:
        assert (runtime / "deploy").read_text().strip() == marker
