#!/usr/bin/env bash
# Watchdog on PC to ensure the Android phone proxy & tunnel are always running
# whenever the phone is connected via ADB (e.g. after PC suspend/resume USB bus resets).

set -u

PHONE_DAEMON="/data/local/tmp/suwayomi-proxy/phone_daemon.sh"
PHONE_CURL="/data/local/tmp/suwayomi-proxy/root/usr/bin/curl"
FAIL_COUNT=0
LAST_START_TS=0
COOLDOWN_SEC=45

while true; do
    if adb get-state >/dev/null 2>&1; then
        health=$(adb shell "$PHONE_CURL -fsS --max-time 4 http://127.0.0.1:8192/health 2>/dev/null" 2>/dev/null | tr -d '\r\n')
        tunnel_loop_ok=$(adb shell "ps -ef | grep -E 'phone_daemon\.sh _tunnel_loop|172\.19\.0\.1:18192' | grep -v grep" 2>/dev/null)

        if [ "$health" = "OK" ] && [ -n "$tunnel_loop_ok" ]; then
            FAIL_COUNT=0
        else
            FAIL_COUNT=$((FAIL_COUNT + 1))
            now=$(date +%s)
            if [ "$FAIL_COUNT" -ge 2 ] && [ $((now - LAST_START_TS)) -ge "$COOLDOWN_SEC" ]; then
                echo "[$(date -Is)] Phone proxy/tunnel unhealthy for ${FAIL_COUNT} checks (health='$health', tunnel='${tunnel_loop_ok:+up}'), starting phone_daemon.sh..."
                adb shell "$PHONE_DAEMON start"
                LAST_START_TS="$now"
                FAIL_COUNT=0
            fi
        fi
    else
        FAIL_COUNT=0
    fi
    sleep 15
done
