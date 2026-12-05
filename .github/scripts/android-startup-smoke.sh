#!/usr/bin/env bash
set -euo pipefail

package=com.music.bitchord
apk=(app/build/outputs/apk/prod/release/*-x86_64-release.apk)
adb install "${apk[0]}"

launch() {
    local label=$1
    adb shell am force-stop "$package"
    adb logcat -c
    adb shell am start -W -n "$package/.MainActivity" | tee "android-startup-$label.log"
    sleep 8
    adb logcat -d -v threadtime >> "android-startup-$label.log"
    grep -q 'Status: ok' "android-startup-$label.log"
    adb shell pidof "$package"
    adb shell dumpsys activity activities | grep -E 'mResumedActivity|topResumedActivity' | grep -F "$package/.MainActivity"
    if grep -Fq "Process: $package, PID:" "android-startup-$label.log"; then
        return 1
    fi
}

launch fresh
grep -Fq 'AndroidConnectHost listening on :17420' android-startup-fresh.log
adb shell am force-stop "$package"

# Reserve Cross Control's usual TCP port inside the emulator until both launches finish.
adb shell 'toybox nc -4 -s 127.0.0.1 -p 17420 -L toybox true' > android-startup-port-holder.log 2>&1 &
holder=$!
trap 'kill "$holder" 2>/dev/null || true' EXIT
for attempt in {1..10}; do
    if adb shell ss -ltn | grep -Eq '127[.]0[.]0[.]1:17420[[:space:]]'; then break; fi
    sleep 1
done
kill -0 "$holder"
adb shell ss -ltn | grep -E '127[.]0[.]0[.]1:17420[[:space:]]'
for launch_number in 1 2; do
    launch "occupied-$launch_number"
    grep -E 'AndroidConnectHost listening on :[1-9][0-9]+' "android-startup-occupied-$launch_number.log"
    if grep -Fq 'AndroidConnectHost listening on :17420' "android-startup-occupied-$launch_number.log"; then
        exit 1
    fi
done
