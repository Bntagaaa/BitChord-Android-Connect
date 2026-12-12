#!/usr/bin/env bash
set -euo pipefail

package=com.dev.bitchord
apk=$(find app/build/outputs/apk/dev/debug -name '*x86_64*.apk' -print -quit)
test -n "$apk"
adb install -g "$apk"
adb logcat -b crash -c
adb logcat -b main -c
listener_pid=
cleanup() {
  adb logcat -b crash -d
  if [[ -n "$listener_pid" ]]; then kill "$listener_pid" 2>/dev/null || true; fi
}
trap cleanup EXIT

for launch in 1 2; do
  adb shell am force-stop "$package"
  if [[ "$launch" == 2 ]]; then
    adb shell 'toybox nc -p 17420 -L cat' &
    listener_pid=$!
    for attempt in {1..10}; do
      sockets=$(adb shell ss -ltn 2>/dev/null || true)
      if grep -q ':17420 ' <<< "$sockets"; then break; fi
      sleep 1
    done
    grep -q ':17420 ' <<< "$sockets"
  fi
  output=$(adb shell am start -W -n "$package/com.music.bitchord.MainActivity")
  printf '%s\n' "$output"
  grep -q 'Status: ok' <<< "$output"
  sleep 12
  adb shell pidof "$package"
  adb shell dumpsys activity activities | grep -Ei 'resumedActivity[=:].*com\.dev\.bitchord/'
  crashes=$(adb logcat -b crash -d)
  if grep -Eq 'Process: com\.dev\.bitchord([,: ]|$)|>>> com\.dev\.bitchord([ :]|$)' <<< "$crashes"; then
    exit 1
  fi
done
# The app must actually bring up Cross Control on the alternate port.
logs=$(adb logcat -d -s BitChordAndroidConnect:I)
printf '%s\n' "$logs"
grep -q 'port 17420 already in use' <<< "$logs"
fallback_port=$(sed -n '/port 17420 already in use/,$s/.*listening on :\([0-9][0-9]*\).*/\1/p' <<< "$logs" | tail -n 1)
[[ -n "$fallback_port" && "$fallback_port" != 17420 ]]
