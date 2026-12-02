#!/usr/bin/env bash
set -euo pipefail

package=com.dev.bitchord
apk=$(find app/build/outputs/apk/dev/debug -name '*x86_64*.apk' -print -quit)
test -n "$apk"
adb install -g "$apk"
adb logcat -b crash -c
trap 'adb logcat -b crash -d' EXIT

for launch in 1 2; do
  adb shell am force-stop "$package"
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
