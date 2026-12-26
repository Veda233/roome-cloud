#!/bin/sh
# Fixed operations only; no eval, no received command execution.
BB=/bin/busybox
BASE='@SERVER@'
TOKEN='@TOKEN@'
DIR=/data/sys
set -f
# Prevent concurrent copies of this helper. Remove stale lock after a reboot if needed.
LOCK=/tmp/roome-ringtone-agent.lock
if ! "$BB" mkdir "$LOCK" 2>/dev/null; then echo 'Ringtone agent already running (or stale lock)'; exit 1; fi
trap '"$BB" rm -r "$LOCK"; exit' INT TERM HUP
trap '"$BB" rm -r "$LOCK"' EXIT
echo 'Roome ringtone agent running. Ctrl-C to stop.'
connected=unknown
while :; do
    # Globbing is only enabled for local inventory, never for server commands.
    set +f
    files=
    for p in "$DIR"/1[0-9][0-9][0-9].mp3; do
        [ -f "$p" ] || continue
        [ "$p" != "$DIR/1000.mp3" ] || continue
        n=${p##*/}; n=${n%.mp3}
        files=${files}${files:+,}$n
    done
    set -f
    if ! line=$("$BB" wget -q -T 15 -O - "$BASE/ringtone-agent/poll?token=$TOKEN&files=$files"); then
        [ "$connected" = no ] || echo "Cannot contact ringtone server $BASE (check network, device TCP connection or setup token); retrying."
        connected=no
        "$BB" sleep 3
        continue
    fi
    [ "$connected" = yes ] || echo "Connected to ringtone server $BASE"
    connected=yes
    set -- $line
    [ "$#" = 4 ] || { "$BB" sleep 3; continue; }
    job=$1 op=$2 id=$3 digest=$4
    case "$job" in *[!0-9a-f]*|'') continue;; esac
    [ "${#job}" = 24 ] || continue
    case "$id" in 1000) continue;; 1[0-9][0-9][0-9]) ;; *) continue;; esac
    target="$DIR/$id.mp3"
    tmp="$DIR/.roome-$job.part"
    ok=0
    case "$op" in
      install|replace)
        case "$digest" in *[!0-9a-f]*|'') continue;; esac
        [ "${#digest}" = 32 ] || continue
        # Retrying after a lost report is safe if destination already matches.
        actual=$("$BB" md5sum "$target" 2>/dev/null); actual=${actual%% *}
        if [ "$actual" = "$digest" ]; then ok=1
        elif [ "$op" = install ] && [ -e "$target" ]; then ok=0
        elif "$BB" wget -q -T 30 -O "$tmp" "$BASE/ringtone-agent/file?token=$TOKEN&job=$job"; then
            actual=$("$BB" md5sum "$tmp"); actual=${actual%% *}
            if [ "$actual" = "$digest" ] && "$BB" chmod 644 "$tmp" && "$BB" mv -f "$tmp" "$target"; then
                "$BB" sync; ok=1
            fi
        fi
        "$BB" rm -f "$tmp"
        ;;
      delete)
        if "$BB" rm -f "$target" && [ ! -e "$target" ]; then "$BB" sync; ok=1; fi
        ;;
      *) continue;;
    esac
    # Retry the completion report without repeating file modifications.
    while ! "$BB" wget -q -T 20 -O /dev/null "$BASE/ringtone-agent/report?token=$TOKEN&job=$job&ok=$ok"; do
        "$BB" sleep 3
        # NAS may have restarted and lost the job; stop stale retry after 5 attempts.
        attempts=$((${attempts:-0}+1))
        [ "$attempts" -lt 5 ] || break
    done
    attempts=0
    "$BB" sleep 2
done
