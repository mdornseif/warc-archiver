#!/usr/bin/env bash
# obst-crawl.sh -- crawl the obst sites with grab-site, one site after the other.
#
# Seeds file: "<mode> <url>" per line, '#' starts a comment.
#   site  recursive crawl, stays on the host (www and non-www are both tried)
#   page  only this page plus its requisites
#
# A seed is crawled once per month (state/<YYYY-MM>.done), so an interrupted run
# continues where it stopped. Finished WARCs are uploaded, then removed locally;
# a failed upload is retried on the next run without crawling again.
#
#   obst-crawl.sh        crawl everything still open this month
#   obst-crawl.sh -n     only print the grab-site calls
#   obst-crawl.sh -L 1   at most one seed
set -uo pipefail

GS_BIN=${GS_BIN:-/home/archive/gs-venv/bin}
WORKDIR=${WORKDIR:-/home/archive/obst-crawl-work}
SEEDS=${SEEDS:-$(cd "$(dirname "$0")" && pwd)/seeds.txt}
WARC_OUT=${WARC_OUT:-zeno:warc/obst-domains}
MAX_SECONDS=${MAX_SECONDS:-21600}     # per seed: 6 h
MAX_MB=${MAX_MB:-20480}               # per seed: 20 GiB
MIN_FREE_GB=${MIN_FREE_GB:-50}
GRACE=${GRACE:-900}                   # after the stop file, before SIGKILL
POLL=${POLL:-15}
CONCURRENCY=${CONCURRENCY:-2}
DELAY=${DELAY:-500}                   # ms, per connection
REQ_LEVEL=${REQ_LEVEL:-3}             # CSS -> @import -> image needs 3
USER_AGENT=${USER_AGENT:-Mozilla/5.0 (compatible; obst-archiv; grab-site)}
EXTRA_ARGS=${EXTRA_ARGS:-}            # e.g. --no-global-igset, used by the test

DRY=0; LIMIT=0
while getopts "nL:" o; do
    case $o in n) DRY=1 ;; L) LIMIT=$OPTARG ;; *) exit 2 ;; esac
done

log() { printf '[%s] %s\n' "$(date '+%F %T')" "$*"; }

PATH="$GS_BIN:$PATH"
month=$(date +%Y-%m)
done_file="$WORKDIR/state/$month.done"

if [[ $DRY -eq 0 ]]; then
    mkdir -p "$WORKDIR"/{jobs,state,killed} || exit 1
    exec 9>"$WORKDIR/.lock"
    flock -n 9 || { log "another run is active"; exit 0; }
fi

# Only jobs carrying a 'complete' marker (= month) have fully written WARCs.
upload_finished() {
    local d m rc=0
    for d in "$WORKDIR"/jobs/*/; do
        [[ -f $d/complete ]] || continue
        m=$(<"$d/complete")
        if rclone move "$d" "$WARC_OUT/$m/" --max-depth 1 --immutable \
            --include '*.warc.gz' --include '*.cdx'; then
            rm -rf -- "$d"
        else
            log "[FAIL] upload of $d, will retry on the next run"; rc=1
        fi
    done
    return $rc
}

# Print the start URLs, one per line. Sites also get their www / non-www twin,
# because grab-site compares host names exactly.
start_urls() {
    local mode=$1 url=$2 scheme rest host
    echo "$url"
    [[ $mode == site ]] || return 0
    scheme=${url%%://*}; rest=${url#*://}; host=${rest%%/*}
    case $host in
        *:*|*[0-9].[0-9]*) ;;                             # port or IP: no twin
        www.*) echo "$scheme://${host#www.}/${rest#"$host"}" | sed 's#\([^:]\)//*#\1/#g' ;;
        *.*.*) ;;                                         # other subdomain
        *) echo "$scheme://www.$host/${rest#"$host"}" | sed 's#\([^:]\)//*#\1/#g' ;;
    esac
}

crawl() {
    local mode=$1 url=$2 dir pid start rc stopped="" killed=0 ok=0 mb f
    local -a urls args extra
    mapfile -t urls < <(start_urls "$mode" "$url")
    read -r -a extra <<< "$EXTRA_ARGS"
    dir="$WORKDIR/jobs/$(date +%Y%m%dT%H%M%S)-$(printf '%s' "$url" | md5sum | cut -c1-8)"
    args=(--no-offsite-links --concurrency "$CONCURRENCY" --delay "$DELAY"
          --page-requisites-level "$REQ_LEVEL" --warc-max-size 1073741824
          --ua "$USER_AGENT" --dir "$dir")
    [[ $mode == page ]] && args+=(--1 --no-sitemaps)
    args+=("${extra[@]}")
    if [[ $DRY -eq 1 ]]; then
        echo "grab-site ${args[*]} ${urls[*]}"; return 0
    fi

    log "start $mode ${urls[*]}"
    grab-site "${args[@]}" "${urls[@]}" > "$WORKDIR/last-grab-site.log" 2>&1 9>&- &
    pid=$!; start=$SECONDS
    while kill -0 "$pid" 2>/dev/null; do
        sleep "$POLL"
        mb=$(du -sm "$dir" 2>/dev/null | cut -f1)
        if [[ -z $stopped ]]; then
            if (( SECONDS - start > MAX_SECONDS )); then stopped="time limit"
            elif (( ${mb:-0} > MAX_MB )); then stopped="size limit"; fi
            if [[ -n $stopped ]]; then
                log "[!] $stopped reached, stopping $url"
                touch "$dir/stop"; start=$SECONDS
            fi
        elif (( SECONDS - start > GRACE )); then
            log "[!] no clean stop after ${GRACE}s, killing $url"
            kill -KILL "$pid" 2>/dev/null; killed=1
        fi
    done
    wait "$pid"; rc=$?

    # wpull: 0 = ok, 4 = some network errors, 8 = some HTTP errors (any 404).
    # A normal end also writes the meta WARC. After our stop file grab-site
    # exits 1 without a meta WARC, but the WARCs are closed properly; those are
    # accepted if the gzip check passes. Anything killed is never uploaded.
    case $rc in
        0|4|8) compgen -G "$dir/*-meta.warc.gz" > /dev/null && ok=1 ;;
        1) [[ -n $stopped ]] && ok=1 ;;
    esac
    (( killed )) && ok=0
    for f in "$dir"/*.warc.gz; do
        gzip -t "$f" 2>/dev/null || ok=0
    done
    if (( ! ok )); then
        log "[FAIL] $url exit $rc, incomplete WARCs kept in $WORKDIR/killed"
        [[ -d $dir ]] && mv -- "$dir" "$WORKDIR/killed/"
        return 1
    fi
    # No response at all means the site was not reachable. The CDX has one
    # header line plus one line per response (grep -q would SIGPIPE zcat).
    if (( $(cat "$dir"/*.cdx 2>/dev/null | wc -l) < 2 )); then
        log "[FAIL] $url exit $rc, no response archived"
        rm -rf -- "$dir"
        return 1
    fi
    echo "$month" > "$dir/complete"
    echo "$mode $url" >> "$done_file"
    log "[OK] $url exit $rc${stopped:+, PARTIAL: $stopped}, $(du -sh "$dir" | cut -f1)"
}

failed=0; count=0
if [[ $DRY -eq 0 ]]; then
    mkdir -p "$WORKDIR/killed"
    # Leftovers of a run that was interrupted (reboot, systemctl stop).
    for d in "$WORKDIR"/jobs/*/; do
        [[ -d $d && ! -f $d/complete ]] || continue
        log "[!] interrupted job moved to killed: $d"
        mv -- "${d%/}" "$WORKDIR/killed/"
    done
fi
[[ $DRY -eq 1 ]] || upload_finished || failed=1
while read -r mode url _ <&3; do
    [[ -z $mode || $mode == \#* ]] && continue
    [[ $mode == site || $mode == page ]] && [[ $url =~ ^https?:// ]] \
        || { log "[FAIL] bad seed line: $mode $url"; failed=1; continue; }
    grep -qxF "$mode $url" "$done_file" 2>/dev/null && continue
    if (( LIMIT > 0 && count >= LIMIT )); then break; fi
    if [[ $DRY -eq 0 ]]; then
        free=$(df -BG --output=avail "$WORKDIR" | tail -1 | tr -dc 0-9)
        if (( free < MIN_FREE_GB )); then log "[FAIL] only ${free}G free"; failed=1; break; fi
    fi
    count=$((count + 1))
    crawl "$mode" "$url" || failed=1
    [[ $DRY -eq 1 ]] || upload_finished || failed=1
done 3< "$SEEDS"
log "finished, $count seed(s), failed=$failed"
exit $failed
