#!/usr/bin/env bash
# archive-domains.sh -- bulk-archive a list of obscure domains.
#
# -- Strategy ------------------------------------------------------------------
#
# For each domain the script runs all three sources in order. Every source is
# ON BY DEFAULT; each can be switched off individually (see Options below).
#
#   1. Common Crawl via Athena  (disable: -A or use_commoncrawl: false)
#      Submits a SQL query to Amazon Athena against the CC columnar index
#      (ccindex.ccindex), waits for results (polls every 2-30 s with backoff),
#      then downloads each matching WARC block via HTTP Range request.
#      Scans only the requested partitions (crawl + subset = 'warc'), so cost
#      scales with the number of crawl IDs searched, not the full dataset size.
#      Requires AWS credentials and an S3 staging bucket; if either is missing
#      the source is skipped with a warning and the run continues.
#      Best for high-traffic, well-known domains; obscure sites are often absent.
#
#   2. Wayback Machine  (disable: -W or use_wayback: false)
#      Queries the Internet Archive's TimeMap to enumerate every snapshot ever
#      taken of the domain, then downloads each one as a raw HTTP response.
#      Best source for obscure/defunct sites that Common Crawl rarely indexed.
#      Rate-limited to 2 req/s automatically; respects IA's crawl policies.
#
#   3. Live web  (disable: -L or use_live: false)
#      Fetches the site as it exists right now and follows links within the
#      domain (BFS, depth 2). Rate-limited to 1 req/s.
#      Switch off for known-offline sites or very large domains.
#
# -- Idempotency ---------------------------------------------------------------
#
# Each output file is named  <slug>-<source>.warc.gz  and created once.
# Re-running the script skips any combination whose output file already exists.
# Partial files from a failed run are deleted automatically so the domain is
# retried next time.
#
# -- Naming --------------------------------------------------------------------
#
# Filenames use the same slug logic as the main warc-archiver binary:
# strip scheme, replace non-alphanumeric chars with hyphens, collapse runs,
# truncate at 60 characters.
#   apfelmann.de          ->  apfelmann-de-wayback.warc.gz
#   www.der-apfelmann.com ->  www-der-apfelmann-com-wayback.warc.gz
#
# -- Config file ---------------------------------------------------------------
#
# Settings are loaded from a flat YAML file.  Lookup order (first match wins):
#   1. -C FILE flag
#   2. ./config.yaml   (project root, next to this script)
#   3. ~/.config/warc-archiver/config.yaml
#
# CLI flags and environment variables always override config file values.
# See config.example.yaml for all supported keys and documentation.
#
# -- Usage ---------------------------------------------------------------------
#
#   ./archive-domains.sh [OPTIONS] domain1 domain2 ...
#   ./archive-domains.sh [OPTIONS] -f domains.txt
#
# Options:
#   -C FILE       Config YAML file (default: ./config.yaml)
#   -o DIR        Output directory (overrides config output_dir)
#   -w N          Workers per source (overrides config workers)
#   -S LIST       Run exactly these sources, comma-separated. Overrides all
#                 other source flags and config keys.
#                 Names: commoncrawl (cc, athena), wayback (memento, ia), live
#   -A            Disable Common Crawl via Athena
#   -W            Disable Wayback Machine
#   -L            Disable live web crawl
#   -a            Enable Common Crawl via Athena (default; kept for compatibility)
#   -l            Enable live web crawl (default; kept for compatibility)
#   -f FILE       Read domains from file, one per line (# = comment, blank = skip)
#   -s S3URI      Athena results S3 URI (overrides config athena_s3)
#   -p PROFILE    AWS credentials profile (overrides config aws_profile)
#   -c CRAWLS     Comma-separated CC crawl IDs (overrides config athena_crawls)
#   -v            Verbose output passed through to each tool
#   -n            Dry run: print commands without executing them
#   -h            Show this help
#
# Environment variables (lower priority than CLI flags, higher than config file):
#   ATHENA_S3       S3 URI for Athena result staging
#   ATHENA_PROFILE  AWS credentials profile name
#   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY  standard AWS env vars
#
# Examples:
#   ./archive-domains.sh apfelmann.de der-apfelmann.com   # all three sources
#   ./archive-domains.sh -f domains.txt
#   ./archive-domains.sh -A -f domains.txt          # skip Common Crawl (no AWS)
#   ./archive-domains.sh -S wayback,live -f domains.txt
#   ./archive-domains.sh -o /data/archives -f domains.txt
#   ./archive-domains.sh -n -f domains.txt   # dry run -- shows commands only

set -euo pipefail

# -- Paths ---------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WARC_BIN="${SCRIPT_DIR}/warc-archiver"
ATHENA_BIN="${SCRIPT_DIR}/athena-cc"

# -- Built-in defaults (lowest priority) --------------------------------------
# All three sources run by default. Turn individual ones off with -A/-W/-L,
# with -S to pick an explicit set, or with use_*: false in config.yaml.
OUTPUT_DIR="${SCRIPT_DIR}/WARC"
WORKERS=10
USE_ATHENA=1
USE_WAYBACK=1
USE_LIVE=1
ATHENA_S3="${ATHENA_S3:-}"
ATHENA_PROFILE="${ATHENA_PROFILE:-}"
ATHENA_CRAWLS=""
DOMAIN_FILE=""
VERBOSE=0
DRY_RUN=0

# -- Colours -------------------------------------------------------------------
# $'...' embeds real ESC bytes, so plain printf '%s' renders them. (With the
# old '\033[...' form only `echo -e` interpreted the escapes.)
# Colour is suppressed when stdout is not a terminal, keeping piped output and
# log files clean.
if [[ -t 1 ]]; then
    RED=$'\033[0;31m'; GREEN=$'\033[0;32m'; YELLOW=$'\033[1;33m'
    CYAN=$'\033[0;36m'; BOLD=$'\033[1m'; RESET=$'\033[0m'
else
    RED=''; GREEN=''; YELLOW=''; CYAN=''; BOLD=''; RESET=''
fi

# printf, not `echo -e`: under POSIX-mode shells (e.g. `sh archive-domains.sh`
# on macOS) echo does not accept -e and prints the flag literally.
log()  { printf '%s[%s]%s %s\n' "$CYAN"   "$(date +%H:%M:%S)" "$RESET" "$*"; }
ok()   { printf '%s[%s] [OK]%s %s\n' "$GREEN"  "$(date +%H:%M:%S)" "$RESET" "$*"; }
warn() { printf '%s[%s] !%s %s\n' "$YELLOW" "$(date +%H:%M:%S)" "$RESET" "$*"; }
fail() { printf '%s[%s] [FAIL]%s %s\n' "$RED" "$(date +%H:%M:%S)" "$RESET" "$*"; }

usage() {
    grep '^#' "$0" | grep -v '^#!/' | sed 's/^# \{0,1\}//'
    exit 0
}

# -- Source selection (-S) -----------------------------------------------------
# Parses a comma-separated source list and switches on exactly those sources.
# Aliases keep the names usable no matter which vocabulary the caller has in
# mind (CC/Athena, Wayback/Memento/IA).
parse_sources() {
    local list="$1" name
    local -a names=()
    USE_ATHENA=0; USE_WAYBACK=0; USE_LIVE=0
    IFS=',' read -r -a names <<< "$list"
    for name in "${names[@]}"; do
        name="${name//[[:space:]]/}"
        name="$(printf '%s' "$name" | tr 'A-Z' 'a-z')"   # bash 3.2 has no ${x,,}
        case "$name" in
            "")                             ;;
            commoncrawl|cc|athena)          USE_ATHENA=1 ;;
            wayback|memento|ia|archive.org) USE_WAYBACK=1 ;;
            live|livecrawler|web)           USE_LIVE=1 ;;
            *) echo "Unknown source: $name (want commoncrawl, wayback, live)" >&2; exit 1 ;;
        esac
    done
}

# -- YAML config loader --------------------------------------------------------
# Parses flat key: value YAML (no nesting, no lists) using python3.
# Uses shlex.quote for safe shell escaping -- no external packages needed.
# Boolean YAML values (true/yes/false/no) are normalised to 1/0.
_parse_yaml() {
    python3 - "$1" <<'PYEOF'
import sys, re, shlex
with open(sys.argv[1]) as f:
    for raw in f:
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        m = re.match(r'^([a-zA-Z][a-zA-Z0-9_]*):\s*(.*)', line)
        if not m:
            continue
        key = m.group(1).upper()
        val = m.group(2).strip()
        # Strip surrounding quotes (YAML allows "value" or 'value')
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        if val.lower() in ('true', 'yes'):
            val = '1'
        elif val.lower() in ('false', 'no'):
            val = '0'
        print(f"CFG_{key}={shlex.quote(val)}")
PYEOF
}

# Load a config file and set script variables from it.
# Config values are lower priority than env vars already seeded into defaults.
#
# IMPORTANT: avoid the `[[ cond ]] && cmd` shorthand here. Under `set -e`,
# when the condition is false the expression exits with code 1, which kills
# the script. Use `if...fi` blocks instead throughout this function.
load_config() {
    local file="$1"
    if [[ ! -f "$file" ]]; then return 0; fi

    log "Config: $file"

    local cfg
    if ! cfg="$(_parse_yaml "$file")"; then
        warn "Could not parse config file: $file (skipping)"
        return 0
    fi
    if ! eval "$cfg"; then
        warn "Could not evaluate config from $file (skipping)"
        return 0
    fi

    # Map CFG_* -> script variables.
    # Config fills in values that haven't been set by env vars.
    if [[ -n "${CFG_OUTPUT_DIR:-}"      ]]; then OUTPUT_DIR="${CFG_OUTPUT_DIR}"; fi
    if [[ -n "${CFG_WORKERS:-}"         ]]; then WORKERS="${CFG_WORKERS}"; fi
    if [[ -n "${CFG_USE_WAYBACK:-}"     ]]; then USE_WAYBACK="${CFG_USE_WAYBACK}"; fi
    if [[ -n "${CFG_USE_LIVE:-}"        ]]; then USE_LIVE="${CFG_USE_LIVE}"; fi
    if [[ -n "${CFG_USE_COMMONCRAWL:-}" ]]; then USE_ATHENA="${CFG_USE_COMMONCRAWL}"; fi
    if [[ -n "${CFG_ATHENA_CRAWLS:-}"   ]]; then ATHENA_CRAWLS="${CFG_ATHENA_CRAWLS}"; fi

    # Athena/AWS: config fills in only what the env hasn't already provided.
    if [[ -z "$ATHENA_S3"      && -n "${CFG_ATHENA_S3:-}"   ]]; then ATHENA_S3="${CFG_ATHENA_S3}"; fi
    if [[ -z "$ATHENA_PROFILE" && -n "${CFG_AWS_PROFILE:-}" ]]; then ATHENA_PROFILE="${CFG_AWS_PROFILE}"; fi

    # Inline credentials: export into the environment so aws-sdk inside
    # athena-cc picks them up automatically, regardless of any profile flag.
    if [[ -n "${CFG_AWS_ACCESS_KEY_ID:-}"     ]]; then export AWS_ACCESS_KEY_ID="${CFG_AWS_ACCESS_KEY_ID}"; fi
    if [[ -n "${CFG_AWS_SECRET_ACCESS_KEY:-}" ]]; then export AWS_SECRET_ACCESS_KEY="${CFG_AWS_SECRET_ACCESS_KEY}"; fi
    if [[ -n "${CFG_AWS_REGION:-}"            ]]; then export AWS_DEFAULT_REGION="${CFG_AWS_REGION}"; fi

    return 0
}

# -- Two-pass argument parsing -------------------------------------------------
# Pass 1: locate -C so we can load the config before applying other flags.
# Pass 2: apply all flags (including -C again, harmlessly) with config as base.
CONFIG_FILE=""
OPTIND=1
while getopts ":C:" opt; do
    if [[ "$opt" == "C" ]]; then CONFIG_FILE="$OPTARG"; fi
done

# Resolve config file path when -C was not given.
if [[ -z "$CONFIG_FILE" ]]; then
    if   [[ -f "${SCRIPT_DIR}/config.yaml" ]];                 then CONFIG_FILE="${SCRIPT_DIR}/config.yaml"
    elif [[ -f "${HOME}/.config/warc-archiver/config.yaml" ]]; then CONFIG_FILE="${HOME}/.config/warc-archiver/config.yaml"
    fi
fi
if [[ -n "$CONFIG_FILE" ]]; then load_config "$CONFIG_FILE"; fi

# Pass 2: CLI flags override everything loaded so far.
# -S is applied last (after the loop) so it wins over -A/-W/-L/-a/-l no matter
# what order the flags appeared in.
SOURCE_LIST=""
OPTIND=1
while getopts ":C:o:w:S:AWLals:p:c:f:vnh" opt; do
    case $opt in
        C) : ;;  # already handled in pass 1
        o) OUTPUT_DIR="$OPTARG" ;;
        w) WORKERS="$OPTARG" ;;
        S) SOURCE_LIST="$OPTARG" ;;
        A) USE_ATHENA=0 ;;
        W) USE_WAYBACK=0 ;;
        L) USE_LIVE=0 ;;
        a) USE_ATHENA=1 ;;
        l) USE_LIVE=1 ;;
        s) ATHENA_S3="$OPTARG" ;;
        p) ATHENA_PROFILE="$OPTARG" ;;
        c) ATHENA_CRAWLS="$OPTARG" ;;
        f) DOMAIN_FILE="$OPTARG" ;;
        v) VERBOSE=1 ;;
        n) DRY_RUN=1 ;;
        h) usage ;;
        :) echo "Option -$OPTARG requires an argument." >&2; exit 1 ;;
        \?) echo "Unknown option: -$OPTARG" >&2; exit 1 ;;
    esac
done
shift $((OPTIND - 1))

if [[ -n "$SOURCE_LIST" ]]; then parse_sources "$SOURCE_LIST"; fi

if [[ $USE_ATHENA -eq 0 && $USE_WAYBACK -eq 0 && $USE_LIVE -eq 0 ]]; then
    echo "All sources disabled -- nothing to do." >&2
    echo "Run '$0 -h' for help." >&2
    exit 1
fi

# -- Collect domains -----------------------------------------------------------
DOMAINS=()

if [[ -n "$DOMAIN_FILE" ]]; then
    if [[ ! -f "$DOMAIN_FILE" ]]; then
        echo "Domain file not found: $DOMAIN_FILE" >&2; exit 1
    fi
    while IFS= read -r line || [[ -n "$line" ]]; do
        line="${line%%#*}"            # strip inline comments
        line="${line//[[:space:]]/}"  # strip all whitespace
        if [[ -n "$line" ]]; then DOMAINS+=("$line"); fi
    done < "$DOMAIN_FILE"
fi

for d in "$@"; do DOMAINS+=("$d"); done

if [[ ${#DOMAINS[@]} -eq 0 ]]; then
    echo "No domains specified. Use -f FILE or list domains as arguments." >&2
    echo "Run '$0 -h' for help." >&2
    exit 1
fi

# -- Validate binaries ---------------------------------------------------------
# Check each binary independently so partial builds still work.
check_binary() {
    local bin="$1" name="$2" pkg="$3"
    if [[ ! -x "$bin" ]]; then
        warn "$name not found at $bin"
        warn "  Build: cd $SCRIPT_DIR && go build -o $name $pkg"
        return 1
    fi
    return 0
}

WARC_OK=0
if [[ $USE_WAYBACK -eq 1 || $USE_LIVE -eq 1 ]]; then
    if check_binary "$WARC_BIN" "warc-archiver" "."; then WARC_OK=1; fi
fi

# Common Crawl runs by default, so a missing binary or unconfigured S3 bucket
# must not be fatal: warn, drop the source, and continue with the rest.
ATHENA_OK=0
if [[ $USE_ATHENA -eq 1 ]]; then
    if check_binary "$ATHENA_BIN" "athena-cc" "./cmd/athena-cc/"; then ATHENA_OK=1; fi
    if [[ $ATHENA_OK -eq 1 && -z "$ATHENA_S3" ]]; then
        warn "Common Crawl enabled but athena_s3 / ATHENA_S3 / -s is not set -- skipping it"
        ATHENA_OK=0
    fi
    if [[ $ATHENA_OK -eq 0 ]]; then USE_ATHENA=0; fi
fi

if [[ $WARC_OK -eq 0 && $ATHENA_OK -eq 0 ]]; then
    echo "No usable source remains -- see the warnings above." >&2
    echo "Missing binaries? Build them:" >&2
    echo "  cd $SCRIPT_DIR && go build -o warc-archiver . && go build -o athena-cc ./cmd/athena-cc/" >&2
    exit 1
fi

if [[ $DRY_RUN -eq 0 ]]; then mkdir -p "$OUTPUT_DIR"; fi

# -- Slug helper ---------------------------------------------------------------
# Mirrors sanitizeSlug() in main.go so names match what warc-archiver produces.
slug() {
    local s="$1"
    s="${s#https://}"; s="${s#http://}"
    s="$(printf '%s' "$s" | tr -cs 'a-zA-Z0-9-' '-' | sed 's/-\+/-/g; s/^-//; s/-$//')"
    printf '%s' "${s:0:60}"
}

# -- Run one archiving command -------------------------------------------------
# Checks whether the output file already exists (idempotency), handles dry-run,
# captures the exit code, increments counters, and removes partial output on
# failure so the next run retries cleanly.
#
# Usage: run_archive LABEL OUTPUT_FILE COMMAND [ARGS...]
TOTAL=0; DONE=0; SKIPPED=0; FAILED=0

run_archive() {
    local label="$1" outfile="$2"; shift 2

    if [[ -f "$outfile" ]]; then
        warn "  ${label}: $(basename "$outfile") already exists -- skipping"
        SKIPPED=$((SKIPPED + 1))
        return 0
    fi

    if [[ $DRY_RUN -eq 1 ]]; then
        log "  [dry-run] $*"
        return 0
    fi

    log "  ${label}..."
    # Pipe stdout+stderr through sed for indentation.
    # pipefail ensures the exit code from the archiving command (not sed)
    # is what the if-statement sees.
    if "$@" 2>&1 | sed 's/^/    /'; then
        local size; size="$(du -sh "$outfile" 2>/dev/null | cut -f1 || echo "?")"
        ok "  ${label} -> $(basename "$outfile") (${size})"
        DONE=$((DONE + 1))
    else
        fail "  ${label} failed"
        rm -f "$outfile"   # remove partial file so next run retries this domain
        FAILED=$((FAILED + 1))
    fi
    return 0
}

# -- Archive one domain --------------------------------------------------------
archive_domain() {
    local domain="$1"
    local s; s="$(slug "$domain")"
    local vflag=""
    if [[ $VERBOSE -eq 1 ]]; then vflag="-verbose"; fi

    log "${BOLD}${domain}${RESET}"

    # 1. Common Crawl via Athena -----------------------------------------------
    # SQL query targets only the partition matching (crawl, subset='warc'), so
    # Athena scans only a small fraction of the total CC dataset per query.
    if [[ $USE_ATHENA -eq 1 && $ATHENA_OK -eq 1 ]]; then
        local athena_args=(
            -domain  "$domain"
            -output  "${OUTPUT_DIR}/${s}-commoncrawl.warc.gz"
            -s3      "$ATHENA_S3"
        )
        if [[ -n "$ATHENA_PROFILE" ]]; then athena_args+=(-profile "$ATHENA_PROFILE"); fi
        if [[ -n "$ATHENA_CRAWLS"  ]]; then athena_args+=(-crawls  "$ATHENA_CRAWLS");  fi
        if [[ $VERBOSE -eq 1 ]];       then athena_args+=(-verbose);                   fi

        run_archive "Common Crawl (Athena)" \
            "${OUTPUT_DIR}/${s}-commoncrawl.warc.gz" \
            "$ATHENA_BIN" "${athena_args[@]}"
    fi

    # 2. Wayback Machine -------------------------------------------------------
    # Fetches the IA TimeMap with collapse=digest (one entry per unique content)
    # then downloads each snapshot. IA snapshots use the id_ modifier to suppress
    # banner injection and retrieve the original raw HTTP response.
    if [[ $USE_WAYBACK -eq 1 && $WARC_OK -eq 1 ]]; then
        run_archive "Wayback Machine" \
            "${OUTPUT_DIR}/${s}-wayback.warc.gz" \
            "$WARC_BIN" -domain "$domain" -sources memento \
                        -workers "$WORKERS" $vflag \
                        -output "${OUTPUT_DIR}/${s}-wayback.warc.gz"
    fi

    # 3. Live web crawl --------------------------------------------------------
    # BFS from the domain root, following internal links up to depth 2.
    # Does not cross to subdomains or external sites. 1 req/s rate limit.
    if [[ $USE_LIVE -eq 1 && $WARC_OK -eq 1 ]]; then
        run_archive "Live web" \
            "${OUTPUT_DIR}/${s}-live.warc.gz" \
            "$WARC_BIN" -domain "$domain" -sources live \
                        -workers "$WORKERS" $vflag \
                        -output "${OUTPUT_DIR}/${s}-live.warc.gz"
    fi
    return 0
}

# -- Summary header ------------------------------------------------------------
# Reflects the effective set: sources dropped during validation (missing binary,
# unset S3 bucket) are already switched off by this point.
sources_label=""
if [[ $USE_ATHENA  -eq 1 && $ATHENA_OK -eq 1 ]]; then sources_label="Common Crawl (Athena)"; fi
if [[ $USE_WAYBACK -eq 1 && $WARC_OK   -eq 1 ]]; then sources_label="${sources_label:+$sources_label, }Wayback Machine"; fi
if [[ $USE_LIVE    -eq 1 && $WARC_OK   -eq 1 ]]; then sources_label="${sources_label:+$sources_label, }live web"; fi

printf '\n%swarc-archiver bulk domain archiver%s\n' "$BOLD" "$RESET"
printf "Output dir : %s\n" "$OUTPUT_DIR"
printf "Workers    : %s\n" "$WORKERS"
printf "Sources    : %s\n" "$sources_label"
printf "Domains    : %d\n" "${#DOMAINS[@]}"
if [[ $DRY_RUN -eq 1 ]]; then printf '%sDRY RUN -- no files will be written%s\n' "$YELLOW" "$RESET"; fi
echo

# -- Main loop -----------------------------------------------------------------
for domain in "${DOMAINS[@]}"; do
    TOTAL=$((TOTAL + 1))
    archive_domain "$domain"
    echo
done

# -- Final summary -------------------------------------------------------------
printf '%s=== Done ===%s\n' "$BOLD" "$RESET"
printf "Domains processed : %d\n" "$TOTAL"
printf "Archives created  : %d\n" "$DONE"
printf "Skipped (exist)   : %d\n" "$SKIPPED"
printf "Failed            : %d\n" "$FAILED"
if [[ $FAILED -gt 0 ]]; then exit 1; fi
exit 0
