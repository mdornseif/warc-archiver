#!/usr/bin/env bash
# zeno-inbox.sh -- URL-Listen aus dem Bucket archivebox-in mit Zeno crawlen.
#
# -- Ablauf --------------------------------------------------------------------
#
#   1. Bucket auflisten (rclone). Jede .txt-Datei ist eine Auftragsliste.
#      Uebersprungen werden: alles unter _done/ und _skipped/, Dateien deren
#      Name mit '_' beginnt (Zugriffstests) und alles was auf ein Muster aus
#      SKIP_GLOBS passt (per Default die Safari-History-Dumps).
#   1b. Zentrale Sperrliste von $EXCLUSIONS_URL holen und mit der lokalen
#      exclusions.txt zu einer Datei zusammenschreiben, die Zeno als
#      --exclusion-file bekommt. Ist die Liste nicht erreichbar, wird die
#      zuletzt geholte Kopie benutzt; gibt es auch die nicht, bricht der Lauf
#      ab, statt ohne die zentralen Sperren zu crawlen.
#   2. Liste herunterladen und mit normalize-urls.py bereinigen: nur oeffentlich
#      erreichbare http(s)-URLs, keine Zugangsdaten, keine internen Adressen,
#      dedupliziert.
#   3. Zeno get list darauf laufen lassen -- ein Lauf pro Liste, damit die WARC-
#      Dateien der Herkunft zuzuordnen bleiben (--warc-prefix traegt den Namen).
#   4. Fertige WARCs nach zeno:warc/inbox/<JJJJ-MM>/ hochladen und lokal
#      entfernen; Seeds, Statistik und Zeno-Log als _meta/ danebenlegen.
#   5. Die Quelldatei im Bucket nach _done/<JJJJ-MM>/<pfad> verschieben.
#      Erst danach gilt die Liste als erledigt -- schlaegt irgendein Schritt
#      fehl, bleibt sie liegen und der naechste Lauf nimmt sie erneut.
#
# Ein flock verhindert, dass zwei Laeufe gleichzeitig denselben Zeno-Job
# anfassen. Alles ist idempotent: abgebrochene Laeufe hinterlassen nur ein
# Verzeichnis unter ~/inbox/runs/ und eine Liste, die noch im Bucket liegt.
#
# -- Aufruf --------------------------------------------------------------------
#
#   ./zeno-inbox.sh              # alle offenen Listen abarbeiten
#   ./zeno-inbox.sh -n           # Dry-Run: zeigt nur, was passieren wuerde
#   ./zeno-inbox.sh -F obstdoc/urls-2026-08-07.txt   # nur diese eine Liste
#   ./zeno-inbox.sh -t           # mit Zeno-TUI (nur interaktiv sinnvoll)
#
# Optionen:
#   -n          Dry-Run: nichts crawlen, hochladen, verschieben. Die Sperrliste
#               wird geholt (sonst waeren die Zahlen falsch), aber nicht in den
#               Cache geschrieben.
#   -F PFAD     Nur diese Bucket-Datei verarbeiten (Pfad relativ zum Bucket)
#   -L N        Hoechstens N Listen in diesem Lauf abarbeiten
#   -j NAME     Zeno-Jobname (Default: inbox) -- bestimmt Queue und Seencheck
#   -f          Frischer Job pro Liste (inbox-<runid>): ignoriert den Seencheck
#               frueherer Laeufe, crawlt also auch bereits erfasste URLs neu.
#               Listen, deren Crawl abgebrochen wurde, bekommen beim naechsten
#               Versuch automatisch einen frischen Job ($NEEDS_FRESH).
#   -T SEK      Wandzeit-Limit fuer den Crawl (Default: keins). Wird per
#               timeout(1) durchgesetzt, nicht von Zeno -- dessen eigenes
#               --crawl-time-limit ist in v2.0.26 wirkungslos. Nach Ablauf
#               SIGINT, nach TIME_LIMIT_GRACE Sekunden SIGKILL. Ein so
#               abgebrochener Lauf gilt als fehlgeschlagen: die Liste bleibt
#               im Bucket liegen. Zenos SIGINT-Shutdown wartet auf die
#               laufenden Abrufe und braucht dafuer in der Praxis laenger als
#               die Gnadenfrist -- ein -T-Abbruch endet also regelmaessig im
#               SIGKILL und hinterlaesst abgeschnittene *.warc.gz.open. Der
#               naechste Lauf raeumt beides weg (Queue und Stummel).
#   -k          Quelldatei nicht nach _done/ verschieben (zum Testen)
#   -K          WARCs nicht hochladen, lokal liegen lassen (zum Testen)
#   -t          Zeno-TUI einschalten
#   -v          Zeno-Loglevel debug
#   -h          Diese Hilfe
#
# Konfiguration: /home/archive/zeno-inbox.conf (Shell-Syntax) ueberschreibt die
# Defaults unten, Umgebungsvariablen ueberschreiben die Konfigurationsdatei.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# -- Defaults ------------------------------------------------------------------
# ZENO_HOME ist das Arbeitsverzeichnis fuer Zeno. Zeno legt seine Jobs unter
# <cwd>/jobs/<job>/ ab, deshalb wird vor dem Aufruf dorthin gewechselt.
# Nicht $HOME verwenden: bei 'sudo -u archive' (ohne -i) zeigt das noch auf das
# Home des aufrufenden Benutzers. getent liefert das echte Home von $(id -un).
: "${ZENO_HOME:=$(getent passwd "$(id -un)" | cut -d: -f6)}"
: "${ZENO_BIN:=$ZENO_HOME/go/bin/Zeno}"
: "${ZENO_CONFIG:=$ZENO_HOME/zeno-config.yaml}"
: "${EXCLUSIONS:=$SCRIPT_DIR/exclusions.txt}"
: "${NORMALIZER:=$SCRIPT_DIR/normalize-urls.py}"

: "${WORKDIR:=$ZENO_HOME/inbox}"

# Merkliste fuer Listen, deren Crawl abgebrochen wurde (siehe takes_fresh_job).
: "${NEEDS_FRESH:=$WORKDIR/needs-fresh-job.txt}"

# Zentrale Sperrliste, die jeder Lauf zusaetzlich zur lokalen exclusions.txt
# holt. Leere Zuweisung schaltet das ab. EXCLUSIONS_CACHE ist die letzte
# erfolgreich geholte Kopie: laesst sich die Liste nicht laden, wird sie
# benutzt -- gibt es auch die nicht, bricht der Lauf ab, statt ohne die
# zentralen Sperren zu crawlen.
: "${EXCLUSIONS_URL:=https://tywb.foxel.org/skiplist.zeno}"
: "${EXCLUSIONS_CACHE:=$WORKDIR/skiplist.zeno}"
: "${EXCLUSIONS_TIMEOUT:=30}"
: "${BUCKET_IN:=zeno:archivebox-in}"
: "${DONE_PREFIX:=_done}"
: "${WARC_OUT:=zeno:warc/inbox}"
: "${UPLOAD_META:=1}"

: "${OPERATOR:=md@foxel.org}"
: "${JOB:=inbox}"

# -- Crawl-Parameter -----------------------------------------------------------
# MAX_HOPS=0 ist die zentrale Volumenbremse und bewusst so gewaehlt.
# Begruendung siehe README.md ("Warum Hop 0").
#
# Kurz: --max-hops >= 1 beschraenkt bei weitem nicht das, was der Name
# verspricht. Zeno zieht Links nicht nur aus <a>-Tags, sondern auch aus dem
# *Körper* von text/*-Ressourcen (CSS, teils JS) und aus XML/JSON-Assets
# (Feeds!), und @import-Ketten sind ohnehin tiefenbefreit. Gemessen am Lauf
# vom August (max-hops 1, kein Zaun): 148.931 URLs auf 5.130 Hosts, 310 GB.
# Bei 0 entfaellt die Outlink-Verfolgung komplett -- uebrig bleiben die
# gelisteten Seiten plus ihre Requisiten (CSS, JS, Bilder, Fonts, @import bis
# --max-css-jump 10). Der Preis: nur *verlinkte* Dokumente (z.B. ein PDF,
# das nicht selbst in der Liste steht) werden nicht erfasst.
#
# Wichtig: --max-hops 0 verhindert nur *neue* Outlinks. URLs, die ein frueherer
# Lauf schon in die Job-Queue geschrieben hat, tragen ihre Hops dort weiter mit
# sich herum und werden abgearbeitet, egal was dieser Lauf einstellt. Deshalb
# leert das Skript die Queue vor jedem Lauf (purge_queue unten) -- sonst reicht
# ein einziger abgebrochener Lauf mit --max-hops >= 1, um alle spaeteren Laeufe
# zu verseuchen.
: "${MAX_HOPS:=0}"           # 0 = nur die gelisteten Seiten + Requisiten
: "${WORKERS:=20}"           # I/O-gebunden, 8 Kerne vertragen das locker
: "${ASSETS:=2}"             # gleichzeitige Assets pro Worker
: "${RL_CAPACITY:=5}"        # Token-Bucket pro Host: Burst 5 ...
: "${RL_REFILL:=1}"          # ... und 1 Request/s im Mittel
: "${MAX_CONTENT_MB:=2048}"  # MiB je Ressource; 0 = unbegrenzt. Grosse PDFs passen.
: "${MIN_SPACE_GB:=50}"      # Crawl stoppt, bevor die Platte volllaeuft
: "${WARC_POOL:=2}"          # parallel geschriebene WARC-Dateien
: "${WARC_SIZE_MB:=1024}"    # Zielgroesse je WARC-Datei
: "${MIN_WARC_BYTES:=2048}"  # kleinere WARCs enthalten nur den warcinfo-Record
: "${WARC_ON_DISK:=1}"       # Payloads auf Platte puffern statt im RAM
: "${CONN_READ_DEADLINE:=3m}" # Leerlauf zwischen zwei Reads, nicht Gesamtdauer

# Wandzeit-Bremse fuer -T. Zenos eigenes --crawl-time-limit ist in v2.0.26
# wirkungslos: der Wert wird geparst, per Default abgeleitet und danach nirgends
# gelesen. Deshalb setzt das Skript die Grenze selbst per timeout(1). Nach
# Ablauf gibt es erst SIGINT, nach der Gnadenfrist SIGKILL.
#
# Gemessen am 14.09.2026: Zeno reagierte auf SIGINT ueber 240 s lang gar nicht,
# die abgelaufenen -T-1800-Laufe starben alle erst beim SIGKILL und liessen
# abgeschnittene *.warc.gz.open zurueck. Der Grund: Zenos Shutdown
# (controler.Stop) wartet auf die laufenden Abrufe -- bei 20 Workern und
# --conn-read-deadline 3m sind das schnell mehrere Minuten -- und timeout(1)
# schickt nur EIN SIGINT; das zweite, auf das Zeno mit os.Exit(1) antwortet
# (internal/pkg/controler/signal.go), kommt nie. Deshalb 900 s Gnadenfrist:
# lieber eine Viertelstunde ueber dem Limit als ein abgeschnittenes WARC, das
# der URL-basierte Seencheck danach nie neu erfasst. Wer es eilig hat, senkt den
# Wert in zeno-inbox.conf und nimmt Stummel in der Quarantaene in Kauf.
: "${TIME_LIMIT_GRACE:=900}"

# Dateinamensmuster, die nie gecrawlt werden. Alles mit dem Praefix 'private-'
# bleibt liegen -- dort stecken private Browsing-Historie und interne Hosts
# (die Safari-Dumps sind nur der bekannteste Fall).
SKIP_GLOBS=(
    "private-*"
    "_*"
)

# Ordner im Bucket, die nicht automatisch abgearbeitet werden (Pfad-Praefix mit
# abschliessendem '/', z. B. "obstdoc/"). -F <liste> geht daran vorbei.
SKIP_PREFIXES=()

CONFIG_FILE="${ZENO_INBOX_CONF:-$ZENO_HOME/zeno-inbox.conf}"
if [[ -f "$CONFIG_FILE" ]]; then
    # shellcheck disable=SC1090
    source "$CONFIG_FILE"
fi

# -- Optionen ------------------------------------------------------------------
DRY_RUN=0; ONLY_FILE=""; LIMIT=0; FRESH_JOB=0; TIME_LIMIT=""
KEEP_SOURCE=0; KEEP_WARCS=0; USE_TUI=0; VERBOSE=0

usage() { grep '^#' "$0" | grep -v '^#!/' | sed 's/^# \{0,1\}//'; exit 0; }

while getopts ":nF:L:j:fT:kKtvh" opt; do
    case $opt in
        n) DRY_RUN=1 ;;
        F) ONLY_FILE="$OPTARG" ;;
        L) LIMIT="$OPTARG" ;;
        j) JOB="$OPTARG" ;;
        f) FRESH_JOB=1 ;;
        T) TIME_LIMIT="$OPTARG" ;;
        k) KEEP_SOURCE=1 ;;
        K) KEEP_WARCS=1 ;;
        t) USE_TUI=1 ;;
        v) VERBOSE=1 ;;
        h) usage ;;
        :) echo "Option -$OPTARG braucht ein Argument." >&2; exit 2 ;;
        \?) echo "Unbekannte Option: -$OPTARG" >&2; exit 2 ;;
    esac
done
shift $((OPTIND - 1))

# -- Ausgabe -------------------------------------------------------------------
if [[ -t 1 ]]; then
    RED=$'\033[0;31m'; GREEN=$'\033[0;32m'; YELLOW=$'\033[1;33m'
    CYAN=$'\033[0;36m'; BOLD=$'\033[1m'; RESET=$'\033[0m'
else
    RED=''; GREEN=''; YELLOW=''; CYAN=''; BOLD=''; RESET=''
fi

LOGFILE="$WORKDIR/zeno-inbox.log"

# Jede Meldung geht auf stdout und -- sobald WORKDIR existiert -- ins Logfile.
say() {
    local colour="$1" tag="$2"; shift 2
    local stamp; stamp="$(date '+%Y-%m-%d %H:%M:%S')"
    printf '%s[%s]%s %s%s\n' "$colour" "$stamp" "$RESET" "${tag:+$tag }" "$*"
    if [[ -d "$WORKDIR" ]]; then
        printf '[%s] %s%s\n' "$stamp" "${tag:+$tag }" "$*" >> "$LOGFILE"
    fi
}
log()  { say "$CYAN"   ""       "$@"; }
ok()   { say "$GREEN"  "[OK]"   "$@"; }
warn() { say "$YELLOW" "[WARN]" "$@"; }
fail() { say "$RED"    "[FAIL]" "$@"; }

run() {
    if [[ $DRY_RUN -eq 1 ]]; then
        printf '  [dry-run] %s\n' "$*"
        return 0
    fi
    "$@"
}

# -- Preflight -----------------------------------------------------------------
for f in "$ZENO_BIN" "$ZENO_CONFIG" "$EXCLUSIONS" "$NORMALIZER"; do
    if [[ ! -e "$f" ]]; then
        echo "Fehlt: $f" >&2; exit 1
    fi
done
for t in rclone python3 flock timeout curl; do
    command -v "$t" >/dev/null || { echo "Fehlt im PATH: $t" >&2; exit 1; }
done

mkdir -p "$WORKDIR/runs"

# Ins eigene Home wechseln. Zeno legt seine Jobs unter <cwd>/jobs/ ab, und bei
# 'sudo -u archive' ohne -i bleibt cwd sonst im Home des Aufrufers stehen -- dort
# darf archive nicht lesen, woran schon ein simples 'find' scheitert.
cd "$ZENO_HOME"

# Nur ein Lauf gleichzeitig -- sonst kollidieren zwei Zeno-Prozesse auf
# derselben Queue-Datenbank und demselben Seencheck.
LOCKFILE="$WORKDIR/.lock"
exec 9>"$LOCKFILE"
if ! flock -n 9; then
    echo "Ein anderer Lauf haelt $LOCKFILE -- Abbruch." >&2
    exit 3
fi

# Der CDX-Dedupe-Server ist kein harter Blocker, aber ohne ihn wird jeder
# Payload erneut gespeichert. Das soll man merken, bevor 20 GB geschrieben sind.
CDX_SERVER="$(sed -n 's/^warc-cdx-dedupe-server:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' "$ZENO_CONFIG" | head -1)"
if [[ -n "$CDX_SERVER" ]]; then
    if ! curl -sS -o /dev/null --max-time 10 "$CDX_SERVER" 2>/dev/null; then
        warn "CDX-Dedupe-Server $CDX_SERVER antwortet nicht -- es wird ohne Dedupe gecrawlt."
    fi
fi

FREE_GB="$(df -BG --output=avail "$ZENO_HOME" | tail -1 | tr -dc '0-9')"
if [[ -n "$FREE_GB" && "$FREE_GB" -lt "$MIN_SPACE_GB" ]]; then
    fail "Nur ${FREE_GB} GB frei auf $ZENO_HOME, Minimum ist ${MIN_SPACE_GB} GB."
    exit 4
fi

# -- Sperrliste holen ----------------------------------------------------------
# Zeno bekommt genau eine --exclusion-file. Die zentrale Liste wird deshalb
# einmal pro Lauf geholt und mit der lokalen exclusions.txt zu einer Datei
# zusammengeschrieben; beide Formate sind identisch (ein RE2-Regex je Zeile,
# '#' und Leerzeilen ueberspringt Zeno selbst).
EXCLUSIONS_MERGED="$EXCLUSIONS"

# Zeilen zaehlen, die wirklich ein Muster sind.
count_patterns() { grep -cve '^[[:space:]]*$' -e '^[[:space:]]*#' "$1" 2>/dev/null || true; }

if [[ -n "$EXCLUSIONS_URL" ]]; then
    fetched="$(mktemp)"
    remote_list=""
    if curl -fsS --max-time "$EXCLUSIONS_TIMEOUT" -o "$fetched" "$EXCLUSIONS_URL" && [[ -s "$fetched" ]]; then
        if [[ $DRY_RUN -eq 1 ]]; then
            # Der Dry-Run fasst den Cache nicht an, arbeitet aber mit der
            # frisch geholten Liste, damit die Zahlen unten stimmen.
            remote_list="$fetched"
        else
            mv "$fetched" "$EXCLUSIONS_CACHE"
            remote_list="$EXCLUSIONS_CACHE"
        fi
        log "Sperrliste $EXCLUSIONS_URL geholt ($(count_patterns "$remote_list") Muster)."
    else
        rm -f "$fetched"
        if [[ -s "$EXCLUSIONS_CACHE" ]]; then
            remote_list="$EXCLUSIONS_CACHE"
            warn "Sperrliste $EXCLUSIONS_URL nicht erreichbar -- benutze Kopie vom $(date -r "$EXCLUSIONS_CACHE" '+%Y-%m-%d %H:%M') ($(count_patterns "$remote_list") Muster)."
        else
            fail "Sperrliste $EXCLUSIONS_URL nicht erreichbar und keine Kopie unter $EXCLUSIONS_CACHE -- Abbruch, statt ohne die zentralen Sperren zu crawlen."
            exit 6
        fi
    fi

    EXCLUSIONS_MERGED="$WORKDIR/exclusions-merged.txt"
    {
        printf '# Erzeugt von zeno-inbox.sh -- nicht von Hand bearbeiten.\n'
        printf '\n# --- %s ---\n' "$EXCLUSIONS"
        cat "$EXCLUSIONS"
        printf '\n# --- %s (%s) ---\n' "$EXCLUSIONS_URL" "$remote_list"
        cat "$remote_list"
    } > "$EXCLUSIONS_MERGED"
    # Kein 'cond && cmd': unter set -e beendet ein falscher Test das Skript.
    if [[ "$remote_list" == "$fetched" ]]; then rm -f "$fetched"; fi
fi

# -- Hilfsfunktionen -----------------------------------------------------------

# Bucket-Pfad in einen dateisystem- und WARC-tauglichen Namen verwandeln.
slugify() {
    printf '%s' "$1" \
        | tr 'A-Z' 'a-z' \
        | tr -c 'a-z0-9' '-' \
        | sed 's/-\{2,\}/-/g; s/^-//; s/-$//' \
        | cut -c1-60
}

# Trifft der Basename eines der SKIP_GLOBS?
is_skipped() {
    local base="$1" glob
    for glob in "${SKIP_GLOBS[@]}"; do
        # shellcheck disable=SC2053
        if [[ "$base" == $glob ]]; then return 0; fi
    done
    return 1
}

# Liegt der Pfad unter einem der SKIP_PREFIXES?
is_skipped_prefix() {
    local path="$1" prefix
    for prefix in "${SKIP_PREFIXES[@]}"; do
        if [[ -n "$prefix" && "$path" == "$prefix"* ]]; then return 0; fi
    done
    return 1
}

# Queue-Rueckstand abgebrochener Laeufe loeschen.
#
# Zeno haelt die Queue des Jobs in jobs/<job>/lq.db (SQLite, Tabelle 'urls' mit
# status FRESH/CLAIMED/DONE) und loescht daraus jede abgearbeitete URL. Bricht
# ein Lauf ab (-T, OOM, Ctrl-C), bleibt der Rest stehen -- und der NAECHSTE Lauf
# arbeitet diesen Backlog zuerst ab, mit den Hops, die die URLs damals bekommen
# haben. --max-hops 0 verhindert nur *neue* Outlinks, nicht das Abarbeiten alter.
#
# Genau das ist am 14.09.2026 passiert: der abgebrochene August-Lauf hatte
# 148.261 offene URLs (alle hops=1) in jobs/inbox/lq.db zurueckgelassen, und
# jeder folgende Lauf crawlte sie unter dem WARC-Praefix einer voellig anderen
# Liste -- ein einzelner Seed auf github.com zog so hunderte rvroger.co.uk-Seiten
# und BigCommerce-CDN-Bilder eines Baumschulen-Shops nach sich.
#
# Die Queue wird deshalb vor jedem Lauf geleert; die Seeds dieses Laufs traegt
# Zeno danach selbst wieder ein. Der Seencheck liegt in einer eigenen Datenbank
# (jobs/<job>/seencheck/) und bleibt bewusst unangetastet -- er ist es, der
# wiederholte Laeufe billig macht. Unter flock ist dabei sicher kein Zeno aktiv.
purge_queue() {
    local db="$ZENO_HOME/jobs/$1/lq.db" left
    [[ -f "$db" ]] || return 0
    if ! left="$(python3 - "$db" <<'PY'
import sqlite3, sys

db = sqlite3.connect(sys.argv[1])
try:
    left = db.execute("SELECT count(*) FROM urls").fetchone()[0]
    if left:
        db.execute("DELETE FROM urls")
        db.commit()
        db.execute("VACUUM")
finally:
    db.close()
print(left)
PY
)"; then
        fail "  Queue $db laesst sich nicht leeren -- Abbruch, statt den Rueckstand frueherer Laeufe zu crawlen."
        return 1
    fi
    if [[ -n "$left" && "$left" != "0" ]]; then
        warn "  $left uebrige Queue-URL(s) aus abgebrochenen Laeufen verworfen."
    fi
    return 0
}

# Reste abgebrochener Laeufe wegraeumen.
#
# (a) Verwaiste *.warc.gz.open: Zeno nimmt sie nie wieder auf (jeder Lauf
#     schreibt neue Dateien) und das Skript laedt sie nicht hoch. Entstanden
#     sind sie durch den SIGKILL nach abgelaufenem -T (siehe TIME_LIMIT_GRACE).
#     Geloescht werden sie trotzdem nicht, sondern nach $WORKDIR/quarantine/
#     geschoben: der Seencheck ist URL-basiert und merkt sich die im Stummel
#     enthaltenen URLs, ein Wiederholungslauf derselben Liste erfasst sie also
#     *nicht* neu -- der Stummel ist die einzige Kopie. Bis zum Abbruch sind die
#     Records lesbar ('gzip -dc stummel.warc.gz.open > teil.warc'); pruefen und
#     dann loeschen ist Betreibersache.
# (b) Temp-Puffer von --warc-on-disk: reine Arbeitsdateien, koennen weg.
cleanup_aborted_runs() {
    local job="$1" warcdir="$ZENO_HOME/jobs/$1/warcs" dest n
    if [[ -d "$warcdir" ]]; then
        n="$(find "$warcdir" -maxdepth 1 -name '*.warc.gz.open' | wc -l | tr -d ' ')" || n=0
        if [[ "${n:-0}" -gt 0 ]]; then
            dest="$WORKDIR/quarantine/$job"
            mkdir -p "$dest"
            find "$warcdir" -maxdepth 1 -name '*.warc.gz.open' -exec mv -f {} "$dest/" \;
            warn "  $n verwaiste(s) *.warc.gz.open aus abgebrochenen Laeufen nach $dest/ geschoben."
        fi
    fi
    if [[ -d "$ZENO_HOME/jobs/$job/temp" ]]; then
        n="$(find "$ZENO_HOME/jobs/$job/temp" -maxdepth 1 -name 'warc-*' -print -delete 2>/dev/null | wc -l | tr -d ' ')" || n=0
        if [[ "${n:-0}" -gt 0 ]]; then
            log "  $n verwaiste Temp-Puffer (--warc-on-disk) aus abgebrochenen Laeufen entfernt."
        fi
    fi
}

# Einmal-Jobs aufraeumen (jobs/$JOB-<runid>/).
#
# cleanup_aborted_runs wirkt pro Job-Name -- ein Einmal-Job (-f oder Merkliste)
# heisst aber jedes Mal anders, also wuerde kein spaeterer Lauf seine Reste je
# wiedersehen: abgeschnittene WARCs blieben fuer immer unbemerkt liegen und pro
# Fehlversuch kaeme ein Verzeichnis mit eigenem Seencheck dazu. Unter flock
# laeuft kein Zeno, hier kann also sofort aufgeraeumt werden. Fertig
# geschriebene, noch nicht hochgeladene WARCs werden respektiert: dann bleibt
# das Verzeichnis stehen und es gibt eine Warnung.
cleanup_oneoff_jobs() {
    local d base moved keep
    shopt -s nullglob
    for d in "$ZENO_HOME/jobs/$JOB-"*/; do
        d="${d%/}"
        base="${d##*/}"
        keep=0; moved=0
        if [[ -d "$d/warcs" ]]; then
            if find "$d/warcs" -maxdepth 1 -name '*.warc.gz' -size +"${MIN_WARC_BYTES}"c 2>/dev/null | grep -q .; then
                keep=1
            else
                moved="$(find "$d/warcs" -maxdepth 1 -name '*.warc.gz.open' 2>/dev/null | wc -l | tr -d ' ')" || moved=0
                if [[ "${moved:-0}" -gt 0 ]]; then
                    mkdir -p "$WORKDIR/quarantine/$base"
                    find "$d/warcs" -maxdepth 1 -name '*.warc.gz.open' -exec mv -f {} "$WORKDIR/quarantine/$base/" \; 2>/dev/null
                fi
            fi
        fi
        if [[ $keep -eq 1 ]]; then
            warn "  Einmal-Job $base enthaelt nicht hochgeladene WARCs -- $d bleibt stehen."
            continue
        fi
        rm -rf -- "$d"
        if [[ "${moved:-0}" -gt 0 ]]; then
            warn "  Einmal-Job $base aufgeraeumt, $moved abgeschnittene(s) WARC nach $WORKDIR/quarantine/$base/ geschoben."
        else
            log "  Einmal-Job $base aufgeraeumt."
        fi
    done
    shopt -u nullglob
}

# Abbruch-Verwaltung: welche Liste braucht beim naechsten Versuch einen
# frischen Job?
#
# Der Seencheck von Zeno ist URL-basiert (FNV-Hash der URL,
# jobs/<job>/seencheck/, preprocessor/seencheck/seencheck.go) und merkt sich
# jede URL, die Zeno *angefasst* hat -- auch wenn das WARC danach per SIGKILL
# abgeschnitten wurde. Ein normaler Wiederholungslauf derselben Liste laedt dann
# nichts mehr herunter, schreibt pro Pool-Slot eine leere WARC-Huelle, die das
# Skript verwirft, und legt die Liste als erledigt nach _done/ -- der Inhalt ist
# unwiederbringlich weg. Genau so ist es am 15.09.2026 mit zwei GitHub-Listen
# passiert, nachdem ihre ersten Laeufe am Vortag ins Zeitlimit gelaufen waren.
#
# Abgeschlossen-Lauefe brauchen das nicht: deren WARCs liegen fertig im
# WARC-Verzeichnis und der naechste Lauf laedt sie hoch (deshalb wird nur bei
# einem fehlgeschlagenen *Crawl* gemerkt, nicht bei einem fehlgeschlagenen
# Upload oder beim Verschieben nach _done/).
mark_needs_fresh() {
    printf '%s\n' "$1" >> "$NEEDS_FRESH"
}

# Steht die Liste auf der Merkliste? Dann wird sie dort gestrichen und der
# Aufrufer nimmt einen frischen Job. $2 = 1 (Dry-Run) prueft nur und laesst die
# Merkliste unangetastet -- ein -n darf keinen Zustand veraendern.
takes_fresh_job() {
    [[ -f "$NEEDS_FRESH" ]] || return 1
    grep -Fxq -- "$1" "$NEEDS_FRESH" || return 1
    [[ "${2:-0}" == "1" ]] && return 0
    # grep -Fxv liefert 1, wenn nichts uebrig bleibt -- das ist hier Erfolg.
    grep -Fxv -- "$1" "$NEEDS_FRESH" > "$NEEDS_FRESH.tmp" || true
    mv -f "$NEEDS_FRESH.tmp" "$NEEDS_FRESH"
    return 0
}

# -- Zu verarbeitende Listen einsammeln ----------------------------------------
CANDIDATES=()
if [[ -n "$ONLY_FILE" ]]; then
    CANDIDATES=("$ONLY_FILE")
else
    # Erst in eine Datei schreiben, dann lesen: bei 'while read < <(rclone ...)'
    # verschwindet ein Fehler von rclone lautlos und der Lauf meldet faelschlich
    # "nichts zu tun".
    SKIPPED_PREFIX=0
    LISTING="$(mktemp)"
    trap 'rm -f "$LISTING"' EXIT
    if ! rclone lsf -R --files-only --include "*.txt" "$BUCKET_IN" | sort > "$LISTING"; then
        fail "Bucket $BUCKET_IN laesst sich nicht auflisten -- Zugriffsrechte des rclone-Keys pruefen."
        exit 5
    fi
    while IFS= read -r path; do
        [[ -n "$path" ]] || continue
        case "$path" in
            "$DONE_PREFIX"/*|_skipped/*|_failed/*) continue ;;
        esac
        # Ohne Log-Zeile je Datei: unter obstdoc/ liegen ueber 2000 Listen.
        if is_skipped_prefix "$path"; then
            SKIPPED_PREFIX=$((SKIPPED_PREFIX + 1))
            continue
        fi
        base="${path##*/}"
        if is_skipped "$base"; then
            log "uebersprungen (Muster): $path"
            continue
        fi
        CANDIDATES+=("$path")
    done < "$LISTING"
    if [[ $SKIPPED_PREFIX -gt 0 ]]; then
        log "uebersprungen (Ordner ${SKIP_PREFIXES[*]}): $SKIPPED_PREFIX Liste(n)"
    fi
fi

printf '\n%szeno-inbox%s\n' "$BOLD" "$RESET"
printf "Bucket     : %s\n" "$BUCKET_IN"
printf "WARC-Ziel  : %s\n" "$WARC_OUT"
printf "Zeno-Job   : %s\n" "$([[ $FRESH_JOB -eq 1 ]] && echo "frisch pro Liste" || echo "$JOB")"
printf "Crawl      : max-hops %s (0 = keine Outlinks), %s Worker, %s Assets/Worker, %s req/s/Host\n" \
    "$MAX_HOPS" "$WORKERS" "$ASSETS" "$RL_REFILL"
printf "Sperren    : %s Muster (%s)\n" \
    "$(count_patterns "$EXCLUSIONS_MERGED")" \
    "$([[ "$EXCLUSIONS_MERGED" == "$EXCLUSIONS" ]] && echo "nur lokal" || echo "lokal + $EXCLUSIONS_URL")"
printf "Listen     : %d\n" "${#CANDIDATES[@]}"
if [[ $DRY_RUN -eq 1 ]]; then printf '%sDRY RUN -- es wird nichts geschrieben%s\n' "$YELLOW" "$RESET"; fi
echo

if [[ ${#CANDIDATES[@]} -eq 0 ]]; then
    log "Nichts zu tun."
    exit 0
fi

# -- Eine Liste abarbeiten -----------------------------------------------------
DONE=0; FAILED=0; EMPTY=0

process_list() {
    local path="$1"
    local base="${path##*/}"
    local slug runid rundir job warc_prefix warcdir month fresh_why
    slug="$(slugify "$path")"
    runid="${slug}-$(date +%Y%m%dT%H%M%S)"
    rundir="$WORKDIR/runs/$runid"
    month="$(date +%Y-%m)"

    fresh_why=""
    if [[ $FRESH_JOB -eq 1 ]]; then
        job="${JOB}-${runid}"; fresh_why=" (frisch gewuenscht, -f)"
    elif takes_fresh_job "$path" "$DRY_RUN"; then
        job="${JOB}-${runid}"
        fresh_why=" (frisch: der vorherige Lauf dieser Liste wurde abgebrochen, der Seencheck wuerde ihre URLs ueberspringen)"
    else
        job="$JOB"
    fi
    warcdir="$ZENO_HOME/jobs/$job/warcs"

    # Zeno haengt an den Prefix Zeitstempel, laufende Nummer und Hostnamen an.
    warc_prefix="$(printf 'INBOX-%s' "$slug" | tr 'a-z' 'A-Z' | cut -c1-48)"

    log "${BOLD}${path}${RESET}"
    log "  Lauf: $runid  Job: $job$fresh_why"

    if [[ $DRY_RUN -eq 0 ]]; then mkdir -p "$rundir"; fi

    # 1. Herunterladen -------------------------------------------------------
    if ! run rclone copyto "$BUCKET_IN/$path" "$rundir/raw.txt"; then
        fail "  Download fehlgeschlagen: $path"
        FAILED=$((FAILED + 1)); return 0
    fi

    # 2. Normalisieren und filtern -------------------------------------------
    local seeds=0
    if [[ $DRY_RUN -eq 0 ]]; then
        if ! python3 "$NORMALIZER" "$rundir/raw.txt" \
                --stats-json "$rundir/stats.json" \
                > "$rundir/seeds.txt" 2> "$rundir/normalize.log"; then
            fail "  Normalisierung fehlgeschlagen -- siehe $rundir/normalize.log"
            FAILED=$((FAILED + 1)); return 0
        fi
        sed 's/^/    /' "$rundir/normalize.log"
        seeds="$(wc -l < "$rundir/seeds.txt" | tr -d ' ')"
    else
        printf '  [dry-run] python3 %s %s > %s\n' "$NORMALIZER" "$rundir/raw.txt" "$rundir/seeds.txt"
        seeds=1
    fi

    if [[ "$seeds" -eq 0 ]]; then
        warn "  Keine brauchbaren URLs uebrig -- Liste wird als erledigt abgelegt."
        EMPTY=$((EMPTY + 1))
        if [[ $KEEP_SOURCE -eq 0 ]]; then
            run rclone moveto "$BUCKET_IN/$path" "$BUCKET_IN/$DONE_PREFIX/$month/$path" || true
        fi
        return 0
    fi

    # 3. Crawlen --------------------------------------------------------------
    # Vor dem Start die Reste frueherer Abbrueche beseitigen: Queue-Rueckstand
    # und verwaiste WARC-Stummel (Funktionen oben).
    if [[ $DRY_RUN -eq 0 ]]; then
        if ! purge_queue "$job"; then
            FAILED=$((FAILED + 1)); return 0
        fi
        cleanup_aborted_runs "$job"
        cleanup_oneoff_jobs
    fi

    local -a zargs=(
        get list "$rundir/seeds.txt"
        --config-file       "$ZENO_CONFIG"
        --job               "$job"
        --warc-prefix       "$warc_prefix"
        --warc-operator     "$OPERATOR"
        --warc-pool-size    "$WARC_POOL"
        --warc-size         "$WARC_SIZE_MB"
        --max-hops          "$MAX_HOPS"
        --workers           "$WORKERS"
        --max-concurrent-assets "$ASSETS"
        --rate-limit-capacity   "$RL_CAPACITY"
        --rate-limit-refill-rate "$RL_REFILL"
        --max-content-length "$MAX_CONTENT_MB"
        --min-space-required "$MIN_SPACE_GB"
        --conn-read-deadline "$CONN_READ_DEADLINE"
        --capture-alternate-pages
        --exclusion-file    "$EXCLUSIONS_MERGED"
        --log-file-output-dir "$rundir/logs"
        --no-color-logs
    )
    # Ohne --warc-on-disk haelt Zeno jeden Payload komplett im RAM. Bei 20
    # Workern und mehreren hundert MB grossen PDFs ist das der schnellste Weg
    # in den OOM-Killer; die 15 GB dieser Maschine reichen dafuer nicht.
    if [[ "$WARC_ON_DISK" == "1" ]]; then zargs+=(--warc-on-disk); fi

    # Kein 'cond && cmd' hier: unter set -e beendet ein falscher Test das Skript.
    if [[ $USE_TUI -eq 1 ]];   then zargs+=(--tui); fi
    if [[ $VERBOSE -eq 1 ]];   then zargs+=(--log-level debug); fi

    local -a zcmd=("$ZENO_BIN" "${zargs[@]}")
    if [[ -n "$TIME_LIMIT" ]]; then
        zcmd=(timeout --signal=INT --kill-after="${TIME_LIMIT_GRACE}s" "${TIME_LIMIT}s" "${zcmd[@]}")
        log "  Zeitlimit: ${TIME_LIMIT}s, danach SIGINT, nach weiteren ${TIME_LIMIT_GRACE}s SIGKILL."
    fi

    log "  Zeno startet ($seeds Seeds)..."
    local started rc=0; started="$(date +%s)"
    # cd, damit Zeno seine Jobs unter $ZENO_HOME/jobs/ anlegt.
    if [[ $DRY_RUN -eq 1 ]]; then
        printf '  [dry-run] (cd %s && %s)\n' "$ZENO_HOME" "${zcmd[*]}"
    else
        ( cd "$ZENO_HOME" && "${zcmd[@]}" ) || rc=$?
    fi
    local elapsed=$(( $(date +%s) - started ))

    if [[ $rc -ne 0 ]]; then
        # 124 = timeout hat SIGINT geschickt, 137 = danach SIGKILL.
        if [[ $rc -eq 124 || $rc -eq 137 ]]; then
            fail "  Zeitlimit nach ${elapsed}s erreicht, Crawl abgebrochen -- Liste bleibt im Bucket."
        else
            fail "  Zeno-Lauf fehlgeschlagen (exit $rc) -- Liste bleibt im Bucket."
        fi
        # Ein Abbruch heisst bei Zeno praktisch immer SIGKILL: die WARCs liegen
        # als abgeschnittene *.warc.gz.open herum und werden nie fertig. Der
        # naechste Lauf schiebt sie in die Quarantaene (cleanup_aborted_runs).
        if [[ -d "$warcdir" && $DRY_RUN -eq 0 ]]; then
            local open_now
            open_now="$(find "$warcdir" -maxdepth 1 -name '*.warc.gz.open' | wc -l | tr -d ' ')" || open_now=0
            if [[ "${open_now:-0}" -gt 0 ]]; then
                warn "  $open_now abgeschnittene *.warc.gz.open unter $warcdir -- der naechste Lauf schiebt sie nach $WORKDIR/quarantine/$job/."
            fi
        fi
        # Der naechste Versuch dieser Liste braucht einen frischen Job, sonst
        # ueberspringt der Seencheck ihre URLs und sie wandert inhaltlos nach
        # _done/ (siehe mark_needs_fresh).
        mark_needs_fresh "$path"
        warn "  $path steht auf $NEEDS_FRESH -- der naechste Versuch laeuft mit frischem Job."
        FAILED=$((FAILED + 1)); return 0
    fi
    log "  Crawl fertig nach ${elapsed}s."

    # 3b. Leere WARC-Huellen verwerfen ----------------------------------------
    # Hat der Seencheck alles schon gesehen -- oder hat kein Ziel etwas
    # Verwertbares geliefert --, schreibt Zeno trotzdem je Pool-Slot eine
    # WARC-Datei, die nur den warcinfo-Record enthaelt.
    if [[ -d "$warcdir" && $DRY_RUN -eq 0 ]]; then
        local empties
        empties="$(find "$warcdir" -name '*.warc.gz' -size -"${MIN_WARC_BYTES}"c -print -delete 2>/dev/null | wc -l | tr -d ' ')" || empties=0
        if [[ "$empties" -gt 0 ]]; then
            log "  $empties leere WARC-Huelle(n) verworfen (nur warcinfo, < ${MIN_WARC_BYTES} Byte)."
        fi
    fi

    # 3c. Pruefen, ob ueberhaupt etwas erfasst wurde ---------------------------
    # Zeno exit 0 heisst nicht "Inhalt im WARC". Zwei Faehlle, beide still:
    #   - Der Seencheck hat alles uebersprungen (URLs sind laengst erfasst).
    #     In Ordnung -- es gibt nichts zu tun.
    #   - Die Ziele haben nur Fehler geliefert. HTTP 429 steht in Zenos
    #     Default --warc-discard-status und wird nie geschrieben; nach fuenf
    #     Fehlversuchen ist die URL "retries exceeded" und ebenfalls weg. Der
    #     Seencheck hat sie aber schon als gesehen markiert (preprocessor, vor
    #     dem Abruf). Ergebnis ohne diese Pruefung: exit 0, zwei leere Hullen
    #     geloescht, Liste nach _done/, Inhalt fuer immer verloren.
    # Github.com ist der bekannte Fall: es antwortet Zeno mit 429, waehrend
    # curl vom selben Host 200 bekommt (gowarc faelscht per uTLS einen
    # Chrome-120-ClientHello, bietet darin aber nur ALPN http/1.1 an -- genau
    # diese Kombination erkennen Bot-Sperren, siehe gowarc customTLSSpec.go:45).
    local archived=0 zerrors=0
    if [[ $DRY_RUN -eq 0 ]]; then
        archived="$(cat "$rundir"/logs/*.log 2>/dev/null | grep -c 'msg="url archived"')" || archived=0
        zerrors="$(cat "$rundir"/logs/*.log 2>/dev/null | grep -cE 'msg="retries exceeded"|blocked by DiscardHook|msg="item failed"')" || zerrors=0
        if [[ "$archived" -eq 0 && "$zerrors" -gt 0 ]]; then
            fail "  Nichts archiviert, $zerrors Fehlermeldung(en) im Zeno-Log: Die Ziele haben blockiert oder nur verworfene Antworten geliefert (z.B. HTTP 429). Liste bleibt im Bucket, naechster Versuch mit frischem Job."
            mark_needs_fresh "$path"
            FAILED=$((FAILED + 1)); return 0
        fi
        if [[ "$archived" -eq 0 ]]; then
            # "Alles schon erfasst" stimmt nur, wenn die Inhalte auch wirklich im
            # Archiv liegen. Der Seencheck markiert URLs bereits im Preprocessor,
            # also *vor* dem Abruf -- auch solche, deren Antwort danach verworfen
            # wurde (429) oder deren WARC per SIGKILL abgeschnitten ist.
            # Stichprobe beim CDX-Dedupe-Server: der wird aus hochgeladenen WARCs
            # gefuettert und kennt eine URL nur, wenn ihr Inhalt im Archiv liegt.
            local checked=0 known=0 unknown=0 u
            if [[ -n "$CDX_SERVER" && -f "$rundir/seeds.txt" ]]; then
                while IFS= read -r u && [[ $checked -lt 20 ]]; do
                    [[ -n "$u" ]] || continue
                    checked=$((checked + 1))
                    if curl -sS --max-time 15 -G --data-urlencode "url=$u" \
                            --data-urlencode "limit=-1" \
                            "$CDX_SERVER/web/timemap/cdx" 2>/dev/null | grep -q .; then
                        known=$((known + 1))
                    else
                        unknown=$((unknown + 1))
                    fi
                done < "$rundir/seeds.txt"
            fi
            if [[ $unknown -gt 0 ]]; then
                warn "  Keine URL archiviert: $known/$checked Seed(s) laut Seencheck erfasst, aber $unknown kennt der CDX-Server nicht -- ein frueherer Lauf ist wohl mit verworfener Antwort oder abgeschnittenem WARC gestorben. Nachziehen: echo '$path' >> $NEEDS_FRESH"
                printf '%s\n' "$path" >> "$WORKDIR/review-seencheck.txt"
            elif [[ $checked -gt 0 ]]; then
                log "  Keine URL archiviert: alle $checked geprueften Seeds sind erfasst (Seencheck, vom CDX-Server bestaetigt)."
            else
                log "  Keine URL archiviert und keine Fehler: alle Seeds waren bereits erfasst (Seencheck)."
            fi
        elif [[ "$zerrors" -gt 0 ]]; then
            warn "  $archived URL(s) archiviert, aber $zerrors Fehlermeldung(en) im Zeno-Log -- einzelne Seeds koennen fehlen."
        fi
    fi

    # 4. WARCs hochladen ------------------------------------------------------
    # Nur abgeschlossene Dateien: solange Zeno schreibt, heissen sie *.warc.gz.open.
    if [[ $KEEP_WARCS -eq 0 ]]; then
        if [[ -d "$warcdir" ]] || [[ $DRY_RUN -eq 1 ]]; then
            local open_left=0
            if [[ -d "$warcdir" ]]; then
                open_left="$(find "$warcdir" -name '*.warc.gz.open' 2>/dev/null | wc -l | tr -d ' ')" || open_left=0
            fi
            if [[ "$open_left" -gt 0 ]]; then
                warn "  $open_left unfertige *.warc.gz.open bleiben liegen (Lauf abgebrochen?) -- der naechste Lauf schiebt sie in die Quarantaene."
            fi
            if ! run rclone move "$warcdir" "$WARC_OUT/$month/" \
                    --include "*.warc.gz" --include "*.cdx" \
                    --stats-one-line --stats 30s; then
                fail "  Upload der WARCs fehlgeschlagen -- Liste bleibt im Bucket."
                FAILED=$((FAILED + 1)); return 0
            fi
        else
            warn "  Kein WARC-Verzeichnis unter $warcdir -- nichts hochzuladen."
        fi

        # Seeds, Statistik und Zeno-Log als Beleg neben die WARCs legen.
        if [[ "$UPLOAD_META" == "1" ]]; then
            run rclone copy "$rundir" "$WARC_OUT/$month/_meta/$runid/" \
                --exclude "raw.txt" --stats-one-line || \
                warn "  Metadaten-Upload fehlgeschlagen (nicht kritisch)."
        fi
    fi

    # 5. Quelldatei als erledigt markieren ------------------------------------
    if [[ $KEEP_SOURCE -eq 0 ]]; then
        if ! run rclone moveto "$BUCKET_IN/$path" "$BUCKET_IN/$DONE_PREFIX/$month/$path"; then
            fail "  Verschieben nach $DONE_PREFIX/ fehlgeschlagen -- Liste wird beim naechsten Lauf erneut gecrawlt."
            FAILED=$((FAILED + 1)); return 0
        fi
    fi

    # 6. Einmal-Job aufraeumen ------------------------------------------------
    # -f und die Merkliste legen pro Liste ein eigenes Job-Verzeichnis an
    # (jobs/inbox-<runid>/ mit eigenem Seencheck). Nach erfolgreichem Abschluss
    # braucht es niemand mehr: die WARCs sind hochgeladen, und der Seencheck
    # eines Einmal-Jobs wird nie wieder gelesen. Ohne dieses Aufraeumen bleibt
    # pro abgebrochenem Versuch ein Verzeichnis liegen. Bei -k/-K (Testlaeufe)
    # bleibt alles stehen, damit man nachsehen kann.
    if [[ "$job" != "$JOB" && $KEEP_WARCS -eq 0 && $KEEP_SOURCE -eq 0 && $DRY_RUN -eq 0 ]]; then
        if [[ -d "$ZENO_HOME/jobs/$job" ]]; then
            rm -rf -- "$ZENO_HOME/jobs/$job"
            log "  Einmal-Job $ZENO_HOME/jobs/$job entfernt."
        fi
    fi

    ok "  $path erledigt ($seeds Seeds, ${elapsed}s)"
    DONE=$((DONE + 1))
    return 0
}

COUNT=0
for path in "${CANDIDATES[@]}"; do
    if [[ "$LIMIT" -gt 0 && "$COUNT" -ge "$LIMIT" ]]; then
        log "Limit von $LIMIT Listen erreicht -- Rest bleibt fuer den naechsten Lauf."
        break
    fi
    COUNT=$((COUNT + 1))
    process_list "$path"
    echo
done

printf '%s=== Fertig ===%s\n' "$BOLD" "$RESET"
printf "Listen verarbeitet : %d\n" "$COUNT"
printf "Erfolgreich        : %d\n" "$DONE"
printf "Leer (nichts uebrig): %d\n" "$EMPTY"
printf "Fehlgeschlagen     : %d\n" "$FAILED"

if [[ $FAILED -gt 0 ]]; then exit 1; fi
exit 0
