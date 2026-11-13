#!/usr/bin/env python3
"""normalize-urls.py -- eine rohe URL-Liste in eine Zeno-Seed-Liste umwandeln.

Liest eine Textdatei (ein Eintrag pro Zeile), schreibt die bereinigte Seed-Liste
nach stdout und eine Statistik nach stderr.

Regeln:
  * Leerzeilen und '#'-Kommentare fliegen raus.
  * Zeilen ohne Schema bekommen 'https://' vorangestellt (obst-domains.txt-Stil).
  * Nur http/https bleibt uebrig; mailto:, javascript:, data:, file: usw. raus.
  * URLs mit userinfo (https://user:pass@host/) fliegen raus -- die enthalten
    Zugangsdaten und gehoeren nicht in ein WARC.
  * Nicht oeffentlich aufloesbare Ziele fliegen raus: IP-Literale aus privaten,
    Loopback-, Link-Local- oder reservierten Bereichen (v4 und v6) sowie die
    Hostnamen localhost und *.local / *.lan / *.internal / *.home.arpa /
    *.test / *.invalid / *.onion.
  * Fragmente (#anchor) werden abgeschnitten -- sie aendern die Anfrage nicht.
  * URLs laenger als --max-len (Default 4000, entspricht Zenos Grenze) raus.
  * Deduplizierung ueber (Schema, Host, Pfad, Query) unter Erhalt der
    Eingabereihenfolge. http und https gelten bewusst als verschieden.

Aufruf:
    normalize-urls.py roh.txt > seeds.txt
    normalize-urls.py roh.txt --stats-json stats.json > seeds.txt
"""

import argparse
import ipaddress
import json
import re
import sys
from collections import Counter
from urllib.parse import urlsplit, urlunsplit

# Schemata, die in Browser-Exporten und Bookmark-Listen auftauchen und nichts
# sind, was sich abrufen liesse. Alles andere vor einem ':' ohne '//' wird als
# host:port gelesen (example.com:8080/pfad).
NON_WEB_SCHEMES = frozenset((
    "mailto", "javascript", "data", "file", "tel", "sms", "callto", "skype",
    "ftp", "ftps", "sftp", "ssh", "git", "svn", "ws", "wss", "about", "blob",
    "chrome", "chrome-extension", "moz-extension", "safari-extension",
    "view-source", "feed", "magnet", "news", "nntp", "irc", "gopher",
    "itms", "itms-apps", "spotify", "zoommtg", "message", "x-apple-data-detectors",
))
SCHEME_RE = re.compile(r"^([a-zA-Z][a-zA-Z0-9+.\-]*):(//)?")

# Hostname-Suffixe, die nie im oeffentlichen DNS stehen.
PRIVATE_SUFFIXES = (
    ".local",
    ".lan",
    ".internal",
    ".intern",
    ".home.arpa",
    ".test",
    ".invalid",
    ".localdomain",
    ".onion",
)
PRIVATE_HOSTS = ("localhost", "localhost.localdomain")


def host_is_private(host: str) -> bool:
    """True, wenn der Host nicht oeffentlich erreichbar sein kann."""
    if not host:
        return True
    h = host.lower().rstrip(".")

    # IPv6-Literal steht in eckigen Klammern: [::1], [fe80::1]
    if h.startswith("[") and h.endswith("]"):
        h = h[1:-1]
        # Zone-ID (fe80::1%eth0) abschneiden, sonst wirft ip_address
        h = h.split("%", 1)[0]

    try:
        addr = ipaddress.ip_address(h)
    except ValueError:
        pass
    else:
        # is_global deckt privat, loopback, link-local, multicast und
        # reservierte Bereiche in einem Aufwasch ab.
        return not addr.is_global

    if h in PRIVATE_HOSTS:
        return True
    if any(h.endswith(sfx) for sfx in PRIVATE_SUFFIXES):
        return True
    # Ein Label ohne Punkt ist ein interner Kurzname (nas, router, drucker).
    if "." not in h:
        return True
    return False


def normalize(line: str, max_len: int):
    """Eine Rohzeile in (url, key) verwandeln oder (None, grund) zurueckgeben."""
    s = line.strip()
    if not s or s.startswith("#"):
        return None, "leer/kommentar"

    # Manche Exporte packen die URL in Anfuehrungszeichen oder spitze Klammern.
    s = s.strip("\"'<>")
    if not s:
        return None, "leer/kommentar"

    m = SCHEME_RE.match(s)
    if m and m.group(2):
        # Echtes 'schema://' -- unangetastet lassen, urlsplit prueft es gleich.
        pass
    elif m and m.group(1).lower() in NON_WEB_SCHEMES:
        return None, f"schema:{m.group(1).lower()}"
    elif s.startswith("//"):
        s = "https:" + s
    else:
        # Bare Hostnamen/Pfade wie in obst-domains.txt -> https annehmen.
        s = "https://" + s

    try:
        parts = urlsplit(s)
    except ValueError:
        return None, "unparsbar"

    if parts.scheme not in ("http", "https"):
        return None, f"schema:{parts.scheme or 'keins'}"
    if "@" in parts.netloc:
        return None, "userinfo"

    try:
        host = parts.hostname or ""
    except ValueError:
        return None, "unparsbar"
    # hostname() entfernt die Klammern um IPv6 -- fuer die Pruefung wieder dran.
    check_host = f"[{host}]" if ":" in host else host
    if host_is_private(check_host):
        return None, "privater/interner host"

    # Fragment weg, Rest unangetastet lassen (Query-Reihenfolge ist relevant).
    url = urlunsplit((parts.scheme, parts.netloc, parts.path, parts.query, ""))
    if len(url) > max_len:
        return None, "zu lang"

    key = (
        parts.scheme,
        parts.netloc.lower(),
        parts.path.rstrip("/"),
        parts.query,
    )
    return url, key


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("infile", help="Rohe URL-Liste (- fuer stdin)")
    ap.add_argument("--max-len", type=int, default=4000,
                    help="Maximale URL-Laenge (Default: 4000, wie Zeno)")
    ap.add_argument("--stats-json", metavar="FILE",
                    help="Statistik zusaetzlich als JSON hier ablegen")
    args = ap.parse_args()

    fh = sys.stdin if args.infile == "-" else open(args.infile, encoding="utf-8",
                                                   errors="replace")
    seen = set()
    out = []
    total = 0
    dropped = Counter()
    with fh:
        for line in fh:
            total += 1
            url, key = normalize(line, args.max_len)
            if url is None:
                dropped[key] += 1
                continue
            if key in seen:
                dropped["duplikat"] += 1
                continue
            seen.add(key)
            out.append(url)

    sys.stdout.write("\n".join(out))
    if out:
        sys.stdout.write("\n")

    print(f"zeilen gelesen : {total}", file=sys.stderr)
    print(f"seeds behalten : {len(out)}", file=sys.stderr)
    for reason, count in dropped.most_common():
        print(f"  verworfen ({reason}): {count}", file=sys.stderr)

    if args.stats_json:
        with open(args.stats_json, "w", encoding="utf-8") as jf:
            json.dump({"lines": total, "seeds": len(out),
                       "dropped": dict(dropped)}, jf, indent=2)

    return 0


if __name__ == "__main__":
    sys.exit(main())
