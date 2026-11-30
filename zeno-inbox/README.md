# zeno-inbox

Arbeitet URL-Listen aus dem Garage-Bucket `archivebox-in` mit
[Zeno](https://github.com/internetarchive/Zeno) ab und legt die WARC-Dateien in
`zeno:warc/inbox/` ab. Laeuft auf `amanda` als Benutzer `archive`.

```
zeno:archivebox-in/<liste>.txt
        |
        |  rclone copyto
        v
  normalize-urls.py            nur oeffentliche http(s)-URLs, dedupliziert
        |
        v
  Zeno get list                --max-hops 0: nur die gelisteten Seiten,
        |                       keine Outlink-Verfolgung
        |
        +--> zeno:warc/inbox/<JJJJ-MM>/*.warc.gz
        +--> zeno:warc/inbox/<JJJJ-MM>/_meta/<runid>/  (Seeds, Statistik, Log)
        |
        v
zeno:archivebox-in/_done/<JJJJ-MM>/<liste>.txt
```

## Installation

```bash
# als md auf amanda
sudo -u archive mkdir -p /home/archive/zeno-inbox
# Dateien nach /home/archive/zeno-inbox/ kopieren, dann:
sudo -u archive chmod +x /home/archive/zeno-inbox/zeno-inbox.sh
sudo -u archive cp /home/archive/zeno-inbox/zeno-inbox.conf.example /home/archive/zeno-inbox.conf
```

Vorhanden sind bereits `python3`, `flock`, `rclone`,
`/home/archive/go/bin/Zeno` und `/home/archive/zeno-config.yaml`.

Der Zugriff laeuft ueber das rclone-Remote **`zeno`** in
`/home/archive/.config/rclone/rclone.conf` (Endpunkt `http://[::]:3900`, also
der lokale Garage-Knoten). Dahinter steckt der eigens angelegte Garage-Key
`zeno-inbox` mit genau zwei Rechten:

```bash
garage key create zeno-inbox
garage bucket allow --read --write archivebox-in --key zeno-inbox
garage bucket allow --read --write warc         --key zeno-inbox
garage key info zeno-inbox --show-secret    # ID und Secret ins rclone-Remote [zeno]
```

Das bereits vorhandene Remote `garage` (Key `warc-writer`) bleibt unangetastet;
es hat keinen Zugriff auf `archivebox-in`.

## Benutzung

```bash
sudo -iu archive
./zeno-inbox/zeno-inbox.sh -n                          # Dry-Run: was wuerde passieren
./zeno-inbox/zeno-inbox.sh -F 20260606-120948.url.txt  # eine bestimmte Liste
./zeno-inbox/zeno-inbox.sh -t                          # alles offene, mit TUI
./zeno-inbox/zeno-inbox.sh -L 1 -T 3600                # eine Liste, hoechstens 1h
```

Ein `flock` auf `~/inbox/.lock` verhindert parallele Laeufe. Laufprotokoll:
`~/inbox/zeno-inbox.log`, Details je Lauf unter `~/inbox/runs/<runid>/`.

## Welche Dateien verarbeitet werden

| Muster | Verhalten |
|---|---|
| `*.txt` im Bucket-Wurzelverzeichnis oder in Unterpfaden (`obstdoc/urls-*.txt`) | wird gecrawlt |
| `_*` (z. B. `_knutbert-zugriffstest-*`) | uebersprungen -- Zugriffstests, keine URLs |
| `private-*` (z. B. `private-md-safari-*.txt`) | uebersprungen -- alles mit diesem Praefix gilt als privat. Die Safari-Dumps enthalten Browsing-Historie und interne Adressen (`192.168.*`, `fe80::*`, Router-Config-Seiten). Bei Bedarf `SKIP_GLOBS` in der Konfiguration anpassen; die Filter in `normalize-urls.py` und `exclusions.txt` fangen die internen Ziele dann ab. |
| `_done/**`, `_skipped/**`, `_failed/**` | uebersprungen |
| Ordner aus `SKIP_PREFIXES` (auf amanda: `obstdoc/`) | vom automatischen Lauf ausgelassen; einzelne Listen daraus gehen mit `-F` |

Eine Liste gilt erst als erledigt, wenn Crawl **und** Upload **und** das
Verschieben nach `_done/` geklappt haben. Bricht etwas ab, bleibt die Datei im
Eingangskorb und wird beim naechsten Lauf erneut versucht.

## Warum Hop 0

`--max-hops` beschraenkt bei weitem nicht das, was der Name verspricht.
Nachlesbar in Zenos Quelle (v2.0.26, Stand auch in `main`):

- **Assets verbrauchen nie Hops** (`postprocessor/assets.go:158`,
  `shouldExtractAssets` hat keine Hop- oder Tiefenpruefung; Assets erben den
  Hop-Wert des Eltern-Items). Seiten auf Hop 1 ziehen also ihre kompletten
  Requisiten nach sich, `<link rel="alternate">`-Ziele und RSS-Feeds laufen
  als Hop-0-Assets komplett am Hop-Budget vorbei.
- **Links stammen nicht nur aus `<a>`-Tags:** jede `text/*`-Ressource wird auf
  `http(s)://` durchsucht (`extractLinksFromPage` in
  `postprocessor/outlinks.go`) -- also auch CSS- und teils JS-Dateien. Ausserdem
  feiern XML/JSON-Assets (Feeds!) gefundene URLs als Outlinks, **ungedeckelt**
  -- `outlinksFromAssets` wird erst nach `filterMaxOutlinks` angehaengt
  (`postprocessor/item.go:130`).
- **CSS-`@import`-Ketten** sind von der Tiefenbremse ausgenommen (bis
  `--max-css-jump 10`).

Gemessen am Lauf vom August (`--max-hops 1`, ohne weitere Begrenzung):
**148.931 URLs auf 5.130 Hosts, 310 GB** -- von `bsky.app` bis
`i.ytimg.com`. "Ein Hop" heisst bei Zeno nicht "eine Linkebene", sondern
"ein unbegrenzter Streifzug durchs Netz, mit Hop-Zaehler".

Bei `--max-hops 0` faellt die Outlink-Verfolgung komplett weg: Uebrig bleiben
die gelisteten Seiten plus ihre Requisiten (CSS, JS, Bilder, Fonts, `@import`
bis Stufe 10, `rel="alternate"`-Ziele werden geholt, aber nicht weiterverfolgt).
Das Volumen ist damit vorhersagbar: ungefaehr `Seeds x Seitengewicht`.

**Der Preis:** nur *verlinkte* Dokumente werden nicht erfasst -- ein PDF, das
lediglich auf einer Seite verlinkt ist, bleibt weg. Wer ein Dokument im WARC
will, listen dessen URL. Dafuer entfaellt das ganze Zaun- und Filtergeruest
frueherer Versionen (Host-Zaun per `--include-host`, `EXCLUDE_HOSTS`,
`--domains-crawl-file`): weniger Hebel, weniger Stellschrauben, die man
falsch stellen kann.

## Warum Hop 0 allein nicht reicht: die Job-Queue

`--max-hops 0` verhindert nur, dass Zeno **neue** Outlinks anlegt
(`postprocessor/outlinks.go:158`, `shouldExtractOutlinks` verlangt
`item.hops < MaxHops`). Es hindert Zeno nicht daran, URLs abzuarbeiten, die ein
**frueherer Lauf** schon in die Queue geschrieben hat -- denn die Queue gehoert
zum Job, nicht zum Lauf, und sie merkt sich die Hops jeder URL:

```
jobs/<job>/lq.db   (SQLite, Tabelle urls: id, value, via, hops, status, timestamp)
```

Zeno loescht jede abgearbeitete URL aus dieser Tabelle (`lq/finisher.go`).
Bricht ein Lauf ab (`-T`, OOM, Ctrl-C), bleibt der Rest liegen, und der naechste
Lauf -- mit einer ganz anderen Liste -- arbeitet diesen Rueckstand **zuerst** ab,
mit den damals vergebenen Hops.

Passiert am 14.09.2026: eine Liste mit genau einem Seed
(`github.com/x1xhlol/system-prompts-and-models-of-ai-tools`) archivierte 1.724
URLs, fast alle `depth=0/1 hops=1` -- Seiten von `rvroger.co.uk` und
Produktbilder von `cdn11.bigcommerce.com`. Die Ursache stand in der Queue:

```
sqlite3 ~/jobs/inbox/lq.db 'SELECT status, hops, count(*) FROM urls GROUP BY 1,2;'
CLAIMED|1|   701
FRESH  |1|147560        -- 148.261 URLs, alle hops=1
```

Der abgebrochene August-Lauf (`--max-hops 1`, siehe oben) hatte sie
zurueckgelassen; jeder Lauf seitdem fraß Zeitlimit und Platte damit, bevor er
ueberhaupt zu den eigenen Seeds kam. Aufgeraeumt wird das jetzt automatisch:
`purge_queue` leert `lq.db` vor jedem Lauf (der Seencheck in
`jobs/<job>/seencheck/` bleibt bewusst erhalten). Laesst sich die Queue nicht
leeren, bricht der Lauf ab, statt den Rueckstand zu crawlen.

### `depth` und `hops` im Zeno-Log lesen

Die Felder der `url archived`-Zeilen folgen einem festen Muster
(`pkg/models/item.go`):

| Item | `depth` | `hops` |
|---|---|---|
| Seed | 0 | 0 |
| Redirect-Ziel | Eltern + 1 | **erbt** (`postprocessor/item.go:43`) |
| Asset (CSS/JS/Bild/Font) | Eltern + 1 | **erbt** (`postprocessor/assets.go:144`) |
| Outlink | Eltern + 1 | **Eltern + 1** (`postprocessor/outlinks.go:90`) |

Bei `--max-hops 0` darf es im Log also ueberhaupt keine `hops=1`-Zeilen geben.
Tauchen sie doch auf, stammt das Item aus der Queue eines frueheren Laufs --
oder es laeuft ein anderer Job. Assets gelisteter Seiten tragen `hops=0`: dass
dabei auch fremde Hosts (Bild-CDNs, Fonts, Analytics) im WARC landen, ist
Absicht -- Requisiten haben keinen Domaenen-Zaun, sonst waere das WARC beim
Replay unbrauchbar.

## Crawl-Parameter und warum

| Parameter | Wert | Begruendung |
|---|---|---|
| `--max-hops` | `0` | Die zentrale Volumenbremse -- siehe oben. |
| Assets | an (Default) | Zenos Assets-Erfassung ist das Aequivalent zu wgets `--page-requisites`: CSS, JS, Bilder, Fonts, `@import` bis `--max-css-jump 10`. Ohne sie ist das WARC beim Replay unbrauchbar. |
| `--capture-alternate-pages` | an | `<link rel="alternate">`: Druckversionen, hreflang-Varianten, Feeds. Billig, weil bei Hop 0 ohne Weiterverfolgung. |
| `--workers` | `20` | Der Crawl ist I/O-gebunden, nicht CPU-gebunden; 8 Kerne tragen das. Bei Listen ueber viele verschiedene Hosts skaliert das direkt, weil die Bremse pro Host greift, nicht global. |
| `--max-concurrent-assets` | `2` | Pro Worker. 20 x 2 = bis zu 40 gleichzeitige Asset-Abrufe -- genug, ohne einen kleinen Server zu erschlagen. |
| `--rate-limit-capacity` / `--rate-limit-refill-rate` | `5` / `1` | Token-Bucket **pro Host**: im Mittel 1 Request/s, Burst 5 (auf amanda per `RL_CAPACITY=1` ohne Burst). `Retry-After` beachtet Zeno nicht. Das ist die Einstellung aus `monatscrawl.sh` und deutlich hoeflicher als Zenos Default (150/50). Kleine Vereinsseiten stehen oft auf Shared Hosting. |
| `--max-content-length` | `2048` (MiB) | Hartes Limit je Ressource, doppelt durchgesetzt: einmal am `Content-Length`-Header, einmal mitten im Download. 2 GiB deckt auch dicke Scan-PDFs ab. `MAX_CONTENT_MB=0` schaltet die Pruefung ganz aus. |
| `--warc-on-disk` | an | Ohne dieses Flag haelt Zeno **jeden Payload komplett im RAM**. 20 Worker mal mehrere hundert MB grosse PDFs sprengen die 15 GB dieser Maschine. Kostet Platten-I/O im Temp-Verzeichnis des Jobs. |
| `--conn-read-deadline` | `3m` | Kein Gesamt-Timeout, sondern die erlaubte Pause zwischen zwei erfolgreichen Reads (wird nach jedem Read zurueckgesetzt). Zenos Default von 60 s reisst grosse Downloads von zaehen Servern ab. |
| `--http-timeout` | nicht gesetzt | Der Default 0 heisst "kein Limit". Gesetzt wuerde er die Gesamtdauer einer Anfrage deckeln und laufende Grossdownloads abschneiden -- Zenos eigene Hilfe warnt davor. |
| `--min-space-required` | `50` (GB) | Der Crawl stoppt sauber, statt `/` volllaufen zu lassen. `~/jobs` liegt bereits bei 23 GB. |
| `--warc-pool-size` | `2` | Zwei parallel geschriebene WARC-Dateien; mit 20 Workern ist eine einzelne Datei der Flaschenhals. |
| `--warc-size` | `1024` (MB) | Uebliche WARC-Groesse, handlich fuer Upload und Replay. |
| `--warc-prefix` | `INBOX-<liste>` | Der Dateiname traegt die Herkunft: `INBOX-OBSTDOC-URLS-2026-08-07-<zeitstempel>-00001-amanda.foxel.org.warc.gz`. |
| `--exclusion-file` | `exclusions.txt` **+** `EXCLUSIONS_URL` | Wirft interne Adressen und ungewollte Asset-Typen (Video-CDNs, Streaming-Endpunkte) noch vor dem Abruf raus -- Zeno wendet die Regexe auf Seeds und Assets an. Siehe unten. |
| `--job` | `inbox` (gemeinsam) | Seencheck-Datenbank bleibt ueber Laeufe hinweg bestehen: eine URL, die letzten Monat schon erfasst wurde, wird nicht erneut geholt. Mit `-f` gibt es pro Liste einen frischen Job, wenn eine Seite bewusst neu erfasst werden soll. Die **Queue** (`lq.db`) desselben Jobs wird dagegen vor jedem Lauf geleert -- Reste abgebrochener Laeufe sollen nie in einen spaeteren Crawl hineinragen, siehe oben. |
| CDX-Dedupe | aus `zeno-config.yaml` | `tywb.foxel.org` dedupliziert auf Payload-Ebene ueber alle Jobs hinweg; identische Inhalte werden als Revisit-Records geschrieben. Das Skript warnt, wenn der Server nicht antwortet. |
| Einmal-Jobs | `jobs/inbox-<runid>/` | `-f` und abgebrochene Listen (siehe oben) laufen mit eigenem Job und damit leerem Seencheck. `cleanup_oneoff_jobs` raeumt solche Verzeichnisse beim naechsten Lauf auf -- abgeschnittene WARCs gehen vorher in die Quarantaene, fertig geschriebene (noch nicht hochgeladene) bleiben stehen und werden gemeldet. Bei `-k`/`-K` wird ebenfalls aufgeraeumt, nur das Verzeichnis des *eigenen* Laufs bleibt. |
| `MIN_WARC_BYTES` | `2048` | Hat der Seencheck alles schon gesehen, legt Zeno trotzdem je Pool-Slot eine WARC-Datei mit nichts als dem `warcinfo`-Record an (rund 430 Byte). Solche Huellen werden vor dem Upload geloescht. |

## Zwei Sperrlisten

Zeno nimmt genau eine `--exclusion-file`. Das Skript holt deshalb zu Beginn
jedes Laufs die zentrale Liste und schreibt sie zusammen mit der lokalen
`exclusions.txt` nach `~/inbox/exclusions-merged.txt` -- das ist die Datei, die
Zeno bekommt. Beide Formate sind identisch: ein RE2-Regex je Zeile, `#` und
Leerzeilen ueberspringt Zeno selbst.

| | |
|---|---|
| `exclusions.txt` | Liegt neben dem Skript, wird mit ihm versioniert. Interne Adressen, Video-/Streaming-CDNs und die klassischen Crawler-Fallen. |
| `EXCLUSIONS_URL` | Default `https://tywb.foxel.org/skiplist.zeno`. Zentral gepflegt, gilt fuer alle Crawler -- Aenderungen wirken beim naechsten Lauf, ohne das Skript anzufassen. Leere Zuweisung in `zeno-inbox.conf` schaltet sie ab. |

Die zuletzt erfolgreich geholte Kopie liegt unter `EXCLUSIONS_CACHE`
(`~/inbox/skiplist.zeno`). Antwortet der Server nicht, benutzt der Lauf sie und
warnt. Gibt es auch die Kopie nicht, bricht der Lauf mit Exit 6 ab -- lieber
gar nicht crawlen als ohne die zentralen Sperren. Anders als beim
CDX-Dedupe-Server, dessen Ausfall nur Plattenplatz kostet, waere hier ein
gesperrtes Ziel im WARC das Ergebnis.

Der `-n`-Dry-Run holt die Liste ebenfalls (sonst stimmen die angezeigten Zahlen
nicht), schreibt sie aber nicht in den Cache.

## PDFs und andere grosse Dateien

Zwei Dinge standen dem im Weg, beide sind behoben:

1. **Groessenlimit.** `--max-content-length` ist ein hartes Limit in MiB. Steht
   es zu niedrig, wird jede groessere Datei verworfen -- vor dem Download anhand
   des `Content-Length`-Headers und zusaetzlich mitten im Stream, sobald die
   Grenze ueberschritten wird. Steht auf 2048.
2. **Speicher.** Payloads landeten komplett im RAM. Mit `--warc-on-disk` laufen
   sie jetzt ueber die Platte. Erledigt.

Ein *nur verlinktes* PDF wird bei Hop 0 bewusst **nicht** geholt -- seine URL
gehoert in die Liste, nicht auf die Linkseite (siehe "Warum Hop 0").

## Groessenordnung

`obstdoc/urls-2026-08-07.txt` enthaelt rund 4300 URLs. Bei Hop 0 entsteht je
Seed genau eine Seite plus deren Requisiten -- also Groessenordnung
Webseitenspiegel, nicht Webcrawl. Bei 1 Request/s pro Host sind Laeufe ueber
viele Stunden normal, aber das Volumen waechst nur noch mit der Zahl der
gelisteten URLs. Vor dem ersten grossen Lauf lohnt sich:

```bash
./zeno-inbox/zeno-inbox.sh -F obstdoc/urls-2026-08-07.txt -T 1800 -k -K -t
```

`-k -K` laesst Bucket und WARCs unangetastet, `-T 1800` stoppt nach 30 Minuten;
danach zeigt `~/inbox/runs/<runid>/logs/` und die Groesse von
`~/jobs/inbox/warcs/`, worauf der volle Lauf hinauslaeuft.

## Wenn etwas schiefgeht

Zwei sehr verschiedene Abbrueche:

**Abbruch nach dem Crawl** (Upload oder `_done/` fehlgeschlagen): die
fertiggeschriebenen WARCs liegen noch unter `~/jobs/inbox/warcs/`, die Liste
noch im Eingangskorb. Der naechste Lauf laedt dank Seencheck nichts doppelt
herunter, laedt die liegengebliebenen WARCs hoch und raeumt die Liste weg. Genau
so ist es beim Abnahmetest passiert (erster Lauf 266 s, Abbruch nach dem Crawl;
zweiter Lauf 3 s, Upload und `_done/` nachgeholt).

**Abbruch waehrend des Crawls** (`-T`, OOM, Ctrl-C): der Lauf wird *nicht*
fortgesetzt. Zenos Shutdown auf SIGINT wartet auf die laufenden Abrufe und
braucht dafuer laenger als `TIME_LIMIT_GRACE` (gemessen am 14.09.2026: ueber
240 s ohne Reaktion), `-T`-Abbrueche enden also regelmaessig im SIGKILL. Die
WARC-Datei bleibt als `*.warc.gz.open` liegen und ist an der Abbruchstelle
abgeschnitten.

Der naechste Lauf raeumt beides vor dem Start weg (`cleanup_aborted_runs`,
`purge_queue`), schleppt also nichts stillschweigend mit. Die Stummel werden
dabei **nicht geloescht**, sondern nach `~/inbox/quarantine/<job>/` geschoben --
bis zum Abbruch sind ihre Records naemlich lesbar:

```bash
gzip -dc ~/inbox/quarantine/inbox/INBOX-...-00001-amanda.foxel.org.warc.gz.open > teil.warc
```

Danach pruefen und selbst loeschen.

**Der Seencheck kennt kein "abgebrochen".** Er ist URL-basiert (FNV-Hash der URL,
`preprocessor/seencheck/seencheck.go`) und merkt sich jede URL, die Zeno
*angefasst* hat -- auch wenn ihr WARC danach abgeschnitten wurde. Ein
Wiederholungslauf derselben Liste mit demselben Job laedt deshalb nichts mehr
herunter, schreibt zwei leere WARC-Huellen, die das Skript verwirft, und legt
die Liste als erledigt nach `_done/`: inhaltlos, und niemand merkt es. Genau so
ist es am 15.09.2026 mit zwei GitHub-Listen passiert, deren Laeufe am Vortag ins
Zeitlimit gelaufen waren (je 4 s "Crawl", 0 Records hochgeladen, nur `_meta/`).

Deshalb merkt sich das Skript Listen mit fehlgeschlagenem *Crawl* in
`~/inbox/needs-fresh-job.txt` und nimmt fuer deren naechsten Versuch automatisch
einen frischen Job (`inbox-<runid>`, also leerer Seencheck) -- dasselbe wie `-f`,
nur von selbst. Nachtraeglich von Hand:

```bash
echo '20260818-152048.url.txt' >> ~/inbox/needs-fresh-job.txt   # Liste zurueck in den Korb!
```

Ein fehlgeschlagener *Upload* steht bewusst nicht auf der Liste: dessen WARCs
liegen fertig im WARC-Verzeichnis und der naechste Lauf laedt sie hoch.

Denselben Mechanismus nutzt die Inhaltspruefung nach dem Crawl: meldet Zeno
keine einzige `url archived`-Zeile, aber Fehler, gilt der Lauf als
fehlgeschlagen -- sonst verschwinden blockte Ziele (github.com, siehe "Bekannte
Grenzen") lautlos in `_done/`.

Dass es ueberhaupt zu Stummeln kommt, soll die Ausnahme sein: `TIME_LIMIT_GRACE` steht auf 900 s, weil Zenos Shutdown laenger
braucht als die frueheren 300 s -- und `timeout(1)` schickt nur ein SIGINT,
waehrend Zeno erst auf ein **zweites** mit `os.Exit(1)` antwortet
(`internal/pkg/controler/signal.go`). Mit 300 s endete jeder `-T`-Abbruch im
SIGKILL. Wer es eilig hat, senkt den Wert in der conf und nimmt Stummel in Kauf;
ganz ohne `-T` gibt es sie nie.

Nachsehen kann man in dieser Reihenfolge:

```bash
tail -30 ~/inbox/zeno-inbox.log            # was das Skript gemacht hat
ls ~/inbox/runs/                           # Seeds und Statistik je Lauf
head ~/inbox/exclusions-merged.txt         # welche Sperren galten (lokal + zentral)
less ~/inbox/runs/<runid>/logs/ZENO-*.log # was Zeno gemacht hat
ls -la ~/jobs/inbox/warcs/                 # nicht hochgeladene WARCs
ls -la ~/inbox/quarantine/                 # Stummel abgebrochener Laeufe
cat ~/inbox/needs-fresh-job.txt            # Listen, die einen frischen Job brauchen
sqlite3 ~/jobs/inbox/lq.db \
    'SELECT status,hops,count(*) FROM urls GROUP BY 1,2;'  # muss leer sein
rclone lsf zeno:archivebox-in              # was noch offen ist
```

Steht in der Queue etwas mit `hops>=1`, obwohl `MAX_HOPS=0` gilt, ist das der
Rueckstand eines frueheren Laufs -- `purge_queue` erledigt ihn beim naechsten
Start, man kann aber auch sofort selbst loeschen
(`sqlite3 ~/jobs/inbox/lq.db 'DELETE FROM urls; VACUUM;'`, nur wenn kein Zeno
laeuft).

`*.warc.gz.open` bedeutet, dass Zeno beim Schreiben abgebrochen wurde. Das
Skript laedt solche Dateien nicht hoch, weist im Log darauf hin und schiebt sie
beim naechsten Lauf in die Quarantaene.

## Bekannte Grenzen

**`Zeno exit 0` heisst nicht "Inhalt im WARC".** Zwei Faehlle, beide still:
der Seencheck hat alles uebersprungen (dann ist nichts zu tun, in Ordnung) --
oder die Ziele haben nur Fehler geliefert, die Zeno verwirft. HTTP **429** steht
in Zenos Default `--warc-discard-status` und wird nie geschrieben, nach fuenf
Fehlversuchen (`retries exceeded`) ist die URL ganz weg; der Seencheck hat sie
da aber schon als gesehen markiert, denn der laeuft im Preprocessor *vor* dem
Abruf. Ohne Gegenprobe wuerde die Liste also nach `_done/` wandern, mit zwei
geloeschten leeren WARC-Huellen als einziger Spur. Das Skript zaehlt deshalb
nach jedem Lauf die `url archived`- und die Fehlerzeilen im Zeno-Log:

| Ergebnis | Bewertung |
|---|---|
| `url archived` > 0, keine Fehler | Erfolg |
| `url archived` > 0, Fehler vorhanden | Erfolg mit Warnung (einzelne Seeds koennen fehlen) |
| `url archived` = 0, keine Fehler | Erfolg: alles war schon erfasst (Seencheck) |
| `url archived` = 0, Fehler vorhanden | **Fehlschlag** -- Liste bleibt im Bucket und bekommt beim naechsten Versuch einen frischen Job |

**github.com antwortet Zeno mit 429.** Gemessen am 17.09.2026 von amanda: sechs
Anfragen, alle `status_code=429`, unabhaengig vom User-Agent (`archive.org_bot`
wie Firefox). `curl` bekommt fuer dieselbe URL vom selben Host 200 -- auch mit
Zenos User-Agent, auch mit `Accept-Encoding: gzip, deflate, zstd`, auch per
HTTP/1.1. Der Unterschied liegt tiefer: gowarc faelscht per
[uTLS](https://github.com/refraction-networking/utls) einen Chrome-120-ClientHello,
bietet darin aber **nur ALPN `http/1.1`** an, weil es HTTP/2 nicht aufzeichnen
kann -- und nennt das selbst ein Risiko
(`gowarc/customTLSSpec.go:45`: *"We will likely be profiled based on this"*).
Githubs Bot-Erkennung profiliert genau diese Kombination. Mit
`--warc-discard-status` laesst sich das nicht umgehen: die 429 wuerde dann zwar
ins WARC geschrieben, enthaelte aber keinen Seiteninhalt.

Auswege, keiner davon Default:

- `--headless` (Chromium) fuer einzelne Seeds -- echter Browser, echtes HTTP/2.
  Experimentell, braucht Chromium und ein Vielfaches an Zeit und Speicher.
- Die Seite ueber einen anderen Rechner holen (z.B. privat per `archivebox`) und
  die fertige URL in die Liste schreiben.
- Die Liste nach `_skipped/` legen, wenn das Ziel dauerhaft blockt. Sie liegt
  sonst bei jedem Lauf erneut im Weg und der Lauf endet mit exit 1.

## Regelmaessiger Betrieb

Stuendlich per systemd-Timer. Skripte, Units und die beiden Einstellungen in
`zeno-inbox.conf` richtet Ansible ein:

```bash
ansible-playbook -i inventory.ini playbooks/zeno-inbox.yml   # in my_ansible
systemctl list-timers zeno-inbox.timer
journalctl -u zeno-inbox.service -f
```

Der Timer laeuft leer und billig durch, wenn nichts im Bucket liegt. Ein noch
laufender Crawl blockiert den naechsten Termin per `flock`.

Nicht gesetzt und warum nicht:

- `--headless` -- experimentell, braucht Chromium und ein Vielfaches an Zeit und
  Speicher. Fuer JS-lastige Einzelseiten gezielt nachziehen, nicht als Default.
- `--disable-seencheck` -- der Seencheck ist genau das, was wiederholte Laeufe
  billig macht.
- `--crawl-time-limit` / `--crawl-max-time-limit` -- **wirkungslos** in der
  installierten Zeno-Version v2.0.26. Beide Werte werden in `config.go` geparst
  und der zweite aus dem ersten abgeleitet, danach liest sie kein Codepfad mehr.
  Ein Lauf mit `--crawl-time-limit 240` lief hier 1h51m weiter. Das Skript setzt
  `-T` deshalb selbst per `timeout(1)` durch -- mit der Nebenwirkung, dass
  `-T`-Abbrueche praktisch immer im SIGKILL enden und abgeschnittene WARCs
  hinterlassen (siehe "Wenn etwas schiefgeht").

## Dateien

| Datei | Zweck |
|---|---|
| `zeno-inbox.sh` | Hauptskript: Bucket lesen, crawlen, hochladen, aufraeumen |
| `normalize-urls.py` | Rohliste -> Seed-Liste (Filter, Dedup, Statistik) |
| `exclusions.txt` | Lokale Regexe; wird mit der zentralen Sperrliste zu `~/inbox/exclusions-merged.txt` zusammengelegt |
| `zeno-inbox.conf.example` | Vorlage fuer `/home/archive/zeno-inbox.conf` |
| `systemd/` | Unit und Timer (stuendlich) |
