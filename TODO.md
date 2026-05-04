* progress indicator for     2026/04/17 06:54:53 [memento] found 8340 snapshots for www.biostation-neuss.de ??? downloading
* For each *.commoncrawl.warc.gz try to add WARC headers to each record
  indicating from wich common crawl archive the content was downloaded
* The final statistics should also provide urls processed and bytes written.
* [http] attempt 3/6 failed for https://web.archive.org/web/20160801070912id_/http://www.greffer.net/?attachment_id=10&feed=rss2: Get "https://web.archive.org/web/20160521140339id_/http://www.greffer.net/?feed=rss2&p=10": stopped after 10 redirects ??? retrying
* [memento] arquivo.pt CDX error: JSON parse: invalid character '<' looking for beginning of value  - for sortenliste.bitzstreuobst.de
* [memento] webarchive.org.uk CDX error: JSON parse: invalid character '<' looking for beginning of value
* [memento] download error https://web.archive.org/web/20161109234514id_/http://biostationen-rheinland.lvr.de/de/startseite.html/: after 9 attempts: Get "https://web.archive.org/web/20161109234515id_/http://www.biostationen-rheinland.lvr.de/": stopped after 10 redirects
* during " [memento] found 117 snapshots for sortenliste.bitzstreuobst.de ??? downloading" show processing indicater or number of snapshots downloaded
* rename directory archives to WARC
* add to the warcinfo record:
 - software: the software and software version used to create this WARC resource. For example, heritrix/1.12.0
 - hostname: the hostname of the machine that created this WARC resource, such as crawling17.archive.org
 - ip: the IP address of the machine that created this WARC resource, such as 123.2.3.4.
 - WARC-Filename
* please for cc and memento write metadata records with 'via:' field showing to
   the arcive from where we downloaded.
*     2026/04/28 10:24:46 [memento] arquivo.pt CDX error: JSON parse: invalid character '<' looking for beginning of value
    2026/04/28 10:24:52 [memento] webarchive.org.uk CDX error: JSON parse: invalid character '<' looking for beginning of value
*    2026/04/28 10:28:20 [memento] download error https://web.archive.org/web/20190902190200id_/http://www.urholz.de:80/%postname%/: parse "https://web.archive.org/web/20190902190200id_/http://www.urholz.de:80/%postname%/": invalid URL escape "%po"
