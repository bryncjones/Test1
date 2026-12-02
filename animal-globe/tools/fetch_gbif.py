#!/usr/bin/env python3
"""Fetcher for GBIF (api.gbif.org, API v1): individually tracked animals.

    python3 tools/fetch_gbif.py --budget-min 9      # fetch for at most ~9 minutes, then assemble
    python3 tools/fetch_gbif.py --assemble-only     # only rebuild data/src/gbif.json from the cache

Everything is resumable: raw responses are cached by common.Http, and each finished
dataset is stored as .cache/gbif/result_<V>_<uuid>.json.gz.

What it does
1. Discovery. One POST to /occurrence/search/predicate lists every dataset that holds
   georeferenced animal records with an organismId (isNotNull ORGANISM_ID). For each of
   them /dataset/<uuid> and one facet query are read. A dataset is kept when GBIF itself
   puts it in dataset category "Tracking", or its title/description/keywords/sampling
   protocol name a telemetry method (see TRACK_RE), minus a short hand-checked exclusion list.
2. Latest fix per organism. The search API cannot sort, so:
   - small datasets (<= FULL_MAX records) are paged completely;
   - larger ones are narrowed with facets: organismId x year (newest year first), then
     organismId x month and organismId x day where the remaining pages would cost more than
     the facet requests, and only the records of each organism's last period are fetched.
3. Assembly into data/src/gbif.json through common.write_source().

Nothing is estimated: positions, times, names, uncertainties and licences are copied from
API responses. Records without organismID, without a day-precise eventDate, with a GBIF
geospatial issue, or dated in the future are skipped and counted.
"""
import argparse
import gzip
import hashlib
import html
import json
import math
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parent))
from common import Http, HttpError, UA, now_iso, now_ms, write_source  # noqa: E402

API = "https://api.gbif.org/v1"
SEARCH = API + "/occurrence/search"
V = "v4"                 # version of the per-dataset result files
PAGE = 300               # GBIF maximum page size
MAX_OFFSET = 100000      # GBIF refuses offset+limit beyond this
FULL_MAX = 3000          # datasets up to this many records are paged completely
FACET_MAX = 20000        # facetLimit used for organismId facets (paged with facetOffset beyond it)
MONTH_REFINE_PAGES = 12  # organisms that fit a page each: narrow by month when their last year needs more pages
SINGLE_MAX = 30          # up to this many organisms with more than a page: find the last day one by one
AGG_MARK = "(aggregated per 1-degree cell)"   # OBIS-SEAMAP summaries of restricted telemetry datasets
MAX_DAY_PAGES = 34       # one organism on one day: give up beyond this many pages (reported)

# Telemetry vocabulary looked for in a dataset's title, description, keywords and sampling protocols.
# (Looser terms such as "satelital" were tried and dropped: they also match "satellite images" in survey datasets.)
TRACK_RE = re.compile(
    r"telemetr|biologg|bio-logg|satellite[- ]track|satellite[- ]tag|satellite transmit|satellite relay"
    r"|gps[- ]track|gps[- ]tag|gps collar|gps logger|gps data logger|gps locations|\bargos\b|geolocator|\bgls\b"
    r"|movebank|acoustic tag|acoustic track|acoustically tagged|\bptts?\b|radio[- ]?track|radio[- ]collar|animal tracking"
    r"|bird tracking|tracking data|transmitter|tracking tags|tag attachment|aggregated per 1-degree cell", re.I)

# Hand-checked additions: satellite tagging datasets whose Spanish titles TRACK_RE and GBIF's category miss.
MANUAL_INCLUDE = {
    "f575f9e2": "Datos Satelitales de vertebrados marcados por FCA",
    "e8f2d4c4": "Datos de marcaje satelital de Rhincodon typus (Tiburon ballena) en Galapagos, Ecuador",
    "0fdb3b41": "Marcaje satelital de manta raya oceanica (Mobula birostris) en las aguas costeras de Ecuador",
    "a20fc223": "Monitoreo satelital de condor andino (Vultur gryphus) en Ecuador",
}

# Hand-checked: matched TRACK_RE or GBIF's category, but are not telemetry of individuals.
MANUAL_EXCLUDE = {
    "cfc4cc99": "colour-ring resightings by observers, no telemetry",
    "87b68152": "trawl fish samples from a research cruise",
    "76ff3df2": "museum fish collection",
    "7ebcd868": "passive acoustic monitoring of vocalising mammals, no tags",
    "299b043b": "museum entomology database",
    "0a0b594e": "national fauna databank, not telemetry",
}

GEO_ISSUES_SKIP = {"ZERO_COORDINATE", "COORDINATE_INVALID", "COORDINATE_OUT_OF_RANGE", "COUNTRY_COORDINATE_MISMATCH",
                   "PRESUMED_SWAPPED_COORDINATE", "PRESUMED_NEGATED_LATITUDE", "PRESUMED_NEGATED_LONGITUDE"}

LICENSES = {
    "http://creativecommons.org/publicdomain/zero/1.0/legalcode": "CC0 1.0",
    "http://creativecommons.org/licenses/by/4.0/legalcode": "CC-BY 4.0",
    "http://creativecommons.org/licenses/by-nc/4.0/legalcode": "CC-BY-NC 4.0",
}


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


class Gbif:
    """At most 4 requests in flight and 2.8 request starts per second, cached through common.Http.

    Measured: GBIF keeps a token bucket per client (response header x-varnish-rli = tokens left, about 17
    when idle). 3 requests per second leave it full; 5 per second empty it within 5 seconds, after which the
    answer is HTTP 429 "Too many API requests have been detected from your client" with Retry-After: 3.
    On a 429 every thread pauses for a few seconds.
    """

    def __init__(self):
        self.http = Http("gbif", min_interval=0.36, timeout=120, retries=1)
        self.sem = threading.BoundedSemaphore(4)
        self.pause_until = 0.0
        self.throttled = 0

    def get(self, url, params=None):
        last = None
        for attempt in range(12):
            wait = self.pause_until - time.time()
            if wait > 0:
                time.sleep(wait)
            with self.sem:
                try:
                    return self.http.get(url, params)
                except HttpError as e:
                    last = e
                    if e.status == 429:
                        self.throttled += 1
                        self.pause_until = max(self.pause_until, time.time() + 4 + 2 * attempt)
                    elif e.status in (0, 500, 502, 503, 504):
                        time.sleep(min(60, 2 ** attempt * 2))
                    else:
                        raise
        raise last

    def post_json(self, url, body):
        """Cached POST (only used for the predicate search, which has no GET form)."""
        raw_body = json.dumps(body, sort_keys=True).encode()
        path = self.http.dir / ("post_" + hashlib.sha1(url.encode() + b"\n" + raw_body).hexdigest() + ".gz")
        if path.exists():
            return json.loads(gzip.decompress(path.read_bytes()))
        last = None
        for attempt in range(5):
            with self.sem:
                self.http._throttle()
                req = urllib.request.Request(url, data=raw_body, method="POST", headers={
                    "User-Agent": UA, "Content-Type": "application/json", "Accept-Encoding": "gzip"})
                try:
                    with urllib.request.urlopen(req, timeout=120) as r:
                        raw = r.read()
                        if r.headers.get("Content-Encoding") == "gzip":
                            raw = gzip.decompress(raw)
                    parsed = json.loads(raw)
                    path.write_bytes(gzip.compress(raw, 5))
                    return parsed
                except urllib.error.HTTPError as e:
                    last = HttpError(url, e.code, e.read()[:300].decode("utf-8", "replace"))
                    if e.code in (400, 401, 403, 404, 405):
                        raise last
                except (urllib.error.URLError, TimeoutError, ConnectionError, OSError, json.JSONDecodeError) as e:
                    last = HttpError(url, 0, repr(e))
            time.sleep(min(60, 2 ** attempt * 2))
        raise last


G = Gbif()
POOL = ThreadPoolExecutor(8)   # inner pool for page fetches; real concurrency is capped by G.sem


# ----------------------------------------------------------------------------- discovery

def discover():
    """Returns (included, info) where info[key] holds metadata and counts for every candidate."""
    pred = {"predicate": {"type": "and", "predicates": [
        {"type": "isNotNull", "parameter": "ORGANISM_ID"},
        {"type": "equals", "key": "KINGDOM_KEY", "value": "1"},
        {"type": "equals", "key": "HAS_COORDINATE", "value": "true"}]},
        "limit": 0, "facets": ["DATASET_KEY", "BASIS_OF_RECORD"], "facetLimit": 20000}
    d = G.post_json(SEARCH + "/predicate", pred)
    facets = {f["field"]: f["counts"] for f in d["facets"]}
    org_ds = {c["name"]: c["count"] for c in facets["DATASET_KEY"]}
    if len(org_ds) >= 20000:
        raise SystemExit("dataset facet hit its limit; raise facetLimit")
    log(f"discovery: {d['count']} georeferenced animal records carry an organismId, in {len(org_ds)} datasets")

    cat = {}
    off = 0
    while True:
        r = G.get(API + "/dataset/search", {"category": "Tracking", "limit": 200, "offset": off})
        for x in r["results"]:
            cat[x["key"]] = x
        if r.get("endOfRecords") or not r["results"]:
            break
        off += len(r["results"])
    log(f"discovery: GBIF dataset category 'Tracking' has {len(cat)} datasets; {len(set(cat) & set(org_ds))} of them carry organismId")

    def one(k):
        meta = G.get(API + "/dataset/" + k)
        occ = G.get(SEARCH, {"datasetKey": k, "kingdomKey": 1, "hasCoordinate": "true", "limit": 1,
                             "facet": ["basisOfRecord", "samplingProtocol", "year"], "facetLimit": 60})
        return k, meta, occ

    info = {}
    with ThreadPoolExecutor(4) as ex:
        for k, meta, occ in ex.map(one, sorted(org_ds)):
            f = {ff["field"]: ff["counts"] for ff in occ.get("facets", [])}
            years = sorted(int(c["name"]) for c in f.get("YEAR", []))
            protos = [c["name"] for c in f.get("SAMPLING_PROTOCOL", [])]
            kw = " ".join(x for kc in meta.get("keywordCollections") or [] for x in (kc.get("keywords") or []) if x)
            text = " \n ".join([meta.get("title") or "", meta.get("description") or "", kw,
                                json.dumps(meta.get("samplingDescription") or "", ensure_ascii=False), " ; ".join(protos)])
            info[k] = {
                "meta": meta, "orgRecords": org_ds[k], "total": occ["count"], "years": years,
                "yearFacetFull": len(f.get("YEAR", [])) >= 60,
                "bor": {c["name"]: c["count"] for c in f.get("BASIS_OF_RECORD", [])},
                "protocols": protos, "inCategory": "Tracking" in (meta.get("category") or []),
                "keywordHit": bool(TRACK_RE.search(html.unescape(text))),
            }
    included, excluded_manual, excluded_agg = [], [], []
    for k, x in info.items():
        if not (x["inCategory"] or x["keywordHit"] or k[:8] in MANUAL_INCLUDE):
            continue
        if k[:8] in MANUAL_EXCLUDE:
            excluded_manual.append(k)
            continue
        if AGG_MARK in (x["meta"].get("title") or ""):
            # Not individual fixes: one record is a 1-degree cell plus a time interval for a species, organismID
            # lists every animal seen in it, and GBIF often reduces the interval to a year or drops it.
            excluded_agg.append(k)
            continue
        included.append(k)
    # GBIF sometimes registers the same resource twice (same DOI, same title, same counts): keep one.
    by_sig, dups = {}, {}
    for k in sorted(included):
        m = info[k]["meta"]
        sig = ((m.get("doi") or "").lower(), m.get("title"), info[k]["total"])
        if sig[0] and sig in by_sig:
            dups[k] = by_sig[sig]
        else:
            by_sig[sig] = k
    included = [k for k in included if k not in dups]
    cat_no_org = {k: v for k, v in cat.items() if k not in org_ds}
    log(f"discovery: {len(included)} tracking datasets kept, {len(dups)} duplicate registrations merged, "
        f"{len(excluded_manual)} excluded by hand, {len(cat_no_org)} 'Tracking' datasets have no organismId")
    log(f"discovery: {len(excluded_agg)} OBIS-SEAMAP '{AGG_MARK}' datasets excluded "
        f"({sum(info[k]['total'] for k in excluded_agg)} records)")
    return included, info, {"dups": dups, "excludedManual": excluded_manual, "catNoOrg": cat_no_org,
                            "excludedAgg": excluded_agg, "excludedAggRecords": sum(info[k]["total"] for k in excluded_agg),
                            "orgDatasets": len(org_ds), "orgRecords": d["count"]}


# ----------------------------------------------------------------------------- records

_DT = re.compile(r"^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?\s*(Z|[+-]\d{2}:?\d{2})?$")


def parse_event_date(s):
    """GBIF eventDate -> (epoch ms UTC, 'datetime'|'date') or None.

    An interval 'a/b' is read as its end b. A time without a zone designator is read as UTC,
    which is how GBIF itself indexes it. Anything coarser than a day returns None.
    """
    if not isinstance(s, str) or not s:
        return None
    m = _DT.match(s.split("/")[-1].strip())
    if not m:
        return None
    y, mo, d, hh, mi, ss, frac, tz = m.groups()
    try:
        if hh is None:
            return int(datetime(int(y), int(mo), int(d), tzinfo=timezone.utc).timestamp() * 1000), "date"
        dt = datetime(int(y), int(mo), int(d), int(hh), int(mi), int(ss or 0), tzinfo=timezone.utc)
    except ValueError:
        return None
    ms = int(dt.timestamp() * 1000)
    if frac:
        ms += int((frac + "000")[:3])
    if tz and tz != "Z":
        sign = 1 if tz[0] == "+" else -1
        digits = tz[1:].replace(":", "")
        ms -= sign * (int(digits[:2]) * 60 + int(digits[2:4])) * 60000   # local time ahead of UTC -> earlier in UTC
    return ms, "datetime"


class Collector:
    """Groups occurrence records by verbatim organismID and keeps what the output needs."""

    def __init__(self):
        self.by_org = {}
        self.skipped = {"noOrganismId": 0, "noDayPreciseDate": 0, "badCoordinate": 0, "geoIssue": 0, "future": 0}
        self.records = 0
        self.seen = set()
        self.now = now_ms()
        self.lock = threading.Lock()

    def add(self, o):
        with self.lock:
            self._add(o)

    def _add(self, o):
        key = o.get("key")
        if key in self.seen:
            return
        self.seen.add(key)
        self.records += 1
        org = o.get("organismID")
        if not isinstance(org, str) or not org.strip():
            self.skipped["noOrganismId"] += 1
            return
        if GEO_ISSUES_SKIP & set(o.get("issues") or []):
            self.skipped["geoIssue"] += 1
            return
        lat, lon = o.get("decimalLatitude"), o.get("decimalLongitude")
        ok = all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) for v in (lat, lon))
        if not ok or not -90 <= lat <= 90 or not -180 <= lon <= 180 or (abs(lat) < 1e-9 and abs(lon) < 1e-9):
            self.skipped["badCoordinate"] += 1
            return
        pt = parse_event_date(o.get("eventDate"))
        if pt is None or pt[0] < -631152000000:
            self.skipped["noDayPreciseDate"] += 1
            return
        if pt[0] > self.now:
            self.skipped["future"] += 1
            return
        e = self.by_org.setdefault(org, {"fixes": [], "best": None})
        e["fixes"].append((pt[0], key, lon, lat))
        if e["best"] is None or (pt[0], key) > (e["best"]["t"], e["best"]["key"]):
            e["best"] = {
                "t": pt[0], "key": key, "lat": lat, "lon": lon, "prec": pt[1],
                "sci": o.get("scientificName"), "species": o.get("species"), "rank": o.get("taxonRank"),
                "taxonKey": o.get("taxonKey"), "acc": o.get("coordinateUncertaintyInMeters"),
                "proto": o.get("samplingProtocol"), "bor": o.get("basisOfRecord"), "sex": o.get("sex"),
                "lifeStage": o.get("lifeStage"), "vern": o.get("vernacularName"), "eventDate": o.get("eventDate"),
            }

    def animals(self, complete, counts=None):
        """complete: every record of the dataset was read (so n and tFirst are exact)."""
        out = []
        lower = {}
        for org in self.by_org:
            lower.setdefault(org.lower(), []).append(org)
        for org, e in self.by_org.items():
            fixes = sorted(e["fixes"])
            b = dict(e["best"])
            b["individual"] = org
            b["track"] = [[f[2], f[3], f[0]] for f in fixes[-40:]]
            if complete:
                b["n"] = len(fixes)
                b["tFirst"] = fixes[0][0]
            elif counts is not None and len(lower[org.lower()]) == 1 and org.lower() in counts:
                b["n"] = counts[org.lower()]   # GBIF's facet count for this organismId in this dataset
            out.append(b)
        return out


def qbase(ds):
    return {"datasetKey": ds, "kingdomKey": 1, "hasCoordinate": "true", "hasGeospatialIssue": "false"}


def fetch_pages(params, col, max_pages=None, parallel=True):
    """Reads every page of a query into the collector. Returns (count, complete).

    parallel=False must be used when the caller already runs inside POOL (no nested pool use).
    """
    first = G.get(SEARCH, {**params, "limit": PAGE, "offset": 0})
    for o in first["results"]:
        col.add(o)
    count = first["count"]
    offsets = list(range(PAGE, min(count, MAX_OFFSET), PAGE))
    complete = count <= MAX_OFFSET
    if max_pages is not None and len(offsets) + 1 > max_pages:
        offsets = offsets[:max_pages - 1]
        complete = False
    get = lambda off: G.get(SEARCH, {**params, "limit": min(PAGE, MAX_OFFSET - off), "offset": off})
    for r in (POOL.map(get, offsets) if parallel else map(get, offsets)):
        for o in r["results"]:
            col.add(o)
    return count, complete


def facet_org(params):
    """organismId facet of a query: {lower-cased organismId: count} (GBIF lower-cases facet keys)."""
    out, off = {}, 0
    while True:
        d = G.get(SEARCH, {**params, "limit": 0, "facet": "organismId", "facetLimit": FACET_MAX, "facetOffset": off})
        counts = d["facets"][0]["counts"] if d.get("facets") else []
        for c in counts:
            out[c["name"]] = c["count"]
        if len(counts) < FACET_MAX:
            return out
        off += FACET_MAX


def batches(group):
    """group: {organism key: count}. Packs organisms so that one page (300 records) holds a batch."""
    out, cur, cur_n, cur_len = [], [], 0, 0
    for k, c in sorted(group.items(), key=lambda kv: kv[1]):
        if c > PAGE:
            out.append([k])
            continue
        if cur and (cur_n + c > PAGE or len(cur) >= 40 or cur_len + len(k) > 1500):
            out.append(cur)
            cur, cur_n, cur_len = [], 0, 0
        cur.append(k)
        cur_n += c
        cur_len += len(k) + 14
    if cur:
        out.append(cur)
    return out


def est_pages(group):
    return math.ceil(sum(group.values()) / PAGE) + sum(1 for c in group.values() if c > PAGE)


def process_full(ds):
    col = Collector()
    count, complete = fetch_pages(qbase(ds), col)
    return {"mode": "full", "animals": col.animals(complete), "skipped": col.skipped, "recordsRead": col.records,
            "recordsInQuery": count, "organismsListed": None, "unresolved": []}


def process_hier(ds, years):
    """Latest fix per organism without reading the whole dataset.

    Facet requests are about three times cheaper than record pages, so an organism's last period is narrowed
    (year, then month or day) until its records fit one page, alone or packed together with other organisms.
    """
    base = qbase(ds)
    orgs = facet_org(base)
    this_year, this_month = datetime.now(timezone.utc).year, datetime.now(timezone.utc).month
    last = {}
    for y in sorted((y for y in years if y <= this_year), reverse=True):
        f = facet_org({**base, "year": y})
        for k, c in f.items():
            if k not in last:
                last[k] = (y, c)
        if len(last) >= len(orgs):
            break
    undated = sorted(set(orgs) - set(last))
    col = Collector()
    jobs, unresolved = [], []          # jobs: (time filter, [organism keys], max_pages)
    single = []                        # (time filter, organism key, facet name): find the last day per organism
    by_year = {}
    for k, (y, c) in last.items():
        by_year.setdefault(y, {})[k] = c
    for y, grp in by_year.items():
        direct = {k: c for k, c in grp.items() if c <= PAGE}
        big = {k: c for k, c in grp.items() if c > PAGE}
        by_month_needed = {}
        if sum(direct.values()) / PAGE > MONTH_REFINE_PAGES:
            by_month_needed.update(direct)
            direct = {}
        if len(big) > SINGLE_MAX:
            by_month_needed.update(big)
            big = {}
        jobs += [({"year": y}, b, None) for b in batches(direct)]
        single += [({"year": y}, k, "startDayOfYear") for k in big]
        if not by_month_needed:
            continue
        lastm = {}
        for m in range(this_month if y == this_year else 12, 0, -1):
            f = facet_org({**base, "year": y, "month": m})
            for k in by_month_needed:
                if k in f and k not in lastm:
                    lastm[k] = (m, f[k])
            if len(lastm) == len(by_month_needed):
                break
        unresolved += [k for k in by_month_needed if k not in lastm]   # dated to a year only
        by_month = {}
        for k, (m, c) in lastm.items():
            by_month.setdefault(m, {})[k] = c
        for m, grp2 in by_month.items():
            direct2 = {k: c for k, c in grp2.items() if c <= PAGE}
            big2 = {k: c for k, c in grp2.items() if c > PAGE}
            jobs += [({"year": y, "month": m}, b, None) for b in batches(direct2)]
            if len(big2) <= SINGLE_MAX:
                single += [({"year": y, "month": m}, k, "day") for k in big2]
                continue
            lastd = {}
            for dd in range(31, 0, -1):
                f = facet_org({**base, "year": y, "month": m, "day": dd})
                for k in big2:
                    if k in f and k not in lastd:
                        lastd[k] = (dd, f[k])
                if len(lastd) == len(big2):
                    break
            unresolved += [k for k in big2 if k not in lastd]
            by_day = {}
            for k, (dd, c) in lastd.items():
                by_day.setdefault(dd, {})[k] = c
            for dd, grp3 in by_day.items():
                jobs += [({"year": y, "month": m, "day": dd}, b, MAX_DAY_PAGES) for b in batches(grp3)]

    def last_day(task):
        tf, k, facet = task
        d = G.get(SEARCH, {**base, **tf, "organismId": k, "limit": 0, "facet": facet, "facetLimit": 400})
        counts = d["facets"][0]["counts"] if d.get("facets") else []
        if not counts:
            return task, None
        best = max(counts, key=lambda c: int(c["name"]))
        return task, (int(best["name"]), best["count"])

    day_groups = {}
    for (tf, k, facet), res in POOL.map(last_day, single):
        if res is None:
            unresolved.append(k)
            continue
        key = tuple(sorted({**tf, facet: res[0]}.items()))
        day_groups.setdefault(key, {})[k] = res[1]
    for key, grp in day_groups.items():
        jobs += [(dict(key), b, MAX_DAY_PAGES) for b in batches(grp)]

    def run(job):
        tf, keys, max_pages = job
        count, complete = fetch_pages({**base, **tf, "organismId": keys}, col, max_pages, parallel=False)
        return keys if not complete else []

    for bad_keys in POOL.map(run, jobs):
        unresolved += bad_keys
    got = {o.lower() for o in col.by_org}
    bad = set(unresolved)
    missing = sorted(k for k in last if k not in got and k not in bad)
    animals = [a for a in col.animals(False, orgs) if a["individual"].lower() not in bad]
    return {"mode": "facets", "animals": animals, "skipped": col.skipped, "recordsRead": col.records,
            "recordsInQuery": None, "organismsListed": len(orgs), "undatedOrganisms": len(undated),
            "unresolved": sorted(bad), "listedButNoValidFix": len(missing)}


def result_path(ds):
    return G.http.dir / f"result_{V}_{ds}.json.gz"


def process_dataset(ds, x):
    p = result_path(ds)
    if p.exists():
        return json.loads(gzip.decompress(p.read_bytes()))
    t0 = time.time()
    r0 = G.http.requests
    if x["total"] <= FULL_MAX:
        res = process_full(ds)
    else:
        years = x["years"]
        if x["yearFacetFull"]:   # the discovery facet was cut at 60 years: read the full list
            d = G.get(SEARCH, {**qbase(ds), "limit": 0, "facet": "year", "facetLimit": 400})
            years = sorted(int(c["name"]) for c in d["facets"][0]["counts"])
        res = process_hier(ds, years)
    res["dataset"] = ds
    res["fetchedAt"] = now_iso()
    tmp = p.with_suffix(".tmp")
    tmp.write_bytes(gzip.compress(json.dumps(res, ensure_ascii=False).encode(), 5))
    tmp.replace(p)
    log(f"  {ds[:8]} {res['mode']:6} animals={len(res['animals'])} records={x['total']} "
        f"{time.time() - t0:.0f}s ~{G.http.requests - r0}req | {(x['meta'].get('title') or '')[:60]}")
    return res


# ----------------------------------------------------------------------------- metadata -> output

def method_from_protocol(proto, bor):
    """Method stated on the record itself (samplingProtocol), or None."""
    if not isinstance(proto, str) or not proto.strip():
        return None
    s = proto.lower()
    if re.search(r"tag attachment|tracking tags|^(capture|recapture|release|surgery)$|tomahawk", s):
        return "release"          # the tagging / capture / release event recorded by people, not a telemetry fix
    if "acoustic" in s:
        return "acoustic"
    if re.search(r"\bgps\b|device type= ?gps", s):
        return "gps"
    if "argos" in s:
        return "argos"
    if re.search(r"geolocat|\bgls\b|light[- ]level", s):
        return "geolocator"
    if re.search(r"radio|\bvhf\b", s):
        return "radio"
    if re.search(r"satellit|satelital|\bptt\b", s):
        return "satellite"
    return None


def _methods_in(text):
    found = set()
    if re.search(r"\bgps\b|global positioning", text):
        found.add("gps")
    if re.search(r"\bargos\b", text):
        found.add("argos")
    if re.search(r"geolocat|\bgls\b|light[- ]level", text):
        found.add("geolocator")
    if re.search(r"acoustic (telemetry|tag|track|receiver|transmitter|detection|array)|acoustically tagged", text):
        found.add("acoustic")
    if re.search(r"radio[- ]?(telemetry|tracking|tracked|collar)|\bvhf\b", text):
        found.add("radio")
    sat = bool(re.search(r"satellit|satelital|sat[ée]lite|\bptts?\b|platform transmitter", text))
    if len(found) == 1 and not (found == {"radio"} and sat):
        return next(iter(found))
    if found and found <= {"gps", "argos"}:
        return "satellite"        # a satellite tag, but the text does not say which kind of fix a record is
    if not found and sat:
        return "satellite"
    return "unknown"


def method_from_dataset(meta):
    """Method named by the dataset itself: its title first, otherwise title + description + keywords +
    sampling description. 'unknown' when it names none, or several that cannot be reconciled."""
    title = (meta.get("title") or "").lower()
    m = _methods_in(title)
    if m != "unknown":
        return m
    # "Radio transmitters" is a generic catalogue keyword on every OBIS-SEAMAP telemetry dataset: ignore it
    kw = " ; ".join(x for kc in meta.get("keywordCollections") or [] for x in (kc.get("keywords") or [])
                    if x and x.strip().lower() != "radio transmitters")
    text = html.unescape(re.sub(r"<[^>]+>", " ", " \n ".join([
        title, meta.get("description") or "", kw,
        json.dumps(meta.get("samplingDescription") or "", ensure_ascii=False)]))).lower()
    return _methods_in(text)


def aliases_for(k, meta, extra_gbif=()):
    al = [f"gbif:dataset:{k}"] + [f"gbif:dataset:{e}" for e in extra_gbif]
    dois = []
    if meta.get("doi"):
        dois.append(meta["doi"])
    for i in meta.get("identifiers") or []:
        if i.get("type") == "DOI" and i.get("identifier"):
            dois.append(i["identifier"])
    blob = html.unescape(json.dumps(meta, ensure_ascii=False))
    # Movebank Data Repository DOIs identify the same data package on Movebank
    dois += re.findall(r"10\.5441/[0-9A-Za-z./_-]+", blob)
    for d in dois:
        d = re.sub(r"^https?://(dx\.)?doi\.org/", "", d.strip(), flags=re.I).rstrip(".,;)\\\"'").lower()
        if d.startswith("10.") and f"doi:{d}" not in al:
            al.append(f"doi:{d}")
    for sid in re.findall(r"movebank\.org[^\s\"'<>]*?study(?:Id=)?(\d{3,})", blob, flags=re.I):
        if f"movebank:study:{sid}" not in al:
            al.append(f"movebank:study:{sid}")
    for sid in re.findall(r"Movebank study(?:\s+ID)?\s*:?\s*(?:<a[^>]*>)?\s*(\d{5,})", blob, flags=re.I):
        if f"movebank:study:{sid}" not in al:
            al.append(f"movebank:study:{sid}")
    for u in re.findall(r"obis\.org/dataset/([0-9a-f]{8}-[0-9a-f-]{27})", blob):
        if f"obis:dataset:{u}" not in al:
            al.append(f"obis:dataset:{u}")
    for c in re.findall(r"members\.oceantrack\.org/project\?ccode=([A-Za-z0-9._-]+)", blob):
        c = c.rstrip(".")
        if f"otn:{c}" not in al:
            al.append(f"otn:{c}")
    for u in re.findall(r"portal\.aodn\.org\.au/search\?uuid=([0-9a-f-]{36})", blob):
        if f"imos:{u}" not in al:
            al.append(f"imos:{u}")
    return al


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def assemble(included, info, disc, results, order):
    datasets, animals = {}, []
    stats = {"skipped": {}, "undatedOrganisms": 0, "unresolved": 0, "listedButNoValidFix": 0, "recordsRead": 0}
    inv_dups = {}
    for dup, keep in disc["dups"].items():
        inv_dups.setdefault(keep, []).append(dup)
    done = [k for k in order if k in results]
    not_reached = [k for k in order if k not in results]
    for k in done:
        res, x = results[k], info[k]
        meta = x["meta"]
        ds_method = method_from_dataset(meta)
        for sk, sv in res["skipped"].items():
            stats["skipped"][sk] = stats["skipped"].get(sk, 0) + sv
        stats["undatedOrganisms"] += res.get("undatedOrganisms") or 0
        stats["unresolved"] += len(res.get("unresolved") or [])
        stats["listedButNoValidFix"] += res.get("listedButNoValidFix") or 0
        stats["recordsRead"] += res["recordsRead"]
        if not res["animals"]:
            continue
        lic = meta.get("license")
        datasets[k] = {
            "name": meta.get("title") or k,
            "url": f"https://www.gbif.org/dataset/{k}",
            "license": LICENSES.get(lic, lic) or None,
            "citation": ((meta.get("citation") or {}).get("text") or None),
            "aliases": aliases_for(k, meta, inv_dups.get(k, ())),
        }
        for b in res["animals"]:
            a = {
                "id": f"gbif:{k}:{b['individual']}", "dataset": k, "individual": b["individual"],
                "sci": b["sci"] if isinstance(b.get("sci"), str) and b["sci"].strip() else None,
                "lat": b["lat"], "lon": b["lon"], "t": b["t"],
                "method": method_from_protocol(b.get("proto"), b.get("bor")) or ds_method,
                "accM": b["acc"] if isinstance(b.get("acc"), (int, float)) and b["acc"] > 0 else None,
            }
            if b["prec"] == "date":
                a["tPrecision"] = "date"
            if b.get("tFirst") is not None:
                a["tFirst"] = b["tFirst"]
            if b.get("n"):
                a["n"] = b["n"]
            a["track"] = b["track"]
            for src, dst in (("vern", "common"), ("rank", "taxonRank"), ("sex", "sex"), ("lifeStage", "lifeStage"),
                             ("species", "species")):
                if isinstance(b.get(src), str) and b[src].strip():
                    a[dst] = b[src]
            if b.get("taxonKey") is not None:
                a["taxonKey"] = b["taxonKey"]
            a["url"] = f"https://www.gbif.org/occurrence/{b['key']}"
            animals.append(a)
    animals.sort(key=lambda a: (-a["t"], a["id"]))

    # organisms in datasets that were not reached: one cheap facet request each (cached)
    nr = []
    if not_reached:
        def cnt(k):
            try:
                return k, len(facet_org(qbase(k)))
            except HttpError as e:
                return k, None
        with ThreadPoolExecutor(4) as ex:
            for k, n in ex.map(cnt, not_reached):
                nr.append({"key": k, "title": info[k]["meta"].get("title"), "records": info[k]["total"],
                           "organismIds": n, "lastYear": info[k]["years"][-1] if info[k]["years"] else None})
    nr_orgs = sum(x["organismIds"] or 0 for x in nr)
    nr_recs = sum(x["records"] for x in nr)

    cat_no_org = disc["catNoOrg"]
    cno_recs = sum((v.get("recordCount") or 0) for v in cat_no_org.values())
    methods = {}
    for a in animals:
        methods[a["method"]] = methods.get(a["method"], 0) + 1
    sk = stats["skipped"]
    notes = (
        f"GBIF occurrence datasets that come from animal telemetry and bio-logging and whose records carry a Darwin Core "
        f"organismID: one entry per organismID per dataset, at the latest georeferenced record GBIF holds for it. "
        f"Discovery: GBIF reports {disc['orgRecords']:,} georeferenced animal records with an organismID in {disc['orgDatasets']:,} datasets; "
        f"{len(included)} of those datasets were kept as tracking datasets (GBIF's own dataset category 'Tracking', or telemetry terms in "
        f"the dataset's title, description, keywords or sampling protocol; {len(disc['excludedManual'])} matches were removed by hand as not "
        f"telemetry; {len(disc['dups'])} datasets registered twice under the same DOI were merged). "
        f"Fetched: {len(done)} of {len(included)} datasets, giving {len(animals):,} animals in {len(datasets)} datasets. "
        + (f"NOT reached within the time budget: {len(nr)} datasets with {nr_orgs:,} organismIDs and {nr_recs:,} records "
           f"(GBIF limits how fast it can be read; the datasets still missing are a mix of large and small ones, old and recent). " if nr else
           "Every kept dataset was fetched. ")
        + f"Left out: records without organismID ({sk.get('noOrganismId', 0):,} read and skipped); records whose eventDate is missing or "
        f"coarser than a day ({sk.get('noDayPreciseDate', 0):,}); records GBIF flags with a coordinate issue, which are excluded by the "
        f"query (hasGeospatialIssue=false) or skipped ({sk.get('geoIssue', 0):,} skipped after reading); records dated in the future "
        f"({sk.get('future', 0):,}); {stats['undatedOrganisms']:,} organismIDs with no dated record; {stats['unresolved']:,} organismIDs whose last "
        f"day could not be narrowed down; {stats['listedButNoValidFix']:,} organismIDs whose last-period records were all unusable. "
        f"{len(cat_no_org)} further datasets that GBIF categorises as 'Tracking' ({cno_recs:,} records) carry no organismID, so their "
        f"individuals cannot be told apart and they are not included (GBIF's category is keyword-based and also contains non-telemetry datasets). "
        f"Also not included: {len(disc['excludedAgg'])} OBIS-SEAMAP datasets titled '{AGG_MARK}' ({disc['excludedAggRecords']:,} records). "
        f"They are summaries of restricted telemetry datasets, not fixes: one record is a 1-degree cell and a time interval for a species, "
        f"its organismID lists every animal seen in the cell, and GBIF often reduces the interval to a year, so neither a position nor a time "
        f"of an individual's last fix can be read from them. "
        f"Many publishers thin their data before sending it to GBIF (for example the first position per hour), so the latest record on GBIF "
        f"can be older than the latest fix on the original platform. Acoustic telemetry positions are the receiver's. "
        f"Times without a zone designator are read as UTC, as GBIF indexes them. 'sci' is GBIF's interpreted scientificName; "
        f"'species' and 'taxonKey' are GBIF backbone values of the same record. method comes from the record's samplingProtocol, "
        f"otherwise from the dataset's own description ('unknown' when it names none or several); 'release' marks a tagging or release event "
        f"recorded by people when that is the organism's latest record. accM is the record's coordinateUncertaintyInMeters. "
        f"n is the number of georeferenced records GBIF holds for the organismID in that dataset; track holds the most recent fixes that were read (at most 40)."
    )
    payload = {
        "source": "gbif", "sourceName": "GBIF", "kind": "telemetry", "homepage": "https://www.gbif.org/",
        "fetchedAt": now_iso(), "license": "per dataset", "notes": notes, "datasets": datasets, "animals": animals,
    }
    report = {
        "included": len(included), "done": len(done), "datasetsWithAnimals": len(datasets), "animals": len(animals),
        "notReached": nr, "notReachedOrganismIds": nr_orgs, "notReachedRecords": nr_recs, "stats": stats, "methods": methods,
        "excludedAgg": len(disc["excludedAgg"]), "excludedAggRecords": disc["excludedAggRecords"],
        "catNoOrg": len(cat_no_org), "catNoOrgRecords": cno_recs,
        "dups": disc["dups"], "excludedManual": disc["excludedManual"], "orgDatasets": disc["orgDatasets"],
        "orgRecords": disc["orgRecords"], "requests": G.http.requests, "cacheHits": G.http.cache_hits,
        "movebankAliases": sum(1 for d in datasets.values() if any(a.startswith("movebank:") for a in d["aliases"])),
        "otnAliases": sum(1 for d in datasets.values() if any(a.startswith("otn:") for a in d["aliases"])),
        "obisAliases": sum(1 for d in datasets.values() if any(a.startswith("obis:") for a in d["aliases"])),
        "catNoOrgTop": sorted(((v.get("recordCount") or 0, v.get("title")) for v in cat_no_org.values()), reverse=True)[:15],
    }
    (G.http.dir / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=1))
    write_source(payload)
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget-min", type=float, default=9.0, help="stop starting new datasets after this many minutes")
    ap.add_argument("--assemble-only", action="store_true")
    ap.add_argument("--skip-small", action="store_true", help="do not read the small datasets (testing)")
    ap.add_argument("--only", help="comma-separated dataset key prefixes (testing)")
    args = ap.parse_args()
    t0 = time.time()
    included, info, disc = discover()
    # most recently active first; within a year the cheaper datasets first
    order = sorted(included, key=lambda k: (-(info[k]["years"][-1] if info[k]["years"] else 0), info[k]["total"], k))
    if args.only:
        pre = tuple(args.only.split(","))
        order = [k for k in order if k.startswith(pre)]
    results = {}
    for k in order:
        p = result_path(k)
        if p.exists():
            results[k] = json.loads(gzip.decompress(p.read_bytes()))
    todo = [k for k in order if k not in results]
    log(f"{len(results)} datasets already done, {len(todo)} to do")
    if not args.assemble_only and todo:
        # Phase 1: datasets that need facet narrowing, newest first, until the time budget is used.
        # Phase 2: the small datasets, all of them: reading one completely costs about as many requests
        #          (1.9 on average) as merely counting the organisms it would otherwise be reported missing.
        big = [k for k in todo if info[k]["total"] > FULL_MAX]
        small = [k for k in todo if info[k]["total"] <= FULL_MAX]
        lock = threading.Lock()

        def run_phase(keys, deadline):
            it = iter(keys)

            def worker():
                while True:
                    with lock:
                        if deadline is not None and time.time() > deadline:
                            return
                        k = next(it, None)
                    if k is None:
                        return
                    try:
                        r = process_dataset(k, info[k])
                        with lock:
                            results[k] = r
                    except Exception as e:  # keep going; the dataset stays "not reached"
                        log(f"  FAILED {k}: {e!r}"[:300])

            threads = [threading.Thread(target=worker) for _ in range(4)]
            for th in threads:
                th.start()
            for th in threads:
                th.join()

        run_phase(big, t0 + args.budget_min * 60)
        log(f"phase 1 (facet-narrowed datasets) ended after {time.time() - t0:.0f}s")
        if not args.skip_small:
            run_phase(small, None)
        log(f"fetch phase: {time.time() - t0:.0f}s, {G.http.requests} requests, {G.http.cache_hits} cache hits, "
            f"{G.throttled} HTTP 429 answers")
    rep = assemble(included, info, disc, results, order)
    log(json.dumps({k: v for k, v in rep.items() if k not in ("notReached", "dups", "catNoOrgTop")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
