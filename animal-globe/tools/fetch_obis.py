#!/usr/bin/env python3
"""Fetch every individually tracked animal that OBIS (api.obis.org, API v3) holds.

    python3 tools/fetch_obis.py [--budget-min 9] [--workers 4] [--plan-only]

Output: data/src/obis.json (see tools/SOURCE_SCHEMA.md). Standard library only.

What the OBIS API offers (all confirmed by live probes, see the report):
  * /occurrence has NO basisOfRecord or organismID filter (unknown parameters are ignored
    silently), so telemetry cannot be asked for directly.
  * /facet?composite=true&facets=a,b returns up to 10000 (a, b) buckets, null values included,
    without paging. With datasetid it is small enough to list every organismID of a dataset.
  * /occurrence pages by `after=<id>` (results are ordered by id), size <= 10000, and
    startdate/enddate select on the day of OBIS's `date_mid`.

Method:
  1. list all datasets, and (dataset, basisOfRecord) counts for the whole index;
  2. candidates = datasets with MachineObservation records, or tracking words in their metadata;
     for each, one composite facet (organismID, date_year);
  3. keep candidates that have organismID values AND are tracking data by their own metadata;
  4. for each kept dataset read the records that can contain each organism's newest fix:
     small datasets entirely; large ones only the last year of each organism (or, where that is
     cheaper, only its last day, found with (organismID, date_mid) composite facets);
  5. one output record per (dataset, organismID) with the newest valid fix.

Work is ordered newest year first. Every HTTP response is cached on disk, so a run that stops
at its time budget resumes where it left off; whatever is still missing is counted in `notes`.
"""
import argparse
import html
import json
import math
import re
import sys
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from common import Http, HttpError, now_iso, now_ms, write_source

API = "https://api.obis.org/v3/"
PAGE = 10000            # the API refuses size > 10000 ("Size 20000 too large")
BUCKETS = 10000         # same ceiling for /facet
SMALL_DATASET = 30000   # datasets up to this many records are read completely
MAX_BYTES = 55_000_000  # contract: keep the file under about 60 MB; tracks of the oldest animals go first
TRACK_MAX = 40
KEEP = TRACK_MAX        # newest records kept per organism while streaming

FIELDS = ("id,organismID,eventDate,date_start,date_end,decimalLatitude,decimalLongitude,"
          "coordinateUncertaintyInMeters,scientificName,basisOfRecord,samplingProtocol,eventType,"
          "occurrenceRemarks,vernacularName,sex")
SURVEY_FACETS = ("samplingProtocol,basisOfRecord,collectionCode,institutionCode,license,eventType,"
                 "georeferenceProtocol,georeferenceSources,type,organismScope,kingdom,flags,datasetID,"
                 "dataGeneralizations")

# --- which datasets are animal telemetry -------------------------------------------------------
# Candidate filter (broad, only decides which datasets get the organismID facet request).
CAND_RX = re.compile(r"telemetr|satellite|argos|\bgps\b|geolocat|\bptt\b|biologg|bio-logg|acoustic|\btag|"
                     r"tracking|\btrack|transmitter|migration|movement", re.I)
# Record-level protocols that only tag data carry.
TELE_PROTOCOLS = {"gps", "acoustic detection", "acoustic telemetry", "satellite telemetry", "tracking tags"}
# Dataset keywords that state it (OBIS-SEAMAP uses "Telemetry" / "Tagged animal").
TELE_KEYWORD_RX = re.compile(r"^(telemetry|tagged animal|acoustic telemetry|biologging|bio-logging|animal tracking|"
                             r"animal telemetry network|satellite telemetry|satellite tracking|gps tracking|"
                             r"biotelemetry)$", re.I)
# Tracking words in title or abstract.
TELE_TEXT_RX = re.compile(r"telemetr|satellite[- ](track|tag|telemetry|transmit|relay|link|archival)|marcaje satelital|"
                          r"pop-?up (satellite|archival)|geolocat|\bGPS\b|argos|"
                          r"\bPTTs?\b|\bPSATs?\b|acoustic(ally)?[- ](tag|telemetry|track|receiver|transmit)|bio-?logg|"
                          r"data[- ]?logger|\btracking\b|\btracks? of\b|transmitter", re.I)
# Titles that contain a tracking word without being tracking data (used only for the "no organismID" count).
NOT_TRACKING_TITLE_RX = re.compile(r"visual census", re.I)
OTN_NODE = "OTN-OBIS"
# Datasets that have organismID values and pass a text rule, but are not electronic tracking.
# Each was read by hand (title, abstract, sample record) on 2026-12-01.
NOT_TELEMETRY_PREFIX = {
    # keyed by the first 8 hex digits of the OBIS dataset UUID (checked to be unique at run time)
    "55e8c1e5": "conventional (spaghetti/disc) tag mark-recapture, 1953-1999",
    "0a339f70": "conventional tag mark-recapture, 1954-1993",
    "472bfcd1": "conventional tag releases and recaptures, 1983-1997",
    "16d92f0c": "phytoplankton samples",
    "cec21074": "photo-identification catalogue",
    "ed01ebd0": "material samples",
    "fdde5055": "visual sightings",
    "5d1b1b7b": "vessel survey sightings",
    "a454b469": "algae samples",
    "2727dda4": "visual observations",
    "8f6a5d05": "coral settlement monitoring",
    "a4dad102": "fixed hydrophone (passive acoustics)",
    "393a5b7a": "drone photo-identification",
    "afed413b": "ROV / benthic survey",
    "99e432a3": "ROV / benthic survey",
    "d0631974": "ROV / benthic survey",
    "3e24d236": "fixed hydrophones (passive acoustics)",
}

TAG_EVENT_PROTOCOLS = {"tracking tags", "capture", "release", "tag attachment"}
TAG_EVENT_REMARK_RX = re.compile(r"\brelease|\bcapture|\btagg|\bdeploy", re.I)

_print_lock = threading.Lock()


def log(*a):
    with _print_lock:
        print(time.strftime("%H:%M:%S"), *a, flush=True)


def clean(text):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(text or ""))).strip()


def is_machine(bor):
    return bool(bor) and "machine" in str(bor).lower()


# --- time ------------------------------------------------------------------------------------
_DT_RX = re.compile(r"^\s*(\d{4})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?\s*"
                    r"(Z|[+-]\d{2}(?::?\d{2})?)?)?\s*$")


def parse_event_end(event_date):
    """The END of a Darwin Core eventDate (a single instant, or the part after '/').

    Returns (utc_ms or None, seconds_of_day or None). utc_ms is set only when the text carries a
    time AND a zone designator, i.e. when the instant is unambiguous. Nothing is assumed otherwise.
    """
    if not isinstance(event_date, str):
        return None, None
    part = event_date.split("/")[-1]
    m = _DT_RX.match(part)
    if not m:
        return None, None
    y, mo, d, hh, mi, ss, zone = m.groups()
    if hh is None:
        return None, None
    try:
        sod = int(hh) * 3600 + int(mi) * 60 + int(ss or 0)
        if zone is None:
            return None, sod
        if zone == "Z":
            off = timedelta(0)
        else:
            sign = -1 if zone[0] == "-" else 1
            digits = zone[1:].replace(":", "")
            off = sign * timedelta(hours=int(digits[:2]), minutes=int(digits[2:] or 0))
        dt = datetime(int(y), int(mo), int(d), int(hh), int(mi), int(ss or 0), tzinfo=timezone(off))
        return int(dt.timestamp() * 1000), sod
    except ValueError:
        return None, None


def ymd(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d")


# --- method ----------------------------------------------------------------------------------
def text_method(text):
    """Positioning method named by a piece of dataset metadata, or None when absent or mixed."""
    if not text:
        return None
    found = set()
    if re.search(r"\bGPS\b|global positioning", text, re.I):
        found.add("gps")
    if re.search(r"argos", text, re.I):
        found.add("argos")
    if re.search(r"geolocat|light[- ]level|\bGLS\b", text, re.I):
        found.add("geolocator")
    if re.search(r"acoustic", text, re.I):
        found.add("acoustic")
    if re.search(r"satellite|satelital|\bPTTs?\b|\bPSATs?\b|pop-?up", text, re.I):
        found.add("satellite")
    if re.search(r"\bVHF\b|radio[- ]?(track|telemetry|tag|transmit)", text, re.I):
        found.add("radio")
    if not found:
        return None
    if len(found) == 1:
        return next(iter(found))
    if found <= {"gps", "argos", "satellite"}:
        if found == {"gps", "satellite"}:
            return "gps"
        if found == {"argos", "satellite"}:
            return "argos"
        return "satellite"  # both GPS and Argos are named: the record itself does not say which
    return None


def dataset_method(d):
    return text_method(d.get("title") or "") or text_method(clean(d.get("abstract"))) or "unknown"


def record_method(rec, ds_method, ds_flags):
    """(method, accepted). accepted=False: a non-tag record (e.g. a sighting) inside a tracking dataset.

    ds_flags = (dataset has MachineObservation records, dataset belongs to the OTN node).
    """
    ds_has_machine, ds_is_otn = ds_flags
    sp = (rec.get("samplingProtocol") or "").strip().lower()
    et = (rec.get("eventType") or "").strip().lower()
    rem = rec.get("occurrenceRemarks") or ""
    if not is_machine(rec.get("basisOfRecord")):
        if sp in TAG_EVENT_PROTOCOLS or et in TAG_EVENT_PROTOCOLS or TAG_EVENT_REMARK_RX.search(rem) or ds_is_otn:
            # tagging / release event: position noted by the tagging team. The Ocean Tracking Network publishes
            # its tag releases as HumanObservation records (several of its datasets are "Tag Release Metadata").
            return "release", True
        if ds_has_machine:
            return None, False     # mixed dataset: only its machine records and tag events are fixes
    if sp in TAG_EVENT_PROTOCOLS or et in TAG_EVENT_PROTOCOLS:
        return "release", True
    for src in (sp, et):
        if not src:
            continue
        if re.search(r"\bgps\b", src):
            return "gps", True
        if "argos" in src:
            return "argos", True
        if re.search(r"geolocat|light[- ]level|\bgls\b", src):
            return "geolocator", True
        if "acoustic" in src:
            return "acoustic", True
        if "satellite" in src:
            return "satellite", True
        if re.search(r"\bvhf\b|radio", src):
            return "radio", True
    m = text_method(rem) if re.search(r"track|telemetr|tag", rem, re.I) else None
    return (m or ds_method), True


# --- API helpers -------------------------------------------------------------------------------
class Stop(Exception):
    """Raised inside a task when the time budget is used up."""


class Fetcher:
    def __init__(self, deadline):
        self.http = Http("obis", min_interval=0.1, timeout=300)
        self.deadline = deadline

    def check(self):
        if time.time() > self.deadline:
            raise Stop()

    def facet(self, params):
        return self.http.get(API + "facet", params)["results"]

    def composite(self, facets, did, start=None, end=None):
        p = {"facets": facets, "composite": "true", "size": BUCKETS, "datasetid": did}
        if start:
            p["startdate"] = start
        if end:
            p["enddate"] = end
        return self.facet(p)

    def records(self, did, start=None, end=None):
        """Yield every occurrence of a dataset (optionally of a date_mid window), id-ordered pages."""
        after, got, total = None, 0, None
        while True:
            if after is not None:
                self.check()
            p = {"datasetid": did, "size": PAGE, "fields": FIELDS}
            if start:
                p["startdate"] = start
            if end:
                p["enddate"] = end
            if after:
                p["after"] = after
            r = self.http.get(API + "occurrence", p)
            res = r.get("results") or []
            if total is None:
                total = r.get("total")
            got += len(res)
            yield from res
            if len(res) < PAGE:
                break
            after = res[-1]["id"]
        if total is not None and got != total:
            log(f"note: {did} {start}..{end}: API total {total}, received {got}")


# --- per-organism accumulator --------------------------------------------------------------------
class Org:
    __slots__ = ("recs", "n_dated", "first", "skipped", "interval")

    def __init__(self):
        self.recs = []       # (sortkey, lon, lat, t_ms, precise, (method, sci, accM, vernacularName, sex))
        self.n_dated = 0
        self.first = None    # (sortkey, t_ms)
        self.skipped = 0
        self.interval = False  # some record spans more than one day (eventDate start/end)

    def add(self, key, lon, lat, t, precise, rec):
        if self.first is None or key < self.first[0]:
            self.first = (key, t)
        self.recs.append((key, lon, lat, t, precise, rec))
        if len(self.recs) > 3 * KEEP:
            self.recs.sort(key=lambda x: x[0])
            del self.recs[:-KEEP]


def consume(rec, orgs, wanted, st, now, ds_method, ds_has_machine):
    """Fold one API record into `orgs` (dict organismID -> Org). Returns nothing; counts go to `st`."""
    oid = rec.get("organismID")
    if oid is None or not str(oid).strip():
        st["no_organism"] += 1
        return
    oid = str(oid)
    if wanted is not None and oid not in wanted:
        return
    day = rec.get("date_end")
    if not isinstance(day, (int, float)):
        st["no_date"] += 1
        return
    o = orgs.get(oid)
    if o is None:
        o = orgs[oid] = Org()
    o.n_dated += 1
    method, ok = record_method(rec, ds_method, ds_has_machine)
    if not ok:
        st["not_a_fix"] += 1
        o.skipped += 1
        return
    lat, lon = rec.get("decimalLatitude"), rec.get("decimalLongitude")
    if (not isinstance(lat, (int, float)) or not isinstance(lon, (int, float)) or isinstance(lat, bool)
            or not -90 <= lat <= 90 or not -180 <= lon <= 180 or (abs(lat) < 1e-9 and abs(lon) < 1e-9)):
        st["bad_position"] += 1
        o.skipped += 1
        return
    utc_ms, sod = parse_event_end(rec.get("eventDate"))
    day = int(day)
    if utc_ms is not None:
        t, precise = utc_ms, True
        key = (utc_ms - utc_ms % 86400000, utc_ms % 86400000)
    else:
        # no zone (or no time) in eventDate: only the day is certain. OBIS's own date_end is used.
        t, precise = day, False
        key = (day, sod * 1000 if sod is not None else 86399999)
    if rec.get("date_start") != rec.get("date_end"):
        st["multi_day_interval"] += 1
        o.interval = True
    if t > now:
        st["future"] += 1
        o.skipped += 1
        return
    o.add(key, lon, lat, t, precise, (method, rec.get("scientificName"), rec.get("coordinateUncertaintyInMeters"),
                                      rec.get("vernacularName"), rec.get("sex")))


# --- planning ------------------------------------------------------------------------------------
def year_table(f, did, buckets):
    """(organismID, date_year) buckets -> ({org: {year: n}}, {year: n_without_organism}, complete?)."""
    if len(buckets) >= BUCKETS:
        # truncated: ask again one year at a time
        years = [b["key"] for b in f.facet({"facets": "date_year", "size": 500, "datasetid": did})["date_year"]]
        buckets, complete = [], True
        for y in years:
            part = f.composite("organismID,date_year", did, f"{y}-01-01", f"{y}-12-31")
            if len(part) >= BUCKETS:
                complete = False
            buckets.extend(part)
    else:
        complete = True
    orgs, null_org = defaultdict(dict), Counter()
    for b in buckets:
        o, y, n = b["key"].get("organismID"), b["key"].get("date_year"), b["records"]
        if o is None or not str(o).strip():
            null_org[y] += n
        else:
            orgs[str(o)][y] = orgs[str(o)].get(y, 0) + n
    return orgs, null_org, complete


def narrow_windows(year, active, today):
    """Date windows (newest first) small enough that (organism, day) buckets fit one facet call."""
    span = max(1, min(366, (BUCKETS - 1000) // max(1, active)))
    end = min(datetime(year, 12, 31, tzinfo=timezone.utc), today)
    first = datetime(year, 1, 1, tzinfo=timezone.utc)
    out = []
    while end >= first:
        start = max(first, end - timedelta(days=span - 1))
        out.append((start, end))
        end = start - timedelta(days=1)
    return out


def org_days(f, did, start, end):
    """All (organismID, date_mid) buckets of a window; halves the window if the facet is full."""
    b = f.composite("organismID,date_mid", did, start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d"))
    if len(b) < BUCKETS:
        return b
    if start >= end:
        raise RuntimeError("more than 10000 organisms on one day")
    mid = start + (end - start) / 2
    mid = datetime(mid.year, mid.month, mid.day, tzinfo=timezone.utc)
    return org_days(f, did, mid + timedelta(days=1), end) + org_days(f, did, start, mid)


# --- tasks ---------------------------------------------------------------------------------------
def run_task(f, task, now):
    kind, did = task["kind"], task["did"]
    dm, hm = task["ds_method"], task["ds_has_machine"]
    st, orgs = Counter(), {}
    if kind == "all":
        for rec in f.records(did):
            st["records_read"] += 1
            consume(rec, orgs, None, st, now, dm, hm)
    elif kind == "year":
        y, wanted = task["year"], task["wanted"]
        for rec in f.records(did, f"{y}-01-01", f"{y}-12-31"):
            st["records_read"] += 1
            consume(rec, orgs, wanted, st, now, dm, hm)
    elif kind == "narrow":
        y, wanted = task["year"], task["wanted"]
        today = datetime.now(timezone.utc)
        last_day, remaining = {}, set(wanted)
        for start, end in narrow_windows(y, task["active"], today):
            f.check()
            for b in org_days(f, did, start, end):
                o, d = b["key"].get("organismID"), b["key"].get("date_mid")
                if o is None or d is None:
                    continue
                o = str(o)
                if o in remaining and (o not in last_day or d > last_day[o]):
                    last_day[o] = d
            remaining -= set(last_day)
            if not remaining:
                break
        by_day = defaultdict(set)
        for o, d in last_day.items():
            by_day[d].add(o)
        for d in sorted(by_day, reverse=True):
            f.check()
            day = ymd(d)
            for rec in f.records(did, day, day):
                st["records_read"] += 1
                consume(rec, orgs, by_day[d], st, now, dm, hm)
        st["narrow_days"] += len(by_day)
    if kind != "all" and st.get("multi_day_interval"):
        st["multi_day_interval_in_windowed_dataset"] += st["multi_day_interval"]
    return orgs, st


def build_animals(did, orgs, plan_orgs, complete_history, st):
    out = []
    for oid, o in orgs.items():
        o.recs.sort(key=lambda x: x[0])
        # newest accepted record
        accepted = list(reversed(o.recs[-TRACK_MAX:]))
        if not accepted:
            st["organisms_without_valid_fix"] += 1
            continue
        key, lon, lat, t, precise, (method, sci, acc, vn, sx) = accepted[0]
        sci = sci.strip() if isinstance(sci, str) and sci.strip() else None
        try:
            acc = float(acc) if acc is not None and not isinstance(acc, bool) else None
            if acc is not None and (not math.isfinite(acc) or acc <= 0):
                acc = None
            if acc is not None and acc == int(acc):
                acc = int(acc)
        except (TypeError, ValueError):
            acc = None
        a = {"id": f"obis:{did}:{oid}", "dataset": did, "individual": oid, "sci": sci,
             "lat": lat, "lon": lon, "t": t, "method": method, "accM": acc}
        if not precise:
            a["tPrecision"] = "date"
        n = sum(c for y, c in plan_orgs.get(oid, {}).items() if y is not None) if plan_orgs is not None else 0
        if not n:
            n = o.n_dated
        if n:
            a["n"] = int(n)
        if complete_history and not o.interval and o.first is not None and o.first[1] <= t:
            a["tFirst"] = o.first[1]
        # track: the newest consecutive fixes that share the time precision of the newest one
        track = []
        for k2, lo2, la2, t2, p2, _x in accepted:
            if p2 != precise or (track and t2 > track[-1][2]):
                break
            track.append([lo2, la2, t2])
        track.reverse()
        if len(track) > 1 and not o.interval:
            a["track"] = track
        if isinstance(vn, str) and vn.strip():
            a["common"] = vn.strip()
        if isinstance(sx, str) and sx.strip():
            a["sex"] = sx.strip()
        out.append(a)
    return out


# --- main ----------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--budget-min", type=float, default=9.0, help="stop starting new requests after this many minutes")
    ap.add_argument("--workers", type=int, default=4, help="concurrent requests (the API host gets at most 4)")
    ap.add_argument("--plan-only", action="store_true")
    args = ap.parse_args()
    t_start = time.time()
    f = Fetcher(t_start + args.budget_min * 60)
    workers = max(1, min(4, args.workers))
    now = now_ms()
    fetched_at = now_iso()

    # 1. datasets and basisOfRecord per dataset
    listing = f.http.get(API + "dataset")
    dsmeta = {d["id"]: d for d in listing["results"]}
    index_total = f.http.get(API + "occurrence", {"size": 1}).get("total")
    bor_b = f.facet({"facets": "dataset_id,basisOfRecord", "composite": "true", "size": BUCKETS})
    if len(bor_b) >= BUCKETS:
        raise SystemExit("dataset x basisOfRecord facet is full; the method needs revising")
    bor = defaultdict(dict)
    for b in bor_b:
        bor[b["key"]["dataset_id"]][b["key"]["basisOfRecord"]] = b["records"]
    machine_ds = {k for k, v in bor.items() if any(is_machine(x) for x in v)}
    machine_records = sum(n for v in bor.values() for k, n in v.items() if is_machine(k))

    def meta_text(d):
        return " ".join([d.get("title") or "", d.get("abstract") or ""] + [k.get("keyword") or "" for k in (d.get("keywords") or [])])

    keyword_ds = {k for k, d in dsmeta.items() if CAND_RX.search(meta_text(d))}
    candidates = sorted((machine_ds | keyword_ds) & set(dsmeta))
    log(f"datasets listed {len(dsmeta)} (API total {listing.get('total')}); MachineObservation in {len(machine_ds)}; candidates {len(candidates)}")

    # 2. organismID x year per candidate
    def scan(did):
        return did, f.composite("organismID,date_year", did)

    with ThreadPoolExecutor(workers) as ex:
        scans = dict(ex.map(scan, candidates))

    def tele_rule(did, survey=None):
        """Name of the metadata rule that marks the dataset as tracking data, or None."""
        d = dsmeta[did]
        if survey is not None:
            prot = {str(i["key"]).strip().lower() for k in ("samplingProtocol", "eventType") for i in survey.get(k, [])}
            if prot & TELE_PROTOCOLS:
                return "protocol"
        if any(TELE_KEYWORD_RX.match((k.get("keyword") or "").strip()) for k in d.get("keywords") or []):
            return "keyword"
        if any(n.get("name") == OTN_NODE for n in d.get("nodes") or []):
            return "otn-node"
        if TELE_TEXT_RX.search(d.get("title") or ""):
            return "title"
        if TELE_TEXT_RX.search(clean(d.get("abstract"))):
            return "abstract"
        return None

    with_org, without_org = [], []
    for did in candidates:
        has = any(b["key"].get("organismID") not in (None, "") for b in scans[did])
        (with_org if has else without_org).append(did)

    def survey(did):
        return did, f.facet({"facets": SURVEY_FACETS, "size": 20, "datasetid": did})

    with ThreadPoolExecutor(workers) as ex:
        surveys = dict(ex.map(survey, with_org))

    # 3. classify
    prefixes = Counter(d[:8] for d in dsmeta)
    included, excluded_reviewed, excluded_no_rule, excluded_kingdom = {}, {}, [], []
    for did in with_org:
        rule = tele_rule(did, surveys[did])
        if did[:8] in NOT_TELEMETRY_PREFIX and prefixes[did[:8]] == 1:
            excluded_reviewed[did] = NOT_TELEMETRY_PREFIX[did[:8]]
        elif rule is None:
            excluded_no_rule.append(did)
        elif {str(i["key"]) for i in surveys[did].get("kingdom", [])} - {"Animalia"}:
            excluded_kingdom.append(did)
        else:
            included[did] = rule
    # tracking datasets that cannot be used because no record has an organismID
    no_id_tracking = [d for d in without_org if tele_rule(d) in ("keyword", "otn-node", "title")
                      and not NOT_TRACKING_TITLE_RX.search(dsmeta[d].get("title") or "")]
    no_id_tracking_records = sum(dsmeta[d].get("records") or 0 for d in no_id_tracking)
    machine_without_org = [d for d in without_org if d in machine_ds]
    log(f"with organismID {len(with_org)}; included {len(included)}; excluded: reviewed {len(excluded_reviewed)}, "
        f"no tracking wording {len(excluded_no_rule)}, non-animal {len(excluded_kingdom)}; "
        f"tracking datasets without any organismID {len(no_id_tracking)} ({no_id_tracking_records} records)")

    # 4. plan
    tasks, plans, ds_info = [], {}, {}
    null_org_records, null_org_datasets, undated_only, incomplete_tables = 0, 0, 0, []
    for did in included:
        ds_info[did] = (dataset_method(dsmeta[did]),
                        (any(is_machine(i["key"]) for i in surveys[did].get("basisOfRecord", [])),
                         any(n.get("name") == OTN_NODE for n in dsmeta[did].get("nodes") or [])))
        orgs, null_org, complete = year_table(f, did, scans[did])
        if not complete:
            incomplete_tables.append(did)
        nn = sum(null_org.values())
        null_org_records += nn
        null_org_datasets += 1 if nn else 0
        plans[did] = orgs
        total = dsmeta[did].get("records") or 0
        dated = {o: {y: n for y, n in ys.items() if y is not None} for o, ys in orgs.items()}
        undated_only += sum(1 for o, ys in dated.items() if not ys)
        years_all = [y for ys in dated.values() for y in ys]
        if not years_all:
            continue
        if total <= SMALL_DATASET:
            tasks.append({"kind": "all", "did": did, "year": max(years_all), "cost": 0.5 + total / PAGE * 4.0,
                          "norgs": sum(1 for ys in dated.values() if ys)})
            continue
        last = {o: max(ys) for o, ys in dated.items() if ys}
        by_year = defaultdict(set)
        for o, y in last.items():
            by_year[y].add(o)
        for y, wanted in by_year.items():
            n_y = sum(ys.get(y, 0) for ys in dated.values()) + null_org.get(y, 0)
            active = sum(1 for ys in dated.values() if y in ys) + 1
            cost_page = math.ceil(n_y / PAGE) * 4.0
            n_win = math.ceil(366 / max(1, min(366, (BUCKETS - 1000) // active)))
            cost_narrow = n_win * 0.9 + len(wanted) * (0.5 + n_y / 366 / PAGE * 4.0)
            if cost_narrow < cost_page:
                tasks.append({"kind": "narrow", "did": did, "year": y, "wanted": wanted, "active": active,
                              "cost": cost_narrow, "norgs": len(wanted)})
            else:
                tasks.append({"kind": "year", "did": did, "year": y, "wanted": wanted, "cost": cost_page,
                              "norgs": len(wanted)})
    for t in tasks:
        t["ds_method"], t["ds_has_machine"] = ds_info[t["did"]]
    tasks.sort(key=lambda t: (-t["year"], t["cost"]))
    planned_orgs = sum(t["norgs"] for t in tasks)
    log(f"plan: {len(tasks)} tasks ({Counter(t['kind'] for t in tasks)}), {planned_orgs} organisms, "
        f"estimated {sum(t['cost'] for t in tasks) / 60:.1f} request-minutes; "
        f"records without organismID in included datasets {null_org_records} ({null_org_datasets} datasets)")
    if args.plan_only:
        by = Counter()
        for t in tasks:
            by[t["year"]] += t["cost"]
        log("cost by year (s):", sorted((y, round(c)) for y, c in by.items())[-15:])
        return

    # 5. run, newest year first
    results, stats, done, not_done = defaultdict(dict), Counter(), [], []

    def work(task):
        if time.time() > f.deadline:
            return task, None, None
        try:
            orgs, st = run_task(f, task, now)
            return task, orgs, st
        except Stop:
            return task, None, None
        except (HttpError, RuntimeError) as e:
            log("task failed:", task["kind"], task["did"], task["year"], repr(e)[:200])
            return task, None, Counter(failed=1)

    with ThreadPoolExecutor(workers) as ex:
        for i, (task, orgs, st) in enumerate(ex.map(work, tasks)):
            if orgs is None:
                not_done.append(task)
                if st:
                    stats["tasks_failed"] += 1
                continue
            done.append(task)
            stats.update(st)
            wanted = task.get("wanted")
            for oid, o in orgs.items():
                if wanted is None or oid in wanted:
                    results[task["did"]][oid] = (o, task["kind"])
                    if task["kind"] == "year":
                        stats["year_window_organisms"] += 1
                        if o.n_dated != plans[task["did"]].get(oid, {}).get(task["year"]):
                            stats["year_window_count_mismatch"] += 1
            if i % 100 == 0:
                log(f"task {i}/{len(tasks)} year {task['year']} elapsed {time.time() - t_start:.0f}s "
                    f"requests {f.http.requests} cache hits {f.http.cache_hits}")

    # 6. assemble
    animals, datasets = [], {}
    for did in included:
        d, sv = dsmeta[did], surveys[did]
        by_kind = defaultdict(dict)
        for oid, (o, kind) in results.get(did, {}).items():
            by_kind[kind][oid] = o
        got = []
        for kind, orgs in by_kind.items():
            got += build_animals(did, orgs, plans[did] if kind != "all" else None, kind == "all", stats)
        if not got:
            continue
        animals += got
        aliases = [f"obis:dataset:{did}"]
        dois = set()
        for src in [d.get("citation_id") or ""] + [str(i["key"]) for i in sv.get("datasetID", [])]:
            m = re.search(r"\b(10\.\d{4,9}/[^\s\"<>]+)", src)
            if m and re.search(r"doi", src, re.I):
                dois.add(m.group(1).rstrip(".,;)").lower())
        aliases += sorted("doi:" + x for x in dois)
        for sid in sorted(set(re.findall(r"movebank\.org[^\s\"<>]*?study(\d{5,})", d.get("abstract") or "", re.I))
                          | set(re.findall(r"Movebank study\s+(?:<[^>]+>\s*)?(\d{5,})", d.get("abstract") or "", re.I))):
            aliases.append(f"movebank:study:{sid}")
        inst = " ".join(str(i["key"]) for i in sv.get("institutionCode", []))
        codes = sorted({str(i["key"]).strip() for i in sv.get("collectionCode", []) if str(i["key"]).strip()})
        if any(n.get("name") == OTN_NODE for n in d.get("nodes") or []):
            aliases += [f"otn:{c}" for c in codes]
        elif re.search(r"\bIMOS\b", inst):
            aliases += [f"imos:{c}" for c in codes]
        lic = clean(d.get("intellectualrights")) or None
        if lic is None:
            lics = [str(i["key"]) for i in sv.get("license", [])]
            lic = lics[0] if len(lics) == 1 else None
        datasets[did] = {"name": clean(d.get("title")) or did, "url": f"https://obis.org/dataset/{did}",
                         "license": lic, "citation": clean(d.get("citation")) or None, "aliases": aliases}

    # OBIS-SEAMAP datasets titled "aggregated per 1-degree cell" are summaries of restricted telemetry, not fixes: one record
    # is a 1-degree cell and a time interval, and its organismID often lists every animal seen in that cell. Neither an
    # individual's position nor the time of its last fix can be read from them, so they are left out and counted.
    cell_ids = {d for d, v in datasets.items() if "aggregated per 1-degree cell" in v["name"]}
    cell_animals = sum(1 for a in animals if a["dataset"] in cell_ids)
    animals = [a for a in animals if a["dataset"] not in cell_ids]
    for d in cell_ids:
        del datasets[d]

    animals.sort(key=lambda a: (-a["t"], a["id"]))
    size = len(json.dumps(animals, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
    tracks_dropped = 0
    for a in reversed(animals):          # oldest first
        if size <= MAX_BYTES:
            break
        if "track" in a:
            size -= len(json.dumps(a.pop("track"), separators=(",", ":"))) + len(',"track":')
            tracks_dropped += 1
    missing_orgs = sum(t["norgs"] for t in not_done)
    newest = Counter()
    for t in not_done:
        newest[t["year"]] += t["norgs"]
    rules = Counter(included[d] for d in datasets)
    methods = Counter(a["method"] for a in animals)
    date_only = sum(1 for a in animals if a.get("tPrecision") == "date")
    no_fix = sum(t["norgs"] for t in done) - len(animals) - cell_animals
    release_only = sum(1 for a in animals if a["method"] == "release")
    hourly = sum(1 for d in datasets if any("subsampled by hour" in str(i["key"]) or "for this hour" in str(i["key"])
                                              for i in surveys[d].get("dataGeneralizations", [])))
    cell = len(cell_ids)
    flags_seen = sorted({str(i["key"]) for d in datasets for i in surveys[d].get("flags", [])})

    notes = (
        f"Tagged animals in OBIS, one record per (dataset, organismID) with the newest fix OBIS serves. "
        f"OBIS has no filter for tracking data, so datasets were chosen in two steps. "
        f"Step 1: of {len(dsmeta)} datasets ({index_total} records), the {len(candidates)} that hold MachineObservation records "
        f"({len(machine_ds)} datasets, {machine_records} records) or use tracking words in their metadata were asked for their organismID values; "
        f"{len(with_org)} have some. Step 2: of those, {len(included)} are tracking data by their own metadata "
        f"(telemetry sampling protocol, 'Telemetry'/'Tagged animal' keyword, Ocean Tracking Network node, or tracking wording in title or abstract) "
        f"and contain only animals; {len(excluded_reviewed)} were read and rejected by hand (mark-recapture with conventional tags, photo-identification, "
        f"sightings, hydrophones, samples), {len(excluded_no_rule)} had no tracking wording and {len(excluded_kingdom)} held non-animal records. "
        f"This file holds {len(animals)} animals from {len(datasets)} datasets. "
        f"LEFT OUT: (a) records without an organismID cannot be tied to an individual: {null_org_records} such records inside "
        f"{null_org_datasets} of the included datasets were skipped, and {len(no_id_tracking)} further datasets that are tracking data by title, keyword or node "
        f"({no_id_tracking_records} records, the largest being the Retrospective Analysis of Antarctic Tracking Data) have no organismID on any record and are absent; "
        f"in all {len(machine_without_org)} datasets with MachineObservation records have no organismID (mostly eDNA, imaging, echosounder and hydrophone data). "
        f"(b) the {len(dsmeta) - len(candidates)} datasets that neither hold MachineObservation records nor mention tracking were not inspected. "
        + (f"(c) the time budget ended before {len(not_done)} of {len(tasks)} read tasks ran: {missing_orgs} organisms known to OBIS "
           f"(last active {min(newest)}-{max(newest)}) are missing; work ran newest year first. " if not_done else
           "(c) every planned read task completed. ")
        + f"{no_fix} organisms in the tasks that ran had no usable fix (no coordinates, a future date, or only records that are neither machine "
        f"observations nor tagging events) and {undated_only} had only undated records. "
        f"(e) {cell} OBIS-SEAMAP datasets titled 'aggregated per 1-degree cell' ({cell_animals} organismID values) are left out: they are summaries "
        f"of restricted telemetry in which one record is the centre of a 1-degree cell over a time interval and the organismID often lists several "
        f"animals, so neither an individual's position nor the time of its last fix can be read from them. "
        f"(d) the Retrospective Analysis of Antarctic Tracking Data writes its individual id inside the free-text eventRemarks field, not in organismID; "
        f"it was not parsed. "
        f"PRECISION: positions are exactly as OBIS serves them, and OBIS often holds a thinned copy: {hourly} of these datasets state in "
        f"dataGeneralizations that they keep only the first fix per hour, the IMOS acoustic dataset gives daily detection counts (so its fixes carry "
        f"a date only). For acoustic telemetry the position is the receiver that heard the tag. "
        f"method 'release' ({release_only} animals) means the newest record OBIS holds is the tagging or release event, with the position noted by the tagging team; "
        f"OBIS does not say what kind of tag those animals carry. method comes from the record's samplingProtocol or eventType, else from occurrenceRemarks, "
        f"else from the dataset title or abstract, and is 'unknown' when none of them names one. accM is the record's coordinateUncertaintyInMeters. "
        f"TIME: an eventDate with a time and a zone designator is used exactly; without a zone or without a time ({date_only} animals) only the day is certain, "
        f"so t is OBIS's own date value for that day and tPrecision is 'date'. For an eventDate interval the end is used. "
        f"n is the number of dated OBIS records with that organismID in the dataset; track holds up to {TRACK_MAX} of the newest fixes "
        f"and is left out, like tFirst, for animals whose records are multi-day intervals. "
        + (f"To keep the file under 60 MB the track was removed from the {tracks_dropped} animals with the oldest last fix. " if tracks_dropped else "")
        + 
        f"Datasets over {SMALL_DATASET} records were read only for each animal's last year or last day, so tFirst is given only for smaller datasets. "
        f"OBIS quality flags seen in these datasets ({', '.join(flags_seen)}) do not mark a position as invalid and were not used to drop fixes; "
        f"records OBIS itself drops and absence records are excluded by the API default. "
        f"DUPLICATES: the same animal can sit in two OBIS datasets (for example a network copy and a project copy) and is then listed twice; "
        f"it can also appear under Movebank, GBIF, IMOS or OTN. Dataset aliases carry DOIs, Movebank study ids and network collection codes for merging."
    )
    payload = {"source": "obis", "sourceName": "OBIS (Ocean Biodiversity Information System)", "kind": "telemetry",
               "homepage": "https://obis.org", "fetchedAt": fetched_at, "license": "per dataset",
               "notes": notes, "datasets": datasets, "animals": animals}
    write_source(payload)
    log(f"animals {len(animals)} datasets {len(datasets)} rules {dict(rules)} methods {dict(methods)}")
    log(f"stats {dict(stats)} no_fix {no_fix} release_only {release_only} hourly {hourly} cell {cell} undated_only {undated_only}")
    log(f"tasks done {len(done)} not done {len(not_done)} (organisms missing {missing_orgs}); incomplete year tables {incomplete_tables}")
    log(f"requests {f.http.requests} cache hits {f.http.cache_hits} elapsed {time.time() - t_start:.0f}s")
    if not_done:
        log("not done by year:", sorted(newest.items()))


if __name__ == "__main__":
    sys.exit(main())
