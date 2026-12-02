#!/usr/bin/env python3
"""Fetch every tagged animal that IMOS (Australia's Integrated Marine Observing System, Animal
Tracking Facility) exposes through the AODN GeoServer, with its newest reported position.

    python3 tools/fetch_imos.py [--workers 3] [--budget-min 25] [--max-age-h 48]

Output: data/src/imos.json (see tools/SOURCE_SCHEMA.md). Standard library only.
A run with an empty cache makes about 2,500 requests and takes about 25 minutes (run it in the
background); with the cache in place it takes under a minute. Cached responses older than
--max-age-h are fetched again, and fetchedAt is the time of the OLDEST response a run used, so a
run that only read the cache never looks newer than its data.

Placement rules that matter for accuracy (the reasons are in `notes`, which main() writes):
  * A satellite tag is not always on its animal: the layers also hold bench tests before
    deployment and transmissions after the tag was recovered (from laboratories, ports, ships).
    A fix is used only inside the data owner's own quality-control window (timestamp_qc_start /
    timestamp_qc_end, served by the qc_* summary layers) or, where the owner gives no window,
    inside the period in which the tag's own summary records show the animal diving.
  * Acoustic tags are placed only at a detection that IMOS quality control rates 'valid'
    (Detection_QC 1). The newer layer animal_tracking_acoustic_qc_detection_map has no quality
    flags and demonstrably lists rejected detections, so it never places an animal; it confirms
    times and tells which animals were heard again later (field tHeardLater).

What the server offers (all confirmed by live probes on 2026-12-02):
  * WFS GetFeature with outputFormat=application/json honours propertyName, CQL_FILTER, sortBy and
    maxFeatures; startIndex works only together with sortBy (the tables have no primary key).
    The answer always carries totalFeatures, so every read below is checked against it.
  * The JSON *properties* keep full precision (lon 70.54374). The JSON *geometry* is rounded to
    4 decimals and outputFormat=csv rounds every number to 4 decimals, so positions are always
    read from the lon/lat properties, never from the geometry or from CSV, when a layer has both.
  * The front end (an AWS load balancer) answers 403 to some CQL filters that look like SQL
    injection, e.g.  transmitter_id='X' AND release_id=123  and
    detection_timestamp >= '...' AND detection_timestamp < '...'.  These pass and are used here:
    timestamp >= '...' AND timestamp < '...'   and
    detection_timestamp DURING a/b AND transmitter_id IN ('X','Y').
  * imos:atf_acoustic_qc_detections_data has 49.6 million rows. A filter on detection_timestamp
    answers in about a second; a filter on transmitter_id alone takes more than two minutes.
  * The atf_acoustic_qc_detections_* layers serve their timestamps 10 or 11 hours too early (zone-less
    UTC values read as Hobart local time; date columns come out as local midnights, T13:00:00Z or
    T14:00:00Z). See wall_clock_as_utc() and the evidence main() writes into `notes`. The satellite-tag
    layers do not have this problem (their 4- and 6-hourly summary bins are aligned to UTC).
  * Layer abstracts are empty. The only licence-related statements on the server are the service
    fields Fees and AccessConstraints; each *_map layer links to a catalogue record (another host).

Layers used and what one record is:
  satellite tags   aatams_sattag_{dm,qc_dm,qc_nrt}_location_data   one Argos location of one tag
                   aatams_sattag_{dm,qc_dm,qc_nrt}_summary_data    one 4- or 6-hour activity summary of one
                   tag; read only for the owner's QC window and for which periods contain dives
  NT turtles       aodn_nt_sattag_hawksbill_{gps_,}location_data, aodn_nt_sattag_oliveridley_location_data
  biologging       aatams_biologging_{penguin,shearwater,snowpetrel}_data
  acoustic tags    atf_acoustic_qc_detections_{map,data}  (2007-2017, one row per detection)
                   animal_tracking_acoustic_qc_detection_map  (2007-2025, one row per tag deployment;
                   never used for a position)
Layers read but not used for positions (see NOTES in main): *_profile_map / qc_ctd_profile_map
(positions interpolated to the time of a CTD profile). Never read for positions: *_ssm_data and the
qc_ssm_* columns (state-space model), *_haulout_data, *_dive_profile_data (summaries).

Every HTTP response is cached under .cache/imos/, so a run that stops at its time budget resumes
where it left off; whatever is still missing is counted in `notes`.
"""
import argparse
import calendar
import html
import math
import re
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from common import Http, HttpError, now_ms, write_source

OWS = "https://geoserver-123.aodn.org.au/geoserver/ows"
WMS_LAYER = "https://geoserver-123.aodn.org.au/geoserver/imos/%s/wms"
HOMEPAGE = "https://imos.org.au/"
TRACK_MAX = 40
WINDOW_LIMIT = 150000        # rows per request; a year with more is read month by month
IN_LIST_MAX = 40             # transmitter ids per acoustic request

http = Http("imos", min_interval=0.3, timeout=600, retries=4)
MAX_AGE_H = 48.0             # cached responses older than this are fetched again (--max-age-h)
_used = {"oldest": None, "newest": None}     # when the responses this run used were fetched
_used_lock = threading.Lock()


def get(base, params=None, **kw):
    """http.get that also remembers how old the response is (the cache file's time), so that
    fetchedAt can be the time of the oldest response used instead of the time the script ran."""
    out = http.get(base, params, max_age_h=MAX_AGE_H, **kw)
    try:
        mt = http._path(http.url(base, params)).stat().st_mtime
    except OSError:
        mt = time.time()
    with _used_lock:
        _used["oldest"] = mt if _used["oldest"] is None else min(_used["oldest"], mt)
        _used["newest"] = mt if _used["newest"] is None else max(_used["newest"], mt)
    return out


# --- satellite-tag location layers, in order of preference when two give the same newest time ----
SAT_LAYERS = [
    # (dataset id = layer name, family's map layer that carries the metadata link, OBIS collection codes)
    ("aatams_sattag_qc_dm_location_data", "aatams_sattag_qc_dm_profile_map", []),
    ("aatams_sattag_dm_location_data", "aatams_sattag_dm_profile_map", ["AATAMS_tagging"]),
    ("aatams_sattag_qc_nrt_location_data", "aatams_sattag_qc_nrt_profile_map", []),
]
SAT_PROPS = ("device_id,sattag_program,device_wmo_ref,ptt,tag_type,common_name,release_site,state_country,"
             "age_class,sex,timestamp,lon,lat,location_quality,v_mask")
# CTD-profile layers: read only to list tags that have no location layer, and for common names.
PROFILE_LAYERS = [
    ("aatams_sattag_nrt_profile_map", "device_id", "common_name", "timestamp"),
    ("aatams_sattag_dm_profile_map", "device_id", "common_name", "timestamp"),
    ("aatams_sattag_qc_dm_profile_map", "device_id", "common_name", "timestamp"),
    ("aatams_sattag_qc_nrt_profile_map", "device_id", "common_name", "timestamp"),
    ("aatams_sattag_qc_ctd_profile_map", "smru_platform_code", "species_name", "juld"),
]
# Activity summaries of the same three families: (layer, does it carry the owner's QC window columns).
# The delayed-mode window comes first: where a tag is in both qc layers, its delayed-mode QC is the final one.
SUMMARY_LAYERS = [
    ("aatams_sattag_qc_dm_summary_data", True),
    ("aatams_sattag_qc_nrt_summary_data", True),
    ("aatams_sattag_dm_summary_data", False),
]
SUMMARY_PROPS = "device_id,timestamp,timestamp_end,n_dives,dive_time,surface_time,haulout_time"
SUMMARY_PROPS_QC = ("device_id,timestamp,timestamp_end,timestamp_qc_start,timestamp_qc_end,n_dives,dive_time,"
                    "surface_time,haulout_time")
# Tags without an owner QC window: the on-animal period is where the tag's own summaries show dives.
JUMP_KM, JUMP_KMH = 500.0, 10.0   # two consecutive fixes further apart than this, at more than this speed: the tag was shipped or flown
MIN_DIVE_DAYS = 2            # a single day with a "dive" can be a pressure test on a bench
ISOLATED_DAYS = 10           # ... so a lone day with dives this far from any other diving is ignored at either end
DUP_SHARE = 0.9              # two device ids sharing this part of their fixes are one tag (recovered-data copies)
# Argos location classes as these layers write them (3 best ... -2 = class B; -9 = class Z, invalid).
ARGOS_RANK = {"3": 6, "2": 5, "1": 4, "0": 3, "-1": 2, "A": 2, "-2": 1, "B": 1}
NOT_AN_ANIMAL_RX = re.compile(r"vessel|ship|boat|buoy|drifter|mooring|glider|\btest\b", re.I)
NO_VALUE = {"", "na", "n/a", "unknown", "none", "null"}

ACOUSTIC_MAP = "atf_acoustic_qc_detections_map"
ACOUSTIC_DATA = "atf_acoustic_qc_detections_data"
ACOUSTIC_NEW = "animal_tracking_acoustic_qc_detection_map"
ACOUSTIC_PROPS = ("transmitter_id,tag_id,release_id,tag_project_name,common_name,scientific_name,station_name,"
                  "detection_timestamp,longitude,latitude,Detection_QC,sex,release_longitude,release_latitude,"
                  "ReleaseDate,ReleaseDate_QC,ReleaseLocation_QC")
# Detection_QC: 1 valid, 2 likely valid, 3 likely invalid, 4 invalid (Hoenner et al. 2018). Only 1 places an
# animal: code 2 lets through detections in places the species cannot be (bluefin tuna up a river).
VALID_QC = (1,)
LIKELY_QC = 2
SAFE_ID_RX = re.compile(r"^[A-Za-z0-9._-]+$")
DAY_MS = 86400000
SERVER_TZ = ZoneInfo("Australia/Hobart")   # the zone the GeoServer applies to zone-less timestamps (see wall_clock_as_utc)
HOUR_MS = 3600000

TS_RX = re.compile(r"^(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)(?:\.(\d{1,3}))?\d*Z$")


def parse_ms(s):
    """'2018-12-23T12:02:36Z' or '2004-01-27T11:48:59.999Z' -> epoch milliseconds (UTC), else None."""
    if not s:
        return None
    m = TS_RX.match(s)
    if not m:
        return None
    y, mo, d, h, mi, sec = (int(m.group(i)) for i in range(1, 7))
    frac = m.group(7)
    return calendar.timegm((y, mo, d, h, mi, sec)) * 1000 + (int(frac.ljust(3, "0")) if frac else 0)


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def good_xy(lon, lat):
    return (isinstance(lon, (int, float)) and isinstance(lat, (int, float)) and -180 <= lon <= 180 and -90 <= lat <= 90
            and not (abs(lon) < 1e-9 and abs(lat) < 1e-9))


def given(v):
    """A text value as the source wrote it, or None when it is empty or a 'not available' marker."""
    if not isinstance(v, str):
        return None
    v = v.strip()
    return None if v.lower() in NO_VALUE else v


# --- WFS ------------------------------------------------------------------------------------------
def wfs(layer, props=None, cql=None, sort=None, maxf=None):
    p = {"service": "WFS", "version": "1.0.0", "request": "GetFeature", "typeName": "imos:" + layer,
         "outputFormat": "application/json"}
    if props:
        p["propertyName"] = props
    if cql:
        p["CQL_FILTER"] = cql
    if sort:
        p["sortBy"] = sort
    if maxf is not None:
        p["maxFeatures"] = str(maxf)
    return get(OWS, p)


def count(layer, cql=None, prop=None):
    return wfs(layer, props=prop, cql=cql, maxf=1)["totalFeatures"]


def read_all(layer, props=None, cql=None):
    """All features that match, checked against the server's own count (no silent caps)."""
    d = wfs(layer, props=props, cql=cql)
    f = d["features"]
    if len(f) != d["totalFeatures"]:
        raise SystemExit(f"{layer} [{cql}]: the server returned {len(f)} of {d['totalFeatures']} features")
    return f


def month_start(y, m=1):
    return f"{y:04d}-{m:02d}-01T00:00:00Z"


def time_windows(layer, tcol):
    """(cql, count) pairs that together cover every row with a time: one per year, per month when large."""
    for y in range(1990, datetime.now(timezone.utc).year + 2):
        cql = f"{tcol} >= '{month_start(y)}' AND {tcol} < '{month_start(y + 1)}'"
        n = count(layer, cql, prop=tcol)
        if n == 0:
            continue
        if n <= WINDOW_LIMIT:
            yield cql, n
            continue
        for m in range(1, 13):
            cql = f"{tcol} >= '{month_start(y, m)}' AND {tcol} < '{month_start(y + (m == 12), m % 12 + 1)}'"
            n2 = count(layer, cql, prop=tcol)
            if n2:
                yield cql, n2


def read_by_time(layer, tcol, props):
    """Yield the properties of every row of a large layer, window by window. Returns via StopIteration
    nothing; raises if the windows do not add up to the layer's total."""
    total = count(layer, prop=tcol)
    got = 0
    for cql, n in time_windows(layer, tcol):
        for f in read_all(layer, props=props, cql=cql):
            got += 1
            yield f["properties"]
    no_time = count(layer, f"{tcol} IS NULL", prop=tcol)
    if got + no_time != total:
        raise SystemExit(f"{layer}: read {got} rows + {no_time} without a time, but the layer holds {total}")
    print(f"  {layer}: {got} rows read ({no_time} rows have no time), server total {total}", flush=True)


# --- layer metadata ---------------------------------------------------------------------------------
def wfs_capabilities():
    raw = get(OWS, {"service": "WFS", "version": "1.0.0", "request": "GetCapabilities"}, as_json=False)
    x = raw.decode("utf-8", "replace")
    layers = {}
    for ft in re.findall(r"<FeatureType>(.*?)</FeatureType>", x, flags=re.S):
        name = re.search(r"<Name>(.*?)</Name>", ft)
        title = re.search(r"<Title>(.*?)</Title>", ft)
        abstract = re.search(r"<Abstract>(.*?)</Abstract>", ft, flags=re.S)
        if name:
            layers[html.unescape(name.group(1))] = {
                "title": html.unescape(title.group(1)).strip() if title else None,
                "abstract": html.unescape(abstract.group(1)).strip() if abstract else "",
            }
    svc = re.search(r"<Service>(.*?)</Service>", x, flags=re.S)
    fees = access = None
    if svc:
        m = re.search(r"<Fees>(.*?)</Fees>", svc.group(1), flags=re.S)
        fees = html.unescape(m.group(1)).strip() if m else None
        m = re.search(r"<AccessConstraints>(.*?)</AccessConstraints>", svc.group(1), flags=re.S)
        access = html.unescape(m.group(1)).strip() if m else None
    return layers, fees, access


def map_layer_metadata(layer):
    """What the layer's own WMS capabilities say: abstract, and the catalogue link (MetadataURL)."""
    try:
        raw = get(WMS_LAYER % layer, {"service": "WMS", "version": "1.3.0", "request": "GetCapabilities"}, as_json=False)
    except HttpError as e:
        print(f"  no WMS capabilities for {layer}: {e}")
        return {"abstract": "", "metadata_url": None, "fees": None, "access": None, "failed": True}
    x = raw.decode("utf-8", "replace")
    out = {"abstract": "", "metadata_url": None, "fees": None, "access": None, "failed": False}
    m = re.search(r"<Fees>(.*?)</Fees>", x, flags=re.S)
    out["fees"] = html.unescape(m.group(1)).strip() if m else None
    m = re.search(r"<AccessConstraints>(.*?)</AccessConstraints>", x, flags=re.S)
    out["access"] = html.unescape(m.group(1)).strip() if m else None
    for lay in re.findall(r"<Layer queryable[^>]*>(.*?)</Layer>", x, flags=re.S):
        nm = re.search(r"<Name>(.*?)</Name>", lay)
        if not nm or html.unescape(nm.group(1)).split(":")[-1] != layer:
            continue
        own = lay.split("<Style>")[0]            # a style has an <Abstract> of its own
        ab = re.search(r"<Abstract>(.*?)</Abstract>", own, flags=re.S)
        out["abstract"] = html.unescape(ab.group(1)).strip() if ab else ""
        mu = re.search(r"<MetadataURL[^>]*>.*?xlink:href=\"([^\"]+)\"", lay, flags=re.S)
        out["metadata_url"] = html.unescape(mu.group(1)).strip() if mu else None
    return out


# --- reducing one tag's fixes -------------------------------------------------------------------------
def reduce_fixes(fixes):
    """fixes: [(t_ms, lon, lat, rank)] of valid fixes of one tag in one layer.

    Returns None when empty, else a dict with the newest unambiguous fix, the last TRACK_MAX
    unambiguous fixes, the number of distinct fixes and the earliest time. A time that carries two
    different positions keeps the one with the better Argos class; when the class is equal as well
    the time is ambiguous and is not used as a position.
    """
    distinct = {(t, lon, lat): rank for t, lon, lat, rank in fixes}
    if not distinct:
        return None
    by_t = defaultdict(list)
    for (t, lon, lat), rank in distinct.items():
        by_t[t].append((rank, lon, lat))
    times = sorted(by_t, reverse=True)
    track, skipped_newest, seen_good = [], 0, False
    for t in times:
        c = by_t[t]
        best = max(r for r, _, _ in c)
        pos = {(lon, lat) for r, lon, lat in c if r == best}
        if len(pos) != 1:
            if not seen_good:
                skipped_newest += 1
            continue
        seen_good = True
        lon, lat = next(iter(pos))
        track.append([lon, lat, t])
        if len(track) >= TRACK_MAX:
            break
    if not track:
        return None
    track.reverse()
    lon, lat, t = track[-1]
    return {"lon": lon, "lat": lat, "t": t, "track": track, "n": len(distinct), "tFirst": times[-1],
            "ambiguousNewest": skipped_newest}


def animal(ds, individual, uid, fix, method, **extra):
    a = {"id": f"imos:{ds}:{uid}", "dataset": ds, "individual": individual, "sci": extra.pop("sci", None),
         "lat": fix["lat"], "lon": fix["lon"], "t": fix["t"], "method": method, "accM": None}
    if fix.get("tFirst") is not None and fix["tFirst"] <= fix["t"]:
        a["tFirst"] = fix["tFirst"]
    if fix.get("n"):
        a["n"] = fix["n"]
    if fix.get("track"):
        a["track"] = fix["track"]
    for k, v in extra.items():
        if v is not None:
            a[k] = v
    return a


# --- satellite tags ---------------------------------------------------------------------------------
def km_between(lon1, lat1, lon2, lat2):
    """Great-circle distance in km. Used only to recognise transport and to count; never to make a position."""
    a1, b1, a2, b2 = map(math.radians, (lon1, lat1, lon2, lat2))
    h = math.sin((b2 - b1) / 2) ** 2 + math.cos(b1) * math.cos(b2) * math.sin((a2 - a1) / 2) ** 2
    return 12742.0 * math.asin(min(1.0, math.sqrt(h)))


def is_jump(a, b):
    """Two consecutive fixes that no seal or turtle could join: far apart and too fast (the tag was shipped or flown)."""
    d = km_between(a[1], a[2], b[1], b[2])
    return d > JUMP_KM and d > JUMP_KMH * (b[0] - a[0]) / HOUR_MS


def split_at_jumps(fixes):
    """fixes sorted by time -> (segments, number of stray fixes dropped).

    A stray fix (one or two locations far away, after which the series continues where it was) is an
    Argos error that the speed filter let through; it is dropped and does not split the series.
    """
    segs = [[fixes[0]]]
    for b in fixes[1:]:
        if is_jump(segs[-1][-1], b):
            segs.append([b])
        else:
            segs[-1].append(b)
    out, stray, i = [segs[0]], 0, 1
    while i < len(segs):
        if len(segs[i]) <= 2 and i + 1 < len(segs) and not is_jump(out[-1][-1], segs[i + 1][0]):
            stray += len(segs[i])
            out[-1].extend(segs[i + 1])
            i += 2
        else:
            out.append(segs[i])
            i += 1
    return out, stray


def read_summaries(stats):
    """The owner's QC window per tag and the summary periods in which each tag recorded dives.

    Returns (qc_window, dive_bins): qc_window[device] = (start_ms, end_ms, layer) from the qc_* summary
    layers (delayed mode preferred), dive_bins[device] = sorted [(start_ms, end_ms)] of the 4- or 6-hour
    summary periods with n_dives > 0 or dive_time > 0, from all three summary layers.
    """
    qc_window, dive_bins = {}, defaultdict(set)
    for layer, has_window in SUMMARY_LAYERS:
        c, windows = Counter(), defaultdict(set)
        for p in read_by_time(layer, "timestamp", SUMMARY_PROPS_QC if has_window else SUMMARY_PROPS):
            c["rows"] += 1
            dev = p.get("device_id")
            if not dev:
                continue
            if has_window:
                windows[dev].add((p.get("timestamp_qc_start"), p.get("timestamp_qc_end")))
            if (p.get("n_dives") or 0) > 0 or (p.get("dive_time") or 0) > 0:
                t0, t1 = parse_ms(p.get("timestamp")), parse_ms(p.get("timestamp_end"))
                if t0 is not None and t1 is not None and t1 > t0:
                    dive_bins[dev].add((t0, t1))
                    c["periods with dives"] += 1
        for dev, ws in windows.items():
            c["tags"] += 1
            if len(ws) != 1:
                c["tags with more than one QC window (window not used)"] += 1
                continue
            a, b = (parse_ms(x) for x in next(iter(ws)))
            if a is None or b is None or b < a:
                c["tags with an empty QC window"] += 1
                continue
            c["tags with a QC window"] += 1
            if dev not in qc_window:
                qc_window[dev] = (a, b, layer)
            elif (a, b) != qc_window[dev][:2]:
                c["tags whose window differs from the delayed-mode one (delayed-mode window used)"] += 1
        stats["sat_summary"][layer] = dict(c)
        print(f"  {layer}: {dict(c)}", flush=True)
    return qc_window, {d: sorted(v) for d, v in dive_bins.items()}


def without_lone_days(bins):
    """Diving periods (sorted) without a first or last day of diving that stands more than ISOLATED_DAYS apart
    from the rest: a lone day with 'dives' before or after everything else can be a pressure test of the tag."""
    bins, dropped = list(bins), 0
    while len(bins) > 1:
        first_day = [b for b in bins if b[0] // DAY_MS == bins[0][0] // DAY_MS]
        last_day = [b for b in bins if b[0] // DAY_MS == bins[-1][0] // DAY_MS]
        if len(first_day) < len(bins) and bins[len(first_day)][0] - first_day[-1][1] > ISOLATED_DAYS * DAY_MS:
            bins, dropped = bins[len(first_day):], dropped + 1
        elif len(last_day) < len(bins) and last_day[0][0] - bins[-len(last_day) - 1][1] > ISOLATED_DAYS * DAY_MS:
            bins, dropped = bins[:-len(last_day)], dropped + 1
        else:
            break
    return bins, dropped


def on_animal(dev, fixes, qc_window, dive_bins):
    """The approved fixes of one tag (sorted by time, one layer) that lie where the source shows the tag was
    on its animal. Returns (fixes, kind, info); kind is 'qc' (owner's QC window), 'dive' (the tag's own
    dive records) or 'none' (no evidence: the tag is not placed from this layer)."""
    info = {"split": False, "stray": 0, "lone": 0}
    w = qc_window.get(dev)
    if w:
        return [f for f in fixes if w[0] <= f[0] <= w[1]], "qc", info
    bins = dive_bins.get(dev)
    if not bins or not fixes:
        return [], "none", info
    bins, info["lone"] = without_lone_days(bins)
    segs, info["stray"] = split_at_jumps(fixes)
    info["split"] = len(segs) > 1
    best_i, best = 0, []
    for i, s in enumerate(segs):
        lo = s[0][0] if i else float("-inf")
        hi = segs[i + 1][0][0] if i + 1 < len(segs) else float("inf")
        inside = [b for b in bins if b[1] > lo and b[0] < hi]      # the diving periods of this stretch of the record
        if len(inside) > len(best):
            best_i, best = i, inside
    if len({b[0] // DAY_MS for b in best}) < MIN_DIVE_DAYS:
        return [], "none", info
    w0, w1 = min(b[0] for b in best), max(b[1] for b in best)
    return [f for f in segs[best_i] if w0 <= f[0] <= w1], "dive", info


def duplicate_ids(fixes):
    """Device ids of one layer that are a copy of another id's record (data recovered from the retrieved tag is
    published under a second id). Returns {duplicate id: id kept}; the shorter id is kept."""
    keys = {d: [(t, lon, lat) for t, lon, lat, _ in fx] for d, fx in fixes.items() if fx}
    ends = defaultdict(set)
    for d, ks in keys.items():
        for k in ks[:5] + ks[-5:]:
            ends[k].add(d)
    pairs = set()
    for d, ks in keys.items():
        for k in ks:
            for other in ends.get(k, ()):
                if other != d:
                    pairs.add((min(d, other), max(d, other)))
    dup = {}
    for a, b in sorted(pairs):
        sa, sb = set(keys[a]), set(keys[b])
        small = min(len(sa), len(sb))
        if small >= 5 and len(sa & sb) >= DUP_SHARE * small:
            keep, drop = (a, b) if (len(a), a) <= (len(b), b) else (b, a)
            dup[drop] = keep
    return dup


def satellite_tags(now, stats):
    print("  activity summaries (QC windows, dive records) ...", flush=True)
    qc_window, dive_bins = read_summaries(stats)
    per_layer = {}          # layer -> device -> {"meta":..., "fix":..., "kind":..., "raw":...}
    programs = defaultdict(set)
    all_times = defaultdict(set)   # tag -> every Argos location time in any layer (to test the profile layers)
    dup_of = {}
    for layer, _, _ in SAT_LAYERS:
        fixes, meta = defaultdict(list), {}
        c = Counter()
        for p in read_by_time(layer, "timestamp", SAT_PROPS):
            c["rows"] += 1
            dev = p.get("device_id")
            if not dev:
                c["rows without a device id"] += 1
                continue
            if dev not in meta:
                meta[dev] = {k: p.get(k) for k in ("sattag_program", "common_name", "tag_type", "release_site",
                                                   "state_country", "age_class", "sex")}
            t = parse_ms(p.get("timestamp"))
            if t is not None:
                all_times[dev].add(t // 1000)
            lq, vm = p.get("location_quality"), p.get("v_mask")
            if vm is not None and vm > 0:
                c["rejected by the speed filter (v_mask > 0)"] += 1
                continue
            if vm != 0:
                c["not evaluated by the speed filter (v_mask -1 or empty)"] += 1
                continue
            if str(lq) == "-9":
                c["Argos class Z (location_quality -9)"] += 1
                continue
            if not good_xy(p.get("lon"), p.get("lat")):
                c["no usable coordinates (missing, out of range or 0,0)"] += 1
                continue
            if t is None or t > now:
                c["no time or a time in the future"] += 1
                continue
            c["valid"] += 1
            fixes[dev].append((t, p["lon"], p["lat"], ARGOS_RANK.get(str(lq), 0)))
        for fx in fixes.values():
            fx.sort()
        dups = duplicate_ids(fixes)
        dup_of.update(dups)
        out = {}
        for dev, m in meta.items():
            fx = fixes.get(dev, [])
            kept, kind, info = on_animal(dev, fx, qc_window, dive_bins)
            out[dev] = {"meta": m, "fix": reduce_fixes(kept), "kind": kind, "info": info,
                        "raw": reduce_fixes(fx), "raw_n": len(fx), "kept_n": len(kept)}
            if m.get("sattag_program"):
                programs[layer].add(m["sattag_program"])
        per_layer[layer] = out
        stats["sat_layer"][layer] = dict(c, tags=len(out))
        print(f"  {layer}: {len(out)} tags, {dict(c)}; duplicate ids {sorted(dups.items())}", flush=True)

    # names from the profile layers, and tags that exist only there
    profile_names, profile_devs = defaultdict(list), {}
    for layer, idcol, namecol, tcol in PROFILE_LAYERS:
        devs = {}
        for f in read_all(layer, props=f"{idcol},{namecol},{tcol}"):
            p = f["properties"]
            d = p.get(idcol)
            if d and d not in devs:
                devs[d] = p.get(namecol)
            if d in all_times:
                # is the profile's time the time of an Argos location of the same tag?
                stats["profiles_on_located_tags"] += 1
                t = parse_ms(p.get(tcol))
                if t is not None and t // 1000 in all_times[d]:
                    stats["profiles_at_a_location_time"] += 1
        profile_devs[layer] = devs
        for d, nm in devs.items():
            if given(nm):
                profile_names[d].append(nm.strip())
        print(f"  {layer}: {len(devs)} tags (CTD profiles; not used for positions)", flush=True)

    last_heard = {d: max(v) * 1000 for d, v in all_times.items() if v}   # newest location of any kind, valid or not
    all_times.clear()
    all_devs = set().union(*[set(v) for v in per_layer.values()])
    gaps = []
    profile_only = set().union(*[set(v) for v in profile_devs.values()]) - all_devs
    stats["sat_profile_only"] = len(profile_only)
    stats["sat_profile_only_by_layer"] = {l: len(set(v) - all_devs) for l, v in profile_devs.items()}
    stats["sat_ids_total"] = len(all_devs)
    stats["sat_dup_pairs"] = sorted(dup_of.items())
    all_devs -= set(dup_of)
    stats["sat_tags_total"] = len(all_devs)
    stats["sat_in_several_layers"] = sum(1 for d in all_devs if sum(d in v for v in per_layer.values()) > 1)

    animals = []
    order = [l for l, _, _ in SAT_LAYERS]
    for dev in sorted(all_devs):
        cands = [(l, per_layer[l][dev]) for l in order if dev in per_layer[l]]
        names = [given(c["meta"].get("common_name")) for _, c in cands]
        if not any(c["raw"] for _, c in cands):
            stats["sat_no_valid_fix"] += 1
            continue
        name = next((n for n in names if n), None)
        name_from_profile = False
        if not name and profile_names.get(dev):
            name, name_from_profile = profile_names[dev][0], True
        if not name:
            stats["sat_unnamed"] += 1
            stats["sat_unnamed_ids"].append(dev)
            continue
        if NOT_AN_ANIMAL_RX.search(name):
            stats["sat_not_animal"] += 1
            stats["sat_not_animal_names"][name] += 1
            continue
        if re.search(r"(^|[-_ ])test([-_ ]|$)", dev, re.I):
            stats["sat_test_tags"] += 1            # the data owner's own id calls it a test
            continue
        with_fix = [(l, c) for l, c in cands if c["fix"]]
        if not with_fix:
            # approved fixes exist, but none at a time for which the source shows the tag on its animal
            if any(c["kind"] != "none" for _, c in cands):
                stats["sat_none_in_window"] += 1
                stats["sat_none_in_window_ids"].append(dev)
            else:
                stats["sat_no_evidence"] += 1
                stats["sat_no_evidence_ids"].append(dev)
            continue
        # newest fix inside the on-animal period wins; on an equal time the earlier layer in SAT_LAYERS wins
        layer, chosen = max(with_fix, key=lambda lc: (lc[1]["fix"]["t"], -order.index(lc[0])))
        m = chosen["meta"]
        name = given(m.get("common_name")) or name
        if name_from_profile:
            stats["sat_named_by_profile_layer"] += 1
        fix = dict(chosen["fix"])
        fix["tFirst"] = min(c["fix"]["tFirst"] for _, c in with_fix)
        if fix["ambiguousNewest"]:
            stats["sat_ambiguous_newest"] += 1
        if len(with_fix) > 1:
            stats["sat_chosen_among_layers"][layer] += 1
        animals.append(animal(layer, dev, dev, fix, "argos", common=name, sex=given(m.get("sex")),
                              lifeStage=given(m.get("age_class"))))
        stats["sat_by_layer"][layer] += 1
        stats["sat_by_evidence"][chosen["kind"]] += 1
        if chosen["kind"] == "qc":
            w_end = qc_window[dev][1]
            after = {b[0] // DAY_MS for b in dive_bins.get(dev, []) if b[0] >= w_end}
            stats["sat_qc_dives_after_window"] += len(after) >= MIN_DIVE_DAYS
        stats["sat_split_at_jump"] += chosen["info"]["split"]
        stats["sat_stray_fixes"] += chosen["info"]["stray"]
        stats["sat_lone_dive_days"] += chosen["info"]["lone"] > 0
        stats["sat_fixes_outside"] += chosen["raw_n"] - chosen["kept_n"]
        # what the unscreened rule (newest approved fix of the whole record) would have shown
        raw = max((c["raw"] for _, c in cands if c["raw"]), key=lambda r: r["t"])
        if raw["t"] > fix["t"]:
            stats["sat_cut"] += 1
            days = (raw["t"] - fix["t"]) / DAY_MS
            dist = km_between(raw["lon"], raw["lat"], fix["lon"], fix["lat"])
            stats["sat_cut_over_week"] += days > 7
            stats["sat_cut_over_100km"] += dist > 100
            stats["sat_cut_over_1000km"] += dist > 1000
            stats["sat_cut_north"] += raw["lat"] > 0
            stats["sat_cut_days"].append(round(days, 2))
        if dev in last_heard and last_heard[dev] <= now:
            gaps.append((last_heard[dev] - fix["t"]) / HOUR_MS)
    gaps.sort()
    if gaps:
        stats["sat_gap_median_h"] = round(gaps[len(gaps) // 2], 1)
        stats["sat_gap_over_week"] = sum(1 for g in gaps if g > 168)
    cut = sorted(stats["sat_cut_days"])
    stats["sat_cut_median_days"] = cut[len(cut) // 2] if cut else None
    stats["sat_cut_days"] = len(cut)
    return animals, programs


# --- Northern Territory turtles ----------------------------------------------------------------------
def nt_turtles(now, stats):
    animals, programs = [], defaultdict(set)
    per_dev = defaultdict(list)       # device -> [(layer, method, meta, fix)]
    specs = [
        ("aodn_nt_sattag_hawksbill_gps_location_data", "gps", "V_MASK", None),
        ("aodn_nt_sattag_hawksbill_location_data", "argos", "v_mask", "location_quality"),
        ("aodn_nt_sattag_oliveridley_location_data", "argos", "v_mask", "location_quality"),
    ]
    for layer, method, vcol, qcol in specs:
        fixes, meta, c = defaultdict(list), {}, Counter()
        for f in read_all(layer):
            p = f["properties"]
            dev = p.get("device_id")
            c["rows"] += 1
            if not dev:
                continue
            meta.setdefault(dev, p)
            vm = p.get(vcol)
            if vm is not None and vm > 0:
                c["rejected by the speed filter"] += 1
                continue
            if vm != 0:
                c["not evaluated by the speed filter"] += 1
                continue
            if qcol and str(p.get(qcol)) == "-9":
                c["Argos class Z"] += 1
                continue
            if method == "gps" and p.get("DELETED"):
                c["marked DELETED"] += 1
                continue
            t = parse_ms(p.get("timestamp"))
            if not good_xy(p.get("lon"), p.get("lat")) or t is None or t > now:
                c["no usable coordinates or time"] += 1
                continue
            c["valid"] += 1
            fixes[dev].append((t, p["lon"], p["lat"], ARGOS_RANK.get(str(p.get(qcol)), 0) if qcol else 0))
        stats["nt_layer"][layer] = dict(c, tags=len(meta))
        print(f"  {layer}: {len(meta)} tags, {dict(c)}", flush=True)
        for dev, m in meta.items():
            fx = reduce_fixes(fixes.get(dev, []))
            if fx:
                per_dev[dev].append((layer, method, m, fx))
            if m.get("sattag_program"):
                programs[layer].add(m["sattag_program"])
    for dev in sorted(per_dev):
        cands = per_dev[dev]
        layer, method, m, fx = max(cands, key=lambda c: c[3]["t"])
        name = given(m.get("common_name"))
        if not name:
            stats["nt_unnamed"] += 1
            continue
        fix = dict(fx)
        fix["tFirst"] = min(c[3]["tFirst"] for c in cands)
        animals.append(animal(layer, dev, dev, fix, method, common=name, sex=given(m.get("sex")),
                              lifeStage=given(m.get("age_class"))))
        stats["nt_by_layer"][layer] += 1
    return animals, programs


# --- biologging (seabirds) ---------------------------------------------------------------------------
def biologging(now, stats):
    animals = []
    # penguins: Argos locations per PTT; the layer has no species column at all
    layer = "aatams_biologging_penguin_data"
    fixes, c = defaultdict(list), Counter()
    for f in read_all(layer):
        p = f["properties"]
        c["rows"] += 1
        t = parse_ms(p.get("observation_date"))
        if not p.get("pttid") or not good_xy(p.get("longitude"), p.get("latitude")) or t is None or t > now:
            c["unusable"] += 1
            continue
        if str(p.get("location_class")) in ("Z", "-9"):
            c["Argos class Z"] += 1
            continue
        fixes[str(p["pttid"])].append((t, p["longitude"], p["latitude"], ARGOS_RANK.get(str(p.get("location_class")), 0)))
    for ptt in sorted(fixes):
        fx = reduce_fixes(fixes[ptt])
        if fx:
            animals.append(animal(layer, ptt, ptt, fx, "argos", common="penguin"))
    stats["bio"][layer] = dict(c, animals=len(fixes))

    # shearwaters and snow petrels: the layers do not say how positions were obtained
    for layer, layer_common in (("aatams_biologging_shearwater_data", None), ("aatams_biologging_snowpetrel_data", "snow petrel")):
        fixes, meta, c = defaultdict(list), {}, Counter()
        rows = [f["properties"] for f in read_all(layer)]
        # A position repeated exactly, far more often than any other, at round coordinates is a nominal
        # colony position written at the start and end of each trip, not a position from the tag.
        freq = Counter((p.get("longitude"), p.get("latitude")) for p in rows)
        nominal = {xy for xy, k in freq.items() if k >= 20 and xy[0] is not None and xy[1] is not None
                   and float(xy[0]) * 2 == int(float(xy[0]) * 2) and float(xy[1]) * 2 == int(float(xy[1]) * 2)}
        names = Counter(p["common_name"].strip() for p in rows if given(p.get("common_name")))
        if names:
            layer_common = names.most_common(1)[0][0]      # the layer's own name for its animals
        for p in rows:
            c["rows"] += 1
            aid = p.get("animal_id")
            t = parse_ms(p.get("timestamp"))
            if isinstance(p.get("longitude"), (int, float)) and 180 < p["longitude"] <= 360:
                p["longitude"] -= 360                      # same meridian, written as a west longitude
                c["longitudes above 180 rewritten as west longitudes"] += 1
            if not aid or not good_xy(p.get("longitude"), p.get("latitude")) or t is None or t > now:
                c["unusable"] += 1
                continue
            m = meta.setdefault(str(aid), {})
            for k in ("scientific_name", "common_name", "sex", "age_class"):
                if not m.get(k) and given(p.get(k)):
                    m[k] = p[k].strip()
            if (p["longitude"], p["latitude"]) in nominal:
                c["nominal colony position"] += 1
                continue
            fixes[str(aid)].append((t, p["longitude"], p["latitude"], 0))
        stats["bio_nominal"][layer] = sorted(nominal)
        named = 0
        for aid in sorted(meta):
            fx = reduce_fixes(fixes.get(aid, []))
            if not fx:
                c["animals without a usable position"] += 1
                continue
            m = meta[aid]
            common = m.get("common_name") or layer_common
            if not m.get("scientific_name"):
                c["animals whose rows give no name"] += 1
            if not m.get("scientific_name") and not common:
                continue
            named += 1
            animals.append(animal(layer, aid, aid, fx, "unknown", sci=m.get("scientific_name"), common=common,
                                  sex=given(m.get("sex")), lifeStage=given(m.get("age_class"))))
        stats["bio"][layer] = dict(c, animals=named)
    return animals


# --- acoustic tags ------------------------------------------------------------------------------------
def slug(s):
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-") or "unnamed"


def wall_clock_as_utc(ms):
    """Undo the time-zone error of the atf_acoustic_qc_detections_* layers.

    Their timestamps are UTC clock readings stored without a zone; the server reads them as its
    own local time (Australia/Hobart) and prints the result as "...Z", which is 10 or 11 hours too
    early. The UTC time is therefore the local clock reading of the served instant. main() checks
    this against the newer acoustic layer for every tag both layers hold and reports the count.
    """
    loc = datetime.fromtimestamp(ms // 1000, timezone.utc).astimezone(SERVER_TZ)
    return calendar.timegm(loc.timetuple()) * 1000 + ms % 1000


def local_hour(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc).astimezone(SERVER_TZ).hour


def acoustic_window(a_ms, b_ms, ids):
    """Detections of the given transmitters served between two instants (served, i.e. uncorrected, times)."""
    lst = ",".join("'" + t + "'" for t in ids)
    cql = f"detection_timestamp DURING {iso(a_ms)}/{iso(b_ms)} AND transmitter_id IN ({lst})"
    return [f["properties"] for f in read_all(ACOUSTIC_DATA, props=ACOUSTIC_PROPS, cql=cql)]


def acoustic_old(now, stats, deadline, workers):
    """atf_acoustic_qc_detections_*: one animal per (tag_id, release_id); a dual-sensor tag sends two ids."""
    rows_by_animal = defaultdict(list)
    for f in read_all(ACOUSTIC_MAP):
        p = f["properties"]
        rows_by_animal[(p["tag_id"], p["release_id"])].append(p)
    stats["ac_old_animals"] = len(rows_by_animal)
    stats["ac_old_map_rows"] = sum(len(v) for v in rows_by_animal.values())
    stats["ac_old_dual"] = sum(1 for v in rows_by_animal.values() if len({r["transmitter_id"] for r in v}) > 1)

    info, by_day = {}, defaultdict(set)
    for key, rows in rows_by_animal.items():
        dated = [r for r in rows if r.get("last_detection_date")]
        ok = [r for r in dated if r["Detection_QC"] in VALID_QC]
        likely = [r for r in dated if r["Detection_QC"] == LIKELY_QC]
        if not dated:
            stats["ac_old_no_dates"] += 1
            continue
        # The day to read: the day of the newest 'valid' detection. An animal without one is read on its newest
        # 'likely valid' (else newest) day only to obtain its release record, which every detection row repeats.
        day = max(r["last_detection_date"] for r in (ok or likely or dated))
        tr = sorted({r["transmitter_id"] for r in rows if r.get("transmitter_id")})
        firsts = [parse_ms(r["first_detection_date"]) for r in rows if r.get("first_detection_date")]
        info[key] = {"day": day, "has_valid": bool(ok), "transmitters": tr, "project": rows[0].get("tag_project_name"),
                     "common": given(rows[0].get("common_name")), "sex": given(rows[0].get("sex")),
                     "n": sum(r.get("no_detections") or 0 for r in ok) or None,
                     # the map layer's dates are calendar days of the stored (UTC) clock, served as local midnights
                     "first_true": wall_clock_as_utc(min(firsts)) if firsts else None,
                     "last_true_end": wall_clock_as_utc(parse_ms(day)) + DAY_MS,
                     "any_end": wall_clock_as_utc(max(parse_ms(r["last_detection_date"]) for r in dated)) + DAY_MS,
                     # 00:00 UTC of the newest day with a 'likely valid' detection (not used for the position)
                     "likely_day": wall_clock_as_utc(max(parse_ms(r["last_detection_date"]) for r in likely)) if likely else None}
        if tr and all(SAFE_ID_RX.match(t) for t in tr):
            by_day[day].update(tr)
        else:
            stats["ac_old_unsafe_id"] += 1
    stats["ac_old_no_valid_rows"] = sum(1 for v in info.values() if not v["has_valid"])
    stats["ac_old_only_likely"] = sum(1 for v in info.values() if not v["has_valid"] and v["likely_day"] is not None)
    stats["ac_old_day_requests"] = len(by_day)

    found = defaultdict(list)   # animal key -> detection rows inside its window
    lock = threading.Lock()
    done = Counter()

    def fetch(day):
        if time.time() > deadline:
            with lock:
                done["skipped for the time budget"] += 1
            return
        d0 = parse_ms(day)
        ids = sorted(by_day[day])
        for i in range(0, len(ids), IN_LIST_MAX):
            try:
                rows = acoustic_window(d0 - 1000, d0 + 25 * HOUR_MS, ids[i:i + IN_LIST_MAX])
            except HttpError as e:
                with lock:
                    done[f"failed (HTTP {e.status})"] += 1
                continue
            with lock:
                done["requests answered"] += 1
                for p in rows:
                    key = (p.get("tag_id"), p.get("release_id"))
                    if key in info and info[key]["day"] == day:
                        found[key].append(p)
                if done["requests answered"] % 200 == 0:
                    print(f"    acoustic day windows: {done['requests answered']} of about {len(by_day)}", flush=True)

    days = sorted(by_day, reverse=True)      # newest first, so a budget stop keeps the most recent animals
    with ThreadPoolExecutor(workers) as ex:
        list(ex.map(fetch, days))
    stats["ac_old_fetch"] = dict(done)

    out = {}
    for key, v in info.items():
        rows = found.get(key)
        if not rows:
            stats["ac_old_window_empty"] += 1
            continue
        sci = next((given(r.get("scientific_name")) for r in rows if given(r.get("scientific_name"))), None)
        common = next((given(r.get("common_name")) for r in rows if given(r.get("common_name"))), None) or v["common"]
        sex = next((given(r.get("sex")) for r in rows if given(r.get("sex"))), None) or v["sex"]
        fixes, who, flagged = [], {}, {}
        for r in rows:
            served = parse_ms(r.get("detection_timestamp"))
            if served is None:
                continue
            t = wall_clock_as_utc(served)
            q = r.get("Detection_QC")
            if q not in VALID_QC:
                if isinstance(q, int):
                    flagged[t] = min(q, flagged.get(t, q))        # time -> best flag of a detection not rated valid
                continue
            if t > now or not good_xy(r.get("longitude"), r.get("latitude")):
                continue
            fixes.append((t, r["longitude"], r["latitude"], 0))
            who[(t, r["longitude"], r["latitude"])] = r["transmitter_id"]
        rel_served = parse_ms(rows[0].get("ReleaseDate"))
        if rel_served is not None:
            # evidence for the time-zone reading: at what local hour were animals released under each reading?
            stats["ac_release_times"] += 1
            stats["ac_release_daytime_as_served"] += 6 <= local_hour(rel_served) < 19
            stats["ac_release_daytime_corrected"] += 6 <= local_hour(wall_clock_as_utc(rel_served)) < 19
        rec = None
        fx = reduce_fixes(fixes) if fixes else None
        if fx:
            day0 = v["last_true_end"] - DAY_MS
            stats["ac_old_in_map_day"][day0 <= fx["t"] < day0 + DAY_MS] += 1
            if fx["ambiguousNewest"]:
                stats["ac_old_ambiguous_newest"] += 1
            fx["n"], fx["tFirst"] = v["n"], None
            rec = {"fix": fx, "method": "acoustic", "individual": who[(fx["t"], fx["lon"], fx["lat"])]}
        elif v["has_valid"]:
            stats["ac_old_valid_not_found"] += 1
            continue
        else:
            # no detection of this tag is rated 'valid': the newest valid public record is the release
            r = rows[0]
            t = wall_clock_as_utc(rel_served) if rel_served is not None else None
            if (t is None or t > now or not good_xy(r.get("release_longitude"), r.get("release_latitude"))
                    or r.get("ReleaseDate_QC") != 1 or r.get("ReleaseLocation_QC") != 1):
                stats["ac_old_no_valid_record"] += 1
                stats["ac_old_no_valid_record_likely"] += v["likely_day"] is not None
                continue
            if wall_clock_as_utc(t) % DAY_MS < 1000:
                # A local midnight: the owner gave a calendar day (Hobart time), which the database stored as the
                # UTC instant 10 or 11 hours earlier. The record carries that calendar day at 00:00:00Z.
                t = wall_clock_as_utc(t) - wall_clock_as_utc(t) % DAY_MS
                stats["ac_release_local_midnight"] += 1
            elif t % DAY_MS < 1000:
                stats["ac_release_utc_midnight"] += 1
            else:
                stats["ac_release_with_time"] += 1
            rec = {"fix": {"lon": r["release_longitude"], "lat": r["release_latitude"], "t": t}, "method": "release",
                   "individual": v["transmitters"][0]}
            stats["ac_old_release_only"] += 1
        rec.update(key=key, sci=sci, common=common, sex=sex, project=v["project"] or "unnamed project",
                   transmitters=v["transmitters"], first_true=v["first_true"], last_true_end=v["last_true_end"],
                   any_end=v["any_end"], flagged=flagged, confirmed=False, likely_day=v["likely_day"],
                   later=None, other_deployment=False)
        out[key] = rec
    return out


def acoustic_new(now, stats):
    """animal_tracking_acoustic_qc_detection_map: one row per tag deployment, stations as a MultiPoint."""
    deps = []
    for f in read_all(ACOUSTIC_NEW):
        p, g = f["properties"], f.get("geometry") or {}
        pts = g.get("coordinates") or []
        if g.get("type") == "Point":
            pts = [pts]
        pts = sorted({(c[0], c[1]) for c in pts if isinstance(c, list) and len(c) >= 2})
        if given(p.get("url")):
            stats["ac_new_rows_with_file_url"] += 1
            stats["ac_new_file_url_example"] = stats["ac_new_file_url_example"] or p["url"].strip()
        deps.append({"id": p.get("tag_deployment_id"), "transmitters": (p.get("transmitter_id") or "").split(),
                     "individual": (p.get("transmitter_id") or "").strip(), "sci": given(p.get("species_scientific_name")),
                     "common": given(p.get("species")), "project": p.get("tagging_project") or "unnamed project",
                     "start": parse_ms(p.get("time_coverage_start")), "end": parse_ms(p.get("time_coverage_end")),
                     "pts": pts})
    stats["ac_new_rows"] = len(deps)
    # A dual-sensor tag can have two rows (one per transmitter id, or the two ids in either order).
    # Rows with the same tag and release ids are one tagged animal: stations united, times spanned.
    merged = {}
    for d in deps:
        m = re.search(r"-(\d+)-(\d+)$", d["id"] or "")
        key = (m.group(1), m.group(2)) if m else ("row", d["id"])
        if key not in merged:
            merged[key] = d
            continue
        e = merged[key]
        if (d["end"] or 0) > (e["end"] or 0):       # keep the id and names of the row heard last
            d, e = e, d
            merged[key] = e
        e["transmitters"] = sorted(set(e["transmitters"]) | set(d["transmitters"]))
        e["pts"] = sorted(set(e["pts"]) | set(d["pts"]))
        starts = [x for x in (e["start"], d["start"]) if x is not None]
        e["start"] = min(starts) if starts else None
        stats["ac_new_rows_merged"] += 1
    deps = list(merged.values())
    stats["ac_new_deployments"] = len(deps)
    return deps


def acoustic(now, stats, deadline, workers):
    """Animals are placed from the quality-controlled layers (1) only. Layer (2) has no quality flags and lists
    detections that (1) rejects, so it is used for three things and never for a position: to confirm the time of
    the detection shown, to say that an animal was heard again later (tHeardLater), and to count what is missing."""
    old = acoustic_old(now, stats, deadline, workers)
    new = acoustic_new(now, stats)
    by_tr = defaultdict(list)
    for key, rec in old.items():
        for t in rec["transmitters"]:
            by_tr[t].append(key)
    pending, usable = [], []

    def later(d, key, verdict):
        """Layer (2) lists a detection of this deployment after the record shown from (1)."""
        stats["ac_later"][verdict] += 1
        if verdict == "rated invalid in (1)":
            return                                   # a detection (1) rejects is not news of the animal
        r = old[key]
        if r["later"] is None or d["end"] > r["later"][0]:
            r["later"] = (d["end"], verdict)

    for d in new:
        ok = bool(d["id"] and d["individual"] and d["start"] is not None and d["end"] is not None and d["end"] <= now
                  and (d["sci"] or d["common"]))
        d["single"] = len(d["pts"]) == 1 and good_xy(*d["pts"][0])
        if not ok:
            stats["ac_new_unusable"] += 1
            continue
        m = re.search(r"-(\d+)-(\d+)$", d["id"])
        d["key"] = (int(m.group(1)), int(m.group(2))) if m else None      # (tag_id, release_id), as layer (1) keys its animals
        usable.append(d)
        # (a) the same last detection in both layers (same transmitter id, same second): the exact receiver
        #     position comes from (1), the time as (2) serves it. This is what confirms the time correction.
        for key in {k for t in d["transmitters"] for k in by_tr.get(t, [])}:
            r = old[key]
            if r["method"] == "acoustic" and abs(d["end"] - r["fix"]["t"]) <= 1000:
                if key != d["key"]:
                    r["other_deployment"] = True     # (2) gives this very detection to another tag deployment
                    stats["ac_same_detection_other_deployment"] += 1
                if not r["confirmed"]:
                    fx = r["fix"]
                    fx["t"] = d["end"]
                    if fx.get("track"):
                        fx["track"][-1][2] = d["end"]
                    r["confirmed"] = True
                    stats["ac_same_last_detection"] += 1
        # (b) the same deployment in (1): does (2) end earlier or later than the record shown?
        r = old.get(d["key"])
        if r is None:
            continue
        stats["ac_matched_by_ids"] += 1
        ta = r["fix"]["t"]
        if d["single"] and r["method"] == "acoustic":
            # evidence about layer (2): how far is its only station from this animal's newest valid detection?
            stats["ac_new_single_with_valid"] += 1
            far = km_between(d["pts"][0][0], d["pts"][0][1], r["fix"]["lon"], r["fix"]["lat"])
            stats["ac_new_single_over_500km_from_valid"] += far > 500
            stats["ac_new_single_max_km_from_valid"] = max(stats["ac_new_single_max_km_from_valid"], round(far))
        if abs(d["end"] - ta) <= 1000:
            continue
        if d["end"] < ta:
            if r["method"] == "acoustic":
                stats["ac_new_ends_before_old"] += 1
                gap_days = (ta - d["end"]) / DAY_MS
                stats["ac_new_ends_before_old_30d"] += gap_days > 30
            continue
        q = next((qc for ft, qc in r["flagged"].items() if abs(d["end"] - ft) <= 1000), None)
        if q is not None:
            later(d, d["key"], "rated likely valid in (1)" if q == LIKELY_QC else "rated invalid in (1)")
        elif d["end"] > r["any_end"]:
            later(d, d["key"], "after the period (1) covers")
        elif all(SAFE_ID_RX.match(t) for t in d["transmitters"]):
            pending.append(d)
        else:
            later(d, d["key"], "not looked up")

    # Is the later detection of layer (2) one that the older layers hold, and how do they rate it?
    def look(d):
        if time.time() > deadline:
            return "not looked up"
        try:   # served time = true UTC minus 10 or 11 hours
            rows = acoustic_window(d["end"] - 11 * HOUR_MS - 2000, d["end"] - 10 * HOUR_MS + 2000, d["transmitters"])
        except HttpError:
            return "not looked up"
        qcs = [r.get("Detection_QC") for r in rows if parse_ms(r.get("detection_timestamp")) is not None
               and abs(wall_clock_as_utc(parse_ms(r["detection_timestamp"])) - d["end"]) <= 1000
               and isinstance(r.get("Detection_QC"), int)]
        if not qcs:
            return "absent from (1)"
        best = min(qcs)
        return ("rated valid in (1)" if best in VALID_QC else
                "rated likely valid in (1)" if best == LIKELY_QC else "rated invalid in (1)")

    with ThreadPoolExecutor(workers) as ex:
        results = list(ex.map(look, pending))
    for d, res in zip(pending, results):
        later(d, d["key"], res)

    # Two different tags can carry the same transmitter id; the layers then attribute one and the same
    # detection to both animals. The source cannot say which animal was heard, so neither is placed by it.
    heard = defaultdict(set)     # (transmitter id, second) -> animals whose newest detection that is
    for key, r in old.items():
        if r["method"] == "acoustic":
            for t in r["transmitters"]:
                heard[(t, r["fix"]["t"] // 1000)].add(key)
    shared = set().union(*[v for v in heard.values() if len(v) > 1]) if heard else set()
    shared |= {key for key, r in old.items() if r["other_deployment"]}
    stats["ac_double_attributed"] = len(shared)

    animals, projects, placed = [], {}, set()
    for key, r in sorted(old.items(), key=lambda kv: str(kv[0])):
        if key in shared:
            continue
        ds = "atf_acoustic_qc_detections/" + slug(r["project"])
        projects.setdefault(ds, r["project"])
        uid = f"{r['individual']}-{key[0]}-{key[1]}"
        fix = r["fix"]
        # A later detection that is not used for the position: listed by layer (2) at a station it does not name
        # and without a quality flag, or rated only 'likely valid' in (1) (known to the day).
        cands = [(r["likely_day"], "rated likely valid in (1)")] if r["likely_day"] is not None else []
        if r["later"] is not None:
            cands.append(r["later"])
        cands = [c for c in cands if fix["t"] < c[0] <= now]
        heard_later = max(cands)[0] if cands else None
        if heard_later is not None:
            stats["ac_heard_later"] += 1
            stats["ac_heard_later_years"][iso(heard_later)[:4]] += 1
            if any(v == "rated likely valid in (1)" for t, v in cands if t == heard_later):
                stats["ac_heard_later_likely"] += 1          # (1) holds it, rated 'likely valid'
            else:
                stats["ac_heard_later_new_layer_only"] += 1  # only layer (2) lists it
        # Times from (1) carry the time-zone correction. Only a time that layer (2) repeats to the second is given
        # as an exact time; every other one is marked as good to the day.
        exact = r["method"] == "acoustic" and r["confirmed"]
        animals.append(animal(ds, r["individual"], uid, fix, r["method"], sci=r["sci"], common=r["common"], sex=r["sex"],
                              tPrecision=None if exact else "date", tHeardLater=heard_later))
        placed.add(key)
        stats["ac_old_emitted"][r["method"]] += 1
        if r["method"] == "acoustic":
            stats["ac_old_emitted_confirmed"] += r["confirmed"]
            # a stored clock reading inside the hour that daylight saving skips cannot be told from the next hour
            loc = datetime.fromtimestamp(fix["t"] // 1000, timezone.utc)
            if not r["confirmed"] and loc.month == 10 and loc.weekday() == 6 and loc.day <= 7 and loc.hour == 3:
                stats["ac_old_dst_gap_hour"] += 1
        else:
            stats["ac_release_after_likely"] += r["likely_day"] is not None

    # what layer (2) lists that is not on the globe
    for d in usable:
        year = iso(d["end"])[:4]
        if d["key"] in placed:
            stats["ac_new_deployments_placed_from_old"] += 1
            continue
        stats["ac_new_unplaced"] += 1
        stats["ac_new_unplaced_years"][year] += 1
        if d["single"]:
            stats["ac_new_unplaced_single_station"] += 1
            stats["ac_new_unplaced_single_one_detection"] += d["start"] == d["end"]
    return animals, projects


# --- main -----------------------------------------------------------------------------------------------
def main():
    global MAX_AGE_H
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=3, help="concurrent requests for the acoustic day windows (max 4)")
    ap.add_argument("--budget-min", type=float, default=25, help="stop asking for acoustic day windows after this many minutes")
    ap.add_argument("--max-age-h", type=float, default=48, help="fetch again any cached response older than this many hours")
    args = ap.parse_args()
    MAX_AGE_H = args.max_age_h
    workers = max(1, min(4, args.workers))
    started = time.time()
    deadline = started + args.budget_min * 60
    now = now_ms()
    stats = defaultdict(int)
    for k in ("sat_layer", "sat_summary", "nt_layer", "bio", "bio_nominal"):
        stats[k] = {}
    for k in ("sat_by_layer", "sat_by_evidence", "sat_chosen_among_layers", "sat_not_animal_names", "nt_by_layer",
              "ac_old_in_map_day", "ac_old_emitted", "ac_new_unplaced_years", "ac_heard_later_years", "ac_later"):
        stats[k] = Counter()
    for k in ("sat_unnamed_ids", "sat_no_evidence_ids", "sat_none_in_window_ids", "sat_cut_days"):
        stats[k] = []

    print("capabilities ...", flush=True)
    caps, fees, access = wfs_capabilities()
    print("satellite tags ...", flush=True)
    sat, sat_programs = satellite_tags(now, stats)
    print("NT turtles ...", flush=True)
    nt, nt_programs = nt_turtles(now, stats)
    print("biologging ...", flush=True)
    birds = biologging(now, stats)
    print("acoustic tags ...", flush=True)
    ac, ac_projects = acoustic(now, stats, deadline, workers)
    animals = sat + nt + birds + ac

    # datasets: one per layer (satellite, seabirds), one per tagging project (acoustic)
    meta_layer = {l: m for l, m, _ in SAT_LAYERS}
    meta_layer.update({
        "aodn_nt_sattag_hawksbill_gps_location_data": "aodn_nt_sattag_hawksbill_profile_map",
        "aodn_nt_sattag_hawksbill_location_data": "aodn_nt_sattag_hawksbill_profile_map",
        "aodn_nt_sattag_oliveridley_location_data": "aodn_nt_sattag_oliveridley_profile_map",
        "aatams_biologging_penguin_data": "aatams_biologging_penguin_map",
        "aatams_biologging_shearwater_data": "aatams_biologging_shearwater_map",
        "aatams_biologging_snowpetrel_data": "aatams_biologging_snowpetrel_map",
    })
    obis_codes = {l: c for l, _, c in SAT_LAYERS}
    obis_codes.update({
        # collection codes OBIS uses for its copies of the same layers (seen in data/src/obis.json aliases)
        "aodn_nt_sattag_hawksbill_gps_location_data": ["aodn_nt_sattag_hawksbill_gps_location_data"],
        "aodn_nt_sattag_hawksbill_location_data": ["aodn_nt_sattag_hawksbill_gps_location_data"],
        "aodn_nt_sattag_oliveridley_location_data": ["aodn_nt_sattag_oliveridley_location_data"],
        "aatams_biologging_shearwater_data": ["AATAMS_shearwaters"],
    })
    md_cache = {}

    def md(layer):
        if layer not in md_cache:
            md_cache[layer] = map_layer_metadata(layer)
        return md_cache[layer]

    used = Counter(a["dataset"] for a in animals)
    datasets, abstracts_seen = {}, set()
    programs = dict(sat_programs)
    programs.update(nt_programs)
    for ds in sorted(used):
        if ds in meta_layer:
            m = md(meta_layer[ds])
            cap = caps.get("imos:" + ds, {})
            abstracts_seen.add(cap.get("abstract") or "")
            abstracts_seen.add(m["abstract"] or "")
            aliases = [f"imos:{ds}", f"imos:{meta_layer[ds]}"] + [f"imos:{c}" for c in obis_codes.get(ds, [])]
            aliases += [f"imos:{p}" for p in sorted(programs.get(ds, []))]
            datasets[ds] = {"name": f"AODN GeoServer layer {cap.get('title') or ds}", "url": m["metadata_url"],
                            "license": None, "citation": None, "aliases": list(dict.fromkeys(aliases))}
        else:
            m = md(ACOUSTIC_MAP)
            abstracts_seen.add(m["abstract"] or "")
            aliases = [f"imos:{ACOUSTIC_MAP}", "imos:IMOS_ATF_AD", f"imos:{ACOUSTIC_DATA}"]
            datasets[ds] = {"name": ac_projects[ds], "url": m["metadata_url"], "license": None, "citation": None,
                            "aliases": aliases}
    wms_terms = sorted({(m["fees"], m["access"]) for m in md_cache.values() if m["fees"] or m["access"]})
    md_failed = sorted(l for l, m in md_cache.items() if m["failed"])
    stats["abstracts_all_empty"] = abstracts_seen <= {""}

    ids = Counter(a["id"] for a in animals)
    dup = [i for i, k in ids.items() if k > 1]
    if dup:
        raise SystemExit(f"duplicate ids, e.g. {dup[:5]}")

    # fetchedAt: when the OLDEST response this run used was fetched (a run from the cache is as old as its cache)
    oldest, newest = _used["oldest"] or started, _used["newest"] or started
    fetched_at = datetime.fromtimestamp(int(oldest), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    fetched_to = datetime.fromtimestamp(int(newest), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    S = stats
    sl = S["sat_layer"]
    sat_rows = sum(v["rows"] for v in sl.values())
    sat_rej = sum(v.get("rejected by the speed filter (v_mask > 0)", 0) for v in sl.values())
    sat_unev = sum(v.get("not evaluated by the speed filter (v_mask -1 or empty)", 0) for v in sl.values())
    sat_z = sum(v.get("Argos class Z (location_quality -9)", 0) for v in sl.values())
    sat_bad = sum(v.get("no usable coordinates (missing, out of range or 0,0)", 0) + v.get("no time or a time in the future", 0)
                  + v.get("rows without a device id", 0) for v in sl.values())
    summ_rows = sum(v.get("rows", 0) for v in S["sat_summary"].values())
    fetch = S.get("ac_old_fetch", {})
    skipped = fetch.get("skipped for the time budget", 0)
    failed = sum(v for k, v in fetch.items() if k.startswith("failed"))
    unplaced_years = ", ".join(f"{y}: {k}" for y, k in sorted(S["ac_new_unplaced_years"].items()))
    later_years = ", ".join(f"{y}: {k}" for y, k in sorted(S["ac_heard_later_years"].items()))
    L = S["ac_later"]
    later_invalid = L.get("rated invalid in (1)", 0)
    later_not_looked = L.get("not looked up", 0)
    bio = S["bio"]
    n_birds = len(birds)
    ac_shown = S["ac_old_emitted"]
    not_read = S["ac_old_window_empty"] + S["ac_old_valid_not_found"] + S["ac_old_unsafe_id"] + S["ac_old_no_dates"]
    unconfirmed = ac_shown["acoustic"] - S["ac_old_emitted_confirmed"]
    quote = lambda v: f"'{v}'" if v else "left empty"
    licence_terms = f"WFS Fees {quote(fees)}, AccessConstraints {quote(access)}"
    if wms_terms:
        licence_terms += "; WMS " + "; ".join(f"Fees {quote(f)}, AccessConstraints {quote(a)}" for f, a in wms_terms)
    notes = (
        f"Source: WFS layers of the AODN GeoServer (geoserver-123.aodn.org.au, workspace imos). The responses used were "
        f"fetched between {fetched_at} and {fetched_to}. "
        f"{len(animals)} animals: {len(sat)} satellite-tagged seals and turtles, {len(nt)} Northern Territory turtles, "
        f"{n_birds} seabirds and {len(ac)} acoustically tagged animals. "
        "SATELLITE TAGS: the layers aatams_sattag_dm_location_data, _qc_dm_location_data and _qc_nrt_location_data hold "
        f"{sat_rows} Argos locations under {S['sat_ids_total']} device ids. {len(S['sat_dup_pairs'])} ids are a second copy of "
        "another id's record (the same tag's data published again, as recovered from the retrieved tag or as a test, under "
        "an id with a suffix such as _rec, _recov, r or _test: at least 90% of the copy's locations are identical in time "
        f"and position); the copy is dropped, which leaves {S['sat_tags_total']} tags ({S['sat_in_several_layers']} of them in "
        "more than one layer). Each tag is one animal. A location counts as approved when the data owner's speed filter "
        "passed it (v_mask = 0) and it is not Argos class Z. "
        "ON-ANIMAL SCREEN: these layers also hold transmissions sent before a tag was deployed (bench tests in Scotland and "
        "Adelaide) and after it was recovered or shed (for example from Adelaide and Sydney suburbs, Reunion and, in one "
        "case, France), and the speed filter approves them. A location is therefore used only where the source itself shows the tag was on "
        "its animal. (a) Tags with a quality-control window of the data owner (timestamp_qc_start to timestamp_qc_end, given "
        "per tag by the qc_dm and qc_nrt summary layers; the delayed-mode window is used when a tag has both): only "
        f"locations inside that window, {S['sat_by_evidence']['qc']} animals. The layers do not document these two columns; "
        "they are read here as the period the owner's quality control accepts, which fits the tags' own records (only "
        f"{S['sat_qc_dives_after_window']} of these tags recorded dives on two or more days after the window's end). (b) Tags without such a window (the older dm "
        "layers give none): only locations inside the period in which the tag's own 4- or 6-hourly summary records "
        "(aatams_sattag_*_summary_data) contain dives, from the start of the first to the end of the last such period. "
        f"Before that the series is cut wherever two consecutive approved locations are more than {JUMP_KM:.0f} km apart at "
        f"more than {JUMP_KMH:.0f} km/h (transport by ship or aircraft) and the stretch with the most diving periods is kept. "
        f"Because a 'dive' can be a pressure test of the tag, diving on at least {MIN_DIVE_DAYS} different days is required, "
        f"and a first or last day of diving that stands more than {ISOLATED_DAYS} days apart from all other diving is ignored: "
        f"{S['sat_by_evidence']['dive']} animals (series cut at a jump: {S['sat_split_at_jump']}; stray locations that jumped "
        f"away and back and were dropped: {S['sat_stray_fixes']}; animals with such a lone day ignored: "
        f"{S['sat_lone_dive_days']}). "
        "The position shown is the newest approved location inside that period in any of the three layers; when two layers "
        "give the same newest time the order qc_dm, dm, qc_nrt decides, and the dataset shown is the layer that supplied "
        f"the position. For {S['sat_cut']} animals the newest approved location of the whole record lies after that period "
        f"and is NOT shown (median {S['sat_cut_median_days']} days later; more than a week later for {S['sat_cut_over_week']}; "
        f"more than 100 km from the position shown for {S['sat_cut_over_100km']}, more than 1,000 km for "
        f"{S['sat_cut_over_1000km']}, north of the equator for {S['sat_cut_north']}). Some of those later locations were "
        "probably still on the animal (a tag can keep sending positions after its dive records or the owner's quality "
        "control end), so for such animals the position shown is older than the newest one the server holds; it is the "
        "newest one the source vouches for. "
        f"Left out by this screen: {S['sat_no_evidence']} named tags that have approved locations but neither a QC window "
        "nor dive records on two days (tags never deployed, tags whose summaries hold no dives, tags with no summary rows)"
        + (f", and {S['sat_none_in_window']} tags with no approved location inside their period" if S["sat_none_in_window"] else "")
        + ". "
        "What the screen cannot detect: the dm layers do not flag deployment start or end, so a tag that recorded 'dives' "
        "on two days after recovery, or in tests close in time and place to its deployment, would pass (the test fixes "
        "would then count into tFirst and n), and a QC window is only as good as the owner's judgement. The Northern Territory turtle layers and the seabird layers were not screened this way. "
        f"Not used as fixes at all: {sat_rej} locations the speed filter rejected (v_mask > 0), {sat_unev} it did not "
        f"evaluate (v_mask -1 or empty), {sat_z} of class Z and {sat_bad} without a tag id, usable coordinates or time. "
        f"The position shown is a median {S['sat_gap_median_h']} hours before the tag's last location of any kind, and more "
        f"than a week before it for {S['sat_gap_over_week']} animals. "
        f"For {S['sat_ambiguous_newest']} animals the newest admissible time carries two different positions of the same "
        "Argos class; that time was skipped and the next older unambiguous one is shown. n counts distinct approved "
        "locations inside the period in the layer used; tFirst is the earliest of them in any of the three layers. These "
        "layers give the species only as a common name, so the scientific name is empty in this file. "
        f"Also left out: {S['sat_unnamed']} tags for which no IMOS layer gives a species name (the source does not say they "
        f"were on an animal); {S['sat_not_animal']} tags labelled "
        f"{', '.join(sorted(S['sat_not_animal_names'])) or 'as non-animal platforms'}; "
        + (f"{S['sat_test_tags']} named tags whose id contains 'test' and is not a copy of another id; " if S["sat_test_tags"] else "")
        + (f"{S['sat_no_valid_fix']} tags without any approved location; " if S["sat_no_valid_fix"] else "")
        + f"and {S['sat_profile_only']} tags that exist only in the CTD-profile layers (aatams_sattag_nrt_profile_map, "
        "_dm_profile_map, _qc_ctd_profile_map), whose positions are given for the time of a dive profile and are not reported "
        f"fixes (of {S['profiles_on_located_tags']} profiles of tags that also have Argos locations, only "
        f"{S['profiles_at_a_location_time']} share their time with one). The state-space-model columns (qc_ssm_lat/lon) and the "
        "*_ssm_data, *_haulout_data and *_dive_profile_data layers are modelled or summarised and were not used; the "
        f"*_summary_data layers ({summ_rows} rows) were read only for the QC windows and for which periods contain dives. "
        "NT TURTLES: hawksbill tags have a Fastloc GPS layer and an Argos layer; the newer approved fix of the two is shown "
        "and the method says which (v_mask = 0, not class Z, not marked DELETED). "
        f"SEABIRDS: {bio.get('aatams_biologging_penguin_data', {}).get('animals', 0)} penguins (Argos; the layer has no species "
        "column at all, so only the layer's own word 'penguin' is given), "
        f"{bio.get('aatams_biologging_shearwater_data', {}).get('animals', 0)} short-tailed shearwaters and "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('animals', 0)} snow petrels (these two layers do not say how "
        "positions were obtained, so the method is 'unknown'; "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('animals whose rows give no name', 0)} snow petrels have no name "
        "in their own rows and carry only the layer's name; "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('longitudes above 180 rewritten as west longitudes', 0)} snow petrel "
        "longitudes that the layer writes as 180-360 are given as the same meridian in west longitude, the one other place "
        "besides the acoustic times below where a value is not copied as served). In the shearwater layer "
        f"{bio.get('aatams_biologging_shearwater_data', {}).get('nominal colony position', 0)} records sit on one identical round "
        f"position (lon, lat) {', '.join(str(x) for x in S['bio_nominal'].get('aatams_biologging_shearwater_data', []))} at the start and end of trips; that is a nominal "
        "colony position, not a tag position, and was skipped (the layer does not flag these records; this is a reading "
        "of the data). "
        "ACOUSTIC TAGS (the position is the receiver station that heard the tag). "
        f"(1) Layers atf_acoustic_qc_detections_map and _data, detections 2007-2017: {S['ac_old_animals']} tagged animals "
        f"({S['ac_old_dual']} carry a dual-sensor tag with two transmitter ids and are counted once, under the id heard last). "
        "Every detection has a quality flag, Detection_QC: 1 valid, 2 likely valid, 3 likely invalid, 4 invalid (as this "
        "quality control was published by Hoenner et al. 2018; the layer itself does not define the codes). An animal is "
        "placed ONLY at a detection flagged 1: flag 2 lets through detections where the species cannot be (southern bluefin "
        "tuna whose every detection is inside a river estuary). The day of each animal's newest flag-1 detection was read "
        "from the map layer and that day's detections from the 49.6-million-row data layer; the newest of them gives the "
        f"receiver's full coordinates and the time; n is the number of flag-1 detections. {ac_shown['acoustic']} animals are "
        f"placed this way. {ac_shown['release']} animals without any flag-1 detection are shown at their release position on "
        "their release date instead (method 'release'; only when ReleaseDate_QC and ReleaseLocation_QC are both 1); "
        f"{S['ac_release_after_likely']} of them have later detections flagged 'likely valid' that are not used. "
        f"Not placed: {S['ac_old_no_valid_record']} with no flag-1 detection and no valid release record and {not_read} whose "
        "newest valid detection could not be determined"
        + (f" ({skipped} day requests were skipped for the time budget and {failed} failed; re-running the fetcher continues)" if skipped or failed else "")
        + ". TIME CORRECTION (times from these two layers are NOT copied as served): the layers serve every timestamp 10 or 11 "
        "hours too early, as if UTC clock readings stored without a zone were read by the server as Hobart local time. "
        f"Evidence: in {S['ac_same_last_detection']} cases where layer (2) gives the last detection of the same tag, the served "
        "time is behind it by exactly the Hobart UTC offset of that date, to the second; and release times read as served fall "
        f"between 06:00 and 19:00 local for only {S['ac_release_daytime_as_served']} of {S['ac_release_times']} animals, against "
        f"{S['ac_release_daytime_corrected']} after the correction. Times from these layers are therefore the Hobart clock "
        f"reading of the served instant, taken as UTC. Only the {S['ac_old_emitted_confirmed']} detection times that layer (2) "
        f"repeats to the second are given as exact times. The other {unconfirmed} detection times rest on the same rule "
        "without a second layer to confirm them and are marked as good to the day only (tPrecision 'date')"
        + (f" (number of them in the hour after daylight saving starts, where the rule can be one hour late: {S['ac_old_dst_gap_hour']})" if S["ac_old_dst_gap_hour"] else "")
        + f". All release records are marked the same way: {S['ac_release_local_midnight']} are served as a Hobart-local "
        "midnight, which is the owner's calendar day, and carry that day at 00:00:00Z; "
        f"{S['ac_release_utc_midnight'] + S['ac_release_with_time']} carry the corrected instant. "
        f"(2) Layer animal_tracking_acoustic_qc_detection_map, 2007-2025: {S['ac_new_rows']} rows for {S['ac_new_deployments']} "
        "tag deployments (rows with the same tag and release ids are one animal). A row gives a first and a last detection "
        "time and the set of stations (rounded by the source to 0.01 degree, about 1 km) where the deployment is listed, "
        "without saying which station heard it last and without quality flags. It is NOT a complete or quality-controlled "
        f"detection history: for {S['ac_new_ends_before_old']} animals it ends before the flag-1 detection shown from (1) "
        f"({S['ac_new_ends_before_old_30d']} of them more than 30 days before); {later_invalid} of its last detections are ones "
        f"that (1) holds and rates invalid or likely invalid; and of {S['ac_new_single_with_valid']} deployments it lists at a "
        f"single station that (1) also places, {S['ac_new_single_over_500km_from_valid']} are more than 500 km (up to "
        f"{S['ac_new_single_max_km_from_valid']} km) from the animal's newest flag-1 detection. NO animal is therefore placed "
        f"from this layer. {S['ac_new_unplaced']} deployments it lists are NOT on the globe (by year of the last detection it "
        f"lists: {unplaced_years}); {S['ac_new_unplaced_single_station']} of them are listed at a single station "
        f"({S['ac_new_unplaced_single_one_detection']} of those with a single detection). The layer also advertises one "
        f"detections file per deployment (columns 'url' and 'size', e.g. {S['ac_new_file_url_example'] or 'none seen'}); the "
        "path names no host, and the AODN file server is outside the network this build could reach, so these files were "
        "not read. If they hold the individual detections with quality flags, reading them would place the deployments "
        "listed above. "
        f"HEARD AGAIN LATER: for {S['ac_heard_later']} animals shown from (1) a later detection exists that is not used for "
        f"the position. For {S['ac_heard_later_likely']} of them the latest such detection is one that (1) holds but rates "
        f"only 'likely valid'; for {S['ac_heard_later_new_layer_only']} it is listed by layer (2) alone (after the period (1) "
        "covers, or absent from (1)), at a station layer (2) does not name and without a quality flag, so it may be a "
        "false detection. Each such record carries the field tHeardLater (epoch ms: the exact time when layer (2) gives "
        "it, else 00:00 UTC of the day of the 'likely valid' detection). The position of such a record is the newest "
        "quality-approved one this server can place, NOT the last time the animal was heard (by year of the later "
        f"detection: {later_years}). "
        + (f"{later_not_looked} later detections could not be compared with (1). " if later_not_looked else "")
        + f"{S['ac_double_attributed']} animals are left out because their newest detection is attributed to two different tags "
        "or tag deployments that carry the same transmitter id, so the source cannot say which animal was heard. "
        "LICENCE: the layers' abstracts are empty and no licence is stated on the GeoServer; its service metadata says "
        f"{licence_terms}. Each dataset's url is the MetadataURL its layer advertises (for the location and data layers, the "
        "one advertised by the map layer of the same family): a link to an ISO 19139 metadata record in XML on the AODN "
        "catalogue host, not a public web page. Those links are on another host, were not opened in this run and are given "
        "exactly as served (the one for the acoustic layers contains 'uuid==' as served and may not resolve)"
        + (f"; the capabilities of {len(md_failed)} layer(s) could not be read ({', '.join(md_failed)}), so their datasets have no url" if md_failed else "")
        + ". Dataset names: for satellite tags and seabirds, the words 'AODN GeoServer layer' followed by the layer's "
        "title, which is the layer name (the server gives no other title); for acoustic tags, the tagging project name "
        "exactly as the layer gives it."
    )
    payload = {
        "source": "imos", "sourceName": "IMOS Animal Tracking (AODN)", "kind": "telemetry", "homepage": HOMEPAGE,
        "fetchedAt": fetched_at,
        "license": (f"Not stated on the AODN GeoServer (layer abstracts are empty; service metadata: {licence_terms}). "
                    "See the AODN catalogue record of each layer."),
        "notes": notes, "datasets": datasets, "animals": animals,
    }
    write_source(payload)
    hidden = ("sat_unnamed_ids", "sat_no_evidence_ids", "sat_none_in_window_ids")
    printable = {k: (dict(v) if isinstance(v, Counter) else v) for k, v in stats.items() if k not in hidden}
    print("STATS", printable)
    for k in hidden:
        print(f"{k}:", ", ".join(sorted(stats[k])))
    print(f"responses used were fetched between {fetched_at} and {fetched_to}")
    print(f"requests {http.requests}, cache hits {http.cache_hits}, {time.time() - started:.0f} s")


if __name__ == "__main__":
    main()
