#!/usr/bin/env python3
"""Fetch every tagged animal that IMOS (Australia's Integrated Marine Observing System, Animal
Tracking Facility) exposes through the AODN GeoServer, with its newest reported position.

    python3 tools/fetch_imos.py [--workers 3] [--budget-min 25]

Output: data/src/imos.json (see tools/SOURCE_SCHEMA.md). Standard library only.
A run with an empty cache makes about 2,300 requests and takes about 20 minutes (run it in the
background); with the cache in place it takes half a minute.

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
  NT turtles       aodn_nt_sattag_hawksbill_{gps_,}location_data, aodn_nt_sattag_oliveridley_location_data
  biologging       aatams_biologging_{penguin,shearwater,snowpetrel}_data
  acoustic tags    atf_acoustic_qc_detections_{map,data}  (2007-2017, one row per detection)
                   animal_tracking_acoustic_qc_detection_map  (2007-2025, one row per tag deployment)
Layers read but not used for positions (see NOTES in main): *_profile_map / qc_ctd_profile_map
(positions interpolated to the time of a CTD profile), *_ssm_data and the qc_ssm_* columns
(state-space model), *_summary_data, *_haulout_data, *_dive_profile_data (summaries).

Every HTTP response is cached under .cache/imos/, so a run that stops at its time budget resumes
where it left off; whatever is still missing is counted in `notes`.
"""
import argparse
import calendar
import html
import re
import threading
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from common import Http, HttpError, now_iso, now_ms, write_source

OWS = "https://geoserver-123.aodn.org.au/geoserver/ows"
WMS_LAYER = "https://geoserver-123.aodn.org.au/geoserver/imos/%s/wms"
HOMEPAGE = "https://imos.org.au/"
TRACK_MAX = 40
WINDOW_LIMIT = 150000        # rows per request; a year with more is read month by month
IN_LIST_MAX = 40             # transmitter ids per acoustic request

http = Http("imos", min_interval=0.3, timeout=600, retries=4)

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
VALID_QC = (1, 2)            # Detection_QC: 1 valid, 2 likely valid, 3 likely invalid, 4 invalid (Hoenner et al. 2018)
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
    return http.get(OWS, p)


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
    raw = http.get(OWS, {"service": "WFS", "version": "1.0.0", "request": "GetCapabilities"}, as_json=False)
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
        raw = http.get(WMS_LAYER % layer, {"service": "WMS", "version": "1.3.0", "request": "GetCapabilities"}, as_json=False)
    except HttpError as e:
        print(f"  no WMS capabilities for {layer}: {e}")
        return {"abstract": "", "metadata_url": None, "fees": None, "access": None}
    x = raw.decode("utf-8", "replace")
    out = {"abstract": "", "metadata_url": None, "fees": None, "access": None}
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
def satellite_tags(now, stats):
    per_layer = {}          # layer -> device -> {"meta":..., "fix":...}
    programs = defaultdict(set)
    all_times = defaultdict(set)   # tag -> every Argos location time in any layer (to test the profile layers)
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
        out = {}
        for dev, m in meta.items():
            out[dev] = {"meta": m, "fix": reduce_fixes(fixes.get(dev, []))}
            if m.get("sattag_program"):
                programs[layer].add(m["sattag_program"])
        per_layer[layer] = out
        stats["sat_layer"][layer] = dict(c, tags=len(out))
        print(f"  {layer}: {len(out)} tags, {dict(c)}", flush=True)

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
    stats["sat_tags_total"] = len(all_devs)
    stats["sat_in_several_layers"] = sum(1 for d in all_devs if sum(d in v for v in per_layer.values()) > 1)

    animals = []
    order = [l for l, _, _ in SAT_LAYERS]
    for dev in sorted(all_devs):
        cands = [(l, per_layer[l][dev]) for l in order if dev in per_layer[l]]
        names = [given(c["meta"].get("common_name")) for _, c in cands]
        with_fix = [(l, c) for l, c in cands if c["fix"]]
        if not with_fix:
            stats["sat_no_valid_fix"] += 1
            continue
        # newest valid fix wins; on an equal time the earlier layer in SAT_LAYERS wins
        layer, chosen = max(with_fix, key=lambda lc: (lc[1]["fix"]["t"], -order.index(lc[0])))
        m = chosen["meta"]
        name = given(m.get("common_name")) or next((n for n in names if n), None)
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
        if dev in last_heard and last_heard[dev] <= now:
            gaps.append((last_heard[dev] - fix["t"]) / HOUR_MS)
    gaps.sort()
    if gaps:
        stats["sat_gap_median_h"] = round(gaps[len(gaps) // 2], 1)
        stats["sat_gap_over_week"] = sum(1 for g in gaps if g > 168)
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
        if not dated:
            stats["ac_old_no_dates"] += 1
            continue
        day = max(r["last_detection_date"] for r in (ok or dated))
        tr = sorted({r["transmitter_id"] for r in rows if r.get("transmitter_id")})
        firsts = [parse_ms(r["first_detection_date"]) for r in rows if r.get("first_detection_date")]
        info[key] = {"day": day, "has_valid": bool(ok), "transmitters": tr, "project": rows[0].get("tag_project_name"),
                     "common": given(rows[0].get("common_name")), "sex": given(rows[0].get("sex")),
                     "n": sum(r.get("no_detections") or 0 for r in ok) or None,
                     # the map layer's dates are calendar days of the stored (UTC) clock, served as local midnights
                     "first_true": wall_clock_as_utc(min(firsts)) if firsts else None,
                     "last_true_end": wall_clock_as_utc(parse_ms(day)) + DAY_MS,
                     "any_end": wall_clock_as_utc(max(parse_ms(r["last_detection_date"]) for r in dated)) + DAY_MS}
        if tr and all(SAFE_ID_RX.match(t) for t in tr):
            by_day[day].update(tr)
        else:
            stats["ac_old_unsafe_id"] += 1
    stats["ac_old_no_valid_rows"] = sum(1 for v in info.values() if not v["has_valid"])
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
        fixes, who, flagged = [], {}, set()
        for r in rows:
            served = parse_ms(r.get("detection_timestamp"))
            if served is None:
                continue
            t = wall_clock_as_utc(served)
            if r.get("Detection_QC") not in VALID_QC:
                flagged.add(t)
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
            rec = {"fix": fx, "method": "acoustic", "individual": who[(fx["t"], fx["lon"], fx["lat"])], "precision": None}
        elif v["has_valid"]:
            stats["ac_old_valid_not_found"] += 1
            continue
        else:
            # every detection of this tag is flagged likely invalid or invalid: the newest valid public record is the release
            r = rows[0]
            t = wall_clock_as_utc(rel_served) if rel_served is not None else None
            if (t is None or t > now or not good_xy(r.get("release_longitude"), r.get("release_latitude"))
                    or r.get("ReleaseDate_QC") != 1 or r.get("ReleaseLocation_QC") != 1):
                stats["ac_old_no_valid_record"] += 1
                continue
            date_only = t % DAY_MS <= 1000 or (wall_clock_as_utc(t) % DAY_MS) <= 1000   # midnight UTC or local midnight
            rec = {"fix": {"lon": r["release_longitude"], "lat": r["release_latitude"], "t": t}, "method": "release",
                   "individual": v["transmitters"][0], "precision": "date" if date_only else None}
            stats["ac_old_release_only"] += 1
        rec.update(key=key, sci=sci, common=common, sex=sex, project=v["project"] or "unnamed project",
                   transmitters=v["transmitters"], first_true=v["first_true"], last_true_end=v["last_true_end"],
                   any_end=v["any_end"], flagged=flagged, confirmed=False)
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
    old = acoustic_old(now, stats, deadline, workers)
    new = acoustic_new(now, stats)
    by_tr = defaultdict(list)
    for key, rec in old.items():
        for t in rec["transmitters"]:
            by_tr[t].append(key)
    superseded, emit_new, pending = set(), [], []

    def later_data(d, matches):
        """The newer layer knows a detection after everything the older layers hold for this tag."""
        year = iso(d["end"])[:4]
        if d["single"]:
            emit_new.append(d)
            superseded.update(matches)
            stats["ac_new_single_used"] += 1
            if matches:
                stats["ac_new_single_replaces_old"] += 1
        elif matches:
            stats["ac_new_multi_later_than_old"] += 1
            stats["ac_new_multi_later_than_old_years"][year] += 1
        else:
            stats["ac_new_multi_unplaced"] += 1
            stats["ac_new_multi_unplaced_years"][year] += 1

    for d in new:
        ok = bool(d["id"] and d["individual"] and d["start"] is not None and d["end"] is not None and d["end"] <= now
                  and (d["sci"] or d["common"]))
        d["single"] = len(d["pts"]) == 1 and good_xy(*d["pts"][0])
        if not ok:
            stats["ac_new_unusable"] += 1
            continue
        # the same tag in the older layers: same tag and release ids (the deployment id ends with them),
        # or the same transmitter id with overlapping detection periods
        matches = set()
        m = re.search(r"-(\d+)-(\d+)$", d["id"])
        id_key = (int(m.group(1)), int(m.group(2))) if m else None
        for t in d["transmitters"]:
            for key in by_tr.get(t, []):
                r = old[key]
                if key == id_key:
                    matches.add(key)
                    stats["ac_matched_by_ids"] += 1
                elif r["first_true"] is not None and r["first_true"] <= d["end"] and d["start"] <= r["last_true_end"]:
                    matches.add(key)
                    stats["ac_matched_by_time"] += 1
        if not matches:
            later_data(d, matches)
            continue
        best = max(matches, key=lambda k: old[k]["fix"]["t"])
        ta = old[best]["fix"]["t"]
        if abs(d["end"] - ta) <= 1000 and old[best]["method"] == "acoustic":
            # the same last detection in both layers: exact receiver position from the old one, time as the new one gives it
            fx = old[best]["fix"]
            fx["t"] = d["end"]
            if fx.get("track"):
                fx["track"][-1][2] = d["end"]
            old[best]["confirmed"] = True
            stats["ac_same_last_detection"] += 1
        elif d["end"] <= ta:
            stats["ac_new_ends_before_old"] += 1
        elif d["end"] > max(old[k]["any_end"] for k in matches):
            later_data(d, matches)
        elif any(abs(d["end"] - ft) <= 1000 for k in matches for ft in old[k]["flagged"]):
            stats["ac_new_last_is_flagged_in_old"] += 1
        elif all(SAFE_ID_RX.match(t) for t in d["transmitters"]):
            pending.append((d, matches))
        else:
            later_data(d, matches)

    # Is the newer layer's last detection one that the older layers hold and flag as invalid?
    lock = threading.Lock()

    def look(item):
        d, matches = item
        if time.time() > deadline:
            return "not checked (time budget)"
        try:   # served time = true UTC minus 10 or 11 hours
            rows = acoustic_window(d["end"] - 11 * HOUR_MS - 2000, d["end"] - 10 * HOUR_MS + 2000, d["transmitters"])
        except HttpError as e:
            return f"not checked (HTTP {e.status})"
        qcs = [r.get("Detection_QC") for r in rows if parse_ms(r.get("detection_timestamp")) is not None
               and abs(wall_clock_as_utc(parse_ms(r["detection_timestamp"])) - d["end"]) <= 1000]
        if not qcs:
            return "absent"
        return "valid" if any(q in VALID_QC for q in qcs) else "flagged"

    with ThreadPoolExecutor(workers) as ex:
        results = list(ex.map(look, pending))
    for (d, matches), res in zip(pending, results):
        stats["ac_new_lookup"][res] += 1
        if res == "flagged":
            stats["ac_new_last_is_flagged_in_old"] += 1
        elif res == "valid":
            stats["ac_new_last_valid_elsewhere"] += 1
        else:
            later_data(d, matches)

    # Two different tags can carry the same transmitter id; the layers then attribute one and the same
    # detection to both animals. The source cannot say which animal was heard, so neither is placed by it.
    heard = defaultdict(set)     # (transmitter id, second) -> animals whose newest detection that is
    for key, r in old.items():
        if key not in superseded and r["method"] == "acoustic":
            for t in r["transmitters"]:
                heard[(t, r["fix"]["t"] // 1000)].add(("old", key))
    for d in emit_new:
        for t in d["transmitters"]:
            heard[(t, d["end"] // 1000)].add(("new", d["id"]))
    shared = set().union(*[v for v in heard.values() if len(v) > 1]) if heard else set()
    stats["ac_double_attributed"] = len(shared)
    emit_new = [d for d in emit_new if ("new", d["id"]) not in shared]
    stats["ac_new_single_shown"] = len(emit_new)

    animals, projects = [], {}
    for key, r in sorted(old.items(), key=lambda kv: str(kv[0])):
        if key in superseded:
            stats["ac_old_superseded"] += 1
            continue
        if ("old", key) in shared:
            continue
        ds = "atf_acoustic_qc_detections/" + slug(r["project"])
        projects.setdefault(ds, (r["project"], "old"))
        uid = f"{r['individual']}-{key[0]}-{key[1]}"
        animals.append(animal(ds, r["individual"], uid, r["fix"], r["method"], sci=r["sci"], common=r["common"], sex=r["sex"],
                              tPrecision=r["precision"]))
        stats["ac_old_emitted"][r["method"]] += 1
        if r["method"] == "acoustic":
            stats["ac_old_emitted_confirmed"] += r["confirmed"]
            # a stored clock reading inside the hour that daylight saving skips cannot be told from the next hour
            loc = datetime.fromtimestamp(r["fix"]["t"] // 1000, timezone.utc)
            if not r["confirmed"] and loc.month == 10 and loc.weekday() == 6 and loc.day <= 7 and loc.hour == 3:
                stats["ac_old_dst_gap_hour"] += 1
    for d in sorted(emit_new, key=lambda d: d["id"]):
        ds = "animal_tracking_acoustic_qc_detection/" + slug(d["project"])
        projects.setdefault(ds, (d["project"], "new"))
        lon, lat = d["pts"][0]
        fix = {"lon": lon, "lat": lat, "t": d["end"], "tFirst": d["start"]}
        animals.append(animal(ds, d["individual"], d["id"], fix, "acoustic", sci=d["sci"], common=d["common"]))
    return animals, projects


# --- main -----------------------------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=3, help="concurrent requests for the acoustic day windows (max 4)")
    ap.add_argument("--budget-min", type=float, default=25, help="stop asking for acoustic day windows after this many minutes")
    args = ap.parse_args()
    workers = max(1, min(4, args.workers))
    started = time.time()
    deadline = started + args.budget_min * 60
    fetched_at, now = now_iso(), now_ms()
    stats = defaultdict(int)
    for k in ("sat_layer", "nt_layer", "bio", "bio_nominal"):
        stats[k] = {}
    for k in ("sat_by_layer", "sat_chosen_among_layers", "sat_not_animal_names", "nt_by_layer", "ac_old_in_map_day",
              "ac_old_emitted", "ac_new_multi_unplaced_years", "ac_new_multi_later_than_old_years", "ac_new_lookup"):
        stats[k] = Counter()
    stats["sat_unnamed_ids"] = []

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
            project, which = ac_projects[ds]
            layer = ACOUSTIC_MAP if which == "old" else ACOUSTIC_NEW
            m = md(layer)
            abstracts_seen.add(m["abstract"] or "")
            aliases = [f"imos:{layer}", "imos:IMOS_ATF_AD"] + ([f"imos:{ACOUSTIC_DATA}"] if which == "old" else [])
            datasets[ds] = {"name": project, "url": m["metadata_url"], "license": None, "citation": None, "aliases": aliases}
    wms_terms = sorted({(m["fees"], m["access"]) for m in md_cache.values() if m["fees"] or m["access"]})
    stats["abstracts_all_empty"] = abstracts_seen <= {""}

    ids = Counter(a["id"] for a in animals)
    dup = [i for i, k in ids.items() if k > 1]
    if dup:
        raise SystemExit(f"duplicate ids, e.g. {dup[:5]}")

    S = stats
    sl = S["sat_layer"]
    sat_rows = sum(v["rows"] for v in sl.values())
    sat_rej = sum(v.get("rejected by the speed filter (v_mask > 0)", 0) for v in sl.values())
    sat_unev = sum(v.get("not evaluated by the speed filter (v_mask -1 or empty)", 0) for v in sl.values())
    sat_z = sum(v.get("Argos class Z (location_quality -9)", 0) for v in sl.values())
    sat_bad = sum(v.get("no usable coordinates (missing, out of range or 0,0)", 0) + v.get("no time or a time in the future", 0)
                  + v.get("rows without a device id", 0) for v in sl.values())
    fetch = S.get("ac_old_fetch", {})
    skipped = fetch.get("skipped for the time budget", 0)
    failed = sum(v for k, v in fetch.items() if k.startswith("failed"))
    unchecked = sum(v for k, v in S["ac_new_lookup"].items() if k.startswith("not checked"))
    unplaced_years = ", ".join(f"{y}: {k}" for y, k in sorted(S["ac_new_multi_unplaced_years"].items()))
    later_years = ", ".join(f"{y}: {k}" for y, k in sorted(S["ac_new_multi_later_than_old_years"].items()))
    bio = S["bio"]
    n_birds = len(birds)
    old_shown = sum(S["ac_old_emitted"].values())
    not_read = S["ac_old_window_empty"] + S["ac_old_valid_not_found"] + S["ac_old_unsafe_id"] + S["ac_old_no_dates"]
    quote = lambda v: f"'{v}'" if v else "left empty"
    licence_terms = f"WFS Fees {quote(fees)}, AccessConstraints {quote(access)}"
    if wms_terms:
        licence_terms += "; WMS " + "; ".join(f"Fees {quote(f)}, AccessConstraints {quote(a)}" for f, a in wms_terms)
    notes = (
        f"Source: WFS layers of the AODN GeoServer (geoserver-123.aodn.org.au, workspace imos), read on {fetched_at[:10]}. "
        f"{len(animals)} animals: {len(sat)} satellite-tagged seals and turtles, {len(nt)} Northern Territory turtles, "
        f"{n_birds} seabirds and {len(ac)} acoustically tagged animals. "
        "SATELLITE TAGS: the layers aatams_sattag_dm_location_data, _qc_dm_location_data and _qc_nrt_location_data hold "
        f"{sat_rows} Argos locations of {S['sat_tags_total']} tags ({S['sat_in_several_layers']} tags are in more than one of them). "
        "Each tag is one animal. Its position is the newest valid location in any of the three layers; when two layers give the "
        "same newest time the order qc_dm, dm, qc_nrt decides, and the dataset shown is the layer that supplied the position. "
        "A location counts as valid when the data owner's speed filter passed it (v_mask = 0) and it is not Argos class Z. "
        f"Not used as fixes: {sat_rej} locations the filter rejected (v_mask > 0), {sat_unev} it did not evaluate (v_mask -1 or "
        "empty; this includes the very last transmission of nearly every tag, so the position shown is the last filter-approved "
        f"one: median {S['sat_gap_median_h']} hours before the tag's last location of any kind, and more than a week before it "
        f"for {S['sat_gap_over_week']} animals), {sat_z} of class Z and {sat_bad} without a tag id, usable coordinates or time. "
        f"For {S['sat_ambiguous_newest']} animals the newest approved time carries two different positions of the same Argos "
        "class; that time was skipped and the next older unambiguous one is shown. n counts distinct valid locations in the "
        "layer used; tFirst is the earliest valid location in any of the three layers. These layers give the species only as a "
        "common name, so the scientific name is empty in this file. "
        f"Left out: {S['sat_unnamed']} tags for which no IMOS layer gives a species name (the source does not say they were on "
        f"an animal; one has 'test' in its id); {S['sat_not_animal']} tags labelled "
        f"{', '.join(sorted(S['sat_not_animal_names'])) or 'as non-animal platforms'}; {S['sat_test_tags']} named tags whose id "
        "contains 'test'; "
        + (f"{S['sat_no_valid_fix']} tags without a valid location; " if S["sat_no_valid_fix"] else "")
        + f"and {S['sat_profile_only']} tags that exist only in the CTD-profile layers (aatams_sattag_nrt_profile_map, "
        "_dm_profile_map, _qc_ctd_profile_map), whose positions are given for the time of a dive profile and are not reported "
        f"fixes (of {S['profiles_on_located_tags']} profiles of tags that also have Argos locations, only "
        f"{S['profiles_at_a_location_time']} share their time with one). The state-space-model columns (qc_ssm_lat/lon) and the "
        "*_ssm_data, *_summary_data, *_haulout_data and *_dive_profile_data layers are modelled or summarised and were not used. "
        "NT TURTLES: hawksbill tags have a Fastloc GPS layer and an Argos layer; the newer valid fix of the two is shown and "
        "the method says which; same validity rule. "
        f"SEABIRDS: {bio.get('aatams_biologging_penguin_data', {}).get('animals', 0)} penguins (Argos; the layer has no species "
        "column at all, so only the layer's own word 'penguin' is given), "
        f"{bio.get('aatams_biologging_shearwater_data', {}).get('animals', 0)} short-tailed shearwaters and "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('animals', 0)} snow petrels (these two layers do not say how "
        "positions were obtained, so the method is 'unknown'; "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('animals whose rows give no name', 0)} snow petrels have no name "
        "in their own rows and carry only the layer's name; "
        f"{bio.get('aatams_biologging_snowpetrel_data', {}).get('longitudes above 180 rewritten as west longitudes', 0)} snow petrel "
        "longitudes written as 180-360 were rewritten as west longitudes). In the shearwater layer "
        f"{bio.get('aatams_biologging_shearwater_data', {}).get('nominal colony position', 0)} records sit on one identical round "
        f"position (lon, lat) {', '.join(str(x) for x in S['bio_nominal'].get('aatams_biologging_shearwater_data', []))} at the start and end of trips; that is a nominal "
        "colony position, not a tag position, and was skipped. "
        "ACOUSTIC TAGS (the position is the receiver station that heard the tag). "
        f"(1) Layers atf_acoustic_qc_detections_map and _data, detections 2007-2017: {S['ac_old_animals']} tagged animals "
        f"({S['ac_old_dual']} carry a dual-sensor tag with two transmitter ids and are counted once, under the id heard last). "
        "The day of each animal's last detection was read from the map layer and that day's detections from the "
        "49.6-million-row data layer; the newest detection with Detection_QC 1 or 2 (valid or likely valid, as this quality "
        "control was published by Hoenner et al. 2018; the layer itself does not define the codes) gives the receiver's full "
        f"coordinates and the time; n is the number of such detections. {S['ac_old_emitted']['release']} animals whose detections "
        "are all flagged 3 or 4 are shown at their release position and time instead (method 'release'). "
        f"Not placed: {S['ac_old_no_valid_record']} with no valid detection and no valid release record and {not_read} whose "
        "newest valid detection could not be determined"
        + (f" ({skipped} day requests were skipped for the time budget and {failed} failed; re-running the fetcher continues)" if skipped or failed else "")
        + ". TIME CORRECTION (times from these two layers are NOT copied as served): the layers serve every timestamp 10 or 11 "
        "hours too early, as if UTC clock readings stored without a zone were read by the server as Hobart local time. "
        f"Evidence: in {S['ac_same_last_detection']} cases where layer (2) gives the last detection of the same tag, the served "
        "time is behind it by exactly the Hobart UTC offset of that date, to the second; and release times read as served fall "
        f"between 06:00 and 19:00 local for only {S['ac_release_daytime_as_served']} of {S['ac_release_times']} animals, against "
        f"{S['ac_release_daytime_corrected']} after the correction. Times from these layers are therefore given as the Hobart "
        f"clock reading of the served instant, taken as UTC. {S['ac_old_emitted_confirmed']} of the {S['ac_old_emitted']['acoustic']} "
        "detection times shown from (1) are confirmed this way by layer (2); the others and the release times rest on the same "
        "rule without a second layer to confirm them"
        + (f" (for {S['ac_old_dst_gap_hour']} of them the time falls in the hour after daylight saving starts, where the rule can be one hour late)" if S["ac_old_dst_gap_hour"] else "")
        + f". (2) Layer animal_tracking_acoustic_qc_detection_map, 2007-2025: {S['ac_new_rows']} rows for {S['ac_new_deployments']} "
        "tag deployments (rows with the same tag and release ids are one animal), each with the exact time of its last "
        "detection but only the set of stations (rounded by the source to 0.01 degree, about 1 km) where it was ever heard, "
        "without saying which station heard it last and without quality flags. "
        f"{S['ac_new_single_used']} deployments heard at a single station can be placed there at that time "
        f"({S['ac_new_single_replaces_old']} of them replace an older position of the same tag from (1)). "
        f"{S['ac_new_multi_unplaced']} deployments heard at several stations and absent from (1) cannot be placed from this server "
        f"and are NOT on the globe (by year of last detection: {unplaced_years}). For {S['ac_new_multi_later_than_old']} "
        f"deployments whose animal is placed from (1), this layer records a later detection at an unstated station (by year: "
        f"{later_years}), so that position is the newest one the server can place, not the last detection. "
        f"For {S['ac_new_last_is_flagged_in_old']} tags the later detection in (2) is one that (1) flags as invalid, and the "
        "position from (1) was kept"
        + (f"; {unchecked} such look-ups could not be made" if unchecked else "")
        + f". {S['ac_double_attributed']} animals are left out because their newest detection is attributed to two different tags "
        "that carry the same transmitter id, so the source cannot say which animal was heard. "
        f"Acoustic animals shown: {old_shown} from (1), {S['ac_new_single_shown']} from (2). "
        "LICENCE: the layers' abstracts are empty and no licence is stated on the GeoServer; its service metadata says "
        f"{licence_terms}. Each dataset links to the catalogue record its layer advertises (for the location and data layers, "
        "the one advertised by the map layer of the same family); those links are on another host, were not opened in this run "
        "and are given exactly as served. Dataset names are the GeoServer layer titles (satellite tags, seabirds) or the "
        "tagging project names (acoustic) exactly as the layers give them."
    )
    payload = {
        "source": "imos", "sourceName": "IMOS Animal Tracking (AODN)", "kind": "telemetry", "homepage": HOMEPAGE,
        "fetchedAt": fetched_at,
        "license": (f"Not stated on the AODN GeoServer (layer abstracts are empty; service metadata: {licence_terms}). "
                    "See the AODN catalogue record of each layer."),
        "notes": notes, "datasets": datasets, "animals": animals,
    }
    write_source(payload)
    printable = {k: (dict(v) if isinstance(v, Counter) else v) for k, v in stats.items() if k != "sat_unnamed_ids"}
    print("STATS", printable)
    print("unnamed tags left out:", ", ".join(sorted(stats["sat_unnamed_ids"])))
    print(f"requests {http.requests}, cache hits {http.cache_hits}, {time.time() - started:.0f} s")


if __name__ == "__main__":
    main()
