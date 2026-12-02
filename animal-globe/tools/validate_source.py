"""Validate a per-source file against tools/SOURCE_SCHEMA.md.

    python3 tools/validate_source.py data/src/<key>.json

Exit status 0 means no contract errors. Warnings are printed but do not fail.
"""
import json
import math
import sys
from datetime import datetime, timezone

METHODS = {"gps", "argos", "geolocator", "acoustic", "radio", "satellite", "release", "sighting", "other", "unknown"}
KINDS = {"telemetry", "sighting"}
MAX_TRACK = 40
MIN_T = -631152000000  # 1950-01-01


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _opt_str(v):
    return v is None or (isinstance(v, str) and v.strip() != "")


def validate(p):
    errors, warnings = [], []
    E, W = errors.append, warnings.append
    if not isinstance(p, dict):
        return ["top level must be an object"], [], {}
    for k in ("source", "sourceName", "kind", "homepage", "fetchedAt", "license", "notes"):
        if not isinstance(p.get(k), str) or not p[k].strip():
            E(f"top-level '{k}' must be a non-empty string")
    if p.get("kind") not in KINDS:
        E(f"kind must be one of {sorted(KINDS)}")
    fetched_ms = None
    try:
        fetched_ms = int(datetime.strptime(p.get("fetchedAt", ""), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp() * 1000)
    except Exception:
        E("fetchedAt must look like 2026-12-01T20:15:00Z (UTC)")
    datasets = p.get("datasets")
    if not isinstance(datasets, dict):
        E("datasets must be an object keyed by dataset id")
        datasets = {}
    for did, d in datasets.items():
        if not isinstance(d, dict) or not isinstance(d.get("name"), str) or not d["name"].strip():
            E(f"dataset {did}: needs a non-empty 'name'")
            continue
        for k in ("url", "license", "citation"):
            if not _opt_str(d.get(k)):
                E(f"dataset {did}: '{k}' must be a non-empty string or null")
        al = d.get("aliases", [])
        if not isinstance(al, list) or any(not isinstance(a, str) or not a for a in al):
            E(f"dataset {did}: 'aliases' must be a list of non-empty strings")
    animals = p.get("animals")
    if not isinstance(animals, list):
        E("animals must be a list")
        animals = []
    src = p.get("source", "")
    seen_ids, seen_pairs, dup_pairs = set(), set(), 0
    used_ds, no_sci, with_track, with_acc, methods = set(), 0, 0, 0, {}
    tmin, tmax = None, None
    for i, a in enumerate(animals):
        if len(errors) > 200:
            E("too many errors; stopping")
            break
        tag = f"animals[{i}]"
        if not isinstance(a, dict):
            E(f"{tag}: must be an object")
            continue
        aid = a.get("id")
        if not isinstance(aid, str) or not aid.startswith(src + ":"):
            E(f"{tag}: id must be a string starting with '{src}:'")
        elif aid in seen_ids:
            E(f"{tag}: duplicate id {aid}")
        seen_ids.add(aid)
        tag = f"{tag} ({aid})"
        ds = a.get("dataset")
        if ds not in datasets:
            E(f"{tag}: dataset {ds!r} is not a key of datasets")
        used_ds.add(ds)
        ind = a.get("individual")
        if not isinstance(ind, str) or not ind.strip():
            E(f"{tag}: individual must be a non-empty string")
        pair = (ds, ind)
        if pair in seen_pairs:
            dup_pairs += 1
        seen_pairs.add(pair)
        if not _opt_str(a.get("sci")):
            E(f"{tag}: sci must be a non-empty string or null")
        if a.get("sci") is None:
            no_sci += 1
        lat, lon, t = a.get("lat"), a.get("lon"), a.get("t")
        if not _num(lat) or not -90 <= lat <= 90:
            E(f"{tag}: lat {lat!r} out of range")
        if not _num(lon) or not -180 <= lon <= 180:
            E(f"{tag}: lon {lon!r} out of range")
        if _num(lat) and _num(lon) and abs(lat) < 1e-9 and abs(lon) < 1e-9:
            E(f"{tag}: position is exactly 0,0 (a placeholder, not a fix)")
        if not isinstance(t, int) or isinstance(t, bool):
            E(f"{tag}: t must be integer epoch milliseconds")
        else:
            if t < MIN_T:
                E(f"{tag}: t {t} is before 1950")
            if fetched_ms is not None and t > fetched_ms + 86400000:
                E(f"{tag}: t {t} is in the future relative to fetchedAt")
            tmin = t if tmin is None else min(tmin, t)
            tmax = t if tmax is None else max(tmax, t)
        m = a.get("method")
        if m not in METHODS:
            E(f"{tag}: method {m!r} not in {sorted(METHODS)}")
        methods[m] = methods.get(m, 0) + 1
        acc = a.get("accM")
        if acc is not None and (not _num(acc) or acc <= 0):
            E(f"{tag}: accM must be a positive number of metres or null")
        if acc is not None:
            with_acc += 1
        if a.get("tPrecision", "datetime") not in ("datetime", "date"):
            E(f"{tag}: tPrecision must be 'datetime' or 'date'")
        tf = a.get("tFirst")
        if tf is not None and (not isinstance(tf, int) or (isinstance(t, int) and tf > t)):
            E(f"{tag}: tFirst must be integer epoch ms and not after t")
        th = a.get("tHeardLater")
        if th is not None and (not isinstance(th, int) or isinstance(th, bool) or (isinstance(t, int) and th <= t)
                               or (fetched_ms is not None and th > fetched_ms + 86400000)):
            E(f"{tag}: tHeardLater must be integer epoch ms after t and not in the future")
        n = a.get("n")
        if n is not None and (not isinstance(n, int) or n < 1):
            E(f"{tag}: n must be a positive integer or absent")
        for k in ("common", "taxonRank", "sex", "lifeStage", "url"):
            if not _opt_str(a.get(k)):
                E(f"{tag}: '{k}' must be a non-empty string or null/absent")
        tr = a.get("track")
        if tr is not None:
            with_track += 1
            if not isinstance(tr, list) or not 1 <= len(tr) <= MAX_TRACK:
                E(f"{tag}: track must have 1..{MAX_TRACK} points")
            else:
                prev, ok = None, True
                for pt in tr:
                    if (not isinstance(pt, list) or len(pt) != 3 or not _num(pt[0]) or not _num(pt[1]) or not isinstance(pt[2], int)
                            or not -180 <= pt[0] <= 180 or not -90 <= pt[1] <= 90):
                        E(f"{tag}: track points must be [lon, lat, tMs] in range")
                        ok = False
                        break
                    if prev is not None and pt[2] < prev:
                        E(f"{tag}: track must be ordered oldest to newest")
                        ok = False
                        break
                    prev = pt[2]
                if ok and _num(lat) and _num(lon) and (tr[-1][0] != lon or tr[-1][1] != lat or tr[-1][2] != t):
                    E(f"{tag}: last track point must equal the animal's lon/lat/t")
    unused = sorted(set(datasets) - used_ds)
    if unused:
        W(f"{len(unused)} datasets have no animals, e.g. {unused[:5]}")
    if dup_pairs:
        W(f"{dup_pairs} animals repeat a (dataset, individual) pair")
    if animals and no_sci / len(animals) > 0.05:
        W(f"{no_sci} of {len(animals)} animals have no scientific name")
    iso = lambda ms: None if ms is None else datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stats = {
        "source": src, "animals": len(animals), "datasets": len(datasets),
        "distinctSci": len({a.get("sci") for a in animals if isinstance(a, dict) and a.get("sci")}),
        "withTrack": with_track, "withAccM": with_acc, "noSci": no_sci, "methods": methods,
        "oldestFix": iso(tmin), "newestFix": iso(tmax),
    }
    return errors, warnings, stats


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    with open(sys.argv[1], encoding="utf-8") as f:
        errs, warns, st = validate(json.load(f))
    for w in warns:
        print("warning:", w)
    for e in errs:
        print("ERROR:", e)
    print(json.dumps(st, indent=1))
    print("RESULT:", "FAIL (%d errors)" % len(errs) if errs else "PASS")
    sys.exit(1 if errs else 0)
