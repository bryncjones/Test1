"""Merge the per-source files in data/src/ into the compact files the page loads.

    python3 tools/build.py                          # every source file in data/src/
    python3 tools/build.py --sources movebank,obis  # only these

Reads   data/src/<key>.json      one per platform (see SOURCE_SCHEMA.md)
        data/src/_taxa.json      optional: names resolved by tools/enrich_taxa.py
        data/gbif-density.json   optional: the density overlay's description
Writes  data/index.json          sources, taxa, totals
        data/animals.<key>.json  one columnar file per platform
        data/tracks/<key>.<n>.json  recent tracks, 1000 animals per file, loaded on demand

Nothing is fetched here and nothing is invented: this only reshapes, de-duplicates and joins.
"""
import json
import math
import pathlib
import shutil
import sys
from collections import Counter, defaultdict

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import ROOT, SRC_DIR, now_iso  # noqa: E402
from validate_source import METHODS, validate  # noqa: E402

DATA = ROOT / "data"
CHUNK = 1000
# When the same individual is published on two platforms, the copy with the newest fix wins;
# on a tie the platform that is closer to the data owner wins (earlier in this list).
PRIORITY = ["movebank", "imos", "otn", "obis", "gbif", "inat"]
# Platforms the data owners publish to directly. OBIS and GBIF are aggregators that carry copies of their datasets,
# often thinned, and without the checks the originating platform applies (IMOS's on-animal window and detection QC,
# for example). When both hold the same animal, the originating platform's record is used even if the copy is newer.
ORIGIN = {"movebank", "imos", "otn"}
METHOD_LIST = ["gps", "argos", "geolocator", "acoustic", "radio", "satellite", "release", "sighting", "other", "unknown"]
# Groups are taxonomic (see tools/enrich_taxa.py, rule 3). They say nothing about where an animal lives.
GROUPS = ["bird", "marine-mammal", "bat", "mammal", "shark-ray", "fish", "sea-turtle", "reptile", "amphibian",
          "insect-arachnid", "invertebrate", "other"]
assert set(METHOD_LIST) == METHODS


def taxon_key(a):
    """The key used in _taxa.json: the scientific name as given, else 'common:<name>', else None."""
    if a.get("sci"):
        return a["sci"]
    if a.get("common"):
        return "common:" + a["common"]
    return None


def tidy_case(name):
    """'sockeye salmon' -> 'Sockeye Salmon'. Platforms differ in how they capitalise common names; nothing is lowered."""
    if not name:
        return name
    small = {"of", "and", "the", "in", "on", "de", "la", "du", "van", "von"}
    words = " ".join(name.split()).split(" ")
    return " ".join(w if (i and w in small) else w[:1].upper() + w[1:] for i, w in enumerate(words))


def norm_alias(s):
    return " ".join(s.strip().lower().split())


class UnionFind:
    def __init__(self):
        self.p = {}

    def find(self, x):
        self.p.setdefault(x, x)
        while self.p[x] != x:
            self.p[x] = self.p[self.p[x]]
            x = self.p[x]
        return x

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.p[ra] = rb


def load_sources(only=None):
    out = []
    for path in sorted(SRC_DIR.glob("*.json")):
        if path.name.startswith("_") or (only and path.stem not in only):
            continue
        p = json.loads(path.read_text(encoding="utf-8"))
        errors, _, stats = validate(p)
        if errors:
            raise SystemExit(f"{path.name}: {len(errors)} contract errors, e.g. {errors[:3]}. Fix the fetcher first.")
        print(f"loaded {path.name}: {stats['animals']} animals, {stats['datasets']} datasets")
        out.append(p)
    order = {k: i for i, k in enumerate(PRIORITY)}
    out.sort(key=lambda p: order.get(p["source"], 99))
    return out


def binomial(name):
    """'Phoca largha Pallas, 1811' -> 'phoca largha': the first two words, so an author citation does not hide a match."""
    return " ".join((name or "").lower().split()[:2])


def km_between(a, b):
    """Great-circle distance in km between two records (haversine, mean Earth radius 6371.0088 km)."""
    la1, lo1, la2, lo2 = map(math.radians, (a["lat"], a["lon"], b["lat"], b["lon"]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 2 * 6371.0088 * math.asin(min(1.0, math.sqrt(h)))


def ident_of(a):
    """The animal's identifier for matching across platforms: case and outer spaces ignored, and a Darwin Core
    catalogue URN ('urn:catalog:otn:DAL:GBT:GBT-1234') reduced to its last part ('gbt-1234')."""
    s = a["individual"].strip().casefold()
    return s.rsplit(":", 1)[1] if s.startswith("urn:catalog:") and ":" in s[12:] else s


def dedupe(sources):
    """Drop copies of the same tagged individual published on more than one platform.

    Rule 1. Two datasets on different platforms are the same dataset when they share an alias (a DOI, a Movebank
            study id, a network collection code, with or without its node prefix) or carry the same title. Inside one such dataset, two records are
            the same animal when their owner-given identifiers are equal, ignoring case and surrounding spaces.
    Rule 2. Whatever the dataset, two records on different platforms are the same animal when the identifier, the
            species and the position (to 4 decimals, about 11 m) are all equal; or when the identifier (six
            characters or more) and the species are equal and the two positions lie within 500 km. The second form
            catches a study whose copies carry different titles and no shared code; the distance guards against two
            unrelated animals that happen to share a tag code.
    Rule 3. Inside one platform, two records in different datasets are the same record when the identifier, the
            species, the position and the time of the fix are all equal (a dataset registered twice, or a project
            copy next to a network copy). The first is kept.
    For rules 1 and 2 the record from an originating platform (ORIGIN) is kept over an aggregator's copy, whatever
    their dates; among records of the same kind the newest fix is kept, then the platform closer to the data owner
    (PRIORITY). When a dropped copy is newer than the record kept, its time and platform are returned in `later`
    so the page can say that a later record exists and is not used. Sightings are never merged.
    When the copy that is kept has no species name and a dropped copy has one, the name is carried over.
    Returns (set of (source, index) to drop, {(source, index): [other platforms]}, pair counts,
             {(source, index): (platform, sci, common)} names carried over, {(source, index): (t ms, platform)} later).
    """
    order = {k: i for i, k in enumerate(PRIORITY)}
    rank = lambda m: (0 if m[0] in ORIGIN else 1, -m[2], order.get(m[0], 99))
    later = {}
    animals_of = {p["source"]: p["animals"] for p in sources}
    borrowed = {}
    tele = [p for p in sources if p["kind"] == "telemetry"]
    uf = UnionFind()
    for p in tele:
        for did, d in p["datasets"].items():
            node = ("ds", p["source"], did)
            uf.find(node)
            for al in d.get("aliases", []):
                al = norm_alias(al)
                uf.union(node, ("alias", al))
                if al.startswith("otn:") and "." in al:      # "otn:NEP.TOPPWS" (node.collection) is collection "otn:TOPPWS"
                    uf.union(node, ("alias", "otn:" + al.rsplit(".", 1)[1]))
            uf.union(node, ("title", norm_alias(d["name"])))
    drop, also, pairs = set(), defaultdict(list), Counter()

    def settle(groups, rule):
        for members in groups.values():
            members = [m for m in members if (m[0], m[1]) not in drop]
            if len({m[0] for m in members}) < 2:
                continue
            keep = min(members, key=rank)
            kept = animals_of[keep[0]][keep[1]]
            for m in members:
                if m[0] == keep[0]:
                    continue
                drop.add((m[0], m[1]))
                also[(keep[0], keep[1])].append(m[0])
                pairs[f"{m[0]} copy of {keep[0]} ({rule})"] += 1
                other = animals_of[m[0]][m[1]]
                if m[2] > keep[2] and m[2] > later.get((keep[0], keep[1]), (0, None))[0]:
                    later[(keep[0], keep[1])] = (m[2], m[0])
                if not kept.get("sci") and other.get("sci") and (keep[0], keep[1]) not in borrowed:
                    borrowed[(keep[0], keep[1])] = (m[0], other["sci"], other.get("common"))

    by_dataset, by_place = defaultdict(list), defaultdict(list)
    for p in tele:
        for i, a in enumerate(p["animals"]):
            ident = ident_of(a)
            by_dataset[(uf.find(("ds", p["source"], a["dataset"])), ident)].append((p["source"], i, a["t"]))
            if a.get("sci"):
                by_place[(ident, binomial(a["sci"]), round(a["lat"], 4), round(a["lon"], 4))].append((p["source"], i, a["t"]))
    settle(by_dataset, "same dataset and ID")
    settle(by_place, "same ID, species and position")
    by_name = defaultdict(list)
    for p in tele:
        for i, a in enumerate(p["animals"]):
            if (p["source"], i) not in drop and a.get("sci") and len(ident_of(a)) >= 6:
                by_name[(ident_of(a), binomial(a["sci"]))].append((p["source"], i, a["t"]))
    near = {}
    for key, members in by_name.items():
        if len({m[0] for m in members}) < 2:
            continue
        keep = min(members, key=rank)
        k = animals_of[keep[0]][keep[1]]
        close = [m for m in members if m is keep or km_between(k, animals_of[m[0]][m[1]]) <= 500]
        if len({m[0] for m in close}) > 1:
            near[key] = close
    settle(near, "same ID and species, within 500 km")
    for p in tele:                                   # rule 3
        seen = {}
        for i, a in enumerate(p["animals"]):
            if (p["source"], i) in drop or not a.get("sci"):
                continue
            key = (ident_of(a), binomial(a["sci"]), round(a["lat"], 4), round(a["lon"], 4), a["t"])
            if key in seen and seen[key] != a["dataset"]:
                drop.add((p["source"], i))
                pairs[f"{p['source']} record listed in two {p['source']} datasets"] += 1
            else:
                seen.setdefault(key, a["dataset"])
    return drop, also, pairs, borrowed, later


def main():
    only = None
    if "--sources" in sys.argv:
        only = set(sys.argv[sys.argv.index("--sources") + 1].split(","))
    sources = load_sources(only)
    if not sources:
        raise SystemExit("no source files in data/src/")
    taxa_path = SRC_DIR / "_taxa.json"
    resolved = json.loads(taxa_path.read_text(encoding="utf-8")).get("taxa", {}) if taxa_path.exists() else {}
    if not resolved:
        print("note: data/src/_taxa.json is missing, so common names, groups and Red List status will be blank")

    drop, also, pairs, borrowed, later = dedupe(sources)

    # Common names the platforms themselves supplied, used only when the resolver has none.
    source_common = defaultdict(Counter)
    for p in sources:
        for a in p["animals"]:
            k = taxon_key(a)
            if k and a.get("common"):
                source_common[k][a["common"]] += 1

    taxa, taxon_index = [], {}

    def taxon_id(a):
        """Index of this animal's taxon. Names that resolve to the same GBIF taxon share one entry,
        so "Larus fuscus" from one platform and "Larus fuscus Linnaeus, 1758" from another count as one species."""
        k = taxon_key(a)
        if k is None:
            k = "\u0000unknown"
        r = resolved.get(k, {})
        ident = ("gbif", r["gbifKey"]) if r.get("gbifKey") and r.get("sci") else ("name", k)
        given = None if k.startswith("common:") or k == "\u0000unknown" else k
        if ident in taxon_index:
            t = taxa[taxon_index[ident]]
            if given and given != t["sci"] and given not in t["aka"] and len(t["aka"]) < 8:
                t["aka"].append(given)       # other spellings the platforms use, so search can find them
            if not t["common"] and source_common.get(k):
                t["common"] = tidy_case(source_common[k].most_common(1)[0][0])
            return taxon_index[ident]
        common = tidy_case(r.get("common") or (source_common[k].most_common(1)[0][0] if source_common.get(k) else None))
        group = r.get("group") if r.get("group") in GROUPS else "other"
        sci = r.get("sci") or given              # accepted name when resolved, else the name as given
        taxa.append({
            "sci": sci,
            "aka": [given] if given and given != sci else [],
            "common": common,
            "g": GROUPS.index(group),
            "cls": r.get("class"), "ord": r.get("order"), "fam": r.get("family"),
            "rank": r.get("rank"), "iucn": r.get("iucn"), "key": r.get("gbifKey"),
            "match": r.get("match"),
        })
        taxon_index[ident] = len(taxa) - 1
        return taxon_index[ident]

    def named_differently(a, t):
        """The platform's own name for this animal, when it is more than the shown name plus an author citation."""
        given, sci = a.get("sci"), t["sci"]
        if not given or not sci or given == sci:
            return None
        if given.lower().startswith(sci.lower() + " "):   # "Larus fuscus Linnaeus, 1758": same name with its author
            return None
        return given

    tracks_dir = DATA / "tracks"
    if tracks_dir.exists():
        shutil.rmtree(tracks_dir)
    tracks_dir.mkdir(parents=True)
    for old in DATA.glob("animals.*.json"):
        old.unlink()

    index_sources, totals = [], Counter()
    for p in sources:
        key = p["source"]
        ds_ids, ds_index = [], {}
        cols = {c: [] for c in ("ds", "tx", "name", "lat", "lon", "t", "t0", "n", "m", "acc", "tp")}
        sparse = {c: {} for c in ("url", "also", "credit", "sex", "stage", "as", "nameFrom", "asCommon", "later")}
        tracks, dropped_dupe, dropped_kingdom = {}, 0, 0
        for i, a in enumerate(p["animals"]):
            if (key, i) in drop:
                dropped_dupe += 1
                continue
            name_from = None
            if (key, i) in borrowed:      # this copy has no species name; the same animal's copy elsewhere has one
                name_from, sci, common = borrowed[(key, i)]
                a = {**a, "sci": sci, **({"common": common} if common else {})}
            r = resolved.get(taxon_key(a) or "", {})
            if r.get("kingdom") and r["kingdom"] != "Animalia":
                dropped_kingdom += 1  # the resolver says this name is not an animal
                continue
            if a["dataset"] not in ds_index:
                ds_index[a["dataset"]] = len(ds_ids)
                ds_ids.append(a["dataset"])
            j = len(cols["name"])
            cols["ds"].append(ds_index[a["dataset"]])
            tx = taxon_id(a)
            cols["tx"].append(tx)
            if named_differently(a, taxa[tx]):
                sparse["as"][j] = a["sci"]
            # A later record that is not used: the platform's own (tHeardLater) or a newer copy on an aggregator.
            cands = [(a["tHeardLater"], key)] if a.get("tHeardLater") else []
            if (key, i) in later:
                cands.append(later[(key, i)])
            if cands:
                lt, lp = max(cands)
                sparse["later"][j] = [lt // 1000, lp]
            if name_from:
                sparse["nameFrom"][j] = name_from
            elif not a.get("sci") and a.get("common") and taxa[tx]["sci"]:
                sparse["asCommon"][j] = a["common"]      # the platform gave only this common name
            cols["name"].append(a["individual"])
            cols["lat"].append(a["lat"])
            cols["lon"].append(a["lon"])
            cols["t"].append(a["t"] // 1000)
            cols["t0"].append(a["tFirst"] // 1000 if a.get("tFirst") is not None else None)
            cols["n"].append(a.get("n"))
            cols["m"].append(METHOD_LIST.index(a["method"]))
            cols["acc"].append(a.get("accM"))
            cols["tp"].append(1 if a.get("tPrecision") == "date" else 0)
            ds_url = p["datasets"][a["dataset"]].get("url")
            if a.get("url") and a["url"] != ds_url:
                sparse["url"][j] = a["url"]
            if (key, i) in also:
                sparse["also"][j] = sorted(set(also[(key, i)]))
            if a.get("observer"):
                sparse["credit"][j] = a["observer"]
            if a.get("sex"):
                sparse["sex"][j] = a["sex"]
            if a.get("lifeStage"):
                sparse["stage"][j] = a["lifeStage"]
            tr = a.get("track")
            if tr and len(tr) > 1:
                # Integers, each fix as the difference from the one before: [lon, lat, t, dlon, dlat, dt, ...] with
                # lon and lat in 1e-5 degrees (about a metre) and t in seconds. The last fix itself stays at full
                # precision in the main columns; this only draws the line.
                flat, plon, plat, pt = [], 0, 0, 0
                for lon, lat, t in tr:
                    ilon, ilat, it = round(lon * 1e5), round(lat * 1e5), t // 1000
                    flat += [ilon - plon, ilat - plat, it - pt]
                    plon, plat, pt = ilon, ilat, it
                tracks.setdefault(j // CHUNK, {})[j] = flat
        # When every record's own link is one fixed prefix plus its id (iNaturalist), keep the prefix once.
        url_prefix = None
        if len(sparse["url"]) == len(cols["name"]) and cols["name"]:
            first = sparse["url"][0]
            if first.endswith(cols["name"][0]):
                cand = first[: len(first) - len(cols["name"][0])]
                if all(sparse["url"][j] == cand + cols["name"][j] for j in range(len(cols["name"]))):
                    url_prefix, sparse["url"] = cand, {}
        # Drop columns that carry nothing, so the page can tell "not reported" from "zero".
        for c in ("t0", "n", "acc"):
            if all(v is None for v in cols[c]):
                del cols[c]
        if not any(cols["tp"]):
            del cols["tp"]
        out = {
            "source": key,
            "datasets": [{"id": d, **{f: p["datasets"][d].get(f) for f in ("name", "url", "license", "citation")}} for d in ds_ids],
            "cols": cols,
            "sparse": {c: v for c, v in sparse.items() if v},
        }
        if url_prefix:
            out["urlPrefix"] = url_prefix
        fname = f"animals.{key}.json"
        (DATA / fname).write_text(json.dumps(out, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        for chunk, obj in tracks.items():
            (tracks_dir / f"{key}.{chunk}.json").write_text(json.dumps(obj, separators=(",", ":")), encoding="utf-8")
        count = len(cols["name"])
        totals["animals"] += count
        totals[p["kind"]] += count
        totals["datasets"] += len(ds_ids)
        index_sources.append({
            "key": key, "name": p["sourceName"], "kind": p["kind"], "homepage": p["homepage"],
            "fetchedAt": p["fetchedAt"], "license": p["license"], "notes": p["notes"],
            "file": fname, "count": count, "datasets": len(ds_ids),
            "withTrack": sum(len(o) for o in tracks.values()), "chunk": CHUNK,
            "droppedAsCopies": dropped_dupe, "droppedNotAnimal": dropped_kingdom,
        })
        size = (DATA / fname).stat().st_size / 1e6
        print(f"{key}: {count} animals in {len(ds_ids)} datasets ({size:.2f} MB), {dropped_dupe} cross-platform copies dropped, {dropped_kingdom} non-animals dropped")

    density_path = DATA / "gbif-density.json"
    density = None
    if density_path.exists() and (DATA / "gbif-density.png").exists():
        full = json.loads(density_path.read_text(encoding="utf-8"))   # the page needs only these fields; the rest stays in the file
        density = {k: full.get(k) for k in ("file", "width", "height", "cellSizeDegrees", "recordsDrawn", "totalRecords",
                                            "countAsOf", "mapDataGenerated", "license")}
    index = {
        "version": 1, "generatedAt": now_iso(), "groups": GROUPS, "methods": METHOD_LIST,
        "totals": {**totals, "taxa": len(taxa)}, "copiesMerged": dict(pairs),
        "sources": index_sources, "taxa": taxa, "density": density,
        "platformNames": {p["source"]: p["sourceName"] for p in sources},
    }
    (DATA / "index.json").write_text(json.dumps(index, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"index.json: {totals['animals']} animals, {len(taxa)} taxa, copies merged: {dict(pairs) or 'none'}")


if __name__ == "__main__":
    main()
