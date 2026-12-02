#!/usr/bin/env python3
"""Resolve the names the platforms give against the GBIF backbone taxonomy -> data/src/_taxa.json

    python3 tools/enrich_taxa.py                 # every name in data/src/*.json
    python3 tools/enrich_taxa.py --names-file f  # one name per line, for testing; writes nothing

For each distinct name (the key build.py uses: the scientific name exactly as the platform wrote
it, or "common:<name>" when a record has only a common name) this records the accepted name, an
English common name, a group, the classification and the IUCN Red List category.

Rules. They err on the side of saying nothing:

1. Matching uses GET /v1/species/match?name=<name>&kingdom=Animalia.
   EXACT       the name is in the backbone. A synonym is replaced by its accepted name (one more
               request to /v1/species/<acceptedUsageKey>).
   FUZZY       GBIF found a similarly spelled name. That can be a different species, so the name is
               NOT replaced and no common name or Red List category is taken from it. The
               classification is used for the group only when the genus (first word) is identical.
   HIGHERRANK  only a genus or higher taxon matched (the species is not in the backbone). The name
               is kept as written; the higher taxon gives the group.
   NONE        nothing is known; the group is "other".
2. Common name, in this order: (a) the name iNaturalist supplies, because it is asked for in English;
   (b) from /v1/species/<key>/vernacularNames, the English name the IUCN Red List source marks as
   preferred, else the English name listed most often (names with a comma, a digit or more than 40
   characters are ignored; no fallback from a subspecies to its species); (c) the name a tracking
   platform put on its records, whose language is not stated and is sometimes not English.
3. Group, from the classification GBIF returns today (checked on 2026-12-02: it has no class
   Reptilia, and gives ray-finned fishes no class at all, only an order ending in -iformes):
       class Aves                                              bird
       class Mammalia, order Cetacea or Sirenia, or family
             Phocidae, Otariidae or Odobenidae                 marine-mammal
       class Mammalia, order Chiroptera                        bat
       class Mammalia, anything else                           mammal
       class Testudines, family Cheloniidae or Dermochelyidae  sea-turtle
       class Testudines (others), Squamata, Crocodylia,
             Sphenodontia                                      reptile
       class Amphibia                                          amphibian
       class Elasmobranchii or Holocephali                     shark-ray
       phylum Chordata with a fish class (FISH_CLASSES), or
             with no class and an order ending in -iformes     fish
       phylum Chordata, class Ascidiacea, Thaliacea,
             Appendicularia or Leptocardii                     invertebrate
       any other phylum: class Insecta or Arachnida            insect-arachnid
       any other phylum, other classes                         invertebrate
       everything else                                         other
   The groups are taxonomic on purpose. They say nothing about where an animal lives.
4. Red List category: GET /v1/species/<key>/iucnRedListCategory for accepted species only.
   An empty answer means GBIF has none.
5. A name that GBIF places outside kingdom Animalia keeps that kingdom here; build.py leaves
   such records out.
6. A record with only a common name ("common:Southern elephant seal") is looked up with
   /v1/species/search?qField=VERNACULAR in the backbone. It gets a species only when exactly one
   accepted animal species carries that exact English name (match "VERNACULAR"). When several do
   ("Australian Sea Lion" is listed under two species), or none does ("penguin"), no species is
   given; the group is still set when every candidate falls in the same group.
"""
import argparse
import json
import pathlib
import re
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from common import SRC_DIR, Http, HttpError, now_iso  # noqa: E402

API = "https://api.gbif.org/v1/species"
BACKBONE = "d7dddbf4-2cf0-4f39-9b2a-bb099caae36c"   # datasetKey of the GBIF backbone taxonomy
FISH_CLASSES = {"Petromyzonti", "Myxini", "Coelacanthi", "Dipneusti", "Actinopterygii", "Cephalaspidomorphi",
                "Sarcopterygii", "Teleostei", "Cladistii", "Chondrostei", "Holostei"}
REPTILE_CLASSES = {"Squamata", "Crocodylia", "Sphenodontia", "Reptilia"}
CHORDATE_INVERTEBRATES = {"Ascidiacea", "Thaliacea", "Appendicularia", "Leptocardii"}
IUCN_CODES = {"LC", "NT", "VU", "EN", "CR", "EW", "EX", "DD", "NE"}
RANKS_WITH_COMMON = {"SPECIES", "SUBSPECIES", "GENUS", "FAMILY", "ORDER", "CLASS", "VARIETY", "FORM"}


def group_of(c):
    """Group from a classification dict with kingdom, phylum, class, order, family (rule 3)."""
    if c.get("kingdom") != "Animalia":
        return "other"
    ph, cl, od, fam = c.get("phylum"), c.get("class"), c.get("order"), c.get("family")
    if cl == "Aves":
        return "bird"
    if cl == "Mammalia":
        if od in ("Cetacea", "Sirenia") or fam in ("Phocidae", "Otariidae", "Odobenidae"):
            return "marine-mammal"
        return "bat" if od == "Chiroptera" else "mammal"
    if cl == "Testudines":
        return "sea-turtle" if fam in ("Cheloniidae", "Dermochelyidae") else "reptile"
    if cl in REPTILE_CLASSES:
        return "reptile"
    if cl == "Amphibia":
        return "amphibian"
    if cl in ("Elasmobranchii", "Holocephali"):
        return "shark-ray"
    if ph == "Chordata":
        if cl in FISH_CLASSES or (cl is None and od and od.endswith("iformes")):
            return "fish"
        return "invertebrate" if cl in CHORDATE_INVERTEBRATES else "other"
    if ph:
        return "insect-arachnid" if cl in ("Insecta", "Arachnida") else "invertebrate"
    return "other"


def tidy_case(name):
    """'lesser black-backed gull' -> 'Lesser Black-backed Gull': each word gets a capital first letter, nothing is lowered."""
    small = {"of", "and", "the", "in", "on", "de", "la", "du", "van", "von"}
    words = " ".join(name.split()).split(" ")
    return " ".join(w if (i and w in small) else w[:1].upper() + w[1:] for i, w in enumerate(words))


def english_name(h, key):
    """Rule 2, second half. Returns a name or None."""
    rows, offset = [], 0
    while offset < 1500:
        d = h.get(f"{API}/{key}/vernacularNames", {"limit": 500, "offset": offset})
        rows += d.get("results", [])
        if d.get("endOfRecords", True):
            break
        offset += 500
    eng = [r for r in rows if r.get("language") == "eng" and isinstance(r.get("vernacularName"), str)]
    ok = [r for r in eng if "," not in r["vernacularName"] and not re.search(r"\d", r["vernacularName"])
          and 2 < len(r["vernacularName"].strip()) <= 40]
    if not ok:
        return None
    iucn = [r for r in ok if r.get("preferred") and str(r.get("source", "")).startswith("The IUCN Red List")]
    pool = iucn or ok
    counts = Counter(" ".join(r["vernacularName"].split()).lower() for r in pool)
    best = sorted(counts.items(), key=lambda kv: (-kv[1], len(kv[0]), kv[0]))[0][0]
    spellings = Counter(" ".join(r["vernacularName"].split()) for r in pool if " ".join(r["vernacularName"].split()).lower() == best)
    return tidy_case(sorted(spellings.items(), key=lambda kv: (-kv[1], kv[0]))[0][0])


def red_list(h, key):
    try:
        raw = h.get(f"{API}/{key}/iucnRedListCategory", as_json=False)
    except HttpError as e:
        if e.status in (204, 404):
            return None
        raise
    if not raw.strip():
        return None          # GBIF answers with an empty body when it has no category
    code = json.loads(raw).get("code")
    return code if code in IUCN_CODES else None


def resolve(h, key, english_common, record_common):
    """english_common: a name known to be English (iNaturalist). record_common: a name from a tracking platform's records."""
    out = {"sci": None, "common": english_common or record_common, "group": "other", "kingdom": None, "phylum": None, "class": None,
           "order": None, "family": None, "genus": None, "rank": None, "iucn": None, "gbifKey": None,
           "match": "NONE", "confidence": None, "status": None}
    if key.startswith("common:"):
        return resolve_common(h, " ".join(key[7:].split()), out)
    name = " ".join(key.split())
    if len(name) < 3:
        return out
    m = h.get(f"{API}/match", {"name": name, "kingdom": "Animalia"})
    mt = m.get("matchType", "NONE")
    if mt != "EXACT":
        # Not an animal name GBIF knows exactly. Is it an exact name in another kingdom? Then say so, and build.py drops the record.
        m2 = h.get(f"{API}/match", {"name": name})
        if m2.get("matchType") == "EXACT" and m2.get("kingdom") and m2["kingdom"] != "Animalia":
            out.update(kingdom=m2["kingdom"], match="EXACT", confidence=m2.get("confidence"), rank=m2.get("rank"),
                       status=m2.get("status"), sci=m2.get("canonicalName"), gbifKey=m2.get("usageKey"))
            return out
    if mt == "NONE":
        return out
    cls = {k: m.get(k) for k in ("kingdom", "phylum", "class", "order", "family", "genus")}
    out.update(match=mt, confidence=m.get("confidence"))
    first_word = name.split(" ")[0].lower()
    if mt == "EXACT":
        out.update(cls, rank=m.get("rank"), status=m.get("status"), sci=m.get("canonicalName"), gbifKey=m.get("usageKey"))
        if m.get("status") != "ACCEPTED" and m.get("acceptedUsageKey"):
            acc = h.get(f"{API}/{m['acceptedUsageKey']}")
            if acc.get("canonicalName"):
                out.update(sci=acc["canonicalName"], gbifKey=acc["key"], rank=acc.get("rank"),
                           **{k: acc.get(k) for k in ("kingdom", "phylum", "class", "order", "family", "genus")})
        out["group"] = group_of(out)
        if out["kingdom"] == "Animalia":
            if not english_common and out["rank"] in RANKS_WITH_COMMON:
                out["common"] = english_name(h, out["gbifKey"]) or record_common
            if out["rank"] == "SPECIES":
                out["iucn"] = red_list(h, out["gbifKey"])
        return out
    # FUZZY or HIGHERRANK: the name stays as written (sci None), only the group may be taken.
    matched_first = (m.get("canonicalName") or "").split(" ")[0].lower()
    genus_same = first_word in (matched_first, (m.get("genus") or "").lower())
    if (mt == "HIGHERRANK" and (genus_same or m.get("rank") not in ("GENUS", "SPECIES"))) or (mt == "FUZZY" and genus_same):
        out.update(cls, rank=None, status=None)
        out["group"] = group_of(out)
    return out


def resolve_common(h, label, out):
    """Rule 6: a species only when exactly one accepted animal species carries this exact English name."""
    out["common"] = label
    if len(label) < 3:
        return out
    r = h.get(f"{API}/search", {"q": label, "qField": "VERNACULAR", "datasetKey": BACKBONE, "rank": "SPECIES",
                                "status": "ACCEPTED", "limit": 100})
    rows = [x for x in r.get("results", []) if x.get("kingdom") == "Animalia"]
    want = label.lower()
    exact = [x for x in rows if want in {" ".join(str(v.get("vernacularName", "")).split()).lower()
                                         for v in x.get("vernacularNames", []) if v.get("language") == "eng"}]
    fields = ("kingdom", "phylum", "class", "order", "family", "genus")
    if len(exact) == 1 and exact[0].get("canonicalName"):
        x = exact[0]
        out.update({k: x.get(k) for k in fields}, sci=x["canonicalName"], gbifKey=x["key"], rank="SPECIES",
                   status="ACCEPTED", match="VERNACULAR")
        out["group"] = group_of(out)
        out["iucn"] = red_list(h, x["key"])
        return out
    pool = exact or (rows if r.get("endOfRecords", True) else [])
    groups = {group_of({k: x.get(k) for k in fields}) for x in pool}
    if len(groups) == 1:
        out["group"] = groups.pop()          # every candidate is the same kind of animal, so the group is certain
        for k in fields:                     # keep the ranks all candidates share, down to where they diverge
            vals = {x.get(k) for x in pool}
            if len(vals) != 1:
                break
            out[k] = vals.pop()
    out["match"] = "VERNACULAR_AMBIGUOUS" if len(exact) > 1 else "NONE"
    return out


def collect():
    """Distinct keys from every source file, with the common names the platforms supplied: (keys, English ones, others)."""
    keys, english, other = {}, {}, {}
    for path in sorted(SRC_DIR.glob("*.json")):
        if path.name.startswith("_"):
            continue
        src = json.loads(path.read_text(encoding="utf-8"))
        bucket = english if src["source"] == "inat" else other
        for a in src["animals"]:
            k = a.get("sci") or ("common:" + a["common"] if a.get("common") else None)
            if not k:
                continue
            keys[k] = keys.get(k, 0) + 1
            if a.get("common"):
                bucket.setdefault(k, Counter())[a["common"]] += 1
    top = lambda d: {k: c.most_common(1)[0][0] for k, c in d.items()}
    return keys, top(english), top(other)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--names-file", help="resolve these names (one per line) and print them; nothing is written")
    ap.add_argument("--workers", type=int, default=4, help="concurrent requests to api.gbif.org (at most 4)")
    args = ap.parse_args()
    if args.names_file:
        keys = {ln.strip(): 1 for ln in open(args.names_file, encoding="utf-8") if ln.strip()}
        english, other = {}, {}
    else:
        keys, english, other = collect()
    h = Http("taxa", min_interval=0.11)
    names = sorted(keys)
    failed = []

    def work(k):
        try:
            return k, resolve(h, k, english.get(k), other.get(k))
        except Exception as e:  # one bad name must not lose the rest; it is listed and left unresolved
            failed.append((k, repr(e)[:160]))
            return k, None

    taxa, done = {}, 0
    with ThreadPoolExecutor(max_workers=max(1, min(4, args.workers))) as pool:
        for k, r in pool.map(work, names):
            done += 1
            if r is not None:
                taxa[k] = r
            if done % 500 == 0:
                print(f"  {done}/{len(names)} names, {h.requests} requests, {h.cache_hits} from cache", flush=True)

    by_match, by_group = Counter(r["match"] for r in taxa.values()), Counter(r["group"] for r in taxa.values())
    print(f"{len(names)} names: {dict(by_match)}; failed {len(failed)}")
    print("groups:", dict(by_group.most_common()))
    print("without a common name:", sum(1 for r in taxa.values() if not r["common"]),
          "| synonyms replaced:", sum(1 for r in taxa.values() if r["status"] and r["status"] != "ACCEPTED"),
          "| outside Animalia:", sum(1 for r in taxa.values() if r["kingdom"] and r["kingdom"] != "Animalia"),
          "| with a Red List category:", sum(1 for r in taxa.values() if r["iucn"]))
    loose = [(k, r["match"], r["group"]) for k, r in taxa.items() if r["match"] != "EXACT" or r["group"] == "other"]
    print(f"{len(loose)} names not resolved cleanly:")
    for k, mt, g in sorted(loose)[:400]:
        print(f"   {mt:10} {g:15} {k}  (x{keys[k]})")
    for k, e in failed:
        print("   FAILED", k, e)
    if args.names_file:
        for k in names:
            print(json.dumps({k: taxa.get(k)}, ensure_ascii=False))
        return
    out = SRC_DIR / "_taxa.json"
    out.write_text(json.dumps({"generatedAt": now_iso(), "source": "GBIF backbone taxonomy via api.gbif.org/v1/species",
                               "taxa": taxa}, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print("wrote", out, f"({out.stat().st_size / 1e6:.2f} MB)")


if __name__ == "__main__":
    main()
