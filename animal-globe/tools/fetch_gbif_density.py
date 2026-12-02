#!/usr/bin/env python3
"""Build data/gbif-density.png + data/gbif-density.json: a global context layer showing where
GBIF holds georeferenced animal (kingdom Animalia, taxonKey=1) occurrence records.

This is NOT a per-source animal file; SOURCE_SCHEMA.md does not apply to it.

How it works (every behaviour below was confirmed against the live API, not taken from docs):

* GBIF's map API serves vector tiles that carry exact record counts:
      https://api.gbif.org/v2/map/occurrence/density/{z}/{x}/{y}.mvt?srs=EPSG:4326&taxonKey=1
  One layer "occurrence", extent 512, one point feature per non-empty pixel, one attribute
  "total" = number of records in that pixel. Each tile also carries a 64 px buffer copied from
  its neighbours (x or y in -64..-1 and 512..575, wrapping across the antimeridian); the
  buffer is not used here, but every buffer pixel is checked to equal the pixel it copies.
* In EPSG:4326 zoom z has 2^(z+1) x 2^z tiles of 512 px, so zoom 2 is 8 x 4 tiles = 4096 x 2048
  cells of 180/2048 = 0.087890625 degrees. Tile (x=0, y=0) starts at lon -180, lat +90.
* The cell counts are summed and compared with the map API's own total
  (.../density/capabilities.json?taxonKey=1). The two must agree exactly, otherwise this
  script refuses to write anything.
* Records whose latitude is exactly -90 sit in pixel row 512 of the bottom tiles, one row below
  the tile, and the capabilities total does not include them (checked per species: search count
  = capabilities total + records at latitude -90). They are kept, in the last image row, and
  counted separately in the JSON.
* The PNG is plate carree, lon -180..180 left to right, lat 90..-90 top to bottom. It decodes to
  RGB white with alpha = round(255 * level / L), level = ceil(L * ln(1 + n) / ln(1 + nMax)) for
  a cell holding n records, so alpha is exactly 0 where GBIF has no record and at least 1 step
  where it has any. L is the largest of 255, 127, 63, 31, 15 that keeps the file under 2 MB.
  To fit that budget the file is an indexed PNG (all-white palette with one alpha per entry).
* The result is compared, cell by cell at a few places, with /v1/occurrence/search counts for
  the same bounding box; the numbers are stored in the JSON.

Nothing is interpolated, smoothed or resampled: one PNG pixel is one GBIF tile pixel.

Usage: python3 tools/fetch_gbif_density.py [--zoom 2] [--max-age-h 3] [--no-crosscheck]
Standard library + numpy + Pillow.
"""
import argparse
import io
import json
import math
import os
import random
import struct
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import numpy as np
from PIL import Image

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import ROOT, Http, HttpError, now_iso  # noqa: E402

KEY = "gbif-density"
TAXON_KEY = 1  # GBIF backbone key of kingdom Animalia (checked against /v1/species/1 at run time)
API = "https://api.gbif.org"
TILE_BASE = API + "/v2/map/occurrence/density"
TILE_QUERY = "srs=EPSG:4326&taxonKey=%d" % TAXON_KEY
TILE_TEMPLATE = TILE_BASE + "/{z}/{x}/{y}.mvt?" + TILE_QUERY
CAPABILITIES_URL = TILE_BASE + "/capabilities.json?taxonKey=%d" % TAXON_KEY
SEARCH_URL = API + "/v1/occurrence/search"
TILE_PX = 512  # confirmed: the layer's extent is 512 and coordinates are whole pixels
BUFFER_PX = 64  # confirmed: tiles repeat 64 px of each neighbour
OUT_PNG = ROOT / "data" / (KEY + ".png")
OUT_JSON = ROOT / "data" / (KEY + ".json")
MAX_PNG_BYTES = 2_000_000
LEVEL_CHOICES = (255, 127, 63, 31, 15)
# The filters GBIF's map service applies, expressed for the occurrence search API. Found by
# experiment: with them the search count equals the map total (plus the latitude -90 records).
MAP_FILTER = {"kingdomKey": TAXON_KEY, "hasCoordinate": "true", "hasGeospatialIssue": "false",
              "occurrenceStatus": "PRESENT"}

# Places the alignment is checked at (name, lat, lon, what to expect). The coordinates are the
# ones the task names; nothing about the image is fitted to them.
CHECK_POINTS = [
    ("London", 51.5, -0.1, "dense"),
    ("New York", 40.7, -74.0, "dense"),
    ("Sydney", -33.9, 151.2, "dense"),
    ("central Sahara", 23.0, 12.0, "sparse"),
    ("mid South Pacific", -40.0, -130.0, "sparse"),
]
RANDOM_SEED = 20261201  # fixed, so the randomly chosen check cells are the same on every run
RANDOM_NONEMPTY = 12
RANDOM_EMPTY = 6


# ---------------------------------------------------------------- Mapbox Vector Tile decoding
def _varint(b, i):
    r = 0
    s = 0
    while True:
        c = b[i]
        i += 1
        r |= (c & 0x7F) << s
        if c < 0x80:
            return r, i
        s += 7


def _fields(b):
    """Yield (field number, wire type, value) for one protobuf message."""
    i = 0
    n = len(b)
    while i < n:
        k, i = _varint(b, i)
        w = k & 7
        if w == 0:
            v, i = _varint(b, i)
        elif w == 2:
            ln, i = _varint(b, i)
            v = b[i:i + ln]
            i += ln
        elif w == 1:
            v = b[i:i + 8]
            i += 8
        elif w == 5:
            v = b[i:i + 4]
            i += 4
        else:
            raise ValueError("unsupported protobuf wire type %d" % w)
        yield k >> 3, w, v


def _packed(b):
    out = []
    i = 0
    n = len(b)
    while i < n:
        v, i = _varint(b, i)
        out.append(v)
    return out


def _zigzag(n):
    return (n >> 1) ^ -(n & 1)


def _value(b):
    """Decode a vector_tile.Tile.Value. Returns (kind, python value)."""
    for f, _w, v in _fields(b):
        if f == 1:
            return "string", v.decode("utf-8")
        if f == 2:
            return "float", struct.unpack("<f", v)[0]
        if f == 3:
            return "double", struct.unpack("<d", v)[0]
        if f == 4:
            return "int", v if v < (1 << 63) else v - (1 << 64)
        if f == 5:
            return "uint", v
        if f == 6:
            return "sint", _zigzag(v)
        if f == 7:
            return "bool", bool(v)
    return "none", None


def decode_tile(raw):
    """Return (xs, ys, totals, info) for the points of the 'occurrence' layer of one tile.

    Strict on purpose: anything other than 'one point per feature with an integer total' raises,
    so a change in GBIF's tile layout cannot silently produce wrong counts.
    """
    info = {"layers": [], "extent": None, "features": 0}
    xs, ys, totals = [], [], []
    if not raw:
        return xs, ys, totals, info
    for f, _w, layer in _fields(raw):
        if f != 3:
            continue
        name = None
        extent = 4096  # MVT default when the field is absent
        keys, values, feats = [], [], []
        for f2, _w2, v2 in _fields(layer):
            if f2 == 2:
                feats.append(v2)
            elif f2 == 1:
                name = v2.decode("utf-8")
            elif f2 == 3:
                keys.append(v2.decode("utf-8"))
            elif f2 == 4:
                values.append(_value(v2))
            elif f2 == 5:
                extent = v2
        info["layers"].append(name)
        if name != "occurrence":
            raise ValueError("unexpected layer %r in tile" % name)
        if extent != TILE_PX:
            raise ValueError("layer extent is %r, expected %d" % (extent, TILE_PX))
        if "total" not in keys:
            raise ValueError("layer has no 'total' attribute, keys=%r" % keys)
        total_key = keys.index("total")
        info["extent"] = extent
        info["features"] += len(feats)
        for fb in feats:
            tags = geom = None
            gtype = None
            for f3, _w3, v3 in _fields(fb):
                if f3 == 2:
                    tags = _packed(v3)
                elif f3 == 3:
                    gtype = v3
                elif f3 == 4:
                    geom = _packed(v3)
            # geometry type 1 = POINT; command 9 = MoveTo with count 1, then zigzag dx, dy from (0,0)
            if gtype != 1 or geom is None or len(geom) != 3 or geom[0] != 9:
                raise ValueError("feature is not a single point: type=%r geometry=%r" % (gtype, geom))
            total = None
            for j in range(0, len(tags or ()), 2):
                if tags[j] == total_key:
                    kind, val = values[tags[j + 1]]
                    if kind in ("float", "double"):
                        if val != int(val):
                            raise ValueError("non-integer total %r" % val)
                        val = int(val)
                    elif kind not in ("int", "uint", "sint"):
                        raise ValueError("total has type %s" % kind)
                    total = val
            if total is None or total < 1:
                raise ValueError("feature without a positive total: %r" % total)
            xs.append(_zigzag(geom[1]))
            ys.append(_zigzag(geom[2]))
            totals.append(total)
    return xs, ys, totals, info


# ---------------------------------------------------------------- grid
def cell_of(lat, lon, width, height):
    """Column, row of the cell that contains a WGS84 position (row 0 = north, col 0 = lon -180)."""
    res = 360.0 / width
    col = min(width - 1, max(0, int(math.floor((lon + 180.0) / res))))
    row = min(height - 1, max(0, int(math.floor((90.0 - lat) / res))))
    return col, row


def cell_bounds(col, row, width):
    """(west, east, south, north) of a cell. Exact in binary: the resolution is 360 / 2^k."""
    res = 360.0 / width
    west = -180.0 + col * res
    north = 90.0 - row * res
    return west, west + res, north - res, north


def build_grid(http, zoom, max_age_h):
    nx, ny = 2 ** (zoom + 1), 2 ** zoom
    width, height = nx * TILE_PX, ny * TILE_PX
    jobs = [(x, y) for y in range(ny) for x in range(nx)]

    def fetch(job):
        x, y = job
        url = TILE_TEMPLATE.format(z=zoom, x=x, y=y)
        return job, http.get(url, as_json=False, max_age_h=max_age_h)

    grid = np.zeros((height, width), dtype=np.int64)
    south_row = np.zeros(width, dtype=np.int64)  # records at latitude exactly -90
    stats = {
        "tiles": len(jobs), "emptyTiles": 0, "tileBytes": 0, "features": 0,
        "bufferCopiesIgnored": 0, "bufferCopiesMismatching": 0,
        "southEdgeFeatures": 0, "southEdgeRecords": 0,
        "unexplainedFeatures": 0,
    }
    buf_x, buf_y, buf_t = [], [], []
    # at most 4 requests in flight; Http also spaces the request starts
    with ThreadPoolExecutor(max_workers=4) as pool:
        for (x, y), raw in pool.map(fetch, jobs):
            stats["tileBytes"] += len(raw)
            if not raw:
                stats["emptyTiles"] += 1  # HTTP 204: GBIF has nothing in this tile
                continue
            xs, ys, totals, _info = decode_tile(raw)
            stats["features"] += len(xs)
            px = np.asarray(xs, dtype=np.int64)
            py = np.asarray(ys, dtype=np.int64)
            tt = np.asarray(totals, dtype=np.int64)
            x_in = (px >= 0) & (px < TILE_PX)
            inside = x_in & (py >= 0) & (py < TILE_PX)
            # Pixel row 512 of the bottom tile row is latitude -90 itself (the South Pole): it is
            # not a copy of a neighbour, because there is no tile below. It is kept, in the last
            # image row, whose cell is closed at -90.
            south = x_in & (py == TILE_PX) if y == ny - 1 else np.zeros(len(px), dtype=bool)
            # Anything else beyond 0..511 is the 64 px buffer GBIF copies from the neighbouring
            # tile (wrapping across the antimeridian). It is not used, but it is compared with the
            # neighbour's own pixels below.
            rest = ~(inside | south)
            lo, hi = -BUFFER_PX, TILE_PX + BUFFER_PX - 1
            stats["unexplainedFeatures"] += int((rest & ((px < lo) | (px > hi) | (py < lo) | (py > hi))).sum())
            stats["bufferCopiesIgnored"] += int(rest.sum())
            stats["southEdgeFeatures"] += int(south.sum())
            stats["southEdgeRecords"] += int(tt[south].sum())
            np.add.at(grid, (y * TILE_PX + py[inside], x * TILE_PX + px[inside]), tt[inside])
            np.add.at(south_row, x * TILE_PX + px[south], tt[south])
            buf_x.append((x * TILE_PX + px[rest]) % width)
            buf_y.append(y * TILE_PX + py[rest])
            buf_t.append(tt[rest])
    # every buffer pixel must equal the pixel it copies (row `height` is the latitude -90 row)
    if buf_x:
        gx, gy, gt = np.concatenate(buf_x), np.concatenate(buf_y), np.concatenate(buf_t)
        in_map = (gy >= 0) & (gy < height)
        pole = gy == height
        stats["unexplainedFeatures"] += int((~(in_map | pole)).sum())
        stats["bufferCopiesMismatching"] = int((grid[gy[in_map], gx[in_map]] != gt[in_map]).sum()
                                               + (south_row[gx[pole]] != gt[pole]).sum())
    grid[height - 1] += south_row
    return grid, stats


# ---------------------------------------------------------------- alpha
def to_levels(grid, n_levels, cmax):
    """level = ceil(L * ln(1 + n) / ln(1 + nMax)); 0 only for n = 0, L only for the fullest cell."""
    lv = np.ceil(n_levels * np.log1p(grid.astype(np.float64)) / math.log1p(cmax))
    lv = np.clip(lv, 0, n_levels).astype(np.int64)
    lv[grid == 0] = 0
    lv[(grid > 0) & (lv < 1)] = 1
    return lv


def encode_png(alpha):
    """Indexed PNG: 256 palette entries, all white, entry i has alpha i. Decodes to white RGBA."""
    h, w = alpha.shape
    im = Image.frombytes("P", (w, h), np.ascontiguousarray(alpha, dtype=np.uint8).tobytes())
    im.putpalette([255] * 768)
    buf = io.BytesIO()
    # compress_type 1 = zlib Z_FILTERED, measured ~3 % smaller than the default on this image
    im.save(buf, format="PNG", compress_level=9, compress_type=1, transparency=bytes(range(256)))
    return buf.getvalue()


def search_count(http, params):
    return http.get(SEARCH_URL, {**params, "limit": 0}, max_age_h=0)["count"]


def cell_search_count(http, col, row, width):
    """Count the map's records inside one cell through the occurrence search API. Range ends are
    inclusive there, so a record exactly on a cell edge is also counted in the neighbouring cell."""
    west, east, south, north = cell_bounds(col, row, width)
    return search_count(http, {**MAP_FILTER, "decimalLatitude": "%r,%r" % (south, north),
                               "decimalLongitude": "%r,%r" % (west, east)})


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--zoom", type=int, default=2, help="EPSG:4326 zoom; 2 gives 4096x2048, 1 gives 2048x1024")
    ap.add_argument("--max-age-h", type=float, default=3.0,
                    help="reuse cached tiles younger than this many hours (GBIF rebuilds the map data periodically)")
    ap.add_argument("--no-crosscheck", action="store_true",
                    help="skip the per-cell comparison with /v1/occurrence/search")
    args = ap.parse_args()
    if args.zoom not in (1, 2):
        raise SystemExit("only zoom 1 (2048x1024) and zoom 2 (4096x2048) are supported")

    http = Http(KEY, min_interval=0.25, timeout=180)
    t0 = time.time()

    taxon = http.get(API + "/v1/species/%d" % TAXON_KEY, max_age_h=24)
    if taxon.get("canonicalName") != "Animalia" or taxon.get("rank") != "KINGDOM":
        raise SystemExit("taxonKey %d is not kingdom Animalia: %r" % (TAXON_KEY, taxon))

    caps_before = http.get(CAPABILITIES_URL, max_age_h=0)
    grid, stats = build_grid(http, args.zoom, args.max_age_h)
    caps = http.get(CAPABILITIES_URL, max_age_h=0)
    total = int(grid.sum())
    # the capabilities total covers pixel rows 0..511 only; the latitude -90 row is on top of it
    interior = total - stats["southEdgeRecords"]
    if caps.get("generated") != caps_before.get("generated") or interior != caps.get("total"):
        # GBIF published a new map snapshot while (or since) the tiles were fetched: take them all again.
        print("tile sum %d != capabilities total %r (generated %r -> %r); refetching all tiles"
              % (interior, caps.get("total"), caps_before.get("generated"), caps.get("generated")))
        caps_before = http.get(CAPABILITIES_URL, max_age_h=0)
        grid, stats = build_grid(http, args.zoom, 0)
        caps = http.get(CAPABILITIES_URL, max_age_h=0)
        total = int(grid.sum())
        interior = total - stats["southEdgeRecords"]
    height, width = grid.shape
    res = 360.0 / width
    print("grid %dx%d  tiles %d  features %d  sum of cells %d + %d at latitude -90  capabilities total %r (generated %r)"
          % (width, height, stats["tiles"], stats["features"], interior, stats["southEdgeRecords"],
             caps.get("total"), caps.get("generated")))
    if interior != caps.get("total") or caps.get("generated") != caps_before.get("generated"):
        raise SystemExit("the tile counts do not add up to the map API's own total; nothing written")
    if stats["unexplainedFeatures"] or stats["bufferCopiesMismatching"]:
        raise SystemExit("tile buffers are not plain copies of the neighbouring tiles; nothing written: %r" % stats)

    # ---- counts from the occurrence search API (always fresh)
    count_as_of = now_iso()
    total_records = search_count(http, {"kingdomKey": TAXON_KEY, "hasCoordinate": "true"})
    lic = http.get(SEARCH_URL, {**MAP_FILTER, "limit": 0, "facet": ["license", "basisOfRecord"], "facetLimit": 50},
                   max_age_h=0)
    search_same_filter = lic["count"]
    license_counts, basis_counts = {}, {}
    for fac in lic.get("facets", []):
        if fac.get("field") == "LICENSE":
            license_counts = {c["name"]: c["count"] for c in fac.get("counts", [])}
        elif fac.get("field") == "BASIS_OF_RECORD":
            basis_counts = {c["name"]: c["count"] for c in fac.get("counts", [])}
    license_text = None
    if license_counts:
        license_text = ("Per record. GBIF's occurrence search reports these licences for the records the map draws "
                        "(georeferenced, present, no geospatial issue): "
                        + ", ".join("%s %d records" % kv for kv in sorted(license_counts.items(), key=lambda kv: -kv[1]))
                        + ". The map tile and capabilities responses carry no licence statement of their own.")

    # ---- image: the most alpha levels that fit the size budget
    cmax = int(grid.max())
    if cmax < 1:
        raise SystemExit("the grid is empty; nothing written")
    png = None
    for n_levels in LEVEL_CHOICES:
        levels = to_levels(grid, n_levels, cmax)
        alpha = np.rint(255.0 * levels / n_levels).astype(np.uint8)
        png = encode_png(alpha)
        print("PNG with %d alpha levels: %d bytes" % (n_levels, len(png)))
        if len(png) <= MAX_PNG_BYTES:
            break
    else:
        raise SystemExit("cannot get the PNG under %d bytes; nothing written" % MAX_PNG_BYTES)
    tmp = str(OUT_PNG) + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(png)
    os.replace(tmp, OUT_PNG)

    # read the file back: what is on disk is what gets checked and reported
    with Image.open(OUT_PNG) as im:
        png_mode = im.mode
        disk = np.asarray(im.convert("RGBA"))
    if disk.shape != (height, width, 4):
        raise SystemExit("unexpected PNG on disk: %r" % (disk.shape,))
    if not (disk[..., :3] == 255).all():
        raise SystemExit("PNG RGB is not pure white")
    disk_alpha = disk[..., 3]
    if not (disk_alpha == alpha).all() or not ((disk_alpha > 0) == (grid > 0)).all():
        raise SystemExit("PNG alpha on disk does not match the grid")

    # exact record range behind every alpha value (same arithmetic as the image)
    def level_of(n):
        return int(to_levels(np.array([n], dtype=np.int64), n_levels, cmax)[0])

    legend = []
    prev_hi = 0
    for k in range(1, n_levels + 1):
        lo_n, hi_n = prev_hi, cmax  # largest n with level(n) <= k, by bisection
        while lo_n < hi_n:
            mid = (lo_n + hi_n + 1) // 2
            if level_of(mid) <= k:
                lo_n = mid
            else:
                hi_n = mid - 1
        if lo_n > prev_hi:
            a = int(round(255.0 * k / n_levels))
            legend.append({"alpha": a, "minRecords": prev_hi + 1, "maxRecords": lo_n,
                           "cells": int((levels == k).sum())})
        prev_hi = lo_n

    # ---- alignment checks against the occurrence search API
    def check_cell(col, row):
        west, east, south, north = cell_bounds(col, row, width)
        entry = {"col": col, "row": row,
                 "cellBounds": {"west": west, "east": east, "south": south, "north": north},
                 "records": int(grid[row, col]), "alpha": int(disk_alpha[row, col]),
                 "searchApiRecordsInCell": None}
        if not args.no_crosscheck:
            try:
                entry["searchApiRecordsInCell"] = cell_search_count(http, col, row, width)
            except HttpError as e:
                entry["searchApiError"] = "HTTP %s" % e.status
        return entry

    checks = []
    for name, lat, lon, expect in CHECK_POINTS:
        col, row = cell_of(lat, lon, width, height)
        r0, r1, c0, c1 = max(0, row - 2), min(height, row + 3), max(0, col - 2), min(width, col + 3)
        entry = {"place": name, "lat": lat, "lon": lon, "expect": expect, **check_cell(col, row),
                 "records5x5": int(grid[r0:r1, c0:c1].sum()), "maxAlpha5x5": int(disk_alpha[r0:r1, c0:c1].max())}
        checks.append(entry)
        print("check %-18s lat %7.2f lon %8.2f -> col %4d row %4d records %9d alpha %3d | 5x5: records %10d max alpha %3d | search API %r"
              % (name, lat, lon, col, row, entry["records"], entry["alpha"], entry["records5x5"],
                 entry["maxAlpha5x5"], entry["searchApiRecordsInCell"]))

    random_checks = []
    edge_checks = None
    if not args.no_crosscheck:
        rng = random.Random(RANDOM_SEED)
        for mask, k in ((grid > 0, RANDOM_NONEMPTY), (grid == 0, RANDOM_EMPTY)):
            rows, cols = np.nonzero(mask)
            for i in rng.sample(range(len(rows)), min(k, len(rows))):
                random_checks.append(check_cell(int(cols[i]), int(rows[i])))
        same = sum(1 for c in random_checks if c["searchApiRecordsInCell"] == c["records"])
        print("random cells: %d of %d agree exactly with the search API" % (same, len(random_checks)))
        edge_checks = {
            "firstColumnRecords": int(grid[:, 0].sum()),
            "searchLonMinus180ToFirstCellEdge": search_count(
                http, {**MAP_FILTER, "decimalLongitude": "%r,%r" % (-180.0, -180.0 + res)}),
            "searchLonExactly180": search_count(http, {**MAP_FILTER, "decimalLongitude": "180,180"}),
            "lastColumnRecords": int(grid[:, width - 1].sum()),
            "searchLonLastCellEdgeTo180": search_count(
                http, {**MAP_FILTER, "decimalLongitude": "%r,%r" % (180.0 - res, 180.0)}),
            "firstRowRecords": int(grid[0].sum()),
            "searchLatFirstRowTo90": search_count(
                http, {**MAP_FILTER, "decimalLatitude": "%r,%r" % (90.0 - res, 90.0)}),
            "lastRowRecords": int(grid[height - 1].sum()),
            "searchLatMinus90ToLastRow": search_count(
                http, {**MAP_FILTER, "decimalLatitude": "%r,%r" % (-90.0, -90.0 + res)}),
            "searchLatExactlyMinus90": search_count(http, {**MAP_FILTER, "decimalLatitude": "-90,-90"}),
        }
        print("edges:", json.dumps(edge_checks))

    antimeridian = ""
    if edge_checks and (edge_checks["firstColumnRecords"]
                        == edge_checks["searchLonMinus180ToFirstCellEdge"] + edge_checks["searchLonExactly180"]):
        antimeridian = (" Records at longitude exactly 180 (%d) are counted by GBIF's tiles in the first column, "
                        "at longitude -180." % edge_checks["searchLonExactly180"])

    nonzero = int((grid > 0).sum())
    step_factor = math.exp(math.log1p(cmax) / n_levels)
    meta = {
        "file": OUT_PNG.name,
        "width": width,
        "height": height,
        "projection": "equirectangular (plate carree), EPSG:4326",
        "bounds": {"west": -180, "east": 180, "north": 90, "south": -90},
        "cellSizeDegrees": res,
        "pngEncoding": "indexed colour (PNG colour type 3): 256 palette entries, all RGB 255,255,255, with one tRNS "
                       "alpha per entry. Browsers and image libraries decode it to RGBA: white with the alpha described.",
        "pngMode": png_mode,
        "pngBytes": os.path.getsize(OUT_PNG),
        "taxonKey": TAXON_KEY,
        "taxon": taxon.get("scientificName"),
        "totalRecords": total_records,
        "totalRecordsQuery": SEARCH_URL + "?kingdomKey=1&hasCoordinate=true&limit=0",
        "countAsOf": count_as_of,
        "recordsDrawn": total,
        "mapApiTotal": caps.get("total"),
        "mapApiTotalSource": CAPABILITIES_URL,
        "mapDataGenerated": caps.get("generated"),
        "mapYearRange": [caps.get("minYear"), caps.get("maxYear")],
        "recordsAtLatitudeMinus90": stats["southEdgeRecords"],
        "searchCountWithMapFilters": search_same_filter,
        "searchCountWithMapFiltersQuery": SEARCH_URL + "?kingdomKey=1&hasCoordinate=true&hasGeospatialIssue=false"
                                                       "&occurrenceStatus=PRESENT&limit=0",
        "tileUrlTemplate": TILE_TEMPLATE,
        "tileFormat": "Mapbox Vector Tile; layer 'occurrence', extent 512, point features, attribute 'total' = "
                      "records in that pixel",
        "style": None,
        "zoom": args.zoom,
        "tiles": stats["tiles"],
        "emptyTiles": stats["emptyTiles"],
        "cellsTotal": width * height,
        "cellsWithRecords": nonzero,
        "maxCellRecords": cmax,
        "alphaLevels": n_levels,
        "alphaFormula": "level = ceil(%d * ln(1 + n) / ln(1 + %d)) for a cell with n records; alpha = round(255 * level / %d); "
                        "n = 0 gives alpha 0" % (n_levels, cmax, n_levels),
        "note": (
            "Each pixel is one %s-degree cell of GBIF's own EPSG:4326 zoom-%d density tiles, not resampled or smoothed. "
            "The image decodes to white with an alpha that is a logarithmic measure of how many GBIF animal occurrence "
            "records have coordinates in the cell: level = ceil(%d * ln(1 + n) / ln(1 + %d)), alpha = round(255 * level / %d), "
            "where %d is the largest count in any cell. Alpha is 0 exactly where GBIF has no record and at least %d where "
            "it has one; each of the %d steps is a factor of about %.3f in (1 + n); alphaLegend lists the exact record range "
            "behind every alpha value. It is a count per cell, not per square kilometre: cells cover less ground towards "
            "the poles (their width shrinks with the cosine of latitude). "
            "The image holds %d records: the %d that GBIF's map service reports as its total for Animalia (map data "
            "generated %s) plus %d records placed at latitude exactly -90, which the tiles carry one pixel row below the "
            "map and which are drawn here in the bottom row.%s The map service does not say which records it leaves out; "
            "its counts match the occurrence search restricted to records that are georeferenced, marked present rather "
            "than absent, and without geospatial issues (%d at countAsOf, a later moment than the map data). "
            "totalRecords (%d) is every georeferenced animal record in the occurrence search at countAsOf, including "
            "the ones the map leaves out. These are occurrence records of every kind GBIF holds, not tracked "
            "individuals; the map service gives their year range as %s to %s%s. They show where people have recorded "
            "animals as much as where animals are."
            % (repr(res), args.zoom, n_levels, cmax, n_levels, cmax, legend[0]["alpha"], n_levels, step_factor,
               total, caps.get("total"), caps.get("generated"), stats["southEdgeRecords"], antimeridian,
               search_same_filter, total_records, caps.get("minYear"), caps.get("maxYear"),
               (" and the occurrence search splits them by basisOfRecord into " + ", ".join(
                   "%s %d" % kv for kv in sorted(basis_counts.items(), key=lambda kv: -kv[1])))
               if basis_counts else "")
        ),
        "license": license_text,
        "licenseRecordCounts": license_counts or None,
        "basisOfRecordCounts": basis_counts or None,
        "tileStats": stats,
        "alphaLegend": legend,
        "alignmentChecks": checks,
        "randomCellChecks": random_checks,
        "edgeChecks": edge_checks,
        "fetchedAt": now_iso(),
        "requests": http.requests,
        "cacheHits": http.cache_hits,
    }
    tmpj = str(OUT_JSON) + ".tmp"
    with open(tmpj, "w", encoding="utf-8") as fh:
        json.dump(meta, fh, ensure_ascii=False, indent=1)
        fh.write("\n")
    os.replace(tmpj, OUT_JSON)
    print("wrote %s (%d bytes, %d alpha levels) and %s in %.1f s; %d requests, %d cache hits"
          % (OUT_PNG, meta["pngBytes"], n_levels, OUT_JSON, time.time() - t0, http.requests, http.cache_hits))


if __name__ == "__main__":
    main()
