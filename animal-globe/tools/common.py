"""Shared helpers for the animal-globe fetchers. Standard library only.

Http: polite GET client (disk cache, throttle, retries, proxy-aware via urllib).
write_source: writes data/src/<key>.json after running the contract validator.
"""
import gzip
import hashlib
import json
import os
import pathlib
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

# Generic client name on purpose: no personal or project details go to outside services.
UA = "animal-globe/1.0 (static open-data wildlife globe; python-urllib)"
ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC_DIR = ROOT / "data" / "src"
CACHE_ROOT = pathlib.Path(os.environ.get("ANIMAL_GLOBE_CACHE", ROOT / ".cache"))


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def now_ms():
    return int(time.time() * 1000)


class HttpError(Exception):
    def __init__(self, url, status, body=""):
        super().__init__(f"HTTP {status} for {url}: {body[:200]!r}")
        self.url, self.status, self.body = url, status, body


class Http:
    """GET client. One instance per source.

    min_interval: minimum seconds between request *starts* across all threads.
    cache: responses are stored under .cache/<source>/ keyed by URL, so a fetcher can be
           re-run (or resumed after a timeout) without repeating finished requests.
    """

    def __init__(self, source, min_interval=0.25, timeout=120, retries=5, cache=True):
        self.source = source
        self.min_interval = min_interval
        self.timeout = timeout
        self.retries = retries
        self.cache = cache
        self.dir = CACHE_ROOT / source
        self.dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._next = 0.0
        self.requests = 0
        self.cache_hits = 0

    def _throttle(self):
        with self._lock:
            wait = self._next - time.monotonic()
            self._next = max(time.monotonic(), self._next) + self.min_interval
        if wait > 0:
            time.sleep(wait)

    def _path(self, url):
        return self.dir / (hashlib.sha1(url.encode()).hexdigest() + ".gz")

    def url(self, base, params=None):
        if not params:
            return base
        # doseq lets a list value repeat the key (?a=1&a=2), which several of these APIs use
        return base + ("&" if "?" in base else "?") + urllib.parse.urlencode(params, doseq=True)

    def get(self, base, params=None, *, as_json=True, max_age_h=None, timeout=None, headers=None):
        """Fetch a URL. Returns parsed JSON (default) or bytes. Raises HttpError on a final failure."""
        url = self.url(base, params)
        path = self._path(url)
        if self.cache and path.exists():
            fresh = max_age_h is None or (time.time() - path.stat().st_mtime) < max_age_h * 3600
            if fresh:
                self.cache_hits += 1
                raw = gzip.decompress(path.read_bytes())
                return json.loads(raw) if as_json else raw
        last = None
        for attempt in range(self.retries):
            self._throttle()
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Encoding": "gzip", **(headers or {})})
            try:
                with urllib.request.urlopen(req, timeout=timeout or self.timeout) as r:
                    raw = r.read()
                    if r.headers.get("Content-Encoding") == "gzip":
                        raw = gzip.decompress(raw)
                self.requests += 1
                parsed = json.loads(raw) if as_json else raw  # parse before caching so a bad body is never cached
                if self.cache:
                    tmp = path.with_suffix(".tmp%d" % threading.get_ident())
                    tmp.write_bytes(gzip.compress(raw, 5))
                    tmp.replace(path)
                return parsed
            except urllib.error.HTTPError as e:
                body = e.read()[:500].decode("utf-8", "replace")
                last = HttpError(url, e.code, body)
                if e.code in (400, 401, 403, 404, 405, 407, 410, 422):
                    raise last  # the request itself is wrong or refused: retrying will not help
                delay = float(e.headers.get("Retry-After") or 0) or min(60, 2 ** attempt * 2)
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError, OSError) as e:
                last = HttpError(url, 0, repr(e))
                delay = min(60, 2 ** attempt * 2)
            time.sleep(delay)
        raise last


def write_source(payload):
    """Validate against the contract and write data/src/<source>.json. Returns the path."""
    from validate_source import validate  # local import: same folder

    errors, warnings, stats = validate(payload)
    for w in warnings[:40]:
        print("warning:", w)
    if errors:
        for e in errors[:60]:
            print("ERROR:", e)
        raise SystemExit(f"{len(errors)} contract errors; nothing written")
    SRC_DIR.mkdir(parents=True, exist_ok=True)
    path = SRC_DIR / (payload["source"] + ".json")
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)
    print(f"wrote {path} ({path.stat().st_size / 1e6:.2f} MB)", json.dumps(stats))
    return path
