"""OSM API: bulk changeset fetch, user profiles, disk cache, mapper classification."""

from __future__ import annotations

import json
import os
import time
import subprocess
import socket
import urllib.request
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone

OSM_API = "https://api.openstreetmap.org/api/0.6"
OVERPASS_ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://overpass.openstreetmap.fr/api/interpreter",
    "https://overpass.osm.ch/api/interpreter",
]
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
REPO = Path(__file__).resolve().parent.parent.parent

# SSH tunnel config loaded from .env
_SSH_SERVERS: list[dict] = []
_SSH_TUNNELS: list[tuple[subprocess.Popen, int]] = []  # (process, local_port)


def _load_ssh_servers() -> list[dict]:
    """Load SSH server configs from smartcon .env file."""
    env_paths = [
        Path.home() / "Documents" / "smartcon" / ".env",
        Path("/home/john/Documents/smartcon/.env"),
    ]
    servers = []
    for env_path in env_paths:
        if not env_path.exists():
            continue
        for line in env_path.read_text().splitlines():
            line = line.strip()
            if not line.startswith("REMOTE_SERVER_") or "=" not in line:
                continue
            key, val = line.split("=", 1)
            val = val.strip().strip('"')
            # Format: ip:port:user:auth
            parts = val.split(":")
            if len(parts) < 4:
                continue
            ip, ssh_port, user, auth = parts[0], parts[1], parts[2], parts[3]
            servers.append({
                "name": key.replace("REMOTE_SERVER_", ""),
                "ip": ip,
                "ssh_port": int(ssh_port),
                "user": user,
                "key": auth.replace("~", str(Path.home())),
            })
    return servers


def _open_ssh_tunnel(server: dict, remote_host: str, remote_port: int) -> int | None:
    """Open an SSH tunnel through a remote server. Returns local port or None."""
    local_port = _find_free_port()
    if local_port is None:
        return None
    cmd = [
        "ssh", "-N", "-L",
        f"{local_port}:{remote_host}:{remote_port}",
        "-p", str(server["ssh_port"]),
        "-i", server["key"],
        "-o", "StrictHostKeyChecking=no",
        "-o", "ConnectTimeout=10",
        f"{server['user']}@{server['ip']}",
    ]
    try:
        proc = subprocess.Popen(
            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        time.sleep(3)  # Wait for tunnel to establish
        if proc.poll() is not None:
            stderr = proc.stderr.read().decode() if proc.stderr else ""
            print(f"    SSH tunnel to {server['name']} failed: {stderr.strip()}")
            return None
        _SSH_TUNNELS.append((proc, local_port))
        print(f"    SSH tunnel via {server['name']} ({server['ip']}) -> localhost:{local_port}")
        return local_port
    except Exception as exc:
        print(f"    SSH tunnel setup error: {exc}")
        return None


def _find_free_port() -> int | None:
    """Find a free local port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


def _close_ssh_tunnels() -> None:
    """Close all SSH tunnels."""
    for proc, port in _SSH_TUNNELS:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
    _SSH_TUNNELS.clear()


def overpass_post(query: str, retries: int = 5) -> dict:
    """Post a query to Overpass API with aggressive retry, multiple endpoints, and SSH tunnel fallback.
    
    Retry strategy:
    1. Try each Overpass endpoint directly with exponential backoff
    2. If all endpoints fail, try SSH tunnel through remote servers
    3. If tunnel succeeds, route requests through it
    """
    data = urllib.parse.urlencode({"data": query}).encode()
    
    # Phase 1: Try each endpoint directly with aggressive retry
    for endpoint_idx, endpoint in enumerate(OVERPASS_ENDPOINTS):
        for attempt in range(retries):
            try:
                req = urllib.request.Request(endpoint, data=data, headers={"User-Agent": UA}, method="POST")
                timeout = min(30 + (attempt * 15), 120)  # 30, 45, 60, 75, 90s
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    return json.loads(r.read().decode("utf-8"))
            except Exception as exc:
                if attempt < retries - 1:
                    wait = 5 * (2 ** attempt) + (endpoint_idx * 3)  # 5, 10, 20, 40, 80s + endpoint offset
                    print(f"    Overpass {endpoint.split('/')[2]} attempt {attempt+1}/{retries} failed: {exc}; retry in {wait}s")
                    time.sleep(wait)
                else:
                    print(f"    Overpass {endpoint.split('/')[2]} exhausted after {retries} attempts")
    
    # Phase 2: Try SSH tunnel through remote servers
    global _SSH_SERVERS
    if not _SSH_SERVERS:
        _SSH_SERVERS = _load_ssh_servers()
    
    if _SSH_SERVERS:
        print(f"    All direct Overpass endpoints failed. Trying {_SSH_SERVERS.__len__()} SSH tunnel servers...")
        for server in _SSH_SERVERS:
            # Parse the Overpass endpoint to get host/port
            for endpoint in OVERPASS_ENDPOINTS:
                from urllib.parse import urlparse
                parsed = urlparse(endpoint)
                remote_host = parsed.hostname
                remote_port = parsed.port or (443 if parsed.scheme == "https" else 80)
                
                local_port = _open_ssh_tunnel(server, remote_host, remote_port)
                if local_port is None:
                    continue
                
                # Try request through tunnel (use http since SSH tunnel handles encryption)
                tunnel_url = f"http://localhost:{local_port}{parsed.path}"
                for attempt in range(3):
                    try:
                        req = urllib.request.Request(tunnel_url, data=data, headers={
                            "User-Agent": UA,
                            "Host": remote_host,  # Preserve original Host header
                        }, method="POST")
                        with urllib.request.urlopen(req, timeout=120) as r:
                            result = json.loads(r.read().decode("utf-8"))
                            print(f"    Overpass via SSH tunnel ({server['name']}) succeeded!")
                            return result
                    except Exception as exc:
                        if attempt < 2:
                            print(f"    Tunnel attempt {attempt+1}/3 via {server['name']} failed: {exc}; retry in 10s")
                            time.sleep(10)
                        else:
                            print(f"    Tunnel via {server['name']} exhausted")
                
                # Close this tunnel before trying next server
                _close_ssh_tunnels()
    
    # All attempts failed
    raise RuntimeError(f"All Overpass endpoints and SSH tunnels failed after {retries} retries each")


def overpass_fetch_changeset_ids(
    south: float, west: float, north: float, east: float,
    tags: list[tuple[str, str]],
) -> dict[int, int]:
    """Fetch food POI changeset IDs via Overpass (fallback when PBF has c0).
    
    Returns a mapping of osm_id -> changeset_id.
    """
    tag_queries = []
    for tk, tv in tags:
        tag_queries.append(f'node["{tk}"="{tv}"]({south},{west},{north},{east})')
    union = ";".join(tag_queries)
    query = f'[out:json][timeout:90];({union};);out meta;'
    
    resp = overpass_post(query)
    result = {}
    for el in resp.get("elements", []):
        cs = el.get("changeset", 0)
        if cs:
            result[el["id"]] = cs
    return result


@dataclass
class ChangesetMeta:
    id: int
    uid: int
    user: str
    created_at: str
    closed_at: str
    tags: dict[str, str] = field(default_factory=dict)

    @property
    def year(self) -> str:
        return self.created_at[:4] if self.created_at else ""

    @property
    def comment(self) -> str:
        return self.tags.get("comment", "")

    @property
    def source(self) -> str:
        return self.tags.get("source", "")


@dataclass
class MapperProfile:
    uid: int
    username: str
    account_created: str
    total_changesets_fetched: int = 0
    by_year: dict[str, int] = field(default_factory=dict)
    zone_area_changesets: int = 0
    comments: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)
    classification: str = "unknown"  # local, remote, campaign, unknown
    classification_reason: str = ""

    @property
    def years_experience(self) -> float:
        if not self.account_created:
            return 0.0
        try:
            created = datetime.fromisoformat(
                self.account_created.replace("Z", "+00:00")
            )
            now = datetime.now(timezone.utc)
            return (now - created).days / 365.25
        except Exception:
            return 0.0


class OSMApiClient:
    """OSM API client with bulk fetch and disk caching."""

    def __init__(self, cache_dir: Path | None = None):
        self.cache_dir = cache_dir or REPO / "munchpipe" / "cache"
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self._cs_cache: dict[int, ChangesetMeta] = {}
        self._user_cache: dict[int, MapperProfile] = {}
        self._load_cache()

    def _cs_cache_path(self) -> Path:
        return self.cache_dir / "changesets.json"

    def _user_cache_path(self) -> Path:
        return self.cache_dir / "users.json"

    def _load_cache(self) -> None:
        cs_path = self._cs_cache_path()
        if cs_path.exists():
            raw = json.loads(cs_path.read_text())
            for k, v in raw.items():
                self._cs_cache[int(k)] = ChangesetMeta(
                    id=v["id"], uid=v["uid"], user=v["user"],
                    created_at=v["created_at"], closed_at=v.get("closed_at", ""),
                    tags=v.get("tags", {}),
                )
        user_path = self._user_cache_path()
        if user_path.exists():
            raw = json.loads(user_path.read_text())
            for k, v in raw.items():
                self._user_cache[int(k)] = MapperProfile(
                    uid=v["uid"], username=v["username"],
                    account_created=v["account_created"],
                    total_changesets_fetched=v.get("total_changesets_fetched", 0),
                    by_year=v.get("by_year", {}),
                    zone_area_changesets=v.get("zone_area_changesets", v.get("egypt_area_changesets", 0)),
                    comments=v.get("comments", []),
                    sources=v.get("sources", []),
                    classification=v.get("classification", "unknown"),
                    classification_reason=v.get("classification_reason", ""),
                )

    def _save_cache(self) -> None:
        self._cs_cache_path().write_text(json.dumps(
            {str(k): {
                "id": v.id, "uid": v.uid, "user": v.user,
                "created_at": v.created_at, "closed_at": v.closed_at,
                "tags": v.tags,
            } for k, v in self._cs_cache.items()},
            indent=2,
        ))
        self._user_cache_path().write_text(json.dumps(
            {str(k): {
                "uid": v.uid, "username": v.username,
                "account_created": v.account_created,
                "total_changesets_fetched": v.total_changesets_fetched,
                "by_year": v.by_year,
                "zone_area_changesets": v.zone_area_changesets,
                "comments": v.comments,
                "sources": v.sources,
                "classification": v.classification,
                "classification_reason": v.classification_reason,
            } for k, v in self._user_cache.items()},
            indent=2,
        ))

    def _http_get(self, url: str, timeout: int = 30) -> bytes:
        req = urllib.request.Request(url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.read()

    def fetch_changesets_bulk(self, cs_ids: list[int]) -> dict[int, ChangesetMeta]:
        """Fetch changeset metadata in bulk (OSM API supports up to 100 per request)."""
        result = {}
        # Filter out cached ones
        uncached = [cid for cid in cs_ids if cid not in self._cs_cache]
        cached = {cid: self._cs_cache[cid] for cid in cs_ids if cid in self._cs_cache}
        result.update(cached)

        # Fetch uncached in batches of 100
        for i in range(0, len(uncached), 100):
            batch = uncached[i:i + 100]
            cs_str = ",".join(str(cid) for cid in batch)
            url = f"{OSM_API}/changesets.json?changesets={cs_str}"
            try:
                data = json.loads(self._http_get(url, timeout=30).decode())
                for cs in data.get("changesets", []):
                    meta = ChangesetMeta(
                        id=cs.get("id", 0),
                        uid=cs.get("uid", 0),
                        user=cs.get("user", ""),
                        created_at=cs.get("created_at", ""),
                        closed_at=cs.get("closed_at", ""),
                        tags=cs.get("tags", {}),
                    )
                    self._cs_cache[meta.id] = meta
                    result[meta.id] = meta
                print(f"    Bulk fetch: {len(batch)} changesets -> {len(data.get('changesets', []))} results")
            except Exception as exc:
                print(f"    Bulk fetch failed for {len(batch)} changesets: {exc}")
                # Fallback: fetch individually
                for cid in batch:
                    try:
                        url_single = f"{OSM_API}/changeset/{cid}.json"
                        data = json.loads(self._http_get(url_single, timeout=15).decode())
                        cs = data.get("changeset", {})
                        meta = ChangesetMeta(
                            id=cs.get("id", cid),
                            uid=cs.get("uid", 0),
                            user=cs.get("user", ""),
                            created_at=cs.get("created_at", ""),
                            closed_at=cs.get("closed_at", ""),
                            tags=cs.get("tags", {}),
                        )
                        self._cs_cache[cid] = meta
                        result[cid] = meta
                    except Exception as exc2:
                        print(f"    Individual fetch {cid} failed: {exc2}")
            if i + 100 < len(uncached):
                time.sleep(1)

        self._save_cache()
        return result

    def fetch_user_detail(self, uid: int) -> dict:
        """Fetch OSM user detail."""
        url = f"{OSM_API}/user/{uid}.json"
        try:
            data = json.loads(self._http_get(url, timeout=15).decode())
            return data.get("user", {})
        except Exception:
            return {}

    def fetch_user_changesets(self, uid: int, limit: int = 100) -> list[dict]:
        """Fetch recent changesets for a user."""
        url = f"{OSM_API}/changesets.json?user={uid}&limit={limit}"
        try:
            data = json.loads(self._http_get(url, timeout=30).decode())
            return data.get("changesets", [])
        except Exception:
            return []

    def get_mapper_profile(self, uid: int, username: str = "", zone_bbox: tuple[float, float, float, float] | None = None) -> MapperProfile:
        """Get or fetch a mapper profile with classification.
        
        Args:
            zone_bbox: (south, west, north, east) for zone-specific activity assessment.
                       If None, defaults to Egypt bbox for backward compatibility.
        """
        if uid in self._user_cache:
            return self._user_cache[uid]

        user_detail = self.fetch_user_detail(uid)
        account_created = user_detail.get("account_created", "")
        display_name = user_detail.get("display_name", username)

        changesets = self.fetch_user_changesets(uid, limit=100)
        by_year: dict[str, int] = defaultdict(int)
        zone_count = 0
        comments = []
        sources = []

        # Default to Egypt bbox for backward compatibility
        bbox = zone_bbox or (22.0, 25.0, 32.0, 35.0)
        south, west, north, east = bbox

        for cs in changesets:
            created = cs.get("created_at", "")
            year = created[:4] if created else "unknown"
            by_year[year] += 1

            min_lat = cs.get("min_lat")
            max_lat = cs.get("max_lat")
            min_lon = cs.get("min_lon")
            max_lon = cs.get("max_lon")
            if min_lat and max_lat:
                lat = (float(min_lat) + float(max_lat)) / 2
                lon = (float(min_lon) + float(max_lon)) / 2
                if south <= lat <= north and west <= lon <= east:
                    zone_count += 1

            comment = cs.get("tags", {}).get("comment", "")
            source = cs.get("tags", {}).get("source", "")
            if comment:
                comments.append(comment)
            if source:
                sources.append(source)

        profile = MapperProfile(
            uid=uid,
            username=display_name,
            account_created=account_created,
            total_changesets_fetched=len(changesets),
            by_year=dict(by_year),
            zone_area_changesets=zone_count,
            comments=comments[:20],
            sources=sources[:10],
        )

        # Classify mapper
        profile.classification, profile.classification_reason = classify_mapper(profile)
        self._user_cache[uid] = profile
        self._save_cache()
        return profile


def classify_mapper(profile: MapperProfile) -> tuple[str, str]:
    """Classify a mapper as local, remote, campaign, or unknown.

    Uses zone_area_changesets (zone-specific bbox) to determine if a mapper
    is active in the zone's region. Heuristics derived from Phase 5-8 analysis.
    """
    total = profile.total_changesets_fetched
    if total == 0:
        return "unknown", "No changesets fetched"

    zone_pct = profile.zone_area_changesets / total * 100
    years_exp = profile.years_experience

    # Check for aerial imagery / remote sources
    remote_sources = {"esri world imagery", "mapbox satellite", "aerial imagery", "bing"}
    has_remote_source = any(
        any(rs in s.lower() for rs in remote_sources)
        for s in profile.sources
    )

    has_survey = any("survey" in s.lower() for s in profile.sources)

    if zone_pct >= 50:
        if has_survey:
            return "local", f"Zone-active ({zone_pct:.0f}%) with survey source"
        return "local", f"Zone-active ({zone_pct:.0f}%)"

    if zone_pct == 0 and has_remote_source:
        return "remote", f"0 zone changesets, uses remote imagery sources"

    if zone_pct == 0 and years_exp > 5:
        return "remote", f"0 zone changesets, {years_exp:.0f}yr experienced mapper"

    if zone_pct < 10 and total > 50:
        return "campaign", f"Low zone activity ({zone_pct:.0f}%), likely one-time import"

    if zone_pct < 10:
        return "remote", f"Low zone activity ({zone_pct:.0f}%)"

    return "unknown", f"Zone activity {zone_pct:.0f}%, inconclusive"


def enrich_district_changesets(
    pbf_result,
    client: OSMApiClient,
    district=None,
    zone=None,
) -> dict:
    """Enrich a DistrictPBFResult with changeset usernames and mapper profiles.
    
    If PBF has no changeset IDs (c0 from Geofabrik), falls back to Overpass
    to fetch changeset IDs by osm_id.
    """
    # Check if PBF has real changeset IDs
    has_changesets = any(poi.changeset > 0 for poi in pbf_result.food_pois)
    
    if not has_changesets and district is not None and zone is not None:
        # Fallback: fetch changeset IDs from Overpass
        print(f"    PBF has no changeset IDs, fetching from Overpass for {pbf_result.district_name} ...")
        try:
            osm_to_cs = overpass_fetch_changeset_ids(
                district.south, district.west, district.north, district.east,
                zone.tags,
            )
            # Update POI changeset IDs
            for poi in pbf_result.food_pois:
                if poi.osm_id in osm_to_cs:
                    poi.changeset = osm_to_cs[poi.osm_id]
            # Rebuild by_changeset
            from .pbf import FoodPOI
            pbf_result.by_changeset = {}
            for poi in pbf_result.food_pois:
                if poi.changeset:
                    pbf_result.by_changeset[poi.changeset] = pbf_result.by_changeset.get(poi.changeset, 0) + 1
            print(f"    Overpass returned {len(osm_to_cs)} changeset IDs")
        except Exception as exc:
            print(f"    Overpass fallback failed: {exc}")
    
    cs_ids = list(pbf_result.by_changeset.keys())
    if not cs_ids:
        return {"contributors_by_year": {}, "mapper_profiles": {}}

    print(f"    Fetching {len(cs_ids)} changesets for {pbf_result.district_name} ...")
    cs_metas = client.fetch_changesets_bulk(cs_ids)

    # Group contributors by year
    contributors_by_year: dict[str, set[str]] = defaultdict(set)
    uid_by_year: dict[str, set[int]] = defaultdict(set)

    for poi in pbf_result.food_pois:
        cs_meta = cs_metas.get(poi.changeset)
        if cs_meta and cs_meta.user:
            contributors_by_year[poi.year].add(cs_meta.user)
            uid_by_year[poi.year].add(cs_meta.uid)

    # Fetch profiles for all unique uids
    all_uids = set()
    for uids in uid_by_year.values():
        all_uids.update(uids)

    # Compute zone bbox from all districts for mapper classification
    zone_bbox = None
    if zone is not None:
        all_bboxes = [d.bbox for d in zone.districts]
        if all_bboxes:
            souths = [b[0] for b in all_bboxes]
            wests = [b[1] for b in all_bboxes]
            norths = [b[2] for b in all_bboxes]
            easts = [b[3] for b in all_bboxes]
            zone_bbox = (min(souths), min(wests), max(norths), max(easts))

    mapper_profiles = {}
    for uid in all_uids:
        if uid == 0:
            continue
        # Find username from changesets
        username = ""
        for cs_meta in cs_metas.values():
            if cs_meta.uid == uid:
                username = cs_meta.user
                break
        profile = client.get_mapper_profile(uid, username, zone_bbox=zone_bbox)
        mapper_profiles[uid] = {
            "username": profile.username,
            "classification": profile.classification,
            "classification_reason": profile.classification_reason,
            "years_experience": round(profile.years_experience, 1),
            "zone_area_changesets": profile.zone_area_changesets,
            "total_changesets_fetched": profile.total_changesets_fetched,
        }

    # Compute campaign dominance per year
    campaign_by_year = {}
    for year, users in contributors_by_year.items():
        if not users:
            continue
        # Count POIs per user per year
        user_poi_counts = defaultdict(int)
        for poi in pbf_result.food_pois:
            if poi.year != year:
                continue
            cs_meta = cs_metas.get(poi.changeset)
            if cs_meta and cs_meta.user:
                user_poi_counts[cs_meta.user] += 1
        total_year = sum(user_poi_counts.values())
        if total_year == 0:
            continue
        top_user = max(user_poi_counts, key=user_poi_counts.get)
        top_pct = user_poi_counts[top_user] / total_year * 100
        campaign_by_year[year] = {
            "top_user": top_user,
            "top_count": user_poi_counts[top_user],
            "top_pct": round(top_pct, 1),
            "is_campaign": top_pct >= 50,
        }

    return {
        "contributors_by_year": {y: sorted(u) for y, u in contributors_by_year.items()},
        "contributor_counts_by_year": {y: len(u) for y, u in contributors_by_year.items()},
        "mapper_profiles": mapper_profiles,
        "campaign_by_year": campaign_by_year,
    }
