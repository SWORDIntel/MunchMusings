#!/usr/bin/env python3
"""Phase 7: Marsupium profile, Dokki control, Geofabrik PBF download, Mapillary API check."""

import csv, json, time, urllib.request, urllib.parse, os, subprocess
from pathlib import Path
from collections import defaultdict

REPO = Path(__file__).resolve().parent.parent
ART = REPO / "artifacts" / "v0_1"
DATA = REPO / "artifacts" / "collection" / "raw" / "geofabrik"
DATA.mkdir(parents=True, exist_ok=True)
OVERPASS = "https://overpass-api.de/api/interpreter"
OSM_API = "https://api.openstreetmap.org/api/0.6"
MAPILLARY_API = "https://graph.mapillary.com"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]

def overpass_post(query, retries=2):
    data = urllib.parse.urlencode({"data": query}).encode()
    for a in range(retries):
        try:
            req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": UA}, method="POST")
            with urllib.request.urlopen(req, timeout=90) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as exc:
            if a == retries-1: raise
            time.sleep(10*(a+1))

def fetch_osm_changeset(cs_id):
    url = f"{OSM_API}/changeset/{cs_id}.json"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode())
            cs = data.get("changeset", {})
            return {
                "id": cs.get("id"), "uid": cs.get("uid"), "user": cs.get("user"),
                "created_at": cs.get("created_at"), "closed_at": cs.get("closed_at"),
                "tags": cs.get("tags", {}),
            }
    except Exception as exc:
        return {"id": cs_id, "error": str(exc)}

def fetch_user_changesets(uid, limit=100):
    url = f"{OSM_API}/changesets.json?user={uid}&limit={limit}"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            data = json.loads(r.read().decode())
            return data.get("changesets", [])
    except Exception as exc:
        print(f"  Failed: {exc}")
        return []

def fetch_user_detail(uid):
    """Fetch OSM user detail page."""
    url = f"{OSM_API}/user/{uid}.json"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode())
            return data.get("user", {})
    except Exception as exc:
        print(f"  User detail failed: {exc}")
        return {}

def collect_food_pois_with_meta(south, west, north, east):
    all_elems = []
    for tk, tv in TAGS:
        q = f'[out:json][timeout:60];node["{tk}"="{tv}"]({south},{west},{north},{east});out meta;'
        try:
            resp = overpass_post(q)
            elems = resp.get("elements", [])
            all_elems.extend(elems)
            print(f"    {tk}={tv}: {len(elems)}")
        except Exception as exc:
            print(f"    {tk}={tv}: FAILED: {exc}")
        time.sleep(3)
    return all_elems

def analyze_changesets(all_elems, label):
    by_year = defaultdict(lambda: defaultdict(int))
    for el in all_elems:
        ts = el.get("timestamp", "")
        cs = el.get("changeset", "")
        year = ts[:4] if ts else "unknown"
        by_year[year][cs] += 1

    results = {"label": label, "by_year": {y: sum(c.values()) for y, c in by_year.items()}}

    for year in ["2024", "2020", "2023", "2025"]:
        cs_year = by_year.get(year, {})
        if not cs_year:
            continue
        top_cs = sorted(cs_year.items(), key=lambda x: -x[1])[:10]
        print(f"\n  {label} {year}: {sum(cs_year.values())} POIs across {len(cs_year)} changesets")
        changeset_details = []
        for cs_id, count in top_cs:
            print(f"    changeset {cs_id}: {count} POIs ... ", end="", flush=True)
            meta = fetch_osm_changeset(cs_id)
            username = meta.get("user", "unknown")
            uid = meta.get("uid", "")
            print(f"user={username} (uid={uid})")
            changeset_details.append({"changeset_id": cs_id, "count": count, "user": username, "uid": uid})
            time.sleep(1)
        results[f"changesets_{year}"] = changeset_details

    # Unique contributors per year
    contributors_by_year = {}
    for year in ["2020", "2023", "2024", "2025"]:
        cs_year = by_year.get(year, {})
        if not cs_year:
            continue
        users = set()
        for cs_id in cs_year:
            meta = fetch_osm_changeset(cs_id)
            if meta.get("user"):
                users.add(meta["user"])
        contributors_by_year[year] = list(users)
        print(f"\n  {label} {year}: {len(users)} unique contributors")
        time.sleep(0.5)

    results["contributors_by_year"] = contributors_by_year
    users_2020 = set(contributors_by_year.get("2020", []))
    users_2024 = set(contributors_by_year.get("2024", []))
    overlap = users_2020 & users_2024
    new_2024 = users_2024 - users_2020
    results["contributor_overlap_2020_2024"] = {
        "shared": list(overlap), "new_in_2024": list(new_2024),
        "shared_count": len(overlap), "new_count": len(new_2024),
    }
    print(f"\n  {label} contributor overlap 2020->2024: {len(overlap)} shared, {len(new_2024)} new")
    return results


# === Step 1: Marsupium profile investigation ===
def step1_marsupium_profile():
    print("=== Step 1: Marsupium (uid=753289) profile investigation ===")
    uid = 753289

    # Fetch user detail
    user_detail = fetch_user_detail(uid)
    print(f"  User: {user_detail.get('display_name', 'Marsupium')}")
    print(f"  Account created: {user_detail.get('account_created', 'unknown')}")

    # Fetch changesets
    changesets = fetch_user_changesets(uid, limit=100)
    print(f"  Fetched {len(changesets)} changesets")

    by_year = defaultdict(int)
    by_month = defaultdict(int)
    bboxes = []
    comments = []
    sources = []

    for cs in changesets:
        created = cs.get("created_at", "")
        year = created[:4] if created else "unknown"
        month = created[:7] if created else "unknown"
        by_year[year] += 1
        by_month[month] += 1

        min_lat = cs.get("min_lat")
        max_lat = cs.get("max_lat")
        min_lon = cs.get("min_lon")
        max_lon = cs.get("max_lon")
        if min_lat and max_lat:
            lat = (float(min_lat) + float(max_lat)) / 2
            lon = (float(min_lon) + float(max_lon)) / 2
            bboxes.append({
                "changeset_id": cs.get("id"),
                "created_at": created,
                "center_lat": lat,
                "center_lon": lon,
                "comment": cs.get("tags", {}).get("comment", ""),
                "source": cs.get("tags", {}).get("source", ""),
                "created_by": cs.get("tags", {}).get("created_by", ""),
            })

        comment = cs.get("tags", {}).get("comment", "")
        source = cs.get("tags", {}).get("source", "")
        if comment: comments.append(comment)
        if source: sources.append(source)

    print(f"\n  Changesets by year:")
    for y in sorted(by_year.keys()):
        print(f"    {y}: {by_year[y]}")

    # Check if mapper is Egypt-focused or global
    egypt_count = sum(1 for b in bboxes if 22.0 < b["center_lat"] < 32.0 and 25.0 < b["center_lon"] < 35.0)
    print(f"\n  Egypt-area changesets: {egypt_count}/{len(bboxes)}")
    print(f"\n  Comments (first 10):")
    for c in comments[:10]:
        print(f"    {c}")
    print(f"\n  Sources (first 5):")
    for s in sources[:5]:
        print(f"    {s}")

    # Check account age — is this an experienced mapper?
    account_created = user_detail.get("account_created", "")
    print(f"\n  Account created: {account_created}")
    if account_created:
        # Calculate years of experience
        from datetime import datetime
        try:
            created_date = datetime.fromisoformat(account_created.replace("Z", "+00:00"))
            now = datetime.now(created_date.tzinfo)
            years = (now - created_date).days / 365.25
            print(f"  Years of experience: {years:.1f}")
        except:
            pass

    result = {
        "uid": uid,
        "username": "Marsupium",
        "account_created": account_created,
        "total_changesets_fetched": len(changesets),
        "by_year": dict(by_year),
        "by_month": dict(by_month),
        "egypt_area_changesets": egypt_count,
        "bboxes": bboxes[:20],
        "comments": comments[:20],
        "sources": sources[:10],
    }
    (ART / "marsupium-profile.json").write_text(json.dumps(result, indent=2))
    print(f"\n  Saved: {ART / 'marsupium-profile.json'}")
    return result


# === Step 2: Dokki changeset analysis ===
def step2_dokki_control():
    print("\n=== Step 2: Dokki changeset analysis (additional control) ===")
    # Dokki bbox: approximately 30.02-30.05, 31.19-31.22
    elems = collect_food_pois_with_meta(30.02, 31.19, 30.05, 31.22)
    print(f"  Total: {len(elems)} POIs")
    result = analyze_changesets(elems, "Dokki")
    (ART / "dokki-changeset-usernames.json").write_text(json.dumps(result, indent=2))
    print(f"  Saved: {ART / 'dokki-changeset-usernames.json'}")
    return result


# === Step 3: Geofabrik PBF download ===
def step3_geofabrik_download():
    print("\n=== Step 3: Geofabrik Egypt PBF download ===")
    pbf_url = "https://download.geofabrik.de/africa/egypt-latest.osm.pbf"
    pbf_path = DATA / "egypt-latest.osm.pbf"

    if pbf_path.exists() and pbf_path.stat().st_size > 100000000:
        print(f"  PBF already exists: {pbf_path} ({pbf_path.stat().st_size / 1e6:.1f} MB)")
        return {"path": str(pbf_path), "size_mb": pbf_path.stat().st_size / 1e6, "cached": True}

    print(f"  Downloading {pbf_url} ...")
    try:
        req = urllib.request.Request(pbf_url, headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=300) as r:
            total = int(r.headers.get("Content-Length", 0))
            downloaded = 0
            with open(pbf_path, "wb") as f:
                while True:
                    chunk = r.read(1024 * 1024)  # 1MB chunks
                    if not chunk:
                        break
                    f.write(chunk)
                    downloaded += len(chunk)
                    if total > 0:
                        pct = downloaded * 100 / total
                        if downloaded % (10 * 1024 * 1024) < 1024 * 1024:  # Print every ~10MB
                            print(f"    {downloaded / 1e6:.1f} / {total / 1e6:.1f} MB ({pct:.0f}%)")

        size_mb = pbf_path.stat().st_size / 1e6
        print(f"  Downloaded: {pbf_path} ({size_mb:.1f} MB)")

        # Check if osmium or osmosis is available for filtering
        tools = {}
        for tool in ["osmium", "osmosis", "ogr2ogr"]:
            try:
                result = subprocess.run([tool, "--version"], capture_output=True, timeout=5)
                tools[tool] = {"available": True, "version": result.stdout.decode()[:100]}
                print(f"  {tool}: available")
            except:
                tools[tool] = {"available": False}
                print(f"  {tool}: not available")

        return {"path": str(pbf_path), "size_mb": size_mb, "tools": tools, "cached": False}
    except Exception as exc:
        print(f"  Download failed: {exc}")
        return {"error": str(exc)}


# === Step 4: Mapillary API check ===
def step4_mapillary_api():
    print("\n=== Step 4: Mapillary API check for Imbaba ===")
    # Mapillary Graph API requires client token
    # Try without token first to see what happens
    # Imbaba bbox: 30.04, 31.20, 30.08, 31.24

    # Check if there's a MAPILLARY_TOKEN env var
    token = os.environ.get("MAPILLARY_TOKEN", "")

    if not token:
        print("  No MAPILLARY_TOKEN env var found")
        print("  Trying public endpoint...")

        # Try the tiles endpoint which doesn't require auth
        # Mapillary image tiles are at: https://tiles.mapillary.com/maps/vtp/mly1_public/2/{z}/{x}/{y}
        # At zoom level 14, we can check if there are tiles for Imbaba

        # Imbaba center: ~30.06, 31.22
        # At z=14, tile x = int((31.22 + 180) / 360 * 2^14) = int(211.22/360 * 16384) = int(9625) = 9625
        # tile y = int((1 - ln(tan(30.06 * pi/180) + 1/cos(30.06 * pi/180)) / pi) / 2 * 2^14)

        import math
        lat, lon = 30.06, 31.22
        z = 14
        n = 2 ** z
        x = int((lon + 180.0) / 360.0 * n)
        lat_rad = math.radians(lat)
        y = int((1.0 - math.log(math.tan(lat_rad) + 1.0/math.cos(lat_rad)) / math.pi) / 2.0 * n)

        tile_url = f"https://tiles.mapillary.com/maps/vtp/mly1_public/2/{z}/{x}/{y}"
        print(f"  Checking tile: {tile_url}")

        try:
            req = urllib.request.Request(tile_url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=15) as r:
                content = r.read()
                print(f"  Tile response: {len(content)} bytes, status={r.status}")
                print(f"  Content type: {r.headers.get('Content-Type')}")

                # If it's a protobuf tile, we can check if it has features
                if len(content) > 0:
                    print(f"  Tile has data — Mapillary imagery likely exists in Imbaba area")
                    return {"tile_url": tile_url, "has_data": True, "size": len(content)}
                else:
                    print(f"  Empty tile — no Mapillary imagery in this area")
                    return {"tile_url": tile_url, "has_data": False, "size": 0}
        except Exception as exc:
            print(f"  Tile check failed: {exc}")
            # Try multiple zoom levels
            for z in [13, 15, 16]:
                n = 2 ** z
                x = int((lon + 180.0) / 360.0 * n)
                y = int((1.0 - math.log(math.tan(lat_rad) + 1.0/math.cos(lat_rad)) / math.pi) / 2.0 * n)
                tile_url = f"https://tiles.mapillary.com/maps/vtp/mly1_public/2/{z}/{x}/{y}"
                try:
                    req = urllib.request.Request(tile_url, headers={"User-Agent": UA})
                    with urllib.request.urlopen(req, timeout=10) as r:
                        content = r.read()
                        if len(content) > 0:
                            print(f"  z={z}: {len(content)} bytes — has data")
                            return {"tile_url": tile_url, "zoom": z, "has_data": True, "size": len(content)}
                        else:
                            print(f"  z={z}: empty")
                except Exception as exc2:
                    print(f"  z={z}: failed: {exc2}")

            return {"error": "All tile checks failed", "token_required": True}
    else:
        # Use token to query Graph API
        # Query for images in Imbaba bbox
        bbox = "30.04,31.20,30.08,31.24"
        url = f"{MAPILLARY_API}/images?bbox={bbox}&fields=id,thumb_256_url,captured_at&limit=10"
        req = urllib.request.Request(url, headers={"Authorization": f"OAuth {token}", "User-Agent": UA})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                data = json.loads(r.read().decode())
                images = data.get("data", [])
                print(f"  Found {len(images)} images in Imbaba bbox")
                for img in images[:5]:
                    print(f"    {img.get('id')} captured={img.get('captured_at')}")
                return {"images": images, "count": len(images)}
        except Exception as exc:
            print(f"  API query failed: {exc}")
            return {"error": str(exc)}


def main():
    print("Phase 7 collection...\n")
    s1 = step1_marsupium_profile()
    s2 = step2_dokki_control()
    s3 = step3_geofabrik_download()
    s4 = step4_mapillary_api()

    summary = {
        "marsupium_profile": s1,
        "dokki_control": s2,
        "geofabrik_download": s3,
        "mapillary_api": s4,
    }
    (ART / "phase7-collection-summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nSaved: {ART / 'phase7-collection-summary.json'}")

if __name__ == "__main__":
    main()
