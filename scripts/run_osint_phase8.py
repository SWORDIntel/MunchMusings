#!/usr/bin/env python3
"""Phase 8: BartemX/tanzwiese profiles, osmium temporal extraction, food POI names/tags analysis."""

import json, time, urllib.request, subprocess, re
from pathlib import Path
from collections import defaultdict, Counter

REPO = Path(__file__).resolve().parent.parent
ART = REPO / "artifacts" / "v0_1"
PBF = REPO / "artifacts" / "collection" / "raw" / "geofabrik" / "imbaba.osm.pbf"
OSM_API = "https://api.openstreetmap.org/api/0.6"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"

def fetch_user_detail(uid):
    url = f"{OSM_API}/user/{uid}.json"
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            data = json.loads(r.read().decode())
            return data.get("user", {})
    except Exception as exc:
        print(f"  User detail failed: {exc}")
        return {}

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

def investigate_mapper(uid, name):
    print(f"\n=== {name} (uid={uid}) profile ===")
    user_detail = fetch_user_detail(uid)
    account_created = user_detail.get("account_created", "unknown")
    print(f"  Account created: {account_created}")

    changesets = fetch_user_changesets(uid, limit=100)
    print(f"  Fetched {len(changesets)} changesets")

    by_year = defaultdict(int)
    egypt_count = 0
    comments = []
    sources = []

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
            if 22.0 < lat < 32.0 and 25.0 < lon < 35.0:
                egypt_count += 1

        comment = cs.get("tags", {}).get("comment", "")
        source = cs.get("tags", {}).get("source", "")
        if comment: comments.append(comment)
        if source: sources.append(source)

    print(f"  By year: {dict(by_year)}")
    print(f"  Egypt-area changesets: {egypt_count}/{len(changesets)}")
    print(f"  Comments (first 10):")
    for c in comments[:10]:
        print(f"    {c}")
    print(f"  Sources (first 5):")
    for s in sources[:5]:
        print(f"    {s}")

    if account_created:
        from datetime import datetime, timezone
        try:
            created_date = datetime.fromisoformat(account_created.replace("Z", "+00:00"))
            now = datetime.now(timezone.utc)
            years = (now - created_date).days / 365.25
            print(f"  Years of experience: {years:.1f}")
        except:
            pass

    result = {
        "uid": uid, "username": name, "account_created": account_created,
        "total_changesets": len(changesets), "by_year": dict(by_year),
        "egypt_area_changesets": egypt_count, "comments": comments[:20], "sources": sources[:10],
    }
    return result


def step1_mapper_profiles():
    print("=== Step 1: BartemX and tanzwiese profiles ===")
    bartemx = investigate_mapper(15967370, "BartemX")
    (ART / "bartemx-profile.json").write_text(json.dumps(bartemx, indent=2))

    tanzwiese = investigate_mapper(10107184, "tanzwiese")
    (ART / "tanzwiese-profile.json").write_text(json.dumps(tanzwiese, indent=2))

    return {"bartemx": bartemx, "tanzwiese": tanzwiese}


def step2_osmium_temporal_extraction():
    print("\n=== Step 2: Osmium temporal extraction from Geofabrik Imbaba PBF ===")
    # Extract all food POIs with timestamps using osmium
    cmd = [
        "osmium", "tags-filter", str(PBF),
        "shop=bakery", "shop=convenience", "shop=supermarket",
        "amenity=cafe", "shop=confectionery",
        "-f", "opl", "-o", "-"
    ]
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        lines = result.stdout.strip().split("\n")
        print(f"  Extracted {len(lines)} food POIs from PBF")

        # Parse OPL format: n{id} v{ver} dV c{changeset} t{timestamp} i{uid} u{user} T{tags} x{lon} y{lat}
        by_year = defaultdict(int)
        food_pois = []

        for line in lines:
            if not line.startswith("n"):
                continue
            # Extract timestamp
            ts_match = re.search(r't(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)', line)
            # Extract tags
            tags_match = re.search(r'T(.+?)(?:\s+x|$)', line)
            # Extract coordinates
            x_match = re.search(r'x([\d.]+)', line)
            y_match = re.search(r'y([\d.]+)', line)

            if ts_match:
                ts = ts_match.group(1)
                year = ts[:4]
                by_year[year] += 1

                tags = tags_match.group(1) if tags_match else ""
                lat = y_match.group(1) if y_match else ""
                lon = x_match.group(1) if x_match else ""

                # Parse name from tags
                name_match = re.search(r'name=([^,]+)', tags)
                name = name_match.group(1).replace("%20", " ") if name_match else ""
                shop_match = re.search(r'shop=([^,]+)', tags)
                shop = shop_match.group(1) if shop_match else ""
                amenity_match = re.search(r'amenity=([^,]+)', tags)
                amenity = amenity_match.group(1) if amenity_match else ""
                cuisine_match = re.search(r'cuisine=([^,]+)', tags)
                cuisine = cuisine_match.group(1).replace("%20", " ") if cuisine_match else ""

                food_pois.append({
                    "timestamp": ts, "year": year, "name": name,
                    "shop": shop, "amenity": amenity, "cuisine": cuisine,
                    "lat": lat, "lon": lon,
                })

        print(f"\n  Food POIs by year (from PBF):")
        for y in sorted(by_year.keys()):
            print(f"    {y}: {by_year[y]}")

        # Post-2023 analysis
        post_2023 = sum(v for y, v in by_year.items() if y >= "2023")
        total = sum(by_year.values())
        print(f"\n  Total: {total}, Post-2023: {post_2023} ({post_2023/total*100:.1f}%)")

        # Save
        result_data = {
            "total_food_pois": total,
            "by_year": dict(by_year),
            "post_2023": post_2023,
            "post_2023_pct": round(post_2023 / total * 100, 1) if total else 0,
            "food_pois": food_pois,
        }
        (ART / "imbaba-pbf-temporal.json").write_text(json.dumps(result_data, indent=2))
        print(f"  Saved: {ART / 'imbaba-pbf-temporal.json'}")
        return result_data

    except Exception as exc:
        print(f"  FAILED: {exc}")
        return {"error": str(exc)}


def step3_food_poi_names_analysis():
    print("\n=== Step 3: Food POI names/tags analysis for Sudanese cuisine indicators ===")

    # Load the temporal data
    temporal = json.loads((ART / "imbaba-pbf-temporal.json").read_text())
    pois = temporal.get("food_pois", [])

    # Analyze names for Sudanese/Arabic indicators
    sudanese_keywords = ["sudan", "sudanes", "khartoum", "oubre", "ful", "kisra", "asida", "bukari"]
    arabic_food_keywords = ["bakery", "bread", "furn", "khabbaz", "samolina"]

    named_pois = [p for p in pois if p["name"]]
    print(f"  Total food POIs: {len(pois)}")
    print(f"  Named food POIs: {len(named_pois)}")

    # Count by shop type
    shop_types = Counter()
    for p in pois:
        if p["shop"]:
            shop_types[f"shop={p['shop']}"] += 1
        elif p["amenity"]:
            shop_types[f"amenity={p['amenity']}"] += 1
    print(f"\n  Shop types:")
    for t, c in shop_types.most_common():
        print(f"    {t}: {c}")

    # Check for Sudanese cuisine indicators
    sudanese_matches = []
    for p in named_pois:
        name_lower = p["name"].lower()
        for kw in sudanese_keywords:
            if kw in name_lower:
                sudanese_matches.append(p)
                break

    print(f"\n  Sudanese keyword matches in names: {len(sudanese_matches)}")
    for m in sudanese_matches:
        print(f"    {m['name']} ({m['shop'] or m['amenity']}) — {m['year']}")

    # Check cuisine tags
    cuisine_tags = [p for p in pois if p["cuisine"]]
    print(f"\n  POIs with cuisine tag: {len(cuisine_tags)}")
    cuisine_types = Counter()
    for p in cuisine_tags:
        cuisine_types[p["cuisine"]] += 1
    for t, c in cuisine_types.most_common(10):
        print(f"    cuisine={t}: {c}")

    # Print all named POIs post-2023
    post_2023_named = [p for p in named_pois if p["year"] >= "2023"]
    print(f"\n  Named POIs post-2023: {len(post_2023_named)}")
    for p in sorted(post_2023_named, key=lambda x: x["timestamp"]):
        print(f"    {p['timestamp'][:10]} {p['name']} ({p['shop'] or p['amenity']}) cuisine={p['cuisine']}")

    # Print all named POIs 2024 specifically
    named_2024 = [p for p in named_pois if p["year"] == "2024"]
    print(f"\n  Named POIs in 2024: {len(named_2024)}")
    for p in sorted(named_2024, key=lambda x: x["timestamp"]):
        print(f"    {p['timestamp'][:10]} {p['name']} ({p['shop'] or p['amenity']}) cuisine={p['cuisine']}")

    result = {
        "total_food_pois": len(pois),
        "named_pois": len(named_pois),
        "shop_types": dict(shop_types),
        "sudanese_keyword_matches": len(sudanese_matches),
        "sudanese_matches": sudanese_matches,
        "cuisine_tags": dict(cuisine_types),
        "post_2023_named": post_2023_named,
        "named_2024": named_2024,
    }
    (ART / "imbaba-food-poi-names.json").write_text(json.dumps(result, indent=2))
    print(f"\n  Saved: {ART / 'imbaba-food-poi-names.json'}")
    return result


def main():
    print("Phase 8 collection...\n")
    s1 = step1_mapper_profiles()
    s2 = step2_osmium_temporal_extraction()
    s3 = step3_food_poi_names_analysis()

    summary = {
        "mapper_profiles": s1,
        "osmium_temporal": s2,
        "food_poi_names": s3,
    }
    (ART / "phase8-collection-summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nSaved: {ART / 'phase8-collection-summary.json'}")

if __name__ == "__main__":
    main()
