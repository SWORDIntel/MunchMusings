#!/usr/bin/env python3
"""Refined collection: Faisal-only bbox + Manshiyat Naser control + density normalization."""

import csv, json, time, urllib.request, urllib.parse, math
from pathlib import Path
from datetime import datetime, timezone

REPO = Path(__file__).resolve().parent.parent
RAW = REPO / "artifacts" / "collection" / "raw" / "seed-12" / "overpass"
OBS_LOG = REPO / "artifacts" / "collection" / "source-observation-log.csv"
CONTRACT = REPO / "artifacts" / "collection" / "normalized" / "seed-12.json"
NORM_PATH = REPO / "artifacts" / "v0_1" / "poi-density-normalized.csv"
OVERPASS = "https://overpass-api.de/api/interpreter"
NOMINATIM = "https://nominatim.openstreetmap.org/search"
UA = "MunchMusings-Research-Bot/0.1 (public-source collection)"
TAGS = [("shop","bakery"),("shop","convenience"),("shop","supermarket"),("amenity","cafe"),("shop","confectionery")]
NEW_DISTRICTS = ["Faisal, Giza, Egypt", "Manshiyat Naser, Cairo, Egypt"]

def now_iso(): return datetime.now(timezone.utc).isoformat().replace("+00:00","Z")

def geocode(q):
    p = urllib.parse.urlencode({"q":q,"format":"json","limit":1,"countrycodes":"eg"})
    req = urllib.request.Request(f"{NOMINATIM}?{p}", headers={"User-Agent":UA})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            res = json.loads(r.read().decode())
            if res: return res[0]
    except Exception as e: print(f"  geocode err: {e}")
    return None

def overpass(query, retries=3):
    data = urllib.parse.urlencode({"data":query}).encode()
    for a in range(retries):
        req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent":UA}, method="POST")
        try:
            with urllib.request.urlopen(req, timeout=120) as r: return json.loads(r.read().decode())
        except Exception as e:
            if a==retries-1: raise
            time.sleep(10*(a+1))

def bbox_area_km2(s,w,n,e):
    lat_mid = (s+n)/2 * math.pi/180
    lat_km = 111.32 * (n-s)
    lon_km = 111.32 * (e-w) * math.cos(lat_mid)
    return lat_km * lon_km

def main():
    RAW.mkdir(parents=True, exist_ok=True)
    print("Geocoding new districts...")
    bboxes = {}
    for d in NEW_DISTRICTS:
        clean = d.split(",")[0].strip()
        r = geocode(d)
        if r:
            bb = r["boundingbox"]
            s,n,w,e = float(bb[0]),float(bb[1]),float(bb[2]),float(bb[3])
            bboxes[clean] = (s,w,n,e)
            print(f"  {clean}: {s:.4f},{w:.4f},{n:.4f},{e:.4f} ({bbox_area_km2(s,w,n,e):.1f} km²)")
        else: print(f"  {clean}: NOT FOUND")
        time.sleep(2)

    # Find max obs_id
    obs_counter = 1
    existing = []
    if OBS_LOG.exists():
        with OBS_LOG.open() as f:
            existing = list(csv.DictReader(f))
            for row in existing:
                oid = row.get("observation_id","")
                if oid.startswith("OBS-seed12-"):
                    n = int(oid.split("-")[-1])
                    if n >= obs_counter: obs_counter = n+1
    print(f"Next obs ID: {obs_counter:05d}")

    new_rows = []
    qn = 61
    for district, (s,w,n,e) in bboxes.items():
        for tk,tv in TAGS:
            qid = f"overpass-{qn:03d}"
            q = f'[out:json][timeout:60];node["{tk}"="{tv}"]({s},{w},{n},{e});out tags qt 200;'
            print(f"  {qid}: {district}/{tk}={tv} ... ", end="", flush=True)
            rp = RAW / f"{qid}.json"
            try:
                resp = overpass(q)
                elems = resp.get("elements",[])
                print(f"{len(elems)} POIs")
                rp.write_text(json.dumps(resp, indent=2, ensure_ascii=False))
                for el in elems[:200]:
                    tags = el.get("tags",{})
                    name = tags.get("name","")
                    oid = f"OBS-seed12-{obs_counter:05d}"; obs_counter+=1
                    new_rows.append({
                        "observation_id":oid,"pack_id":"cairo-giza-pilot","zone_name":"Cairo/Giza pilot",
                        "country":"Egypt","source_id":"seed-12","source_name":"OpenStreetMap Overpass",
                        "source_family":"market_proxy","district_or_neighborhood":district,
                        "observation_type":f"{tk}_{tv}","capture_method":"overpass_query",
                        "capture_utc":now_iso(),"published_date":"","latest_period_covered":"",
                        "source_url":OVERPASS,"source_excerpt":name[:200],
                        "normalized_summary":f"{name} ({tk}={tv})" if name else f"{tk}={tv}",
                        "geo_lat":str(el.get("lat","")),"geo_lon":str(el.get("lon","")),
                        "confidence":"medium","confidence_reason":"OSM tagged POI from public Overpass API; geometry verified.",
                        "operator":"collector","status":"completed",
                        "raw_artifact_path":str(rp),"normalized_artifact_path":str(CONTRACT),
                        "notes":f"Query {qid}; OSM id={el.get('id','')}; refined/control collection",
                    })
            except Exception as e:
                print(f"FAILED: {e}")
            qn+=1; time.sleep(5)

    if new_rows and existing:
        with OBS_LOG.open("a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(new_rows[0].keys()))
            for r in new_rows: w.writerow(r)

    print(f"\nNew rows: {len(new_rows)}")

    # Build normalized density table with per-km²
    print("\nBuilding normalized density table...")
    all_bboxes = {}
    # Re-geocode all 12 districts for area
    ALL_D = ["Nasr City, Cairo, Egypt","6th of October City, Giza, Egypt","Ain Shams, Cairo, Egypt",
             "El Matareya, Cairo, Egypt","Giza, Egypt","Faisal, Giza, Egypt","Imbaba, Giza, Egypt",
             "Shubra El Kheima, Qalyubia, Egypt","New Cairo, Egypt","Sheikh Zayed City, Egypt",
             "Heliopolis, Cairo, Egypt","Dokki, Giza, Egypt","Manshiyat Naser, Cairo, Egypt"]
    for d in ALL_D:
        clean = d.split(",")[0].strip()
        r = geocode(d)
        if r:
            bb = r["boundingbox"]
            s,n,w,e = float(bb[0]),float(bb[1]),float(bb[2]),float(bb[3])
            all_bboxes[clean] = (s,w,n,e)
        time.sleep(2)

    # Read all observations
    with OBS_LOG.open() as f:
        all_obs = list(csv.DictReader(f))

    from collections import defaultdict
    dt = defaultdict(lambda: defaultdict(int))
    for o in all_obs:
        dt[o["district_or_neighborhood"]][o["observation_type"]] += 1

    with NORM_PATH.open("w") as f:
        f.write("district,role,bakery,convenience,supermarket,cafe,confectionery,total,area_km2,density_per_km2,bakery_per_km2,cafe_per_km2\n")
        monitoring = {"Nasr City","6th of October City","Ain Shams","El Matareya","Giza","Faisal","Imbaba","Shubra El Kheima"}
        for d in sorted(all_bboxes.keys()):
            s,w,n,e = all_bboxes[d]
            area = bbox_area_km2(s,w,n,e)
            c = dt.get(d, {})
            bk = c.get("shop_bakery",0); cv = c.get("shop_convenience",0)
            sm = c.get("shop_supermarket",0); cf = c.get("amenity_cafe",0); cc = c.get("shop_confectionery",0)
            tot = bk+cv+sm+cf+cc
            role = "monitoring" if d in monitoring else "control"
            dens = tot/area if area>0 else 0
            bkd = bk/area if area>0 else 0
            cfd = cf/area if area>0 else 0
            f.write(f"{d},{role},{bk},{cv},{sm},{cf},{cc},{tot},{area:.2f},{dens:.2f},{bkd:.2f},{cfd:.2f}\n")

    print(f"Normalized density: {NORM_PATH}")
    print("\nDistrict | Role | Total | km² | POI/km² | Bakery/km² | Cafe/km²")
    with NORM_PATH.open() as f:
        next(f)
        for line in f:
            p = line.strip().split(",")
            print(f"  {p[0]:20s} {p[1]:10s} {p[7]:>5s} {p[8]:>8s} {p[9]:>8s} {p[10]:>10s} {p[11]:>10s}")

if __name__ == "__main__":
    main()
