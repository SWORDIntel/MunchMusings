#!/usr/bin/env python3
"""Capture manual/browser-export pages for seed-13, seed-18, seed-19, seed-20."""

import json
import hashlib
import urllib.request
from pathlib import Path
from datetime import datetime, timezone

REPO_ROOT = Path(__file__).resolve().parent.parent
COLLECTION_DIR = REPO_ROOT / "artifacts" / "collection"
USER_AGENT = "MunchMusings-Research-Bot/0.1 (public-source collection)"

SOURCES = [
    {
        "source_id": "seed-13",
        "source_name": "Google Maps billing guidance",
        "url": "https://developers.google.com/maps/billing-and-pricing/manage-costs",
        "raw_filename": "run-seed-13.html",
        "source_family": "market_proxy",
        "observation_type": "billing_guidance",
        "district": "Regional",
        "zone": "Cairo/Giza pilot",
        "country": "Egypt",
    },
    {
        "source_id": "seed-18",
        "source_name": "Deliveroo UAE trend releases",
        "url": "https://deliveroo.ae/more/news-articles/11-dishes-from-uae-restaurants-make-it-to-deliveroo-s-top-100-trending-dishes-of-2024",
        "raw_filename": "run-seed-18.html",
        "source_family": "supporting_proxy",
        "observation_type": "trend_release",
        "district": "UAE",
        "zone": "UAE",
        "country": "UAE",
    },
    {
        "source_id": "seed-19",
        "source_name": "Spinneys UAE trends",
        "url": "https://www.spinneys.com/en-ae/lifestyle/top-trends-2025/",
        "raw_filename": "run-seed-19.html",
        "source_family": "supporting_proxy",
        "observation_type": "trend_release",
        "district": "UAE",
        "zone": "UAE",
        "country": "UAE",
    },
    {
        "source_id": "seed-20",
        "source_name": "Google Trends",
        "url": "https://trends.google.com/explore",
        "raw_filename": "run-seed-20.html",
        "source_family": "supporting_proxy",
        "observation_type": "browser_export_surface",
        "district": "Regional",
        "zone": "Cairo/Giza pilot",
        "country": "Egypt",
    },
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def fetch_page(url: str) -> tuple[bytes, int, str]:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return resp.read(), resp.status, resp.headers.get("Content-Type", "")
    except urllib.error.HTTPError as e:
        return b"", e.code, ""
    except Exception as e:
        return b"", 0, str(e)


def main() -> None:
    capture_utc = utc_now_iso()

    for src in SOURCES:
        sid = src["source_id"]
        raw_dir = COLLECTION_DIR / "raw" / sid
        raw_dir.mkdir(parents=True, exist_ok=True)
        raw_path = raw_dir / src["raw_filename"]
        norm_path = COLLECTION_DIR / "normalized" / f"{sid}.json"

        print(f"  {sid}: {src['source_name']} ... ", end="", flush=True)
        content, status, content_type = fetch_page(src["url"])

        if content:
            raw_path.write_bytes(content)
            checksum = hashlib.sha256(content).hexdigest()
            print(f"{status} OK ({len(content)} bytes)")

            normalized = {
                "run_id": f"run-{sid}",
                "source_id": sid,
                "source_name": src["source_name"],
                "adapter_type": "manual_capture" if sid in ("seed-13", "seed-18", "seed-19") else "browser_export",
                "captured_utc": capture_utc,
                "source_url": src["url"],
                "capture_status": "completed",
                "status_code": status,
                "content_type": content_type,
                "bytes_written": len(content),
                "checksum_sha256": checksum,
                "raw_path": str(raw_path),
                "source_family": src["source_family"],
                "observation_type": src["observation_type"],
                "district_or_neighborhood": src["district"],
                "zone_name": src["zone"],
                "country": src["country"],
                "normalized_summary": f"Manual capture of {src['source_name']} page. HTTP {status}.",
                "quality_checks": [
                    "Retain the raw HTML artifact alongside the normalized record.",
                    "Record the visible publication date and coverage note.",
                ],
            }

            if sid == "seed-20":
                normalized["notes"] = "Browser export surface captured; full Trends export requires interactive browser session."
                normalized["capture_status"] = "needs_review"
            else:
                normalized["notes"] = "Page captured for operational reference."

            norm_path.write_text(json.dumps(normalized, indent=2, ensure_ascii=False))
        else:
            print(f"FAILED (status={status})")
            norm_path.write_text(json.dumps({
                "run_id": f"run-{sid}",
                "source_id": sid,
                "source_name": src["source_name"],
                "captured_utc": capture_utc,
                "source_url": src["url"],
                "capture_status": "failed",
                "status_code": status,
                "error": content_type or "Unknown error",
            }, indent=2, ensure_ascii=False))

    print("\nManual capture complete.")


if __name__ == "__main__":
    main()
