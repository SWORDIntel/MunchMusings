"""Cuisine classification for OSM food POIs.

Classifies food POIs by cuisine type using OSM tags (cuisine=, diet:*=, kosher:*=, halal:*=)
and name text matching against a taxonomy of cuisine-specific keywords.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field


@dataclass
class CuisineResult:
    """Result of classifying a single POI."""
    cuisine: str = "unknown"
    confidence: float = 0.0
    match_reason: str = ""


# Cuisine taxonomy: canonical name -> list of matching keywords (lowercased)
CUISINE_TAXONOMY: dict[str, list[str]] = {
    "sudanese": [
        "sudan", "sudanes", "khartoum", "ful", "kisra", "asida",
        "bukari", "obra", "tagalia", "bamia", "goraasa", "shaaria",
        "karkadeh", "tamarind", "ful sudani", "ful medames",
    ],
    "palestinian": [
        "gaza", "gazan", "palestinian", "palestine",
        "maqluba", "musakhan", "knafeh", "fatteh", "maftoul",
        "sumaghiyyeh", "qidreh", "sayadiyeh", "qidra",
    ],
    "israeli": [
        "israeli", "shakshuka", "sabich", "borekas", "borakas",
        "jachnun", "malabi", "rugelach", "sufganiyah", "sufganiyot",
        "pita",
    ],
    "egyptian": [
        "egypt", "egyptian", "koshari", "koshary", "kushari",
        "foul", "ful masry", "taameya", "feteer", "feteer meshaltet",
        "molokhia", "mulukhiyah", "mahshi", "om ali",
    ],
    "levantine": [
        "levantine", "shawarma", "falafel", "hummus", "baba ganoush",
        "tabbouleh", "fattoush", "warak enab", "dolma", "kebab",
        "shish tawook", "manakish", "zaatar", "za'atar", "labneh",
        "sfiha", "fatayer", "kibbeh", "kibbe",
    ],
    "turkish": [
        "turkish", "turk", "doner", "durum", "lahmacun", "pide",
        "baklava", "menemen", "simit", "kofte", "manti",
    ],
    "yemeni": [
        "yemen", "yemeni", "mandi", "madhbi", "saltah", "fahsa",
        "haneeth", "zaghloul",
    ],
    "ethiopian": [
        "ethiopian", "ethiopia", "injera", "doro wat", "kitfo",
        "tibs", "berbere", "teff",
    ],
    "moroccan": [
        "moroccan", "morocco", "tagine", "tajine", "couscous",
        "harira", "pastilla", "bastilla", "msemen",
    ],
    "international": [
        "international", "american", "burger", "pizza", "italian",
        "sushi", "japanese", "chinese", "indian", "thai", "french",
        "mexican", "german", "spanish", "korean", "vietnamese",
        "lebanese", "syrian", "jordanian", "iraqi", "arab",
    ],
}

# Reverse lookup: keyword -> cuisine (longest match first for overlap resolution)
_KEYWORD_INDEX: list[tuple[str, str]] = []
for _cuisine, _kws in CUISINE_TAXONOMY.items():
    for _kw in _kws:
        _KEYWORD_INDEX.append((_kw, _cuisine))
_KEYWORD_INDEX.sort(key=lambda x: len(x[0]), reverse=True)

# OSM cuisine tag values that map directly to our taxonomy
_CUISINE_TAG_MAP: dict[str, str] = {
    "sudanese": "sudanese",
    "palestinian": "palestinian",
    "egyptian": "egyptian",
    "israeli": "israeli",
    "levantine": "levantine",
    "lebanese": "levantine",
    "syrian": "levantine",
    "jordanian": "levantine",
    "turkish": "turkish",
    "yemeni": "yemeni",
    "ethiopian": "ethiopian",
    "moroccan": "moroccan",
    "arab": "levantine",
    "arabic": "levantine",
    "middle_eastern": "levantine",
    "american": "international",
    "italian": "international",
    "japanese": "international",
    "chinese": "international",
    "indian": "international",
    "thai": "international",
    "french": "international",
    "mexican": "international",
    "german": "international",
    "spanish": "international",
    "korean": "international",
    "vietnamese": "international",
    "international": "international",
    "burger": "international",
    "pizza": "international",
    "sushi": "international",
    "seafood": "international",
    "steak_house": "international",
    "barbecue": "international",
    "mediterranean": "international",
    "european": "international",
    "asian": "international",
    "kebab": "levantine",
    "falafel": "levantine",
    "shawarma": "levantine",
    "sandwich": "international",
    "coffee_shop": "international",
    "bakery": "international",
}


class CuisineClassifier:
    """Classify food POIs by cuisine type."""

    def __init__(self, extra_keywords: dict[str, list[str]] | None = None) -> None:
        """Initialize classifier, optionally merging extra keywords from zone config.

        Args:
            extra_keywords: Zone-specific hypothesis keywords to merge into taxonomy.
                           Keys are cuisine names, values are keyword lists.
        """
        self.taxonomy = dict(CUISINE_TAXONOMY)
        if extra_keywords:
            for cuisine, kws in extra_keywords.items():
                # Map hypothesis keyword group names to cuisine taxonomy
                mapped = self._map_hypothesis_group(cuisine)
                if mapped in self.taxonomy:
                    # Merge, avoiding duplicates
                    existing = set(self.taxonomy[mapped])
                    self.taxonomy[mapped] = list(existing | set(kws))
                else:
                    self.taxonomy[cuisine] = list(kws)

        # Rebuild keyword index
        self._keyword_index: list[tuple[str, str]] = []
        for cuisine, kws in self.taxonomy.items():
            for kw in kws:
                self._keyword_index.append((kw, cuisine))
        self._keyword_index.sort(key=lambda x: len(x[0]), reverse=True)

    @staticmethod
    def _map_hypothesis_group(group_name: str) -> str:
        """Map zone config hypothesis keyword group names to cuisine taxonomy names."""
        mapping = {
            "sudanese_cuisine": "sudanese",
            "gaza_displacement_cuisine": "palestinian",
            "evacuee_food_signal": "israeli",
        }
        return mapping.get(group_name, group_name)

    def classify(self, name: str = "", tags: dict[str, str] | None = None,
                 cuisine_tag: str = "") -> CuisineResult:
        """Classify a single POI by cuisine.

        Args:
            name: POI name from OSM name= tag.
            tags: Full OSM tags dict (checked for diet:*, kosher:*, halal:*).
            cuisine_tag: Value of OSM cuisine= tag.

        Returns:
            CuisineResult with cuisine name, confidence (0-1), and match reason.
        """
        tags = tags or {}
        name_lower = name.lower().strip()
        cuisine_lower = cuisine_tag.lower().strip()

        # Priority 1: Direct cuisine= tag match (highest confidence)
        if cuisine_lower:
            # Handle semicolon-separated values (e.g., "pizza;italian")
            for part in re.split(r"[;,]", cuisine_lower):
                part = part.strip()
                if part in _CUISINE_TAG_MAP:
                    mapped = _CUISINE_TAG_MAP[part]
                    return CuisineResult(
                        cuisine=mapped,
                        confidence=0.9,
                        match_reason=f"cuisine tag: {part}",
                    )
                # Check if the tag value itself matches a cuisine in taxonomy
                if part in self.taxonomy:
                    return CuisineResult(
                        cuisine=part,
                        confidence=0.9,
                        match_reason=f"cuisine tag: {part}",
                    )

        # Priority 2: Name keyword matching (medium confidence)
        if name_lower:
            for kw, cuisine in self._keyword_index:
                if kw in name_lower:
                    return CuisineResult(
                        cuisine=cuisine,
                        confidence=0.7,
                        match_reason=f"name keyword: '{kw}'",
                    )

        # Priority 3: Dietary tags as weak signals
        kosher = tags.get("kosher", "").lower()
        if kosher in ("yes", "only"):
            return CuisineResult(
                cuisine="israeli",
                confidence=0.4,
                match_reason="kosher=yes tag",
            )

        halal = tags.get("halal", "").lower()
        if halal in ("yes", "only"):
            # Halal is common across many cuisines, very weak signal
            # Only use if no other signal and name suggests middle eastern
            if name_lower and any(w in name_lower for w in ["arab", "middle east", "oriental"]):
                return CuisineResult(
                    cuisine="levantine",
                    confidence=0.3,
                    match_reason="halal=yes + name hint",
                )

        # Priority 4: Shop type as fallback classification
        shop = tags.get("shop", "").lower()
        amenity = tags.get("amenity", "").lower()
        if shop == "bakery" or shop == "confectionery":
            return CuisineResult(
                cuisine="unknown",
                confidence=0.1,
                match_reason="bakery/confectionery (no cuisine signal)",
            )
        if amenity in ("cafe", "fast_food") or shop == "convenience":
            return CuisineResult(
                cuisine="unknown",
                confidence=0.1,
                match_reason=f"{amenity or shop} (no cuisine signal)",
            )

        return CuisineResult(
            cuisine="unknown",
            confidence=0.0,
            match_reason="no signal",
        )

    def classify_poi(self, poi: object) -> CuisineResult:
        """Classify a FoodPOI object by extracting its fields.

        Args:
            poi: FoodPOI instance with name, cuisine, tags attributes.

        Returns:
            CuisineResult.
        """
        tags = getattr(poi, "tags", {})
        cuisine_tag = getattr(poi, "cuisine", "") or tags.get("cuisine", "")
        return self.classify(
            name=getattr(poi, "name", ""),
            tags=tags,
            cuisine_tag=cuisine_tag,
        )

    def classify_batch(self, pois: list[object]) -> list[CuisineResult]:
        """Classify a list of FoodPOI objects.

        Args:
            pois: List of FoodPOI instances.

        Returns:
            List of CuisineResult, same order as input.
        """
        return [self.classify_poi(p) for p in pois]

    def cuisine_distribution(self, pois: list[object]) -> dict[str, int]:
        """Compute cuisine distribution for a list of POIs.

        Args:
            pois: List of FoodPOI instances.

        Returns:
            Dict mapping cuisine name to count, sorted by count descending.
        """
        counts: dict[str, int] = {}
        for poi in pois:
            result = self.classify_poi(poi)
            counts[result.cuisine] = counts.get(result.cuisine, 0) + 1
        return dict(sorted(counts.items(), key=lambda x: x[1], reverse=True))

    def filter_by_cuisine(self, pois: list[object], cuisine: str) -> list[object]:
        """Filter POIs to those matching a specific cuisine.

        Args:
            pois: List of FoodPOI instances.
            cuisine: Target cuisine name.

        Returns:
            Filtered list of POIs.
        """
        return [p for p in pois if self.classify_poi(p).cuisine == cuisine]
