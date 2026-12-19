"""Targeted MercadoLibre searches for EV / hybrid models that never surface in the
generic daily ``carros`` browse (too rare / too expensive to appear in the first pages
of "published today"). Each target is scraped by its own search URL, WITHOUT the
``_PublishedToday_YES`` filter, so every current listing is picked up and data starts
accumulating. Cross-run duplicates (the same listing seen day after day) are deduped
downstream by ``link``/``sku``, like every other daily snapshot source.

``brand``/``line`` here are only labels for logging: the values stored in ``listings``
come from each listing's MercadoLibre spec table (Marca / Modelo), so they stay
consistent with organic listings. (Heads-up for the catalog: MercadoLibre lists Great
Wall as Marca "GWM", and line casing varies — normalization lives in car_predict_co.)

Slugs were verified against MercadoLibre on 2026-12-19:
  * BRAND-level slugs ("tesla", "zeekr", "geely") return the whole brand catalog, so one
    search covers every model (Tesla Model 3/Y/S/X, Zeekr 001/X/7X, Geely Coolray/EX5/
    Starray...). Per-model Tesla/Zeekr/Geely slugs were inconsistent (some gave 0), and
    we want all of these brands' EV/hybrid models anyway.
  * MODEL-level slugs are used where the brand is broad and already well covered, so we
    must pull only the wanted model (BYD → just Shark, not Yuan/Song/Seal/Dolphin again;
    MG → HS/MG4; Great Wall → Haval H6 / Tank 300 / Ora 03 / Poer).

To add a target: append a row and verify ``https://carros.mercadolibre.com.co/<slug>``
returns the model in a browser.
"""

_BASE = "https://carros.mercadolibre.com.co/"


# (brand label, line/scope label, slug)
_TARGETS = [
    # --- Tier 1: brands we don't scrape at all today (0 listings, high demand) ---
    ("Tesla", "Model 3/Y/S/X", "tesla"),
    ("Zeekr", "001/X/7X",      "zeekr"),

    # --- Tier 2: brand already scraped, these models at 0-2 listings ---
    ("Geely", "Coolray/EX5/Starray", "geely"),    # brand-level: per-model slugs gave 0
    ("BYD", "Shark", "byd-shark"),
    ("MG", "HS", "mg-hs"),
    ("MG", "MG4", "mg-mg4"),
    ("Great Wall", "Haval H6", "haval-h6"),
    ("Great Wall", "Tank 300", "tank-300"),
    ("Great Wall", "Ora 03", "ora-03"),
    ("Great Wall", "Poer", "poer"),
]


TARGETS = [
    {"brand": brand, "line": line, "slug": slug, "url": _BASE + slug}
    for brand, line, slug in _TARGETS
]
