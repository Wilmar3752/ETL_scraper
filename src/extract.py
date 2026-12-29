import requests
import json
import os

def _post(endpoint: str, payload: dict) -> list:
    url = f"{os.getenv('SCRAPER_API_URL')}{endpoint}"
    print("Making request to: ", url)
    headers = {
        "Content-Type": "application/json",
        "x-api-key": os.getenv("API_KEY")
    }
    response = requests.post(url, data=json.dumps(payload), headers=headers, timeout=1800)
    print(f"Response status: {response.status_code}")
    print(f"Response body (first 500 chars): {response.text[:500]}")
    if response.status_code != 200:
        return []
    return response.json()


def get_data_from_api(num_search_pages: int = 1, product: str = 'carros', items: int = 50,
                      url: str | None = None, known_ids: list | None = None):
    payload = {"product": product, "pages": num_search_pages, "items": items}
    if url is not None:
        payload["url"] = url   # scrape a specific brand/model search page instead of the category browse
    if known_ids is not None:
        payload["known_ids"] = known_ids   # these come back with the card data only and is_new=False
    return _post("/meli/product", payload)


def get_carroya_data(num_search_pages: int = 1, items: int = 50, start_page: int = 1):
    return _post("/carroya/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_usados_renting_data(num_search_pages: int = 1, items: int = 50, start_page: int = 1):
    return _post("/usados-renting/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_vendetunave_data(num_search_pages: int = 1, items: str = "all", start_page: int = 1):
    return _post("/vendetunave/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_motor_data():
    return _post("/motor/precios", {})


def get_autocosmos_data(num_search_pages: int = 1, items: str = "all", start_page: int = 1):
    return _post("/autocosmos/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_elpais_data(num_search_pages: int = 1, items: str = "all", start_page: int = 1):
    return _post("/elpais/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_autonal_data(num_search_pages: int = 1, items: str = "all", start_page: int = 1):
    return _post("/autonal/vehiculos", {"pages": num_search_pages, "items": items, "start_page": start_page})


def get_facebook_data(known_ids: list | None = None, cities: list | None = None, items: str = "all"):
    """First page of each city's Marketplace feed; ``known_ids`` skip the detail page and come back with is_new=False."""
    return _post("/facebook/vehiculos", {"cities": cities, "known_ids": known_ids or [], "items": items})
