"""
Google Maps Scraper — Playwright
=================================
Extracts: name, category, rating, reviews, address, phone, website, lat, lng

Usage:
    pip install playwright
    playwright install chromium
    python gmaps_scraper.py
"""

from playwright.sync_api import sync_playwright, Page
from typing import Optional
import time, json, csv, re

# ══════════════════════════════════════════════
#  CONFIG  —  edit these
# ══════════════════════════════════════════════
SEARCH_QUERY = "cafes in Mumbai"
MAX_RESULTS  = 50          # max listings to scrape  (None = scrape all visible)
OUTPUT_JSON  = "results.json"
OUTPUT_CSV   = "results.csv"
HEADLESS     = False       # False = show browser window (recommended first run)
SCROLL_PAUSE = 1.5         # seconds between panel scrolls
# ══════════════════════════════════════════════


# ──────────────────────────────────────────────
# Helpers
# ──────────────────────────────────────────────

def safe_text(page: Page, selector: str, timeout: int = 3000) -> Optional[str]:
    """Return stripped inner_text for the first matching element, or None."""
    try:
        el = page.locator(selector).first
        el.wait_for(state="attached", timeout=timeout)
        return el.inner_text().strip() or None
    except Exception:
        return None


def safe_attr(page: Page, selector: str, attr: str, timeout: int = 3000) -> Optional[str]:
    """Return an attribute value for the first matching element, or None."""
    try:
        el = page.locator(selector).first
        el.wait_for(state="attached", timeout=timeout)
        return el.get_attribute(attr)
    except Exception:
        return None


def dismiss_cookie_banner(page: Page):
    """Click Accept all / Reject all if a consent dialog appears."""
    for label in ["Accept all", "Reject all", "I agree"]:
        try:
            btn = page.get_by_role("button", name=label)
            if btn.is_visible(timeout=2000):
                btn.click()
                time.sleep(0.5)
                return
        except Exception:
            pass


def scroll_panel(page: Page, target: Optional[int], pause: float):
    """Scroll the left results feed until target items are loaded or list ends."""
    panel = page.query_selector('div[role="feed"]')
    if not panel:
        print("[WARN] Results feed not found — skipping scroll.")
        return

    prev_count, streak = 0, 0
    while True:
        count = len(page.query_selector_all('a[href*="/maps/place/"]'))
        print(f"  Items loaded: {count}")

        if target and count >= target:
            break
        if count == prev_count:
            streak += 1
            if streak >= 3:
                print("  No new items — end of list reached.")
                break
        else:
            streak = 0

        prev_count = count
        panel.evaluate("el => el.scrollBy(0, 1200)")
        time.sleep(pause)


# ──────────────────────────────────────────────
# Data extraction from a single listing page
# ──────────────────────────────────────────────

def extract_listing(page: Page, url: str) -> dict:
    """Navigate to a listing URL and pull all fields."""
    # Direct URL navigation — more reliable than click + go_back
    page.goto(url, timeout=30000)
    page.wait_for_load_state("domcontentloaded", timeout=20000)

    try:
        page.wait_for_selector(
            'h1.DUwDvf, h1[class*="fontHeadlineLarge"]',
            timeout=12000,
        )
    except Exception:
        pass  # extract whatever is available

    time.sleep(1.0)  # let lazy-loaded fields settle

    data = {}

    # Name
    data["name"] = safe_text(page, 'h1.DUwDvf, h1[class*="fontHeadlineLarge"]')

    # Category
    data["category"] = safe_text(
        page,
        'button[jsaction*="category"], '
        'span[jsaction*="category"], '
        'div.skqShb button',
    )

    # Rating  e.g. "4.3"
    raw_rating = safe_text(page, 'div.F7nice span[aria-hidden="true"]')
    if raw_rating:
        m = re.search(r"[\d.]+", raw_rating)
        data["rating"] = float(m.group()) if m else None
    else:
        data["rating"] = None

    # Review count  e.g. "(1,234)"
    raw_reviews = safe_text(page, 'div.F7nice span[aria-label*="review"]')
    if raw_reviews:
        digits = re.sub(r"[^\d]", "", raw_reviews)
        data["reviews"] = int(digits) if digits else None
    else:
        data["reviews"] = None

    # Address
    data["address"] = safe_text(
        page,
        'button[data-item-id="address"], '
        'div[data-item-id="address"], '
        'button[aria-label*="Address"]',
    )

    # Phone
    data["phone"] = safe_text(
        page,
        'button[data-item-id*="phone"], '
        'button[aria-label*="Phone"]',
    )

    # Website
    data["website"] = safe_attr(
        page,
        'a[data-item-id="authority"], '
        'a[aria-label*="Website"]',
        "href",
    )

    # Coordinates from URL  e.g. @19.0760,72.8777
    coords = re.search(r"@([-\d.]+),([-\d.]+)", page.url)
    data["lat"] = float(coords.group(1)) if coords else None
    data["lng"] = float(coords.group(2)) if coords else None

    data["maps_url"] = page.url
    return data


# ──────────────────────────────────────────────
# Main scrape routine
# ──────────────────────────────────────────────

def scrape(query: str, max_results: Optional[int], headless: bool) -> list:
    results = []

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=headless)
        ctx = browser.new_context(
            viewport={"width": 1280, "height": 900},
            locale="en-US",
            user_agent=(
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/124.0.0.0 Safari/537.36"
            ),
        )
        page = ctx.new_page()

        # ── Step 1: Open Google Maps ─────────────────────────────────────
        print("Opening Google Maps...")
        page.goto("https://www.google.com/maps", timeout=60000)
        # ⚠  NEVER use wait_for_load_state("networkidle") on Maps —
        #    it fires background requests continuously and never settles.
        page.wait_for_load_state("domcontentloaded", timeout=20000)
        dismiss_cookie_banner(page)

        # ── Step 2: Type search query ────────────────────────────────────
        print(f'Searching: "{query}"')

        # Multiple selector fallbacks — Google changes these periodically
        sb_selector = (
            'input#searchboxinput, '
            'input[aria-label="Search Google Maps"], '
            'input[name="q"]'
        )
        page.wait_for_selector(sb_selector, state="visible", timeout=20000)
        sb = page.locator(sb_selector).first

        sb.click()
        time.sleep(0.4)
        sb.fill(query)   # fill() is atomic — avoids mid-type focus-loss glitches
        time.sleep(0.3)
        page.keyboard.press("Enter")
        print("Search submitted.")

        # ── Step 3: Wait for results feed ───────────────────────────────
        try:
            page.wait_for_selector('div[role="feed"]', timeout=20000)
        except Exception:
            print("[ERROR] Results panel did not appear.")
            browser.close()
            return results
        time.sleep(2)

        # ── Step 4: Scroll to load more listings ─────────────────────────
        print("Scrolling results panel...")
        scroll_panel(page, max_results, SCROLL_PAUSE)

        # ── Step 5: Collect listing URLs ─────────────────────────────────
        raw_links = page.query_selector_all('a[href*="/maps/place/"]')
        seen, urls = set(), []
        for el in raw_links:
            href = (el.get_attribute("href") or "").split("?")[0]
            if href and href not in seen:
                seen.add(href)
                urls.append(el.get_attribute("href"))

        if max_results:
            urls = urls[:max_results]

        print(f"\nScraping {len(urls)} listings...\n")

        # ── Step 6: Visit each listing and extract data ──────────────────
        for i, url in enumerate(urls, 1):
            try:
                data = extract_listing(page, url)
                results.append(data)
                name   = data.get("name")   or "(unknown)"
                rating = data.get("rating") or "—"
                print(f"  [{i:>3}/{len(urls)}]  {name}  ★ {rating}")
            except Exception as e:
                print(f"  [{i:>3}/{len(urls)}]  ERROR — {e}")

        browser.close()

    return results


# ──────────────────────────────────────────────
# Save to JSON + CSV
# ──────────────────────────────────────────────

def save(results: list):
    if not results:
        print("Nothing to save.")
        return

    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    print(f"\n✅  {len(results)} records  →  {OUTPUT_JSON}")

    fields = [
        "name", "category", "rating", "reviews",
        "address", "phone", "website", "lat", "lng", "maps_url",
    ]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(results)
    print(f"✅  {len(results)} records  →  {OUTPUT_CSV}")


# ──────────────────────────────────────────────
# Entry point
# ──────────────────────────────────────────────

if __name__ == "__main__":
    data = scrape(SEARCH_QUERY, MAX_RESULTS, HEADLESS)
    save(data)
