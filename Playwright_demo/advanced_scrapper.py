
from playwright.sync_api import sync_playwright, Page
from typing import Optional
import time, json, csv, re

SEARCH_QUERY   = "resorts near pune"
MAX_RESULTS    = 100       
OUTPUT_JSON    = "no_website.json"
OUTPUT_CSV     = "no_website.csv"
HEADLESS       = False     
SCROLL_PAUSE   = 1.5       


def safe_text(page: Page, selector: str, timeout: int = 3000) -> Optional[str]:
    try:
        el = page.locator(selector).first
        el.wait_for(state="attached", timeout=timeout)
        return el.inner_text().strip() or None
    except Exception:
        return None


def safe_attr(page: Page, selector: str, attr: str, timeout: int = 3000) -> Optional[str]:
    try:
        el = page.locator(selector).first
        el.wait_for(state="attached", timeout=timeout)
        return el.get_attribute(attr)
    except Exception:
        return None


def dismiss_cookie_banner(page: Page):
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



def extract_listing(page: Page, url: str) -> dict:
    page.goto(url, timeout=30000)
    page.wait_for_load_state("domcontentloaded", timeout=20000)

    try:
        page.wait_for_selector(
            'h1.DUwDvf, h1[class*="fontHeadlineLarge"]',
            timeout=12000,
        )
    except Exception:
        pass

    time.sleep(1.2)  # let phone / address fields finish loading

    data = {}

    data["name"] = safe_text(page, 'h1.DUwDvf, h1[class*="fontHeadlineLarge"]')

    data["website"] = safe_attr(
        page,
        'a[data-item-id="authority"], '
        'a[aria-label*="Website"]',
        "href",
    )

    
    data["phone"] = safe_text(
        page,
        'button[data-item-id*="phone"], '
        'button[aria-label*="Phone"], '
        'span[aria-label*="phone"]',
    )

    data["address"] = safe_text(
        page,
        'button[data-item-id="address"], '
        'div[data-item-id="address"], '
        'button[aria-label*="Address"], '
        'span[aria-label*="Address"]',
    )

    
    raw_rating = safe_text(page, 'div.F7nice span[aria-hidden="true"]')
    if raw_rating:
        m = re.search(r"[\d.]+", raw_rating)
        data["rating"] = float(m.group()) if m else None
    else:
        data["rating"] = None

    
    raw_reviews = safe_text(page, 'div.F7nice span[aria-label*="review"]')
    if raw_reviews:
        digits = re.sub(r"[^\d]", "", raw_reviews)
        data["reviews"] = int(digits) if digits else None
    else:
        data["reviews"] = None

    data["maps_url"] = page.url
    return data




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

        
        print("Opening Google Maps...")
        page.goto("https://www.google.com/maps", timeout=60000)
        page.wait_for_load_state("domcontentloaded", timeout=20000)
        dismiss_cookie_banner(page)

        
        print(f'Searching: "{query}"')
        sb_selector = (
            'input#searchboxinput, '
            'input[aria-label="Search Google Maps"], '
            'input[name="q"]'
        )
        page.wait_for_selector(sb_selector, state="visible", timeout=20000)
        sb = page.locator(sb_selector).first
        sb.click()
        time.sleep(0.4)
        sb.fill(query)
        time.sleep(0.3)
        page.keyboard.press("Enter")
        print("Search submitted.")

        
        try:
            page.wait_for_selector('div[role="feed"]', timeout=20000)
        except Exception:
            print("[ERROR] Results panel did not appear.")
            browser.close()
            return results
        time.sleep(2)

        
        print("Scrolling results panel...")
        scroll_panel(page, max_results, SCROLL_PAUSE)

        
        raw_links = page.query_selector_all('a[href*="/maps/place/"]')
        seen, urls = set(), []
        for el in raw_links:
            href = (el.get_attribute("href") or "").split("?")[0]
            if href and href not in seen:
                seen.add(href)
                urls.append(el.get_attribute("href"))

        if max_results:
            urls = urls[:max_results]

        print(f"\nChecking {len(urls)} listings for missing websites...\n")

        
        checked = 0
        for i, url in enumerate(urls, 1):
            try:
                data = extract_listing(page, url)
                checked += 1
                has_website = bool(data.get("website"))

                if has_website:
                    print(f"  [{i:>3}/{len(urls)}]  SKIP  (has website)  {data.get('name','')}")
                else:
                    results.append(data)
                    name    = data.get("name")    or "(unknown)"
                    phone   = data.get("phone")   or "no phone"
                    address = data.get("address") or "no address"
                    print(f"  [{i:>3}/{len(urls)}]  ✅ KEPT  {name}")
                    print(f"           📞 {phone}")
                    print(f"           📍 {address}\n")

            except Exception as e:
                print(f"  [{i:>3}/{len(urls)}]  ERROR — {e}")

        browser.close()

    print(f"\nChecked {checked} listings — {len(results)} have NO website.")
    return results




def save(results: list):
    if not results:
        print("No matching businesses found.")
        return

    
    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
    print(f"\n✅  {len(results)} records  →  {OUTPUT_JSON}")

    
    fields = ["name", "phone", "address", "rating", "reviews", "maps_url"]
    with open(OUTPUT_CSV, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(results)
    print(f"✅  {len(results)} records  →  {OUTPUT_CSV}")




if __name__ == "__main__":
    data = scrape(SEARCH_QUERY, MAX_RESULTS, HEADLESS)
    save(data)
