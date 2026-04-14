from flask import Flask, request
from bs4 import BeautifulSoup
import requests
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
import threading

app = Flask(__name__)

cache = {
    "articles": [],
    "last_urls": set(),
    "is_loading": False,
    "is_ready": False
}
cache_lock = threading.Lock()

CUTOFF = datetime(2022, 1, 1)
BATCH_SIZE = 10
PER_PAGE = 50

def scrape_page(page):
    try:
        url = f"https://sea.mashable.com/?page={page}&ist=broll"
        headers = {"User-Agent": "Mozilla/5.0"}
        res = requests.get(url, headers=headers, timeout=10)

        if res.status_code != 200:
            return [], False

        soup = BeautifulSoup(res.text, "html.parser")
        items = soup.find_all("li", class_="blogroll")

        if not items:
            return [], True

        results = []
        reached_cutoff = False

        for item in items:
            title_tag = item.find("div", class_="caption")
            link_tag = item.find("a", href=True)
            time_tag = item.find("time")

            if not title_tag or not link_tag or not time_tag:
                continue

            try:
                date = datetime.strptime(time_tag.text.strip(), "%B %d, %Y")
            except ValueError:
                continue

            if date < CUTOFF:
                reached_cutoff = True
                continue  # keep scanning this page for any out-of-order articles

            results.append({
                "title": title_tag.text.strip(),
                "url": link_tag["href"],
                "date": date
            })

        return results, reached_cutoff

    except requests.RequestException as e:
        print(f"Request error on page {page}: {e}")
        return [], False

def build_cache():
    with cache_lock:
        cache["is_loading"] = True

    all_articles = []
    page = 1

    while True:
        batch_pages = list(range(page, page + BATCH_SIZE))

        with ThreadPoolExecutor(max_workers=BATCH_SIZE) as executor:
            futures = {executor.submit(scrape_page, p): p for p in batch_pages}
            batch_results = {}
            for future in futures:
                p = futures[future]
                try:
                    articles, reached_cutoff = future.result()
                    batch_results[p] = (articles, reached_cutoff)
                except Exception as e:
                    print(f"Error processing page {p}: {e}")
                    batch_results[p] = ([], False)

        should_stop = False
        for p in sorted(batch_results.keys()):
            articles, reached_cutoff = batch_results[p]
            all_articles.extend(articles)
            if reached_cutoff:
                should_stop = True
                # ✅ Don't break here — finish processing all pages in this batch
                # so we don't miss valid articles on pages beyond the one that first
                # hit the cutoff (pages in a batch are fetched in parallel, any of
                # them could be the first to report reached_cutoff).

        if should_stop:
            break

        page += BATCH_SIZE

    seen = set()
    unique = []
    for a in all_articles:
        if a["url"] not in seen:
            seen.add(a["url"])
            unique.append(a)

    unique.sort(key=lambda x: x["date"], reverse=True)

    with cache_lock:
        cache["articles"] = unique
        cache["last_urls"] = {a["url"] for a in unique[:50]}
        cache["is_loading"] = False
        cache["is_ready"] = True

    print(f"Cache built: {len(unique)} articles")

def update_cache():
    new_articles = []

    for page in range(1, 10):
        try:
            articles, reached_cutoff = scrape_page(page)
            for article in articles:
                with cache_lock:
                    if article["url"] in cache["last_urls"]:
                        return
            new_articles.append(article)
            if reached_cutoff:
                break
        except Exception as e:
            print(f"Update error on page {page}: {e}")
            break

    if not new_articles:
        return

    with cache_lock:
        all_articles = new_articles + cache["articles"]
        seen = set()
        unique = []
        for a in all_articles:
            if a["url"] not in seen:
                seen.add(a["url"])
                unique.append(a)
        unique.sort(key=lambda x: x["date"], reverse=True)
        cache["articles"] = unique
        cache["last_urls"] = {a["url"] for a in unique[:50]}

    print(f"Cache updated: {len(new_articles)} new articles added")

@app.route("/")
def index():
    with cache_lock:
        is_ready = cache["is_ready"]
        is_loading = cache["is_loading"]

    if not is_ready and not is_loading:
        thread = threading.Thread(target=build_cache)
        thread.daemon = True
        thread.start()

    if not is_ready:
        return """
        <html>
        <head>
            <title>Title Aggregator - Loading</title>
            <meta http-equiv="refresh" content="10">
            <style>
                body { font-family: Arial; background: white; color: black;
                       max-width: 800px; margin: 40px auto; padding: 0 20px; text-align: center; }
            </style>
        </head>
        <body>
            <h1>Mashable Title Aggregator</h1>
            <p>Loading articles from 2022 onwards, please wait...</p>
            <p>This only happens once. Page will refresh automatically every 10 seconds.</p>
        </body>
        </html>
        """

    thread = threading.Thread(target=update_cache)
    thread.daemon = True
    thread.start()

    # Get filter/sort params
    search = request.args.get("search", "").strip().lower()
    date_from = request.args.get("date_from", "")
    date_to = request.args.get("date_to", "")
    sort_by = request.args.get("sort_by", "date_desc")  # NEW
    current_page = int(request.args.get("page", 1))

    with cache_lock:
        articles = list(cache["articles"])

    # Apply filters
    if search:
        articles = [a for a in articles if search in a["title"].lower()]

    if date_from:
        try:
            df = datetime.strptime(date_from, "%Y-%m-%d")
            articles = [a for a in articles if a["date"] >= df]
        except ValueError:
            pass

    if date_to:
        try:
            dt = datetime.strptime(date_to, "%Y-%m-%d")
            articles = [a for a in articles if a["date"] <= dt]
        except ValueError:
            pass

    # Apply sort
    if sort_by == "date_asc":
        articles.sort(key=lambda x: x["date"])
    elif sort_by == "title_asc":
        articles.sort(key=lambda x: x["title"].lower())
    elif sort_by == "title_desc":
        articles.sort(key=lambda x: x["title"].lower(), reverse=True)
    else:  # date_desc (default)
        articles.sort(key=lambda x: x["date"], reverse=True)

    # Pagination
    total = len(articles)
    total_pages = max(1, (total + PER_PAGE - 1) // PER_PAGE)
    current_page = max(1, min(current_page, total_pages))
    start = (current_page - 1) * PER_PAGE
    end = start + PER_PAGE
    paged_articles = articles[start:end]

    # Build article rows
    rows = ""
    for a in paged_articles:
        rows += f'<li><a href="{a["url"]}">{a["title"]}</a> <span>({a["date"].strftime("%b %d, %Y")})</span></li>'

    # Build pagination links
    def page_url(p):
        return f"/?page={p}&search={search}&date_from={date_from}&date_to={date_to}&sort_by={sort_by}"

    pagination = ""
    if current_page > 1:
        pagination += f'<a href="{page_url(current_page - 1)}">← Prev</a> '
    pagination += f'Page {current_page} of {total_pages} '
    if current_page < total_pages:
        pagination += f'<a href="{page_url(current_page + 1)}">Next →</a>'

    # Sort options — mark selected
    def sort_option(value, label):
        selected = 'selected' if sort_by == value else ''
        return f'<option value="{value}" {selected}>{label}</option>'

    sort_select = f"""
        <select name="sort_by">
            {sort_option("date_desc", "Date: Newest First")}
            {sort_option("date_asc",  "Date: Oldest First")}
            {sort_option("title_asc", "Title: A → Z")}
            {sort_option("title_desc","Title: Z → A")}
        </select>
    """

    return f"""
    <html>
    <head>
        <title>Title Aggregator</title>
        <style>
            body {{ font-family: Arial; background: white; color: black;
                   max-width: 800px; margin: 40px auto; padding: 0 20px; }}
            a {{ color: black; text-decoration: underline; }}
            li {{ margin-bottom: 12px; }}
            span {{ color: #555; font-size: 0.85em; }}
            input, button, select {{ padding: 6px 10px; font-size: 14px; }}
            .filters {{ margin-bottom: 20px; display: flex; gap: 10px; flex-wrap: wrap; align-items: center; }}
            .pagination {{ margin: 20px 0; }}
            .pagination a {{ margin: 0 5px; }}
        </style>
    </head>
    <body>
        <h1>Mashable Headlines (2022 onwards)</h1>

        <form method="get" action="/">
            <div class="filters">
                <input type="text" name="search" placeholder="Search titles..." value="{search}">
                <input type="date" name="date_from" value="{date_from}">
                <input type="date" name="date_to" value="{date_to}">
                {sort_select}
                <button type="submit">Filter</button>
                <a href="/">Reset</a>
            </div>
        </form>

        <p>Showing {len(paged_articles)} of {total} articles</p>
        <div class="pagination">{pagination}</div>
        <ul>{rows}</ul>
        <div class="pagination">{pagination}</div>
    </body>
    </html>
    """

if __name__ == "__main__":
    app.run(debug=True)