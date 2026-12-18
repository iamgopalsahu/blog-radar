#!/usr/bin/env python3
"""Fetch new posts from every blog listed in the source README.

Source list format (one per line):  * Company Name https://blog.example.com/
Outputs site/data/posts.json and site/data/status.json.
"""
import concurrent.futures as cf
import collections, json, os, re, sys, threading, time, datetime as dt
from urllib.parse import urljoin, urlparse

import feedparser, requests
from bs4 import BeautifulSoup
from dateutil import parser as dateparser

SOURCE_URL = os.environ.get(
    "SOURCES_URL",
    "https://raw.githubusercontent.com/iamgopalsahu/Engineering-Blogs-Masterlist/main/README.md",
)
SOURCE_FILE = os.environ.get("SOURCES_FILE")  # local override (testing)
DATA = os.path.join(os.path.dirname(__file__), "..", "site", "data")
KEEP_DAYS = int(os.environ.get("KEEP_DAYS", "120"))
MAX_PER_BLOG = 30
TIMEOUT = (5, 12)   # connect, read seconds
BLOG_BUDGET = 40    # max seconds spent hunting for one blog's feed
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36 BlogRadar/1.1"
# Public directories of known-good feed URLs, hosted on GitHub (not subject to the blocking/rate limits
# that blog sites apply to GitHub runners).
FEED_DIRECTORIES = [
    "https://raw.githubusercontent.com/kilimchoi/engineering-blogs/master/engineering_blogs.opml",
]
SHARED_HOSTS = {"medium.com", "github.com", "reddit.com", "substack.com", "tumblr.com", "blogspot.com", "wordpress.com"}
SCRAPE_BUDGET = 60   # max seconds scraping one blog's listing + post pages
MAX_SCRAPED = 20     # posts taken from a scraped listing
MAX_BACKFILL = 25    # undated feed posts looked up per blog per run
COMMON = ["feed", "rss", "feed.xml", "rss.xml", "atom.xml", "index.xml", "feed/", "rss/"]
LINE = re.compile(r"^\s*[*-]\s+(.+?)\s+(https?://.*)$")
URL = re.compile(r"https?://[^\s,]+")

sess = requests.Session()
sess.headers.update({
    "User-Agent": UA,
    "Accept": "application/rss+xml, application/atom+xml, application/xml;q=0.9, text/xml;q=0.8, text/html;q=0.7, */*;q=0.5",
    "Accept-Language": "en-US,en;q=0.9",
})
_tl = threading.local()  # per-blog log of HTTP outcomes, summarised into the failure reason


def note(msg):
    d = getattr(_tl, "diag", None)
    if d is not None:
        d.append(msg)


def get(url):
    """GET with one polite retry on 429/503. Records the outcome for diagnostics."""
    for attempt in (1, 2):
        try:
            r = sess.get(url, timeout=TIMEOUT, allow_redirects=True)
        except requests.RequestException as ex:
            note(type(ex).__name__)
            raise
        if r.status_code in (429, 503) and attempt == 1:
            ra = r.headers.get("Retry-After", "")
            time.sleep(min(int(ra), 8) if ra.isdigit() else 3)
            continue
        note(str(r.status_code))
        return r


def diag_summary():
    c = collections.Counter(getattr(_tl, "diag", []))
    return ", ".join(f"{k}x{v}" for k, v in c.most_common(4)) or "no response"


def now():
    return dt.datetime.now(dt.timezone.utc)


def load_sources():
    text = open(SOURCE_FILE).read() if SOURCE_FILE else sess.get(SOURCE_URL, timeout=30).text
    out, seen = [], set()
    for line in text.splitlines():
        m = LINE.match(line)
        if not m:
            continue
        for u in URL.findall(m.group(2)):  # handles "A, B" and trailing notes
            u = u.rstrip(").")
            if u not in seen:
                seen.add(u)
                out.append({"name": m.group(1).strip(), "url": u})
    return out


def parse(url):
    r = get(url)
    r.raise_for_status()
    f = feedparser.parse(r.content)
    if not f.entries:
        note("not-a-feed")
    return f if f.entries else None


def candidates(url):
    p = urlparse(url)
    host = p.netloc.lower()
    if host in ("medium.com", "www.medium.com") and p.path.strip("/"):
        yield f"https://medium.com/feed/{p.path.strip('/')}"
    if host.endswith(".medium.com"):
        yield f"https://{host}/feed"
    yield url  # the URL may itself be a feed
    try:  # <link rel="alternate"> autodiscovery
        r = get(url)
        soup = BeautifulSoup(r.text, "html.parser")
        for l in soup.find_all("link", rel=lambda v: v and "alternate" in v):
            if l.get("href") and any(t in (l.get("type") or "") for t in ("rss", "atom", "xml")):
                yield urljoin(r.url, l["href"])
    except Exception:
        pass
    base = url if url.endswith("/") else url + "/"
    for c in COMMON:
        yield urljoin(base, c)


def discover(url):
    """Find a working feed for a blog page. Returns (parsed feed, feed url) or (None, None)."""
    tried, start = set(), time.monotonic()
    for c in candidates(url):
        if c in tried:
            continue
        if time.monotonic() - start > BLOG_BUDGET:
            break
        tried.add(c)
        try:
            f = parse(c)
            if f:
                return f, c
        except (requests.ConnectionError, requests.Timeout):
            break  # host is down or blocking us; more guesses won't help
        except Exception:
            continue
    return None, None


def load_directory():
    """[(host, path segments, feed url)] from the public OPML directories."""
    import xml.etree.ElementTree as ET
    out = []
    for u in FEED_DIRECTORIES:
        try:
            r = requests.get(u, timeout=30)
            r.raise_for_status()
            for o in ET.fromstring(r.content).iter("outline"):
                x, h = o.get("xmlUrl"), o.get("htmlUrl") or o.get("xmlUrl")
                if x and h:
                    p = urlparse(h)
                    out.append((p.netloc.lower().removeprefix("www."), [s for s in p.path.split("/") if s], x))
        except Exception as ex:
            print(f"::warning::could not load feed directory {u}: {ex}", flush=True)
    return out


def directory_feed(url, directory):
    p = urlparse(url)
    host = p.netloc.lower().removeprefix("www.")
    segs = [s for s in p.path.split("/") if s]
    best, best_score = None, -1
    for h, hs, x in directory:
        if h != host:
            continue
        score = 0
        for a, b in zip(segs, hs):
            if a.lower() != b.lower():
                break
            score += 1
        if host in SHARED_HOSTS and (score < 1 or (hs and score < len(hs))):
            continue  # shared hosts: the first path segment (the publication) must match exactly
        if score >= 1 or not hs or not segs:
            if score > best_score:
                best, best_score = x, score
    return best


def find_feed(url, feeds, overrides, directory):
    for fu, how in ((feeds.get(url), "cached"), (overrides.get(url), "override"), (directory_feed(url, directory), "directory")):
        if fu:
            try:
                f = parse(fu)
                if f:
                    return f, fu, how
            except Exception:
                pass
    f, fu = discover(url)
    return (f, fu, "discovered") if f else (None, None, None)


def valid_date(d):
    if d is None:
        return None
    if d.tzinfo is None:
        d = d.replace(tzinfo=dt.timezone.utc)
    d = d.astimezone(dt.timezone.utc)
    return d if dt.datetime(1995, 1, 1, tzinfo=dt.timezone.utc) <= d <= now() + dt.timedelta(days=1) else None


def entry_date(e):
    for k in ("published_parsed", "updated_parsed"):
        if e.get(k):
            return valid_date(dt.datetime(*e[k][:6], tzinfo=dt.timezone.utc))
    return None


def clean(html, n=280):
    t = BeautifulSoup(html or "", "html.parser").get_text(" ", strip=True)
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "…"


# ---------------------------------------------------------------- post pages

def _find_key(data, key):
    if isinstance(data, dict):
        if isinstance(data.get(key), str):
            return data[key]
        data = list(data.values())
    if isinstance(data, list):
        for v in data:
            r = _find_key(v, key)
            if r:
                return r
    return None


DATE_META = ("article:published_time", "og:article:published_time", "datePublished", "date", "pubdate",
             "publish-date", "publishdate", "DC.date.issued", "dcterms.created", "sailthru.date", "parsely-pub-date")


def page_info(html):
    """Title, description and publication date of a post page, from its own metadata."""
    soup = BeautifulSoup(html, "html.parser")

    def meta(*names):
        for n in names:
            for attr in ("property", "name", "itemprop"):
                t = soup.find("meta", attrs={attr: n})
                if t and t.get("content", "").strip():
                    return t["content"].strip()

    title = meta("og:title", "twitter:title") or (soup.title.get_text(strip=True) if soup.title else None)
    desc = meta("og:description", "description", "twitter:description")
    raw = meta(*DATE_META)
    if not raw:
        for sc in soup.find_all("script", type="application/ld+json"):
            try:
                raw = _find_key(json.loads(sc.string or ""), "datePublished")
            except Exception:
                continue
            if raw:
                break
    if not raw:  # any meta tag that looks like a publication date
        for t in soup.find_all("meta"):
            key = (t.get("property") or t.get("name") or t.get("itemprop") or "").lower()
            if t.get("content") and ("publish" in key or key.endswith("date") or key.endswith("created")) and "modif" not in key and "updat" not in key:
                raw = t["content"]
                break
    if not raw:
        t = soup.find("time", attrs={"datetime": True})
        raw = t["datetime"] if t else None
    if not raw:
        t = soup.find("time")
        raw = t.get_text(" ", strip=True) if t else None
    d = None
    if raw:
        try:
            d = valid_date(dateparser.parse(raw))
        except Exception:
            d = None
    return title, desc, d


def post_page(url):
    r = get(url)
    r.raise_for_status()
    return page_info(r.text)


# ---------------------------------------------------------------- HTML fallback

SKIP_PATH = re.compile(r"/(tag|tags|category|categories|author|authors|topic|topics|page|search|feed|rss|about|careers|jobs|contact)(/|$)", re.I)
SKIP_EXT = re.compile(r"\.(png|jpe?g|gif|svg|webp|pdf|zip|css|js|xml|json)$", re.I)


def site_key(host):
    parts = host.lower().split(".")
    return ".".join(parts[-2:])


def listing_links(html, base):
    """Candidate post links from a blog listing page, best guesses first."""
    soup = BeautifulSoup(html, "html.parser")
    bp = urlparse(base)
    anchors = [a for art in soup.find_all("article") for a in art.find_all("a", href=True)]
    if len(anchors) < 3:
        anchors = [a for h in soup.find_all(["h1", "h2", "h3", "h4"]) for a in h.find_all("a", href=True)]
    if len(anchors) < 3:
        anchors = soup.find_all("a", href=True)
    out, seen = [], set()
    base_path = bp.path.rstrip("/")
    for a in anchors:
        u = urljoin(base, a["href"]).split("#")[0]
        pu = urlparse(u)
        if pu.scheme not in ("http", "https") or site_key(pu.netloc) != site_key(bp.netloc):
            continue
        path = pu.path.rstrip("/")
        if not path or path == base_path or SKIP_PATH.search(path) or SKIP_EXT.search(path) or pu.query and "p=" not in pu.query:
            continue
        last = path.rsplit("/", 1)[-1]
        under = base_path and path.startswith(base_path + "/")
        slugish = "-" in last and len(last) > 12
        if not (under or slugish):
            continue
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def scrape(url, name, known):
    """For blogs without a feed: read the listing page, then each post page's own metadata."""
    start = time.monotonic()
    r = get(url)
    r.raise_for_status()
    links = listing_links(r.text, r.url)[:MAX_SCRAPED]
    if len(links) < 2:
        raise ValueError(f"no post links found on page ({diag_summary()})")
    posts, undated, fetched = [], 0, 0
    for link in links:
        prev = known.get(link)
        if prev and prev.get("published"):  # already have its date; no need to fetch again
            posts.append({k: prev[k] for k in ("id", "source", "title", "summary", "published")})
            continue
        if time.monotonic() - start > SCRAPE_BUDGET:
            break
        try:
            title, desc, d = post_page(link)
        except Exception:
            continue
        fetched += 1
        if not title or not d:  # a post we can't date can't be tagged; likely not a real post
            undated += 1
            continue
        posts.append({"id": link, "source": name, "title": clean(title, 200), "summary": clean(desc),
                      "published": d.isoformat()})
    if len(posts) < 2:
        raise ValueError(f"fewer than 2 dated posts found ({len(links)} links, {fetched} pages read, {undated} without a date)")
    return posts


# ---------------------------------------------------------------- feed-service fallback

FEEDLY = "https://cloud.feedly.com/v3"
_feedly_slots = threading.Semaphore(3)  # be gentle: at most 3 concurrent requests
_feedly_state = {"limited": 0, "tripped_until": 0.0}  # circuit breaker: stop hammering a rate-limiting service
SECOND_PASS_BUDGET = 240  # seconds


def _feedly_get(url):
    """GET against the feed service. After repeated 429s, back off for a while instead of retrying."""
    if time.monotonic() < _feedly_state["tripped_until"]:
        raise ValueError("feed service is rate-limiting; skipped")
    r = sess.get(url, timeout=TIMEOUT)
    note(str(r.status_code))
    if r.status_code == 429:
        _feedly_state["limited"] += 1
        if _feedly_state["limited"] >= 3:
            _feedly_state["tripped_until"] = time.monotonic() + 60
            _feedly_state["limited"] = 0
    else:
        _feedly_state["limited"] = 0
    return r


def _feedly_stream(feed_id):
    with _feedly_slots:
        r = _feedly_get(f"{FEEDLY}/streams/contents?count={MAX_PER_BLOG}&streamId={requests.utils.quote(feed_id, safe='')}")
    r.raise_for_status()
    return r.json().get("items", [])


def feedly_posts(url, name, overrides, directory):
    """For blogs that block GitHub's servers: read their feed through Feedly's public API, whose
    servers (not ours) fetch the blog. Returns posts with the publisher's own dates."""
    p = urlparse(url)
    host = p.netloc.lower()
    ids = []
    if host.endswith("medium.com") and (host != "medium.com" or p.path.strip("/")):
        ids.append(f"feed/https://medium.com/feed/{p.path.strip('/')}" if host == "medium.com" else f"feed/https://{host}/feed")
    else:
        try:
            with _feedly_slots:
                r = _feedly_get(f"{FEEDLY}/search/feeds?count=8&query={requests.utils.quote(url, safe='')}")
            r.raise_for_status()
            want = site_key(host)
            res = [x for x in r.json().get("results", []) if want in (x.get("website") or x.get("feedId", "")).lower()]
            ids += [x["feedId"] for x in sorted(res, key=lambda x: -(x.get("lastUpdated") or 0))[:2]]
        except Exception:
            pass
        # Search found nothing: hand Feedly likely feed URLs and let its servers try them.
        base = url if url.endswith("/") else url + "/"
        guesses = [overrides.get(url), directory_feed(url, directory)] + [urljoin(base, c) for c in COMMON[:5]]
        ids += [f"feed/{g}" for g in guesses if g]
    items, feed_id, tried = [], None, set()
    for fid in ids:
        if fid in tried:
            continue
        tried.add(fid)
        try:
            items = _feedly_stream(fid)
        except Exception:
            continue
        if items:
            feed_id = fid
            break
    if not items:
        raise ValueError(f"feed service has no feed for this site (tried {len(tried)})")
    posts = []
    for it in items:
        link = it.get("canonicalUrl") or (it.get("alternate") or [{}])[0].get("href")
        ms = it.get("published")
        if not link or not ms:
            continue
        d = valid_date(dt.datetime.fromtimestamp(ms / 1000, dt.timezone.utc))
        body = (it.get("summary") or it.get("content") or {}).get("content", "")
        posts.append({"id": link, "source": name, "title": clean(it.get("title"), 200) or link,
                      "summary": clean(body), "published": d.isoformat() if d else None})
    if not posts:
        raise ValueError("feed service returned no dated posts")
    return posts, feed_id


# ---------------------------------------------------------------- per blog

def work(src, feeds, overrides, directory, known):
    name, url = src["name"], src["url"]
    st = {"name": name, "url": url, "ok": False}
    _tl.diag = []
    try:
        f, feed_url, how = find_feed(url, feeds, overrides, directory)
        if f:
            posts = []
            for e in f.entries[:MAX_PER_BLOG]:
                link = e.get("link")
                if not link:
                    continue
                d = entry_date(e)
                posts.append({
                    "id": link, "source": name, "title": clean(e.get("title"), 200) or link,
                    "summary": clean(e.get("summary") or (e.get("content") or [{}])[0].get("value")),
                    "published": d.isoformat() if d else None,
                })
            # Undated feed items: take the date from the post page itself.
            looked = 0
            for p in posts:
                if p["published"]:
                    continue
                prev = known.get(p["id"])
                if prev and prev.get("published"):
                    p["published"] = prev["published"]
                elif looked < MAX_BACKFILL:
                    looked += 1
                    try:
                        _, _, d = post_page(p["id"])
                        p["published"] = d.isoformat() if d else None
                    except Exception:
                        pass
            st.update(ok=True, method=how, feed=feed_url, count=len(posts))
            return st, posts, feed_url
        # No feed anywhere: fall back to reading the HTML listing.
        try:
            posts = scrape(url, name, known)
            st.update(ok=True, method="scraped", count=len(posts))
            return st, posts, None
        except Exception as ex:
            scrape_err = str(ex)[:90]
        try:
            posts, fid = feedly_posts(url, name, overrides, directory)
            st.update(ok=True, method="feed-service", feed=fid, count=len(posts))
            return st, posts, None
        except Exception as ex:
            st["error"] = f"no feed ({diag_summary()}); scrape: {scrape_err}; feed service: {str(ex)[:90]}"
            return st, [], None
    except Exception as ex:
        st["error"] = f"{str(ex)[:120]} ({diag_summary()})"
        return st, [], None


def main():
    os.makedirs(DATA, exist_ok=True)
    def load(n, default):
        try:
            return json.load(open(os.path.join(DATA, n)))
        except Exception:
            return default
    feeds = load("feeds.json", {})
    overrides = {k: v for k, v in json.load(open(os.path.join(os.path.dirname(__file__), "feed_overrides.json"))).items() if not k.startswith("_")}
    old = {p["id"]: p for p in load("posts.json", {"posts": []})["posts"]}
    sources = load_sources()
    directory = load_directory()
    print(f"Feed directory: {len(directory)} known feeds; overrides: {len(overrides)}", flush=True)

    statuses, fetched = [], []
    t0 = time.time()
    print(f"Fetching {len(sources)} blogs ({len(feeds)} feeds cached)", flush=True)
    print("::group::Fetching blogs", flush=True)
    with cf.ThreadPoolExecutor(32) as ex:
        futs = [ex.submit(work, s, feeds, overrides, directory, old) for s in sources]
        for n, fut in enumerate(cf.as_completed(futs), 1):
            st, posts, fu = fut.result()
            statuses.append(st)
            fetched += posts
            if fu:
                feeds[st["url"]] = fu
            res = f"{len(posts)} posts via {st['method']}" if st["ok"] else f"FAILED: {st.get('error')}"
            print(f"[{n}/{len(sources)}] {st['name']} - {res}", flush=True)
    print("::endgroup::", flush=True)

    # Second pass: the feed service rate-limits bursts, so retry what failed one at a time.
    failed = [st for st in statuses if not st["ok"]]
    if failed:
        print(f"::group::Second pass for {len(failed)} failed blogs (slow, one at a time)", flush=True)
        t_pass = time.monotonic()
        for st in failed:
            if time.monotonic() - t_pass > SECOND_PASS_BUDGET:
                print("  time budget used up; remaining blogs stay failed this run", flush=True)
                break
            wait = _feedly_state["tripped_until"] - time.monotonic()
            if wait > 0:
                time.sleep(min(wait, 30))
            time.sleep(1.5)
            _tl.diag = []
            try:
                posts, fid = feedly_posts(st["url"], st["name"], overrides, directory)
            except Exception as ex:
                print(f"  still failing: {st['name']} - {str(ex)[:90]}", flush=True)
                continue
            st.update(ok=True, method="feed-service", feed=fid, count=len(posts))
            st.pop("error", None)
            fetched += posts
            print(f"  recovered: {st['name']} - {len(posts)} posts", flush=True)
        print("::endgroup::", flush=True)
    for st in sorted(statuses, key=lambda x: x["name"]):
        if not st["ok"]:
            print(f"::warning title=No feed for {st['name']}::{st.get('error')} ({st['url']})", flush=True)
    ts = now()
    rescanned = {st["name"] for st in statuses if st["ok"] and st.get("method") in ("scraped", "feed-service")}
    merged = {i: p for i, p in old.items() if p.get("published") or p["source"] not in rescanned}
    for p in fetched:
        prev = merged.get(p["id"])
        p["first_seen"] = prev["first_seen"] if prev else ts.isoformat()
        merged[p["id"]] = p
    cutoff = ts - dt.timedelta(days=KEEP_DAYS)
    def when(p):
        return dt.datetime.fromisoformat(p["published"] or p["first_seen"])
    posts = sorted((p for p in merged.values() if when(p) >= cutoff), key=when, reverse=True)

    json.dump({"generated": ts.isoformat(), "posts": posts}, open(os.path.join(DATA, "posts.json"), "w"), ensure_ascii=False, indent=0)
    json.dump({"generated": ts.isoformat(), "sources": statuses}, open(os.path.join(DATA, "status.json"), "w"), indent=0)
    json.dump(feeds, open(os.path.join(DATA, "feeds.json"), "w"), indent=0, sort_keys=True)
    ok = sum(s["ok"] for s in statuses)
    new = sum(1 for p in posts if p["first_seen"] == ts.isoformat())
    secs = time.time() - t0
    print(f"Done in {secs:.0f}s: {ok}/{len(statuses)} blogs ok, {new} new posts, {len(posts)} posts kept", flush=True)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as f:
            f.write(f"## Blog refresh\n\n| | |\n|--|--|\n| Blogs with a working feed | {ok} / {len(statuses)} |\n"
                    f"| New posts this run | {new} |\n| Posts kept | {len(posts)} |\n| Duration | {secs:.0f}s |\n")
            bad = [s for s in statuses if not s["ok"]]
            if bad:
                f.write("\n### Blogs without a working feed\n\n| Blog | Reason |\n|--|--|\n")
                f.writelines(f"| [{s['name']}]({s['url']}) | {s.get('error')} |\n" for s in sorted(bad, key=lambda x: x["name"]))


if __name__ == "__main__":
    main()
