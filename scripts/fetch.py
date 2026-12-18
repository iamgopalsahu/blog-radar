#!/usr/bin/env python3
"""Fetch new posts from every blog listed in the source README.

Source list format (one per line):  * Company Name https://blog.example.com/
Outputs site/data/posts.json and site/data/status.json.
"""
import concurrent.futures as cf
import json, os, re, sys, time, datetime as dt
from urllib.parse import urljoin, urlparse

import feedparser, requests
from bs4 import BeautifulSoup

SOURCE_URL = os.environ.get(
    "SOURCES_URL",
    "https://raw.githubusercontent.com/iamgopalsahu/Engineering-Blogs-Masterlist/main/README.md",
)
SOURCE_FILE = os.environ.get("SOURCES_FILE")  # local override (testing)
DATA = os.path.join(os.path.dirname(__file__), "..", "site", "data")
KEEP_DAYS = int(os.environ.get("KEEP_DAYS", "120"))
MAX_PER_BLOG = 30
TIMEOUT = 20
UA = "Mozilla/5.0 (compatible; BlogRadar/1.0; +https://github.com)"
COMMON = ["feed", "rss", "feed.xml", "rss.xml", "atom.xml", "index.xml", "feed/", "rss/"]
LINE = re.compile(r"^\s*[*-]\s+(.+?)\s+(https?://.*)$")
URL = re.compile(r"https?://[^\s,]+")

sess = requests.Session()
sess.headers["User-Agent"] = UA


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
    r = sess.get(url, timeout=TIMEOUT, allow_redirects=True)
    r.raise_for_status()
    f = feedparser.parse(r.content)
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
        r = sess.get(url, timeout=TIMEOUT)
        soup = BeautifulSoup(r.text, "html.parser")
        for l in soup.find_all("link", rel=lambda v: v and "alternate" in v):
            if l.get("href") and any(t in (l.get("type") or "") for t in ("rss", "atom", "xml")):
                yield urljoin(r.url, l["href"])
    except Exception:
        pass
    base = url if url.endswith("/") else url + "/"
    for c in COMMON:
        yield urljoin(base, c)
    root = f"{p.scheme}://{p.netloc}/"
    for c in COMMON[:4]:
        yield root + c


def discover(url):
    tried = set()
    for c in candidates(url):
        if c in tried:
            continue
        tried.add(c)
        try:
            if parse(c):
                return c
        except Exception:
            continue
    return None


def entry_date(e):
    for k in ("published_parsed", "updated_parsed"):
        if e.get(k):
            return dt.datetime(*e[k][:6], tzinfo=dt.timezone.utc)
    return None


def clean(html, n=280):
    t = BeautifulSoup(html or "", "html.parser").get_text(" ", strip=True)
    return t if len(t) <= n else t[:n].rsplit(" ", 1)[0] + "…"


def work(src, feeds):
    name, url = src["name"], src["url"]
    st = {"name": name, "url": url, "ok": False}
    try:
        feed_url = feeds.get(url)
        f = None
        if feed_url:
            try:
                f = parse(feed_url)
            except Exception:
                f = None
        if not f:
            feed_url = discover(url)
            f = parse(feed_url) if feed_url else None
        if not f:
            st["error"] = "no feed found"
            return st, [], None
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
        st.update(ok=True, feed=feed_url, count=len(posts))
        return st, posts, feed_url
    except Exception as ex:
        st["error"] = str(ex)[:150]
        return st, [], None


def main():
    os.makedirs(DATA, exist_ok=True)
    def load(n, default):
        try:
            return json.load(open(os.path.join(DATA, n)))
        except Exception:
            return default
    feeds = load("feeds.json", {})
    old = {p["id"]: p for p in load("posts.json", {"posts": []})["posts"]}
    sources = load_sources()
    print(f"{len(sources)} blogs", file=sys.stderr)

    statuses, fetched = [], []
    with cf.ThreadPoolExecutor(16) as ex:
        for st, posts, fu in ex.map(lambda s: work(s, feeds), sources):
            statuses.append(st)
            fetched += posts
            if fu:
                feeds[st["url"]] = fu
    ts = now()
    merged = dict(old)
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
    print(f"{ok}/{len(statuses)} blogs ok, {len(posts)} posts kept", file=sys.stderr)


if __name__ == "__main__":
    main()
