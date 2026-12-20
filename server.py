"""
chaptercomments-server
FastAPI + SQLite caching server for the KOReader chaptercomments.koplugin thin client.

Run locally:
    uvicorn server:app --host 0.0.0.0 --port 8000

Render: set start command to
    uvicorn server:app --host 0.0.0.0 --port $PORT

Env vars:
    CC_DB_PATH         SQLite path (default: chaptercomments.sqlite)
    CC_CACHE_TTL       seconds (default: 21600 = 6h)
    CC_PREFETCH_EVERY  seconds (default: 10800 = 3h)
    CC_PROVIDER_TIMEOUT  seconds per provider (default: 6)
"""

import asyncio
import json
import os
import re
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

# --------------------------------------------------------------------------- config
CACHE_TTL = int(os.environ.get("CC_CACHE_TTL", "21600"))
DB_PATH = os.environ.get("CC_DB_PATH", "chaptercomments.sqlite")
PREFETCH_EVERY = int(os.environ.get("CC_PREFETCH_EVERY", "10800"))
PROVIDER_TIMEOUT = float(os.environ.get("CC_PROVIDER_TIMEOUT", "6"))

UA = "KOReader-ChapterComments-Server/0.1 (local; contact: maintainer@example.com)"
REDDIT_UA = "linux:koreader.chaptercomments:v0.1 (by /u/ereader_client)"

# Arctic Shift (successor to PullPush) — indexes old.reddit content.
ARCTIC = "https://arctic-shift.photon-reddit.com/api"

# --------------------------------------------------------------------------- database
def _db() -> sqlite3.Connection:
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c

def init_db() -> None:
    c = _db()
    c.executescript("""
    CREATE TABLE IF NOT EXISTS books (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        canonical_title TEXT NOT NULL,
        author TEXT,
        kind TEXT NOT NULL,
        source_id TEXT,
        source_name TEXT,
        total_chapters INTEGER DEFAULT 0,
        updated_at REAL NOT NULL
    );
    CREATE TABLE IF NOT EXISTS chapter_comments (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        book_id INTEGER NOT NULL,
        chapter_key TEXT NOT NULL,
        mode TEXT NOT NULL,
        chapter_number REAL,
        total_chapters INTEGER,
        progress REAL,
        spoiler_gated INTEGER DEFAULT 0,
        comments_json TEXT NOT NULL,
        fetched_at REAL NOT NULL,
        FOREIGN KEY (book_id) REFERENCES books(id),
        UNIQUE (book_id, chapter_key)
    );
    CREATE INDEX IF NOT EXISTS ix_cc_lookup ON chapter_comments(book_id, chapter_key);
    CREATE INDEX IF NOT EXISTS ix_books_title ON books(canonical_title);
    """)
    c.commit()
    c.close()

# --------------------------------------------------------------------------- helpers
def norm_title(s: str) -> str:
    if not s:
        return ""
    s = re.sub(r"\.(cbz|cbr|cb7|pdf|djvu|epub|mobi|azw3)$", "", s, flags=re.I)
    s = re.sub(r"\[[^\]]*\]", " ", s)
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"\b(vol|volume|ch|chapter|ep|episode)\b[\s\.#_-]*\d+", " ", s, flags=re.I)
    return re.sub(r"\s+", " ", s).strip().lower()

def _g(x) -> str:
    """Format a chapter number for regex/URL use (32.0 -> '32')."""
    try:
        return f"{float(x):g}"
    except (TypeError, ValueError):
        return str(x)

def _chapter_in(text: str, chapter) -> bool:
    """True if text mentions chapter N (or, when chapter is None, anything chapter-ish)."""
    if chapter is None:
        return True
    n = _g(chapter)
    return re.search(rf"(?:chapter|ch\.?|episode|ep\.?|vol\.?|volume)\s*#?\s*{n}\b", text, re.I) is not None

def html_to_text(html: Optional[str]) -> str:
    """HTML -> plain text, spoiler divs converted to >!...!< markers."""
    if not html:
        return ""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    for div in soup.find_all("div"):
        classes = div.get("class") or []
        if isinstance(classes, str):
            classes = classes.split()
        if any("spoiler" in c.lower() for c in classes):
            inner = div.get_text(" ", strip=True)
            div.replace_with(f">!{inner}!<")
    for bq in soup.find_all("blockquote"):
        bq.decompose()
    text = soup.get_text("\n", strip=True)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    return text.strip()

async def _get(client: httpx.AsyncClient, url: str, params=None, headers=None) -> Optional[httpx.Response]:
    try:
        return await client.get(url, params=params, headers=headers or {"User-Agent": UA}, timeout=20.0)
    except Exception:
        return None

async def _get_json(client, url, params=None, headers=None) -> Optional[dict]:
    r = await _get(client, url, params, headers)
    if r is None or r.status_code != 200:
        return None
    try:
        return r.json()
    except Exception:
        return None

async def _get_html(client, url, params=None, headers=None) -> Optional[str]:
    r = await _get(client, url, params, headers)
    if r is None or r.status_code != 200:
        return None
    return r.text

# --------------------------------------------------------------------------- providers
# Each returns dict or None:
#   {source, mode, chapter, total_chapters, progress, spoiler_gated,
#    comments:[{author,date,text}], matched_title}

async def prov_mangadex(client, title, author, kind, chapter, progress):
    if kind != "manga":
        return None
    data = await _get_json(
        client, "https://api.mangadex.org/manga",
        params={"limit": 5, "order[relevance]": "desc", "title": title},
    )
    if not data:
        return None
    manga = None
    for m in data.get("data", []):
        a = m.get("attributes", {}) or {}
        names = [a.get("title", {}).get("en", "")]
        for alt in (a.get("altTitles") or []):
            if isinstance(alt, dict):
                names.extend(alt.values())
        if any(norm_title(n) == norm_title(title) for n in names if n):
            manga = m
            break
    if not manga and data.get("data"):
        manga = data["data"][0]
    if not manga:
        return None
    mid = manga["id"]
    matched = (manga.get("attributes") or {}).get("title", {}).get("en", title)

    agg = await _get_json(client, f"https://api.mangadex.org/manga/{mid}/aggregate",
                         params={"translatedLanguage[]": "en"})
    total = 0
    chapter_id = None
    if agg:
        for vol in (agg.get("volumes") or {}).values():
            for ch in ((vol or {}).get("chapters") or {}).values():
                total += 1
                try:
                    if chapter is not None and abs(float(ch.get("chapter") or 0) - float(chapter)) < 1e-9:
                        chapter_id = ch["id"]
                except (TypeError, ValueError):
                    pass
    if chapter is not None and not chapter_id:
        return {"source": "MangaDex", "mode": "chapter", "chapter": chapter, "total_chapters": total,
                "progress": progress, "spoiler_gated": False, "comments": [], "matched_title": matched}

    thread_id = None
    if chapter_id:
        stats = await _get_json(client, f"https://api.mangadex.org/statistics/chapter/{chapter_id}")
        if stats:
            st = (stats.get("statistics") or {}).get(chapter_id, {})
            thread_id = (st.get("comments") or {}).get("threadId")

    comments = []
    if thread_id:
        html = await _get_html(client, f"https://forums.mangadex.org/threads/{thread_id}/")
        if html:
            soup = BeautifulSoup(html, "html.parser")
            for art in soup.find_all("article"):
                if not any("message--post" in (c or "") for c in (art.get("class") or [])):
                    continue
                bb = art.find("div", class_="bbWrapper")
                if not bb:
                    continue
                comments.append({
                    "author": art.get("data-author") or "?",
                    "date": (art.find("time").get("datetime", "")[:10] if art.find("time") else ""),
                    "text": html_to_text(str(bb)),
                })
    return {"source": "MangaDex", "mode": "chapter", "chapter": chapter, "total_chapters": total,
            "progress": progress, "spoiler_gated": False, "comments": comments, "matched_title": matched}


# --------------------------------------------------------------------------- Reddit via Arctic Shift
async def _arctic_posts(client, query: str, subreddit: Optional[str] = None):
    params = {"query": query, "limit": 100}
    if subreddit:
        params["subreddit"] = subreddit
    data = await _get_json(client, f"{ARCTIC}/posts/search", params=params,
                          headers={"User-Agent": REDDIT_UA})
    return (data or {}).get("data") or []

async def _arctic_comments(client, link_id: str):
    data = await _get_json(client, f"{ARCTIC}/comments/search",
                          params={"link_id": link_id, "limit": 100},
                          headers={"User-Agent": REDDIT_UA})
    return (data or {}).get("data") or []

async def prov_reddit(client, title, author, kind, chapter, progress):
    subs = ["manga"] if kind == "manga" else ["LightNovels", "ProgressionFantasy", "books"]
    query = f"{title} chapter {_g(chapter)}" if chapter is not None else title

    for sub in subs:
        posts = await _arctic_posts(client, query, sub)
        if not posts:
            # retry with the bare title (chapter words may kill recall)
            posts = await _arctic_posts(client, title, sub)
        if not posts:
            continue

        want = norm_title(title)
        candidates = []
        for p in posts:
            if not isinstance(p, dict):
                continue
            ptitle = p.get("title") or ""
            if want not in norm_title(ptitle):
                continue
            if chapter is not None and not _chapter_in(ptitle + " " + (p.get("selftext") or ""), chapter):
                continue
            candidates.append(p)
        if not candidates:
            continue

        comments, seen = [], set()
        for p in candidates[:5]:
            pid = str(p.get("id") or "")
            if not pid:
                continue
            raw = await _arctic_comments(client, pid)
            for c in raw:
                if not isinstance(c, dict):
                    continue
                body = c.get("body") or ""
                if body in ("[deleted]", "[removed]", ""):
                    continue
                key = (c.get("author"), body)
                if key in seen:
                    continue
                seen.add(key)
                comments.append({
                    "author": c.get("author") or "?",
                    "date": time.strftime("%Y-%m-%d", time.localtime(int(c.get("created_utc") or 0))),
                    "text": body,
                })
        if comments:
            return {"source": "Reddit (Arctic Shift)", "mode": "chapter", "chapter": chapter,
                    "total_chapters": 0, "progress": progress, "spoiler_gated": False,
                    "comments": comments, "matched_title": title}
    return None


# --------------------------------------------------------------------------- Jikan / MAL
def _parse_mal_forum(html: str):
    """Extract {author, date, text} from a MAL forum topic page."""
    soup = BeautifulSoup(html, "html.parser")
    containers = soup.find_all("div", attrs={"id": re.compile(r"^(post|message)")})
    if not containers:
        containers = soup.find_all("div", class_=lambda c: c and
                                  "forum-topic-post" in " ".join(c if isinstance(c, list) else [c]))
    if not containers:
        return []

    # Drop nested containers (outer div text contains inner div text).
    keep = []
    for i, c in enumerate(containers):
        ti = c.get_text(" ", strip=True)
        if not ti:
            continue
        nested = False
        for j, other in enumerate(containers):
            if i == j:
                continue
            tj = other.get_text(" ", strip=True)
            if tj and ti != tj and ti in tj:
                nested = True
                break
        if not nested:
            keep.append(c)

    posts, seen = [], set()
    for div in keep:
        author = div.get("data-username")
        if not author:
            a = div.find("a", href=re.compile(r"/profile/"))
            if a:
                author = a.get_text(" ", strip=True)
        if not author:
            u = div.find(class_=lambda c: c and "username" in " ".join(c if isinstance(c, list) else [c]))
            if u:
                author = u.get_text(" ", strip=True)
        t = div.find("time")
        date = t.get("datetime", "")[:10] if t else ""
        text = html_to_text(str(div))
        if not text:
            continue
        key = (author or "", text[:200])
        if key in seen:
            continue
        seen.add(key)
        posts.append({"author": author or "?", "date": date, "text": text})
    return posts


async def prov_jikan(client, title, author, kind, chapter, progress):
    data = await _get_json(client, "https://api.jikan.moe/v4/manga",
                          params={"q": title, "limit": 5})
    if not data:
        return None
    manga = None
    for m in data.get("data", []):
        if norm_title(m.get("title", "")) == norm_title(title):
            manga = m
            break
    if not manga and data.get("data"):
        manga = data["data"][0]
    if not manga:
        return None
    mid = manga["mal_id"]
    matched = manga.get("title", title)
    total = manga.get("chapters") or 0

    topics = None
    for params in ({"filter": "episode"}, None):
        topics = await _get_json(client, f"https://api.jikan.moe/v4/manga/{mid}/forum", params=params)
        if topics:
            break
    if not topics:
        return None

    topic_id = None
    for t in (topics.get("data") or []):
        if not isinstance(t, dict):
            continue
        ttitle = t.get("title") or ""
        if chapter is not None and _chapter_in(ttitle, chapter):
            topic_id = t.get("topic_id")
            break
    if topic_id is None and chapter is None:
        # book-level: most-replied topic if available
        best, best_n = None, -1
        for t in (topics.get("data") or []):
            if not isinstance(t, dict):
                continue
            n = int(t.get("replies") or t.get("comments_count") or 0)
            if n > best_n:
                best, best_n = t, n
        if best:
            topic_id = best.get("topic_id")

    if not topic_id:
        return {"source": "MyAnimeList", "mode": "chapter" if chapter is not None else "book_progress",
                "chapter": chapter, "total_chapters": total, "progress": progress,
                "spoiler_gated": chapter is None and progress < 0.90,
                "comments": [], "matched_title": matched}

    html = await _get_html(client, f"https://myanimelist.net/forum/?topicid={topic_id}",
                          headers={"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"})
    comments = _parse_mal_forum(html) if html else []
    return {"source": "MyAnimeList", "mode": "chapter" if chapter is not None else "book_progress",
            "chapter": chapter, "total_chapters": total, "progress": progress,
            "spoiler_gated": chapter is None and progress < 0.90,
            "comments": comments, "matched_title": matched}


async def prov_openlibrary(client, title, author, kind, chapter, progress):
    if kind != "novel":
        return None
    data = await _get_json(client, "https://openlibrary.org/search.json",
                          params={"q": title, "limit": 5})
    if not data:
        return None
    docs = data.get("docs") or []
    if not docs:
        return None
    book = docs[0]
    matched = book.get("title") or title
    key = book.get("key") or ""
    authors = book.get("author_name") or []
    comments = [{"author": "Open Library", "date": "",
                 "text": 'Open Library: "%s"' % matched + ((" by " + ", ".join(authors)) if authors else "")}]
    if key:
        meta = await _get_json(client, f"https://openlibrary.org{key}.json")
        if meta:
            desc = meta.get("description")
            if isinstance(desc, dict):
                desc = desc.get("value", "")
            if desc:
                comments.append({"author": "Open Library", "date": "", "text": "Description: " + desc})
            fs = meta.get("first_sentence")
            if isinstance(fs, dict):
                fs = fs.get("value", "")
            if fs:
                comments.append({"author": "Open Library", "date": "", "text": "First sentence: " + fs})
    return {"source": "Open Library", "mode": "book_progress", "chapter": None, "total_chapters": 0,
            "progress": progress, "spoiler_gated": progress < 0.90,
            "comments": comments, "matched_title": matched}


PROVIDERS = [prov_mangadex, prov_jikan, prov_reddit, prov_openlibrary]

# --------------------------------------------------------------------------- cache / resolution
def resolve_book(c, title, author, kind) -> int:
    nt = norm_title(title)
    row = c.execute("SELECT id FROM books WHERE canonical_title=? AND kind=? LIMIT 1", (nt, kind)).fetchone()
    if row:
        return row["id"]
    c.execute("INSERT INTO books (canonical_title, author, kind, updated_at) VALUES (?,?,?,?)",
              (nt, author, kind, time.time()))
    c.commit()
    return c.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]

def get_cached(c, book_id: int, chapter_key: str):
    row = c.execute("SELECT comments_json, fetched_at FROM chapter_comments WHERE book_id=? AND chapter_key=?",
                    (book_id, chapter_key)).fetchone()
    if not row:
        return None
    if time.time() - row["fetched_at"] > CACHE_TTL:
        return None
    try:
        return json.loads(row["comments_json"])
    except Exception:
        return None

def save_cache(c, book_id: int, chapter_key: str, payload: dict) -> None:
    c.execute("""INSERT OR REPLACE INTO chapter_comments
        (book_id, chapter_key, mode, chapter_number, total_chapters, progress, spoiler_gated,
         comments_json, fetched_at)
        VALUES (?,?,?,?,?,?,?,?,?)""",
        (book_id, chapter_key, payload.get("mode"), payload.get("chapter"),
         payload.get("total_chapters"), payload.get("progress"),
         1 if payload.get("spoiler_gated") else 0, json.dumps(payload), time.time()))
    c.commit()

# --------------------------------------------------------------------------- fan-out
async def _run_provider(client, prov, title, author, kind, chapter, progress):
    try:
        return await asyncio.wait_for(
            prov(client, title, author, kind, chapter, progress), timeout=PROVIDER_TIMEOUT
        )
    except Exception:
        return None

async def fetch_all(client, title, author, kind, chapter, progress):
    results = await asyncio.gather(*[
        _run_provider(client, p, title, author, kind, chapter, progress) for p in PROVIDERS
    ])
    for r in results:
        if r and r.get("comments"):
            return r
    return None

# --------------------------------------------------------------------------- prefetch
async def prefetch_loop() -> None:
    while True:
        await asyncio.sleep(PREFETCH_EVERY)
        try:
            c = _db()
            rows = c.execute("SELECT canonical_title, author, kind FROM books ORDER BY updated_at DESC LIMIT 20").fetchall()
            c.close()
            async with httpx.AsyncClient(timeout=20.0) as client:
                for row in rows:
                    await fetch_all(client, row["canonical_title"], row["author"],
                                    row["kind"], None, 0.0)
        except Exception:
            pass

# --------------------------------------------------------------------------- app
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    app.state.http = httpx.AsyncClient(
        timeout=httpx.Timeout(20.0, connect=5.0),
        headers={"User-Agent": UA},
        follow_redirects=True,
    )
    task = asyncio.create_task(prefetch_loop())
    try:
        yield
    finally:
        task.cancel()
        await app.state.http.aclose()

app = FastAPI(lifespan=lifespan, title="Chapter Comments Server")

@app.get("/comments")
async def comments(
    title: str = Query(...),
    author: Optional[str] = Query(None),
    kind: str = Query("novel"),
    chapter: Optional[float] = Query(None),
    progress: float = Query(0.0),
    force_refresh: bool = Query(False),
):
    chapter_key = _g(chapter) if chapter is not None else "__book_end"

    c = _db()
    book_id = resolve_book(c, title, author, kind)
    cached = None if force_refresh else get_cached(c, book_id, chapter_key)
    c.close()
    if cached:
        return JSONResponse(cached)

    result = await fetch_all(app.state.http, title, author, kind, chapter, progress)
    if result:
        result["progress"] = progress
        result.setdefault("matched_title", title)
        try:
            bc = _db()
            bid = resolve_book(bc, title, author, kind)
            save_cache(bc, bid, chapter_key, result)
            bc.close()
        except Exception:
            pass
        return JSONResponse(result)

    return JSONResponse({
        "source": "none",
        "mode": "chapter" if chapter is not None else "book_progress",
        "chapter": chapter,
        "total_chapters": 0,
        "progress": progress,
        "spoiler_gated": False,
        "comments": [],
        "matched_title": title,
    })

@app.get("/health")
async def health():
    return {"status": "ok"}
