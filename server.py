"""
chaptercomments-server
FastAPI + SQLite caching server for the KOReader chaptercomments.koplugin thin client.

Run locally:
    pip install -r requirements.txt
    uvicorn server:app --host 0.0.0.0 --port 8000

Environment variables:
    CC_DB_PATH         SQLite database path  (default: chaptercomments.sqlite)
    CC_CACHE_TTL       Cache TTL in seconds  (default: 21600 = 6 hours)
    CC_PREFETCH_EVERY  Background refresh interval in seconds (default: 10800 = 3h)
"""

import json
import os
import re
import sqlite3
import time
import asyncio
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from bs4 import BeautifulSoup
from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse

# --------------------------------------------------------------------------- config
CACHE_TTL = int(os.environ.get("CC_CACHE_TTL", "21600"))
DB_PATH = os.environ.get("CC_DB_PATH", "chaptercomments.sqlite")
UA = "KOReader-ChapterComments-Server/0.1 (local)"
PREFETCH_EVERY = int(os.environ.get("CC_PREFETCH_EVERY", "10800"))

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
    """Strip extensions, bracketed tags, parentheses, and volume/chapter tokens."""
    if not s:
        return ""
    s = re.sub(r"\.(cbz|cbr|cb7|pdf|djvu|epub|mobi|azw3)$", "", s, flags=re.I)
    s = re.sub(r"\[[^\]]*\]", " ", s)
    s = re.sub(r"\([^)]*\)", " ", s)
    s = re.sub(r"\b(vol|volume|ch|chapter|ep|episode)\b[\s\.#_-]*\d+", " ", s, flags=re.I)
    s = re.sub(r"[:\-_/]+", " ", s)
    s=re.sub(r"[:\-_/]+", " ", s); return re.sub(r"\s+", " ", s).strip()

def html_to_text(html: Optional[str]) -> str:
    """Convert provider HTML to plain text, turning spoiler blocks into >!...!<."""
    if not html:
        return ""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    for div in soup.find_all("div", class_=lambda c: c and "spoiler" in " ".join(c if isinstance(c, list) else [c])):
        inner = div.get_text(" ", strip=True)
        div.replace_with(f">!{inner}!<")
    text = soup.get_text("\n", strip=True)
    text = re.sub(r"\n\s*\n+", "\n\n", text)
    return text.strip()

async def fetch_json(client: httpx.AsyncClient, url: str, params=None, headers=None) -> Optional[dict]:
    try:
        r = await client.get(url, params=params, headers=headers or {"User-Agent": UA, "Accept": "application/json"}, timeout=6.0)
        if r.status_code == 200:
            return r.json()
    except Exception:
        pass
    return None

async def fetch_html(client: httpx.AsyncClient, url: str, params=None, headers=None) -> Optional[str]:
    try:
        r = await client.get(url, params=params, headers=headers or {"User-Agent": UA, "Accept": "text/html"}, timeout=6.0)
        if r.status_code == 200:
            return r.text
    except Exception:
        pass
    return None

# --------------------------------------------------------------------------- providers
# Each provider returns a dict or None. Dict keys:
#   source, mode, chapter, total_chapters, progress, spoiler_gated,
#   comments=[{author,date,text}], matched_title

async def prov_mangadex(client, title, author, kind, chapter, progress):
    if kind != "manga":
        return None
    data = await fetch_json(
        client,
        "https://api.mangadex.org/manga",
        params={"limit": 5, "order[relevance]": "desc", "title": norm_title(title)},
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
        if any(norm_title(n).lower() == norm_title(title).lower() for n in names if n):
            manga = m
            break
    if not manga and data.get("data"):
        manga = data["data"][0]
    if not manga:
        return None
    mid = manga["id"]
    matched = (manga.get("attributes") or {}).get("title", {}).get("en", title)

    agg = await fetch_json(
        client,
        f"https://api.mangadex.org/manga/{mid}/aggregate",
        params={"translatedLanguage[]": "en"},
    )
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
        stats = await fetch_json(client, f"https://api.mangadex.org/statistics/chapter/{chapter_id}")
        if stats:
            st = (stats.get("statistics") or {}).get(chapter_id, {})
            c = st.get("comments") or {}
            thread_id = c.get("threadId")

    comments = []
    if thread_id:
        html = await fetch_html(client, f"https://forums.mangadex.org/threads/{thread_id}/")
        if html:
            soup = BeautifulSoup(html, "html.parser")
            for art in soup.find_all("article", class_=lambda c: c and "message--post" in " ".join(c if isinstance(c, list) else [c])):
                bb = art.find("div", class_="bbWrapper")
                if not bb:
                    continue
                author_name = art.get("data-author") or "?"
                t = art.find("time")
                date = t.get("datetime", "")[:10] if t else ""
                text = html_to_text(str(bb))
                if text:
                    comments.append({"author": author_name, "date": date, "text": text})

    return {"source": "MangaDex", "mode": "chapter", "chapter": chapter, "total_chapters": total,
            "progress": progress, "spoiler_gated": False, "comments": comments, "matched_title": matched}

async def prov_jikan(client, title, author, kind, chapter, progress):
    data = await fetch_json(client, "https://api.jikan.moe/v4/manga", params={"q": norm_title(title), "limit": 5})
    if not data:
        return None
    manga = None
    for m in data.get("data", []):
        if norm_title(m.get("title", "")).lower() == norm_title(title).lower():
            manga = m
            break
    if not manga and data.get("data"):
        manga = data["data"][0]
    if not manga:
        return None
    mid = manga["mal_id"]
    matched = manga.get("title", title)
    total = manga.get("chapters") or 0

    topics = await fetch_json(client, f"https://api.jikan.moe/v4/manga/{mid}/forum", params={"filter": "episode"})
    topic_id = None
    if topics:
        for t in topics.get("data", []):
            ttitle = t.get("title", "")
            if chapter is not None and re.search(rf"chapter[\s:_\.-#]*{chapter}", ttitle, re.I):
                topic_id = t.get("topic_id")
                break
        if not topic_id and topics.get("data"):
            topic_id = topics["data"][0].get("topic_id")

    comments = []
    if topic_id:
        html = await fetch_html(client, f"https://myanimelist.net/forum/?topicid={topic_id}")
        if html:
            soup = BeautifulSoup(html, "html.parser")
            for cell in soup.find_all("div", id=re.compile(r"^post\d+")):
                u = cell.find("a", href=re.compile(r"/profile/"))
                author_name = u.get_text(strip=True) if u else "?"
                time_tag = cell.find("time")
                date = time_tag.get("datetime", "")[:10] if time_tag else ""
                body = cell.find("div", id=re.compile(r"^message\d+")) or cell.find("td", class_=lambda c: c and "forum-topic-post-content" in str(c))
                text = html_to_text(str(body or cell))
                if text:
                    comments.append({"author": author_name, "date": date, "text": text})

    mode = "chapter" if chapter is not None else "book_progress"
    spoiler_gated = (chapter is None and progress < 0.90)
    return {"source": "MyAnimeList", "mode": mode, "chapter": chapter, "total_chapters": total,
            "progress": progress, "spoiler_gated": spoiler_gated, "comments": comments, "matched_title": matched}

async def prov_reddit(client, title, author, kind, chapter, progress):
    clean = norm_title(title)
    subs = ["manga"] if kind == "manga" else ["books", "LightNovels", "ProgressionFantasy", "scifi"]
    ch_str = f"{int(chapter) if chapter == int(chapter) else chapter}" if chapter is not None else ""
    for sub in subs:
        q_as = f"{clean} {ch_str}".strip() if ch_str else f"{clean} discussion"
        as_posts = await fetch_json(
            client,
            "https://arctic-shift.photon-reddit.com/api/posts/search",
            params={"subreddit": sub, "title": clean, "query": ch_str or "discussion", "limit": 10, "sort": "desc"},
        )
        for p in (as_posts or {}).get("data", []):
            pt = p.get("title", "")
            if clean.lower() in norm_title(pt).lower() and (not ch_str or re.search(rf"\\b{re.escape(ch_str)}\\b", pt)):
                pid = p.get("id")
                as_coms = await fetch_json(
                    client,
                    "https://arctic-shift.photon-reddit.com/api/comments/search",
                    params={"link_id": f"t3_{pid}", "limit": 40, "sort": "asc"},
                )
                comments = []
                for cm in (as_coms or {}).get("data", []):
                    body = cm.get("body", "")
                    if body and body not in ("[deleted]", "[removed]"):
                        comments.append({"author": cm.get("author", "?"), "date": "", "text": body})
                if comments:
                    return {"source": f"Reddit (r/{sub})", "mode": "chapter" if ch_str else "book_progress",
                            "chapter": chapter, "total_chapters": 0, "progress": progress,
                            "spoiler_gated": (not ch_str and progress < 0.90),
                            "comments": comments, "matched_title": clean}
    headers = {"User-Agent": "linux:koreader.chaptercomments:v0.1 (by /u/ereader_client)"}
    q = f"{norm_title(title)} chapter {int(chapter) if chapter == int(chapter) else chapter}" if chapter is not None else norm_title(title)
    for sub in subs:
        data = await fetch_json(
            client,
            f"https://old.reddit.com/r/{sub}/search.json",
            params={"restrict_sr": 1, "limit": 8, "sort": "relevance", "raw_json": 1, "q": q},
            headers=headers,
        )
        if not data:
            continue
        pick = None
        for c in (data.get("data") or {}).get("children", []):
            d = c.get("data") or {}
            t = d.get("title", "")
            if norm_title(title).lower() in norm_title(t).lower():
                if chapter is None or re.search(rf"(?:chapter|ch\.?|#)\s*{chapter}", t, re.I):
                    pick = d
                    break
        if not pick:
            continue
        thread = await fetch_json(
            client,
            f"https://old.reddit.com{pick.get('permalink','')}.json",
            params={"limit": 60, "sort": "top", "raw_json": 1},
            headers=headers,
        )
        if not thread:
            continue
        comments = []
        tree = (thread[1] or {}).get("data", {}).get("children", [])

        def flatten(children, depth):
            for node in children or []:
                d = node.get("data") if isinstance(node, dict) else None
                if node.get("kind") == "t1" and isinstance(d, dict):
                    body = d.get("body", "")
                    if body and body not in ("[deleted]", "[removed]") and not d.get("stickied"):
                        comments.append({"author": d.get("author", "?"), "date": "", "text": body})
                    if depth < 1 and isinstance(d.get("replies"), dict):
                        flatten(d["replies"].get("data", {}).get("children"), depth + 1)

        flatten(tree, 0)
        if comments:
            return {"source": "Reddit", "mode": "chapter", "chapter": chapter,
                    "total_chapters": 0, "progress": progress, "spoiler_gated": False,
                    "comments": comments, "matched_title": title}
    return None

async def prov_royalroad(client, title, author, kind, chapter, progress):
    if kind != "novel":
        return None
    html = await fetch_html(client, "https://www.royalroad.com/search", params={"keyword": title})
    if not html:
        return None
    soup = BeautifulSoup(html, "html.parser")
    fiction_url = None
    matched = title
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if re.search(r"/fiction/\d+", href):
            fiction_url = href if href.startswith("http") else "https://www.royalroad.com" + href
            matched = a.get_text(" ", strip=True) or title
            break
    if not fiction_url:
        return None

    chap_html = await fetch_html(client, fiction_url)
    if not chap_html:
        return None
    soup = BeautifulSoup(chap_html, "html.parser")
    chapter_url = None
    total = 0
    for a in soup.find_all("a", href=True):
        href = a["href"]
        if "/chapter/" in href:
            total += 1
            if chapter is not None:
                txt = a.get_text(" ", strip=True)
                if re.search(rf"\b{chapter}\b", txt):
                    chapter_url = href if href.startswith("http") else "https://www.royalroad.com" + href
                    break
    if chapter is not None and not chapter_url:
        return {"source": "Royal Road", "mode": "chapter", "chapter": chapter, "total_chapters": total,
                "progress": progress, "spoiler_gated": False, "comments": [], "matched_title": matched}

    if chapter_url:
        chtml = await fetch_html(client, chapter_url)
        if chtml:
            csoup = BeautifulSoup(chtml, "html.parser")
            comments = []
            for cdiv in csoup.find_all("div", class_=lambda c: c and "comment" in " ".join(c if isinstance(c, list) else [c])):
                author_el = cdiv.find(class_=lambda c: c and "author" in " ".join(c if isinstance(c, list) else [c]))
                author_name = author_el.get_text(" ", strip=True) if author_el else "?"
                body = cdiv.find(class_=lambda c: c and "comment-content" in " ".join(c if isinstance(c, list) else [c]))
                text = html_to_text(str(body or cdiv))
                if text:
                    comments.append({"author": author_name, "date": "", "text": text})
            return {"source": "Royal Road", "mode": "chapter", "chapter": chapter, "total_chapters": total,
                    "progress": progress, "spoiler_gated": False, "comments": comments, "matched_title": matched}

    return None

async def prov_openlibrary(client, title, author, kind, chapter, progress):
    if kind != "novel":
        return None
    data = await fetch_json(client, "https://openlibrary.org/search.json", params={"q": norm_title(title), "limit": 5})
    if not data:
        return None
    docs = data.get("docs", [])
    if not docs:
        return None
    book = docs[0]
    matched = book.get("title", title)
    key = book.get("key", "")
    authors = book.get("author_name") or []
    comments = [
        {"author": "Open Library", "date": "", "text": 'Open Library: "%s"' % matched + ((" by " + ", ".join(authors)) if authors else "")}
    ]
    if key:
        meta = await fetch_json(client, f"https://openlibrary.org{key}.json")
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
            "progress": progress, "spoiler_gated": progress < 0.90, "comments": comments, "matched_title": matched}

PROVIDERS = [prov_mangadex, prov_jikan, prov_reddit, prov_royalroad, prov_openlibrary]

# --------------------------------------------------------------------------- cache / book resolution
def resolve_book(c: sqlite3.Connection, title: str, author: Optional[str], kind: str) -> int:
    nt = norm_title(title)
    row = c.execute("SELECT id FROM books WHERE canonical_title=? AND kind=? LIMIT 1", (nt, kind)).fetchone()
    if row:
        return row["id"]
    cur = time.time()
    c.execute("INSERT INTO books (canonical_title, author, kind, updated_at) VALUES (?,?,?,?)",
              (nt, author, kind, cur))
    c.commit()
    return c.execute("SELECT last_insert_rowid() AS id").fetchone()["id"]

def get_cached(c: sqlite3.Connection, book_id: int, chapter_key: str) -> Optional[dict]:
    row = c.execute("SELECT comments_json, fetched_at FROM chapter_comments WHERE book_id=? AND chapter_key=?",
                    (book_id, chapter_key)).fetchone()
    if not row:
        return None
    if time.time() - row["fetched_at"] > CACHE_TTL:
        return None
    return json.loads(row["comments_json"])

def save_cache(c: sqlite3.Connection, book_id: int, chapter_key: str, payload: dict) -> None:
    c.execute("""INSERT OR REPLACE INTO chapter_comments
        (book_id, chapter_key, mode, chapter_number, total_chapters, progress, spoiler_gated, comments_json, fetched_at)
        VALUES (?,?,?,?,?,?,?,?,?)""",
        (book_id, chapter_key, payload.get("mode"), payload.get("chapter"), payload.get("total_chapters"),
         payload.get("progress"), 1 if payload.get("spoiler_gated") else 0,
         json.dumps(payload), time.time()))
    c.commit()

# --------------------------------------------------------------------------- background prefetch
async def prefetch_loop() -> None:
    while True:
        await asyncio.sleep(PREFETCH_EVERY)
        try:
            c = _db()
            rows = c.execute(
                "SELECT id, canonical_title, author, kind FROM books ORDER BY updated_at DESC LIMIT 20"
            ).fetchall()
            c.close()
            async with httpx.AsyncClient() as client:
                for row in rows:
                    # Best-effort refresh of the most recently seen books.
                    # In a full deployment this would track last-read chapter per book.
                    try:
                        await fetch_json(
                            client,
                            "http://127.0.0.1:8000/comments",
                            params={"title": row["canonical_title"], "author": row["author"],
                                    "kind": row["kind"], "chapter": "", "progress": "0.0"},
                        )
                    except Exception:
                        pass
        except Exception:
            pass

# --------------------------------------------------------------------------- FastAPI app
@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    task = asyncio.create_task(prefetch_loop())
    yield
    task.cancel()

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
    chapter_key = str(chapter) if chapter is not None else "__book_end"
    c = _db()
    book_id = resolve_book(c, title, author, kind)
    if not force_refresh:
        cached = get_cached(c, book_id, chapter_key)
        c.close()
        if cached:
            return JSONResponse(cached)
    c.close()

    async with httpx.AsyncClient() as client:
        results = await asyncio.gather(
            *(prov(client, title, author, kind, chapter, progress) for prov in PROVIDERS),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, Exception) or not result:
                continue
            if result.get("comments"):
                result["progress"] = progress
                result["matched_title"] = result.get("matched_title") or norm_title(title)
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
        "matched_title": norm_title(title),
    })

@app.get("/health")
async def health():
    return {"status": "ok"}
