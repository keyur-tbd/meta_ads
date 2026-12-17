"""
Comments under Meta ads -> Supabase (READ ONLY)
===============================================
Reads the comments on every ad that delivered in the last POST_DAYS days, on Facebook and
Instagram. It only ever sends GET requests: nothing here replies to, hides or deletes a comment.

  meta_ads_comment_posts  which post belongs to which ad, and when it was last read OK
                                                          key (platform, post_id, ad_id)
  meta_ads_comments       one row per comment or reply    key (platform, comment_id)

A comment deleted on Meta keeps its row; its last_seen_at then falls behind the post's checked_at.

    python meta_comments_sync.py --check    what the token may do, writes nothing
    python meta_comments_sync.py            collect

THE REPO AND ITS ACTIONS LOGS ARE PUBLIC: log counts and ids only, never a comment's text or author.
The Page token is fetched at run time, so GitHub does not know to hide it: see mask().

Environment: SUPABASE_DB_URL, META_COMMENTS_TOKEN (falls back to ACCESS_TOKEN), META_PAGE_ID,
POST_DAYS (default 30), META_API_VERSION.
"""

import argparse
import logging
import os
import sys

from psycopg2.extras import execute_values

from ddl_guard import ensure_ddl
from etl_alerts import guard
from meta_insights_sync import ACCESS_TOKEN, API_VERSION, MetaAPIError, api_call, connect_db
from meta_token_status import note_refused, note_token

log = logging.getLogger(__name__)

TOKEN     = os.getenv("META_COMMENTS_TOKEN") or ACCESS_TOKEN
PAGE_ID   = os.getenv("META_PAGE_ID", "477432208943452")
POST_DAYS = int(os.getenv("POST_DAYS", "30"))
GRAPH     = f"https://graph.facebook.com/{API_VERSION}"
MAX_PAGES = 100                                  # per post; a stop for a paging loop, not a limit we expect to meet

NEEDED = ["ads_read", "pages_show_list", "pages_read_engagement", "pages_read_user_content",
          "instagram_basic", "instagram_manage_comments"]
# Direct messages: checked only, nothing collects them yet. Meta also wants Advanced Access (App Review +
# verified business) before it shows conversations with people who have no role on our app.
NEEDED_DM = ["pages_messaging", "pages_manage_metadata", "instagram_manage_messages"]

FB_FIELDS = "id,message,created_time,from,parent{id},permalink_url,is_hidden,like_count"
IG_REPLY  = "id,text,timestamp,username,hidden,like_count"
IG_FIELDS = IG_REPLY + ",replies.limit(50){" + IG_REPLY + "}"
FB_EDGE   = "comments.filter(stream).limit(100){" + FB_FIELDS + "}"     # stream = replies too
IG_EDGE   = "comments.limit(50){" + IG_FIELDS + "}"                     # replies come nested

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS meta_ads_comment_posts (
    platform       TEXT NOT NULL,              -- facebook | instagram
    post_id        TEXT NOT NULL,              -- Page post id / Instagram media id
    ad_id          TEXT NOT NULL,
    creative_id    TEXT,
    account_id     TEXT,
    permalink      TEXT,
    checked_at     TIMESTAMPTZ,                -- last time its comments were read without an error
    last_error     TEXT,
    PRIMARY KEY (platform, post_id, ad_id)
);
CREATE TABLE IF NOT EXISTS meta_ads_comments (
    platform       TEXT NOT NULL,
    comment_id     TEXT NOT NULL,
    post_id        TEXT NOT NULL,
    parent_id      TEXT,                       -- set on a reply
    author_id      TEXT,
    author_name    TEXT,
    is_ours        BOOLEAN NOT NULL DEFAULT FALSE,
    message        TEXT,
    created_time   TIMESTAMPTZ,
    permalink      TEXT,
    is_hidden      BOOLEAN,
    like_count     INTEGER,
    first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (platform, comment_id)
);
CREATE INDEX IF NOT EXISTS meta_ads_comments_post_idx ON meta_ads_comments (platform, post_id);
CREATE INDEX IF NOT EXISTS meta_ads_comments_created_idx ON meta_ads_comments (created_time);
ALTER TABLE meta_ads_comment_posts ENABLE ROW LEVEL SECURITY;
ALTER TABLE meta_ads_comments ENABLE ROW LEVEL SECURITY;
"""


def mask(secret):
    """Tell GitHub Actions to star out a value it does not know is secret."""
    if secret and os.getenv("GITHUB_ACTIONS"):
        print(f"::add-mask::{secret}", flush=True)
    return secret


def get(path, token, **params):
    return api_call("GET", f"{GRAPH}/{path}", params={**params, "access_token": token})


def page_token():
    token = get(PAGE_ID, TOKEN, fields="access_token").get("access_token")
    if not token:
        raise MetaAPIError(f"no Page token for {PAGE_ID}: assign the Page to the token's user, with Community activity")
    return mask(token)


def ig_username():
    """Our Instagram handle, so our own replies are recognised."""
    ig = get(PAGE_ID, TOKEN, fields="instagram_business_account{id,username}").get("instagram_business_account") or {}
    return ig.get("username")


def ads_to_read(conn):
    """(ad_id, creative_id, account_id, story_id, instagram_url) for ads that delivered recently."""
    with conn.cursor() as cur:
        cur.execute("""
            SELECT e.id, e.creative_id, e.account_id, c.story_id, c.instagram_url
              FROM meta_ads_entities e
              JOIN meta_ads_creatives c ON c.creative_id = e.creative_id
             WHERE e.level = 'ad'
               AND EXISTS (SELECT 1 FROM meta_ads_summary s
                            WHERE s.ad_id = e.id AND s.date_start >= CURRENT_DATE - %s AND s.impressions > 0)
        """, (POST_DAYS,))
        return cur.fetchall()


def by_ids(ids, token, fields, errors):
    """{id: object}, 50 per call. A refused batch is retried one id at a time, so one bad post
    cannot hide the rest; what still fails goes to errors[id]."""
    out, ids = {}, list(dict.fromkeys(ids))
    for i in range(0, len(ids), 50):
        batch = ids[i:i + 50]
        try:
            out.update(get("", token, ids=",".join(batch), fields=fields))
        except MetaAPIError:
            for one in batch:
                try:
                    out.update(get("", token, ids=one, fields=fields))
                except MetaAPIError as e:
                    errors[one] = str(e)[:300]
        for one in batch:
            if one not in out:
                errors.setdefault(one, "not returned by Meta")
    return out


def all_rows(edge):
    """Rows of a nested edge, following paging.next."""
    for _ in range(MAX_PAGES):
        edge = edge or {}
        yield from edge.get("data", [])
        url = (edge.get("paging") or {}).get("next")
        if not url:
            return
        edge = api_call("GET", url)
    raise MetaAPIError(f"more than {MAX_PAGES} pages of comments")


def fb_rows(post_id, edge):
    for c in all_rows(edge):
        author = c.get("from") or {}
        yield ("facebook", c["id"], post_id, (c.get("parent") or {}).get("id"), author.get("id"),
               author.get("name"), author.get("id") == PAGE_ID, c.get("message"), c.get("created_time"),
               c.get("permalink_url"), c.get("is_hidden"), c.get("like_count"))


def ig_rows(media_id, edge, permalink, ours):
    def row(c, parent):
        name = c.get("username")
        return ("instagram", c["id"], media_id, parent, None, name, bool(ours) and name == ours, c.get("text"),
                c.get("timestamp"), permalink, c.get("hidden"), c.get("like_count"))
    for c in all_rows(edge):
        yield row(c, None)
        for r in all_rows(c.get("replies")):
            yield row(r, c["id"])


def collect(platform, post_ids, token, edge_fields, to_rows, errors):
    """Rows of every post; a post that fails part-way contributes nothing and is reported."""
    rows = {}
    for post_id, obj in by_ids(post_ids, token, edge_fields, errors).items():
        try:
            for r in list(to_rows(post_id, obj.get("comments"))):
                rows[r[:2]] = r                       # one row per comment, or ON CONFLICT refuses the batch
        except MetaAPIError as e:
            errors[post_id] = str(e)[:300]
    log.info(f"{platform}: {len(set(post_ids))} posts, {len(rows)} comments, {len(errors)} posts not readable")
    return list(rows.values())


def store(conn, posts, rows, errors):
    """posts: (platform, post_id, ad_id, creative_id, account_id, permalink)."""
    with conn.cursor() as cur:
        if posts:
            execute_values(cur, """
                INSERT INTO meta_ads_comment_posts AS p
                    (platform, post_id, ad_id, creative_id, account_id, permalink, last_error, checked_at)
                VALUES %s
                ON CONFLICT (platform, post_id, ad_id) DO UPDATE SET
                    creative_id = EXCLUDED.creative_id, account_id = EXCLUDED.account_id,
                    permalink = EXCLUDED.permalink, last_error = EXCLUDED.last_error,
                    checked_at = COALESCE(EXCLUDED.checked_at, p.checked_at)
            """, [(*p, errors.get(p[1]), errors.get(p[1])) for p in posts],
                template="(%s, %s, %s, %s, %s, %s, %s, CASE WHEN %s::text IS NULL THEN NOW() END)", page_size=500)
        if rows:
            execute_values(cur, """
                INSERT INTO meta_ads_comments AS m
                    (platform, comment_id, post_id, parent_id, author_id, author_name, is_ours, message,
                     created_time, permalink, is_hidden, like_count)
                VALUES %s
                ON CONFLICT (platform, comment_id) DO UPDATE SET
                    parent_id = EXCLUDED.parent_id, is_ours = EXCLUDED.is_ours,
                    author_id = COALESCE(EXCLUDED.author_id, m.author_id),
                    author_name = COALESCE(EXCLUDED.author_name, m.author_name),
                    message = EXCLUDED.message, permalink = EXCLUDED.permalink,
                    is_hidden = EXCLUDED.is_hidden, like_count = EXCLUDED.like_count, last_seen_at = NOW()
            """, rows, page_size=500)
    conn.commit()


def instagram_media(creative_ids, errors):
    """{creative_id: Instagram media id}; catalog and Facebook-only ads have none."""
    got = by_ids(creative_ids, TOKEN, "effective_instagram_media_id", errors)
    return {cid: c["effective_instagram_media_id"] for cid, c in got.items() if c.get("effective_instagram_media_id")}


def check(conn):
    """Say what the token can do. Returns the number of problems."""
    problems = 0
    try:
        granted = {p["permission"] for p in get("me/permissions", TOKEN).get("data", []) if p.get("status") == "granted"}
        for p in NEEDED + NEEDED_DM:
            log.info(f"  {'yes' if p in granted else 'MISSING':8}{p}{' (messages)' if p in NEEDED_DM else ''}")
        problems += len(set(NEEDED) - granted)
    except MetaAPIError as e:
        log.error(f"Permissions could not be listed: {e}")
        problems += 1
    ads = ads_to_read(conn)
    stories = [a[3] for a in ads if (a[3] or "").startswith(PAGE_ID + "_")]
    log.info(f"Ads that delivered in {POST_DAYS} days: {len(ads)}, with a post on our Page: {len(stories)}")
    try:
        token, errors = page_token(), {}
        by_ids(stories[:5], token, "comments.limit(1){id}", errors)
        log.info(f"Facebook: {len(stories[:5]) - len(errors)} of {len(stories[:5])} sample posts readable")
        for e in set(errors.values()):
            log.error(f"  {e}")
        problems += bool(errors)
    except MetaAPIError as e:
        log.error(f"Facebook: {e}")
        problems += 1
    try:
        errors = {}
        media = list(instagram_media([a[1] for a in ads if a[4]][:50], errors).values())[:5]
        by_ids(media, TOKEN, "comments.limit(1){id}", errors)
        log.info(f"Instagram: handle {'found' if ig_username() else 'NOT found'}, {len(media)} sample media, "
                 f"{len(errors)} error(s)")
        for e in set(errors.values()):
            log.error(f"  {e}")
        problems += bool(errors) or not media
    except MetaAPIError as e:
        log.error(f"Instagram: {e}")
        problems += 1
    check_messages()
    return problems


def check_messages():
    """Can the token list conversations? Counts only; a message is never requested."""
    try:
        token = page_token()
    except MetaAPIError as e:
        log.error(f"Messages: {e}")
        return
    for platform in ("messenger", "instagram"):
        try:
            n = len(get(f"{PAGE_ID}/conversations", token, platform=platform, fields="id", limit=5).get("data", []))
            log.info(f"Messages, {platform}: {n} of up to 5 conversations listed"
                     + ("" if n else " (none: no messages, or the app lacks Advanced Access)"))
        except MetaAPIError as e:
            log.error(f"Messages, {platform}: {e}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="report what the token can read; write nothing")
    args = ap.parse_args()
    if not TOKEN:
        raise SystemExit("META_COMMENTS_TOKEN / ACCESS_TOKEN is not set")
    mask(TOKEN)
    conn = connect_db()
    if args.check:
        problems = check(conn)
        conn.close()
        raise SystemExit(f"{problems} problem(s): the token cannot read all comments yet" if problems else 0)

    try:
        get("me", TOKEN, fields="id")
        note_token("meta_comments", TOKEN)
    except MetaAPIError as e:
        if e.code == 190:                             # expired, switched off, or its owner changed their password
            note_refused("meta_comments", e)
            raise SystemExit(f"Meta rejected the token: {e}")
        log.warning(f"Token check inconclusive ({e}) - carrying on")

    guard("marketplace")
    with conn.cursor() as cur:
        ensure_ddl(cur, SCHEMA_SQL)
    conn.commit()
    ads = ads_to_read(conn)
    conn.commit()                                     # no transaction held open while Meta is being read
    failed = []

    try:
        errors = {}
        posts = [("facebook", a[3], a[0], a[1], a[2], f"https://www.facebook.com/{a[3]}")
                 for a in ads if (a[3] or "").startswith(PAGE_ID + "_")]
        rows = collect("facebook", [p[1] for p in posts], page_token(), FB_EDGE, fb_rows, errors)
        store(conn, posts, rows, errors)
        if posts and len(errors) >= len({p[1] for p in posts}):
            failed.append("facebook: no post was readable: " + next(iter(errors.values())))
    except MetaAPIError as e:
        failed.append(f"facebook: {e}")

    try:
        lookup_errors, errors = {}, {}
        media = instagram_media([a[1] for a in ads], lookup_errors)
        if lookup_errors:
            log.warning(f"instagram: {len(lookup_errors)} creatives could not be looked up")
        posts = [("instagram", media[a[1]], a[0], a[1], a[2], a[4]) for a in ads if a[1] in media]
        link, ours = {p[1]: p[5] for p in posts}, ig_username()
        rows = collect("instagram", [p[1] for p in posts], TOKEN, IG_EDGE,
                       lambda m, edge: ig_rows(m, edge, link.get(m), ours), errors)
        store(conn, posts, rows, errors)
        if not posts or len(errors) >= len({p[1] for p in posts}):
            failed.append("instagram: no media was readable: " + next(iter({**lookup_errors, **errors}.values()), "none found"))
    except MetaAPIError as e:
        failed.append(f"instagram: {e}")

    conn.close()
    for f in failed:
        log.error(f)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
