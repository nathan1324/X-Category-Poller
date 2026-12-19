#!/usr/bin/env python3
"""
X -> Discord relay.

  python relay.py --probe VSiNLive     # dump one raw API response, map fields, exit
  python relay.py --once               # single pass, useful under cron
  python relay.py --once --dry-run     # show what would post; no webhook, no state written
  python relay.py                      # loop forever on poll_seconds

Needs:  pip install requests pyyaml
Env:    SORSA_API_KEY (optional, takes precedence) or X_API_KEY, plus one WEBHOOK_* per channel named in accounts.yaml
"""

import argparse, html, json, os, re, sqlite3, sys, time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests, yaml

CONFIG   = os.getenv("RELAY_CONFIG", "accounts.yaml")
DB_PATH  = os.getenv("RELAY_DB", "relay.db")
API_BASE = "https://api.twitterapi.io"
UA       = {"User-Agent": "relay/1.0"}

# Discord allows ~5 webhook requests / 2s. Stay well under it.
POST_INTERVAL = 0.6

# How long a tweet id stays in `posted`. Far longer than the 6h staleness window,
# so it still catches duplicates, but bounded so the table cannot grow forever.
POSTED_TTL = 30 * 86400


# ---------------------------------------------------------------- env / config

def load_env(path=".env"):
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip("'\""))


def load_config(path):
    with open(path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh) or {}

    # channel name -> webhook env var, flattening the category tree
    webhook_env = {}
    for cat in cfg.get("categories") or []:
        for ch in cat.get("channels") or []:
            if ch and ch.get("name"):
                webhook_env[ch["name"]] = ch.get("webhook_env", "")
    for ch in cfg.get("channels") or []:          # legacy flat format
        if ch and ch.get("name"):
            webhook_env[ch["name"]] = ch.get("webhook_env", "")

    cfg["_webhook_env"] = webhook_env
    cfg.setdefault("timezone", "America/Denver")
    cfg.setdefault("poll_seconds", 90)
    return cfg


# ---------------------------------------------------------------- state

def db_open():
    db = sqlite3.connect(DB_PATH)
    db.executescript("""
        CREATE TABLE IF NOT EXISTS cursor (handle TEXT PRIMARY KEY, last_id TEXT);
        CREATE TABLE IF NOT EXISTS posted (tweet_id TEXT PRIMARY KEY, at INTEGER);
        CREATE TABLE IF NOT EXISTS sent   (handle TEXT, at INTEGER);
        CREATE INDEX IF NOT EXISTS sent_at ON sent(at);
    """)
    # `posted` is only a belt-and-braces guard against re-posting; the per-handle
    # cursor is the real one and has long since moved past anything this old.
    # Without this the table grows for the life of the deployment.
    db.execute("DELETE FROM posted WHERE at < ?", (int(time.time()) - POSTED_TTL,))
    db.commit()
    return db


def recent_count(db, handle):
    cutoff = int(time.time()) - 3600
    db.execute("DELETE FROM sent WHERE at < ?", (cutoff,))
    row = db.execute("SELECT COUNT(*) FROM sent WHERE handle=? AND at>=?",
                     (handle, cutoff)).fetchone()
    return row[0]


# ---------------------------------------------------------------- provider

class QuotaExhausted(Exception):
    """
    The provider refused for lack of credit/quota. Vendor-neutral on purpose:
    run_once() only needs to know retrying is pointless and the pass should stop.
    """


# twitterapi.io free tier answers one request every 5 seconds; every call after
# the first in that window returns 429. Poll passes fetch accounts back to back,
# so the throttle lives here, with the rest of the provider's quirks.
FETCH_INTERVAL = 5.5
_last_fetch = 0.0


def fetch_tweets(handle, api_key):
    """Return the provider's raw tweet list. Swap this one function to change vendor."""
    global _last_fetch

    sorsa_key = os.getenv("SORSA_API_KEY", "").strip()
    if sorsa_key:
        # One metered page per poll. Keep replies so each channel's skip rules apply.
        r = requests.post(
            "https://api.sorsa.io/v3/user-tweets",
            json={"username": handle.lstrip("@"), "type": "posts", "with_replies": True},
            headers={"ApiKey": sorsa_key, **UA}, timeout=25, allow_redirects=False,
        )
        if r.status_code == 402:
            raise QuotaExhausted("Sorsa is out of credits")
        r.raise_for_status()
        if r.status_code != 200:
            raise ValueError(f"Unexpected Sorsa status {r.status_code}")
        body = r.json()
        tweets = body.get("tweets") if isinstance(body, dict) else None
        if not isinstance(tweets, list) or not all(isinstance(t, dict) for t in tweets):
            raise ValueError("Invalid Sorsa timeline")
        return tweets

    for attempt in range(3):
        wait = FETCH_INTERVAL - (time.monotonic() - _last_fetch)
        if wait > 0:
            time.sleep(wait)
        _last_fetch = time.monotonic()

        r = requests.get(f"{API_BASE}/twitter/user/last_tweets",
                         params={"userName": handle},
                         headers={"X-API-Key": api_key, **UA}, timeout=25)
        if r.status_code == 402:
            # Out of credits. Every later account would fail identically, so say
            # so plainly rather than letting it read as a transient fetch error.
            try:
                detail = r.json().get("message") or r.text[:120]
            except ValueError:
                detail = r.text[:120]
            raise QuotaExhausted(f"provider out of credits — {detail}")
        if r.status_code == 429 and attempt < 2:
            continue          # throttle drifted; the loop above re-waits
        break

    r.raise_for_status()
    body = r.json()
    data = body.get("data")
    if isinstance(data, dict):
        return data.get("tweets") or []
    return body.get("tweets") or (data if isinstance(data, list) else [])


def normalise(raw):
    """
    Map the provider payload onto the fields the relay needs.
    VERIFY THESE KEYS with --probe before trusting a live run; vendors rename them.

    Verified against twitterapi.io /twitter/user/last_tweets on 2026-09-06.
    Notes from that payload, which drive the choices below:
      * `retweeted_tweet` / `quoted_tweet` are present on EVERY tweet and are
        null unless they apply — test truthiness, never key presence.
      * On a retweet the outer object is only the "RT @user: ..." wrapper; the
        full post (and its media) lives in `retweeted_tweet`.
      * `text` carries t.co shortlinks, and every tweet with media ends in a
        bare t.co token that is redundant once the image is embedded.
      * Long tweets come back whole (386 chars seen, no `note_tweet` key).
    """
    # Content comes from the retweeted tweet when there is one; identity, id and
    # timestamp always come from the outer object (the watched account's timeline).
    inner = raw.get("retweeted_tweet") or raw.get("retweeted_status")
    is_repost = bool(inner)
    src = inner or raw

    media, media_tokens = [], []
    ent = src.get("extendedEntities") or src.get("entities") or {}
    urls = []
    if isinstance(ent, list):
        # Sorsa exposes flat entities. Discord embeds need a still image for video.
        for item in ent:
            if item.get("type") == "photo":
                link = item.get("link") or item.get("preview")
            elif item.get("type") in ("video", "animated_gif"):
                link = item.get("preview")
            else:
                continue
            if link:
                media.append(link)
    else:
        urls = (src.get("entities") or {}).get("urls") or []
        for m in (ent.get("media") or []):
            url = m.get("media_url_https") or m.get("media_url")
            if url:
                media.append(url)
            if m.get("url"):
                media_tokens.append(m["url"])

    text = html.unescape(src.get("text") or src.get("full_text") or "")
    # Swap t.co shortlinks for their destinations so the post reads sensibly and
    # deny terms can match real domains, then drop the redundant media tokens.
    for u in urls:
        if u.get("url") and u.get("expanded_url"):
            text = text.replace(u["url"], u["expanded_url"])
    for tok in media_tokens:
        text = text.replace(tok, "")
    text = re.sub(r"[ \t]+\n", "\n", text).strip()

    source_user = src.get("author") or src.get("user") or {}
    via = source_user.get("userName") or source_user.get("username") or ""
    if is_repost:
        text = f"RT @{via}: {text}" if via else text

    created = raw.get("createdAt") or raw.get("created_at") or ""
    ts = None
    for fmt in ("%a %b %d %H:%M:%S %z %Y", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%SZ"):
        try:
            ts = datetime.strptime(created, fmt)
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            break
        except (ValueError, TypeError):
            continue

    author = raw.get("author") or raw.get("user") or {}
    tid = str(raw.get("id") or raw.get("id_str") or "")
    name = author.get("userName") or author.get("screen_name") or author.get("username") or ""
    link = src.get("url")
    if not link and via and src.get("id"):
        link = f"https://x.com/{via}/status/{src['id']}"

    return {
        "id":        tid,
        "text":      text,
        "created":   ts,
        # For a retweet this points at the original post, matching the text shown.
        "url":       link or (f"https://x.com/{name}/status/{tid}" if name else ""),
        "is_reply":  bool(raw.get("isReply") or raw.get("is_reply") or raw.get("inReplyToId")
                          or raw.get("in_reply_to_status_id")),
        "is_repost": is_repost or (raw.get("text") or raw.get("full_text") or "").startswith("RT @"),
        "author":    author.get("name") or author.get("display_name") or name or "unknown",
        "handle":    name,
        "avatar":    author.get("profilePicture") or author.get("profile_image_url_https") or author.get("profile_image_url") or "",
        "media":     media,
    }


# ---------------------------------------------------------------- filtering

def in_window(acct, tz):
    win = (acct.get("window") or "").strip()
    if not win or "-" not in win:
        return True
    start, end = [p.strip() for p in win.split("-", 1)]
    now = datetime.now(ZoneInfo(tz)).strftime("%H:%M")
    return start <= now <= end if start <= end else (now >= start or now <= end)


def blocked(tweet, acct):
    skip = acct.get("skip") or []
    if tweet["is_reply"] and "replies" in skip:
        return "reply"
    if tweet["is_repost"] and "retweets" in skip:
        return "repost"
    low = tweet["text"].lower()
    for term in (acct.get("deny") or []):
        if term and term.lower() in low:
            return f"deny:{term}"
    if tweet["created"]:
        age = datetime.now(timezone.utc) - tweet["created"]
        if age > timedelta(hours=6):
            return "stale"
    return None


# ---------------------------------------------------------------- discord

def send(webhook, tweet, disposition, dry_run=False):
    """Post the tweet. With dry_run, build the payload and return it unsent."""
    colour = {"data": 0x3A5A78, "follow": 0x0F6E63, "fade": 0x8C2F39}.get(disposition, 0x6B7680)
    embed = {
        "description": tweet["text"][:4000],
        "color": colour,
        "url": tweet["url"],
        "timestamp": (tweet["created"] or datetime.now(timezone.utc)).isoformat(),
    }
    if tweet["media"]:
        embed["image"] = {"url": tweet["media"][0]}

    payload = {
        "username": f"{tweet['author']} (@{tweet['handle']})"[:80],
        "embeds": [embed],
        "allowed_mentions": {"parse": []},
    }
    if tweet["avatar"]:
        payload["avatar_url"] = tweet["avatar"]

    if dry_run:
        return payload

    for attempt in range(4):
        r = requests.post(webhook, json=payload, headers=UA, timeout=20)
        if r.status_code == 429:
            time.sleep(float(r.json().get("retry_after", 2)))
            continue
        if r.status_code >= 500:
            time.sleep(2 ** attempt)
            continue
        r.raise_for_status()
        return True
    return False


def print_preview(tweet, payload):
    """Show a would-be post. Full text, unwrapped, so deny terms are easy to spot."""
    when = tweet["created"].isoformat() if tweet["created"] else "unknown time"
    flags = [k for k, v in (("reply", tweet["is_reply"]), ("repost", tweet["is_repost"])) if v]
    print(f"    WOULD POST  {tweet['id']}  {when}"
          + (f"  [{', '.join(flags)}]" if flags else ""))
    print(f"      as     {payload['username']}")
    print(f"      url    {tweet['url'] or '(none)'}")
    for i, line in enumerate((tweet["text"] or "(empty text)").splitlines() or ["(empty text)"]):
        print(f"      {'text' if i == 0 else '    '}   {line}")
    if tweet["media"]:
        print(f"      media  {len(tweet['media'])}: {', '.join(tweet['media'])}")


# ---------------------------------------------------------------- main pass

def run_once(cfg, db, api_key, verbose=True, dry_run=False):
    tz = cfg["timezone"]
    sent_total = 0

    for acct in cfg.get("accounts") or []:
        handle = (acct.get("handle") or "").lstrip("@")
        if not handle:
            continue

        if not in_window(acct, tz):
            continue

        cap = int(acct.get("max_per_hour") or 6)
        # Dry runs write nothing to `sent`, so track the simulated tally locally
        # to reproduce the cap behaviour a real run would hit.
        would_send = 0
        if recent_count(db, handle) >= cap:
            if verbose:
                print(f"  @{handle}: hourly cap reached ({cap})")
            continue

        env_name = cfg["_webhook_env"].get(acct.get("channel"), "")
        webhook = os.getenv(env_name, "")
        if not webhook:
            missing = env_name or "<missing webhook_env>"
            if not dry_run:
                print(f"  @{handle}: no webhook — set {missing}")
                continue
            if verbose:
                print(f"  @{handle}: no webhook ({missing}) — fine, nothing is sent in a dry run")

        try:
            raw = fetch_tweets(handle, api_key)
        except QuotaExhausted as exc:
            print(f"  @{handle}: {exc}")
            print("  stopping this pass — every remaining account would fail the same way")
            break
        except Exception as exc:
            print(f"  @{handle}: fetch failed — {exc}")
            continue

        tweets = [normalise(t) for t in raw]
        tweets = [t for t in tweets if t["id"]]
        tweets.sort(key=lambda t: int(t["id"]) if t["id"].isdigit() else 0)

        row = db.execute("SELECT last_id FROM cursor WHERE handle=?", (handle,)).fetchone()
        first_run = row is None

        if first_run:
            # Never backfill. Record the high-water mark and start clean next tick.
            newest = tweets[-1]["id"] if tweets else "0"
            if dry_run:
                # Priming is a write; a dry run must not consume the first tick.
                # Preview against the whole batch instead so there is something to tune on.
                if verbose:
                    print(f"  @{handle}: not primed yet — a real run would prime at {newest} "
                          f"and post nothing. Showing all {len(tweets)} fetched tweets:")
                fresh = tweets
            else:
                db.execute("INSERT INTO cursor VALUES (?,?)", (handle, newest))
                db.commit()
                if verbose:
                    print(f"  @{handle}: primed at {newest} (no backfill)")
                continue
        else:
            last_id = row[0]
            fresh = [t for t in tweets
                     if t["id"].isdigit() and last_id.isdigit() and int(t["id"]) > int(last_id)]

        for tweet in fresh:
            if db.execute("SELECT 1 FROM posted WHERE tweet_id=?", (tweet["id"],)).fetchone():
                continue

            reason = blocked(tweet, acct)
            if reason:
                if verbose:
                    print(f"  @{handle} {tweet['id']}: skipped ({reason})")
            elif recent_count(db, handle) + would_send >= cap:
                if verbose:
                    print(f"  @{handle}: cap hit mid-batch, deferring rest")
                break
            elif dry_run:
                would_send += 1
                sent_total += 1
                print_preview(tweet, send(webhook, tweet,
                                          acct.get("disposition", "follow"), dry_run=True))
            else:
                if send(webhook, tweet, acct.get("disposition", "follow")):
                    db.execute("INSERT OR IGNORE INTO sent VALUES (?,?)",
                               (handle, int(time.time())))
                    sent_total += 1
                    if verbose:
                        print(f"  @{handle} {tweet['id']}: posted")
                    time.sleep(POST_INTERVAL)

            if dry_run:
                continue        # no cursor advance, no posted row — rerun as often as you like

            db.execute("INSERT OR IGNORE INTO posted VALUES (?,?)",
                       (tweet["id"], int(time.time())))
            db.execute("UPDATE cursor SET last_id=? WHERE handle=?", (tweet["id"], handle))
            db.commit()

    return sent_total


def probe(handle, api_key):
    raw = fetch_tweets(handle, api_key)
    if not raw:
        print("Empty response — check the handle and your API key.")
        return
    print(json.dumps(raw[0], indent=2)[:4000])
    print("\n--- normalise() reads it as ---")
    got = normalise(raw[0])
    got["created"] = str(got["created"])
    print(json.dumps(got, indent=2))
    print("\nIf any field is empty or wrong, fix normalise() to match the keys above.")


def main():
    # Windows consoles default to cp1252, which raises UnicodeEncodeError on the
    # emoji that show up constantly in tweets. Never let logging kill a run.
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except (AttributeError, ValueError):
        pass

    ap = argparse.ArgumentParser()
    ap.add_argument("--probe", metavar="HANDLE", help="dump one raw tweet and exit")
    ap.add_argument("--once", action="store_true", help="single pass then exit")
    ap.add_argument("--dry-run", action="store_true",
                    help="print what would post instead of calling the webhook; writes no state")
    ap.add_argument("--quiet", action="store_true")
    args = ap.parse_args()

    load_env()
    api_key = os.getenv("X_API_KEY")
    if not api_key and not os.getenv("SORSA_API_KEY", "").strip():
        sys.exit("Set SORSA_API_KEY or X_API_KEY in .env")

    if args.probe:
        probe(args.probe.lstrip("@"), api_key)
        return

    cfg = load_config(CONFIG)
    db = db_open()
    verbose = not args.quiet

    if args.dry_run:
        print("dry run — nothing is sent to Discord and no state is written\n")

    if args.once:
        n = run_once(cfg, db, api_key, verbose, args.dry_run)
        print(f"done — {n} would post" if args.dry_run else f"done — {n} posted")
        return

    interval = int(cfg["poll_seconds"])
    print(f"relay up — {len(cfg.get('accounts') or [])} accounts, every {interval}s")
    while True:
        try:
            if verbose:
                print(datetime.now().strftime("[%H:%M:%S]"))
            run_once(cfg, db, api_key, verbose, args.dry_run)
        except KeyboardInterrupt:
            print("\nstopped")
            return
        except Exception as exc:
            print(f"pass failed — {exc}")
        time.sleep(interval)


if __name__ == "__main__":
    main()
