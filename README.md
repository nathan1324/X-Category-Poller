# X-Category-Poller

Relays new tweets from watched X accounts into Discord channels, one channel per
category. `relay.py` polls [twitterapi.io](https://twitterapi.io) and posts to
Discord channel webhooks. `watchlist-config.html` is a standalone browser tool
(no server, no build step — just open it) that edits the watchlist and exports
`accounts.yaml`, which the poller reads.

## Setup

```bash
pip install requests pyyaml
```

Create `accounts.yaml` by opening `watchlist-config.html`, adding your channels
and accounts, and downloading the export into the project directory.

Then create a `.env` file next to `relay.py` (see below). It is gitignored —
never commit it.

## Environment variables

`.env` is read at startup, one `KEY=value` per line. Real environment variables
take precedence over anything in the file.

| Variable | Required | Description |
| --- | --- | --- |
| `X_API_KEY` | yes | twitterapi.io API key, sent as the `X-API-Key` header. |
| `WEBHOOK_*` | yes | One Discord webhook URL per channel. **The names are not fixed** — see below. |
| `RELAY_CONFIG` | no | Path to the watchlist. Default `accounts.yaml`. |
| `RELAY_DB` | no | Path to the SQLite state file. Default `relay.db`. |

### Webhook variable names come from `accounts.yaml`

There is no hardcoded list. Each channel in `accounts.yaml` declares which
variable holds its webhook URL via `webhook_env`:

```yaml
categories:
  - name: "BETTING"
    channels:
      - name: splits
        webhook_env: WEBHOOK_SPLITS
      - name: news
        webhook_env: WEBHOOK_NEWS
```

That config requires:

```
X_API_KEY=your_twitterapi_io_key
WEBHOOK_SPLITS=https://discord.com/api/webhooks/...
WEBHOOK_NEWS=https://discord.com/api/webhooks/...
```

Rename a channel's `webhook_env` and the variable it needs changes with it. An
account whose channel has no webhook set is skipped with a message naming the
missing variable.

To get a webhook URL: **Server Settings → Integrations → Webhooks → New
Webhook**, point it at the channel, then **Copy Webhook URL**.

## Usage

```bash
python relay.py --probe HANDLE    # dump one raw API response and how it maps, then exit
python relay.py --once            # single pass, then exit (good under cron)
python relay.py --once --dry-run  # print what would post; no webhook call, no state written
python relay.py                   # loop forever, every poll_seconds
```

`--quiet` suppresses per-tweet logging.

### Tuning the deny list

`--dry-run` writes nothing — no cursor advance, no posted/sent rows — so you can
rerun it against the same batch as often as you like while editing `deny` terms.
On an account that has never run, it previews the whole fetched batch so there is
something to tune against.

## Behaviour worth knowing

- **The first run on an account posts nothing.** It records the current
  high-water mark and starts clean on the next pass, so you never get a backfill
  flood on startup. Expect silence, not a post, the first time.
- **Tweets older than 6 hours are dropped** as stale. A poller that has been down
  for a while skips what it missed rather than catching up.
- **Fetches are throttled to one every 5.5s.** twitterapi.io's free tier allows
  one request per 5 seconds and 429s the rest, so a pass costs roughly
  `5.5s x accounts` — 11 accounts is about a minute. Keep `poll_seconds`
  comfortably above that or passes will overlap.
- **Running out of API credits stops the pass immediately** with
  `provider out of credits`, rather than retrying every account in turn. Check
  the balance with `GET /oapi/my/info` using your `X-API-Key`.
- **`window`** (per account, in the config's `timezone`) silently skips an
  account outside its hours.
- **`max_per_hour`** caps posts per account; the rest defer to a later pass.
- **`skip: [replies, retweets]`** filters by type. Retweets are relayed with the
  original author's full text and media, prefixed `RT @handle:`.
- Links are expanded from `t.co` to their real destinations, so `deny` terms can
  match actual domains.

## State

`relay.db` (SQLite) holds the per-account cursor, posted tweet IDs, and the
hourly send log. Deleting it makes every account re-prime, which skips one tick
of tweets but never double-posts history.

## Swapping providers

All provider-specific knowledge lives in `fetch_tweets()` and `normalise()` in
`relay.py`. Nothing else in the file assumes a vendor. `--probe` prints the raw
payload alongside the fields `normalise()` extracted from it, which is the
fastest way to remap after a switch.
