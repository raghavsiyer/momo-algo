# webscan — the web scanner

Panels in a browser: **Small Cap - High of Day Momentum**, **Running Up**,
**Top Gainers**, **5 Pillars Scan**, **Halts**, **Stock Quote**, **News Room** and **Chart**. The engine runs on this PC (it needs IB
Gateway and the tastytrade login); the page shows what it sends.

```
python -m webscan            # live: IBKR scans, tastytrade prices, Finnhub news
python -m webscan --demo     # a made-up market, to try the page with no feeds
```

Run from the momo-algo folder with its `.venv`. The page is at
**http://localhost:8765** on this PC (straight from the engine, no added delay),
and on the Firebase site once that's set up (below).

## What feeds what

| Part | Source |
|---|---|
| Which stocks | IBKR `TOP_PERC_GAIN` (after 16:00 ET, `TOP_AFTER_HOURS_PERC_GAIN`) every 2 s, own connection (client id 61, `IBKR_PORT` from `.env`): ScalpFeed's Top Gainers scan (25 rows, `~/.scalpfeed/ibkr.json`) and the 5 Pillars scan ($2–$20, up 10%+, 50 rows) |
| Prices, day volume, closes, open | tastytrade DXLink, its own link; prints pass the merged tape's filter |
| High/low of day before watching, 30-day average volume, 52-week high, former momo, usual 5-minute volumes | tastytrade candles (1m today, 1d for 400 days, 5m for 16 days), cached per day in `~/.scalpfeed/webscan-history/` |
| Float | `~/.scalpfeed/float-cache.json` (shared with ScalpFeed), never a paid lookup; read again when it changes (looked at every 2 s), so a float ScalpFeed or the bot fetches after a stock joined still reaches its row |
| Headlines, company, exchange | Finnhub (`FINNHUB_API_KEY`), at most 40 calls a minute |
| Halts | Nasdaq Trader's halt RSS (every US listing), the News Room's HALT source, every 15 s |

The Top Gainers list is every stock the scans return (both of them), sorted by
change from close, and both scanners watch exactly those stocks. A stock that
has been up 50% or more on the day (its high or last trade against the previous
close, or after 16:00 its change from today's close), or has traded $10M or more
while up 10% or more the same way (`gainers_keep_dollar_min_up_pct`),
stays on the list until 04:00 ET, even off the scans, as long as it trades at
least 2 times a minute (`gainers_keep_move_pct`, `gainers_keep_dollar_volume`; 0 turns either
off). The kept stocks are saved in `~/.scalpfeed/webscan-history/held-<day>.json`,
so a restart keeps them.

The dropdown in Top Gainers' title bar picks a session. **Auto** is the live
list, whatever session is on. **Premarket** (04:00–09:30 ET), **Regular**
(09:30–16:00) and **After Hours** (16:00–20:00) are that session's list: live
while it's on, and otherwise the list as it stood at its last close, with no
arrows. The engine keeps each one from its last tick before the close; it has
to be running then. A tick more than a minute before the session change keeps
nothing, so a PC that slept through 16:00 has no Regular list for that day.
The newest of each is saved in `~/.scalpfeed/webscan-history/sessions.json`
and sent to the page as `sessions/<pre|rth|ah>`. The session on now is
`status/sn`.

The **5 Pillars Scan** is the Top Gainers stocks that meet the pillars right
now: up 10% or more, Relative Volume (Daily Rate) 5 or more, $2–$20, float under
20M (a stock with no float known is left out). News isn't required; the flame
shows which have it. Sorted by Relative Volume (Daily Rate); a stock leaves as
soon as it misses one and is back when it meets them again. The page does the
filtering (`web/js/pillars.js`) on the Top Gainers stocks; the engine's own
5 Pillars scan (`pillars_scan`: $2–$20, up 10%+) puts every candidate on that
list, not only those among ScalpFeed's top 25. Like any Top Gainers stock, one
trading under 20 times a minute isn't shown; one kept for the day is shown down to
2 times a minute (`gainers_keep_min_prints_per_min`).

## Halts

A watchlist of the stocks halted right now (`webscan/halts.py`, the panel in
`web/js/halts.js`), newest halt first. Like the 5 Pillars Scan, a stock shows
only while it qualifies: it's on from its halt and leaves as soon as it trades
again. Regular hours only, 9:30 to 16:00 ET (6:30 to 13:00 PT, as the page shows
times): a halt counts when it starts that day before 16:00 and is still on at
9:30 or later, so a pre-market halt still on at the open shows from 9:30 until
it resumes. Small caps only, by the News Room's rule (`halts_max_market_cap`,
$2B); a stock on Top Gainers or in a Quote panel always shows, ETFs and the
like never. Each halted stock is watched like a Top Gainers one while it's on
the panel, so its row has the standard columns. No sound or highlight when a
stock joins (the panel never had one). A halt still on at the end of the day
goes at 04:00 ET, when the other scanners clear.

| Column | What it shows |
|---|---|
| Ticker | green when a volatility pause (LUDP, LUDS, M) was halted up, red when down; the normal colour for news and other halts (the tooltip says which) |
| Halt Time | from Nasdaq Trader |
| Resume Time | Nasdaq's posted resumption time; else, for a volatility pause, `~` the expected end (5 minutes after the halt, 5 more for each extension); with a countdown once it's 60 s or less away |
| then | Price, Volume, Float, Relative Volume (Daily Rate), Trades/min, Dollar Volume, Total Trades, Relative Volume (5 min %), Gap, Change From Close, ATRP |

While a stock is halted its Trades/min holds at the minute before the halt, here
and on Top Gainers (so a halted stock isn't dropped there as quiet): the count as
its last print came in, or for a stock watched only since its halt, from today's
minute bars. It counts live again from its first print after the halt.

Nasdaq's feed keeps every halt of the day listed, with its resumption time once
posted, so whether a stock is still halted comes from its own prints. It has
resumed, and leaves the panel, on:

- its re-opening print (trade condition 5), any time after the halt;
- else its first print from Nasdaq's posted resumption time on (2 s early
  allowed), or, for a volatility pause with no time posted, from 4.5 minutes
  after the halt. A news or other halt with no time posted needs the re-opening
  print: a stray print during it doesn't count;
- for a stock first watched after it resumed, a minute bar after the halt past
  those times, or a print it already had;
- a later halt of the same stock (the earlier one is over);
- no print seen `halts_resume_grace_secs` (5 minutes, one LULD extension) after
  the posted resumption time: a stock the feed isn't getting, or one that
  resumed before the engine started (a restart doesn't bring back the morning's
  halts).

Nasdaq's feed doesn't say whether a pause was up or down: it's the price going
into the halt against the average of the 5 minutes before it (what LULD's bands
are set around). The price going in is the pause threshold price (the band it
hit) when Nasdaq gives one, else the last print. The stock's own prints say it
when it was watched for 4 minutes before the halt; otherwise today's minute bars
are loaded for it. Settings: `halts_on`, `halts_max_market_cap`, `halts_kept`
(200 on at once), `halts_resume_grace_secs`. In `--demo`, made-up halts come
every minute or so at any hour, with shorter pauses than the real 5 minutes.

## Alert rules

All of these are settings: put any of them in `~/.scalpfeed/webscan.json` to change it.

| Strategy | Fires when |
|---|---|
| Squeeze Alert - Up 5% in 5min | a print makes a new high of day, at least 5% above the lowest print of the last 5 min; $1–$50, day volume ≥ 100K |
| Squeeze Alert - Up 10% in 10min | the same, 10% over 10 min |
| Follow-ups | each time a squeeze alert fires, each one the stock qualifies for fires too |
| Former Momo Stock | a day in the last year that closed up ≥ 50% on ≥ 1M shares |
| Squeeze Alert - 52wk Breakout | price above the 52-week high |
| Low / Medium Float | under 20M / 20M–100M |
| Med / High Rel Vol | Relative Volume (Daily Rate) 2–5× / ≥ 5× |
| "Price $20+" / no price in the name | ≥ $20 / under $20 |
| Low Float Volatility Hunter | low float and a day range (high/low − 1) of 30% or more |
| Running Up | 15% or more below the high of day, 5% above the lowest print of the last 5 min (`runup_pct`, `runup_secs`), on a print above every other print of the last minute; and in 3% steps: a stock's next row needs a print 3% above its last row, unless it has dipped 5% below that row since, which starts the steps over (`runup_step_pct`, `runup_reset_dip_pct`; kept across a restart) |

One alert per stock and strategy per second at most. A squeeze alert that
qualifies inside that second isn't dropped: the highest such print is held and
its row (with follow-ups) goes out once the second is up, at that print's price
and time, unless a higher high has already fired by then (since 2026-12-08:
FAMI went 0.5252 → 0.55, the day's high, within the second after a row, never
traded higher, and got no row for it). Alerts wait until the
stock's high of day is known from today's minute bars, and prints older than
5 s (a subscription's replay) never alert. Today's alerts are logged and come
back after a restart; at 04:00 ET the scanners clear.

**Late rows:** only stocks on Top Gainers are checked, and IBKR's scan can list
one a minute or two after its pop (HPAI, 2026-12-10: $0.25 → $0.3562 at 14:33 PT,
listed at 14:35:29, under that high until 14:46). So when a stock joins the list
(or comes back to it) within `hod_late_secs` (5 min) of a high of day it made
while unwatched, that high goes through the same squeeze rules: price, day volume
by then, Trades/min then (the minute bar's trades when the high came from the
bars) and the rise from the lows before it. Its rows go out at once, at the
high's price, marked "late · high 02:33 pm" under the time. Each high is checked
once, live or late.

Columns: **Relative Volume (Daily Rate)** is the day's volume over the 30-day
average; **Relative Volume (5 min %)** is the last 5 minutes' volume over the
usual volume for those 5 minutes of the day (last 10 sessions), × 100;
**Gap** is today's open against the previous close (before 9:30, the change so
far); **Change From Close** is from the previous close, or after 16:00 from
today's close. Flames: red for a headline under an hour old, orange earlier
today, yellow within the last 5 trading days. When the newest headline is an SEC
filing, the same ages are bright light blue, medium blue and dark muted blue.
**ATRP (%)** is on the 1-minute timeframe: the average true range of the last 14
finished 1-minute bars (each bar's high to low, stretched to the previous bar's
close when it gapped past it; a plain mean) as a % of the last one's close
(`atrp_bars`). The bars are today's, as loaded for the stock, then made from its
own prints; a minute with no trades has no bar. A row's ATRP is as of its last
refresh, an alert's as of the alert. Blank until there are 5 ranges.

Every table panel (Top Gainers, 5 Pillars, both scanners, Halts) has a columns
button in its title bar, and a right-click on its header opens the same menu: a
box per column to show or hide it, kept in that browser's settings for the panel.
Dragging headers still reorders the columns shown; hidden ones keep their places.
On the two scanners, a row whose newest alert is under a minute old has an orange
bar down its left edge, which goes once it's a minute old.

## News Room

Press releases, SEC filings and trading halts for small and micro caps, from
free feeds (`webscan/newsroom.py`, the panel in `web/js/newsroom.js`), oldest at
the top and the newest at the bottom. It runs in the live scanner and in
`--demo` (turn it off with `"newsroom_on": false`).

| Code | Source | How |
|---|---|---|
| ST | Stock Titan RSS | every wire (GlobeNewswire, Business Wire, PR Newswire, ACCESS Newswire, Newsfile), ticker from the link; every 15 s |
| PRN | PR Newswire RSS | tickers from "(NASDAQ: ABCD)" in the text; every 20 s |
| BW | Business Wire all-news RSS | only the first ~250 KB of its ~3,500 items; every 60 s |
| CNW | Cision Canada RSS | the PR Newswire format, Canadian issuers listed here; every 60 s |
| GNW | GlobeNewswire's crawler sitemap | links only (its RSS refuses non-browsers): the title from the link's words, the time it was first seen, and tickers by company name, for the watched stocks only; a wire's copy with the real title replaces it; every 60 s |
| YF | Yahoo Finance per ticker | the Top Gainers and Quote symbols, headlines naming the stock only |
| NQ | nasdaq.com news RSS | the same symbols, taking turns with Yahoo (one request every 2 s between them), and the Stocks category every minute; mostly commentary and rewrites (Fintel, TipRanks, Zacks...); items tagging more than 3 tickers are roundups and left out |
| ZEN | Zendoo chat (momo-algo) | Clementine's "TICKER - headline" posts, read every 2 s from the log momo-algo writes while it runs (`logs/yt_chat/chat_YYYYMMDD.jsonl` in its main checkout, or `newsroom_momo_chat_dir`); the scanner never reads YouTube itself; shown as off while the log hasn't changed for 10 minutes |
| HALT | Nasdaq Trader halts | every US listing, with the resumption time when it's out; also the Halts panel's source |
| SEC | EDGAR latest filings | 8-K, 6-K, S-1, S-3, 424B, SC 13D/G, Form 4; off until `newsroom_sec_user_agent` is set; unticked in the News Room's sources menu until ticked there (its filings still give the blue flames and the Quote panel's headlines) |

Most-active lists ("Most Active US Stocks on Dec. 10, 2026: OLOX, CNEY and PDC Among
Volume Leaders", ChartMill's through Finnhub) are left out everywhere: the News Room,
the Quote panel's headlines and the flames (`webscan/news.py` `active_list`).

GlobeNewswire's and Newsfile's RSS refuse anything that isn't a browser, and
ACCESS Newswire has no feed, so their releases come through Stock Titan and
Yahoo (and GlobeNewswire's through its sitemap too). SEC
refuses programs that don't give a contact; put one in
`~/.scalpfeed/webscan.json` to turn EDGAR on:
`"newsroom_sec_user_agent": "Your Name you@example.com"`. Every request names
itself honestly (`MomoScanner/1.0`), and unchanged feeds answer 304.

**What a 6-K says:** a 6-K's form name says nothing, and a foreign issuer's news
is sometimes only a 6-K, with no press release (AZI's acquisition, 2026-12-10). So
the SEC source opens each new small-cap 6-K (`newsroom_sec_read_forms`) before it
shows, and adds what it says to the headline (`webscan/filing_text.py`): the press
release the filing names, else its Exhibit 99 press release's title, else the
filing's own heading ("Form 6-K · Autozi Internet Technology (Global) Ltd. · Entry
into Material Definitive Agreements and Completion of Acquisition"), else its
first sentence with the legal asides cut. That's two or three more SEC requests a
filing, up to 8 filings a poll, newest first. A filing that can't be read after
three tries goes out with the plain headline.

**Small caps:** market cap is the float cache's shares outstanding times the
last close (Massive's grouped daily bars, one call a day, cached as
`webscan-history/closes-<day>.json`). An item is kept when a ticker is at or
under `newsroom_max_market_cap` ($2B); with no share count, at or under
`newsroom_max_price_no_cap` ($20); when neither is known; or when it's on Top
Gainers or in a Quote panel. Items naming no US ticker are dropped. The page's
sliders button narrows the cap further and ticks sources on and off, with each
source's health. One release seen on two feeds shows once.

The room's releases and filings are also each stock's own news: they join
Finnhub's headlines in the Quote panel and light the flame on the next tick,
for any stock the scanner watches (small cap or not), including one that joins
the list after its release came out. One story from both shows once, at the
wire's time. Halts and Form 4 stay in the News Room only, so a volatility pause
or an insider's filing doesn't turn a flame red.

Items are kept 24 hours, 400 at most, logged to
`webscan-history/news-<day>.jsonl` and reloaded after a restart. The bell is off
by default; turned on, it chimes for items that reach the engine after the page
opened.

## Chart

One stock's candles, live, all from tastytrade (since 2026-12-10; before that it
was TradingView's free embed, whose data is TradingView's own and 15 minutes late
for US stocks). Type a symbol, or click one in a panel with the same link colour,
as with Stock Quote. The engine (`webscan/charts.py`) keeps one tastytrade Candle
subscription per stock and interval charted, on a DXLink socket of its own, and
sends the bars at `charts/<SYM>_<interval>`; the page (`web/js/chart.js`) draws them
with TradingView's Lightweight Charts (`web/vendor/`, Apache 2.0). 10s (1 day of
bars), 1m (3), 2m (7), 5m (14), 15m (30), 1h (120), D (3 years); 04:00-20:00 ET, in
Pacific time;
VWAP (from 04:00 ET each day), EMA 9, EMA 20, EMA 200, MA 50 and MA 200 (EMA 200
and the MAs in the colours of ScalpFeed's Key Moving Averages) and volume, then VMACD in a pane of
its own: MACD-V (12, 26, 9, ATR 26), as `technical_analysis/indicators.py` and the
Quantower charts have it, with dotted lines at +-50 and +-150; all worked out on the
page.
tastytrade's candles carry only the venues its tape has (Nasdaq, BX, PSX, FINRA),
so volume is about half the whole market's and a high or low printed only on NYSE
Arca, Cboe, NYSE, IEX or MEMX can be missing. A saved layout without the panel
gets it along the right edge.

## Alert sounds

The bell menus (each scanner's strategies, chime and volume; the News Room's
switch, chime and volume) are shared by every page: the engine keeps them in
`~/.scalpfeed/webscan-sounds.json` (`webscan/sounds.py`) and sends them to each
page, so a change in any page's bell menu applies at once in every other one
(another browser, a popped-out panel, a tab left open, the Firebase site).
Before 2026-12-08 each page kept its own in its browser, and since alerts sound
in hidden tabs too, a page left open elsewhere chimed by its own settings.

A page opened before an update that it would get wrong is sent no alerts until
it's reloaded (`PAGE_VERSION` in `webscan/local_server.py` and
`web/js/transport.js`); the log says `out of date` and names the browser of
every page that connects, so a forgotten page can be found.

## Colours

Measured from the reference screenshots, pixel by pixel. The scanner one was
captured dimmed; its colours were recovered by fitting the dimming curve
(`out = 1.03 × in^0.654` per channel), checked against two cells whose true
colours the Top Gainers screenshot shows. Strategy row colours for Squeeze 10%
(`#00f9ff`), Former Momo (`#00ffa5`), Squeeze 5% (`#ffefa5`) and Running Up
(`#0bb65d`) are measured; the other follow-ups weren't in the screenshots, so
their colours are chosen to match (`web/js/colors.js`).

## Firebase (the page anywhere)

Free Spark plan: hosting, Google sign-in and the Realtime Database. Only the
engine writes, apart from the pages' requests (a Quote panel's symbol at
`requests/quote`, a bell menu's settings at `requests/sounds`); the database
rules let only the emails in `allowed_emails` read or make them.
The engine writes that list to the database each time it starts, so adding or
removing an email in `~/.scalpfeed/webscan.json` takes effect at the next start.

1. https://console.firebase.google.com → **Create a project** (Analytics not needed).
2. **Build → Authentication → Get started → Sign-in method → Google → Enable**.
3. **Build → Realtime Database → Create database** (United States, start in **locked mode**).
4. **Project settings → General → Your apps → Web (`</>`)**: register an app, then copy its
   `firebaseConfig` object into `web/js/firebase-config.js` (`export const firebaseConfig = {...}`).
5. **Project settings → Service accounts → Generate new private key**: save the file as
   `~/.scalpfeed/firebase-service-account.json` (never in the repo).
6. Create `~/.scalpfeed/webscan.json`:
   ```json
   {"firebase_db_url": "https://<project-id>-default-rtdb.firebaseio.com",
    "allowed_emails": ["you@gmail.com"]}
   ```
7. Install Node.js and the Firebase CLI, then deploy from the momo-algo folder:
   ```
   winget install OpenJS.NodeJS.LTS
   npm install -g firebase-tools
   firebase login
   firebase use --add          (pick the project)
   firebase deploy
   ```
8. Start the engine (`python -m webscan`) and open `https://<project-id>.web.app`.

Traffic: alerts go out within a second, Top Gainers rows, Halts rows and quotes every 2 s,
only the fields that changed. One open page should stay well inside the free
10 GB a month.
