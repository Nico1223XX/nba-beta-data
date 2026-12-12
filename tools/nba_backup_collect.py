#!/usr/bin/env python3
"""NBA backup collector, v2 -- runs on the GitHub Actions runner.

Dispatched every 1 min by the Apps Script trigger (GA cron every
10 min is the second path). FIRST checks whether the local VM is
alive by reading the checked-out beta_latest.json's
generated_at_bj. If the board is fresher than stale_minutes
(default 3), exits WITHOUT collecting. Only when the board is
stale does it collect one snapshot of the 5 legs (ESPN, Kalshi,
Polymarket, ProphetX, AN splits) and write gap_snapshot.json for
upload as a GitHub Actions artifact (retention 1 day). Collected
DATA never enters git history; the workflow makes ZERO git writes.

RISK CONTROLS (Nico, 2026-11-19 -- maximum risk avoidance):
- Kill switch: backup_config.json "enabled": false disables collection
  instantly (the collector exits with decision "disabled" before any
  fetch). The same flag disables the local merge job.
- Fast threshold: stale_minutes 3 (was 10, then 5 on 2026-12-05;
  lowered to 3 on 2026-12-11, Nico: "react faster, catch
  quicker", overriding the 2026-12-05 keep-5 decision). Board
  publishes every 2 min, so a single failed push while the VM is
  alive makes board age ~4 min and WILL trigger an occasional
  precautionary collection. Accepted trade-off: a false collection
  is harmless (shadow-only, deduped on merge, never auto-written
  to production; artifacts expire in 1 day). Measured 2026-12-08
  to 12-11 publish gaps: 18 gaps in the (3,5] min band over 72h
  (~6/day), each yielding at most ~1 precautionary artifact --
  merge capacity is 4 artifacts/10 min, so no backlog risk.
  Negative board age (board clock ahead) still collects.
- NO DKNet leg: Playwright on the runner is unverified, so the
  DK Network splits leg stays DROPPED (Nico re-confirmed 2026-12-11:
  DKNet does not enter the backup). Never ship an unverified
  splits leg, and never splice DKNet into the AN splits series.
- AN splits leg (2026-12-11, Nico approved): AN webpage plain-HTTP
  from runner IPs gets a robot challenge, but the Next.js JSON
  endpoint (_next/data/<buildId>/nba/public-betting.json) answers
  runner IPs normally when given a live buildId (probe run
  48773262090). The VM publishes its last 3 distinct buildIds to
  the repo (an_build_id.json, refreshed every publish cycle); this
  leg tries them newest-first and parses book 15 (Consensus, the
  production splits_dense口径) with the same validation as the
  production splits collector. No browser anywhere in this leg
  (Nico 2026-12-11 21:10: automatic like the local hooks, no
  browser self-rescue; the render fallback shipped earlier that
  evening was removed the same night).
  Bounded recovery, hard cap 4 JSON GETs per run, zero renders:
  at most 3 buildId attempts (next older buildId ONLY on HTTP
  404 -- a rotated buildId; old mainline buildIds stay valid
  >=2 days after replacement, observed 2026-12-11, while the
  longest VM absence is ~2h, extreme 5h, so the published list
  covers rotation-during-outage without any browser) plus at
  most one slate-mismatch retry (HTTP 200 but an expected game,
  tipoff <=18h, missing -> one more fetch of the same buildId
  after 45s, ticks unioned). 403/429 stop the leg immediately on
  whichever attempt they hit; no path retries around a block,
  and a block never falls through to the next buildId. If every
  published buildId 404s (e.g. AN starts killing old buildIds on
  deploy), the leg skips gracefully and the other legs proceed.
  FAILURE ISOLATION: the leg runs after the other legs are fetched
  and never raises; any failure records legs.an_splits attempts/err
  and never drops the other four legs or the artifact upload.
  Leg-level switch: backup_config.json "an_splits_enabled": false
  disables only this leg; the global "enabled" kill switch still
  disables everything before any fetch. Shadow-first like the
  rest: ticks merge into the shadow store, production only via
  the verified backfill discipline.
- Exchange cash (Kalshi/Polymarket perteam_state) is NOT collected:
  the production collectors walk trade history back to already-seen
  trades on recovery, so the cash leg self-heals without backup.
- The snapshot is a fill-only, same-source/same-convention record:
  Kalshi/Polymarket/ProphetX/ESPN values are identical regardless of
  fetcher. Every tick is flagged source="backup" by the merge job, and
  games with gap-filled data are flagged gap_filled=true and EXCLUDED
  from forward-validation samples until proven clean.
- The collector never writes to the production store and never touches
  beta_publish.py / beta_v2.py / MODEL.md / games.jsonl.
- CROSS-GAME GUARDS (2026-12-03: ESPN once returned WAS-MIA's line
  inside UTA-POR's odds object, 12:15 run). Every leg is checked
  against its own game's teams before write: ESPN odds objects must
  name this game's teams (Guard 1) and no two games in one run may
  share an identical moneyline (Guard 2); Kalshi markets must carry
  this event's ticker and only this game's team codes; Polymarket
  events must match the requested slug and its outcomes must be this
  game's two short names; ProphetX rows must match a window game by
  (gid, date) with matching moneyline abbreviations. The total gate
  (gate_dense_games / gate_px_ticks) re-checks every leg right before
  write: a failing leg is dropped (None), a game with no legs left is
  dropped whole, and every drop is recorded in snapshot
  "gate_alarms" (schema /2) for the local merge job to alarm on.
  Dropping a leg is safe -- the next run re-collects -- writing a
  wrong line is not. The dup guard can false-positive when two games
  genuinely share one moneyline (both ~-142 favourites, e.g.
  2026-11-30 17:05 BOS-DAL/NOP-SAC, confirmed real by AN/Kambi/
  Pinnacle); both legs are dropped then, and the next run restores
  them -- that is the intended safe direction.

Force (test only): --force, or env BACKUP_FORCE_COLLECT=true (set by the
workflow's workflow_dispatch input), or config force_collect=true.
Forced runs collect regardless of freshness and set forced=true.

Usage: python3 nba_backup_collect.py [--config backup_config.json]
       [--repo-dir .] [--out gap_snapshot.json] [--dry-run] [--force]
Exits 0 always (a leg failure is recorded in the summary, never a
crash); a non-zero exit means the script itself crashed.
"""
import argparse
import gzip
import json
import os
import re
import sys
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta

BJ = timezone(timedelta(hours=8))
UA = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"}
ABBR = {"WSH": "WAS", "SA": "SAS", "NO": "NOP", "GS": "GSW", "UTAH": "UTA", "NY": "NYK"}
# Polymarket winner-market outcome short names, one per team (verified
# empirically from all 253 journal snapshots, 2026-11-19..2026-12-03:
# exactly these 30 names occur, each game carries its two teams' names).
POLY_SHORT = {
    "ATL": "Hawks", "BKN": "Nets", "BOS": "Celtics", "CHA": "Hornets",
    "CHI": "Bulls", "CLE": "Cavaliers", "DAL": "Mavericks", "DEN": "Nuggets",
    "DET": "Pistons", "GSW": "Warriors", "HOU": "Rockets", "IND": "Pacers",
    "LAC": "Clippers", "LAL": "Lakers", "MEM": "Grizzlies", "MIA": "Heat",
    "MIL": "Bucks", "MIN": "Timberwolves", "NOP": "Pelicans", "NYK": "Knicks",
    "OKC": "Thunder", "ORL": "Magic", "PHI": "76ers", "PHX": "Suns",
    "POR": "Trail Blazers", "SAC": "Kings", "SAS": "Spurs", "TOR": "Raptors",
    "UTA": "Jazz", "WAS": "Wizards",
}
ESPN_BASE = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard"
KALSHI_BASE = "https://api.elections.kalshi.com/trade-api/v2"
POLY_BASE = "https://gamma-api.polymarket.com"
PX_BASE = "https://cash.api.prophetx.co/trade/public/api/v1"  # production host; api.prophetx.com is unreachable (DNS fail on runner, conn fail here)
# AN splits leg (2026-12-11): JSON endpoint direct, book 15 only.
AN_JSON_TMPL = ("https://www.actionnetwork.com/_next/data/%s/"
                "nba/public-betting.json")
AN_REFERER = "https://www.actionnetwork.com/nba/public-betting"
AN_BOOK_ID = "15"  # Consensus -- the production splits_dense口径
AN_MARKETS = ("spread", "total", "moneyline")
# AN abbr -> library abbr (same map as production splits collector).
AN_ABBR_MAP = {"NY": "NYK", "SA": "SAS", "NO": "NOP", "GS": "GSW",
               "WSH": "WAS", "BK": "BKN", "PHO": "PHX", "UTAH": "UTA"}
# buildId staleness bound (hours). An entry is skipped when its age
# basis exceeds this: the newest entry is gated on the file's
# fetched_at_bj (refreshed every <=30 min while the VM lives, so it
# ages only during the outage itself -- longest observed ~2h,
# extreme 5h), older entries on their first_seen_bj (rotation is
# ~1/day, so a 3-entry list spans ~3 days of first-seen ages; old
# mainline buildIds were still valid >=2 days after replacement,
# observed 2026-12-11). 120h covers list span + outage with margin
# while still stopping futile requests from a weeks-old frozen
# state file. A skipped-or-dead entry costs at most one 404.
AN_BUILD_ID_MAX_AGE_HOURS = 120
# Bounded AN recovery, no browser (Nico 2026-12-11 21:10). Hard
# request cap per run: 4 JSON GETs, zero page renders =
# at most AN_MAX_BUILD_ID_ATTEMPTS (3) buildId attempts (next older
# buildId only on HTTP 404) + at most one slate-mismatch retry
# (HTTP 200 with an expected game, tipoff <=18h, missing; one extra
# fetch of the same buildId after 45s). 403/429 stop the leg
# immediately and never fall through to the next buildId.
AN_JSON_TIMEOUT_SECS = 15
AN_MAX_BUILD_ID_ATTEMPTS = 3
AN_MAX_JSON_REQUESTS = 4
AN_SLATE_RETRY_DELAY_SECS = 45
AN_SLATE_RETRY_HORIZON_HOURS = 18
AN_BUILD_ID_RE = re.compile(r"[A-Za-z0-9_-]{8,128}")


def fetch_json(url, timeout=25, attempts=2):
    last = None
    for _ in range(attempts):
        try:
            req = urllib.request.Request(
                url, headers=dict(UA, **{"Accept-Encoding": "gzip"}))
            with urllib.request.urlopen(req, timeout=timeout) as r:
                raw = r.read()
                enc = (r.headers.get("Content-Encoding") or "").lower()
                if "gzip" in enc or raw[:2] == b"\x1f\x8b":
                    raw = gzip.decompress(raw)
                return json.loads(raw.decode("utf-8")), None
        except Exception as e:  # noqa: BLE001
            last = str(e)[:100]
            time.sleep(2)
    return None, last


def dec_from_american(am):
    try:
        am = float(am)
    except Exception:
        return None
    if am > 0:
        return round(1 + am / 100.0, 4)
    if am < 0:
        return round(1 + 100.0 / abs(am), 4)
    return None


def gid_of(away, home):
    return "%s-%s" % (away, home)


# ---------------------------------------------------------------- ESPN
def espn_games(now_bj):
    """(events, err, team_mismatch) -- scoreboard for US today and tomorrow.

    team_mismatch lists game_ids whose odds object failed the team check
    (Guard 1) and was dropped, so the caller can report it.

    Each event carries "us_date": the US date it was fetched under.
    The US date is the key for EVERYTHING downstream -- the production
    game_id, the Kalshi event ticker, and the Polymarket slug all use
    the US date of tipoff (a game tipping 01:00 UTC Nov 20 is a Nov 19
    US game: game_id 20261119-..., ticker KXNBAGAME-26NOV19..., slug
    nba-...-2026-11-19). Using the UTC or Beijing date here silently
    matches nothing (Kalshi/Poly return empty, and the merge files the
    ticks under games_not_in_lib).

    The us_date is derived from the event's OWN tipoff (tipoff in
    US Eastern = Beijing time minus 13h), NOT from the date the
    scoreboard was queried under: ESPN can list an event under the
    neighbouring date's scoreboard, and the query date would then
    mis-key the game_id AND the Kalshi ticker AND the Poly slug --
    for two meetings of the same teams on adjacent days that points
    every leg at the wrong game. Events seen twice (both date
    fetches) are deduplicated by game_id."""
    today_us = (now_bj - timedelta(hours=13)).date()
    out, err = [], None
    team_mismatch = []
    seen_gid = set()
    for d in (today_us, today_us + timedelta(days=1)):
        ds = d.strftime("%Y%m%d")
        data, e = fetch_json("%s?dates=%s" % (ESPN_BASE, ds))
        if data is None:
            err = e
            continue
        for ev in data.get("events", []):
            try:
                comps = ev.get("competitions", [])
                if not comps:
                    continue
                comp = comps[0]
                dt = datetime.fromisoformat(ev["date"].replace("Z", "+00:00"))
                teams = comp.get("competitors", [])
                if len(teams) < 2:
                    continue
                home = next(t for t in teams if t.get("homeAway") == "home")
                away = next(t for t in teams if t.get("homeAway") == "away")
                ha = ABBR.get(home["team"]["abbreviation"], home["team"]["abbreviation"])
                aa = ABBR.get(away["team"]["abbreviation"], away["team"]["abbreviation"])
                # US date of tipoff from the event itself, not the query date.
                us_date = (dt.astimezone(BJ) - timedelta(hours=13)).date()
                ds = us_date.strftime("%Y%m%d")
                gid = ds + "-" + gid_of(aa, ha)
                if gid in seen_gid:
                    continue
                seen_gid.add(gid)
                odds = (comp.get("odds") or [None])[0]
                # Guard 1 (2026-12-03 cross-game incident): the odds object
                # must belong to this game. If ESPN returns another game's
                # odds in this event, drop the leg instead of writing a
                # wrong line.
                probe = {"away": aa, "home": ha}
                if odds is not None and not _odds_teams_match(probe, odds):
                    team_mismatch.append(gid)
                    odds = None
                out.append({
                    "game_id": gid,
                    "away": aa, "home": ha,
                    "tipoff_utc": dt,
                    "tipoff_bj": dt.astimezone(BJ),
                    "us_date": us_date,
                    "status": ev.get("status", {}).get("type", {}).get("state", ""),
                    "odds": odds,
                })
            except Exception:  # noqa: BLE001
                continue
    return out, err, team_mismatch


def _american_odds(side):
    """American odds string from an ESPN moneyline side.

    Current shape: {"close": {"odds": "-243"}, "open": {"odds": "-334"}};
    older shape had a flat "summary". Prefer close, then summary, then open.
    close is the reliable current line; summary is intermittent and was
    the stale field in the 2026-12-03 cross-game incident (UTA-POR got
    WAS-MIA's summary values).
    """
    if not isinstance(side, dict):
        return None
    for key in ("close",):
        node = side.get(key)
        if isinstance(node, dict) and node.get("odds"):
            return node["odds"]
    if side.get("summary"):
        return side["summary"]
    for key in ("open",):
        node = side.get(key)
        if isinstance(node, dict) and node.get("odds"):
            return node["odds"]
    return None


def _odds_teams_match(ev, odds):
    """True if the odds object belongs to this event's game.

    The odds entry carries awayTeamOdds/homeTeamOdds with team
    abbreviations; they must match the event's away/home teams (after
    the ABBR mapping). If the odds object has no team fields we cannot
    verify -- return True and let the duplicate guard be the backstop.
    """
    try:
        ao = (odds or {}).get("awayTeamOdds") or {}
        ho = (odds or {}).get("homeTeamOdds") or {}
        at = ((ao.get("team") or {}).get("abbreviation"))
        ht = ((ho.get("team") or {}).get("abbreviation"))
        if at is None and ht is None:
            return True
        if at is not None and ABBR.get(at, at) != ev.get("away"):
            return False
        if ht is not None and ABBR.get(ht, ht) != ev.get("home"):
            return False
        return True
    except Exception:  # noqa: BLE001
        return True


def drop_dup_espn_legs(games_out, details=None):
    """Guard 2 (2026-12-03 cross-game incident): drop the ESPN leg for
    every game sharing an identical moneyline with another game in the
    same run, and return the dropped game_ids (sorted).

    Two different NBA games essentially never have an identical
    (away, home) moneyline pair; an identical pair means one game's
    line was copied into another. Dropping is safe; the next run
    re-collects. Mutates games_out in place.

    2026-12-13: when `details` (a dict) is passed, fill it with
    {gid: {"moneyline": [away, home], "dup_with": [partner gids]}}
    BEFORE dropping, so the gate alarm carries the dropped values.
    Without them a dup alarm is undiagnosable after the fact (the
    2026-12-13 00:15 wake: GSW-CLE/ORL-PHI genuinely both +120/-142,
    home -2.5 -- provable only by re-fetching ESPN live)."""
    seen = {}
    dup = set()
    by_key = {}
    for gid, g in (games_out or {}).items():
        dt = (g or {}).get("dense_tick") or {}
        oe = dt.get("odds_espn") or {}
        ml = oe.get("moneyline") or {}
        key = (ml.get("away"), ml.get("home"))
        if key == (None, None):
            continue
        by_key.setdefault(key, []).append(gid)
        if key in seen:
            dup.add(gid)
            dup.add(seen[key])
        else:
            seen[key] = gid
    if details is not None:
        for key, gids in by_key.items():
            if len(gids) > 1:
                for gid in gids:
                    details[gid] = {
                        "moneyline": [key[0], key[1]],
                        "dup_with": sorted(x for x in gids if x != gid),
                    }
    for gid in dup:
        games_out[gid]["dense_tick"]["odds_espn"] = None
    return sorted(dup)


def espn_close_odds(ev):
    """ESPN moneyline close odds -> (away_dec, home_dec, provider) or None."""
    o = ev.get("odds")
    if not o:
        return None
    try:
        ml = o.get("moneyline")
        if not ml:
            return None
        a = dec_from_american(_american_odds(ml.get("away", {})))
        h = dec_from_american(_american_odds(ml.get("home", {})))
        if a is None or h is None:
            return None
        return {"away": a, "home": h, "provider": o.get("provider", {}).get("name", "ESPN")}
    except Exception:  # noqa: BLE001
        return None


# ---------------------------------------------------------------- Kalshi
def kalshi_anchor(g):
    """Kalshi anchor (mid per team) or (None, err). Ticker uses the US date.

    Mirrors the production collector exactly: the price fields are the
    *_dollars / *_fp variants (already in dollars, e.g. 0.30 = 30%);
    the old cent fields (yes_bid/yes_ask/last_price) are null and must
    NOT be used. Team code = market ticker after the last "-" (e.g.
    KXNBAGAME-26NOV19GSWMEM-GSW -> GSW).

    Cross-game guards (2026-12-03 audit):
    - each market's event_ticker must equal the requested ticker; a
      market from another event is skipped (the API filters by
      event_ticker, but a wrong ticker -- e.g. a us_date slip -- would
      otherwise return the other meeting of the same two teams, whose
      team codes still pass the filter below).
    - only markets whose team code is one of this game's two teams
      are accepted; anything else is skipped.
    - a second market for the same team code is ignored (first wins).
    A market is therefore only ever filed under the game its ticker
    and its team both name."""
    ticker = "KXNBAGAME-%s%s%s" % (
        g["us_date"].strftime("%y%b%d").upper(),
        g["away"], g["home"])
    data, err = fetch_json(
        "%s/markets?event_ticker=%s&limit=10" % (KALSHI_BASE, ticker))
    if data is None:
        return None, err
    out = {}
    ticker_mismatch = 0
    for m in data.get("markets", []):
        try:
            et = m.get("event_ticker")
            if et is not None and et != ticker:
                ticker_mismatch += 1
                continue
            code = (m.get("ticker") or "").rsplit("-", 1)[-1]
            if code not in (g["away"], g["home"]):
                continue
            if code in out:
                continue
            bid = m.get("yes_bid_dollars")
            ask = m.get("yes_ask_dollars")
            if bid is None or ask is None:
                continue
            bid, ask = float(bid), float(ask)
            out[code] = {"bid": bid, "ask": ask,
                         "mid": round((bid + ask) / 2, 4),
                         "last": float(m.get("last_price_dollars") or 0),
                         "open_interest": float(m.get("open_interest_fp") or 0),
                         "volume": float(m.get("volume_fp") or 0)}
        except Exception:  # noqa: BLE001
            continue
    if ticker_mismatch and not out:
        return None, "event_ticker_mismatch"
    return (out if out else None), (None if out else "no_teams")


# ---------------------------------------------------------------- Poly
def poly_anchor(g):
    """Polymarket anchor (winner-market prices) or (None, err). Slug uses the US date.

    Cross-game guards (2026-12-03 audit):
    - the returned event's slug must equal the requested slug; a
      differently-slugged event (wrong game, or the other meeting of
      the same teams on another date) is dropped, never filed.
    - the winner-market outcomes must be exactly this game's two
      teams' short names (POLY_SHORT); any other outcome set means
      the market is not this game's winner market.
    - the first market is the winner market only if its outcomes
      pass the check above; a spread/total market first in the list
      fails the outcome check and is dropped, not misread as prices.
    """
    d = g["us_date"].strftime("%Y-%m-%d")
    slug = "nba-%s-%s-%s" % (g["away"].lower(), g["home"].lower(), d)
    data, err = fetch_json("%s/events?slug=%s" % (POLY_BASE, slug))
    if data is None:
        return None, err
    try:
        evs = data if isinstance(data, list) else []
        if not evs:
            return None, "no_event"
        if evs[0].get("slug") != slug:
            return None, "slug_mismatch"
        mkts = evs[0].get("markets", [])
        if not mkts:
            return None, "no_markets"
        m0 = mkts[0]
        outcomes = json.loads(m0.get("outcomes", "[]"))
        prices = [float(x) for x in json.loads(m0.get("outcomePrices", "[]"))]
        if len(outcomes) != len(prices) or len(outcomes) < 2:
            return None, "bad_market"
        want = {POLY_SHORT.get(g["away"]), POLY_SHORT.get(g["home"])}
        if set(outcomes) != want:
            return None, "outcomes_mismatch"
        vol = None
        try:
            vol = float(m0.get("volume", 0))
        except Exception:  # noqa: BLE001
            pass
        return {"prices": dict(zip(outcomes, prices)), "volume": vol}, None
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:100]


# ---------------------------------------------------------------- ProphetX
def prophetx_events():
    """Full-pagination walk of Basketball/NBA events. (events, pages, err)."""
    now_ts = int(time.time())
    deadline = now_ts + 26 * 3600
    out, pages, err = [], 0, None
    nxt = now_ts
    while pages < 60:
        data, e = fetch_json(
            "%s/events?limit=100&next=%d" % (PX_BASE, nxt))
        pages += 1
        if data is None:
            err = e
            break
        # the API returns {"data": [events...], "next": ...}; tolerate a
        # dict-shaped {"data": {"events": [...]}} as well
        raw = data.get("data")
        if isinstance(raw, dict):
            evs = raw.get("events", []) or []
            nxt_val = raw.get("next")
        else:
            evs = raw or []
            nxt_val = data.get("next")
        if not evs:
            break
        last_ts = None
        for ev in evs:
            try:
                sched = ev.get("scheduled")
                if not sched:
                    continue
                ts = int(datetime.fromisoformat(
                    sched.replace("Z", "+00:00")).timestamp())
                last_ts = ts if last_ts is None else max(last_ts, ts)
                if (ev.get("sport") or {}).get("name") == "Basketball" and \
                        (ev.get("tournament") or {}).get("name") == "NBA":
                    out.append(ev)
            except Exception:  # noqa: BLE001
                continue
        if last_ts is None or last_ts > deadline:
            break
        # follow the API's own cursor when present, else the last timestamp
        try:
            nxt = int(nxt_val) if nxt_val is not None else last_ts
        except Exception:  # noqa: BLE001
            nxt = last_ts
        if nxt <= now_ts and last_ts is not None:
            nxt = last_ts
    return out, pages, err


def prophetx_moneyline(ev, gid):
    """Moneyline market -> (row-dict, err). Mirrors the production reader:
    the market has `selections` (a list of level-lists); each level has
    competitorId / odds (American, numeric) / value (depth) /
    abbreviatedName. Best decimal per side = max dec, depth = sum(value).
    totalStake is market-level. (An earlier version read a `lines`
    structure the API does not return, so every game errored.)"""
    eid = ev.get("event_id") or ev.get("id")
    data, err = fetch_json("%s/events/%s/markets" % (PX_BASE, eid))
    if data is None:
        return None, err
    try:
        mkts = (data.get("data") or {}).get("markets", []) or []
        ml = next((m for m in mkts
                   if m.get("name") == "Moneyline" and m.get("status") == "active"),
                  None)
        if ml is None:
            return None, "no_moneyline"
        comps = {}
        for c in ev.get("competitors", []) or []:
            comps[c.get("id")] = c.get("abbreviation")
            comps[str(c.get("id"))] = c.get("abbreviation")
        away_abbr, home_abbr, _method = prophetx_sides(ev)
        out = {}
        for levels in ml.get("selections", []) or []:
            if not levels:
                continue
            first = levels[0]
            cid = first.get("competitorId")
            abbr = comps.get(cid) or comps.get(str(cid))
            if not abbr:
                abbr = (first.get("abbreviatedName") or "").split(" ")[0] or None
            if not abbr:
                continue
            best_dec, best_am, depth = None, None, 0.0
            for lv in levels:
                d = dec_from_american(lv.get("odds"))
                if d is None:
                    continue
                if best_dec is None or d > best_dec:
                    best_dec, best_am = d, lv.get("odds")
                try:
                    depth += float(lv.get("value") or 0)
                except Exception:  # noqa: BLE001
                    pass
            if best_dec is not None:
                out[abbr] = {"abbr": abbr, "dec": round(best_dec, 4),
                             "am": best_am, "depth_usd": round(depth, 2)}
        if not away_abbr or not home_abbr or \
                away_abbr not in out or home_abbr not in out:
            return None, "no_sides"
        return {"away": out[away_abbr], "home": out[home_abbr],
                "totalStake": ml.get("totalStake")}, None
    except Exception as e:  # noqa: BLE001
        return None, str(e)[:100]


def prophetx_sides(ev):
    """(away_abbr, home_abbr, method) for a ProphetX event.

    Mirrors the production collector: match the event name
    ("Away at Home", full team names) against the competitors' names
    to get abbreviations; fall back to seq 1 = away, seq 0 = home.
    The gid MUST be abbreviations (e.g. GSW-MEM), not full names --
    beta_v2 groups ProphetX rows by gid, and a full-name gid matches
    nothing in the library.

    method is "name" when the event name parsed, "seq" when the seq
    fallback was used, "none" when neither worked. A "seq" row is
    only trusted if the total gate later matches its (gid, date)
    against a window game: a swapped seq would produce the reversed
    gid, which matches no window game and is dropped there."""
    name = ev.get("name") or ""
    comps = {}
    for c in ev.get("competitors", []) or []:
        comps[c.get("id")] = {"abbr": c.get("abbreviation"),
                              "name": c.get("name"),
                              "seq": c.get("seq")}
    if " at " in name:
        away_name, home_name = name.split(" at ", 1)
        away = home = None
        for c in comps.values():
            if c.get("name") == away_name.strip():
                away = c.get("abbr")
            if c.get("name") == home_name.strip():
                home = c.get("abbr")
        if away and home:
            return away, home, "name"
    away = home = None
    for c in comps.values():
        if c.get("seq") == 1:
            away = c.get("abbr")
        elif c.get("seq") == 0:
            home = c.get("abbr")
    if away and home:
        return away, home, "seq"
    return away, home, "none"


def prophetx_ticks(now_utc, now_bj):
    """ProphetX moneyline ticks in the production shadow-row format.

    Cross-game guard (2026-12-03 audit): two meetings of the same
    teams within the 26h walk used to collapse onto one gid in `seen`
    (the higher-totalStake event won, the other vanished -- and a
    wrong-date row could be the one kept). `seen` is now keyed by
    (gid, scheduled US date), so each meeting keeps its own row; the
    total gate in main() drops any row whose (gid, date) matches no
    window game."""
    evs, pages, err = prophetx_events()
    ticks, tick_err = [], 0
    seen = {}
    for ev in evs:
        try:
            sched = datetime.fromisoformat(
                ev["scheduled"].replace("Z", "+00:00"))
            if sched > now_utc + timedelta(hours=26):
                continue
            away, home, method = prophetx_sides(ev)
            if not away or not home:
                tick_err += 1
                continue
            gid = gid_of(away, home)
            ml, e = prophetx_moneyline(ev, gid)
            if ml is None:
                tick_err += 1
                continue
            total = ml.get("totalStake")
            row = {
                "observed_at": now_utc.isoformat().replace("+00:00", "Z"),
                "observed_at_bj": now_bj.isoformat(),
                "event_id": ev.get("event_id") or ev.get("id"),
                "gid": gid,
                "scheduled": ev.get("scheduled"),
                "sides_method": method,
                "moneyline": {"away": ml["away"],
                              "home": ml["home"],
                              "totalStake": total},
                "spread_totalStake": None,
                "total_totalStake": None,
                "source": "backup",
            }
            us_date = (sched.astimezone(BJ) - timedelta(hours=13)).date()
            key = (gid, str(us_date))
            if key in seen and (seen[key].get("moneyline", {}).get("totalStake") or 0) >= (total or 0):
                continue
            seen[key] = row
            ticks.append(row)
        except Exception:  # noqa: BLE001
            tick_err += 1
    return ticks, {"events": len(evs), "pages": pages, "err": err,
                   "tick_err": tick_err}


# ---------------------------------------------------------------- AN splits
def an_parse_game_markets(g):
    """Parse one AN game, book 15 only. (parsed_or_None, err).

    Mirrors the production splits collector's parse_game_markets
    validation exactly (3 markets, exactly 2 rows each, percents
    numeric 0-100, both sides sum to 100) plus one stricter rule:
    any is_live row drops the game (live lines never pose as close).
    A failing game is dropped, never repaired or guessed."""
    try:
        by_id = {t["id"]: t.get("abbr") for t in g.get("teams", [])}
        away = AN_ABBR_MAP.get(by_id.get(g.get("away_team_id")),
                               by_id.get(g.get("away_team_id")))
        home = AN_ABBR_MAP.get(by_id.get(g.get("home_team_id")),
                               by_id.get(g.get("home_team_id")))
        start = datetime.fromisoformat(g["start_time"].replace("Z", "+00:00"))
        event = g["markets"][AN_BOOK_ID]["event"]
    except (KeyError, TypeError, ValueError, AttributeError):
        return None, "game_structure_unexpected"
    if not away or not home:
        return None, "team_abbr_missing"
    out = {}
    for mkt in AN_MARKETS:
        rows = event.get(mkt)
        if not isinstance(rows, list) or len(rows) != 2:
            return None, "market_%s_not_2_rows" % mkt
        sides = {}
        for r in rows:
            try:
                if r.get("is_live"):
                    return None, "market_%s_live_row" % mkt
                bi = r["bet_info"]
                tp = bi["tickets"]["percent"]
                mp = bi["money"]["percent"]
                side = r["side"]
            except (KeyError, TypeError, AttributeError):
                return None, "market_%s_bet_info_missing" % mkt
            if not isinstance(tp, (int, float)) or \
                    not isinstance(mp, (int, float)):
                return None, "market_%s_percent_not_number" % mkt
            if not (0 <= tp <= 100 and 0 <= mp <= 100):
                return None, "market_%s_percent_out_of_range" % mkt
            if side in sides:
                return None, "market_%s_duplicate_side" % mkt
            sides[side] = {"tickets_pct": tp, "money_pct": mp,
                           "line": r.get("value")}
        t_sum = sum(v["tickets_pct"] for v in sides.values())
        m_sum = sum(v["money_pct"] for v in sides.values())
        if t_sum != 100 or m_sum != 100:
            return None, "market_%s_percent_sum_not_100" % mkt
        out[mkt] = sides
    return {"away": away, "home": home, "start_utc": start,
            "markets": out, "an_game_id": g.get("id")}, None


def _an_fetch_json(build_id):
    """One AN JSON request. Returns {status, payload, err}.

    Exactly one HTTP request, hard timeout, no retry at this layer.
    The caller decides the bounded recovery paths: next published
    buildId only after HTTP 404, slate-mismatch retry only after
    HTTP 200, immediate stop on 403/429 or any other failure."""
    # Accept-Encoding: gzip required (2026-12-11 22:42 observed): uncompressed identity JSON from CloudFront cache was truncated (580781 bytes, tail cut, parse fail at char 580768); gzip variant was complete (580786 bytes). Identity responses still parse.
    req = urllib.request.Request(
        AN_JSON_TMPL % build_id,
        headers=dict(UA, Referer=AN_REFERER,
                     **{"Accept-Encoding": "gzip"}))
    try:
        with urllib.request.urlopen(
                req, timeout=AN_JSON_TIMEOUT_SECS) as resp:
            raw = resp.read()
            enc = (resp.headers.get("Content-Encoding") or "").lower()
            if "gzip" in enc or raw[:2] == b"\x1f\x8b":
                raw = gzip.decompress(raw)
            body = raw.decode("utf-8", errors="ignore")
            status = resp.status
    except urllib.error.HTTPError as e:
        return {"status": e.code, "payload": None,
                "err": "http_%d" % e.code}
    except Exception as e:  # noqa: BLE001
        return {"status": None, "payload": None,
                "err": "%s:%s" % (type(e).__name__, str(e)[:80])}
    if status != 200:
        return {"status": status, "payload": None,
                "err": "http_%s" % status}
    try:
        payload = json.loads(body)
        games = payload["pageProps"]["scoreboardResponse"]["games"]
        if not isinstance(games, list):
            raise ValueError("games_not_a_list")
    except Exception as e:  # noqa: BLE001
        return {"status": status, "payload": None,
                "err": "json_parse:%s" % str(e)[:80]}
    return {"status": status, "payload": payload, "err": None}


def _an_evaluate_payload(payload, window, attempt_utc, attempt_bj):
    """Validate/match one AN payload against the window.

    Returns a result dict with ticks, missing expected games, the
    subset whose absence justifies the one slate-mismatch retry
    (tipoff within AN_SLATE_RETRY_HORIZON_HOURS -- AN's slate is a
    US-date slate, so a game 18-24h out can legitimately be absent
    and must not trigger a second request every run), ambiguous
    game ids, parse drops, slate pairs and slate size. Matching
    mirrors the production collector: (away, home) pair plus AN
    start_time within 3h of tipoff; two matches = ambiguous = drop
    that game from this attempt (a later attempt may resolve it)."""
    an_games = payload["pageProps"]["scoreboardResponse"]["games"]
    candidates = {}
    parse_dropped = []
    for g in an_games:
        if not isinstance(g, dict):
            continue
        pg, perr = an_parse_game_markets(g)
        if pg is None:
            parse_dropped.append("an_parse:%s" % perr)
            continue
        candidates.setdefault((pg["away"], pg["home"]), []).append(pg)
    ticks = {}
    missing = []
    missing_retry = []
    ambiguous = []
    for g in window:
        gid = g["game_id"]
        mins = (g["tipoff_bj"] - attempt_bj).total_seconds() / 60.0
        if mins <= 0:
            continue  # never collect in-play splits
        tip_utc = g["tipoff_bj"].astimezone(timezone.utc)
        matches = [pg for pg in candidates.get((g["away"], g["home"]), [])
                   if abs((pg["start_utc"] - tip_utc).total_seconds())
                   <= 3 * 3600]
        if len(matches) > 1:
            ambiguous.append(gid)
            missing.append(gid)
            if mins <= AN_SLATE_RETRY_HORIZON_HOURS * 60:
                missing_retry.append(gid)
            continue
        if not matches:
            missing.append(gid)
            if mins <= AN_SLATE_RETRY_HORIZON_HOURS * 60:
                missing_retry.append(gid)
            continue
        best = matches[0]
        ticks[gid] = {
            "tick_id": "splits-%s-%s" % (
                gid, attempt_bj.strftime("%Y%m%dT%H%M%S")),
            "observed_at": attempt_utc.isoformat(),
            "observed_at_bj": attempt_bj.isoformat(),
            "minutes_to_tipoff": round(mins, 1),
            "interval_min": 10,
            "source": "backup",
            "an_game_id": best["an_game_id"],
            "away": best["away"],
            "home": best["home"],
            "markets": best["markets"],
        }
    return {
        "ticks": ticks,
        "missing": missing,
        "missing_retry": missing_retry,
        "ambiguous": ambiguous,
        "parse_dropped": parse_dropped,
        "an_games_total": len(an_games),
        "an_pairs": sorted("%s-%s" % p for p in candidates),
    }


def _an_load_build_ids(repo_dir, now_bj):
    """Load the published buildId list, newest first.

    Returns (entries, err, meta). entries is a list of
    {"build_id", "source", "age_min"} already staleness-filtered,
    deduped and capped at AN_MAX_BUILD_ID_ATTEMPTS; err is set only
    when no entry is usable. Accepts both file formats:
    - list format: {"build_ids": [{"build_id", "first_seen_bj"}...],
      "build_id", "fetched_at_bj"} (current)
    - single format: {"build_id", "fetched_at_bj"} (pre-2026-12-11
      evening; kept readable so collector/hook deploy order never
      matters)
    Staleness: the newest entry is gated on the file fetched_at_bj
    age (fresh while the VM lives, ages only during the outage);
    older entries on their first_seen_bj age. Entries past
    AN_BUILD_ID_MAX_AGE_HOURS, malformed entries, and duplicates
    are skipped and counted in meta, never fatal by themselves.
    Test override: env BACKUP_AN_BUILD_ID_OVERRIDE is a
    comma-separated buildId list (workflow_dispatch only; cron
    never sets it) bypassing the file and staleness so the
    404 -> next-buildId path can be exercised on the runner."""
    meta = {"build_id_age_min": None, "build_ids_available": 0,
            "build_ids_skipped_stale": 0, "build_id_override": False}
    override = os.environ.get("BACKUP_AN_BUILD_ID_OVERRIDE") or ""
    if override:
        meta["build_id_override"] = True
        entries = []
        for part in override.split(","):
            bid = part.strip()
            if bid and AN_BUILD_ID_RE.fullmatch(bid) and \
                    bid not in [e["build_id"] for e in entries]:
                entries.append({"build_id": bid, "source": "override",
                                "age_min": 0.0})
        entries = entries[:AN_MAX_BUILD_ID_ATTEMPTS]
        meta["build_ids_available"] = len(entries)
        meta["build_id_age_min"] = 0.0
        if not entries:
            return [], "build_id_override_empty", meta
        return entries, None, meta
    try:
        with open(os.path.join(repo_dir, "an_build_id.json")) as f:
            state = json.load(f)
        if not isinstance(state, dict):
            raise ValueError("state_not_a_dict")
    except Exception:  # noqa: BLE001
        return [], "build_id_file_missing_or_bad", meta
    fetched = None
    try:
        fetched = datetime.fromisoformat(state.get("fetched_at_bj"))
    except Exception:  # noqa: BLE001
        fetched = None
    raw = state.get("build_ids")
    if not isinstance(raw, list) or not raw:
        # single format (or malformed list): synthesize one entry
        raw = [{"build_id": state.get("build_id"),
                "first_seen_bj": state.get("fetched_at_bj")}]
    entries = []
    seen = set()
    for i, item in enumerate(raw):
        if not isinstance(item, dict):
            continue
        bid = item.get("build_id")
        if not isinstance(bid, str) or not AN_BUILD_ID_RE.fullmatch(bid):
            continue
        if bid in seen:
            continue
        seen.add(bid)
        basis = fetched if i == 0 and fetched is not None else None
        if basis is None:
            try:
                basis = datetime.fromisoformat(item.get("first_seen_bj"))
            except Exception:  # noqa: BLE001
                basis = None
        if basis is None:
            meta["build_ids_skipped_stale"] += 1
            continue
        age_h = (now_bj - basis).total_seconds() / 3600.0
        if age_h > AN_BUILD_ID_MAX_AGE_HOURS:
            meta["build_ids_skipped_stale"] += 1
            continue
        entries.append({"build_id": bid, "source": "repo",
                        "age_min": round(age_h * 60.0, 1)})
        if len(entries) >= AN_MAX_BUILD_ID_ATTEMPTS:
            break
    meta["build_ids_available"] = len(entries)
    if entries:
        meta["build_id_age_min"] = entries[0]["age_min"]
        return entries, None, meta
    if seen:
        return [], "build_id_too_old_all_%dh" % AN_BUILD_ID_MAX_AGE_HOURS, meta
    return [], "build_id_empty", meta


def an_splits_leg(repo_dir, window, now_utc, now_bj,
                  fetch_fn=None, sleep_fn=None, clock_fn=None):
    """AN book-15 splits ticks for window games, bounded recovery.

    Returns (ticks_by_gid, leg_info, alarms). FAILURE ISOLATION: this
    function never raises; every failure path returns whatever ticks
    were safely collected (possibly none) with leg_info describing
    each attempt, so the other four legs and the artifact upload
    proceed untouched. The caller runs this leg after the other legs
    are fetched, so even its bounded delays cannot delay them.

    No browser anywhere (Nico 2026-12-11 21:10). The VM publishes
    its last 3 distinct buildIds; this leg tries them newest-first.
    Request budget per run (hard cap): at most AN_MAX_JSON_REQUESTS
    (4) JSON GETs = at most AN_MAX_BUILD_ID_ATTEMPTS (3) buildId
    attempts + at most one slate-mismatch retry.
    - Next buildId: ONLY after HTTP 404 (rotated/dead buildId; old
      mainline buildIds stay valid >=2 days, so an older published
      entry normally still answers during an outage).
    - Slate-mismatch retry: only after HTTP 200 with an expected
      window game (tipoff within 18h) missing -- AN nodes disagree
      during slate rollover (2026-12-11 20:31 stale 13-game slate,
      20:33 correct 1-game slate). Wait AN_SLATE_RETRY_DELAY_SECS
      (45s: long enough for node propagation, negligible against
      the 10-min backup cadence), fetch the same buildId once more,
      union the ticks (later attempt wins per game; every tick is
      independently team/start validated). If that retry 404s
      (buildId rotated mid-run), fall through to the next buildId
      within the same cap; the slate retry itself is spent.
    403/429 stop the leg immediately on whichever attempt they hit
    and never fall through to the next buildId; no path retries
    around a block. Other HTTP/network/parse failures also stop.
    If every published buildId 404s the leg skips gracefully
    (err=http_404_all_build_ids) -- the known boundary if AN ever
    starts killing old buildIds on deploy.
    Ticks carry the production splits_dense schema plus away/home
    (for the merge-side gate; stripped at merge)."""
    fetch_fn = fetch_fn or _an_fetch_json
    sleep_fn = sleep_fn or time.sleep
    clock_fn = clock_fn or (lambda: datetime.now(timezone.utc))
    info = {"games_ok": 0, "err": None, "build_id_age_min": None,
            "build_ids_available": 0, "build_ids_skipped_stale": 0,
            "build_ids_tried": 0, "build_id_used_index": None,
            "an_games_total": None, "dropped": [], "an_pairs": [],
            "attempts": [], "json_requests": 0,
            "slate_retry_used": False,
            "slate_retry_delay_sec": AN_SLATE_RETRY_DELAY_SECS}
    alarms = []
    results = []
    terminal_err = None
    try:
        entries, load_err, meta = _an_load_build_ids(repo_dir, now_bj)
        info.update(meta)
        if load_err:
            info["err"] = load_err
            return {}, info, alarms

        slate_retry_used = False
        stop = False
        for idx, entry in enumerate(entries):
            if stop:
                break
            if info["json_requests"] >= AN_MAX_JSON_REQUESTS:
                break
            info["build_ids_tried"] = idx + 1
            kind = "json_initial" if idx == 0 else "json_next_build_id"
            # One buildId may be fetched twice: initial + the single
            # slate-mismatch retry. The loop breaks out to the next
            # buildId only on 404.
            while True:
                resp = fetch_fn(entry["build_id"])
                info["json_requests"] += 1
                attempt_utc = clock_fn()
                attempt_bj = attempt_utc.astimezone(BJ)
                attempt = {"n": info["json_requests"], "kind": kind,
                           "build_id_index": idx,
                           "build_id_source": entry["source"],
                           "status": resp.get("status"),
                           "err": resp.get("err"),
                           "an_games_total": None, "an_pairs": [],
                           "matched": [], "missing": [],
                           "missing_retry": []}
                info["attempts"].append(attempt)

                if resp.get("status") == 404:
                    # Dead/rotated buildId: the ONLY path to the
                    # next published buildId.
                    terminal_err = "http_404_all_build_ids"
                    break
                if resp.get("status") != 200 or \
                        resp.get("payload") is None:
                    # 403/429 (block), other HTTP, network, parse:
                    # stop the leg. Never fall through to the next
                    # buildId, never retry around a block.
                    err = resp.get("err") or \
                        "http_%s" % resp.get("status")
                    terminal_err = ("slate_retry_%s" % err
                                    if kind == "json_slate_retry"
                                    else err)
                    stop = True
                    break

                info["build_id_used_index"] = idx
                result = _an_evaluate_payload(
                    resp["payload"], window, attempt_utc, attempt_bj)
                results.append(result)
                attempt["an_games_total"] = result["an_games_total"]
                attempt["an_pairs"] = result["an_pairs"]
                attempt["matched"] = sorted(result["ticks"])
                attempt["missing"] = result["missing"]
                attempt["missing_retry"] = result["missing_retry"]
                info["an_games_total"] = result["an_games_total"]
                info["an_pairs"] = result["an_pairs"]

                have = set()
                for r in results:
                    have.update(r["ticks"])
                still_missing_retry = [
                    gid for gid in result["missing_retry"]
                    if gid not in have]
                if still_missing_retry and not slate_retry_used and \
                        info["json_requests"] < AN_MAX_JSON_REQUESTS:
                    slate_retry_used = True
                    info["slate_retry_used"] = True
                    sleep_fn(AN_SLATE_RETRY_DELAY_SECS)
                    kind = "json_slate_retry"
                    continue
                stop = True  # slate settled; no more buildIds
                break

        # Union ticks across successful attempts; later attempt wins
        # per game (fresher). Alarms/drops reflect the final union.
        ticks = {}
        ambiguous = set()
        for r in results:
            ticks.update(r["ticks"])
            ambiguous.update(r["ambiguous"])
        expected = [g["game_id"] for g in window
                    if (g["tipoff_bj"] - now_bj).total_seconds() > 0]
        dropped = []
        if results:
            dropped.extend(results[-1]["parse_dropped"])
        for gid in expected:
            if gid in ticks:
                continue
            if gid in ambiguous:
                alarms.append({"game_id": gid, "leg": "an_splits",
                               "reason": "ambiguous_an_match"})
            elif results:
                dropped.append("not_in_an:%s" % gid)
        info["dropped"] = dropped
        info["games_ok"] = len(ticks)
        if not ticks and terminal_err:
            info["err"] = terminal_err
        return ticks, info, alarms
    except Exception as e:  # noqa: BLE001 -- isolation: never propagate
        info["err"] = "leg_exception:%s" % str(e)[:100]
        return {}, info, alarms


# ---------------------------------------------------------------- total gate
def gate_dense_games(games_out, window_map):
    """Total gate for dense ticks (2026-12-03 audit).

    window_map: {game_id: (away, home, us_date_str)} from the ESPN
    window. For every game, each leg's teams must be this game's
    teams:
    - kalshi: keys must be a subset of {away, home}; a foreign team
      key drops the whole kalshi leg.
    - polymarket: prices keys must be exactly the two teams' short
      names (POLY_SHORT); anything else drops the whole leg.
    - espn: no team labels survive into the tick -- Guard 1 checked
      the odds object at fetch time and Guard 2 deduped identical
      moneylines across games just before this gate -- so there is
      nothing further to check here; the leg stands or falls on
      those two guards.
    A dropped leg is set to None and recorded in alarms; a game whose
    every leg ends up None is removed from games_out entirely and
    recorded as game_dropped. Mutates games_out in place.
    Returns the alarms list."""
    alarms = []
    for gid in list(games_out.keys()):
        away, home, _usd = window_map.get(gid, (None, None, None))
        if away is None:
            alarms.append({"game_id": gid, "leg": "game",
                           "reason": "game_not_in_window"})
            del games_out[gid]
            continue
        tick = (games_out[gid] or {}).get("dense_tick") or {}
        ea = tick.get("exchange_anchor") or {}
        k = ea.get("kalshi")
        if k is not None and not set(k.keys()) <= {away, home}:
            alarms.append({"game_id": gid, "leg": "kalshi",
                           "reason": "foreign_team_keys:%s" % sorted(k.keys())})
            ea["kalshi"] = None
        p = ea.get("polymarket")
        if p is not None:
            pr = (p or {}).get("prices") or {}
            want = {POLY_SHORT.get(away), POLY_SHORT.get(home)}
            if set(pr.keys()) != want:
                alarms.append({"game_id": gid, "leg": "polymarket",
                               "reason": "outcomes_not_teams:%s" % sorted(pr.keys())})
                ea["polymarket"] = None
        # AN splits tick (2026-12-11): teams must be this game's teams
        # and every market's percents must sum to 100; a failing tick
        # is dropped alone, never taking the dense legs with it.
        st = (games_out[gid] or {}).get("an_splits_tick")
        if st is not None:
            bad = None
            if st.get("away") != away or st.get("home") != home:
                bad = "team_mismatch:%s/%s" % (st.get("away"), st.get("home"))
            else:
                for mkt in AN_MARKETS:
                    sides = ((st.get("markets") or {}).get(mkt) or {})
                    if len(sides) != 2:
                        bad = "market_%s_not_2_sides" % mkt
                        break
                    try:
                        t_sum = sum(v["tickets_pct"] for v in sides.values())
                        m_sum = sum(v["money_pct"] for v in sides.values())
                    except Exception:  # noqa: BLE001
                        bad = "market_%s_bad_percents" % mkt
                        break
                    if t_sum != 100 or m_sum != 100:
                        bad = "market_%s_percent_sum_not_100" % mkt
                        break
            if bad:
                alarms.append({"game_id": gid, "leg": "an_splits",
                               "reason": bad})
                games_out[gid].pop("an_splits_tick", None)
                st = None
        legs_left = [ea.get("kalshi"), ea.get("polymarket"),
                     tick.get("odds_espn"), st]
        if all(v is None for v in legs_left):
            alarms.append({"game_id": gid, "leg": "game",
                           "reason": "all_legs_null_or_dropped"})
            del games_out[gid]
    return alarms


def gate_px_ticks(px_ticks, window_map):
    """Total gate for ProphetX rows (2026-12-03 audit).

    window_map: {game_id: (away, home, us_date_str)} -- for the px
    gate this is ALL pre-game ESPN games today+tomorrow (2026-12-06
    fix: the 24h dense window dropped genuine rows for games 24-26h
    out, e.g. PHX-HOU). A row is kept only if (gid, scheduled US
    date) matches a window game AND its moneyline away/home
    abbreviations equal the gid teams. A swapped sides derivation
    (seq fallback) produces the reversed gid, which matches no window
    game and is dropped here. Returns (kept_ticks, alarms)."""
    window_pairs = set()
    for gid, (away, home, usd) in window_map.items():
        try:
            _ds, pair = gid.split("-", 1)
            window_pairs.add((pair, usd))
        except Exception:  # noqa: BLE001
            continue
    kept, alarms = [], []
    for t in px_ticks or []:
        gid = t.get("gid") or ""
        sched = t.get("scheduled")
        try:
            sdt = datetime.fromisoformat((sched or "").replace("Z", "+00:00"))
            usd = str((sdt.astimezone(BJ) - timedelta(hours=13)).date())
        except Exception:  # noqa: BLE001
            alarms.append({"game_id": gid, "leg": "prophetx",
                           "reason": "bad_scheduled:%s" % (sched,)})
            continue
        ml = (t.get("moneyline") or {})
        ma = ((ml.get("away") or {}).get("abbr"))
        mh = ((ml.get("home") or {}).get("abbr"))
        try:
            a, h = gid.split("-")
        except Exception:  # noqa: BLE001
            a, h = None, None
        if (gid, usd) not in window_pairs:
            alarms.append({"game_id": gid, "leg": "prophetx",
                           "reason": "gid_date_not_in_window:%s" % usd})
            continue
        if ma != a or mh != h:
            alarms.append({"game_id": gid, "leg": "prophetx",
                           "reason": "moneyline_abbr_mismatch:%s/%s" % (ma, mh)})
            continue
        kept.append(t)
    return kept, alarms


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="backup_config.json")
    ap.add_argument("--repo-dir", default=".")
    ap.add_argument("--out", default="gap_snapshot.json")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    cfg = {}
    try:
        with open(args.config) as f:
            cfg = json.load(f)
    except Exception:  # noqa: BLE001
        cfg = {}
    stale_min = float(cfg.get("stale_minutes", 3))
    forced = bool(args.force or cfg.get("force_collect")
                  or os.environ.get("BACKUP_FORCE_COLLECT") == "true")
    enabled = cfg.get("enabled", True)

    now_utc = datetime.now(timezone.utc)
    now_bj = now_utc.astimezone(BJ)

    # kill switch: one flag disables collection instantly
    if not enabled:
        summary = {"decision": "disabled", "reason": "kill_switch_enabled_false",
                   "checked_at_bj": now_bj.isoformat()}
        with open("collect_summary.json", "w") as f:
            json.dump(summary, f, ensure_ascii=False)
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    # freshness gate: read the board's generated_at_bj
    age = None
    try:
        with open(os.path.join(args.repo_dir, "beta_latest.json")) as f:
            gen = json.load(f).get("generated_at_bj")
        if gen:
            age = (now_bj - datetime.fromisoformat(gen)).total_seconds() / 60.0
    except Exception:  # noqa: BLE001
        age = None

    if not forced and (age is None or (0 <= age < stale_min)):
        summary = {"decision": "skip", "reason": "board_fresh",
                   "board_age_min": age, "stale_minutes": stale_min,
                   "checked_at_bj": now_bj.isoformat()}
        with open("collect_summary.json", "w") as f:
            json.dump(summary, f, ensure_ascii=False)
        print(json.dumps(summary, ensure_ascii=False))
        return 0

    # board is stale (or forced): collect one snapshot of the 5 legs
    run_id = os.environ.get("GITHUB_RUN_ID") or ("local-%d" % int(time.time()))
    gap_start_bj = None
    try:
        with open(os.path.join(args.repo_dir, "beta_latest.json")) as f:
            gap_start_bj = json.load(f).get("generated_at_bj")
    except Exception:  # noqa: BLE001
        pass

    games, err, espn_team_mismatch = espn_games(now_bj)
    window = [g for g in games
              if g["status"] in ("pre", "")
              and timedelta(0) <= (g["tipoff_bj"] - now_bj) <= timedelta(hours=24)]
    legs = {"espn": {"games_in_window": len(window), "err": err,
                     "team_mismatch": espn_team_mismatch,
                     "dup_dropped": []},
            "kalshi": {"games_ok": 0, "err": None},
            "polymarket": {"games_ok": 0, "err": None},
            "prophetx": {"ticks": 0, "err": None},
            "an_splits": {"games_ok": 0, "err": None}}

    games_out = {}
    for g in window:
        gid = g["game_id"]
        k, k_err = kalshi_anchor(g)
        p, p_err = poly_anchor(g)
        espn_odds = espn_close_odds(g)
        if k is not None:
            legs["kalshi"]["games_ok"] += 1
        elif k_err:
            legs["kalshi"]["err"] = k_err
        if p is not None:
            legs["polymarket"]["games_ok"] += 1
        elif p_err:
            legs["polymarket"]["err"] = p_err
        tick = {
            "tick_id": "dense-%s-%s" % (gid, now_bj.strftime("%Y%m%dT%H%M%S")),
            "observed_at": now_utc.isoformat().replace("+00:00", "Z"),
            "observed_at_bj": now_bj.isoformat(),
            "minutes_to_tipoff": round(
                (g["tipoff_bj"] - now_bj).total_seconds() / 60.0, 1),
            "interval_min": 5,
            "source": "backup",
            "exchange_anchor": {"kalshi": k, "polymarket": p},
            "odds_action_network": None,
            "odds_an_web": None,
            "odds_espn": ({"status": "ok", "moneyline": espn_odds,
                           "provider": espn_odds["provider"]}
                          if espn_odds else None),
            "odds_oddsportal": None,
            "odds_api": None,
            "betfair": None,
        }
        games_out[gid] = {"dense_tick": tick}

    # Guard 2 (2026-12-03 cross-game incident): two different games in
    # one run must never share an identical ESPN moneyline. Identical
    # (away, home) decimals across games means one game's line was
    # copied into another (ESPN returned a misaligned odds object).
    # Drop the ESPN leg for every game sharing the duplicated value and
    # record it; the next run (1 min later) re-collects. Dropping a leg
    # is safe; writing a wrong line is not.
    espn_dup_details = {}
    legs["espn"]["dup_dropped"] = drop_dup_espn_legs(
        games_out, details=espn_dup_details)

    # Total gate (2026-12-03 audit): before anything is written, every
    # leg of every tick must name this game's teams. A failing leg is
    # dropped (None), a game with no legs left is dropped whole, and
    # every drop is recorded in gate_alarms, which the local merge job
    # surfaces to the alarm channel (one wake per hour at most).
    window_map = {g["game_id"]: (g["away"], g["home"], str(g["us_date"]))
                  for g in window}
    # ProphetX window (2026-12-06 gate false-alarm fix): ProphetX
    # fetches a 26h horizon but the dense window is 24h, so a game
    # 24-26h out had its genuine ProphetX rows dropped by
    # gate_px_ticks (gid_date_not_in_window) -- PHX-HOU 2026-12-06
    # 03:41, 12 rows, plus 6 more on 12-05 (BOS-DET 1, MEM-POR 5).
    # The px gate's scope is "a real pre-game game on ESPN's
    # today+tomorrow boards", not "inside the 24h dense window":
    # build its map from ALL pre-game ESPN games (no tipoff filter).
    # Dense collection stays 24h; do not widen it to 26h (would
    # collect dense 2h early and change backfill semantics), and do
    # not shrink the ProphetX horizon to 24h (would lose coverage).
    px_window_map = {g["game_id"]: (g["away"], g["home"], str(g["us_date"]))
                     for g in games
                     if g["status"] in ("pre", "")}
    gate_alarms = []
    for gid in legs["espn"]["dup_dropped"]:
        alarm = {"game_id": gid, "leg": "espn",
                 "reason": "dup_moneyline"}
        # 2026-12-13: carry the dropped pair + partner game(s) so the
        # merge side can tell a genuine same-line coincidence (both
        # games really -142, corroborated by AN spread + exchange
        # price) from a true cross-game copy, and so the alarm is
        # diagnosable without re-fetching ESPN.
        det = espn_dup_details.get(gid) or {}
        if det.get("moneyline"):
            alarm["moneyline"] = det["moneyline"]
        if det.get("dup_with"):
            alarm["dup_with"] = det["dup_with"]
        gate_alarms.append(alarm)
    for gid in espn_team_mismatch:
        gate_alarms.append({"game_id": gid, "leg": "espn",
                            "reason": "team_mismatch"})

    # ProphetX is fetched before the AN leg so AN's bounded recovery
    # delay (slate-retry wait) can never delay any other leg's
    # fetch; it can only delay the snapshot write by its hard cap.
    px_ticks, px_info = prophetx_ticks(now_utc, now_bj)
    px_ticks, px_alarms = gate_px_ticks(px_ticks, px_window_map)
    gate_alarms += px_alarms
    legs["prophetx"] = {"ticks": len(px_ticks), "err": px_info.get("err"),
                        "tick_err": px_info.get("tick_err"),
                        "gate_dropped": len(px_alarms)}

    # AN splits leg (2026-12-11): runs after every other leg is
    # fetched, before the total gate, so the gate validates its
    # ticks too. Fully failure-isolated (an_splits_leg never
    # raises); leg-level switch backup_config.json
    # "an_splits_enabled": false disables only this leg. The global
    # kill switch already exited above, before any fetch. Unknown
    # config keys (e.g. the removed an_splits_fallback_enabled) are
    # ignored.
    if cfg.get("an_splits_enabled", True):
        an_ticks, an_info, an_alarms = an_splits_leg(
            args.repo_dir, window, now_utc, now_bj)
        legs["an_splits"] = an_info
        gate_alarms += an_alarms
        for gid, tick in an_ticks.items():
            if gid in games_out:
                games_out[gid]["an_splits_tick"] = tick
    else:
        legs["an_splits"] = {"games_ok": 0, "err": "leg_disabled_by_config"}

    gate_alarms += gate_dense_games(games_out, window_map)

    snapshot = {
        "schema": "nba-backup-gap-snapshot/2",
        "run_id": str(run_id),
        "collected_at_utc": now_utc.isoformat().replace("+00:00", "Z"),
        "collected_at_bj": now_bj.isoformat(),
        "gap_start_bj": gap_start_bj,
        "board_age_min_at_collect": age,
        "forced": forced,
        "legs": legs,
        "gate_alarms": gate_alarms,
        "games": games_out,
        "prophetx_ticks": px_ticks,
    }
    if not args.dry_run:
        with open(args.out, "w") as f:
            json.dump(snapshot, f, ensure_ascii=False)
    summary = {"decision": "collect",
               "run_id": str(run_id),
               "board_age_min": age, "forced": forced,
               "games": len(games_out),
               "prophetx_ticks": len(px_ticks),
               "gate_alarms": len(gate_alarms),
               "gate_alarm_games": sorted({a.get("game_id") for a in gate_alarms}),
               "legs": {k: (v.get("games_ok", v.get("ticks",
                                                   v.get("games_in_window"))))
                        for k, v in legs.items()},
               "snapshot_bytes": (os.path.getsize(args.out)
                                  if not args.dry_run and os.path.exists(args.out)
                                  else None)}
    with open("collect_summary.json", "w") as f:
        json.dump(summary, f, ensure_ascii=False)
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
