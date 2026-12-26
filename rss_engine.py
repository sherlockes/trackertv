"""
rss_engine.py - APScheduler RSS Poller, Regex Engine, Telegram Dispatcher & Plex Missing Episode Matcher for TrackerTV.
Matches the original RSS Tracker Telegram behavior while maintaining TrackerTV features.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from html.parser import HTMLParser
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

import feedparser
import httpx
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger

from sqlalchemy import func
from translations import normalize_lang, translate
from models import (
    CatalogItem,
    DismissedMissingAlert,
    Feed,
    GlobalConfig,
    HistoricoEnlace,
    HistoricoSerie,
    MissingAlert,
    RegistrationSite,
    SentItem,
    SessionLocal,
)

logger = logging.getLogger("trackertv.rss_engine")

scheduler = BackgroundScheduler()


def start_scheduler() -> None:
    """Initialize APScheduler and schedule recurring jobs."""
    if not scheduler.running:
        scheduler.start()
    _schedule_all_jobs()


def stop_scheduler() -> None:
    if scheduler.running:
        scheduler.shutdown(wait=False)


def _get_global_config(db) -> Dict[str, str]:
    rows = db.query(GlobalConfig).all()
    return {r.key: r.value or "" for r in rows}


def _config_lang(cfg: Dict[str, str]) -> str:
    return normalize_lang(cfg.get("language") or cfg.get("lang") or "es")


def _schedule_all_jobs() -> None:
    """Schedule the global RSS polling job and historical sync job."""
    db = SessionLocal()
    try:
        cfg = _get_global_config(db)
        try:
            interval_mins = int(cfg.get("check_interval", "60"))
        except ValueError:
            interval_mins = 60
    finally:
        db.close()

    jid = "poll_all_feeds"
    if scheduler.get_job(jid):
        scheduler.remove_job(jid)

    scheduler.add_job(
        func=run_all_feeds_job,
        trigger=IntervalTrigger(minutes=interval_mins),
        id=jid,
        name="Poll all RSS feeds",
        replace_existing=True,
        misfire_grace_time=60,
    )
    logger.info("Scheduled global poll job every %d min", interval_mins)

    # Schedule history sync job every 30 mins
    sync_jid = "sync_history_job"
    if scheduler.get_job(sync_jid):
        scheduler.remove_job(sync_jid)

    scheduler.add_job(
        func=sync_historical_db_job,
        trigger=IntervalTrigger(minutes=30),
        id=sync_jid,
        name="Sync active items to historical DB",
        replace_existing=True,
        misfire_grace_time=120,
    )
    logger.info("Scheduled historical DB sync job every 30 min")

    # Schedule missing episodes scan job
    missing_jid = "scan_missing_episodes_job"
    if scheduler.get_job(missing_jid):
        scheduler.remove_job(missing_jid)

    db = SessionLocal()
    try:
        cfg = _get_global_config(db)
        scan_time_str = cfg.get("missing_scan_time", "09:00").strip()
        try:
            parts = scan_time_str.split(":")
            scan_hour = int(parts[0])
            scan_minute = int(parts[1]) if len(parts) > 1 else 0
        except (ValueError, TypeError, IndexError):
            scan_hour, scan_minute = 9, 0
    finally:
        db.close()

    scheduler.add_job(
        func=scan_missing_episodes_job,
        trigger=CronTrigger(hour=scan_hour, minute=scan_minute),
        id=missing_jid,
        name="Scan missing episodes for catalog series",
        replace_existing=True,
        misfire_grace_time=3600,
    )
    logger.info("Scheduled missing episodes scan job daily at %02d:%02d", scan_hour, scan_minute)

    # Schedule Plex catalog sync job
    plex_jid = "sync_plex_catalog_job"
    if scheduler.get_job(plex_jid):
        scheduler.remove_job(plex_jid)

    db = SessionLocal()
    try:
        cfg = _get_global_config(db)
        try:
            plex_sync_mins = int(cfg.get("plex_sync_interval", "60"))
        except ValueError:
            plex_sync_mins = 60
    finally:
        db.close()

    scheduler.add_job(
        func=sync_plex_catalog_job,
        trigger=IntervalTrigger(minutes=plex_sync_mins),
        id=plex_jid,
        name="Sync Plex Catalog",
        replace_existing=True,
        misfire_grace_time=300,
    )
    logger.info("Scheduled Plex catalog sync job every %d min", plex_sync_mins)

    # Schedule registration-opening watch (change from each site's usual page).
    # First run shortly after (re)scheduling so a change that happened while
    # the app was down is caught without waiting a full interval.
    reg_jid = "check_registration_sites_job"
    if scheduler.get_job(reg_jid):
        scheduler.remove_job(reg_jid)

    db = SessionLocal()
    try:
        cfg = _get_global_config(db)
        try:
            reg_mins = int(cfg.get("registration_check_interval", "30"))
        except ValueError:
            reg_mins = 30
        reg_mins = max(5, min(reg_mins, 10080))
    finally:
        db.close()

    scheduler.add_job(
        func=check_registration_sites_job,
        trigger=IntervalTrigger(minutes=reg_mins),
        id=reg_jid,
        name="Check registration sites for changes",
        replace_existing=True,
        misfire_grace_time=300,
        max_instances=1,
        coalesce=True,
        next_run_time=datetime.now() + timedelta(minutes=1),
    )
    logger.info("Scheduled registration sites check every %d min", reg_mins)


def sync_plex_catalog_job() -> None:
    """Scheduled job to sync Plex catalog (via API or CSV based on config)."""
    try:
        from plex_indexer import sync_plex_catalog, background_resolve_all_metadata
        cnt = sync_plex_catalog()
        background_resolve_all_metadata()
        logger.info("Scheduled Plex catalog sync completed: %d items", cnt)
    except Exception as exc:
        logger.error("Error in scheduled Plex catalog sync: %s", exc)


def reschedule_all_feeds() -> None:
    _schedule_all_jobs()


# --------------------------------------------------------------------------- #
# Telegram API & Helpers                                                      #
# --------------------------------------------------------------------------- #

def _send_telegram(token: str, chat_id: str, message: str, disable_notification: bool = False) -> None:
    """Send a Markdown message via the Telegram Bot API."""
    if not token or not chat_id:
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message,
        "parse_mode": "Markdown",
        "disable_web_page_preview": False,
        "disable_notification": disable_notification,
    }
    with httpx.Client(timeout=15.0) as client:
        resp = client.post(url, json=payload)
        if resp.status_code != 200:
            logger.error("Telegram API error (%d): %s", resp.status_code, resp.text)
        resp.raise_for_status()


def send_telegram_message(token: str, chat_id: str, text: str, disable_notification: bool = False) -> bool:
    """Sends a Telegram Markdown formatted message using httpx. Returns True on success."""
    try:
        _send_telegram(token, chat_id, text, disable_notification=disable_notification)
        return True
    except Exception as e:
        logger.error("Failed to send Telegram message: %s", e)
        return False


def _is_silent_hour(start: str, end: str) -> bool:
    """Check if the current local time is within the silent hour range (e.g. '23:00' to '08:00')."""
    if not start or not end:
        return False
    try:
        from datetime import datetime, time
        now_time = datetime.now().time()
        sh, sm = map(int, start.split(":"))
        eh, em = map(int, end.split(":"))
        start_time = time(sh, sm)
        end_time = time(eh, em)
        if start_time <= end_time:
            return start_time <= now_time <= end_time
        else:
            return now_time >= start_time or now_time <= end_time
    except Exception:
        return False


def _send_telegram_alert(token: str, chat_id: str, feed_name: str, error: str, lang: str = "es") -> None:
    """Send a plain-text error alert to Telegram."""
    if not token or not chat_id:
        return
    msg = f"⚠️ *{translate(lang, 'telegram.error_title')}* — `{feed_name}`\n\n{error}"
    try:
        _send_telegram(token, chat_id, msg)
    except Exception as exc:
        logger.error("Failed to send Telegram alert: %s", exc)


def _send_grouped_telegram_messages(token: str, chat_id: str, msg_texts: list[str], max_items: int, is_silent: bool, header_title: Optional[str] = None, lang: str = "es") -> None:
    """Group messages into batches respecting max_items AND Telegram 4096 char limit."""
    if not token or not chat_id or not msg_texts:
        return

    if header_title is None:
        header_title = translate(lang, "telegram.new_rss_items")
    header_prefix = f"🔔 *{header_title}*\n\n"
    current_chunk = []
    current_length = 0

    for msg in msg_texts:
        msg_len = len(msg) + 1  # +1 for newline
        if current_chunk and (len(current_chunk) >= max_items or (current_length + msg_len + len(header_prefix)) > 3900):
            combined_msg = header_prefix + "\n".join(current_chunk)
            try:
                _send_telegram(token, chat_id, combined_msg, disable_notification=is_silent)
            except Exception as exc:
                logger.error("Failed to send combined Telegram message: %s", exc)
            current_chunk = []
            current_length = 0

        current_chunk.append(msg)
        current_length += msg_len

    if current_chunk:
        combined_msg = header_prefix + "\n".join(current_chunk)
        try:
            _send_telegram(token, chat_id, combined_msg, disable_notification=is_silent)
        except Exception as exc:
            logger.error("Failed to send combined Telegram message: %s", exc)


# --------------------------------------------------------------------------- #
# Registration-opening watch: change from each site's usual page              #
# --------------------------------------------------------------------------- #
#
# We do not know what a site shows when registration opens, so any confirmed
# change from the usual page is treated as a possible opening. The page is
# normalised before hashing (visible text, link/form structure; scripts,
# styles, numbers, dates and long tokens removed) so counters and CSRF
# tokens do not trigger alerts, and a change must repeat on a second fetch
# seconds later before it is notified, which filters rotating content.

_REGISTRATION_CONFIRM_DELAY_SECONDS = 5
_REGISTRATION_MAX_BYTES = 2 * 1024 * 1024


class _VisiblePageParser(HTMLParser):
    """Collect visible text plus link/form structure from an HTML page."""

    _SKIP_TAGS = {"script", "style", "noscript", "template", "svg", "iframe"}

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._skip_depth = 0
        self.text_chunks: List[str] = []
        self.structure: List[str] = []

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth:
            return
        attr = dict(attrs)
        if tag == "a" and attr.get("href"):
            path = urlparse(attr["href"]).path
            if path and path != "/":
                self.structure.append(f"link:{path}")
        elif tag == "form":
            action = urlparse(attr.get("action") or "").path
            self.structure.append(f"form:{action}")
        elif tag in ("input", "button", "select", "textarea"):
            # Field type only, not its name: anti-bot honeypot fields get a
            # random name on every request, while a registration form still
            # shows up as extra email/password/checkbox fields.
            self.structure.append(f"{tag}:{attr.get('type') or tag}")

    def handle_endtag(self, tag):
        if tag in self._SKIP_TAGS and self._skip_depth:
            self._skip_depth -= 1

    def handle_data(self, data):
        if self._skip_depth:
            return
        chunk = " ".join(data.split())
        if chunk:
            self.text_chunks.append(chunk)


def _normalise_chunk(text: str) -> str:
    text = text.lower()
    # Long hex/base64-looking tokens (CSRF, session ids) change per request.
    text = re.sub(r"[a-z0-9_\-]{24,}", "<token>", text)
    # Numbers cover counters, dates, times and user/torrent totals.
    text = re.sub(r"\d+(?:[.,:/\-]\d+)*", "#", text)
    return text


def normalize_registration_page(html_text: str, final_url: str, ignore_patterns: Optional[str]) -> str:
    """Return the stable, hashable representation of a page."""
    parser = _VisiblePageParser()
    try:
        parser.feed(html_text or "")
    except Exception:
        pass

    chunks: List[str] = []
    for chunk in parser.text_chunks:
        normalised = _normalise_chunk(chunk)
        if normalised and (not chunks or chunks[-1] != normalised):
            chunks.append(normalised)
    body = "\n".join(chunks)

    if not body:
        # Non-HTML or script-only page: fall back to the raw text, cleaned
        # the same way, so a change is still detectable.
        body = _normalise_chunk(re.sub(r"<[^>]+>", " ", html_text or ""))
        body = "\n".join(line.strip() for line in body.splitlines() if line.strip())

    for line in (ignore_patterns or "").splitlines():
        pattern = line.strip()
        if not pattern:
            continue
        try:
            body = re.sub(pattern, "", body, flags=re.IGNORECASE)
        except re.error:
            logger.warning("Ignoring invalid registration ignore-pattern: %r", pattern)

    structure = "\n".join(_normalise_chunk(item) for item in parser.structure)
    parsed = urlparse(final_url or "")
    location = f"{parsed.netloc}{parsed.path}"
    return f"{location}\n{body}\n--structure--\n{structure}"


def _fetch_registration_hash(site: RegistrationSite) -> str:
    """Download the site's page and return the hash of its normalised form."""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,*/*;q=0.8",
        "Accept-Language": "es,en;q=0.8",
    }
    # trust_env=False: fetch the watched page directly, ignoring any proxy
    # variables in the container environment.
    with httpx.Client(timeout=20.0, follow_redirects=True, headers=headers, trust_env=False) as client:
        with client.stream("GET", site.url) as resp:
            if resp.status_code >= 400:
                raise ValueError(f"HTTP {resp.status_code}")
            final_url = str(resp.url)
            encoding = resp.encoding or "utf-8"
            raw = b""
            for part in resp.iter_bytes():
                raw += part
                if len(raw) >= _REGISTRATION_MAX_BYTES:
                    raw = raw[:_REGISTRATION_MAX_BYTES]
                    break
    html_text = raw.decode(encoding, errors="replace")
    normalised = normalize_registration_page(html_text, final_url, site.ignore_patterns)
    return hashlib.sha256(normalised.encode("utf-8")).hexdigest()


def _escape_telegram_markdown(text: str) -> str:
    return re.sub(r"([_*`\[])", r"\\\1", text or "")


def check_registration_site(site_id: int, force_baseline: bool = False) -> Dict:
    """Check one watched site; alert via Telegram on a confirmed change.

    Returns a small result dict for the API/UI. The first successful check
    (or a forced reset) stores the baseline without alerting.
    """
    db = SessionLocal()
    try:
        site = db.get(RegistrationSite, site_id)
        if not site:
            return {"status": "error", "error": "not_found"}
        cfg = _get_global_config(db)
        lang = _config_lang(cfg)
        site.last_checked_at = datetime.now()

        try:
            page_hash = _fetch_registration_hash(site)
        except Exception as exc:
            site.status = "error"
            site.last_error = str(exc)[:300]
            db.commit()
            logger.warning("Registration check failed for %s: %s", site.name, exc)
            return {"status": "error", "error": site.last_error, "changed": False}

        site.last_hash = page_hash

        if force_baseline or not site.baseline_hash:
            site.baseline_hash = page_hash
            site.status = "unchanged"
            site.last_error = None
            db.commit()
            logger.info("Registration baseline stored for %s", site.name)
            return {"status": "unchanged", "changed": False, "baseline_set": True}

        if page_hash == site.baseline_hash:
            site.status = "unchanged"
            site.last_error = None
            db.commit()
            return {"status": "unchanged", "changed": False}

        # Page differs from the usual one: confirm with a second fetch so
        # rotating/transient content does not raise a false alarm.
        time.sleep(_REGISTRATION_CONFIRM_DELAY_SECONDS)
        try:
            confirm_hash = _fetch_registration_hash(site)
        except Exception as exc:
            site.status = "error"
            site.last_error = str(exc)[:300]
            db.commit()
            return {"status": "error", "error": site.last_error, "changed": False}

        site.last_checked_at = datetime.now()
        site.last_hash = confirm_hash
        if confirm_hash == site.baseline_hash:
            site.status = "unchanged"
            site.last_error = None
            db.commit()
            return {"status": "unchanged", "changed": False}
        if confirm_hash != page_hash:
            site.status = "unstable"
            site.last_error = translate(lang, "registration.unstable_error")
            db.commit()
            logger.warning("Registration page unstable (changes every fetch): %s", site.name)
            return {"status": "unstable", "changed": False, "error": site.last_error}

        # Confirmed change from the usual page: possible registration opening.
        site.status = "changed"
        site.last_changed_at = datetime.now()
        token = (cfg.get("telegram_token") or "").strip()
        chat_id = (cfg.get("registration_chat_id") or "").strip() or (cfg.get("chat_id") or "").strip()
        notified = False
        if token and chat_id:
            message = translate(
                lang,
                "registration.alert_message",
                name=_escape_telegram_markdown(site.name),
                url=_escape_telegram_markdown(site.url),
            )
            alert_in_silent = (cfg.get("registration_alert_in_silent_mode") or "true").strip().lower() == "true"
            disable_notification = (
                _is_silent_hour(cfg.get("silent_mode_start", ""), cfg.get("silent_mode_end", ""))
                and not alert_in_silent
            )
            notified = send_telegram_message(token, chat_id, message, disable_notification=disable_notification)
            if not notified:
                # Keep the old baseline so the alert is retried next check.
                site.last_error = translate(lang, "backend.telegram_api_error")
                db.commit()
                logger.error("Registration change at %s but Telegram alert failed", site.name)
                return {"status": "changed", "changed": True, "notified": False, "error": site.last_error}
        else:
            site.last_error = translate(lang, "backend.telegram_missing_credentials")
            logger.warning("Registration change at %s but Telegram is not configured", site.name)

        site.baseline_hash = confirm_hash
        if notified:
            site.last_error = None
        db.commit()
        logger.info("Registration page changed: %s (notified=%s)", site.name, notified)
        return {"status": "changed", "changed": True, "notified": notified}
    finally:
        db.close()


def check_registration_sites_job() -> None:
    """Scheduled job: check every enabled registration site."""
    db = SessionLocal()
    try:
        site_ids = [row.id for row in db.query(RegistrationSite).filter(RegistrationSite.enabled == True).all()]  # noqa: E712
    finally:
        db.close()
    for site_id in site_ids:
        try:
            check_registration_site(site_id)
        except Exception as exc:
            logger.error("Registration check error for site %s: %s", site_id, exc)


def _mark_success(db, feed: Feed) -> None:
    feed.last_run = datetime.now()
    feed.consecutive_errors = 0
    feed.last_error = None
    db.commit()


def _handle_feed_error(db, feed: Feed, token: str, chat_id: str, error: str, send_alert: bool = True) -> None:
    feed.last_run = datetime.now()
    feed.last_error = error
    feed.consecutive_errors = (feed.consecutive_errors or 0) + 1
    db.commit()
    logger.error("Feed '%s' error (consecutive=%d): %s", feed.name, feed.consecutive_errors, error)
    if send_alert and feed.consecutive_errors >= 3:
        _send_telegram_alert(token, chat_id, feed.name, error, lang=_config_lang(_get_global_config(db)))


# --------------------------------------------------------------------------- #
# Transformation & Message Formatting Helpers                                  #
# --------------------------------------------------------------------------- #

def _clean_title(title: str, pattern: Optional[str]) -> str:
    """Remove the matched portion from the title."""
    if not pattern:
        return title.strip()
    try:
        return re.sub(pattern, "", title, flags=re.IGNORECASE).strip()
    except re.error as exc:
        logger.warning("title_regex_clean compile error: %s", exc)
        return title.strip()


def _transform_title(title: str, pattern: Optional[str], replacement: Optional[str]) -> str:
    """Replace pattern with replacement in the title (e.g. swap characters)."""
    if not pattern:
        return title
    try:
        return re.sub(pattern, replacement or "", title).strip()
    except re.error as exc:
        logger.warning("title_transform_regex compile error: %s", exc)
        return title


def _extract_size(entry: dict, pattern: Optional[str]) -> str:
    """Extract file size string from entry content / description."""
    if not pattern:
        return ""

    content = ""
    for field in ("content", "summary", "description"):
        val = entry.get(field)
        if isinstance(val, list) and val:
            content = val[0].get("value", "")
        elif isinstance(val, str):
            content = val
        if content:
            break

    if not content:
        return ""

    try:
        match = re.search(pattern, content, flags=re.IGNORECASE | re.DOTALL)
        return match.group(1).strip() if match else ""
    except re.error as exc:
        logger.warning("size_regex_extract compile error: %s", exc)
        return ""


def _get_final_link(entry: dict, feed: Feed) -> str:
    """Determines final URL for the item factoring in custom prefix, GUID or standard link and transforms."""
    base_link = ""
    if feed.link_use_guid:
        val = entry.get("id") or entry.get("guid")
        if val:
            prefix = (feed.link_guid_prefix or "").strip()
            base_link = prefix + str(val).strip()
    if not base_link:
        base_link = entry.get("link") or ""
    if not base_link:
        base_link = entry.get("title", "sin-enlace")
    return _transform_link(base_link, feed.link_transform_regex, feed.link_transform_replace)


def _transform_link(link: str, pattern: Optional[str], replacement: Optional[str]) -> str:
    """Transform a download link into a tracker page link."""
    if not pattern or not replacement:
        return link
    try:
        return re.sub(pattern, replacement, link)
    except re.error as exc:
        logger.warning("link_transform_regex compile error: %s", exc)
        return link


def _build_message(entry: dict, feed: Feed, lang: str = "es") -> str:
    """Build the Telegram Markdown message for a single RSS entry (exact rsstracker format)."""
    title = _clean_title(entry.get("title", translate(lang, "common.no_title")), feed.title_regex_clean)
    title = _transform_title(title, feed.title_transform_regex, feed.title_transform_replace)
    size = _extract_size(entry, feed.size_regex_extract)
    link = _get_final_link(entry, feed)

    display = f"{title} ({size})" if size else title
    display = display.replace("[", "(").replace("]", ")")
    return f"[{display}]({link})"


def _parse_published(entry: dict) -> Optional[datetime]:
    """Extract publish datetime from an entry (returns UTC-aware or None)."""
    import time as _time
    struct = entry.get("published_parsed") or entry.get("updated_parsed")
    if struct:
        ts = _time.mktime(struct)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    return None


def test_regex(pattern: str, replacement: Optional[str], text: str, mode: str = "clean", lang: str = "es") -> Dict[str, Optional[str]]:
    """Test a regex pattern against sample text."""
    try:
        compiled = re.compile(pattern, re.IGNORECASE | re.DOTALL)
    except re.error as exc:
        return {"result": "", "error": translate(lang, "backend.regex_compile_error", error=exc)}

    try:
        if mode == "clean":
            result = re.sub(compiled, replacement or "", text).strip()
        elif mode == "extract":
            m = compiled.search(text)
            result = m.group(1).strip() if m and m.lastindex else (m.group(0) if m else "")
        elif mode == "transform":
            result = re.sub(compiled, replacement or "", text)
        else:
            result = ""
        return {"result": result, "error": None}
    except Exception as exc:
        return {"result": "", "error": str(exc)}


# --------------------------------------------------------------------------- #
# Plex Catalog & Series Helpers                                               #
# --------------------------------------------------------------------------- #

INVALID_EPISODE_NUMBERS = (264, 265, 266, 720, 1080, 2160, 1440, 480, 576, 540, 360)


def parse_season_episode(text: str) -> Tuple[Optional[str], Optional[int], Optional[int]]:
    """Extracts Series Name, Season and Episode from dirty torrent titles."""
    if not text:
        return None, None, None

    m = re.search(r'(?i)(.*?)[.\s_-]+S(\d{1,3})E(\d{1,3})\b', text)
    if m:
        series_raw = m.group(1)
        season = int(m.group(2))
        episode = int(m.group(3))
        if episode in INVALID_EPISODE_NUMBERS or episode >= 150:
            episode = None
        series_clean = re.sub(r'[._-]', ' ', series_raw).strip()
        series_clean = re.sub(r'\s+', ' ', series_clean)
        series_clean = _clean_on_the_fly_name(series_clean)
        return series_clean, season, episode

    m2 = re.search(r'(?i)(.*?)[.\s_-]+(\d{1,2})x(\d{1,3})\b', text)
    if m2:
        series_raw = m2.group(1)
        season = int(m2.group(2))
        episode = int(m2.group(3))
        if episode in INVALID_EPISODE_NUMBERS or episode >= 150:
            episode = None
        series_clean = re.sub(r'[._-]', ' ', series_raw).strip()
        series_clean = re.sub(r'\s+', ' ', series_clean)
        series_clean = _clean_on_the_fly_name(series_clean)
        return series_clean, season, episode

    return None, None, None


def parse_dirty_title_on_the_fly(title: str) -> Dict:
    """Analiza provisionalmente un título sucio usando expresiones regulares."""
    if not title:
        return {"serie_limpia": "Sin título", "temporada": None, "episodio": None, "texto_original": ""}

    se_explicit = re.search(r'(?i)s(\d+)\s*e\s*(\d+)', title)
    if se_explicit:
        try:
            season = int(se_explicit.group(1))
            episode = int(se_explicit.group(2))
            if episode in INVALID_EPISODE_NUMBERS or episode >= 150:
                episode = None
        except (ValueError, TypeError):
            season, episode = None, None
        name_part = title[:se_explicit.start()]
        return {
            "serie_limpia": _clean_on_the_fly_name(name_part),
            "temporada": season,
            "episodio": episode,
            "texto_original": title,
        }

    x_match = re.search(r'(?i)\b(\d+)\s*x\s*(\d+)\b', title)
    if x_match:
        try:
            season = int(x_match.group(1))
            episode = int(x_match.group(2))
            if episode in INVALID_EPISODE_NUMBERS or episode >= 150:
                episode = None
        except (ValueError, TypeError):
            season, episode = None, None
        name_part = title[:x_match.start()]
        if season not in (1920, 1280, 2560, 3840):
            return {
                "serie_limpia": _clean_on_the_fly_name(name_part),
                "temporada": season,
                "episodio": episode,
                "texto_original": title,
            }

    se_implicit = re.search(r'(?i)s(\d+)\s*[\.\-\_ ]\s*(\d+)\b', title)
    if se_implicit:
        try:
            season = int(se_implicit.group(1))
            episode = int(se_implicit.group(2))
        except (ValueError, TypeError):
            season, episode = None, None

        if episode in INVALID_EPISODE_NUMBERS or (episode is not None and episode >= 150):
            episode = None

        if season is not None:
            name_part = title[:se_implicit.start()]
            return {
                "serie_limpia": _clean_on_the_fly_name(name_part),
                "temporada": season,
                "episodio": episode,
                "texto_original": title,
            }

    temp_completa = re.search(r'(?i)temporada\s*(\d+)\s*completa', title)
    if temp_completa:
        try:
            season = int(temp_completa.group(1))
        except (ValueError, TypeError):
            season = None
        name_part = title[:temp_completa.start()]
        return {
            "serie_limpia": _clean_on_the_fly_name(name_part),
            "temporada": season,
            "episodio": None,
            "texto_original": title,
        }

    temp_match = re.search(r'(?i)temporada\s*(\d+)', title)
    if temp_match:
        try:
            season = int(temp_match.group(1))
        except (ValueError, TypeError):
            season = None
        name_part = title[:temp_match.start()]
        rest = title[temp_match.end():]
        ep_match = re.search(r'(?i)(?:capitulo|episodio|ep|c)\s*(\d+)', rest)
        episode = None
        if ep_match:
            try:
                episode = int(ep_match.group(1))
                if episode in INVALID_EPISODE_NUMBERS or episode >= 150:
                    episode = None
            except (ValueError, TypeError):
                pass
        return {
            "serie_limpia": _clean_on_the_fly_name(name_part),
            "temporada": season,
            "episodio": episode,
            "texto_original": title,
        }

    s_only_match = re.search(r'(?i)\bs(\d+)\b', title)
    if s_only_match:
        try:
            season = int(s_only_match.group(1))
        except (ValueError, TypeError):
            season = None
        name_part = title[:s_only_match.start()]
        return {
            "serie_limpia": _clean_on_the_fly_name(name_part),
            "temporada": season,
            "episodio": None,
            "texto_original": title,
        }

    return {
        "serie_limpia": _clean_on_the_fly_name(title),
        "temporada": None,
        "episodio": None,
        "texto_original": title,
    }


def _clean_on_the_fly_name(name: str) -> str:
    name = re.sub(r'\[[^\]]*\]', '', name)
    name = re.sub(r'\([^\)]*\)', '', name)
    name = re.sub(r'[\.\_\/\-\+]', ' ', name)
    name = re.sub(r'(?i)\b(?:1080p|720p|2160p|4k|uhd|hdtv|x264|h264|x265|h265|hevc|265|264|266|dual|ac3|bluray|rip|webrip|web-dl|xvid|multisub|complete|completa)\b', '', name)
    name = re.sub(r'\s+', ' ', name).strip()
    name_without_year = re.sub(r'\b(19\d\d|20\d\d)\b', '', name).strip()
    if name_without_year:
        name = name_without_year
    name = re.sub(r'\s+', ' ', name).strip()
    return name or "Sin título"


def normalize_title(t: str) -> str:
    if not t:
        return ""
    t = t.lower()
    t = re.sub(r'\(.*?\)', '', t)
    t = re.sub(r'\[.*?\]', '', t)
    t = re.sub(r'[^a-z0-9]', '', t)
    return t


def check_if_missing_in_plex(db, series_name: str, season: int, episode: Optional[int]) -> Tuple[bool, Optional[str]]:
    """Checks if a show is tracked in Plex catalog and if (season, episode) is missing."""
    if not series_name or season is None:
        return False, None

    norm_search = normalize_title(series_name)
    if len(norm_search) < 2:
        return False, None

    catalog_series = [
        r[0] for r in db.query(CatalogItem.titulo_serie_pelicula)
        .filter(CatalogItem.tipo == 'episodio')
        .distinct().all()
    ]

    matched_series = None
    for s_title in catalog_series:
        norm_cat = normalize_title(s_title)
        if norm_search in norm_cat or norm_cat in norm_search:
            matched_series = s_title
            break

    if not matched_series:
        return False, None

    # Full season check (episode is None or 0)
    if episode is None or episode == 0:
        downloaded_season_eps = db.query(CatalogItem).filter(
            CatalogItem.titulo_serie_pelicula == matched_series,
            CatalogItem.temporada == season,
            CatalogItem.episodio.isnot(None),
            CatalogItem.episodio > 0
        ).count()

        if downloaded_season_eps == 0:
            return True, matched_series
        return False, matched_series

    # Single episode check
    existing_ep = db.query(CatalogItem).filter(
        CatalogItem.titulo_serie_pelicula == matched_series,
        CatalogItem.temporada == season,
        CatalogItem.episodio == episode
    ).first()

    if existing_ep is None:
        return True, matched_series

    return False, matched_series


def cleanup_missing_alerts(db) -> int:
    """
    Limpieza automática de alertas de episodios faltantes:
    1. Elimina números de episodio inválidos (codecs/resoluciones como 265, 264, >= 150).
    2. Elimina alertas duplicadas para el mismo enlace del torrent.
    3. Elimina alertas de temporada completa (episodio == 0) si ya se han descargado episodios de esa temporada.
    """
    cleaned_cnt = 0
    try:
        # 1. Invalid episode numbers
        invalid_q = db.query(MissingAlert).filter(
            (MissingAlert.episodio.in_(INVALID_EPISODE_NUMBERS)) | (MissingAlert.episodio >= 150)
        )
        cleaned_cnt += invalid_q.count()
        invalid_q.delete(synchronize_session=False)

        # 2. Duplicate alerts for identical torrent links
        subq = (
            db.query(func.max(MissingAlert.id).label("max_id"))
            .group_by(MissingAlert.title_serie, MissingAlert.temporada, MissingAlert.episodio, MissingAlert.torrent_link)
            .subquery()
        )
        dupes_q = db.query(MissingAlert).filter(
            MissingAlert.id.not_in(db.query(subq.c.max_id))
        )
        cleaned_cnt += dupes_q.count()
        dupes_q.delete(synchronize_session=False)

        # 3. Full season alerts re-evaluation
        season_alerts = db.query(MissingAlert).filter(
            (MissingAlert.episodio == 0) | (MissingAlert.episodio.is_(None))
        ).all()

        for alert in season_alerts:
            is_missing, _ = check_if_missing_in_plex(db, alert.title_serie, alert.temporada, 0)
            if not is_missing:
                db.delete(alert)
                cleaned_cnt += 1

        db.commit()
    except Exception as exc:
        db.rollback()
        logger.error("Error en cleanup_missing_alerts: %s", exc)
    return cleaned_cnt


def is_alert_dismissed(db, title_serie: str, temporada: int, episodio: int, torrent_link: Optional[str] = None) -> bool:
    """
    Comprueba si una alerta de episodio faltante fue descartada por el usuario,
    para no volver a mostrarla en futuros escaneos.
    """
    norm_title = title_serie.strip().lower()
    dismissed = db.query(DismissedMissingAlert).filter(
        func.lower(func.trim(DismissedMissingAlert.title_serie)) == norm_title,
        DismissedMissingAlert.temporada == temporada,
        DismissedMissingAlert.episodio == episodio
    ).first()
    if dismissed:
        return True
    if torrent_link:
        dismissed_link = db.query(DismissedMissingAlert).filter(
            DismissedMissingAlert.torrent_link == torrent_link
        ).first()
        if dismissed_link:
            return True
    return False


def group_missing_alerts(alerts: List[MissingAlert]) -> List[Dict]:
    """
    Agrupa objetos MissingAlert por (title_serie, temporada, episodio).
    Retorna una lista de diccionarios donde cada elemento agrupa todas las opciones de trackers/torrents disponibles.
    """
    feed_acronym_map = {}
    try:
        session = SessionLocal()
        feeds = session.query(Feed).all()
        for f in feeds:
            if f.name:
                feed_acronym_map[f.name] = f.acronym or f.name
        session.close()
    except Exception:
        pass

    grouped_map = {}
    for a in alerts:
        ep_num = a.episodio if a.episodio is not None else 0
        norm_title = a.title_serie.strip().lower()
        key = (norm_title, a.temporada, ep_num)
        if key not in grouped_map:
            group_slug = re.sub(r'[^a-zA-Z0-9]', '_', f"{a.title_serie}_{a.temporada}_{ep_num}")
            grouped_map[key] = {
                "group_id": group_slug,
                "title_serie": a.title_serie,
                "temporada": a.temporada,
                "episodio": ep_num,
                "ids": [],
                "trackers": [],
                "latest_detected_at": a.detected_at,
            }

        acronym = getattr(a, "feed_acronym", None) or feed_acronym_map.get(a.feed_name) or a.feed_name

        grouped_map[key]["ids"].append(a.id)
        grouped_map[key]["trackers"].append({
            "id": a.id,
            "feed_name": a.feed_name,
            "feed_acronym": acronym,
            "torrent_title": a.torrent_title,
            "torrent_link": a.torrent_link,
            "size_str": a.size_str or "-",
            "detected_at": a.detected_at,
        })
        if a.detected_at and (grouped_map[key]["latest_detected_at"] is None or a.detected_at > grouped_map[key]["latest_detected_at"]):
            grouped_map[key]["latest_detected_at"] = a.detected_at

    return list(grouped_map.values())


def scan_missing_episodes_job() -> int:
    """
    Escanea todos los feeds RSS en busca de nuevos episodios de series
    que YA existen en el catálogo de LibPlex pero faltan por descargar.
    """
    logger.info("Iniciando escaneo de episodios faltantes para series del catálogo...")
    db = SessionLocal()
    new_alerts_cnt = 0
    try:
        cleanup_missing_alerts(db)

        cfg = _get_global_config(db)
        notify_telegram = cfg.get("notify_missing_telegram", "false").strip().lower() == "true"
        global_token = cfg.get("telegram_token", "").strip()
        global_chat_id = cfg.get("chat_id", "").strip()
        is_silent = _is_silent_hour(cfg.get("silent_mode_start", ""), cfg.get("silent_mode_end", ""))
        try:
            max_items = int(cfg.get("max_items_per_message", "100"))
        except ValueError:
            max_items = 100

        missing_by_target = defaultdict(list)

        feeds = db.query(Feed).filter(Feed.enabled == True).all()
        for feed in feeds:
            token = feed.telegram_token.strip() if feed.telegram_token else global_token
            chat_id = feed.chat_id.strip() if feed.chat_id else global_chat_id

            try:
                entries = _fetch_rss(feed.url, feed.custom_headers)
            except Exception as exc:
                logger.error("Error al consultar feed '%s' durante escaneo de faltantes: %s", feed.name, exc)
                continue

            for entry in entries:
                title_raw = entry.get("title", "")
                if not title_raw:
                    continue

                link = _get_final_link(entry, feed)
                title = _clean_title(title_raw, feed.title_regex_clean)
                title = _transform_title(title, feed.title_transform_regex, feed.title_transform_replace)
                size_str = _extract_size(entry, feed.size_regex_extract)

                series_name, season, episode = parse_season_episode(title)
                if not series_name:
                    parsed_fly = parse_dirty_title_on_the_fly(title_raw)
                    series_name = parsed_fly.get("serie_limpia")
                    season = parsed_fly.get("temporada") if season is None else season
                    episode = parsed_fly.get("episodio") if episode is None else episode

                if series_name and season is not None:
                    ep_val = episode if episode is not None else 0
                    is_missing, matched_name = check_if_missing_in_plex(db, series_name, season, ep_val)
                    if is_missing and not is_alert_dismissed(db, matched_name or series_name, season, ep_val, link):
                        existing = db.query(MissingAlert).filter(
                            MissingAlert.title_serie == (matched_name or series_name),
                            MissingAlert.temporada == season,
                            MissingAlert.episodio == ep_val,
                            MissingAlert.torrent_link == link
                        ).first()

                        if not existing:
                            alert = MissingAlert(
                                title_serie=matched_name or series_name,
                                temporada=season,
                                episodio=ep_val,
                                torrent_title=title,
                                torrent_link=link,
                                feed_name=feed.name,
                                feed_acronym=getattr(feed, 'acronym', None) or feed.name,
                                size_str=size_str,
                                detected_at=datetime.now(),
                                notified_telegram=False
                            )
                            db.add(alert)
                            db.flush()
                            new_alerts_cnt += 1

                            if notify_telegram and token and chat_id:
                                if ep_val > 0:
                                    ep_str = f"T{season:02d}E{ep_val:02d}"
                                else:
                                    ep_str = f"T{season:02d}"

                                serie_name_final = matched_name or series_name
                                disp = f"{serie_name_final} {ep_str}"
                                if size_str and size_str != "-":
                                    disp += f" ({size_str})"
                                disp = disp.replace("[", "(").replace("]", ")")
                                missing_msg = f"[{disp}]({link})"
                                missing_by_target[(token, chat_id)].append((alert, missing_msg))

        if notify_telegram:
            # Also include any existing unnotified missing alerts in DB
            unnotified_alerts = db.query(MissingAlert).filter(MissingAlert.notified_telegram == False).all()
            for a in unnotified_alerts:
                feed_obj = db.query(Feed).filter(Feed.name == a.feed_name).first()
                token = feed_obj.telegram_token.strip() if (feed_obj and feed_obj.telegram_token) else global_token
                chat_id = feed_obj.chat_id.strip() if (feed_obj and feed_obj.chat_id) else global_chat_id

                if token and chat_id:
                    if a.episodio and a.episodio > 0:
                        ep_str = f"T{a.temporada:02d}E{a.episodio:02d}"
                    else:
                        ep_str = f"T{a.temporada:02d}"

                    disp = f"{a.title_serie} {ep_str}"
                    if a.size_str and a.size_str != "-":
                        disp += f" ({a.size_str})"
                    disp = disp.replace("[", "(").replace("]", ")")
                    missing_msg = f"[{disp}]({a.torrent_link})"

                    if not any(item[0].id == a.id for item in missing_by_target[(token, chat_id)]):
                        missing_by_target[(token, chat_id)].append((a, missing_msg))

            for (target_token, target_chat_id), item_list in missing_by_target.items():
                if target_token and target_chat_id and item_list:
                    msg_texts = [m for _, m in item_list]
                    _send_grouped_telegram_messages(
                        target_token, target_chat_id, msg_texts, max_items, is_silent,
                        header_title=translate(_config_lang(cfg), "telegram.new_episodes_available"), lang=_config_lang(cfg)
                    )
                    for a, _ in item_list:
                        a.notified_telegram = True

        db.commit()
    except Exception as exc:
        db.rollback()
        logger.error("Error en scan_missing_episodes_job: %s", exc)
    finally:
        db.close()

    logger.info("Escaneo de capítulos faltantes finalizado (%d nuevas alertas).", new_alerts_cnt)
    return new_alerts_cnt


# --------------------------------------------------------------------------- #
# Core RSS Fetching & Execution Engine                                        #
# --------------------------------------------------------------------------- #

def _fetch_rss(url: str, custom_headers_raw: Optional[str]) -> List[dict]:
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    if custom_headers_raw:
        for line in custom_headers_raw.splitlines():
            line = line.strip()
            if line and ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip()] = v.strip()

    with httpx.Client(timeout=30.0, follow_redirects=True, headers=headers) as client:
        res = client.get(url)
        res.raise_for_status()
        parsed = feedparser.parse(res.text)
        if parsed.bozo and not parsed.entries:
            raise ValueError(f"Feed parse error: {parsed.bozo_exception}")
        return parsed.entries


def run_all_feeds_job() -> None:
    """Polles all enabled feeds, combines new items, and sends grouped Telegram messages (rsstracker style)."""
    db = SessionLocal()
    try:
        feeds = db.query(Feed).filter(Feed.enabled.is_(True)).all()
        if not feeds:
            logger.info("No enabled feeds to run.")
            return

        global_cfg = _get_global_config(db)
        global_token = global_cfg.get("telegram_token", "")
        global_chat_id = global_cfg.get("chat_id", "")
        notify_missing_only = global_cfg.get("notify_missing_only", "false") == "true"
        notify_all_rss = global_cfg.get("notify_all_rss", "true") == "true"

        try:
            max_items = int(global_cfg.get("max_items_per_message", "100"))
        except ValueError:
            max_items = 100

        silent_start = global_cfg.get("silent_mode_start", "")
        silent_end = global_cfg.get("silent_mode_end", "")
        is_silent = _is_silent_hour(silent_start, silent_end)

        messages_by_target: dict[tuple[str, str], list[str]] = defaultdict(list)
        feed_errors = []

        for feed in feeds:
            logger.info("Polling feed in global job: %s", feed.name)
            token = (feed.telegram_token or "").strip() or global_token
            chat_id = (feed.chat_id or "").strip() or global_chat_id

            try:
                entries = _fetch_rss(feed.url, feed.custom_headers)
            except Exception as exc:
                logger.exception("RSS fetch failed in global job for feed '%s'", feed.name)
                _handle_feed_error(db, feed, token, chat_id, f"RSS fetch error: {exc}", send_alert=False)
                feed_errors.append((feed, token, chat_id, f"RSS fetch error: {exc}"))
                continue

            sent_links = {
                item.link
                for item in db.query(SentItem.link)
                .filter(SentItem.feed_id == feed.id)
                .all()
            }

            new_entries = []
            for entry in reversed(entries):
                link = _get_final_link(entry, feed)
                if link not in sent_links:
                    new_entries.append(entry)

            if not new_entries:
                _mark_success(db, feed)
                continue

            feed_new_messages = []
            for entry in new_entries:
                try:
                    msg = _build_message(entry, feed, lang=_config_lang(global_cfg))
                    feed_new_messages.append((entry, msg))
                except Exception as exc:
                    logger.error("Build message error for feed %s entry '%s': %s", feed.name, entry.get('title', '?'), exc)

            if feed_new_messages:
                for entry, msg in feed_new_messages:
                    link = _get_final_link(entry, feed)
                    title = _clean_title(entry.get("title", "Sin título"), feed.title_regex_clean)
                    title = _transform_title(title, feed.title_transform_regex, feed.title_transform_replace)
                    size_str = _extract_size(entry, feed.size_regex_extract)

                    # Add sent item record
                    db.add(SentItem(feed_id=feed.id, link=link, title=title, sent_at=datetime.now()))

                    # Save to Historico & Check Plex Missing Episode
                    series_name, season, episode = parse_season_episode(title)
                    if not series_name:
                        parsed_fly = parse_dirty_title_on_the_fly(entry.get("title", ""))
                        series_name = parsed_fly.get("serie_limpia")
                        season = parsed_fly.get("temporada") if season is None else season
                        episode = parsed_fly.get("episodio") if episode is None else episode

                    if series_name and season is not None:
                        ep_val = episode if episode is not None else 0
                        is_missing, matched_name = check_if_missing_in_plex(db, series_name, season, ep_val)
                        if is_missing and not is_alert_dismissed(db, matched_name or series_name, season, ep_val, link):
                            existing = db.query(MissingAlert).filter(
                                MissingAlert.title_serie == (matched_name or series_name),
                                MissingAlert.temporada == season,
                                MissingAlert.episodio == ep_val,
                                MissingAlert.torrent_link == link
                            ).first()
                            if not existing:
                                alert = MissingAlert(
                                    title_serie=matched_name or series_name,
                                    temporada=season,
                                    episodio=ep_val,
                                    torrent_title=title,
                                    torrent_link=link,
                                    feed_name=feed.name,
                                    feed_acronym=getattr(feed, 'acronym', None) or feed.name,
                                    size_str=size_str,
                                    detected_at=datetime.now(),
                                    notified_telegram=False
                                )
                                db.add(alert)
                                db.flush()

                    if token and chat_id:
                        messages_by_target[(token, chat_id)].append(msg)

                # Update feed last pub date
                newest_date = feed.last_pub_date
                if newest_date and newest_date.tzinfo is None:
                    newest_date = newest_date.replace(tzinfo=timezone.utc)

                for entry, _ in feed_new_messages:
                    pub = _parse_published(entry)
                    if pub and (newest_date is None or pub > newest_date):
                        newest_date = pub
                if newest_date:
                    feed.last_pub_date = newest_date

                _mark_success(db, feed)

        # Send all collected grouped messages per (token, chat_id)
        for (target_token, target_chat_id), msg_texts in messages_by_target.items():
            if target_token and target_chat_id and msg_texts:
                logger.info("Sending %d combined new items to %s", len(msg_texts), target_chat_id)
                _send_grouped_telegram_messages(target_token, target_chat_id, msg_texts, max_items, is_silent, lang=_config_lang(global_cfg))

        if feed_errors:
            for feed, f_token, f_chat_id, f_err in feed_errors:
                if feed.consecutive_errors >= 3:
                    _send_telegram_alert(f_token, f_chat_id, feed.name, feed.last_error or f_err, lang=_config_lang(global_cfg))

        # Trigger historical sync if total count exceeds limit
        trigger_sync = False
        try:
            raw_limit = global_cfg.get("history_limit_total", "10000")
            total_limit = int(raw_limit) if str(raw_limit).isdigit() else 10000
            total_count = db.query(SentItem).count()
            if total_count > total_limit:
                trigger_sync = True
        except Exception as exc:
            logger.error("Failed to check limit in run_all_feeds_job: %s", exc)

    finally:
        db.close()

    if trigger_sync:
        try:
            sync_historical_db_job(force=True)
        except Exception as e:
            logger.error("Failed to run historical DB sync: %s", e)


def run_feed_now(feed_id: int) -> Tuple[int, int]:
    """Manually triggers immediate execution for a single feed."""
    db = SessionLocal()
    try:
        feed = db.get(Feed, feed_id)
        if not feed or not feed.enabled:
            return 0, 0

        global_cfg = _get_global_config(db)
        global_token = global_cfg.get("telegram_token", "")
        global_chat_id = global_cfg.get("chat_id", "")
        notify_missing_only = global_cfg.get("notify_missing_only", "false") == "true"
        notify_all_rss = global_cfg.get("notify_all_rss", "true") == "true"

        token = (feed.telegram_token or "").strip() or global_token
        chat_id = (feed.chat_id or "").strip() or global_chat_id

        try:
            max_items = int(global_cfg.get("max_items_per_message", "100"))
        except ValueError:
            max_items = 100

        silent_start = global_cfg.get("silent_mode_start", "")
        silent_end = global_cfg.get("silent_mode_end", "")
        is_silent = _is_silent_hour(silent_start, silent_end)

        logger.info("Manually running feed: %s", feed.name)

        try:
            entries = _fetch_rss(feed.url, feed.custom_headers)
        except Exception as exc:
            logger.exception("RSS fetch failed for feed '%s'", feed.name)
            _handle_feed_error(db, feed, token, chat_id, f"RSS fetch error: {exc}")
            return 0, 0

        sent_links = {
            item.link
            for item in db.query(SentItem.link)
            .filter(SentItem.feed_id == feed.id)
            .all()
        }

        new_entries = []
        for entry in reversed(entries):
            link = _get_final_link(entry, feed)
            if link not in sent_links:
                new_entries.append(entry)

        if not new_entries:
            _mark_success(db, feed)
            return 0, 0

        new_count = 0
        missing_count = 0
        feed_new_messages = []

        for entry in new_entries:
            try:
                msg = _build_message(entry, feed, lang=_config_lang(global_cfg))
                feed_new_messages.append((entry, msg))
            except Exception as exc:
                logger.error("Build message error for feed %s entry '%s': %s", feed.name, entry.get('title', '?'), exc)

        if feed_new_messages:
            rss_messages = []
            for entry, msg in feed_new_messages:
                link = _get_final_link(entry, feed)
                title = _clean_title(entry.get("title", "Sin título"), feed.title_regex_clean)
                title = _transform_title(title, feed.title_transform_regex, feed.title_transform_replace)
                size_str = _extract_size(entry, feed.size_regex_extract)

                db.add(SentItem(feed_id=feed.id, link=link, title=title, sent_at=datetime.now()))
                new_count += 1

                series_name, season, episode = parse_season_episode(title)
                if not series_name:
                    parsed_fly = parse_dirty_title_on_the_fly(entry.get("title", ""))
                    series_name = parsed_fly.get("serie_limpia")
                    season = parsed_fly.get("temporada") if season is None else season
                    episode = parsed_fly.get("episodio") if episode is None else episode

                if series_name and season is not None:
                    ep_val = episode if episode is not None else 0
                    is_missing, matched_name = check_if_missing_in_plex(db, series_name, season, ep_val)
                    if is_missing and not is_alert_dismissed(db, matched_name or series_name, season, ep_val, link):
                        existing = db.query(MissingAlert).filter(
                            MissingAlert.title_serie == (matched_name or series_name),
                            MissingAlert.temporada == season,
                            MissingAlert.episodio == ep_val,
                            MissingAlert.torrent_link == link
                        ).first()
                        if not existing:
                            missing_count += 1
                            alert = MissingAlert(
                                title_serie=matched_name or series_name,
                                temporada=season,
                                episodio=ep_val,
                                torrent_title=title,
                                torrent_link=link,
                                feed_name=feed.name,
                                feed_acronym=getattr(feed, 'acronym', None) or feed.name,
                                size_str=size_str,
                                detected_at=datetime.now(),
                                notified_telegram=False
                            )
                            db.add(alert)
                            db.flush()

                if token and chat_id:
                    rss_messages.append(msg)

            if rss_messages and token and chat_id:
                _send_grouped_telegram_messages(token, chat_id, rss_messages, max_items, is_silent, lang=_config_lang(global_cfg))

            newest_date = feed.last_pub_date
            if newest_date and newest_date.tzinfo is None:
                newest_date = newest_date.replace(tzinfo=timezone.utc)

            for entry, _ in feed_new_messages:
                pub = _parse_published(entry)
                if pub and (newest_date is None or pub > newest_date):
                    newest_date = pub
            if newest_date:
                feed.last_pub_date = newest_date

            _mark_success(db, feed)

        return new_count, missing_count
    finally:
        db.close()


# --------------------------------------------------------------------------- #
# AI Clean Titles & Historical DB Alignment Sync                              #
# --------------------------------------------------------------------------- #

def clean_titles_with_openrouter(dirty_titles: list[dict], api_key: str, model_name: str) -> list[dict]:
    if not api_key:
        logger.error("La clave API de OpenRouter está vacía.")
        return []

    url = "https://openrouter.ai/api/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
        "HTTP-Referer": "https://github.com/sherlockes/trackertv",
        "X-Title": "TrackerTV",
    }

    system_prompt = (
        "Eres un extractor de datos estructurados para series de televisión.\n"
        "Se te proporcionará una lista de objetos JSON con un ID y un título sucio de una serie.\n"
        "Tu tarea es analizar cada título y devolver una lista de objetos JSON. Cada objeto debe tener exactamente estas claves:\n"
        '- "id": El ID numérico original provisto para ese título.\n'
        '- "serie_limpia": El nombre limpio de la serie (ej. "Deadloch" para "Deadloch S01", "Breaking Bad" para "Breakin Bad s02e05"). Elimina temporada, episodio, calidad, grupo, etc. Corrige erratas menores si es obvio y pon mayúsculas correctamente.\n'
        '- "temporada": El número de temporada como entero, o null si no se especifica.\n'
        '- "episodio": El número de episodio como entero, o null si es temporada completa o no se especifica.\n\n'
        "Devuelve ÚNICAMENTE un array JSON válido. No incluyas explicaciones ni bloques de código markdown."
    )

    payload = {
        "model": model_name or "qwen/qwen3.6-35b-a3b",
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": json.dumps(dirty_titles, ensure_ascii=False)},
        ]
    }

    try:
        with httpx.Client(timeout=45.0) as client:
            response = client.post(url, json=payload, headers=headers)
            if response.status_code != 200:
                logger.error("OpenRouter API returned status %s: %s", response.status_code, response.text)
            response.raise_for_status()
            res_data = response.json()
            content = res_data["choices"][0]["message"]["content"].strip()

            if content.startswith("```json"):
                content = content[7:]
            if content.endswith("```"):
                content = content[:-3]
            content = content.strip()

            parsed = json.loads(content)
            if isinstance(parsed, dict):
                for key in ["items", "data", "results", "series"]:
                    if key in parsed and isinstance(parsed[key], list):
                        return parsed[key]
            if isinstance(parsed, list):
                return parsed
            return []
    except Exception as e:
        logger.error("Error calling OpenRouter: %s", e)
        return []


def sync_historical_db_job(force: bool = False) -> int:
    """
    Sincroniza y alinea la base de datos activa con la base de datos histórica (archivo):
    - Si el número de registros en la activa es MENOR que el límite (Recent items),
      mueve registros del histórico de vuelta a la activa (revisando duplicados por URL).
    - Si el número de registros en la activa es MAYOR que el límite (Recent items),
      migra los registros más antiguos (exceso) al histórico a través de la IA (o parseo local).
    """
    logger.info("Iniciando tarea de alineación/sincronización con base de datos histórica...")

    db = SessionLocal()
    synced_count = 0
    try:
        cfg = _get_global_config(db)
        sync_enabled = cfg.get("sync_history_enabled", "true").strip().lower() == "true"
        if not force and not sync_enabled:
            logger.info("Sincronización automática de histórico desactivada. Omitiendo tarea.")
            return 0

        raw_limit = cfg.get("history_limit_total", cfg.get("history_limit", "20000"))
        limit = int(raw_limit) if str(raw_limit).isdigit() else 20000

        active_count = db.query(SentItem).count()

        # CASO 1: Llevar registros del archivo de vuelta a la base de datos principal
        if active_count < limit:
            free_space = limit - active_count
            logger.info("Base de datos activa con %d items (límite %d). Espacio libre: %d.", active_count, limit, free_space)

            enlaces_to_restore = db.query(HistoricoEnlace).order_by(HistoricoEnlace.id.asc()).limit(free_space).all()
            if not enlaces_to_restore:
                logger.info("No hay registros en la base de datos de archivo para restaurar.")
                return 0

            logger.info("Restaurando %d registros desde el archivo a la principal...", len(enlaces_to_restore))

            active_urls = {row[0] for row in db.query(SentItem.link).all()}
            feeds = db.query(Feed).all()
            reverse_feeds_map = {}
            for f in feeds:
                if f.acronym:
                    reverse_feeds_map[f.acronym] = f.id
            for f in feeds:
                prefix = f.name[:4]
                if prefix not in reverse_feeds_map:
                    reverse_feeds_map[prefix] = f.id

            default_feed_id = feeds[0].id if feeds else 1

            restored_in_batch = 0
            for enlace in enlaces_to_restore:
                if enlace.url in active_urls:
                    db.delete(enlace)
                    continue

                feed_id = reverse_feeds_map.get(enlace.feed_acronym, default_feed_id)
                new_item = SentItem(
                    feed_id=feed_id,
                    link=enlace.url,
                    title=enlace.texto_original,
                    sent_at=enlace.created_at or datetime.now()
                )
                db.add(new_item)
                active_urls.add(enlace.url)
                db.delete(enlace)
                restored_in_batch += 1
                synced_count += 1

            db.commit()
            logger.info("Restaurados %d registros exitosamente.", restored_in_batch)

            try:
                active_serie_ids = {row[0] for row in db.query(HistoricoEnlace.serie_id).distinct().all()}
                db.query(HistoricoSerie).filter(~HistoricoSerie.id.in_(list(active_serie_ids))).delete(synchronize_session=False)
                db.commit()
            except Exception as e:
                logger.error("Error al limpiar series huérfanas: %s", e)
                db.rollback()

        # CASO 2: Migrar registros de la base activa a la de archivo (exceso de límite)
        elif active_count > limit:
            excess_count = active_count - limit
            logger.info("Base de datos activa con %d items (límite %d). Exceso: %d.", active_count, limit, excess_count)

            api_key = cfg.get("openrouter_api_key", "").strip() or os.environ.get("OPENROUTER_API_KEY", "")
            model_name = cfg.get("openrouter_model", "").strip() or os.environ.get("OPENROUTER_MODEL", "qwen/qwen3.6-35b-a3b")

            while excess_count > 0:
                batch_size = min(50, excess_count)
                items = db.query(SentItem).order_by(SentItem.sent_at.asc()).limit(batch_size).all()
                if not items:
                    break

                feeds_map = {f.id: (f.acronym or f.name[:4]) for f in db.query(Feed).all()}
                dirty_titles = [{"id": item.id, "title": item.title or ""} for item in items]

                cleaned_results = []
                if api_key:
                    cleaned_results = clean_titles_with_openrouter(dirty_titles, api_key, model_name)

                results_map = {}
                for r in cleaned_results:
                    try:
                        r_id = int(r.get("id"))
                        results_map[r_id] = r
                    except (ValueError, TypeError):
                        continue

                hist_urls = {row[0] for row in db.query(HistoricoEnlace.url).all()}
                success_ids = []

                for item in items:
                    if item.link in hist_urls:
                        success_ids.append(item.id)
                        continue

                    res = results_map.get(item.id)
                    if not res:
                        res = parse_dirty_title_on_the_fly(item.title or "")

                    nombre_limpio = res.get("serie_limpia")
                    if not nombre_limpio or not nombre_limpio.strip():
                        nombre_limpio = item.title or "Desconocido"
                    nombre_limpio = nombre_limpio.strip()

                    hist_serie = db.query(HistoricoSerie).filter(HistoricoSerie.nombre_limpio == nombre_limpio).first()
                    if not hist_serie:
                        hist_serie = HistoricoSerie(nombre_limpio=nombre_limpio)
                        db.add(hist_serie)
                        db.flush()

                    temp_val = res.get("temporada")
                    ep_val = res.get("episodio")
                    try:
                        temporada = int(temp_val) if temp_val is not None else None
                    except (ValueError, TypeError):
                        temporada = None
                    try:
                        episodio = int(ep_val) if ep_val is not None else None
                    except (ValueError, TypeError):
                        episodio = None

                    feed_acronym = feeds_map.get(item.feed_id, "")
                    db.add(HistoricoEnlace(
                        serie_id=hist_serie.id,
                        temporada=temporada,
                        episodio=episodio,
                        texto_original=item.title or "",
                        url=item.link,
                        feed_acronym=feed_acronym,
                        created_at=item.sent_at or datetime.now()
                    ))
                    hist_urls.add(item.link)
                    success_ids.append(item.id)

                db.flush()
                if success_ids:
                    db.query(SentItem).filter(SentItem.id.in_(success_ids)).delete(synchronize_session=False)
                    db.commit()
                    synced_count += len(success_ids)
                    excess_count -= len(success_ids)
                else:
                    break
        else:
            logger.info("La base de datos activa tiene exactamente el límite configurado (%d). No se requieren cambios.", limit)

    except Exception as e:
        db.rollback()
        logger.error("Error en sync_historical_db_job: %s", e)
    finally:
        db.close()

    return synced_count


# --------------------------------------------------------------------------- #
# Import Legacy Data                                                          #
# --------------------------------------------------------------------------- #

def import_legacy_rsstracker_data() -> bool:
    """Auto-imports feeds, config, sent_items & history from legacy rsstracker.db & historico.db if available."""
    db_paths = [
        ("/app/rsstracker_data/rsstracker.db", "/app/rsstracker_data/historico.db"),
        ("../rsstracker/data/rsstracker.db", "../rsstracker/data/historico.db"),
        (os.path.expanduser("~/docker/rsstracker/data/rsstracker.db"), os.path.expanduser("~/docker/rsstracker/data/historico.db")),
    ]

    legacy_rss_db = None
    legacy_hist_db = None

    for r_db, h_db in db_paths:
        if os.path.exists(r_db):
            legacy_rss_db = r_db
            if os.path.exists(h_db):
                legacy_hist_db = h_db
            break

    if not legacy_rss_db:
        return False

    db_path = "data/trackertv.db"
    conn_target = sqlite3.connect(db_path)
    cursor_target = conn_target.cursor()

    # Never overwrite or import if TrackerTV already has feeds configured
    try:
        cursor_target.execute("SELECT COUNT(*) FROM feeds")
        row = cursor_target.fetchone()
        if row and row[0] > 0:
            conn_target.close()
            return False
    except Exception:
        pass

    imported_anything = False

    try:
        conn_src = sqlite3.connect(legacy_rss_db)
        cursor_src = conn_src.cursor()

        cursor_src.execute("""
            SELECT id, name, acronym, url, interval, title_regex_clean, title_transform_regex,
                   title_transform_replace, size_regex_extract, link_transform_regex,
                   link_transform_replace, link_use_guid, link_guid_prefix, custom_headers,
                   last_pub_date, last_run, last_error, consecutive_errors, enabled
            FROM feeds
        """)
        feeds_rows = cursor_src.fetchall()
        for row in feeds_rows:
            cursor_target.execute("SELECT id FROM feeds WHERE url = ?", (row[3],))
            if not cursor_target.fetchone():
                cursor_target.execute("""
                    INSERT OR REPLACE INTO feeds (id, name, acronym, url, interval, title_regex_clean,
                                       title_transform_regex, title_transform_replace, size_regex_extract,
                                       link_transform_regex, link_transform_replace, link_use_guid,
                                       link_guid_prefix, custom_headers, last_pub_date, last_run,
                                       last_error, consecutive_errors, enabled)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, row)
                imported_anything = True
            else:
                cursor_target.execute("""
                    UPDATE feeds SET
                        link_use_guid = ?,
                        link_guid_prefix = ?,
                        acronym = ?,
                        title_regex_clean = ?,
                        title_transform_regex = ?,
                        title_transform_replace = ?,
                        size_regex_extract = ?,
                        link_transform_regex = ?,
                        link_transform_replace = ?
                    WHERE url = ?
                """, (row[11], row[12], row[2], row[5], row[6], row[7], row[8], row[9], row[10], row[3]))

        cursor_src.execute("SELECT key, value FROM global_config")
        for k, v in cursor_src.fetchall():
            cursor_target.execute("INSERT OR REPLACE INTO global_config (key, value) VALUES (?, ?)", (k, v))
            imported_anything = True

        cursor_src.execute("SELECT feed_id, link, title, sent_at FROM sent_items")
        sent_rows = cursor_src.fetchall()
        cursor_target.executemany("""
            INSERT OR IGNORE INTO sent_items (feed_id, link, title, sent_at)
            VALUES (?, ?, ?, ?)
        """, sent_rows)
        imported_anything = True

        conn_src.close()

        if legacy_hist_db and os.path.exists(legacy_hist_db):
            conn_hist = sqlite3.connect(legacy_hist_db)
            cursor_hist = conn_hist.cursor()

            cursor_hist.execute("SELECT id, nombre_limpio FROM Series")
            series_rows = cursor_hist.fetchall()
            for s_id, s_name in series_rows:
                cursor_target.execute("INSERT OR IGNORE INTO historico_series (id, nombre_limpio) VALUES (?, ?)", (s_id, s_name))

            cursor_hist.execute("SELECT id, serie_id, temporada, episodio, texto_original, url, feed_acronym FROM Enlaces")
            enlaces_rows = cursor_hist.fetchall()
            for e_row in enlaces_rows:
                cursor_target.execute("""
                    INSERT OR IGNORE INTO historico_enlaces (id, serie_id, temporada, episodio, texto_original, url, feed_acronym)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """, e_row)

            conn_hist.close()

        conn_target.commit()
        return imported_anything
    except Exception as e:
        print(f"Error importing legacy rsstracker data: {e}")
        conn_target.rollback()
        return False
    finally:
        conn_target.close()
