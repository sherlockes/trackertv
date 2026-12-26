"""
main.py - FastAPI entry point for TrackerTV (Unified RSS Tracker & LibPlex Catalog Container).
"""

from __future__ import annotations

import collections
import json
import logging
import os
import re
import shutil
import threading
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Annotated, Dict, List, Optional

from fastapi import Depends, FastAPI, Form, HTTPException, Query, Request, UploadFile, File, Body
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import text, func
from sqlalchemy.orm import Session

from models import (
    ArchiveCandidate,
    CatalogItem,
    DismissedMissingAlert,
    EpisodeAirdatesCache,
    Feed,
    GlobalConfig,
    HistoricoEnlace,
    HistoricoSerie,
    MissingAlert,
    RegistrationSite,
    SentItem,
    SeriesYearsCache,
    SessionLocal,
    init_db,
)
from plex_indexer import (
    background_resolve_all_metadata,
    check_plex_server_online,
    get_archive_candidates,
    get_configured_plex_servers,
    index_csv_files,
    partition_series_episodes,
    resolve_and_cache_episode_airdates,
    resolve_and_cache_year,
    scan_archive_candidates_for_server,
    sync_plex_catalog,
)
from rss_engine import (
    check_registration_site,
    cleanup_missing_alerts,
    group_missing_alerts,
    import_legacy_rsstracker_data,
    parse_dirty_title_on_the_fly,
    parse_season_episode,
    reschedule_all_feeds,
    run_all_feeds_job,
    run_feed_now,
    scan_missing_episodes_job,
    scheduler,
    send_telegram_message,
    start_scheduler,
    stop_scheduler,
    sync_historical_db_job,
    test_regex,
)
from qbittorrent_client import QBittorrentClient, clear_qbittorrent_cache
from translations import get_lang, normalize_lang, translate

# Setup rotating file logger
os.makedirs("data", exist_ok=True)
log_file = "data/app.log"

import logging.handlers
log_formatter = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

file_handler = logging.handlers.RotatingFileHandler(
    log_file, maxBytes=1024 * 1024 * 5, backupCount=3, encoding="utf-8"
)
file_handler.setFormatter(log_formatter)

console_handler = logging.StreamHandler()
console_handler.setFormatter(log_formatter)

logger = logging.getLogger("trackertv")
logger.setLevel(logging.INFO)
if logger.handlers:
    logger.handlers.clear()
logger.addHandler(file_handler)
logger.addHandler(console_handler)


@asynccontextmanager
async def lifespan(app: FastAPI):
    os.makedirs("data", exist_ok=True)
    init_db()

    # Import legacy RSS Tracker data if present (disabled to prevent overwriting user changes on restart)
    # import_legacy_rsstracker_data()

    # Run Plex CSV indexing & TVMaze metadata resolver in background thread
    def startup_indexer():
        try:
            sync_plex_catalog()
            background_resolve_all_metadata()
        except Exception as exc:
            logger.error("Error during startup CSV indexing: %s", exc)

    db_startup = SessionLocal()
    try:
        cleanup_missing_alerts(db_startup)
    finally:
        db_startup.close()
    start_scheduler()
    logger.info("TrackerTV started.")

    yield
    stop_scheduler()
    logger.info("TrackerTV stopped.")


app = FastAPI(
    title="TrackerTV",
    description="Unified Container for RSS Torrent Tracker & LibPlex Catalog Browser",
    lifespan=lifespan,
)

# Exception handling middleware
@app.middleware("http")
async def catch_exceptions_middleware(request: Request, call_next):
    try:
        return await call_next(request)
    except Exception as exc:
        logger.exception("Internal error captured by middleware:")
        lang_code = "es"
        try:
            _db = SessionLocal()
            try:
                lang_code = _get_lang_code(_db)
            finally:
                _db.close()
        except Exception:
            pass
        return PlainTextResponse(
            translate(lang_code, "backend.internal_error", error=exc),
            status_code=500,
        )


os.makedirs("templates", exist_ok=True)
os.makedirs("static", exist_ok=True)

def _get_container_build_date() -> str:
    env_date = os.getenv("BUILD_DATE")
    if env_date:
        return env_date.split("T")[0].split(" ")[0]
    try:
        main_path = os.path.abspath(__file__)
        mtime = os.path.getmtime(main_path)
        return datetime.fromtimestamp(mtime).strftime("%Y-%m-%d")
    except Exception:
        return datetime.now().strftime("%Y-%m-%d")


templates = Jinja2Templates(directory="templates")
templates.env.globals["container_build_date"] = _get_container_build_date()
templates.env.globals["current_year"] = datetime.now().year
app.mount("/static", StaticFiles(directory="static"), name="static")


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


DB = Annotated[Session, Depends(get_db)]


def _get_global_config_dict(db: Session) -> Dict[str, str]:
    rows = db.query(GlobalConfig).all()
    return {c.key: c.value or "" for c in rows}


def _get_lang_code(db: Session) -> str:
    cfg = _get_global_config_dict(db)
    return normalize_lang(cfg.get("language") or cfg.get("lang") or "es")


def _t(db: Session, key: str, **fmt) -> str:
    """Translate a backend message using the language configured in the DB."""
    return translate(_get_lang_code(db), key, **fmt)


def _get_active_i18n(db: Session):
    return get_lang(_get_lang_code(db))


# --------------------------------------------------------------------------- #
# Custom Jinja Filters                                                         #
# --------------------------------------------------------------------------- #

def fmt_dt(val) -> str:
    if isinstance(val, datetime):
        if val.tzinfo is not None:
            val = val.astimezone()
        return val.strftime("%Y-%m-%d %H:%M")
    if isinstance(val, str) and val:
        return val[:16]
    return "-"

templates.env.filters["fmt_dt"] = fmt_dt


def format_k(val: int) -> str:
    if not val:
        return "0"
    if val < 1000:
        return str(val)
    divided = val / 1000
    if round(divided, 1).is_integer():
        return f"{int(round(divided))}k"
    return f"{divided:.1f}k"


templates.env.filters["format_k"] = format_k


# --------------------------------------------------------------------------- #
# Primary Frontend Routes                                                      #
# --------------------------------------------------------------------------- #

@app.get("/", response_class=HTMLResponse)
def main_page(
    request: Request,
    tab: Optional[str] = "rss",
    q: Optional[str] = None,
    server: Optional[str] = None,
    db: Session = Depends(get_db),
):
    i18n = _get_active_i18n(db)
    config = _get_global_config_dict(db)
    feeds = db.query(Feed).order_by(Feed.name).all()

    # Calculate date ranges for sent items stats
    from datetime import datetime as dt, timedelta
    now_local = dt.now()
    last_day = now_local - timedelta(days=1)
    last_week = now_local - timedelta(days=7)
    last_month = now_local - timedelta(days=30)
    last_year = now_local - timedelta(days=365)

    sent_day = db.query(SentItem).filter(SentItem.sent_at >= last_day).count()
    sent_week = db.query(SentItem).filter(SentItem.sent_at >= last_week).count()
    sent_month = db.query(SentItem).filter(SentItem.sent_at >= last_month).count()
    sent_year = db.query(SentItem).filter(SentItem.sent_at >= last_year).count()
    sent_items_cnt = db.query(SentItem).count()

    active_feeds = sum(1 for f in feeds if f.enabled)
    error_feeds = sum(1 for f in feeds if (f.consecutive_errors or 0) > 0)

    db_hist_series_cnt = db.query(HistoricoSerie).count()
    db_hist_enlaces_cnt = db.query(HistoricoEnlace).count()

    # Monthly chart stats calculation (last 12 months)
    chart_data = []
    lang_code = config.get("language") or config.get("lang") or "es"
    if lang_code == "es":
        month_names = ["", "Ene", "Feb", "Mar", "Abr", "May", "Jun", "Jul", "Ago", "Sep", "Oct", "Nov", "Dic"]
    else:
        month_names = ["", "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

    for i in range(11, -1, -1):
        cur_total_months = now_local.year * 12 + (now_local.month - 1) - i
        y = cur_total_months // 12
        m = (cur_total_months % 12) + 1

        start_dt = dt(y, m, 1, 0, 0, 0)
        if m == 12:
            end_dt = dt(y + 1, 1, 1, 0, 0, 0)
        else:
            end_dt = dt(y, m + 1, 1, 0, 0, 0)

        count = db.query(SentItem).filter(SentItem.sent_at >= start_dt, SentItem.sent_at < end_dt).count()
        month_label = month_names[m]
        chart_data.append({"day": month_label, "month": month_label, "year": y, "count": count})

    active_month_counts = [item["count"] for item in chart_data if item["count"] > 0]
    avg_monthly = round(sum(active_month_counts) / len(active_month_counts)) if active_month_counts else 0

    stats = {
        "active": active_feeds,
        "total": len(feeds),
        "inactive": sum(1 for f in feeds if not f.enabled),
        "error": error_feeds,
        "total_items": sent_items_cnt,
        "archive_count": db_hist_enlaces_cnt,
        "archive_value": f"{format_k(sent_items_cnt)} / {format_k(db_hist_enlaces_cnt)}",
        "sent_day": sent_day,
        "sent_week": sent_week,
        "sent_month": sent_month,
        "sent_year": sent_year,
        "avg_monthly": avg_monthly,
        "chart_data": chart_data,
    }

    # Fetch recent items for RSS history table
    recent_query = db.query(SentItem, Feed.name, Feed.acronym).join(Feed, SentItem.feed_id == Feed.id)
    if q and q.strip():
        recent_query = recent_query.filter(SentItem.title.ilike(f"%{q.strip()}%"))
    recent_items = recent_query.order_by(SentItem.sent_at.desc()).limit(500).all()

    # Statistics for LibPlex
    total_movies = db.query(CatalogItem).filter(CatalogItem.tipo == "pelicula").count()
    total_episodes = db.query(CatalogItem).filter(CatalogItem.tipo == "episodio").count()
    total_missing = db.query(MissingAlert).count()
    sources = [r[0] for r in db.query(CatalogItem.fuente).distinct().all() if r[0]]

    # Next scheduler run
    next_run_str = "-"
    job = scheduler.get_job("poll_all_feeds") if scheduler.running else None
    if job and job.next_run_time:
        next_run_str = job.next_run_time.astimezone().strftime("%H:%M")

    cleanup_missing_alerts(db)
    raw_alerts = db.query(MissingAlert).order_by(MissingAlert.detected_at.desc()).all()
    grouped_alerts = group_missing_alerts(raw_alerts)
    stats["missing_count"] = len(grouped_alerts)
    total_missing = len(grouped_alerts)

    # Configured Plex servers for Archivar / LibPlex
    plex_servers_list = get_configured_plex_servers(db, check_online=False)
    selected_server_name = server.strip() if isinstance(server, str) and server.strip() else (plex_servers_list[0]["name"] if plex_servers_list else "mi-servidor")

    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "tab": tab,
            "i18n": i18n,
            "config": config,
            "global_cfg": config,
            "feeds": feeds,
            "stats": stats,
            "recent_items": recent_items,
            "last_day": last_day,
            "q": q or "",
            "archive_count": db_hist_enlaces_cnt,
            "next_run": next_run_str,
            "total_movies": total_movies,
            "total_episodes": total_episodes,
            "total_missing": total_missing,
            "sources": sources,
            "missing_alerts": grouped_alerts,
            "plex_servers_list": plex_servers_list,
            "selected_server_name": selected_server_name,
        },
    )


@app.get("/feeds/new", response_class=HTMLResponse)
def feeds_new_page(request: Request, db: Session = Depends(get_db)):
    config = _get_global_config_dict(db)
    i18n = _get_active_i18n(db)
    return templates.TemplateResponse(
        request=request,
        name="edit.html",
        context={
            "feed": None,
            "i18n": i18n,
            "config": config,
            "global_cfg": config,
            "tab": "rss",
        },
    )


@app.post("/feeds/new")
def feeds_new_submit(
    name: str = Form(...),
    acronym: Optional[str] = Form(None),
    url: str = Form(...),
    interval: int = Form(60),
    title_regex_clean: Optional[str] = Form(None),
    title_transform_regex: Optional[str] = Form(None),
    title_transform_replace: Optional[str] = Form(None),
    size_regex_extract: Optional[str] = Form(None),
    link_transform_regex: Optional[str] = Form(None),
    link_transform_replace: Optional[str] = Form(None),
    link_use_guid: bool = Form(False),
    link_guid_prefix: Optional[str] = Form(None),
    custom_headers: Optional[str] = Form(None),
    telegram_token: Optional[str] = Form(None),
    chat_id: Optional[str] = Form(None),
    enabled: bool = Form(True),
    db: Session = Depends(get_db),
):
    feed = Feed(
        name=name.strip(),
        acronym=acronym.strip() if acronym else None,
        url=url.strip(),
        interval=max(1, interval),
        title_regex_clean=title_regex_clean.strip() if title_regex_clean else None,
        title_transform_regex=title_transform_regex.strip() if title_transform_regex else None,
        title_transform_replace=title_transform_replace if title_transform_replace is not None else None,
        size_regex_extract=size_regex_extract.strip() if size_regex_extract else None,
        link_transform_regex=link_transform_regex.strip() if link_transform_regex else None,
        link_transform_replace=link_transform_replace if link_transform_replace is not None else None,
        link_use_guid=link_use_guid,
        link_guid_prefix=link_guid_prefix.strip() if link_guid_prefix else None,
        custom_headers=custom_headers.strip() if custom_headers else None,
        telegram_token=telegram_token.strip() if telegram_token else None,
        chat_id=chat_id.strip() if chat_id else None,
        enabled=enabled,
    )
    db.add(feed)
    db.commit()
    clear_qbittorrent_cache()
    reschedule_all_feeds()
    return RedirectResponse(url="/?tab=rss", status_code=303)


@app.get("/feeds/{feed_id}/edit", response_class=HTMLResponse)
def feeds_edit_page(feed_id: int, request: Request, db: Session = Depends(get_db)):
    feed = db.get(Feed, feed_id)
    if not feed:
        raise HTTPException(status_code=404, detail=_t(db, "backend.feed_not_found"))
    config = _get_global_config_dict(db)
    i18n = _get_active_i18n(db)
    return templates.TemplateResponse(
        request=request,
        name="edit.html",
        context={
            "feed": feed,
            "i18n": i18n,
            "config": config,
            "global_cfg": config,
            "tab": "rss",
        },
    )


@app.post("/feeds/{feed_id}/edit")
def feeds_edit_submit(
    feed_id: int,
    name: str = Form(...),
    acronym: Optional[str] = Form(None),
    url: str = Form(...),
    interval: int = Form(60),
    title_regex_clean: Optional[str] = Form(None),
    title_transform_regex: Optional[str] = Form(None),
    title_transform_replace: Optional[str] = Form(None),
    size_regex_extract: Optional[str] = Form(None),
    link_transform_regex: Optional[str] = Form(None),
    link_transform_replace: Optional[str] = Form(None),
    link_use_guid: bool = Form(False),
    link_guid_prefix: Optional[str] = Form(None),
    custom_headers: Optional[str] = Form(None),
    telegram_token: Optional[str] = Form(None),
    chat_id: Optional[str] = Form(None),
    enabled: bool = Form(True),
    db: Session = Depends(get_db),
):
    feed = db.get(Feed, feed_id)
    if not feed:
        raise HTTPException(status_code=404, detail=_t(db, "backend.feed_not_found"))

    feed.name = name.strip()
    feed.acronym = acronym.strip() if acronym else None
    feed.url = url.strip()
    feed.interval = max(1, interval)
    feed.title_regex_clean = title_regex_clean.strip() if title_regex_clean else None
    feed.title_transform_regex = title_transform_regex.strip() if title_transform_regex else None
    feed.title_transform_replace = title_transform_replace if title_transform_replace is not None else None
    feed.size_regex_extract = size_regex_extract.strip() if size_regex_extract else None
    feed.link_transform_regex = link_transform_regex.strip() if link_transform_regex else None
    feed.link_transform_replace = link_transform_replace if link_transform_replace is not None else None
    feed.link_use_guid = link_use_guid
    feed.link_guid_prefix = link_guid_prefix.strip() if link_guid_prefix else None
    feed.custom_headers = custom_headers.strip() if custom_headers else None
    feed.telegram_token = telegram_token.strip() if telegram_token else None
    feed.chat_id = chat_id.strip() if chat_id else None
    feed.enabled = enabled

    db.commit()
    clear_qbittorrent_cache()
    reschedule_all_feeds()
    return RedirectResponse(url="/?tab=rss", status_code=303)


@app.post("/feeds/{feed_id}/delete")
def feeds_delete_submit(feed_id: int, db: Session = Depends(get_db)):
    feed = db.get(Feed, feed_id)
    if feed:
        db.delete(feed)
        db.commit()
        reschedule_all_feeds()
    return RedirectResponse(url="/?tab=rss", status_code=303)


@app.post("/feeds/{feed_id}/run")
def feeds_run_submit(feed_id: int):
    new_cnt, miss_cnt = run_feed_now(feed_id)
    return {"status": "ok", "new_items": new_cnt, "missing_alerts": miss_cnt}


@app.post("/feeds/run-all")
def feeds_run_all_submit():
    run_all_feeds_job()
    return {"status": "ok"}


@app.get("/config", response_class=HTMLResponse)
def config_page(request: Request, db: Session = Depends(get_db)):
    config = _get_global_config_dict(db)
    i18n = _get_active_i18n(db)
    registration_sites = (
        db.query(RegistrationSite).order_by(RegistrationSite.name).all()
    )
    return templates.TemplateResponse(
        request=request,
        name="config.html",
        context={
            "config": config,
            "global_cfg": config,
            "i18n": i18n,
            "tab": "rss",
            "registration_sites": registration_sites,
        },
    )


@app.post("/config")
def config_save_submit(
    telegram_token: str = Form(""),
    chat_id: str = Form(""),
    check_interval: str = Form("60"),
    max_items_per_message: str = Form("100"),
    history_limit: str = Form("20000"),
    history_limit_total: str = Form("10000"),
    silent_mode_start: str = Form(""),
    silent_mode_end: str = Form(""),
    run_on_startup: str = Form("false"),
    lang: str = Form("es"),
    language: str = Form("es"),
    openrouter_api_key: str = Form(""),
    openrouter_model: str = Form("qwen/qwen3.6-35b-a3b"),
    sync_history_enabled: str = Form("false"),
    notify_missing_only: str = Form("false"),
    notify_all_rss: str = Form("true"),
    notify_missing_telegram: str = Form("false"),
    missing_scan_time: str = Form("09:00"),
    plex_api_enabled: str = Form("false"),
    plex_sync_interval: str = Form("60"),
    plex_servers_json: str = Form("[]"),
    qbittorrent_url: str = Form("http://192.168.1.100:8080"),
    qbittorrent_username: str = Form("admin"),
    qbittorrent_password: str = Form(""),
    registration_check_interval: str = Form("30"),
    registration_chat_id: str = Form(""),
    registration_alert_in_silent_mode: str = Form("false"),
    db: Session = Depends(get_db),
):
    selected_lang = (language or lang or "es").strip().lower()
    updates = {
        "telegram_token": telegram_token.strip(),
        "chat_id": chat_id.strip(),
        "check_interval": check_interval.strip(),
        "max_items_per_message": max_items_per_message.strip(),
        "history_limit": history_limit.strip(),
        "history_limit_total": history_limit_total.strip(),
        "silent_mode_start": silent_mode_start.strip(),
        "silent_mode_end": silent_mode_end.strip(),
        "run_on_startup": "true" if run_on_startup == "true" else "false",
        "lang": selected_lang,
        "language": selected_lang,
        "openrouter_api_key": openrouter_api_key.strip(),
        "openrouter_model": openrouter_model.strip() or "qwen/qwen3.6-35b-a3b",
        "sync_history_enabled": "true" if sync_history_enabled == "true" else "false",
        "notify_missing_only": "true" if notify_missing_only == "true" else "false",
        "notify_all_rss": "true" if notify_all_rss == "true" else "false",
        "notify_missing_telegram": "true" if notify_missing_telegram == "true" else "false",
        "missing_scan_time": missing_scan_time.strip() or "09:00",
        "plex_api_enabled": "true" if plex_api_enabled == "true" else "false",
        "plex_sync_interval": plex_sync_interval.strip() or "60",
        "plex_servers": plex_servers_json.strip() or "[]",
        "qbittorrent_url": qbittorrent_url.strip(),
        "qbittorrent_username": qbittorrent_username.strip(),
        "qbittorrent_password": qbittorrent_password.strip(),
        "registration_check_interval": registration_check_interval.strip() or "30",
        "registration_chat_id": registration_chat_id.strip(),
        "registration_alert_in_silent_mode": "true" if registration_alert_in_silent_mode == "true" else "false",
    }
    for k, v in updates.items():
        row = db.get(GlobalConfig, k)
        if row:
            row.value = v
        else:
            db.add(GlobalConfig(key=k, value=v))
    db.commit()
    clear_qbittorrent_cache()
    reschedule_all_feeds()
    return RedirectResponse(url="/config", status_code=303)


# --------------------------------------------------------------------------- #
# Registration-opening watch (change from each site's usual page)             #
# --------------------------------------------------------------------------- #

def _valid_registration_url(url: str) -> bool:
    from urllib.parse import urlparse

    parsed = urlparse(url or "")
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def _registration_site_payload(db: Session, site: RegistrationSite) -> Dict:
    return {
        "id": site.id,
        "name": site.name,
        "url": site.url,
        "enabled": bool(site.enabled),
        "status": site.status,
        "last_checked_at": site.last_checked_at.strftime("%d/%m %H:%M") if site.last_checked_at else None,
        "last_changed_at": site.last_changed_at.strftime("%d/%m %H:%M") if site.last_changed_at else None,
        "last_error": site.last_error,
    }


@app.get("/api/registration-sites")
def registration_sites_list(db: Session = Depends(get_db)):
    sites = db.query(RegistrationSite).order_by(RegistrationSite.name).all()
    return {"sites": [_registration_site_payload(db, site) for site in sites]}


@app.post("/api/registration-sites")
async def registration_site_create(request: Request, db: Session = Depends(get_db)):
    body = await request.json()
    url = (body.get("url") or "").strip()
    if not _valid_registration_url(url):
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.invalid_url")},
            status_code=400,
        )
    from urllib.parse import urlparse

    name = (body.get("name") or "").strip() or urlparse(url).netloc
    site = RegistrationSite(
        name=name,
        url=url,
        enabled=bool(body.get("enabled", True)),
        ignore_patterns=(body.get("ignore_patterns") or "").strip() or None,
        status="unknown",
    )
    db.add(site)
    db.commit()
    db.refresh(site)
    # First check right away: stores the usual page as baseline, no alert.
    result = check_registration_site(site.id)
    db.expire_all()
    site = db.get(RegistrationSite, site.id)
    return {"status": "ok", "site": _registration_site_payload(db, site), "result": result}


@app.post("/api/registration-sites/{site_id}")
async def registration_site_update(site_id: int, request: Request, db: Session = Depends(get_db)):
    site = db.get(RegistrationSite, site_id)
    if not site:
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.site_not_found")},
            status_code=404,
        )
    body = await request.json()
    url = (body.get("url") or site.url).strip()
    if not _valid_registration_url(url):
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.invalid_url")},
            status_code=400,
        )
    ignore_patterns = (body.get("ignore_patterns") or "").strip() or None
    # A new URL or new ignore rules make the old baseline meaningless.
    reset_baseline = url != site.url or ignore_patterns != site.ignore_patterns
    site.name = (body.get("name") or site.name).strip() or site.name
    site.url = url
    site.ignore_patterns = ignore_patterns
    if "enabled" in body:
        site.enabled = bool(body.get("enabled"))
    if reset_baseline:
        site.baseline_hash = None
        site.status = "unknown"
        site.last_error = None
    db.commit()
    result = check_registration_site(site.id) if reset_baseline and site.enabled else None
    db.expire_all()
    site = db.get(RegistrationSite, site_id)
    return {"status": "ok", "site": _registration_site_payload(db, site), "result": result}


@app.post("/api/registration-sites/{site_id}/delete")
def registration_site_delete(site_id: int, db: Session = Depends(get_db)):
    site = db.get(RegistrationSite, site_id)
    if not site:
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.site_not_found")},
            status_code=404,
        )
    db.delete(site)
    db.commit()
    return {"status": "ok"}


@app.post("/api/registration-sites/{site_id}/check")
def registration_site_check(site_id: int, db: Session = Depends(get_db)):
    if not db.get(RegistrationSite, site_id):
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.site_not_found")},
            status_code=404,
        )
    result = check_registration_site(site_id)
    db.expire_all()
    site = db.get(RegistrationSite, site_id)
    return {"status": "ok", "site": _registration_site_payload(db, site), "result": result}


@app.post("/api/registration-sites/{site_id}/reset-baseline")
def registration_site_reset_baseline(site_id: int, db: Session = Depends(get_db)):
    if not db.get(RegistrationSite, site_id):
        return JSONResponse(
            {"status": "error", "message": _t(db, "registration.site_not_found")},
            status_code=404,
        )
    result = check_registration_site(site_id, force_baseline=True)
    db.expire_all()
    site = db.get(RegistrationSite, site_id)
    return {"status": "ok", "site": _registration_site_payload(db, site), "result": result}


@app.post("/api/config/test-plex")
async def test_plex_connection(request: Request, db: Session = Depends(get_db)):
    try:
        body = await request.json()
        url = body.get("url", "")
        token = body.get("token", "")
        is_online, msg = check_plex_server_online(url, token, timeout=3.0, lang=_get_lang_code(db))
        if is_online:
            return {"status": "ok", "message": _t(db, "backend.plex_online_token_ok")}
        else:
            return {"status": "error", "message": f"🔴 {msg}"}
    except Exception as exc:
        return {"status": "error", "message": _t(db, "backend.test_connection_error", error=exc)}


@app.post("/api/config/test-qbittorrent")
async def test_qbittorrent_connection(request: Request, db: Session = Depends(get_db)):
    try:
        body = await request.json()
        url = body.get("url", "").strip()
        username = body.get("username", "").strip()
        password = body.get("password", "").strip()
        client = QBittorrentClient(base_url=url, username=username, password=password, timeout=5.0, lang=_get_lang_code(db))
        res = await client.test_connection()
        if res.get("ok"):
            v = res.get("version", _t(db, "backend.unknown_version"))
            api_v = res.get("webapi_version", "v2")
            return {
                "status": "ok",
                "message": _t(db, "backend.qbt_connected", version=v, api=api_v),
                "details": res,
            }
        else:
            return {
                "status": "error",
                "message": f"🔴 {res.get('error', _t(db, 'backend.qbt_connect_error'))}",
            }
    except Exception as exc:
        return {"status": "error", "message": _t(db, "backend.test_connection_error", error=exc)}


@app.get("/config/backup")
def config_backup(db: Session = Depends(get_db)):
    db_path = "data/trackertv.db"
    if not os.path.exists(db_path):
        raise HTTPException(status_code=404, detail=_t(db, "backend.db_not_found"))
    return FileResponse(
        path=db_path,
        filename="trackertv_backup.db",
        media_type="application/x-sqlite3",
    )


@app.post("/config/restore")
async def config_restore(db_file: UploadFile = File(...), db: Session = Depends(get_db)):
    db_path = "data/trackertv.db"
    from models import engine
    engine.dispose()
    try:
        with open(db_path, "wb") as buffer:
            shutil.copyfileobj(db_file.file, buffer)
        logger.info("Database successfully restored from backup.")
    except Exception as exc:
        logger.error("Failed to restore backup: %s", exc)
        raise HTTPException(status_code=500, detail=_t(db, "backend.restore_failed", error=exc))
    return RedirectResponse("/config", status_code=303)


@app.get("/logs", response_class=HTMLResponse)
def logs_page(request: Request, db: Session = Depends(get_db), lines: int = 500):
    config = _get_global_config_dict(db)
    i18n = _get_active_i18n(db)
    log_content = ""
    if os.path.exists(log_file):
        try:
            with open(log_file, "r", encoding="utf-8", errors="replace") as f:
                log_content = "".join(collections.deque(f, lines))
        except Exception as exc:
            log_content = _t(db, "backend.log_read_failed", error=exc)
    else:
        log_content = _t(db, "backend.log_not_generated")

    return templates.TemplateResponse(
        request=request,
        name="logs.html",
        context={
            "config": config,
            "global_cfg": config,
            "log_content": log_content,
            "lines": lines,
            "i18n": i18n,
            "tab": "rss",
        },
    )


@app.post("/logs/clear")
def logs_clear():
    try:
        open(log_file, "w").close()
    except Exception:
        pass
    return RedirectResponse("/logs", status_code=303)


# --------------------------------------------------------------------------- #
# RSS Tracker API Endpoints                                                    #
# --------------------------------------------------------------------------- #

@app.post("/api/test-regex")
async def api_test_regex(request: Request, db: Session = Depends(get_db)):
    try:
        body = await request.json()
        pattern = body.get("pattern", "")
        replacement = body.get("replacement")
        text = body.get("text", "")
        mode = body.get("mode", "clean")
    except Exception:
        form = await request.form()
        pattern = form.get("title_regex_clean") or form.get("pattern") or ""
        replacement = form.get("title_transform_replace") or form.get("replacement")
        text = form.get("dirty_title") or form.get("text") or ""
        mode = "clean"

    if not pattern and mode != "clean":
        return JSONResponse({"result": "", "error": _t(db, "backend.pattern_empty")})

    res = test_regex(pattern, replacement, text, mode, lang=_get_lang_code(db))
    return JSONResponse(res)


@app.get("/api/fetch-feed-items")
def api_fetch_feed_items(url: str, custom_headers: Optional[str] = None, db: Session = Depends(get_db)):
    if not url or not url.strip():
        return JSONResponse({"items": [], "error": _t(db, "backend.url_empty")})

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    if custom_headers:
        for line in custom_headers.splitlines():
            line = line.strip()
            if line and ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip()] = v.strip()

    try:
        import feedparser
        import httpx
        with httpx.Client(timeout=15.0, follow_redirects=True, headers=headers) as client:
            resp = client.get(url)
            resp.raise_for_status()

        parsed = feedparser.parse(resp.text)
        if parsed.bozo and not parsed.entries:
            return JSONResponse({"items": [], "error": _t(db, "backend.rss_parse_error", error=parsed.bozo_exception)})

        items = []
        for entry in parsed.entries[:15]:
            content = ""
            for field in ("content", "summary", "description"):
                val = entry.get(field)
                if isinstance(val, list) and val:
                    content = val[0].get("value", "")
                elif isinstance(val, str):
                    content = val
                if content:
                    break

            items.append({
                "title": entry.get("title", _t(db, "common.no_title")),
                "content": content or _t(db, "common.no_description"),
                "link": entry.get("link", ""),
                "guid": entry.get("id") or entry.get("guid", ""),
            })

        return JSONResponse({"items": items, "error": None})
    except Exception as exc:
        return JSONResponse({"items": [], "error": str(exc)})


@app.get("/api/series/search")
def api_search_series(q: str = "", db: Session = Depends(get_db)):
    if not q or len(q.strip()) < 2:
        return []

    q_clean = q.strip().lower()

    # Search in HistoricoSerie
    hist_series = [
        row.nombre_limpio for row in db.query(HistoricoSerie)
        .filter(HistoricoSerie.nombre_limpio.ilike(f"%{q_clean}%")).all()
    ]

    # Search in SentItem
    active_series = set()
    active_rows = db.query(SentItem).filter(SentItem.title.ilike(f"%{q_clean}%")).all()
    for row in active_rows:
        parsed = parse_dirty_title_on_the_fly(row.title or "")
        if q_clean in parsed["serie_limpia"].lower():
            active_series.add(parsed["serie_limpia"])

    all_names = sorted(list(set(hist_series) | active_series))
    return [{"name": name} for name in all_names]


@app.get("/api/series/seasons")
def api_series_seasons(name: str, db: Session = Depends(get_db)):
    if not name:
        return []

    seasons = set()

    # From HistoricoSerie & HistoricoEnlace
    serie = db.query(HistoricoSerie).filter(HistoricoSerie.nombre_limpio == name).first()
    if serie:
        rows = db.query(HistoricoEnlace.temporada).filter(HistoricoEnlace.serie_id == serie.id).distinct().all()
        for r in rows:
            seasons.add(r[0])

    # From SentItem
    matching_items = db.query(SentItem).filter(SentItem.title.ilike(f"%{name}%")).all()
    for item in matching_items:
        parsed = parse_dirty_title_on_the_fly(item.title or "")
        if parsed["serie_limpia"].lower() == name.lower():
            seasons.add(parsed["temporada"])

    sorted_seasons = []
    has_null = False
    for s in seasons:
        if s is None:
            has_null = True
        else:
            sorted_seasons.append(s)
    sorted_seasons.sort()

    result = [{"value": s, "label": str(s)} for s in sorted_seasons]
    if has_null:
        result.append({"value": "null", "label": "null"})

    return result


@app.get("/api/series/episodes")
def api_series_episodes(name: str, season: Optional[str] = None, db: Session = Depends(get_db)):
    if not name:
        return []

    episodes = []

    # From HistoricoEnlace
    serie = db.query(HistoricoSerie).filter(HistoricoSerie.nombre_limpio == name).first()
    if serie:
        query = db.query(HistoricoEnlace).filter(HistoricoEnlace.serie_id == serie.id)
        if season is not None:
            if season == "null":
                query = query.filter(HistoricoEnlace.temporada.is_(None))
            else:
                try:
                    query = query.filter(HistoricoEnlace.temporada == int(season))
                except ValueError:
                    pass
        for e in query.all():
            episodes.append({
                "temporada": e.temporada,
                "episodio": e.episodio,
                "texto_original": e.texto_original,
                "url": e.url,
                "source": "historial",
                "feed_acronym": e.feed_acronym or "",
            })

    # From SentItem
    matching = db.query(SentItem, Feed.acronym, Feed.name).outerjoin(Feed, SentItem.feed_id == Feed.id).filter(SentItem.title.ilike(f"%{name}%")).all()
    for item, acronym, feed_name in matching:
        parsed = parse_dirty_title_on_the_fly(item.title or "")
        if parsed["serie_limpia"].lower() == name.lower():
            match_season = True
            if season is not None:
                if season == "null":
                    match_season = (parsed["temporada"] is None)
                else:
                    try:
                        match_season = (parsed["temporada"] == int(season))
                    except ValueError:
                        pass
            if match_season:
                episodes.append({
                    "temporada": parsed["temporada"],
                    "episodio": parsed["episodio"],
                    "texto_original": parsed["texto_original"],
                    "url": item.link,
                    "source": "reciente",
                    "feed_acronym": acronym or (feed_name[:4] if feed_name else "RSS"),
                })

    def sort_key(x):
        t = x.get("temporada")
        ep = x.get("episodio")
        return (0 if t is None else t, -1 if ep is None else ep, x["texto_original"])

    episodes.sort(key=sort_key)
    return episodes


@app.post("/api/sync-history")
def api_sync_history():
    cnt = sync_historical_db_job(force=True)
    return {"success": True, "synced": cnt}


@app.post("/api/clear-historical-db")
def api_clear_historical_db(db: Session = Depends(get_db)):
    try:
        db.query(HistoricoEnlace).delete()
        db.query(HistoricoSerie).delete()
        db.commit()
        return {"success": True, "message": _t(db, "backend.historical_cleared")}
    except Exception as exc:
        db.rollback()
        return JSONResponse({"success": False, "error": str(exc)}, status_code=500)


@app.get("/api/feeds")
def api_list_feeds(db: Session = Depends(get_db)):
    feeds = db.query(Feed).all()
    return [
        {
            "id": f.id,
            "name": f.name,
            "acronym": f.acronym,
            "url": f.url,
            "interval": f.interval,
            "enabled": f.enabled,
            "last_run": f.last_run.isoformat() if f.last_run else None,
            "last_error": f.last_error,
            "consecutive_errors": f.consecutive_errors,
        }
        for f in feeds
    ]


@app.get("/api/missing")
def api_list_missing(db: Session = Depends(get_db)):
    cleanup_missing_alerts(db)
    alerts = db.query(MissingAlert).order_by(MissingAlert.detected_at.desc()).all()
    return group_missing_alerts(alerts)


@app.get("/missing", response_class=HTMLResponse)
def missing_episodes_page(request: Request, db: Session = Depends(get_db)):
    return main_page(request, tab="missing", q=None, server=None, db=db)


# --------------------------------------------------------------------------- #
# Archive Candidates Views & APIs                                              #
# --------------------------------------------------------------------------- #

@app.get("/archive", response_class=HTMLResponse)
def archive_page(request: Request, server: Optional[str] = None, db: Session = Depends(get_db)):
    return main_page(request, tab="archive", q=None, server=server, db=db)


@app.get("/api/archive/candidates")
def api_get_archive_candidates(
    server: Optional[str] = None,
    tipo: Optional[str] = "todos",
    watched: bool = True,
    limit: int = 10,
    db: Session = Depends(get_db),
):
    servers = get_configured_plex_servers(db, check_online=False)
    s_name = server.strip() if isinstance(server, str) and server.strip() else (servers[0]["name"] if servers else "mi-servidor")
    return get_archive_candidates(s_name, tipo=tipo, watched=watched, limit=limit, db=db, lang=_get_lang_code(db))


@app.post("/api/archive/scan")
def api_scan_archive_candidates(
    server: Optional[str] = None,
    db: Session = Depends(get_db),
):
    servers = get_configured_plex_servers(db, check_online=False)
    s_name = server.strip() if isinstance(server, str) and server.strip() else (servers[0]["name"] if servers else "mi-servidor")
    res = scan_archive_candidates_for_server(s_name, lang=_get_lang_code(db))
    return res


@app.get("/api/archive/servers")
def api_get_archive_servers(db: Session = Depends(get_db)):
    return {"servers": get_configured_plex_servers(db, check_online=True)}


# --------------------------------------------------------------------------- #
# Seeding / Transmission Tracker Errors Views & APIs                           #
# --------------------------------------------------------------------------- #

def get_transmission_log_path(db: Optional[Session] = None) -> Optional[str]:
    candidates = []
    if db:
        try:
            cfg = db.get(GlobalConfig, "transmission_log_path")
            if cfg and cfg.value and cfg.value.strip():
                candidates.append(cfg.value.strip())
        except Exception:
            pass
    candidates.extend([
        "/app/logs/transmissiond.log",
        os.path.expanduser("~/logs/transmissiond.log"),
        "./data/transmissiond.log",
        "../logs/transmissiond.log",
    ])
    for path in candidates:
        if os.path.isfile(path):
            return path
    return None


def get_transmission_state_path() -> Optional[str]:
    candidates = [
        "/app/logs/.transmission_sent_torrents",
        os.path.expanduser("~/logs/.transmission_sent_torrents"),
        "./data/.transmission_sent_torrents",
    ]
    for path in candidates:
        if os.path.isfile(path):
            return path
    return None


def parse_transmission_seeding_errors(db: Optional[Session] = None, lang: str = "es") -> dict:
    log_path = get_transmission_log_path(db)
    if not log_path or not os.path.isfile(log_path):
        return {
            "status": "error",
            "message": translate(lang, "backend.transmission_log_not_found"),
            "items": [],
            "stats": {"total": 0, "unregistered": 0, "deleted": 0, "connection": 0, "other": 0},
            "log_info": {"path": log_path or translate(lang, "backend.not_found"), "exists": False, "mtime": "-", "size_kb": 0},
        }

    try:
        mtime = datetime.fromtimestamp(os.path.getmtime(log_path)).strftime("%d/%m/%Y %H:%M:%S")
        size_kb = round(os.path.getsize(log_path) / 1024, 1)
    except Exception:
        mtime = "-"
        size_kb = 0

    sent_torrents = set()
    state_path = get_transmission_state_path()
    if state_path and os.path.isfile(state_path):
        try:
            with open(state_path, "r", encoding="utf-8", errors="ignore") as sf:
                for line in sf:
                    l = line.strip()
                    if l and not l.startswith("#"):
                        sent_torrents.add(l)
        except Exception:
            pass

    pat = re.compile(
        r'^\[(?P<ts>[^\]]+)\]\s+(?P<torrent>.+?)\s+Tracker error:\s+\"(?P<error>[^\"]+)\"(?:\s+\((?P<source>[^)]+)\))?'
    )

    records = {}
    try:
        with open(log_path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                m = pat.search(line)
                if not m:
                    continue
                ts_str = m.group("ts").split(".")[0]
                torrent = m.group("torrent").strip()
                error = m.group("error").strip()
                source = (m.group("source") or "").strip()

                if torrent not in records:
                    records[torrent] = {
                        "torrent": torrent,
                        "error": error,
                        "source": source,
                        "first_ts": ts_str,
                        "last_ts": ts_str,
                        "count": 1,
                    }
                else:
                    records[torrent]["last_ts"] = ts_str
                    records[torrent]["error"] = error
                    records[torrent]["count"] += 1
    except Exception as exc:
        return {
            "status": "error",
            "message": translate(lang, "backend.log_read_error", error=exc),
            "items": [],
            "stats": {"total": 0, "unregistered": 0, "deleted": 0, "connection": 0, "other": 0},
            "log_info": {"path": log_path, "exists": True, "mtime": mtime, "size_kb": size_kb},
        }

    def _relative_time(dt_str: str) -> str:
        try:
            dt_obj = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
            diff = datetime.now() - dt_obj
            secs = int(diff.total_seconds())
            if secs < 0:
                return dt_str
            if secs < 60:
                return translate(lang, "backend.relative_seconds", count=secs)
            if secs < 3600:
                return translate(lang, "backend.relative_minutes", count=secs // 60)
            if secs < 86400:
                return translate(lang, "backend.relative_hours", count=secs // 3600)
            return translate(lang, "backend.relative_days", count=diff.days)
        except Exception:
            return dt_str

    def _hours_since_detection(dt_str: str) -> str:
        try:
            dt_obj = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
            diff = datetime.now() - dt_obj
            hrs = max(0, int(diff.total_seconds() // 3600))
            if hrs == 0:
                return translate(lang, "backend.detected_less_hour")
            elif hrs == 1:
                return translate(lang, "backend.detected_one_hour")
            else:
                return translate(lang, "backend.detected_hours", count=hrs)
        except Exception:
            return translate(lang, "backend.detected_recently")

    items = []
    unregistered_cnt = 0
    deleted_cnt = 0
    connection_cnt = 0
    other_cnt = 0

    for t, data in records.items():
        err = data["error"].lower()
        if any(w in err for w in ["not registered", "unregistered", "rejected", "no registrado"]):
            cat = "unregistered"
            cat_label = translate(lang, "backend.cat_unregistered")
            cat_class = "danger"
            unregistered_cnt += 1
        elif any(w in err for w in ["deleted", "eliminado", "has been deleted"]):
            cat = "deleted"
            cat_label = translate(lang, "backend.cat_deleted")
            cat_class = "warning"
            deleted_cnt += 1
        elif any(w in err for w in ["http", "response", "timeout", "timed out", "refused", "connect", "no response"]):
            cat = "connection"
            cat_label = "Red / HTTP"
            cat_class = "info"
            connection_cnt += 1
        else:
            cat = "other"
            cat_label = translate(lang, "backend.cat_other")
            cat_class = "secondary"
            other_cnt += 1

        is_notified = t in sent_torrents

        items.append({
            "torrent": t,
            "error": data["error"],
            "source": data["source"],
            "first_ts": data["first_ts"],
            "last_ts": data["last_ts"],
            "last_ts_relative": _relative_time(data["last_ts"]),
            "hours_since_detection": _hours_since_detection(data.get("first_ts") or data.get("last_ts") or ""),
            "count": data["count"],
            "category": cat,
            "category_label": cat_label,
            "category_class": cat_class,
            "notified": is_notified,
        })

    items.sort(key=lambda x: x["last_ts"], reverse=True)

    return {
        "status": "ok",
        "items": items,
        "stats": {
            "total": len(items),
            "unregistered": unregistered_cnt,
            "deleted": deleted_cnt,
            "connection": connection_cnt,
            "other": other_cnt,
        },
        "log_info": {
            "path": log_path,
            "exists": True,
            "mtime": mtime,
            "size_kb": size_kb,
        },
    }


@app.get("/seeding", response_class=HTMLResponse)
def seeding_page(request: Request, db: Session = Depends(get_db)):
    return main_page(request, tab="seeding", q=None, server=None, db=db)


async def get_qbittorrent_seeding_data(db: Session, force_refresh: bool = False) -> dict:
    qbt_url = ""
    qbt_user = ""
    qbt_pass = ""
    try:
        cfg_url = db.get(GlobalConfig, "qbittorrent_url")
        if cfg_url and cfg_url.value:
            qbt_url = cfg_url.value.strip()
        cfg_user = db.get(GlobalConfig, "qbittorrent_username")
        if cfg_user and cfg_user.value:
            qbt_user = cfg_user.value.strip()
        cfg_pass = db.get(GlobalConfig, "qbittorrent_password")
        if cfg_pass and cfg_pass.value:
            qbt_pass = cfg_pass.value.strip()
    except Exception as exc:
        logging.getLogger("trackertv").error("Error reading qbittorrent config: %s", exc)

    if not qbt_url:
        return {
            "status": "error",
            "message": _t(db, "backend.qbt_url_not_configured_settings"),
            "items": [],
            "stats": {"total": 0, "errors": 0},
            "server": {"connected": False, "url": ""},
        }

    client = QBittorrentClient(
        base_url=qbt_url,
        username=qbt_user,
        password=qbt_pass,
        timeout=8.0,
        lang=_get_lang_code(db),
    )
    if force_refresh:
        clear_qbittorrent_cache()

    return await client.get_seeding_overview(force_refresh=force_refresh)


@app.get("/api/seeding/torrents")
@app.get("/api/seeding/errors")
async def api_get_seeding_torrents(db: Session = Depends(get_db)):
    return await get_qbittorrent_seeding_data(db, force_refresh=False)


@app.post("/api/seeding/refresh")
async def api_refresh_seeding_torrents(db: Session = Depends(get_db)):
    return await get_qbittorrent_seeding_data(db, force_refresh=True)


@app.post("/api/seeding/delete")
async def api_delete_seeding_torrent(
    request: Request,
    hash: Optional[str] = Query(None),
    db: Session = Depends(get_db),
):
    try:
        body = await request.json()
    except Exception:
        body = {}
    torrent_hash = body.get("hash") or body.get("hashes") or hash
    if not torrent_hash or not str(torrent_hash).strip():
        return {"status": "error", "message": _t(db, "backend.hash_not_provided")}

    qbt_url = ""
    qbt_user = ""
    qbt_pass = ""
    try:
        cfg_url = db.get(GlobalConfig, "qbittorrent_url")
        if cfg_url and cfg_url.value:
            qbt_url = cfg_url.value.strip()
        cfg_user = db.get(GlobalConfig, "qbittorrent_username")
        if cfg_user and cfg_user.value:
            qbt_user = cfg_user.value.strip()
        cfg_pass = db.get(GlobalConfig, "qbittorrent_password")
        if cfg_pass and cfg_pass.value:
            qbt_pass = cfg_pass.value.strip()
    except Exception as exc:
        logging.getLogger("trackertv").error("Error reading qbittorrent config: %s", exc)

    if not qbt_url:
        return {"status": "error", "message": _t(db, "backend.qbt_url_not_configured")}

    client = QBittorrentClient(
        base_url=qbt_url,
        username=qbt_user,
        password=qbt_pass,
        timeout=8.0,
        lang=_get_lang_code(db),
    )
    # delete_files is ALWAYS False to only stop seeding without deleting file on disk
    return await client.delete_torrent(str(torrent_hash), delete_files=False)


@app.post("/api/missing/scan")
def api_scan_missing_episodes():
    new_cnt = scan_missing_episodes_job()
    return {"status": "ok", "new_alerts": new_cnt}


@app.post("/api/missing/dismiss_group")
def dismiss_missing_group(request_data: Dict = Body(default={}), ids: Optional[str] = Query(None), db: Session = Depends(get_db)):
    id_list = request_data.get("ids", [])
    if not id_list and ids:
        id_list = [int(i.strip()) for i in ids.split(",") if i.strip().isdigit()]

    if id_list:
        alerts = db.query(MissingAlert).filter(MissingAlert.id.in_(id_list)).all()
        for a in alerts:
            ep_val = a.episodio if a.episodio is not None else 0
            existing = db.query(DismissedMissingAlert).filter(
                func.lower(func.trim(DismissedMissingAlert.title_serie)) == a.title_serie.strip().lower(),
                DismissedMissingAlert.temporada == a.temporada,
                DismissedMissingAlert.episodio == ep_val,
                DismissedMissingAlert.torrent_link == a.torrent_link
            ).first()
            if not existing:
                db.add(DismissedMissingAlert(
                    title_serie=a.title_serie,
                    temporada=a.temporada,
                    episodio=ep_val,
                    torrent_link=a.torrent_link
                ))
        db.query(MissingAlert).filter(MissingAlert.id.in_(id_list)).delete(synchronize_session=False)
        db.commit()
    return {"status": "ok"}


@app.post("/api/missing/{id}/dismiss")
def dismiss_missing_alert(id: int, db: Session = Depends(get_db)):
    alert = db.get(MissingAlert, id)
    if alert:
        ep_val = alert.episodio if alert.episodio is not None else 0
        alerts = db.query(MissingAlert).filter(
            func.lower(func.trim(MissingAlert.title_serie)) == alert.title_serie.strip().lower(),
            MissingAlert.temporada == alert.temporada,
            MissingAlert.episodio == ep_val
        ).all()
        for a in alerts:
            existing = db.query(DismissedMissingAlert).filter(
                func.lower(func.trim(DismissedMissingAlert.title_serie)) == a.title_serie.strip().lower(),
                DismissedMissingAlert.temporada == a.temporada,
                DismissedMissingAlert.episodio == ep_val,
                DismissedMissingAlert.torrent_link == a.torrent_link
            ).first()
            if not existing:
                db.add(DismissedMissingAlert(
                    title_serie=a.title_serie,
                    temporada=a.temporada,
                    episodio=ep_val,
                    torrent_link=a.torrent_link
                ))
        db.query(MissingAlert).filter(
            func.lower(func.trim(MissingAlert.title_serie)) == alert.title_serie.strip().lower(),
            MissingAlert.temporada == alert.temporada,
            MissingAlert.episodio == ep_val
        ).delete(synchronize_session=False)
        db.commit()
    return {"status": "ok"}


@app.post("/api/config/test-telegram")
def test_telegram(db: Session = Depends(get_db)):
    cfg = _get_global_config_dict(db)
    token = cfg.get("telegram_token", "")
    chat_id = cfg.get("chat_id", "")
    if not token or not chat_id:
        return {"status": "error", "message": _t(db, "backend.telegram_missing_credentials")}

    sent = send_telegram_message(token, chat_id, _t(db, "telegram.test_message"))
    if sent:
        return {"status": "ok", "message": _t(db, "backend.telegram_test_sent")}
    return {"status": "error", "message": _t(db, "backend.telegram_api_error")}


# --------------------------------------------------------------------------- #
# LibPlex Catalog API Endpoints                                               #
# --------------------------------------------------------------------------- #

@app.get("/api/search")
def search_catalog(
    q: Optional[str] = Query(None),
    fuente: Optional[str] = Query(None),
    tipo: Optional[str] = Query(None),
    visto: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(100, ge=1, le=500),
    db: Session = Depends(get_db),
):
    query = db.query(CatalogItem)

    if q and q.strip():
        term = f"%{q.strip()}%"
        query = query.filter(
            (CatalogItem.titulo_serie_pelicula.like(term))
            | (CatalogItem.titulo_episodio.like(term))
        )

    if fuente and fuente.strip():
        query = query.filter(CatalogItem.fuente == fuente.strip())

    if tipo and tipo.strip():
        query = query.filter(CatalogItem.tipo == tipo.strip())

    if visto in ("0", "1"):
        query = query.filter(CatalogItem.visto == int(visto))

    total = query.count()
    items = (
        query.order_by(
            CatalogItem.tipo, CatalogItem.titulo_serie_pelicula, CatalogItem.temporada, CatalogItem.episodio
        )
        .offset((page - 1) * limit)
        .limit(limit)
        .all()
    )

    results = []
    for item in items:
        results.append({
            "id": item.id,
            "fuente": item.fuente,
            "tipo": item.tipo,
            "titulo_serie_pelicula": item.titulo_serie_pelicula,
            "temporada": item.temporada,
            "episodio": item.episodio,
            "titulo_episodio": item.titulo_episodio,
            "visto": item.visto,
            "extraido_en": item.extraido_en,
            "ano": item.ano,
            "fecha_emision": item.fecha_emision,
        })

    return {
        "results": results,
        "total": total,
        "page": page,
        "limit": limit,
        "pages": (total + limit - 1) // limit if total > 0 else 0,
    }


@app.get("/api/recent")
def get_recent_items(
    fuente: Optional[str] = Query(None),
    tipo: Optional[str] = Query(None),
    visto: Optional[str] = Query(None),
    limit: int = Query(10, ge=1, le=50),
    db: Session = Depends(get_db),
):
    sql = """
        SELECT 
            c.id, c.fuente, c.tipo, c.titulo_serie_pelicula, 
            c.temporada, c.episodio, c.titulo_episodio, c.visto, 
            c.extraido_en, c.ano,
            COALESCE(NULLIF(c.fecha_emision, ''), NULLIF(a.fecha_emision, ''), '') as fecha_emision,
            a.duracion
        FROM catalog c
        LEFT JOIN episode_airdates_cache a 
               ON c.titulo_serie_pelicula = a.titulo_serie 
              AND c.temporada = a.temporada 
              AND c.episodio = a.episodio
    """
    where_clauses = ["COALESCE(NULLIF(c.fecha_emision, ''), NULLIF(a.fecha_emision, ''), '9999-99-99') <= date('now')"]
    params = {}

    if fuente and fuente.strip():
        where_clauses.append("c.fuente = :fuente")
        params["fuente"] = fuente.strip()

    if tipo and tipo.strip():
        where_clauses.append("c.tipo = :tipo")
        params["tipo"] = tipo.strip()

    if visto in ("0", "1"):
        where_clauses.append("c.visto = :visto")
        params["visto"] = int(visto)

    if where_clauses:
        sql += " WHERE " + " AND ".join(where_clauses)

    sql += " ORDER BY COALESCE(NULLIF(c.fecha_emision, ''), NULLIF(a.fecha_emision, ''), '0000-00-00') DESC, c.ano DESC, c.id DESC LIMIT :limit"
    params["limit"] = limit

    result_rows = db.execute(text(sql), params).fetchall()

    results = []
    for r in result_rows:
        results.append({
            "id": r[0],
            "fuente": r[1],
            "tipo": r[2],
            "titulo": r[3],
            "titulo_serie_pelicula": r[3],
            "temporada": r[4],
            "episodio": r[5],
            "titulo_episodio": r[6],
            "visto": r[7],
            "extraido_en": r[8],
            "ano": r[9],
            "fecha_emision": r[10],
            "duracion": r[11],
        })

    return {"results": results, "total": len(results)}


@app.get("/api/series")
def get_series_list(
    q: Optional[str] = Query(None),
    fuente: Optional[str] = Query(None),
    estado: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    limit: int = Query(50, ge=1, le=200),
    db: Session = Depends(get_db),
):
    query = db.query(CatalogItem).filter(CatalogItem.tipo == "episodio")

    if q and q.strip():
        term = f"%{q.strip()}%"
        query = query.filter(
            (CatalogItem.titulo_serie_pelicula.like(term))
            | (CatalogItem.titulo_episodio.like(term))
        )

    if fuente and fuente.strip():
        query = query.filter(CatalogItem.fuente == fuente.strip())

    eps = query.order_by(CatalogItem.titulo_serie_pelicula, CatalogItem.id).all()

    by_title = {}
    for ep in eps:
        by_title.setdefault(ep.titulo_serie_pelicula, []).append(ep)

    all_series = []
    for title, ep_list in by_title.items():
        # Convert ORM instances to dicts or list format expected by partition_series_episodes
        ep_dicts = [
            {
                "id": e.id,
                "fuente": e.fuente,
                "tipo": e.tipo,
                "titulo_serie_pelicula": e.titulo_serie_pelicula,
                "temporada": e.temporada,
                "episodio": e.episodio,
                "titulo_episodio": e.titulo_episodio,
                "visto": e.visto,
                "ano": e.ano,
                "extraido_en": e.extraido_en,
                "fecha_emision": e.fecha_emision,
            }
            for e in ep_list
        ]
        clusters = partition_series_episodes(ep_dicts)

        for instance_id, start_y, cl_eps in clusters:
            num_temp = len(set(e["temporada"] for e in cl_eps if e["temporada"] is not None))
            total_ep = len(cl_eps)
            vistos = sum(1 for e in cl_eps if e["visto"] == 1)
            porcentaje = int(round((vistos / total_ep) * 100)) if total_ep > 0 else 0
            fuentes = list(set(e["fuente"] for e in cl_eps if e["fuente"]))

            cl_years = [e["ano"] for e in cl_eps if e["ano"] is not None]
            min_y = min(cl_years) if cl_years else start_y
            max_y = max(cl_years) if cl_years else start_y

            anos_str = None
            if min_y and max_y:
                anos_str = f"{min_y}" if min_y == max_y else f"{min_y} - {max_y}"
            elif min_y:
                anos_str = f"{min_y}"
            elif max_y:
                anos_str = f"{max_y}"

            year_cache = db.get(SeriesYearsCache, title)
            if year_cache and year_cache.anos:
                anos_str = year_cache.anos

            status_code = "completada" if vistos == total_ep else ("en_progreso" if vistos > 0 else "pendiente")

            if estado and estado.strip() and status_code != estado.strip():
                continue

            all_series.append({
                "titulo_serie": title,
                "instance_id": instance_id,
                "ano_inicio": min_y,
                "num_temporadas": num_temp,
                "total_episodios": total_ep,
                "vistos": vistos,
                "porcentaje": porcentaje,
                "fuentes": fuentes,
                "estado": status_code,
                "anos": anos_str or "",
            })

    all_series.sort(key=lambda s: (s["titulo_serie"].lower(), s["instance_id"]))
    total_series = len(all_series)
    offset = (page - 1) * limit
    paged_results = all_series[offset : offset + limit]

    return {
        "results": paged_results,
        "total": total_series,
        "page": page,
        "limit": limit,
        "pages": (total_series + limit - 1) // limit if total_series > 0 else 0,
    }


@app.get("/api/series/detail")
def get_series_detail(
    titulo: str = Query(...),
    fuente: Optional[str] = Query(None),
    ano: Optional[int] = Query(None),
    instance: Optional[int] = Query(None),
    db: Session = Depends(get_db),
):
    resolve_and_cache_episode_airdates(titulo)

    query = db.query(CatalogItem).filter(
        CatalogItem.tipo == "episodio",
        CatalogItem.titulo_serie_pelicula == titulo
    )
    if fuente and fuente.strip():
        query = query.filter(CatalogItem.fuente == fuente.strip())

    items = query.order_by(CatalogItem.id).all()
    if not items:
        raise HTTPException(status_code=404, detail=_t(db, "backend.no_episodes_for", title=titulo))

    ep_dicts = []
    for item in items:
        air_cache = db.get(EpisodeAirdatesCache, (titulo, item.temporada or 0, item.episodio or 0))
        fecha_emision = item.fecha_emision or (air_cache.fecha_emision if air_cache else "")
        duracion = air_cache.duracion if air_cache else None

        ep_dicts.append({
            "id": item.id,
            "fuente": item.fuente,
            "tipo": item.tipo,
            "titulo_serie_pelicula": item.titulo_serie_pelicula,
            "temporada": item.temporada,
            "episodio": item.episodio,
            "titulo_episodio": item.titulo_episodio,
            "visto": item.visto,
            "ano": item.ano,
            "extraido_en": item.extraido_en,
            "fecha_emision": fecha_emision,
            "duracion": duracion,
        })

    clusters = partition_series_episodes(ep_dicts)

    selected_eps = ep_dicts
    matched_start_year = None
    matched_instance = 0

    if instance is not None and 0 <= instance < len(clusters):
        matched_instance = clusters[instance][0]
        matched_start_year = clusters[instance][1]
        selected_eps = clusters[instance][2]
    elif ano is not None:
        for inst_id, start_y, cl_eps in clusters:
            cl_years = [e["ano"] for e in cl_eps if e["ano"] is not None]
            if start_y == ano or (cl_years and ano in cl_years) or (cl_years and abs(min(cl_years) - ano) <= 3):
                selected_eps = cl_eps
                matched_start_year = start_y
                matched_instance = inst_id
                break
    elif len(clusters) == 1:
        matched_instance = clusters[0][0]
        matched_start_year = clusters[0][1]
        selected_eps = clusters[0][2]

    selected_eps.sort(key=lambda c: (c["temporada"] if c["temporada"] is not None else 999, c["episodio"] if c["episodio"] is not None else 999))

    temporadas_dict = {}
    vistos = 0
    fuentes_set = set()

    for r in selected_eps:
        fuentes_set.add(r["fuente"])
        if r["visto"] == 1:
            vistos += 1

        temp_key = _t(db, "common.season", season=r["temporada"]) if r["temporada"] is not None else _t(db, "common.specials")
        if temp_key not in temporadas_dict:
            temporadas_dict[temp_key] = []

        temporadas_dict[temp_key].append({
            "id": r["id"],
            "fuente": r["fuente"],
            "episodio": r["episodio"],
            "titulo_episodio": r["titulo_episodio"] or _t(db, "common.no_title_episode"),
            "visto": r["visto"],
            "extraido_en": r["extraido_en"],
            "fecha_emision": r["fecha_emision"],
            "duracion": r["duracion"],
            "ano": r["ano"],
        })

    total_ep = len(selected_eps)
    porcentaje = int(round((vistos / total_ep) * 100)) if total_ep > 0 else 0

    year_cache = db.get(SeriesYearsCache, titulo)
    anos_display = year_cache.anos if year_cache else (str(matched_start_year) if matched_start_year else "")

    return {
        "titulo_serie": titulo,
        "instance_id": matched_instance,
        "ano_inicio": matched_start_year,
        "anos": anos_display,
        "num_temporadas": len(temporadas_dict),
        "total_episodios": total_ep,
        "vistos": vistos,
        "porcentaje": porcentaje,
        "fuentes": list(fuentes_set),
        "temporadas": temporadas_dict,
    }


@app.get("/api/fuentes")
@app.get("/api/sources")
def get_sources(db: Session = Depends(get_db)):
    sources = [r[0] for r in db.query(CatalogItem.fuente).distinct().all() if r[0]]
    result = []
    for s in sorted(sources):
        cnt = db.query(CatalogItem).filter(CatalogItem.fuente == s).count()
        pelis = db.query(CatalogItem).filter(CatalogItem.fuente == s, CatalogItem.tipo == "pelicula").count()
        eps = db.query(CatalogItem).filter(CatalogItem.fuente == s, CatalogItem.tipo == "episodio").count()
        max_ext = db.query(CatalogItem.extraido_en).filter(CatalogItem.fuente == s).order_by(CatalogItem.id.desc()).first()
        result.append({
            "fuente": s,
            "total_registros": cnt,
            "total_peliculas": pelis,
            "total_episodios": eps,
            "ultima_actualizacion": max_ext[0] if max_ext else "",
        })
    return result


@app.get("/api/recommend")
def get_recommendation(
    fuente: Optional[str] = Query(None),
    tipo: Optional[str] = Query(None),
    db: Session = Depends(get_db),
):
    candidates = []

    # In-progress series: next unwatched episode
    if not tipo or tipo == "episodio":
        series_titles = [
            r[0] for r in db.query(CatalogItem.titulo_serie_pelicula)
            .filter(CatalogItem.tipo == "episodio")
            .distinct().all()
        ]

        for stitle in series_titles:
            eps_query = db.query(CatalogItem).filter(CatalogItem.tipo == "episodio", CatalogItem.titulo_serie_pelicula == stitle)
            if fuente and fuente.strip():
                eps_query = eps_query.filter(CatalogItem.fuente == fuente.strip())
            eps = eps_query.all()
            if not eps:
                continue

            vistos = sum(1 for e in eps if e.visto == 1)
            if 0 < vistos < len(eps):
                next_ep = (
                    eps_query.filter(CatalogItem.visto == 0)
                    .order_by(CatalogItem.temporada, CatalogItem.episodio)
                    .first()
                )
                if next_ep:
                    air_cache = db.get(EpisodeAirdatesCache, (stitle, next_ep.temporada or 0, next_ep.episodio or 0))
                    candidates.append({
                        "id": next_ep.id,
                        "fuente": next_ep.fuente,
                        "tipo": next_ep.tipo,
                        "titulo": next_ep.titulo_serie_pelicula,
                        "temporada": next_ep.temporada,
                        "episodio": next_ep.episodio,
                        "titulo_episodio": next_ep.titulo_episodio or "",
                        "extraido_en": next_ep.extraido_en,
                        "fecha_emision": air_cache.fecha_emision if air_cache else "",
                        "duracion": air_cache.duracion if air_cache else None,
                    })

    # Movies unwatched
    if not tipo or tipo == "pelicula":
        mov_query = db.query(CatalogItem).filter(CatalogItem.tipo == "pelicula", CatalogItem.visto == 0)
        if fuente and fuente.strip():
            mov_query = mov_query.filter(CatalogItem.fuente == fuente.strip())
        movies = mov_query.order_by(CatalogItem.id.desc()).limit(15).all()

        for m in movies:
            candidates.append({
                "id": m.id,
                "fuente": m.fuente,
                "tipo": m.tipo,
                "titulo": m.titulo_serie_pelicula,
                "temporada": None,
                "episodio": None,
                "titulo_episodio": "",
                "extraido_en": m.extraido_en,
                "fecha_emision": m.fecha_emision or "",
                "duracion": None,
            })

    # Unstarted series S1E1 fallback
    if not candidates and (not tipo or tipo == "episodio"):
        series_titles = [
            r[0] for r in db.query(CatalogItem.titulo_serie_pelicula)
            .filter(CatalogItem.tipo == "episodio")
            .distinct().all()
        ]
        for stitle in series_titles:
            eps_query = db.query(CatalogItem).filter(CatalogItem.tipo == "episodio", CatalogItem.titulo_serie_pelicula == stitle)
            if fuente and fuente.strip():
                eps_query = eps_query.filter(CatalogItem.fuente == fuente.strip())
            eps = eps_query.all()
            if eps and all(e.visto == 0 for e in eps):
                first_ep = eps_query.order_by(CatalogItem.temporada, CatalogItem.episodio).first()
                if first_ep:
                    air_cache = db.get(EpisodeAirdatesCache, (stitle, first_ep.temporada or 0, first_ep.episodio or 0))
                    candidates.append({
                        "id": first_ep.id,
                        "fuente": first_ep.fuente,
                        "tipo": first_ep.tipo,
                        "titulo": first_ep.titulo_serie_pelicula,
                        "temporada": first_ep.temporada,
                        "episodio": first_ep.episodio,
                        "titulo_episodio": first_ep.titulo_episodio or "",
                        "extraido_en": first_ep.extraido_en,
                        "fecha_emision": air_cache.fecha_emision if air_cache else "",
                        "duracion": air_cache.duracion if air_cache else None,
                    })

    candidates.sort(key=lambda r: (r.get("fecha_emision") or "0000-00-00", r.get("extraido_en") or ""), reverse=True)
    return {"results": candidates}


@app.get("/api/plex/servers-status")
def get_plex_servers_status(db: Session = Depends(get_db)):
    cfg = _get_global_config_dict(db)
    api_enabled = str(cfg.get("plex_api_enabled") or "false").lower() in ("true", "1")
    raw_servers = cfg.get("plex_servers", "[]")
    try:
        clean_raw = (raw_servers or "[]").strip().strip("'\"")
        configured_servers = json.loads(clean_raw)
        if isinstance(configured_servers, str):
            configured_servers = json.loads(configured_servers)
        if not isinstance(configured_servers, list):
            configured_servers = []
    except Exception:
        configured_servers = []

    db_sources = [r[0].lower().strip() for r in db.query(CatalogItem.fuente).distinct().all() if r[0]]

    all_names = set()
    for srv in configured_servers:
        if srv.get("name"):
            all_names.add(srv["name"].lower().strip())
    for s in db_sources:
        all_names.add(s)

    status_list = []
    for s_name in sorted(list(all_names)):
        cfg_srv = next((s for s in configured_servers if s.get("name", "").lower().strip() == s_name), None)
        url = cfg_srv.get("url", "") if cfg_srv else ""
        token = cfg_srv.get("token", "") if cfg_srv else ""

        api_online = False
        api_msg = ""
        if api_enabled and url:
            api_online, api_msg = check_plex_server_online(url, token, timeout=4.0, lang=_get_lang_code(db))

        csv_available = False
        for d in ["./data", "/app/data"]:
            if os.path.exists(d):
                for f in os.listdir(d):
                    if f.endswith(".csv"):
                        f_src = f.lower().replace("_catalog.csv", "").replace(".csv", "").strip()
                        if f_src == s_name:
                            csv_available = True
                            break
            if csv_available:
                break

        item_count = db.query(CatalogItem).filter(CatalogItem.fuente == s_name).count()

        if api_online and csv_available:
            status_code = "api_csv"
            status_label = "API Token + CSV"
        elif api_online:
            status_code = "api_only"
            status_label = "API Token"
        elif csv_available:
            status_code = "csv_only"
            status_label = "CSV (Fallback)"
        elif item_count > 0:
            status_code = "cache_only"
            status_label = _t(db, "libplex.status_cache")
        else:
            status_code = "offline"
            status_label = _t(db, "libplex.status_offline")

        status_list.append({
            "name": s_name,
            "api_enabled": api_enabled,
            "api_online": api_online,
            "api_msg": api_msg,
            "csv_available": csv_available,
            "item_count": item_count,
            "status_code": status_code,
            "status_label": status_label,
        })

    return {"servers": status_list}


@app.post("/api/reload")
@app.post("/api/catalog/reload")
def reload_catalog(db: Session = Depends(get_db)):
    try:
        cnt = sync_plex_catalog()
        threading.Thread(target=background_resolve_all_metadata, daemon=True).start()
        return {"status": "success", "indexed_count": cnt, "message": _t(db, "backend.catalog_reloaded", count=cnt)}
    except Exception as e:
        return JSONResponse(status_code=500, content={"status": "error", "message": str(e)})


@app.get("/favicon.svg")
def get_favicon_svg():
    fav_path = "static/favicon.svg"
    if not os.path.exists(fav_path):
        fav_path = "../libplex/favicon.svg"
    if os.path.exists(fav_path):
        return FileResponse(fav_path, media_type="image/svg+xml")
    raise HTTPException(status_code=404, detail="favicon.svg not found")


@app.get("/favicon.ico")
def get_favicon_ico():
    return get_favicon_svg()
