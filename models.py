"""
models.py - SQLAlchemy ORM models for TrackerTV unified app.
"""

import os
import sqlite3
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Integer,
    BigInteger,
    String,
    Text,
    create_engine,
    ForeignKey,
    Index,
)
from sqlalchemy.orm import DeclarativeBase, sessionmaker

os.makedirs("data", exist_ok=True)
DATABASE_URL = "sqlite:///./data/trackertv.db"

engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False},
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    pass


class CatalogItem(Base):
    """Catalog item imported from Plex CSV exports."""
    __tablename__ = "catalog"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    fuente: str = Column(String(100), index=True)
    tipo: str = Column(String(50), index=True)  # pelicula / episodio
    titulo_serie_pelicula: str = Column(String(255), index=True, nullable=False)
    temporada: Optional[int] = Column(Integer, nullable=True)
    episodio: Optional[int] = Column(Integer, nullable=True)
    titulo_episodio: Optional[str] = Column(String(255), nullable=True)
    visto: int = Column(Integer, default=0, index=True)
    ano: Optional[int] = Column(Integer, nullable=True, index=True)
    fecha_emision: Optional[str] = Column(String(50), nullable=True)
    extraido_en: Optional[str] = Column(String(50), nullable=True)

    __table_args__ = (
        Index("idx_catalog_lookup", "titulo_serie_pelicula", "temporada", "episodio"),
    )


class SeriesYearsCache(Base):
    """Cache table for series years resolved from TVMaze."""
    __tablename__ = "series_years_cache"

    titulo_serie: str = Column(String(255), primary_key=True)
    anos: str = Column(String(100), nullable=True)


class EpisodeAirdatesCache(Base):
    """Cache table for episode air dates & duration."""
    __tablename__ = "episode_airdates_cache"

    titulo_serie: str = Column(String(255), primary_key=True)
    temporada: int = Column(Integer, primary_key=True)
    episodio: int = Column(Integer, primary_key=True)
    fecha_emision: Optional[str] = Column(String(50), nullable=True)
    duracion: Optional[int] = Column(Integer, nullable=True)


class Feed(Base):
    """RSS Feed / Torrent Tracker configuration."""
    __tablename__ = "feeds"

    id: int = Column(Integer, primary_key=True, autoincrement=True, index=True)
    name: str = Column(String(255), nullable=False)
    acronym: Optional[str] = Column(String(20), nullable=True)
    url: str = Column(Text, nullable=False)
    interval: int = Column(Integer, default=60, nullable=False)  # minutes

    # Regex & transformation fields
    title_regex_clean: Optional[str] = Column(Text, nullable=True)
    title_transform_regex: Optional[str] = Column(Text, nullable=True)
    title_transform_replace: Optional[str] = Column(Text, nullable=True)
    size_regex_extract: Optional[str] = Column(Text, nullable=True)
    link_transform_regex: Optional[str] = Column(Text, nullable=True)
    link_transform_replace: Optional[str] = Column(Text, nullable=True)
    link_use_guid: bool = Column(Boolean, default=False, nullable=False)
    link_guid_prefix: Optional[str] = Column(Text, nullable=True)
    custom_headers: Optional[str] = Column(Text, nullable=True)

    # Telegram credentials override per feed
    telegram_token: Optional[str] = Column(Text, nullable=True)
    chat_id: Optional[str] = Column(Text, nullable=True)

    # State & stats
    last_pub_date: Optional[datetime] = Column(DateTime, nullable=True)
    last_run: Optional[datetime] = Column(DateTime, nullable=True)
    last_error: Optional[str] = Column(Text, nullable=True)
    consecutive_errors: int = Column(Integer, default=0, nullable=False)
    enabled: bool = Column(Boolean, default=True, nullable=False)


class GlobalConfig(Base):
    """Key-value application settings."""
    __tablename__ = "global_config"

    key: str = Column(String(100), primary_key=True)
    value: Optional[str] = Column(Text, nullable=True)


class RegistrationSite(Base):
    """Site watched for a change from its usual page (possible registration opening).

    The first successful check stores the baseline hash of the normalised page
    without alerting. Later checks compare against that baseline: a confirmed
    change is treated as a possible registration opening and notified via
    Telegram, and the new page becomes the baseline.
    """
    __tablename__ = "registration_sites"

    id: int = Column(Integer, primary_key=True, autoincrement=True, index=True)
    name: str = Column(String(255), nullable=False)
    url: str = Column(Text, nullable=False)
    enabled: bool = Column(Boolean, default=True, nullable=False)
    # One regex per line, removed from the normalised page before hashing.
    ignore_patterns: Optional[str] = Column(Text, nullable=True)

    # State: unknown (no baseline yet) / unchanged / changed / error / unstable
    status: str = Column(String(20), default="unknown", nullable=False)
    baseline_hash: Optional[str] = Column(String(64), nullable=True)
    last_hash: Optional[str] = Column(String(64), nullable=True)
    last_checked_at: Optional[datetime] = Column(DateTime, nullable=True)
    last_changed_at: Optional[datetime] = Column(DateTime, nullable=True)
    last_error: Optional[str] = Column(Text, nullable=True)
    created_at: datetime = Column(DateTime, default=datetime.now, nullable=False)


class SentItem(Base):
    """Deduplication tracker for processed RSS entries."""
    __tablename__ = "sent_items"

    id: int = Column(Integer, primary_key=True, autoincrement=True, index=True)
    feed_id: int = Column(Integer, index=True, nullable=False)
    link: str = Column(Text, index=True, nullable=False)
    title: Optional[str] = Column(Text, nullable=True)
    sent_at: datetime = Column(DateTime, default=datetime.now, nullable=False)


class HistoricoSerie(Base):
    """Tracked clean TV series names in RSS history."""
    __tablename__ = "historico_series"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    nombre_limpio: str = Column(String(255), unique=True, nullable=False, index=True)


class HistoricoEnlace(Base):
    """Parsed RSS torrent release items."""
    __tablename__ = "historico_enlaces"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    serie_id: int = Column(Integer, ForeignKey("historico_series.id"), nullable=False, index=True)
    temporada: Optional[int] = Column(Integer, nullable=True)
    episodio: Optional[int] = Column(Integer, nullable=True)
    texto_original: str = Column(Text, nullable=False)
    url: str = Column(Text, nullable=False)
    feed_acronym: Optional[str] = Column(String(50), nullable=True)
    created_at: datetime = Column(DateTime, default=datetime.now)

    __table_args__ = (
        Index("idx_hist_enlaces_lookup", "serie_id", "temporada", "episodio"),
    )


class MissingAlert(Base):
    """Notifications & alerts triggered when an RSS episode is missing from Plex."""
    __tablename__ = "missing_alerts"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    title_serie: str = Column(String(255), index=True, nullable=False)
    temporada: int = Column(Integer, nullable=False)
    episodio: int = Column(Integer, nullable=False)
    torrent_title: str = Column(Text, nullable=False)
    torrent_link: str = Column(Text, nullable=False)
    feed_name: str = Column(String(100), nullable=False)
    feed_acronym: Optional[str] = Column(String(50), nullable=True)
    size_str: Optional[str] = Column(String(50), nullable=True)
    detected_at: datetime = Column(DateTime, default=datetime.now)
    notified_telegram: bool = Column(Boolean, default=False)


class DismissedMissingAlert(Base):
    """Missing episode alerts dismissed by the user so they are not re-flagged in future scans."""
    __tablename__ = "dismissed_missing_alerts"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    title_serie: str = Column(String(255), index=True, nullable=False)
    temporada: int = Column(Integer, nullable=False)
    episodio: int = Column(Integer, nullable=False)
    torrent_link: Optional[str] = Column(Text, nullable=True)
    dismissed_at: datetime = Column(DateTime, default=datetime.now)

    __table_args__ = (
        Index("idx_dismissed_missing_lookup", "title_serie", "temporada", "episodio"),
    )


class ArchiveCandidate(Base):
    """Media candidates for archiving found on Plex servers."""
    __tablename__ = "archive_candidates"

    id: int = Column(Integer, primary_key=True, autoincrement=True)
    server_name: str = Column(String(100), index=True, nullable=False)
    tipo: str = Column(String(50), index=True, nullable=False)  # 'pelicula' / 'serie'
    title: str = Column(String(255), nullable=False)
    year: Optional[int] = Column(Integer, nullable=True)
    added_at: int = Column(Integer, index=True, nullable=False)  # unix timestamp
    size_bytes: int = Column(BigInteger, default=0)
    file_path: str = Column(Text, nullable=False)
    extra_info: Optional[str] = Column(String(255), nullable=True)  # e.g. "42 eps (5 temp)"
    is_archived: bool = Column(Boolean, default=False, index=True)  # True if NOT in /video/
    is_watched: bool = Column(Boolean, default=True, index=True)  # True if watched / 100% watched
    scanned_at: datetime = Column(DateTime, default=datetime.now)

    __table_args__ = (
        Index("idx_archive_server_archived_added", "server_name", "is_archived", "is_watched", "tipo", "added_at"),
    )


def init_db() -> None:
    """Create all tables and seed default configurations if not existing."""
    Base.metadata.create_all(bind=engine)

    # Migrations check
    try:
        conn = sqlite3.connect("./data/trackertv.db")
        cursor = conn.cursor()
        cursor.execute("PRAGMA table_info(feeds)")
        feed_cols = [row[1] for row in cursor.fetchall()]
        for col in ("telegram_token", "chat_id", "acronym", "title_transform_regex", "title_transform_replace", "link_guid_prefix", "custom_headers"):
            if col not in feed_cols:
                cursor.execute(f"ALTER TABLE feeds ADD COLUMN {col} TEXT")
                conn.commit()
        if "link_use_guid" not in feed_cols:
            cursor.execute("ALTER TABLE feeds ADD COLUMN link_use_guid INTEGER DEFAULT 0")
        cursor.execute("PRAGMA table_info(missing_alerts)")
        missing_cols = [row[1] for row in cursor.fetchall()]
        if "feed_acronym" not in missing_cols:
            cursor.execute("ALTER TABLE missing_alerts ADD COLUMN feed_acronym TEXT")
            conn.commit()
        cursor.execute("PRAGMA table_info(archive_candidates)")
        archive_cols = [row[1] for row in cursor.fetchall()]
        if "is_watched" not in archive_cols:
            cursor.execute("ALTER TABLE archive_candidates ADD COLUMN is_watched INTEGER DEFAULT 1")
            conn.commit()
        cursor.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_sent_items_feed_link ON sent_items(feed_id, link)")
        conn.commit()
    except Exception as exc:
        print(f"Migration error: {exc}")
    finally:
        try:
            conn.close()
        except Exception:
            pass

    db = SessionLocal()
    try:
        defaults = {
            "telegram_token": "",
            "chat_id": "",
            "check_interval": "60",
            "max_items_per_message": "100",
            "history_limit": "20000",
            "history_limit_total": "10000",
            "silent_mode_start": "",
            "silent_mode_end": "",
            "run_on_startup": "true",
            "lang": "es",
            "language": "es",
            "notify_missing_only": "false",
            "notify_all_rss": "true",
            "openrouter_api_key": "",
            "openrouter_model": "qwen/qwen3.6-35b-a3b",
            "sync_history_enabled": "true",
            "notify_missing_telegram": "false",
            "missing_scan_time": "09:00",
            "plex_data_folder": "./data",
            "plex_api_enabled": "false",
            "plex_servers": '[{"name": "mi-servidor", "url": "", "token": ""}]',
            "plex_sync_interval": "60",
            "qbittorrent_url": "http://192.168.1.100:8080",
            "qbittorrent_username": "admin",
            "qbittorrent_password": "",
            "registration_check_interval": "30",
            "registration_chat_id": "",
            "registration_alert_in_silent_mode": "true",
        }
        for k, v in defaults.items():
            row = db.get(GlobalConfig, k)
            if not row:
                db.add(GlobalConfig(key=k, value=v))
        db.commit()
    except Exception as exc:
        print(f"Error seeding init_db: {exc}")
    finally:
        db.close()

