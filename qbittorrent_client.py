"""
qbittorrent_client.py - Asynchronous qBittorrent Web API v2 Client for TrackerTV.
Provides connection testing, torrent seeding status, tracker error detection,
and robust session handling.
"""

import asyncio
import json
import logging
import os
import re
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import httpx

from translations import normalize_lang, translate

logger = logging.getLogger("trackertv.qbittorrent")

SNAPSHOT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "qbittorrent_snapshot.json")


def load_persisted_snapshot() -> Optional[Dict[str, Any]]:
    """Load last successful seeding overview snapshot from disk."""
    if os.path.exists(SNAPSHOT_FILE):
        try:
            with open(SNAPSHOT_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as exc:
            logger.warning("Could not read qbittorrent snapshot file: %s", exc)
    return None


def save_persisted_snapshot(data: Dict[str, Any]) -> None:
    """Save successful seeding overview snapshot to disk."""
    try:
        os.makedirs(os.path.dirname(SNAPSHOT_FILE), exist_ok=True)
        with open(SNAPSHOT_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
    except Exception as exc:
        logger.warning("Could not write qbittorrent snapshot file: %s", exc)


# In-memory cache for seeding overview data
_CACHE: Dict[str, Any] = {
    "timestamp": 0.0,
    "ttl": 45.0,  # seconds
    "data": None,
}


def clean_tracker_name(url: Optional[str], lang: str = "es") -> str:
    """Extract a clean, readable name from a tracker announce URL."""
    if not url:
        return translate(lang, "backend.tracker_unknown")
    url = url.strip()
    if url.startswith("** [") and url.endswith("] **"):
        # e.g. ** [DHT] ** or ** [PeX] **
        return url.replace("*", "").replace("[", "").replace("]", "").strip()

    try:
        parsed = urlparse(url)
        host = parsed.netloc or parsed.path
        # Remove port if present
        host = host.split(":")[0]
        # Remove common tracker subdomains
        host = re.sub(r"^(tracker|announce|torrent|www|sub|seed)\d*\.", "", host, flags=re.IGNORECASE)
        # Clean special chars
        host = host.strip().lower()
        if not host:
            return "Tracker"
        return host
    except Exception:
        return "Tracker"


def human_size(bytes_val: Optional[int]) -> str:
    """Format bytes into human-readable string (B, KB, MB, GB, TB)."""
    if bytes_val is None or bytes_val < 0:
        return "0 B"
    units = ["B", "KB", "MB", "GB", "TB", "PB"]
    val = float(bytes_val)
    unit_idx = 0
    while val >= 1024.0 and unit_idx < len(units) - 1:
        val /= 1024.0
        unit_idx += 1
    if unit_idx == 0:
        return f"{int(val)} B"
    return f"{val:.2f} {units[unit_idx]}"


def human_speed(speed_bytes_sec: Optional[int]) -> str:
    """Format speed in bytes/sec into readable string."""
    if not speed_bytes_sec or speed_bytes_sec <= 0:
        return "0 B/s"
    return f"{human_size(speed_bytes_sec)}/s"


class QBittorrentClient:
    """Async Client for qBittorrent Web API v2."""

    def __init__(
        self,
        base_url: str,
        username: str = "",
        password: str = "",
        timeout: float = 8.0,
        lang: str = "es",
    ):
        clean_url = (base_url or "").strip().rstrip("/")
        if clean_url and not clean_url.startswith(("http://", "https://")):
            clean_url = "http://" + clean_url
        self.base_url = clean_url
        self.username = username.strip() if username else ""
        self.password = password.strip() if password else ""
        self.timeout = timeout
        self.sid_cookie: Optional[str] = None
        self.authenticated = False
        self.last_error: Optional[str] = None
        self.lang = normalize_lang(lang)

    def _t(self, key: str, **fmt) -> str:
        return translate(self.lang, key, **fmt)

    def _get_headers(self) -> Dict[str, str]:
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) TrackerTV/1.0",
        }
        if self.base_url:
            try:
                parsed = urlparse(self.base_url)
                origin = f"{parsed.scheme}://{parsed.netloc}"
                headers["Origin"] = origin
                headers["Referer"] = f"{origin}/"
                headers["Host"] = parsed.netloc
            except Exception:
                headers["Referer"] = self.base_url + "/"
                headers["Origin"] = self.base_url
        return headers

    async def _request(
        self,
        method: str,
        endpoint: str,
        client: httpx.AsyncClient,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
        retry_auth: bool = True,
    ) -> httpx.Response:
        url = f"{self.base_url}{endpoint}"
        cookies = {}
        if self.sid_cookie:
            cookies["SID"] = self.sid_cookie
            cookies["QBT_SID"] = self.sid_cookie

        resp = await client.request(
            method=method,
            url=url,
            params=params,
            data=data,
            headers=self._get_headers(),
            cookies=cookies,
            timeout=self.timeout,
        )

        # If forbidden or unauthorized, attempt re-login once
        if resp.status_code in (401, 403) and retry_auth and (self.username or self.password):
            login_ok = await self.login(client)
            if login_ok:
                cookies = {}
                if self.sid_cookie:
                    cookies["SID"] = self.sid_cookie
                    cookies["QBT_SID"] = self.sid_cookie
                resp = await client.request(
                    method=method,
                    url=url,
                    params=params,
                    data=data,
                    headers=self._get_headers(),
                    cookies=cookies,
                    timeout=self.timeout,
                )

        return resp

    async def login(self, client: Optional[httpx.AsyncClient] = None) -> bool:
        """Authenticate against qBittorrent WebUI."""
        if not self.base_url:
            self.last_error = self._t("backend.qbt_url_not_set")
            return False

        should_close = False
        if client is None:
            client = httpx.AsyncClient(timeout=self.timeout, verify=False)
            should_close = True

        try:
            # First, check if authentication is not required (subnet bypass)
            try:
                ver_resp = await client.get(
                    f"{self.base_url}/api/v2/app/version",
                    headers=self._get_headers(),
                    timeout=self.timeout,
                )
                if ver_resp.status_code == 200:
                    self.authenticated = True
                    self.last_error = None
                    return True
            except Exception:
                pass

            # If credentials are empty and version failed, we cannot authenticate
            if not self.username and not self.password:
                self.last_error = self._t("backend.qbt_empty_credentials")
                return False

            login_url = f"{self.base_url}/api/v2/auth/login"
            login_data = {
                "username": self.username,
                "password": self.password,
            }
            resp = await client.post(
                login_url,
                data=login_data,
                headers=self._get_headers(),
                timeout=self.timeout,
            )

            # Check response: qBittorrent < 5.2 returns 200 "Ok.", qBittorrent >= 5.2 returns 204 No Content
            if resp.status_code in (200, 204) and (resp.status_code == 204 or resp.text.strip().lower() == "ok."):
                # Extract SID or QBT_SID cookie
                sid = resp.cookies.get("SID") or resp.cookies.get("QBT_SID")
                if sid:
                    self.sid_cookie = sid
                self.authenticated = True
                self.last_error = None
                return True
            else:
                resp_text = resp.text.strip()
                logger.warning(
                    "qBittorrent login failed (Status %s: %s)",
                    resp.status_code,
                    resp_text[:100],
                )
                if resp.status_code == 403 and "banned" in resp_text.lower():
                    self.last_error = self._t("backend.qbt_ip_banned")
                elif resp.status_code in (401, 403) or "fails" in resp_text.lower():
                    self.last_error = self._t("backend.qbt_wrong_credentials")
                else:
                    self.last_error = self._t("backend.qbt_login_error", status=resp.status_code, detail=resp_text[:100])
                return False
        except Exception as exc:
            logger.error("qBittorrent login connection error: %s", exc)
            self.last_error = self._t("backend.qbt_connection_error", error=str(exc))
            return False
        finally:
            if should_close:
                await client.aclose()

    async def test_connection(self) -> Dict[str, Any]:
        """Test connection and return version info or error details."""
        if not self.base_url:
            return {
                "ok": False,
                "error": self._t("backend.qbt_url_not_configured_dot"),
            }

        async with httpx.AsyncClient(timeout=self.timeout, verify=False) as client:
            try:
                # Attempt login or subnet bypass check
                logged_in = await self.login(client)
                if not logged_in and (self.username or self.password):
                    return {
                        "ok": False,
                        "error": self.last_error or self._t("backend.qbt_auth_error"),
                    }

                # Fetch version
                resp_ver = await self._request("GET", "/api/v2/app/version", client, retry_auth=False)
                if resp_ver.status_code != 200:
                    return {
                        "ok": False,
                        "error": self._t("backend.qbt_access_denied", status=resp_ver.status_code),
                    }
                qbt_version = resp_ver.text.strip()

                # Fetch API version
                api_ver = "v2"
                try:
                    resp_api = await self._request("GET", "/api/v2/app/webapiVersion", client, retry_auth=False)
                    if resp_api.status_code == 200:
                        api_ver = resp_api.text.strip()
                except Exception:
                    pass

                # Fetch basic server state
                state_data = {}
                try:
                    resp_sync = await self._request("GET", "/api/v2/sync/maindata?rid=0", client, retry_auth=False)
                    if resp_sync.status_code == 200:
                        state_data = resp_sync.json().get("server_state", {})
                except Exception:
                    pass

                return {
                    "ok": True,
                    "version": qbt_version,
                    "webapi_version": api_ver,
                    "url": self.base_url,
                    "free_space_bytes": state_data.get("free_space_on_disk"),
                    "connection_status": state_data.get("connection_status", "connected"),
                    "up_info_speed": state_data.get("up_info_speed", 0),
                    "dl_info_speed": state_data.get("dl_info_speed", 0),
                }
            except httpx.ConnectError:
                return {
                    "ok": False,
                    "error": self._t("backend.qbt_cannot_connect", url=self.base_url),
                }
            except httpx.TimeoutException:
                return {
                    "ok": False,
                    "error": self._t("backend.qbt_timeout_connect", url=self.base_url),
                }
            except Exception as exc:
                return {
                    "ok": False,
                    "error": self._t("backend.qbt_unexpected_error", error=str(exc)),
                }

    async def delete_torrent(self, torrent_hash: str, delete_files: bool = False) -> Dict[str, Any]:
        """
        Delete a torrent from qBittorrent.
        delete_files=False guarantees only the torrent is removed from qBittorrent without deleting files from disk.
        """
        if not self.base_url:
            return {"status": "error", "message": self._t("backend.qbt_url_not_configured_dot")}

        # Normalize hashes (support single hash or pipe/comma separated)
        hashes_list = [h.strip() for h in re.split(r"[,|]+", str(torrent_hash)) if h.strip()]
        if not hashes_list:
            return {"status": "error", "message": self._t("backend.qbt_invalid_hash")}
        hashes_str = "|".join(hashes_list)

        async with httpx.AsyncClient(timeout=self.timeout, verify=False) as client:
            try:
                if not self.authenticated and not await self.login(client):
                    return {"status": "error", "message": self.last_error or self._t("backend.qbt_auth_failed")}

                payload = {
                    "hashes": hashes_str,
                    "deleteFiles": "true" if delete_files else "false",
                }
                resp = await self._request("POST", "/api/v2/torrents/delete", client=client, data=payload)
                if resp.status_code in (200, 204):
                    logger.info("Successfully removed torrent(s) from qBittorrent (deleteFiles=%s): %s", delete_files, hashes_str)

                    # Update in-memory cache and persisted snapshot
                    global _CACHE
                    if _CACHE.get("data") and isinstance(_CACHE["data"].get("items"), list):
                        removed_set = set(hashes_list)
                        new_items = []
                        stats = _CACHE["data"].get("stats", {})
                        for it in _CACHE["data"]["items"]:
                            if it.get("hash") in removed_set:
                                stats["total"] = max(0, stats.get("total", 1) - 1)
                                if it.get("has_error"):
                                    stats["errors"] = max(0, stats.get("errors", 1) - 1)
                                    cat = it.get("error_category")
                                    if cat and cat in stats:
                                        stats[cat] = max(0, stats[cat] - 1)
                                elif it.get("state") in ("uploading", "forcedUP", "stalledUP"):
                                    stats["seeding_active"] = max(0, stats.get("seeding_active", 1) - 1)
                            else:
                                new_items.append(it)
                        _CACHE["data"]["items"] = new_items
                        save_persisted_snapshot(_CACHE["data"])

                    clear_qbittorrent_cache()
                    return {"status": "ok", "message": self._t("backend.qbt_deleted_ok")}
                else:
                    err_msg = self._t("backend.qbt_delete_error", status=resp.status_code, detail=resp.text.strip()[:100])
                    logger.warning(err_msg)
                    return {"status": "error", "message": err_msg}
            except httpx.ConnectError:
                return {"status": "error", "message": self._t("backend.qbt_cannot_connect_server")}
            except httpx.TimeoutException:
                return {"status": "error", "message": self._t("backend.qbt_timeout_server")}
            except Exception as exc:
                logger.error("Error deleting torrent %s: %s", hashes_str, exc)
                return {"status": "error", "message": self._t("backend.qbt_generic_error", error=str(exc))}

    async def get_seeding_overview(self, force_refresh: bool = False) -> Dict[str, Any]:
        """Fetch all shared torrents, detect tracker errors, and build summary statistics."""
        global _CACHE
        now = time.time()

        if not force_refresh and _CACHE["data"] and (now - _CACHE["timestamp"] < _CACHE["ttl"]):
            return _CACHE["data"]

        def get_fallback_snapshot(error_reason: str) -> Dict[str, Any]:
            cached = _CACHE.get("data") or load_persisted_snapshot()
            if cached and cached.get("items"):
                res = dict(cached)
                res["server"] = dict(res.get("server", {}))
                res["server"]["connected"] = False
                res["server"]["offline"] = True
                res["server"]["error_message"] = error_reason
                res["status"] = "ok"
                res["offline"] = True
                res["warning_message"] = self._t(
                    "backend.qbt_offline_saved",
                    date=res.get('fetched_at', self._t("backend.qbt_previous")),
                )
                return res
            return {
                "status": "error",
                "message": self._t("backend.qbt_unreachable_no_saved", reason=error_reason),
                "items": [],
                "stats": {"total": 0, "errors": 0},
                "server": {"connected": False, "url": self.base_url},
            }

        if not self.base_url:
            return {
                "status": "error",
                "message": self._t("backend.qbt_url_not_configured_go_settings"),
                "items": [],
                "stats": {"total": 0, "errors": 0},
                "server": {"connected": False, "url": ""},
            }

        async with httpx.AsyncClient(timeout=self.timeout, verify=False, limits=httpx.Limits(max_connections=20, max_keepalive_connections=15)) as client:
            try:
                # Login if needed
                logged_in = await self.login(client)
                if not logged_in and (self.username or self.password):
                    err = self.last_error or self._t("backend.qbt_auth_or_connection_error")
                    if any(w in err.lower() for w in ["conexión", "connection", "connect", "timed out", "timeout", "refused", "apagado", "no configurada"]):
                        return get_fallback_snapshot(err)
                    return {
                        "status": "error",
                        "message": self._t("backend.qbt_cannot_authenticate"),
                        "items": [],
                        "stats": {"total": 0, "errors": 0},
                        "server": {"connected": False, "url": self.base_url},
                    }

                # 1. Fetch server state (speeds, free space, etc.)
                server_state: Dict[str, Any] = {}
                try:
                    resp_sync = await self._request("GET", "/api/v2/sync/maindata?rid=0", client)
                    if resp_sync.status_code == 200:
                        server_state = resp_sync.json().get("server_state", {})
                except Exception as exc:
                    logger.debug("Failed to fetch sync/maindata: %s", exc)

                # 2. Fetch all torrents
                resp_torrents = await self._request("GET", "/api/v2/torrents/info", client)
                if resp_torrents.status_code != 200:
                    return {
                        "status": "error",
                        "message": self._t("backend.qbt_torrents_query_error", status=resp_torrents.status_code),
                        "items": [],
                        "stats": {"total": 0, "errors": 0},
                        "server": {"connected": False, "url": self.base_url},
                    }

                raw_torrents: List[Dict[str, Any]] = resp_torrents.json()

                # 3. Identify torrents that need tracker status checking
                # To be fast and efficient, query trackers concurrently with semaphore
                sem = asyncio.Semaphore(15)

                async def fetch_trackers_for_hash(t_hash: str) -> List[Dict[str, Any]]:
                    async with sem:
                        try:
                            r = await self._request(
                                "GET",
                                "/api/v2/torrents/trackers",
                                client,
                                params={"hash": t_hash},
                                retry_auth=False,
                            )
                            if r.status_code == 200:
                                return r.json()
                        except Exception:
                            pass
                        return []

                # Trigger concurrent tracker checks for all torrents
                # (Over local network/ZeroTier, 100-300 hashes finish in ~1s)
                tracker_tasks = [fetch_trackers_for_hash(t["hash"]) for t in raw_torrents]
                trackers_results = await asyncio.gather(*tracker_tasks, return_exceptions=True)

                items = []
                stats = {
                    "total": len(raw_torrents),
                    "seeding_active": 0,
                    "stalled": 0,
                    "paused": 0,
                    "errors": 0,
                    "unregistered": 0,
                    "deleted": 0,
                    "missing_files": 0,
                    "connection": 0,
                    "other_error": 0,
                    "total_size_bytes": 0,
                    "total_uploaded_bytes": 0,
                }

                for idx, t in enumerate(raw_torrents):
                    raw_state = t.get("state", "unknown")
                    name = t.get("name", self._t("backend.qbt_no_name"))
                    size = t.get("total_size") or t.get("size") or 0
                    uploaded = t.get("uploaded", 0)
                    upspeed = t.get("upspeed", 0)
                    dlspeed = t.get("dlspeed", 0)
                    ratio = round(float(t.get("ratio", 0.0)), 2)
                    progress = float(t.get("progress", 0.0))
                    main_tracker_url = t.get("tracker", "")
                    tracker_display = clean_tracker_name(main_tracker_url, lang=self.lang)

                    stats["total_size_bytes"] += size
                    stats["total_uploaded_bytes"] += uploaded

                    # Check trackers result for this torrent
                    t_trackers = trackers_results[idx] if idx < len(trackers_results) and isinstance(trackers_results[idx], list) else []

                    # Filter real external trackers (exclude internal pseudo-trackers: DHT, PeX, LSD)
                    real_trackers = [
                        tr for tr in t_trackers
                        if tr.get("url") and not tr.get("url", "").startswith("**")
                    ]

                    # If main tracker is DHT/internal or unknown, prefer the first real tracker
                    if (not main_tracker_url or main_tracker_url.startswith("**") or tracker_display in ("Desconocido", "Unknown", "DHT", "PeX", "LSD")) and real_trackers:
                        main_tracker_url = real_trackers[0].get("url", "")
                        tracker_display = clean_tracker_name(main_tracker_url, lang=self.lang)

                    # Error classification
                    has_error = False
                    error_category: Optional[str] = None
                    error_label: Optional[str] = None
                    error_message: Optional[str] = None
                    error_tracker_url: Optional[str] = None

                    # Check client state errors first
                    if raw_state == "missingFiles":
                        has_error = True
                        error_category = "missing_files"
                        error_label = self._t("backend.qbt_missing_files_label")
                        error_message = self._t("backend.qbt_missing_files_msg")
                    elif raw_state == "error":
                        has_error = True
                        error_category = "other"
                        error_label = self._t("backend.qbt_internal_error_label")
                        error_message = self._t("backend.qbt_torrent_state_error")

                    # Check if at least one real tracker is active and working (status 2 = working, 3 = updating)
                    has_working_tracker = any(
                        tr.get("status") in (2, 3) for tr in real_trackers
                    )

                    # Check individual real trackers for errors only if not already working
                    if not has_error and not has_working_tracker:
                        for tr in real_trackers:
                            tr_url = tr.get("url", "")
                            tr_status = tr.get("status", 0)
                            tr_msg = (tr.get("msg") or "").strip()
                            lower_msg = tr_msg.lower()

                            # Ignore private torrent notifications or disabled states
                            if "this torrent is private" in lower_msg or "disabled" in lower_msg:
                                continue

                            # Status 4 = Error in qBittorrent API (Not Working)
                            is_tracker_error = (tr_status == 4) or bool(
                                tr_msg
                                and not any(
                                    ok_word in lower_msg
                                    for ok_word in ["working", "updating", "ok", "success", "activo", "funcionando"]
                                )
                            )

                            if is_tracker_error:
                                has_error = True
                                error_tracker_url = tr_url
                                error_message = tr_msg or self._t("backend.qbt_tracker_connection_error")

                                # Categorize tracker error message
                                if any(w in lower_msg for w in ["not registered", "unregistered", "rejected", "no registrado"]):
                                    error_category = "unregistered"
                                    error_label = self._t("backend.qbt_unregistered_label")
                                elif any(w in lower_msg for w in ["deleted", "eliminado", "not found", "ha sido borrado"]):
                                    error_category = "deleted"
                                    error_label = self._t("backend.qbt_deleted_label")
                                elif any(w in lower_msg for w in ["http", "response", "timeout", "timed out", "refused", "connect", "no response", "bad gateway", "502", "504", "host not found"]):
                                    error_category = "connection"
                                    error_label = "Red / HTTP"
                                else:
                                    if not error_category:
                                        error_category = "other"
                                        error_label = self._t("backend.qbt_tracker_error_label")
                                break

                    # If torrent main tracker was missing but had trackers, use first valid
                    if (not tracker_display or tracker_display in ("Desconocido", "Unknown")) and real_trackers:
                        main_tracker_url = real_trackers[0].get("url", "")
                        tracker_display = clean_tracker_name(main_tracker_url, lang=self.lang)

                    # Map state labels & badge classes
                    if has_error:
                        state_label = self._t("backend.qbt_state_error")
                        state_badge = "danger"
                        stats["errors"] += 1
                        if error_category == "unregistered":
                            stats["unregistered"] += 1
                        elif error_category == "deleted":
                            stats["deleted"] += 1
                        elif error_category == "missing_files":
                            stats["missing_files"] += 1
                        elif error_category == "connection":
                            stats["connection"] += 1
                        else:
                            stats["other_error"] += 1
                    elif raw_state in ("uploading", "forcedUP", "stalledUP"):
                        if upspeed > 0 or raw_state == "uploading":
                            state_label = self._t("backend.qbt_state_uploading")
                        else:
                            state_label = self._t("backend.qbt_state_seeding")
                        state_badge = "success"
                        stats["seeding_active"] += 1
                    elif raw_state in ("queuedUP", "queuedDL"):
                        state_label = self._t("backend.qbt_state_queued")
                        state_badge = "info"
                        stats["stalled"] += 1
                    elif raw_state in ("pausedUP", "pausedDL"):
                        state_label = self._t("backend.qbt_state_paused")
                        state_badge = "secondary"
                        stats["paused"] += 1
                    elif raw_state in ("checkingUP", "checkingDL", "checkingResumeData"):
                        state_label = self._t("backend.qbt_state_checking")
                        state_badge = "warning"
                    elif "DL" in raw_state:
                        state_label = self._t("backend.qbt_state_downloading")
                        state_badge = "primary"
                    else:
                        state_label = raw_state.capitalize()
                        state_badge = "secondary"

                    added_on_ts = t.get("added_on")
                    added_str = ""
                    if added_on_ts and added_on_ts > 0:
                        try:
                            added_str = time.strftime("%d/%m/%Y %H:%M", time.localtime(added_on_ts))
                        except Exception:
                            pass

                    items.append({
                        "hash": t.get("hash", ""),
                        "name": name,
                        "size": size,
                        "size_human": human_size(size),
                        "progress": progress,
                        "progress_pct": int(round(progress * 100)),
                        "state": raw_state,
                        "state_label": state_label,
                        "state_badge": state_badge,
                        "tracker_url": main_tracker_url,
                        "tracker_name": tracker_display,
                        "upspeed": upspeed,
                        "upspeed_human": human_speed(upspeed),
                        "dlspeed": dlspeed,
                        "dlspeed_human": human_speed(dlspeed),
                        "uploaded": uploaded,
                        "uploaded_human": human_size(uploaded),
                        "ratio": ratio,
                        "seeds": t.get("num_seeds", 0),
                        "leechs": t.get("num_leechs", 0),
                        "added_on": added_on_ts or 0,
                        "added_on_str": added_str,
                        "has_error": has_error,
                        "error_category": error_category,
                        "error_label": error_label,
                        "error_message": error_message,
                        "error_tracker_url": error_tracker_url,
                    })

                # Sort default: errors first, then seeding, then by name
                items.sort(key=lambda x: (not x["has_error"], x["name"].lower()))

                data = {
                    "status": "ok",
                    "items": items,
                    "stats": stats,
                    "server": {
                        "connected": True,
                        "url": self.base_url,
                        "connection_status": server_state.get("connection_status", "connected"),
                        "up_info_speed": server_state.get("up_info_speed", 0),
                        "up_info_speed_human": human_speed(server_state.get("up_info_speed", 0)),
                        "dl_info_speed": server_state.get("dl_info_speed", 0),
                        "dl_info_speed_human": human_speed(server_state.get("dl_info_speed", 0)),
                        "free_space_bytes": server_state.get("free_space_on_disk", 0),
                        "free_space_human": human_size(server_state.get("free_space_on_disk", 0)),
                    },
                    "fetched_at": time.strftime("%d/%m/%Y %H:%M:%S"),
                }

                save_persisted_snapshot(data)
                _CACHE["timestamp"] = now
                _CACHE["data"] = data
                return data

            except httpx.ConnectError as exc:
                logger.warning("qBittorrent connection error: %s", exc)
                return get_fallback_snapshot(self._t("backend.qbt_connection_refused"))
            except httpx.TimeoutException as exc:
                logger.warning("qBittorrent timeout error: %s", exc)
                return get_fallback_snapshot(self._t("backend.qbt_timeout"))
            except Exception as exc:
                logger.error("Error retrieving qBittorrent data: %s", exc)
                return get_fallback_snapshot(str(exc))


def clear_qbittorrent_cache():
    """Clear memory cache to force fresh data on next request."""
    global _CACHE
    _CACHE["timestamp"] = 0.0
