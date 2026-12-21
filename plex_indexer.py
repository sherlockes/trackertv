"""
plex_indexer.py - CSV importer & TVMaze Metadata Resolver for TrackerTV.
"""

import csv
import json
import os
import re
import sqlite3
import time
import urllib.parse
import urllib.request
from datetime import datetime
from typing import List, Tuple, Dict, Any, Optional

from models import ArchiveCandidate, CatalogItem, EpisodeAirdatesCache, GlobalConfig, SeriesYearsCache, SessionLocal
from translations import normalize_lang, translate


def resolve_and_cache_episode_airdates(title: str):
    """Resolves and caches episode air dates & runtimes for a series using TVMaze API."""
    if not title or not title.strip():
        return

    db = SessionLocal()
    try:
        cached_count = db.query(EpisodeAirdatesCache).filter(EpisodeAirdatesCache.titulo_serie == title).count()
        if cached_count > 0:
            return

        variations = [title]
        clean_tag = re.sub(r'(?i)S\d+E\d+.*$', '', title)
        clean_tag = re.sub(r'\[.*?\]', '', clean_tag)
        clean_tag = re.sub(r'\(\d{4}\)', '', clean_tag).strip()
        if clean_tag and clean_tag not in variations:
            variations.append(clean_tag)

        if ':' in title:
            prefix = title.split(':')[0].strip()
            if prefix not in variations:
                variations.append(prefix)

        found = False
        for query in variations:
            try:
                url = 'https://api.tvmaze.com/singlesearch/shows?q=' + urllib.parse.quote(query) + '&embed=episodes'
                req = urllib.request.Request(url, headers={'User-Agent': 'TrackerTV/1.0'})
                with urllib.request.urlopen(req, timeout=2.5) as resp:
                    show_data = json.loads(resp.read().decode('utf-8'))
                    episodes = show_data.get('_embedded', {}).get('episodes', [])
                    if episodes:
                        for ep in episodes:
                            s = ep.get('season')
                            e = ep.get('number')
                            d = ep.get('airdate')
                            r = ep.get('runtime')
                            if s is not None and e is not None:
                                db.merge(EpisodeAirdatesCache(
                                    titulo_serie=title,
                                    temporada=s,
                                    episodio=e,
                                    fecha_emision=d or "",
                                    duracion=r
                                ))
                        found = True
                        break
            except Exception:
                pass

        if not found:
            db.merge(EpisodeAirdatesCache(
                titulo_serie=title,
                temporada=-1,
                episodio=-1,
                fecha_emision="",
                duracion=None
            ))

        db.commit()
    except Exception as e:
        print(f"Error resolving TVMaze air dates for '{title}': {e}")
        db.rollback()
    finally:
        db.close()


def resolve_and_cache_year(title: str) -> Optional[str]:
    """Resolves and caches release years for a TV series using TVMaze API or title regex."""
    if not title or not title.strip():
        return None

    db = SessionLocal()
    try:
        cached = db.get(SeriesYearsCache, title)
        if cached:
            return cached.anos if cached.anos else None

        m = re.search(r'\((\d{4})\)', title)
        if m:
            anos = m.group(1)
            db.merge(SeriesYearsCache(titulo_serie=title, anos=anos))
            db.commit()
            return anos

        variations = [title]
        if ':' in title:
            variations.append(title.split(':')[0].strip())
        clean = re.sub(r'\(.*?\)', '', title).strip()
        if clean and clean not in variations:
            variations.append(clean)

        anos = None
        for query in variations:
            try:
                url = 'https://api.tvmaze.com/singlesearch/shows?q=' + urllib.parse.quote(query)
                req = urllib.request.Request(url, headers={'User-Agent': 'TrackerTV/1.0'})
                with urllib.request.urlopen(req, timeout=1.8) as resp:
                    show = json.loads(resp.read().decode('utf-8'))
                    p = show.get('premiered')
                    e = show.get('ended')
                    st = show.get('status')
                    if p:
                        py = p[:4]
                        ey = e[:4] if e else ('' if st == 'Running' else None)
                        if py and ey and py != ey:
                            anos = f"{py} - {ey}"
                        elif py and st == 'Running':
                            anos = f"{py} - presente"
                        elif py:
                            anos = f"{py}"
                        break
            except Exception:
                pass

        db.merge(SeriesYearsCache(titulo_serie=title, anos=anos or ""))
        db.commit()
        return anos
    except Exception as e:
        print(f"Error resolving year for '{title}': {e}")
        db.rollback()
        return None
    finally:
        db.close()


def background_resolve_all_metadata():
    """Background worker to pre-populate missing series years & air dates in cache."""
    try:
        db = SessionLocal()
        series_list = [
            r[0] for r in db.query(CatalogItem.titulo_serie_pelicula)
            .filter(CatalogItem.tipo == 'episodio')
            .distinct().all()
        ]
        db.close()

        for title in series_list:
            resolve_and_cache_year(title)
            resolve_and_cache_episode_airdates(title)
            time.sleep(0.05)
    except Exception as e:
        print(f"Error in background metadata resolution: {e}")


def partition_series_episodes(episodes: List[Any]) -> List[Tuple[int, Optional[int], List[Any]]]:
    """
    Partitions a list of episode rows (for a single title) into distinct series instances based on release years and episode sequence resets.
    Returns a list of tuples: (instance_id, ano_inicio, list_of_episodes_in_series_instance).
    """
    if not episodes:
        return []

    initial_clusters = []
    current_cluster = []
    seen_source_keys = set()

    for ep in episodes:
        if isinstance(ep, dict):
            fuente = ep.get("fuente")
            temp = ep.get("temporada")
            ep_num = ep.get("episodio")
        else:
            fuente = ep[1]
            temp = ep[4]
            ep_num = ep[5]

        key = (fuente, temp, ep_num)

        is_same_source_repeat = key in seen_source_keys
        is_s1e1_reset = False
        if temp == 1 and ep_num == 1:
            for e in current_cluster:
                e_src = e.get("fuente") if isinstance(e, dict) else e[1]
                e_tmp = e.get("temporada") if isinstance(e, dict) else e[4]
                e_num = e.get("episodio") if isinstance(e, dict) else e[5]
                if e_src == fuente and e_tmp == 1 and e_num == 1:
                    is_s1e1_reset = True
                    break

        if current_cluster and (is_same_source_repeat or is_s1e1_reset):
            initial_clusters.append(current_cluster)
            current_cluster = []
            seen_source_keys = set()

        current_cluster.append(ep)
        seen_source_keys.add(key)

    if current_cluster:
        initial_clusters.append(current_cluster)

    final_clusters = []
    for cl in initial_clusters:
        years_in_s1 = []
        for e in cl:
            e_tmp = e.get("temporada") if isinstance(e, dict) else e[4]
            e_ano = e.get("ano") if isinstance(e, dict) else (e[8] if len(e) > 8 else None)
            if e_tmp == 1 and e_ano is not None:
                years_in_s1.append(e_ano)
        s1_years = sorted(list(set(years_in_s1)))
        if len(s1_years) > 1 and (s1_years[-1] - s1_years[0]) > 5:
            for sy in s1_years:
                sub_eps = []
                for e in cl:
                    e_ano = e.get("ano") if isinstance(e, dict) else (e[8] if len(e) > 8 else None)
                    if e_ano is None or abs(e_ano - sy) <= 3:
                        sub_eps.append(e)
                if sub_eps:
                    final_clusters.append(sub_eps)
        else:
            final_clusters.append(cl)

    result = []
    for idx, cl in enumerate(final_clusters):
        cl_years = []
        for e in cl:
            e_ano = e.get("ano") if isinstance(e, dict) else (e[8] if len(e) > 8 else None)
            if e_ano is not None:
                cl_years.append(e_ano)
        start_y = min(cl_years) if cl_years else None
        result.append((idx, start_y, cl))

    return result


def index_csv_files() -> int:
    """Scans `./data` and `/app/data` for CSV files and loads them into `catalog` table."""
    directories = ["./data", "/app/data"]
    found_csvs = []

    for d in directories:
        if os.path.exists(d):
            for f in os.listdir(d):
                if f.endswith(".csv"):
                    full_path = os.path.join(d, f)
                    found_csvs.append((f, full_path))

    if not found_csvs:
        print("No CSV files found for Plex catalog indexing.")
        return 0

    db_path = "data/trackertv.db"
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        cursor.execute("DELETE FROM catalog")
        conn.commit()

        seen_csv_names = set()
        records_inserted = 0

        for filename, file_path in found_csvs:
            if filename in seen_csv_names:
                continue
            seen_csv_names.add(filename)

            fuente = filename.lower().replace("_catalog.csv", "").replace(".csv", "")

            try:
                with open(file_path, mode="r", encoding="utf-8-sig") as f:
                    reader = csv.DictReader(f)
                    rows_to_insert = []
                    for row in reader:
                        tipo = row.get("tipo", "").strip()
                        titulo_serie_pelicula = row.get("titulo_serie_pelicula", "").strip()
                        if not titulo_serie_pelicula:
                            continue

                        try:
                            t_val = row.get("temporada")
                            temporada = int(t_val) if t_val and t_val.strip() else None
                        except ValueError:
                            temporada = None

                        try:
                            e_val = row.get("episodio")
                            episodio = int(e_val) if e_val and e_val.strip() else None
                        except ValueError:
                            episodio = None

                        titulo_episodio = row.get("titulo_episodio", "").strip()

                        try:
                            v_val = row.get("visto")
                            visto = int(v_val) if v_val and v_val.strip() else 0
                        except ValueError:
                            visto = 0

                        extraido_en = row.get("extraido_en", "").strip()

                        ano_raw = (
                            row.get("ano") or row.get("año") or row.get("year")
                            or row.get("fecha") or row.get("fecha_emision")
                        )
                        ano = None
                        if ano_raw and str(ano_raw).strip():
                            m = re.search(r'\b(19\d{2}|20\d{2})\b', str(ano_raw))
                            if m:
                                ano = int(m.group(1))

                        if not ano and titulo_serie_pelicula:
                            m = re.search(r'\b(19\d{2}|20\d{2})\b', titulo_serie_pelicula)
                            if m:
                                ano = int(m.group(1))

                        fecha_emision_raw = (
                            row.get("fecha_emision") or row.get("originally_available_at")
                            or row.get("airdate") or row.get("release_date")
                        )
                        duracion_raw = row.get("duracion") or row.get("duration") or row.get("runtime")

                        fecha_emision_csv = fecha_emision_raw.strip() if fecha_emision_raw else None
                        duracion_csv = None
                        if duracion_raw and str(duracion_raw).strip():
                            try:
                                d_val = float(str(duracion_raw).strip())
                                duracion_csv = int(d_val / 60000) if d_val > 500 else int(d_val)
                            except ValueError:
                                pass

                        if (fecha_emision_csv or duracion_csv) and tipo == 'episodio' and temporada is not None and episodio is not None:
                            cursor.execute("""
                                INSERT OR REPLACE INTO episode_airdates_cache (titulo_serie, temporada, episodio, fecha_emision, duracion)
                                VALUES (?, ?, ?, ?, ?)
                            """, (titulo_serie_pelicula, temporada, episodio, fecha_emision_csv or "", duracion_csv))

                        rows_to_insert.append((
                            fuente,
                            tipo,
                            titulo_serie_pelicula,
                            temporada,
                            episodio,
                            titulo_episodio,
                            visto,
                            ano,
                            fecha_emision_csv,
                            extraido_en
                        ))

                    if rows_to_insert:
                        cursor.executemany("""
                            INSERT INTO catalog (fuente, tipo, titulo_serie_pelicula, temporada, episodio, titulo_episodio, visto, ano, fecha_emision, extraido_en)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """, rows_to_insert)
                        records_inserted += len(rows_to_insert)
            except Exception as e:
                print(f"Error processing CSV {filename}: {e}")

        conn.commit()
        print(f"Plex Catalog Indexing finished: {records_inserted} records added.")
        return records_inserted
    except Exception as e:
        print(f"Error in index_csv_files: {e}")
        return 0
    finally:
        conn.close()


def check_plex_server_online(url: str, token: str, timeout: float = 3.0, lang: str = "es") -> Tuple[bool, str]:
    """
    Pings a Plex server using its URL and Token with a short timeout.
    Returns (is_online: bool, message: str).
    """
    if not url or not url.strip():
        return False, translate(lang, "backend.plex_url_not_configured")

    clean_url = url.strip().rstrip("/")
    ping_url = f"{clean_url}/identity"
    headers = {"Accept": "application/json"}
    if token and token.strip():
        headers["X-Plex-Token"] = token.strip()

    try:
        req = urllib.request.Request(ping_url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                return True, translate(lang, "backend.plex_server_online")
            return False, translate(lang, "backend.plex_http_response", status=resp.status)
    except Exception as exc:
        return False, translate(lang, "backend.plex_server_offline", error=exc)


def fetch_plex_server_catalog_api(url: str, token: str, server_name: str, timeout: float = 12.0) -> List[Tuple[Any, ...]]:
    """
    Fetches movies and shows from a Plex server via Plex REST API.
    Returns a list of catalog tuple rows ready to insert into database catalog table.
    """
    is_online, msg = check_plex_server_online(url, token, timeout=3.0)
    if not is_online:
        print(f"[Plex API] Servidor '{server_name}' ({url}) no responde / apagado: {msg}")
        return []

    clean_url = url.strip().rstrip("/")
    headers = {"Accept": "application/json"}
    if token and token.strip():
        headers["X-Plex-Token"] = token.strip()

    sections_url = f"{clean_url}/library/sections"
    try:
        req = urllib.request.Request(sections_url, headers=headers)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            directories = data.get("MediaContainer", {}).get("Directory", [])
    except Exception as exc:
        print(f"[Plex API] Error al obtener secciones de '{server_name}': {exc}")
        return []

    now_str = time.strftime("%Y-%m-%d %H:%M:%S")
    catalog_rows = []
    episode_airdates_rows = []

    fuente = server_name.lower().strip()

    for sec in directories:
        sec_key = sec.get("key")
        sec_type = sec.get("type")

        if sec_type == "movie":
            all_movies_url = f"{clean_url}/library/sections/{sec_key}/all"
            try:
                m_req = urllib.request.Request(all_movies_url, headers=headers)
                with urllib.request.urlopen(m_req, timeout=timeout) as m_resp:
                    m_data = json.loads(m_resp.read().decode("utf-8"))
                    metadata = m_data.get("MediaContainer", {}).get("Metadata", [])
                    for item in metadata:
                        title = item.get("title", "").strip()
                        if not title:
                            continue
                        visto = 1 if (item.get("viewCount", 0) > 0 or item.get("lastViewedAt")) else 0
                        year = item.get("year")
                        if not year and item.get("originallyAvailableAt"):
                            try:
                                year = int(item["originallyAvailableAt"][:4])
                            except Exception:
                                pass
                        airdate = item.get("originallyAvailableAt", "")
                        dur_raw = item.get("duration")
                        dur_min = int(dur_raw / 60000) if dur_raw and isinstance(dur_raw, (int, float)) and dur_raw > 500 else None

                        catalog_rows.append((
                            fuente,
                            "pelicula",
                            title,
                            None,
                            None,
                            "",
                            visto,
                            year,
                            airdate or None,
                            now_str
                        ))
            except Exception as exc:
                print(f"[Plex API] Error al cargar películas de sección {sec_key} en '{server_name}': {exc}")

        elif sec_type == "show":
            all_episodes_url = f"{clean_url}/library/sections/{sec_key}/allLeaves"
            try:
                e_req = urllib.request.Request(all_episodes_url, headers=headers)
                with urllib.request.urlopen(e_req, timeout=timeout) as e_resp:
                    e_data = json.loads(e_resp.read().decode("utf-8"))
                    metadata = e_data.get("MediaContainer", {}).get("Metadata", [])
                    for item in metadata:
                        show_title = item.get("grandparentTitle", "").strip()
                        if not show_title:
                            continue
                        season = item.get("parentIndex")
                        episode = item.get("index")
                        ep_title = item.get("title", "").strip()
                        visto = 1 if (item.get("viewCount", 0) > 0 or item.get("lastViewedAt")) else 0
                        year = item.get("year") or item.get("parentYear")
                        if not year and item.get("originallyAvailableAt"):
                            try:
                                year = int(item["originallyAvailableAt"][:4])
                            except Exception:
                                pass
                        airdate = item.get("originallyAvailableAt", "")
                        dur_raw = item.get("duration")
                        dur_min = int(dur_raw / 60000) if dur_raw and isinstance(dur_raw, (int, float)) and dur_raw > 500 else None

                        if season is not None and episode is not None and (airdate or dur_min):
                            episode_airdates_rows.append((
                                show_title,
                                season,
                                episode,
                                airdate or "",
                                dur_min
                            ))

                        catalog_rows.append((
                            fuente,
                            "episodio",
                            show_title,
                            season,
                            episode,
                            ep_title,
                            visto,
                            year,
                            airdate or None,
                            now_str
                        ))
            except Exception as exc:
                print(f"[Plex API] Error al cargar episodios de sección {sec_key} en '{server_name}': {exc}")

    if episode_airdates_rows:
        db_path = "data/trackertv.db"
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        try:
            cursor.executemany("""
                INSERT OR REPLACE INTO episode_airdates_cache (titulo_serie, temporada, episodio, fecha_emision, duracion)
                VALUES (?, ?, ?, ?, ?)
            """, episode_airdates_rows)
            conn.commit()
        except Exception as exc:
            print(f"Error caching Plex API episode airdates: {exc}")
        finally:
            conn.close()

    print(f"[Plex API] '{server_name}' catálogo obtenido: {len(catalog_rows)} ítems.")
    return catalog_rows


def _read_csv_items_for_server(file_path: str, fuente: str, cursor) -> List[Tuple[Any, ...]]:
    """Helper to parse a single CSV file for a specific server name."""
    rows_to_insert = []
    try:
        with open(file_path, mode="r", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            for row in reader:
                tipo = row.get("tipo", "").strip()
                titulo_serie_pelicula = row.get("titulo_serie_pelicula", "").strip()
                if not titulo_serie_pelicula:
                    continue

                try:
                    t_val = row.get("temporada")
                    temporada = int(t_val) if t_val and t_val.strip() else None
                except ValueError:
                    temporada = None

                try:
                    e_val = row.get("episodio")
                    episodio = int(e_val) if e_val and e_val.strip() else None
                except ValueError:
                    episodio = None

                titulo_episodio = row.get("titulo_episodio", "").strip()

                try:
                    v_val = row.get("visto")
                    visto = int(v_val) if v_val and v_val.strip() else 0
                except ValueError:
                    visto = 0

                extraido_en = row.get("extraido_en", "").strip()

                ano_raw = (
                    row.get("ano") or row.get("año") or row.get("year")
                    or row.get("fecha") or row.get("fecha_emision")
                )
                ano = None
                if ano_raw and str(ano_raw).strip():
                    m = re.search(r'\b(19\d{2}|20\d{2})\b', str(ano_raw))
                    if m:
                        ano = int(m.group(1))

                if not ano and titulo_serie_pelicula:
                    m = re.search(r'\b(19\d{2}|20\d{2})\b', titulo_serie_pelicula)
                    if m:
                        ano = int(m.group(1))

                fecha_emision_raw = (
                    row.get("fecha_emision") or row.get("originally_available_at")
                    or row.get("airdate") or row.get("release_date")
                )
                duracion_raw = row.get("duracion") or row.get("duration") or row.get("runtime")

                fecha_emision_csv = fecha_emision_raw.strip() if fecha_emision_raw else None
                duracion_csv = None
                if duracion_raw and str(duracion_raw).strip():
                    try:
                        d_val = float(str(duracion_raw).strip())
                        duracion_csv = int(d_val / 60000) if d_val > 500 else int(d_val)
                    except ValueError:
                        pass

                if (fecha_emision_csv or duracion_csv) and tipo == 'episodio' and temporada is not None and episodio is not None:
                    cursor.execute("""
                        INSERT OR REPLACE INTO episode_airdates_cache (titulo_serie, temporada, episodio, fecha_emision, duracion)
                        VALUES (?, ?, ?, ?, ?)
                    """, (titulo_serie_pelicula, temporada, episodio, fecha_emision_csv or "", duracion_csv))

                rows_to_insert.append((
                    fuente,
                    tipo,
                    titulo_serie_pelicula,
                    temporada,
                    episodio,
                    titulo_episodio,
                    visto,
                    ano,
                    fecha_emision_csv,
                    extraido_en
                ))
    except Exception as exc:
        print(f"Error reading CSV {file_path}: {exc}")

    return rows_to_insert


def sync_plex_catalog() -> int:
    """
    Main entrypoint for Plex catalog syncing.
    Checks `plex_api_enabled` in GlobalConfig.
    If true: connects to configured Plex servers via API. If a server is offline, falls back to its CSV file in `./data`.
    If false: falls back to indexing CSV files from `./data`.
    """
    from models import GlobalConfig, SessionLocal
    db = SessionLocal()
    try:
        rows = db.query(GlobalConfig).all()
        cfg = {r.key: r.value or "" for r in rows}
    finally:
        db.close()

    api_enabled = str(cfg.get("plex_api_enabled") or "false").lower() in ("true", "1")

    if not api_enabled:
        print("[Plex Catalog Sync] Modo CSV activo. Cargando archivos CSV...")
        return index_csv_files()

    print("[Plex Catalog Sync] Modo API de Plex activo. Conectando a servidores...")
    raw_servers = cfg.get("plex_servers", "[]")
    try:
        clean_raw = (raw_servers or "[]").strip().strip("'\"")
        servers = json.loads(clean_raw)
        if isinstance(servers, str):
            servers = json.loads(servers)
        if not isinstance(servers, list):
            servers = []
    except Exception as exc:
        print(f"Error parsing plex_servers JSON: {exc}")
        servers = []

    if not servers:
        print("[Plex Catalog Sync] No hay servidores Plex configurados. Intentando indexar CSVs...")
        return index_csv_files()

    total_inserted = 0
    db_path = "data/trackertv.db"
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    try:
        for srv in servers:
            name = srv.get("name", "").strip()
            url = srv.get("url", "").strip()
            token = srv.get("token", "").strip()

            if not name:
                continue

            fuente = name.lower().strip()
            is_online = False
            msg = "URL vacía"

            if url:
                is_online, msg = check_plex_server_online(url, token, timeout=3.0)

            if is_online:
                print(f"[Plex Catalog Sync] 🟢 Servidor '{name}' EN LÍNEA vía API. Descargando catálogo...")
                items = fetch_plex_server_catalog_api(url, token, name)
                if items:
                    cursor.execute("DELETE FROM catalog WHERE fuente = ?", (fuente,))
                    cursor.executemany("""
                        INSERT INTO catalog (fuente, tipo, titulo_serie_pelicula, temporada, episodio, titulo_episodio, visto, ano, fecha_emision, extraido_en)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """, items)
                    conn.commit()
                    total_inserted += len(items)
            else:
                print(f"[Plex Catalog Sync] 🔴 Servidor '{name}' no responde vía API ({msg}). Comprobando fallback CSV...")
                csv_loaded = False
                for d in ["./data", "/app/data"]:
                    if os.path.exists(d):
                        for f in os.listdir(d):
                            if f.endswith(".csv"):
                                f_fuente = f.lower().replace("_catalog.csv", "").replace(".csv", "").strip()
                                if f_fuente == fuente:
                                    csv_path = os.path.join(d, f)
                                    print(f"[Plex Catalog Sync] 📄 Cargando CSV de fallback para '{name}': {csv_path}")
                                    csv_items = _read_csv_items_for_server(csv_path, fuente, cursor)
                                    if csv_items:
                                        cursor.execute("DELETE FROM catalog WHERE fuente = ?", (fuente,))
                                        cursor.executemany("""
                                            INSERT INTO catalog (fuente, tipo, titulo_serie_pelicula, temporada, episodio, titulo_episodio, visto, ano, fecha_emision, extraido_en)
                                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                        """, csv_items)
                                        conn.commit()
                                        total_inserted += len(csv_items)
                                        csv_loaded = True
                                        break
                        if csv_loaded:
                            break
                if not csv_loaded:
                    print(f"[Plex Catalog Sync] ℹ️ Servidor '{name}' no tiene CSV de fallback. Se conserva la caché previa en DB.")

        print(f"[Plex Catalog Sync] Finalizado: {total_inserted} registros insertados/actualizados.")
        return total_inserted
    except Exception as exc:
        print(f"Error in sync_plex_catalog: {exc}")
        return 0
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# Archive Candidates & NAS Storage Analyzer (/video/)                         #
# --------------------------------------------------------------------------- #

def format_size_bytes(size: int) -> str:
    """Formats bytes into human readable string (GB, MB, etc.)."""
    if not size or size <= 0:
        return "0 B"
    s = float(size)
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if s < 1024.0:
            return f"{s:.1f} {unit}" if unit in ("GB", "TB") else f"{int(s)} {unit}"
        s /= 1024.0
    return f"{s:.1f} PB"


def format_relative_time(timestamp: int, lang: str = "es") -> str:
    """Formats unix timestamp into human-readable relative time."""
    if not timestamp:
        return ""
    diff = int(time.time()) - int(timestamp)
    if diff < 0:
        return translate(lang, "backend.relative_recent")
    days = diff // 86400
    if days == 0:
        hours = diff // 3600
        return translate(lang, "backend.relative_hours_ago", count=hours) if hours > 0 else translate(lang, "backend.relative_minutes_ago")
    if days < 30:
        return translate(lang, "backend.relative_days_ago", count=days) if days > 1 else translate(lang, "backend.relative_yesterday")
    months = days // 30
    if months < 12:
        return translate(lang, "backend.relative_months_ago", count=months) if months > 1 else translate(lang, "backend.relative_one_month_ago")
    years = days // 365
    return translate(lang, "backend.relative_years_ago", count=years) if years > 1 else translate(lang, "backend.relative_one_year_ago")


def get_configured_plex_servers(db: Optional[Any] = None, check_online: bool = False) -> List[Dict[str, Any]]:
    """Returns list of configured Plex servers with their online status."""
    close_db = False
    if db is None:
        db = SessionLocal()
        close_db = True
    try:
        cfg_rows = db.query(GlobalConfig).all()
        cfg = {r.key: r.value or "" for r in cfg_rows}
        raw_servers = cfg.get("plex_servers", "[]")
        clean_raw = (raw_servers or "[]").strip().strip("'\"")
        try:
            servers = json.loads(clean_raw)
            if isinstance(servers, str):
                servers = json.loads(servers)
            if not isinstance(servers, list):
                servers = []
        except Exception:
            servers = []

        result = []
        for srv in servers:
            name = srv.get("name", "").strip()
            url = srv.get("url", "").strip()
            token = srv.get("token", "").strip()
            if not name:
                continue
            online = False
            if check_online and url:
                online, _ = check_plex_server_online(url, token, timeout=1.5)
            result.append({
                "name": name,
                "url": url,
                "online": online
            })

        if not result:
            sources = [r[0] for r in db.query(CatalogItem.fuente).distinct().all() if r[0]]
            for s in sources:
                result.append({"name": s, "url": "", "online": False})

        return result
    except Exception:
        return []
    finally:
        if close_db:
            db.close()


def _scan_archive_candidates_csv_fallback(server_name: str, ping_msg: str = "", lang: str = "es") -> Dict[str, Any]:
    """
    Fallback when Plex server is offline.
    Uses existing archive_candidates cache if available,
    or generates archive candidates from CSV files / catalog table.
    """
    from sqlalchemy import func
    s_name = server_name.lower().strip()
    db = SessionLocal()
    try:
        existing_recs = db.query(ArchiveCandidate).filter(ArchiveCandidate.server_name == s_name).all()
        has_unwatched_cache = any(not r.is_watched for r in existing_recs)
        is_csv_only_cache = all((r.size_bytes or 0) == 0 for r in existing_recs)
        if existing_recs and (has_unwatched_cache or not is_csv_only_cache):
            cand_cnt = sum(1 for r in existing_recs if not r.is_archived)
            arch_cnt = sum(1 for r in existing_recs if r.is_archived)
            return {
                "status": "ok",
                "mode": "cached",
                "server": server_name,
                "server_online": False,
                "total_records": len(existing_recs),
                "candidates_count": cand_cnt,
                "archived_count": arch_cnt,
                "message": translate(lang, "backend.archive_offline_cached", ping=ping_msg, count=cand_cnt)
            }

        # Check if catalog has items for this server; if not, look for CSV file
        cat_count = db.query(CatalogItem).filter(CatalogItem.fuente == s_name).count()
        if cat_count == 0:
            for d in ["./data", "/app/data"]:
                if os.path.exists(d):
                    for f in os.listdir(d):
                        if f.endswith(".csv"):
                            f_fuente = f.lower().replace("_catalog.csv", "").replace(".csv", "").strip()
                            if f_fuente == s_name:
                                csv_path = os.path.join(d, f)
                                conn = sqlite3.connect("data/trackertv.db")
                                cur = conn.cursor()
                                try:
                                    csv_items = _read_csv_items_for_server(csv_path, s_name, cur)
                                    if csv_items:
                                        cur.executemany("""
                                            INSERT INTO catalog (fuente, tipo, titulo_serie_pelicula, temporada, episodio, titulo_episodio, visto, ano, fecha_emision, extraido_en)
                                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                        """, csv_items)
                                        conn.commit()
                                finally:
                                    conn.close()
                                break

        new_records = []
        now_dt = datetime.now()

        # 1. Movies from catalog (watched and unwatched)
        movies = db.query(CatalogItem).filter(
            CatalogItem.fuente == s_name,
            CatalogItem.tipo == "pelicula"
        ).all()

        for m in movies:
            title = (m.titulo_serie_pelicula or "").strip()
            if not title:
                continue
            year = m.ano
            if not year and m.fecha_emision:
                try:
                    year = int(m.fecha_emision[:4])
                except Exception:
                    pass

            added_at = 0
            if m.fecha_emision:
                try:
                    added_at = int(datetime.strptime(m.fecha_emision[:10], "%Y-%m-%d").timestamp())
                except Exception:
                    pass
            if not added_at and year:
                try:
                    added_at = int(datetime(year, 1, 1).timestamp())
                except Exception:
                    pass
            if not added_at and m.extraido_en:
                try:
                    added_at = int(datetime.fromisoformat(m.extraido_en).timestamp())
                except Exception:
                    pass

            new_records.append(ArchiveCandidate(
                server_name=s_name,
                tipo="pelicula",
                title=title,
                year=year,
                added_at=added_at,
                size_bytes=0,
                file_path=f"/video/Peliculas/{title}",
                extra_info=str(year) if year else "",
                is_archived=False,
                is_watched=bool(m.visto == 1),
                scanned_at=now_dt
            ))

        # 2. Series from catalog (watched and unwatched)
        show_stats = db.query(
            CatalogItem.titulo_serie_pelicula,
            func.count(CatalogItem.id).label("total_eps"),
            func.sum(CatalogItem.visto).label("watched_eps"),
            func.count(func.distinct(CatalogItem.temporada)).label("seasons"),
            func.min(CatalogItem.ano).label("min_year"),
            func.min(CatalogItem.fecha_emision).label("min_date")
        ).filter(
            CatalogItem.fuente == s_name,
            CatalogItem.tipo == "episodio"
        ).group_by(
            CatalogItem.titulo_serie_pelicula
        ).having(
            func.count(CatalogItem.id) > 0
        ).all()

        for s in show_stats:
            title = (s.titulo_serie_pelicula or "").strip()
            if not title:
                continue
            total_eps = s.total_eps
            watched_eps = int(s.watched_eps or 0)
            is_watched = watched_eps >= total_eps
            seasons = s.seasons or 1
            year = s.min_year
            added_at = 0
            if s.min_date:
                try:
                    added_at = int(datetime.strptime(s.min_date[:10], "%Y-%m-%d").timestamp())
                except Exception:
                    pass
            if not added_at and year:
                try:
                    added_at = int(datetime(year, 1, 1).timestamp())
                except Exception:
                    pass

            extra_info = translate(lang, "backend.extra_info_eps", count=total_eps, seasons=seasons) if is_watched else translate(lang, "backend.extra_info_eps_progress", watched=watched_eps, count=total_eps, seasons=seasons)
            new_records.append(ArchiveCandidate(
                server_name=s_name,
                tipo="serie",
                title=title,
                year=year,
                added_at=added_at,
                size_bytes=0,
                file_path=f"/video/Series/{title}",
                extra_info=extra_info,
                is_archived=False,
                is_watched=is_watched,
                scanned_at=now_dt
            ))

        if new_records:
            db.query(ArchiveCandidate).filter(ArchiveCandidate.server_name == s_name).delete()
            db.add_all(new_records)
            db.commit()

            cand_cnt = len(new_records)
            return {
                "status": "ok",
                "mode": "csv_fallback",
                "server": server_name,
                "server_online": False,
                "total_records": cand_cnt,
                "candidates_count": cand_cnt,
                "archived_count": 0,
                "message": translate(lang, "backend.archive_offline_csv", ping=ping_msg, count=cand_cnt)
            }
        else:
            return {
                "status": "offline",
                "mode": "none",
                "server": server_name,
                "server_online": False,
                "message": translate(lang, "backend.archive_offline_no_csv", server=server_name, ping=ping_msg)
            }
    except Exception as exc:
        db.rollback()
        return {"status": "error", "message": translate(lang, "backend.archive_csv_error", error=exc), "server": server_name}
    finally:
        db.close()


def scan_archive_candidates_for_server(server_name: str, lang: str = "es") -> Dict[str, Any]:
    """
    Scans Plex server via API for watched movies and complete watched series.
    Categorizes them as candidates (in /video/) or already archived (outside /video/).
    Saves the results in archive_candidates table.
    """
    db = SessionLocal()
    try:
        cfg_rows = db.query(GlobalConfig).all()
        cfg = {r.key: r.value or "" for r in cfg_rows}
    finally:
        db.close()

    raw_servers = cfg.get("plex_servers", "[]")
    try:
        clean_raw = (raw_servers or "[]").strip().strip("'\"")
        servers = json.loads(clean_raw)
        if isinstance(servers, str):
            servers = json.loads(servers)
        if not isinstance(servers, list):
            servers = []
    except Exception as exc:
        return {"status": "error", "message": translate(lang, "backend.archive_config_error", error=exc), "server": server_name}

    srv_info = next((s for s in servers if s.get("name", "").lower().strip() == server_name.lower().strip()), None)
    if not srv_info:
        return _scan_archive_candidates_csv_fallback(server_name, translate(lang, "backend.archive_server_not_found"), lang=lang)

    url = srv_info.get("url", "").strip()
    token = srv_info.get("token", "").strip()
    if not url:
        return _scan_archive_candidates_csv_fallback(server_name, translate(lang, "backend.plex_url_not_configured"), lang=lang)

    is_online, ping_msg = check_plex_server_online(url, token, timeout=3.0, lang=lang)
    if not is_online:
        return _scan_archive_candidates_csv_fallback(server_name, ping_msg, lang=lang)

    clean_url = url.rstrip("/")
    headers = {"Accept": "application/json"}
    if token:
        headers["X-Plex-Token"] = token

    # 1. Fetch sections
    try:
        req = urllib.request.Request(f"{clean_url}/library/sections", headers=headers)
        with urllib.request.urlopen(req, timeout=8.0) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            sections = data.get("MediaContainer", {}).get("Directory", [])
    except Exception as exc:
        return _scan_archive_candidates_csv_fallback(server_name, f"Error al conectar con secciones: {exc}")

    new_records = []
    now_dt = datetime.now()
    s_name = server_name.lower().strip()

    # 2. Process movie sections
    for sec in sections:
        if sec.get("type") == "movie":
            sec_key = sec.get("key")
            try:
                m_req = urllib.request.Request(f"{clean_url}/library/sections/{sec_key}/all", headers=headers)
                with urllib.request.urlopen(m_req, timeout=15.0) as m_resp:
                    m_data = json.loads(m_resp.read().decode("utf-8")).get("MediaContainer", {}).get("Metadata", [])
                    for item in m_data:
                        visto = bool(item.get("viewCount", 0) > 0 or item.get("lastViewedAt") is not None)

                        files = [p.get("file", "") for med in item.get("Media", []) for p in med.get("Part", []) if p.get("file")]
                        sizes = [int(p.get("size", 0)) for med in item.get("Media", []) for p in med.get("Part", []) if p.get("size")]
                        if not files:
                            continue

                        in_video = any("/video/" in f.lower() for f in files)
                        title = item.get("title", "").strip()
                        if not title:
                            continue

                        year = item.get("year")
                        if not year and item.get("originallyAvailableAt"):
                            try:
                                year = int(item["originallyAvailableAt"][:4])
                            except Exception:
                                pass

                        added_at = int(item.get("addedAt") or 0)
                        size_bytes = sum(sizes)
                        file_path = next((f for f in files if "/video/" in f.lower()), files[0])

                        new_records.append(ArchiveCandidate(
                            server_name=s_name,
                            tipo="pelicula",
                            title=title,
                            year=year,
                            added_at=added_at,
                            size_bytes=size_bytes,
                            file_path=file_path,
                            extra_info=str(year) if year else "",
                            is_archived=not in_video,
                            is_watched=visto,
                            scanned_at=now_dt
                        ))
            except Exception as exc:
                print(f"[Archive Scan] Error procesando sección de películas {sec_key}: {exc}")

    # 3. Process show sections
    for sec in sections:
        if sec.get("type") == "show":
            sec_key = sec.get("key")
            try:
                # Fetch all leaves (episodes) for files and sizes
                e_req = urllib.request.Request(f"{clean_url}/library/sections/{sec_key}/allLeaves", headers=headers)
                with urllib.request.urlopen(e_req, timeout=20.0) as e_resp:
                    episodes = json.loads(e_resp.read().decode("utf-8")).get("MediaContainer", {}).get("Metadata", [])

                show_episodes = {}
                for ep in episodes:
                    gp_key = ep.get("grandparentRatingKey")
                    if not gp_key:
                        continue
                    files = [p.get("file", "") for med in ep.get("Media", []) for p in med.get("Part", []) if p.get("file")]
                    sizes = [int(p.get("size", 0)) for med in ep.get("Media", []) for p in med.get("Part", []) if p.get("size")]
                    show_episodes.setdefault(gp_key, []).append({
                        "files": files,
                        "size": sum(sizes),
                        "added_at": int(ep.get("addedAt") or 0)
                    })

                # Fetch shows
                s_req = urllib.request.Request(f"{clean_url}/library/sections/{sec_key}/all", headers=headers)
                with urllib.request.urlopen(s_req, timeout=12.0) as s_resp:
                    shows = json.loads(s_resp.read().decode("utf-8")).get("MediaContainer", {}).get("Metadata", [])

                for show in shows:
                    leaf_count = show.get("leafCount", 0)
                    viewed_count = show.get("viewedLeafCount", 0)
                    if leaf_count <= 0:
                        continue
                    is_watched = viewed_count >= leaf_count

                    r_key = show.get("ratingKey")
                    eps = show_episodes.get(r_key, [])
                    all_files = [f for ep in eps for f in ep["files"] if f]
                    if not all_files:
                        continue

                    in_video = any("/video/" in f.lower() for f in all_files)
                    total_size = sum(ep["size"] for ep in eps)
                    child_count = show.get("childCount", 1)

                    title = show.get("title", "").strip()
                    if not title:
                        continue

                    year = show.get("year")
                    added_at = int(show.get("addedAt") or 0)
                    if not added_at and eps:
                        added_at = min((ep["added_at"] for ep in eps if ep["added_at"]), default=0)

                    file_path = next((f for f in all_files if "/video/" in f.lower()), all_files[0])
                    extra_info = translate(lang, "backend.extra_info_eps", count=leaf_count, seasons=child_count) if is_watched else translate(lang, "backend.extra_info_eps_progress", watched=viewed_count, count=leaf_count, seasons=child_count)

                    new_records.append(ArchiveCandidate(
                        server_name=s_name,
                        tipo="serie",
                        title=title,
                        year=year,
                        added_at=added_at,
                        size_bytes=total_size,
                        file_path=file_path,
                        extra_info=extra_info,
                        is_archived=not in_video,
                        is_watched=is_watched,
                        scanned_at=now_dt
                    ))
            except Exception as exc:
                print(f"[Archive Scan] Error procesando sección de series {sec_key}: {exc}")

    cand_cnt = sum(1 for r in new_records if not r.is_archived)
    arch_cnt = sum(1 for r in new_records if r.is_archived)

    # 4. Save to database
    db = SessionLocal()
    try:
        db.query(ArchiveCandidate).filter(ArchiveCandidate.server_name == s_name).delete()
        if new_records:
            db.add_all(new_records)
        db.commit()
    except Exception as exc:
        db.rollback()
        return {"status": "error", "message": translate(lang, "backend.archive_db_error", error=exc), "server": server_name}
    finally:
        db.close()

    return {
        "status": "ok",
        "server": server_name,
        "total_records": len(new_records),
        "candidates_count": cand_cnt,
        "archived_count": arch_cnt
    }


def get_archive_candidates(server_name: str, tipo: str = "todos", watched: bool = True, limit: int = 10, db: Optional[Any] = None, lang: str = "es") -> Dict[str, Any]:
    """
    Retrieves the top archive candidates for a server, filtered by watched status.
    If no records exist yet in the database for this server, triggers a scan.
    """
    close_db = False
    if db is None:
        db = SessionLocal()
        close_db = True

    try:
        s_name = server_name.lower().strip()
        want_watched = bool(watched)

        # Check if we have cached records for this server (or missing unwatched records on upgrade)
        cached_count = db.query(ArchiveCandidate).filter(ArchiveCandidate.server_name == s_name).count()
        unwatched_count = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_watched == False
        ).count()
        scan_msg = None
        server_online = True
        scan_mode = "api"
        if cached_count == 0 or (not want_watched and unwatched_count == 0):
            scan_res = scan_archive_candidates_for_server(s_name, lang=lang)
            server_online = scan_res.get("server_online", scan_res.get("status") == "ok")
            scan_msg = scan_res.get("message")
            scan_mode = scan_res.get("mode", "api")
            if scan_res.get("status") in ("offline", "error") and db.query(ArchiveCandidate).filter(ArchiveCandidate.server_name == s_name).count() == 0:
                return {
                    "status": scan_res.get("status"),
                    "server": s_name,
                    "server_online": False,
                    "mode": scan_mode,
                    "message": scan_res.get("message"),
                    "watched": want_watched,
                    "candidates": [],
                    "total_candidates": 0,
                    "total_archived": 0,
                    "movies_count": 0,
                    "shows_count": 0,
                    "top10_size": "0 B",
                    "total_candidates_size": "0 B",
                    "last_scanned": None,
                }

        # Query stats for selected watched mode
        total_candidates = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_archived == False,
            ArchiveCandidate.is_watched == want_watched
        ).count()

        total_archived = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_archived == True,
            ArchiveCandidate.is_watched == want_watched
        ).count()

        movies_count = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_archived == False,
            ArchiveCandidate.is_watched == want_watched,
            ArchiveCandidate.tipo == "pelicula"
        ).count()

        shows_count = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_archived == False,
            ArchiveCandidate.is_watched == want_watched,
            ArchiveCandidate.tipo == "serie"
        ).count()

        # Sum total size of matching candidates in /video/
        total_size_query = db.query(ArchiveCandidate.size_bytes).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_archived == False,
            ArchiveCandidate.is_watched == want_watched
        ).all()
        total_candidates_size_bytes = sum(r[0] or 0 for r in total_size_query)

        # Query candidates based on tipo and watched filters
        base_query = db.query(ArchiveCandidate).filter(
            ArchiveCandidate.server_name == s_name,
            ArchiveCandidate.is_watched == want_watched
        )

        if tipo == "archivados":
            base_query = base_query.filter(ArchiveCandidate.is_archived == True).order_by(ArchiveCandidate.added_at.desc()).limit(50)
        else:
            base_query = base_query.filter(ArchiveCandidate.is_archived == False)
            if tipo == "pelicula":
                base_query = base_query.filter(ArchiveCandidate.tipo == "pelicula")
            elif tipo == "serie":
                base_query = base_query.filter(ArchiveCandidate.tipo == "serie")
            # Oldest added first!
            base_query = base_query.order_by(ArchiveCandidate.added_at.asc()).limit(limit)

        items = base_query.all()
        top10_size_bytes = sum(it.size_bytes or 0 for it in items)

        last_item = db.query(ArchiveCandidate.scanned_at).filter(
            ArchiveCandidate.server_name == s_name
        ).first()
        last_scanned_str = last_item[0].strftime("%d/%m/%Y %H:%M") if last_item and last_item[0] else None

        results = []
        for rank, it in enumerate(items, 1):
            dt_formatted = ""
            if it.added_at:
                try:
                    dt_formatted = datetime.fromtimestamp(it.added_at).strftime("%d/%m/%Y")
                except Exception:
                    dt_formatted = ""

            results.append({
                "id": it.id,
                "rank": rank,
                "server_name": it.server_name,
                "tipo": it.tipo,
                "title": it.title,
                "year": it.year,
                "added_at": it.added_at,
                "added_at_formatted": dt_formatted,
                "added_at_relative": format_relative_time(it.added_at, lang=lang),
                "size_bytes": it.size_bytes,
                "size_formatted": format_size_bytes(it.size_bytes) if (it.size_bytes and it.size_bytes > 0) else ("—" if not it.size_bytes else "0 B"),
                "file_path": it.file_path,
                "extra_info": (re.sub(r"\btemp\)$", "seasons)", it.extra_info or "") if normalize_lang(lang) == "en" else re.sub(r"\bseasons\)$", "temp)", it.extra_info or "")),
                "is_archived": it.is_archived,
                "is_watched": it.is_watched,
            })

        return {
            "status": "ok",
            "server": s_name,
            "server_online": server_online,
            "mode": scan_mode,
            "message": scan_msg,
            "tipo": tipo,
            "watched": want_watched,
            "candidates": results,
            "total_candidates": total_candidates,
            "total_archived": total_archived,
            "movies_count": movies_count,
            "shows_count": shows_count,
            "top10_size": format_size_bytes(top10_size_bytes) if top10_size_bytes > 0 else ("0 B" if total_candidates == 0 else "— (CSV)"),
            "total_candidates_size": format_size_bytes(total_candidates_size_bytes) if total_candidates_size_bytes > 0 else ("0 B" if total_candidates == 0 else "— (CSV)"),
            "last_scanned": last_scanned_str,
        }
    finally:
        if close_db:
            db.close()


