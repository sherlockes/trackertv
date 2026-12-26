# TrackerTV

Hub web unificado para gestionar medios audiovisuales procedentes de trackers:
monitoriza feeds RSS de trackers, avisa por Telegram de las novedades, cruza
esos lanzamientos con el catálogo de uno o varios servidores Plex y ayuda a
detectar episodios que faltan, contenido candidato a archivar y el estado del
seeding en qBittorrent.

La interfaz está disponible en **español e inglés** y funciona como una única
aplicación web (FastAPI + Jinja2) con base de datos SQLite y tareas en segundo
plano programadas con APScheduler.

## Capturas

Vista móvil de las pantallas principales (con datos de demostración):

| Dashboard RSS | Catálogo LibPlex | Nuevos episodios |
| --- | --- | --- |
| <img src="docs/screenshots/dashboard-rss.png" alt="Dashboard RSS en móvil" width="260"> | <img src="docs/screenshots/libplex.png" alt="Catálogo LibPlex en móvil" width="260"> | <img src="docs/screenshots/nuevos-episodios.png" alt="Nuevos episodios en móvil" width="260"> |

| Candidatos a archivar | Sedeo en qBittorrent | Ajustes |
| --- | --- | --- |
| <img src="docs/screenshots/archivar.png" alt="Candidatos a archivar en móvil" width="260"> | <img src="docs/screenshots/sedeo.png" alt="Panel de sedeo en móvil" width="260"> | <img src="docs/screenshots/ajustes.png" alt="Ajustes en móvil" width="260"> |

## Características

### Feeds RSS de trackers

- Alta, edición, activación/desactivación y borrado de feeds RSS, con
  ejecución manual de un feed o de todos a la vez.
- Chequeo periódico automático de todos los feeds (intervalo configurable,
  60 minutos por defecto) y opción de chequear al arrancar.
- Asistente interactivo de configuración: descarga ítems reales del RSS y
  ayuda a construir las reglas de limpieza de títulos, extracción de tamaño y
  formato de enlace con vista previa del mensaje resultante.
- Transformaciones por feed mediante expresiones regulares:
  - limpieza previa del título,
  - extracción de información extra (p. ej. el tamaño),
  - reemplazo avanzado en el título (con grupos tipo `$1`),
  - transformación del enlace, uso del GUID y prefijo de URL para GUID,
  - cabeceras HTTP personalizadas para feeds privados (cookies, etc.).
- Probador de regex en vivo integrado en el formulario del feed.
- Deduplicación de ítems ya procesados y registro de errores por feed
  (último error y contador de errores consecutivos).

### Notificaciones por Telegram

- Envío de novedades a un bot de Telegram (token y chat ID globales, con
  posibilidad de sobrescribirlos por feed).
- Mensajes agrupados con límite de ítems por mensaje configurable.
- Modo nocturno silencioso: franja horaria en la que los mensajes se envían
  sin notificación.
- Avisos de error cuando un feed falla y botón de mensaje de prueba.
- Opción de notificar solo los episodios que faltan en Plex, en lugar de
  todas las novedades RSS.

### Apertura de registros

- Vigilancia de páginas de trackers desde Ajustes: añade los sites que
  quieras (nombre y URL) y TrackerTV los comprueba periódicamente
  (30 minutos por defecto, configurable).
- Como no se sabe qué muestra cada site cuando abre el registro, se detecta
  el **cambio respecto a la página habitual**: la primera comprobación guarda
  la referencia sin avisar y cualquier cambio confirmado se notifica por
  Telegram como posible apertura. Al comparar se ignoran scripts, contadores,
  fechas y tokens, y el cambio debe repetirse en una segunda descarga
  segundos después, para no avisar por contenido rotativo. Si una página
  cambia en cada descarga se marca como inestable y no se avisa; se pueden
  definir expresiones regulares de texto a ignorar por site.
- Cada site muestra su estado (sin cambios, cambio detectado, error o
  página inestable), última comprobación y último cambio, con botones para
  comprobar ahora, restablecer la referencia y activar/desactivar la
  vigilancia. Los avisos pueden ir a un chat de Telegram distinto del global
  y sonar también durante el modo silencioso (configurable).

### Histórico y buscador de series (Archive Finder)

- Histórico de lanzamientos RSS parseados por serie, temporada y episodio,
  con sincronización periódica desde la base activa (cada 30 minutos) y
  límites de retención configurables.
- Limpieza automática de títulos «sucios» de los releases para extraer
  nombre de serie, temporada y episodio; opcionalmente con ayuda de un modelo
  de IA vía OpenRouter (clave y modelo configurables).
- Buscador de series sobre el histórico y los ítems recientes, con selección
  de temporada/episodio y enlaces a los releases encontrados.
- Estadísticas de actividad (volumen diario/mensual, totales por periodo) en
  el dashboard.

### Catálogo Plex (LibPlex)

- Sincronización del catálogo de películas y episodios desde uno o varios
  servidores Plex, por API (URL + token `X-Plex-Token`) o desde archivos CSV
  de exportación colocados en `data/` (p. ej. `mi-servidor_catalog.csv`), con
  intervalo de sincronización configurable (60 minutos por defecto).
- Estado de cada servidor (en línea, solo CSV, API + CSV) y recarga manual
  del catálogo.
- Enriquecimiento de metadatos con TVMaze: año de la serie, fechas de emisión
  y duración de episodios, con caché en base de datos.
- Búsqueda en el catálogo, listado de series con detalle por temporadas y
  episodios, novedades recientes, fuentes y recomendaciones vía API.

### Episodios que faltan

- Escaneo diario programado (hora configurable, 09:00 por defecto) que
  compara los lanzamientos RSS con el catálogo Plex y genera alertas de
  episodios ausentes, agrupadas por serie.
- Descarte de alertas individuales o por grupo para que no vuelvan a
  aparecer, y notificación opcional por Telegram.

### Candidatos a archivar

- Escaneo de servidores Plex para localizar películas y series vistas y
  antiguas candidatas a archivar, con tamaño, fecha de incorporación y ruta,
  filtrado por servidor y tipo.

### Seeding

- Panel de torrents en seeding desde la WebUI de qBittorrent (URL, usuario y
  contraseña configurables, con botón de prueba de conexión), con refresco
  manual, caché con snapshot persistente y borrado de torrents desde la web.
- Lectura de errores de seeding desde el log de Transmission
  (`transmissiond.log`) si está montado en `/app/logs`.

### Administración

- Página de configuración completa: idioma, intervalos, Telegram, Plex,
  qBittorrent, OpenRouter, hora del escaneo de faltantes, etc.
- Copia de seguridad y restauración de la base de datos SQLite desde la web.
- Visor de logs de la aplicación (`data/app.log`, rotación de 5 MB × 3) con
  opción de vaciado.
- API REST JSON para feeds, búsqueda, series, faltantes, archivo, seeding y
  estado de servidores Plex (ver más abajo).

## Stack y estructura

- **Backend:** Python 3.12, FastAPI, Uvicorn, SQLAlchemy, APScheduler,
  feedparser, httpx.
- **Frontend:** plantillas Jinja2 + Bootstrap 5 (CDN) y CSS propio.
- **Datos:** SQLite en `data/trackertv.db` (se crea sola al arrancar).

| Archivo | Descripción |
| --- | --- |
| `main.py` | Aplicación FastAPI: rutas web y API, configuración, logs, backup |
| `models.py` | Modelos SQLAlchemy y creación/migración de la base de datos |
| `rss_engine.py` | Motor RSS, programador de tareas, Telegram, histórico y faltantes |
| `plex_indexer.py` | Sincronización Plex (API/CSV), metadatos TVMaze y archivo |
| `qbittorrent_client.py` | Cliente de la WebUI de qBittorrent para el panel de seeding |
| `translations.py` | Textos de la interfaz en español e inglés |
| `templates/` | Plantillas HTML (dashboard, configuración, edición, logs) |
| `static/` | CSS y favicon |
| `data/` | Base de datos, log y CSV de catálogo (persistente, no versionar) |
| `Dockerfile` / `docker-compose.yml` | Imagen y despliegue con Docker |
| `docs/screenshots/` | Capturas de la vista móvil usadas en este README |

## Puesta en marcha

### Requisitos

- Docker con el plugin Compose (recomendado), o Python 3.12 para ejecución
  local.
- Opcional, según las funciones que se quieran usar: un bot de Telegram,
  uno o varios servidores Plex, qBittorrent con WebUI activada y una clave
  de OpenRouter.

### Opción A: Docker Compose (despliegue actual)

El `docker-compose.yml` del proyecto está pensado para convivir con un proxy
inverso (p. ej. Nginx Proxy Manager) en una red Docker externa llamada
`proxy`, por lo que **no publica ningún puerto**: la app escucha en el puerto
8000 dentro de esa red.

```bash
# 1. Crear la red externa si no existe (solo la primera vez)
docker network create proxy

# 2. Crear los directorios que se montan como volúmenes
mkdir -p data ../libplex/data ../rsstracker/data ~/logs

# 3. Construir y levantar
docker compose up -d --build

# 4. Comprobar que está en marcha
docker compose ps
docker compose logs -f trackertv
```

Después hay que dar de alta el host en el proxy inverso apuntando a
`trackertv:8000` dentro de la red `proxy`.

Notas sobre los volúmenes del compose:

- `./data:/app/data` — base de datos, log y CSV de catálogo. Es el volumen
  imprescindible para no perder datos.
- Los archivos `.py`, `templates/` y `static/` se montan en caliente: editar
  el código en el host y reiniciar el contenedor (`docker compose restart`)
  basta, sin reconstruir la imagen. Si cambian `requirements.txt` o el
  `Dockerfile`, sí hay que reconstruir con `--build`.
- `../libplex/data` y `../rsstracker/data` (solo lectura) son datos heredados
  de las apps anteriores; si no existen en tu instalación, crea los
  directorios vacíos o elimina esos dos volúmenes del compose.
- `${HOME}/logs:/app/logs:ro` expone el log de Transmission para el
  panel de seeding; ajústalo a tu ruta o elimínalo si no lo usas.
- La zona horaria se puede fijar con la variable `TZ` (por defecto
  `Europe/Madrid`).

### Opción B: Docker sin proxy inverso (acceso directo)

Si quieres acceder directamente por puerto, añade la publicación del puerto y
quita la red externa en `docker-compose.yml`:

```yaml
services:
  trackertv:
    build: .
    container_name: trackertv
    environment:
      - TZ=${TZ:-Europe/Madrid}
    ports:
      - "8000:8000"
    volumes:
      - ./data:/app/data
      # ... resto de volúmenes igual que en el compose original
    restart: unless-stopped
# y elimina el bloque networks: (tanto el del servicio como el global)
```

```bash
mkdir -p data
docker compose up -d --build
```

La web quedará en `http://localhost:8000`.

### Opción C: Ejecución local con Python

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
mkdir -p data
uvicorn main:app --host 0.0.0.0 --port 8000
```

La base de datos y la configuración por defecto se crean automáticamente en
el primer arranque.

## Primeros pasos tras arrancar

1. Entra en **Configuración** (`/config`) y ajusta el idioma y el intervalo
   de chequeo de feeds.
2. **Telegram (opcional):** crea un bot con @BotFather, pega el token y el
   ID de chat (negativo para grupos, p. ej. `-100…`) y envía el mensaje de
   prueba.
3. **Plex (opcional):** añade tus servidores con nombre, URL
   (p. ej. `http://192.168.1.50:32400`) y token, y prueba la conexión. Como
   alternativa o complemento, deja archivos `*_catalog.csv` en `data/` con
   columnas `tipo`, `titulo_serie_pelicula`, `temporada`, `episodio`,
   `titulo_episodio`, `visto` y `extraido_en`.
4. **qBittorrent (opcional):** indica la URL de la WebUI y las credenciales
   para activar el panel de seeding, y prueba la conexión.
5. **OpenRouter (opcional):** si quieres limpieza de títulos asistida por IA,
   añade tu clave API y el modelo a usar.
6. Crea tu primer feed en **Añadir Feed** (`/feeds/new`): pega la URL RSS del
   tracker y usa el asistente para generar las reglas de título, tamaño y
   enlace a partir de ítems reales.
7. Ejecuta el feed manualmente una vez para comprobar que los ítems se
   registran y, si lo has configurado, que llega el aviso a Telegram.

## Tareas programadas

| Tarea | Frecuencia |
| --- | --- |
| Chequeo de todos los feeds RSS | Intervalo configurable (60 min por defecto) |
| Sincronización del histórico | Cada 30 minutos |
| Sincronización del catálogo Plex | Intervalo configurable (60 min por defecto) |
| Escaneo de episodios que faltan | Diario, a la hora configurada (09:00 por defecto) |
| Comprobación de apertura de registros | Intervalo configurable (30 min por defecto) |

## API principal

Además de las páginas web, la app expone endpoints JSON, entre otros:

- `GET /api/feeds`, `GET /api/recent`, `GET /api/search`
- `GET /api/series`, `GET /api/series/detail`, `GET /api/series/search`
- `GET /api/missing`, `POST /api/missing/scan`
- `GET /api/archive/candidates`, `POST /api/archive/scan`
- `GET /api/seeding/torrents`, `POST /api/seeding/refresh`
- `GET /api/plex/servers-status`, `POST /api/catalog/reload`
- `GET /api/sources` (alias `/api/fuentes`), `GET /api/recommend`
- `GET/POST /api/registration-sites`,
  `POST /api/registration-sites/{id}` (+ `/check`, `/reset-baseline`, `/delete`)

## Seguridad

La aplicación **no tiene autenticación propia**: quien acceda a la web puede
ver y cambiar la configuración, incluidos tokens y contraseñas guardados en
la base de datos. No la expongas directamente a internet; sírvela detrás de
un proxy inverso con autenticación o dentro de una red privada
(Tailscale/Headscale, VPN, LAN).

## Mantenimiento

```bash
docker compose logs -f trackertv     # logs del contenedor
docker compose restart trackertv     # reiniciar tras editar código montado
docker compose up -d --build         # reconstruir tras cambiar dependencias
```

- La copia de seguridad completa (feeds, configuración e histórico) se
  descarga y restaura desde **Configuración → Copias de seguridad**; basta
  también con copiar `data/trackertv.db` con el contenedor parado.
- Si un feed devuelve errores (p. ej. `403 Forbidden`), revisa en el
  dashboard su último error y en **Registros** (`/logs`) el detalle; suele
  deberse a cookies caducadas en las cabeceras personalizadas o a que el
  tracker ha cambiado la URL del RSS.

## Licencia

Este proyecto se distribuye bajo la licencia [MIT](LICENSE).
