# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "d32e3610-03ed-40c7-840d-0aadd1161605",
# META       "default_lakehouse_name": "LH_Bronce",
# META       "default_lakehouse_workspace_id": "790e1805-0bbc-4d8e-9ca6-7c019722d094",
# META       "known_lakehouses": [
# META         {
# META           "id": "d32e3610-03ed-40c7-840d-0aadd1161605"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Carga TUNI (Sunedu) → Lakehouse
# 
# Descarga los archivos publicados en TUNI y los carga en tablas Delta, una por categoría.
# Procesa las **9 categorías** que publica TUNI: Docente, Ingresante, Matriculado, Egresado, Carnés Universitarios, Oferta universitaria, Postulante, GYT Extranjeros y GYT Nacionales.
# 
# ## Características
# - **Carga incremental**: solo procesa los archivos del catálogo de TUNI que no tienen una carga `OK` en el log. El modo `reproceso` vuelve a cargar lo que se indique.
# - **Archivos originales**: se guardan en `Files/raw` mientras `CONSERVAR_CRUDO = True`. Con `False` se borran tras cargar, incluso si la carga falla.
# - **Columnas técnicas** en cada tabla de datos: `_categoria`, `_periodo`, `_id_archivo`, `_run_id`, `_cargado_en` y `_fecha_corte`.
# - **Datos personales**: las bases identifican a cada persona con un código anónimo (`guid_persona` o `identificador_persona`) y no traen número de documento. Algunas incluyen discapacidad a nivel individual. La lista `COLUMNAS_PROHIBIDAS` permite descartar columnas al cargar y verifica que no queden en la tabla.
# - **Fecha de corte**: se lee `data.fecha` de la respuesta de TUNI, que es la fecha que muestra el portal. El campo `data.etlload` (cuándo TUNI cargó sus datos) no se usa. Si no se obtiene, queda anotado en el campo `mensaje` de la corrida.
# - **Oferta universitaria**: cada corrida agrega una foto identificada por `_fecha_corte` y conserva las anteriores.
# - **Encoding**: por defecto `auto`. Spark solo acepta UTF-8, ISO-8859-1, US-ASCII, UTF-16 y UTF-32; el notebook detecta UTF-8 o ISO-8859-1 por archivo y registra el usado en `tuni_log_archivos.encoding`. Un valor no válido falla al inicio, antes de descargar.
# - **Nombres de columna**: se normalizan y los repetidos reciben sufijo `_1`, `_2`... sin chocar con otras columnas.
# - **Logs**: `tuni_log_ejecuciones` (una fila por corrida, con `version_codigo`) y `tuni_log_archivos` (una fila por archivo, con `columnas_descartadas`).
# - **Corridas simultáneas**: una corrida `EN_CURSO` por más de 6 horas se marca `ABANDONADA`. Si dos corridas arrancan casi a la vez, la segunda se retira (`ABORTADA`).
# - **Alerta**: si hay archivos con error, el notebook falla al final (parámetro `fallar_con_errores`) para que el pipeline se ponga en rojo y envíe el aviso.
# 
# ## Parámetros
# | Parámetro | Valores | Por defecto | Qué hace |
# |---|---|---|---|
# | `categorias` | `TODAS` (las 9) o lista separada por comas | `TODAS` | Categorías a procesar |
# | `formato` | `txt` o `csv` | `txt` | Qué versión del archivo descargar |
# | `modo` | `incremental` o `reproceso` | `incremental` | Ver abajo |
# | `periodos` | vacío (todos) o lista separada por comas | vacío | Filtra periodos. Coincidencia exacta |
# | `sep` | `\|`, `,`, `;` o `TAB` | `\|` | Delimitador del archivo |
# | `encoding` | `auto`, `UTF-8`, `ISO-8859-1`, `US-ASCII`, `UTF-16`... | `auto` | Codificación del archivo. `auto` prueba UTF-8 y, si no es válido, usa ISO-8859-1 |
# | `fallar_con_errores` | `true` o `false` | `true` | Si hay archivos con error, termina con falla |
# 
# **Categorías válidas:** Docente, Ingresante, Matriculado, Egresado, Carnés Universitarios,
# Oferta universitaria, Postulante, GYT Extranjeros, GYT Nacionales (no distingue tildes ni mayúsculas).
# 
# **Periodos:** se escriben tal como los publica TUNI: `2025-II`, `2025-I` (semestrales) o `2025` (anuales).
# `2025` NO incluye `2025-I` ni `2025-II`. Oferta universitaria usa `Sin Periodo`.
# 
# ## Modos
# - **incremental**: procesa solo lo que no tenga una carga `OK` en el log (se compara el `id` del archivo en el catálogo de TUNI).
#   `Oferta universitaria` (sin periodo) se procesa siempre: agrega una foto nueva, y si ya existe la foto de esa misma `_fecha_corte`, la reemplaza. Es el modo de la ejecución programada.
# - **reproceso**: vuelve a descargar y a cargar lo que coincida con `categorias` y `periodos`, aunque ya esté cargado.
#   El periodo se sobrescribe. Úsalo para corregir o actualizar un periodo.
# - Limitación: si TUNI republica un periodo conservando el mismo `id`, el modo incremental no lo detecta. Usa `reproceso`.
# 
# ## Oferta universitaria: fotos
# - La tabla `tuni_oferta_universitaria` acumula una foto por cada `_fecha_corte`. Para la oferta vigente, filtra la `_fecha_corte` más reciente; para ver cambios en el tiempo, usa todas.
# - No se usa para contar (los conteos salen de las bases de eventos). Sirve para enriquecer programas con duración, modalidad, autorización y datos del local.
# - Si la fecha de corte no se obtiene (`NULL`), esa foto se reemplaza en cada corrida: revisa el campo `mensaje` del log.
# - Si una corrida de `reproceso` cambia el contenido de la misma `_fecha_corte`, esa foto se actualiza.
# 
# ## Dónde queda cada cosa
# - Archivos originales: `Files/raw/tuni/<categoria>/<periodo>/` (se conservan mientras `CONSERVAR_CRUDO = True`).
# - Datos: tablas `tuni_<categoria>` (ej. `tuni_postulante`), con las columnas
#   `_categoria`, `_periodo`, `_id_archivo`, `_run_id`, `_cargado_en`, `_fecha_corte` al final.
# - Logs: `tuni_log_ejecuciones` (una fila por corrida) y `tuni_log_archivos` (una fila por archivo).
# - Estados de una corrida: `EN_CURSO`, `OK`, `CON_ERRORES`, `FALLO`, `ABANDONADA`, `ABORTADA`.
# 
# ## Antes de ejecutar
# 1. Adjunta `LH_Bronce` como lakehouse predeterminado y usa el Environment `ENV_Plataforma`.
# 2. Con el primer resultado, revisa que tildes y eñes se vean bien. Si ves `Ã` o `�`, fija el parámetro `encoding` (`UTF-8` o `ISO-8859-1`) en lugar de `auto`.
# 
# ## En el pipeline
# 1. En la celda de parámetros: menú "..." de la celda → *Toggle parameter cell*.
# 2. En la actividad Notebook, pestaña *Settings* → *Base parameters*: crea los parámetros con los mismos nombres (todos de tipo String).
# 3. Con `fallar_con_errores = true` la actividad queda en rojo si algún archivo falla; el mensaje trae el resumen en JSON.
#    Con `false`, el notebook devuelve el resumen: `@activity('NombreActividad').output.result.exitValue`.


# PARAMETERS CELL ********************

# ============ PARÁMETROS (los valores de abajo son los predeterminados) ============
# Desde el pipeline se reemplazan con los "Base parameters" de la actividad Notebook.
# Todos llegan como texto. Ver el instructivo de la primera celda.
categorias         = "TODAS"        # TODAS (las 9) | Postulante,Docente,...
formato            = "txt"          # txt | csv
modo               = "incremental"  # incremental | reproceso
periodos           = ""             # vacío = todos | 2025,2024-II,...
sep                = "|"            # | , ; TAB
encoding           = "auto"         # auto | UTF-8 | ISO-8859-1 | US-ASCII | UTF-16 ...
fallar_con_errores = "true"         # true = el notebook falla al final si hubo archivos con error

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import codecs
import json
import os
import re
import shutil
import time
import unicodedata
import uuid
import zipfile
from datetime import datetime, timedelta
from urllib.parse import parse_qs, unquote, urlparse

import requests
from pyspark.sql import functions as F

# ============ CONSTANTES DEL PROCESO (no son parámetros) ============
VERSION_CODIGO = "1.0"
# Las 9 categorías que publica TUNI.
CATEGORIAS_VALIDAS = ["Docente", "Ingresante", "Matriculado", "Egresado", "Carnés Universitarios",
                      "Oferta universitaria", "Postulante", "GYT Extranjeros", "GYT Nacionales"]
SNAPSHOT        = ["Oferta universitaria"]  # sin periodo: cada corrida agrega una foto (se identifica por _fecha_corte)
HORAS_BLOQUEO   = 6                         # una corrida EN_CURSO bloquea otra durante este tiempo
CONSERVAR_CRUDO = True                      # False = borra el archivo original tras cargarlo (ahorra espacio)
# Columnas que se descartan al cargar (nombres ya limpiados por limpiar()).
# Hoy se cargan todas las columnas. Para descartar alguna desde aquí (por ejemplo, las de discapacidad a nivel
# individual), agrega sus nombres a la lista: ["nombre_columna"].
COLUMNAS_PROHIBIDAS = []
# Codificaciones que acepta el lector CSV de Spark (windows-1252 NO está en la lista).
ENCODINGS_SPARK = {"utf-8", "iso-8859-1", "us-ascii", "utf-16", "utf-16be", "utf-16le", "utf-32"}
RUTA_FC, MODULO_FC = "general", ""          # llamada de FechaCorte (con modulo vacío o INSTITUCIONAL devolvió la misma fecha)

API  = "https://portalapi.tuni.pe/api/serviciotuni"
H    = {"Content-Type": "application/json", "Accept": "application/json"}
RAIZ = "/lakehouse/default/Files/raw/tuni"   # requiere lakehouse predeterminado adjunto

# ============ UTILIDADES ============
def limpiar(s):
    """Normaliza texto: sin tildes, minúsculas, solo letras/números/_ (para tablas, carpetas y columnas)."""
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()
    return re.sub(r"\W+", "_", s.strip().lower()).strip("_")

def sql_txt(s):
    """Escapa comillas simples para usar texto dentro de sentencias SQL."""
    return (s or "").replace("'", "''")

def nombres_unicos(cols):
    """Nombres de columna limpios y sin repetir (un nombre repetido recibe _1, _2... hasta encontrar uno libre)."""
    usados, salida = set(), []
    for i, c in enumerate(cols):
        base = limpiar(c) or f"col_{i}"
        n, k = base, 0
        while n in usados:
            k += 1
            n = f"{base}_{k}"
        usados.add(n)
        salida.append(n)
    return salida

def es_prohibida(col):
    """True si la columna (ya limpiada) es una de COLUMNAS_PROHIBIDAS o una copia con sufijo (_1, _2...)."""
    return any(col == p or re.fullmatch(rf"{re.escape(p)}_\d+", col) for p in COLUMNAS_PROHIBIDAS)

def http(metodo, url, reintentos=3, **kw):
    """Petición HTTP con reintentos ante fallos de red o errores 429/5xx."""
    timeout, ultimo = kw.pop("timeout", 120), None
    for i in range(reintentos):
        try:
            r = requests.request(metodo, url, timeout=timeout, **kw)
            if r.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(f"HTTP {r.status_code}")
            return r
        except requests.RequestException as e:
            ultimo = e; time.sleep(2 * (2 ** i))
    raise ultimo

# ============ VALIDACIÓN DE PARÁMETROS ============
FORMATO  = formato.strip().lower()
MODO     = modo.strip().lower()
EXT      = "." + FORMATO
ENCODING = encoding.strip()
if ENCODING.lower() != "auto" and ENCODING.lower() not in ENCODINGS_SPARK:
    raise ValueError(f"encoding '{ENCODING}' no es válido para Spark. Usa 'auto' o uno de: {sorted(ENCODINGS_SPARK)}")
SEP      = "\t" if sep.strip().upper() in ("TAB", "\\T") else sep
FALLAR   = fallar_con_errores.strip().lower() in ("true", "1", "si", "sí")
if FORMATO not in ("txt", "csv"):             raise ValueError("formato debe ser 'txt' o 'csv'")
if MODO not in ("incremental", "reproceso"):  raise ValueError("modo debe ser 'incremental' o 'reproceso'")
if not SEP:                                   raise ValueError("sep no puede estar vacío")

mapa_cat = {limpiar(c): c for c in CATEGORIAS_VALIDAS}
if categorias.strip().upper() == "TODAS":
    CATS = CATEGORIAS_VALIDAS[:]
else:
    pedidas = [c.strip() for c in categorias.split(",") if c.strip()]
    desconocidas = [c for c in pedidas if limpiar(c) not in mapa_cat]
    if desconocidas:
        raise ValueError(f"Categorías no válidas: {desconocidas}. Válidas: {CATEGORIAS_VALIDAS}")
    CATS = [mapa_cat[limpiar(c)] for c in pedidas]
PERIODOS = {p.strip().lower() for p in periodos.split(",") if p.strip()}   # vacío = todos

# ============ TABLAS DE LOG (se crean solo si no existen; se agregan columnas nuevas si faltan) ============
LOG_EJEC = {"run_id": "STRING", "inicio": "TIMESTAMP", "fin": "TIMESTAMP", "estado": "STRING",
            "modo": "STRING", "formato": "STRING", "categorias": "STRING", "periodos": "STRING",
            "detectados": "INT", "pendientes": "INT", "ok": "INT", "errores": "INT",
            "mensaje": "STRING", "fecha_corte": "DATE", "version_codigo": "STRING"}
LOG_ARCH = {"run_id": "STRING", "id_archivo": "INT", "categoria": "STRING", "periodo": "STRING",
            "formato": "STRING", "archivo": "STRING", "estado": "STRING", "filas": "BIGINT",
            "bytes": "BIGINT", "tecnica": "STRING", "ruta_cruda": "STRING", "tabla_destino": "STRING",
            "inicio": "TIMESTAMP", "fin": "TIMESTAMP", "segundos": "DOUBLE",
            "error": "STRING", "fecha_corte": "DATE", "columnas_descartadas": "STRING", "encoding": "STRING"}

def preparar_log(nombre, esquema):
    cols = ", ".join(f"{k} {v}" for k, v in esquema.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {nombre} ({cols}) USING DELTA")
    existentes = {c.name for c in spark.table(nombre).schema.fields}
    for k, v in esquema.items():
        if k not in existentes:
            spark.sql(f"ALTER TABLE {nombre} ADD COLUMNS ({k} {v})")

def insertar_log(nombre, esquema, **valores):
    ddl = ", ".join(f"{k} {v.lower()}" for k, v in esquema.items())
    fila = tuple(valores.get(k) for k in esquema)
    spark.createDataFrame([fila], ddl).write.mode("append").saveAsTable(nombre)

preparar_log("tuni_log_ejecuciones", LOG_EJEC)
preparar_log("tuni_log_archivos", LOG_ARCH)

# ============ FECHA DE CORTE ============
def _buscar_fecha(obj):
    if isinstance(obj, str):
        m = re.search(r"\d{2}/\d{2}/\d{4}|\d{4}-\d{2}-\d{2}", obj)
        return m.group(0) if m else None
    if isinstance(obj, dict): obj = list(obj.values())
    if isinstance(obj, list):
        for v in obj:
            x = _buscar_fecha(v)
            if x: return x
    return None

def fecha_corte():
    """Fecha de corte vigente en TUNI (date) o None si no se pudo obtener. No detiene el proceso.
    La respuesta trae dos fechas: data.fecha (la fecha de corte que muestra el portal) y data.etlload
    (cuándo cargó TUNI sus datos). Se usa data.fecha. Si no viene, no se adivina otra: queda None."""
    try:
        r = http("POST", f"https://portalapi.tuni.pe/api/{RUTA_FC}/FechaCorte",
                 params={"modulo": MODULO_FC}, json={}, headers=H, timeout=60)
        r.raise_for_status()
        datos = (r.json() or {}).get("data") or {}
        txt = _buscar_fecha(datos.get("fecha"))
        if not txt:
            print("AVISO: la respuesta de FechaCorte no trae data.fecha:", str(r.json())[:200]); return None
        return (datetime.strptime(txt, "%d/%m/%Y") if "/" in txt
                else datetime.strptime(txt[:10], "%Y-%m-%d")).date()
    except Exception as e:  # noqa: BLE001  (la fecha de corte es opcional: no debe detener la ejecución)
        print("AVISO: no se pudo obtener la fecha de corte:", str(e)[:200]); return None

# ============ CATÁLOGO ============
def catalogo(page_size=100):
    """Lista (categoria, periodo, id) de todo lo publicado en el formato elegido. Pagina defensivamente."""
    vistos, page, salida = set(), 1, []
    while True:
        p = {"page": page, "pageSize": page_size, "orderBy": "asc",
             "idPeriodo": None, "tipoInformacion": None, "categorias": []}
        r = http("POST", f"{API}/listar", json=p, headers=H, timeout=60); r.raise_for_status()
        data = r.json()["data"]; nuevos = 0
        for it in data:
            for f in it["formatos"]:
                if f["id"] in vistos: continue
                vistos.add(f["id"]); nuevos += 1
                if f["formato"].lower() == FORMATO:
                    salida.append((it["categoria"], it["periodo"], f["id"]))
        if not data or nuevos == 0: break
        page += 1
    return salida

# ============ DESCARGA ============
def _guardar(resp, destino):
    """Escribe la respuesta a disco por bloques (sin cargar el archivo completo en memoria)."""
    with open(destino, "wb") as f:
        f.writelines(resp.iter_content(1024 * 1024))

def _extraer_zip(ruta_zip, destino):
    with zipfile.ZipFile(ruta_zip) as z:
        for m in z.namelist():
            if not m.endswith("/"):
                with z.open(m) as src, open(f"{destino}/{os.path.basename(m)}", "wb") as out:
                    shutil.copyfileobj(src, out)

def expandir_zips(carpeta, pasadas=3):
    """Descomprime los ZIP (incluso ZIP dentro de ZIP) y los elimina."""
    for _ in range(pasadas):
        zips = [f for f in os.listdir(carpeta) if f.lower().endswith(".zip")]
        if not zips: return
        for z in zips:
            _extraer_zip(f"{carpeta}/{z}", carpeta); os.remove(f"{carpeta}/{z}")

def descargar_a(id_, destino):
    """Descarga los archivos del id a 'destino' (a disco). Devuelve la técnica usada.
    El enlace de TUNI apunta a una CARPETA de SharePoint: se leen del HTML los archivos que contiene
    (UniqueId + ruta) y se bajan con download.aspx usando la misma sesión (cookie del enlace anónimo)."""
    os.makedirs(destino, exist_ok=True)
    r = http("POST", API, json={"archivos": [id_]}, headers=H, timeout=60); r.raise_for_status()
    web_url = r.json()["webUrl"]

    s = requests.Session()
    s.headers["User-Agent"] = "Mozilla/5.0"

    def get(url, **kw):                          # GET con reintentos (misma sesión)
        ultimo = None
        for i in range(3):
            try:
                resp = s.get(url, **kw)
                if resp.status_code in (429, 500, 502, 503, 504):
                    raise requests.HTTPError(f"HTTP {resp.status_code}")
                return resp
            except requests.RequestException as e:
                ultimo = e; time.sleep(2 * (2 ** i))
        raise ultimo

    # 1) Abrir el enlace compartido: redirige a la vista de la carpeta
    pag = get(web_url, timeout=120); pag.raise_for_status()
    q = parse_qs(urlparse(pag.url).query)
    carpeta_sp = unquote((q.get("id") or q.get("RootFolder") or [""])[0])
    if not carpeta_sp:
        raise RuntimeError(f"No se pudo determinar la carpeta de SharePoint (URL final: {pag.url[:200]})")

    # 2) Archivos de la carpeta: pares UniqueId + FileRef incluidos en el HTML
    texto = pag.text.replace("\\u002f", "/")
    patron = re.compile(r'"UniqueId":\s*"\{([0-9A-Fa-f-]{36})\}".{0,1500}?"FileRef":\s*"([^"]+)"', re.DOTALL)
    archivos = {}
    for guid, ref in patron.findall(texto):
        if ref.startswith(carpeta_sp.rstrip("/") + "/") and re.search(r"\.(zip|txt|csv)$", ref, re.IGNORECASE):
            archivos[guid.upper()] = ref
    if not archivos:
        raise RuntimeError(f"No se encontraron archivos dentro de {carpeta_sp} (HTML de {len(pag.text)} caracteres)")

    # 3) Descargar cada archivo con download.aspx?UniqueId=...
    for guid, ref in archivos.items():
        nombre = os.path.basename(ref)
        ruta = f"{destino}/{nombre}"
        url = f"https://sunedu.sharepoint.com/_layouts/15/download.aspx?UniqueId={guid}"
        with get(url, stream=True, timeout=900) as rd:
            tipo = rd.headers.get("content-type", "")
            if rd.status_code != 200 or "html" in tipo.lower():
                raise RuntimeError(f"{nombre}: respuesta no válida (HTTP {rd.status_code}, {tipo})")
            esperado = int(rd.headers.get("content-length") or 0)
            _guardar(rd, ruta)
        if esperado and os.path.getsize(ruta) != esperado:
            raise RuntimeError(f"{nombre}: descarga incompleta ({os.path.getsize(ruta)} de {esperado} bytes)")
        print(f"      descargado: {nombre} ({os.path.getsize(ruta):,} bytes)")
    return "C_uniqueid"

# ============ CARGA A DELTA ============
def verificar_sin_datos_personales(tabla):
    """Falla si la tabla tiene alguna columna de COLUMNAS_PROHIBIDAS (no hace nada si la lista está vacía)."""
    presentes = [c for c in spark.table(tabla).columns if es_prohibida(c)]
    if presentes:
        raise RuntimeError(f"La tabla {tabla} tiene columnas con datos personales: {presentes}. "
                           f"Elimina la tabla (DROP TABLE {tabla}) y reprocesa.")

def detectar_encoding(carpeta):
    """Con encoding = auto: UTF-8 si el inicio de los archivos se lee como UTF-8 válido; si no, ISO-8859-1
    (equivale a windows-1252 salvo unos pocos símbolos como € o las comillas curvas)."""
    for f in sorted(os.listdir(carpeta)):
        if f.lower().endswith(EXT) and os.path.isfile(f"{carpeta}/{f}"):
            with open(f"{carpeta}/{f}", "rb") as fh:
                muestra = fh.read(8 * 1024 * 1024)
            try:
                codecs.getincrementaldecoder("utf-8")().decode(muestra, final=False)   # tolera un carácter cortado al final
            except UnicodeDecodeError:
                return "ISO-8859-1"
    return "UTF-8"

def borrar_crudo(carpeta):
    """Borra los archivos originales del formato actual en la carpeta del periodo."""
    if os.path.isdir(carpeta):
        for f in os.listdir(carpeta):
            if f.lower().endswith(EXT) and os.path.isfile(f"{carpeta}/{f}"):
                os.remove(f"{carpeta}/{f}")

def cargar(categoria, periodo, id_, carpeta, tabla, run_id, fecha_corte_):
    """Lee los archivos del periodo y los escribe en la tabla de la categoría.
    Descarta las columnas de COLUMNAS_PROHIBIDAS (si hay). Devuelve (nº de filas, columnas descartadas, encoding usado)."""
    rutas = [f"Files/raw/tuni/{limpiar(categoria)}/{limpiar(periodo)}/{f}"
             for f in sorted(os.listdir(carpeta)) if f.lower().endswith(EXT)]
    enc = detectar_encoding(carpeta) if ENCODING.lower() == "auto" else ENCODING
    sdf = (spark.read.option("header", True).option("encoding", enc).option("sep", SEP).csv(rutas))
    sdf = sdf.toDF(*nombres_unicos(sdf.columns))
    descartadas = [c for c in sdf.columns if es_prohibida(c)]
    if descartadas:
        sdf = sdf.drop(*descartadas)
    sdf = (sdf.withColumn("_categoria", F.lit(categoria))
              .withColumn("_periodo", F.lit(periodo))
              .withColumn("_id_archivo", F.lit(id_))
              .withColumn("_run_id", F.lit(run_id))
              .withColumn("_cargado_en", F.current_timestamp())
              .withColumn("_fecha_corte", F.lit(fecha_corte_).cast("date")))   # siempre la última columna

    if not spark.catalog.tableExists(tabla):
        sdf.write.format("delta").saveAsTable(tabla)
    else:
        if categoria in SNAPSHOT:
            # sin periodo: cada fecha de corte es una foto. Se agrega la foto nueva y se conservan las anteriores.
            # Repetir la corrida con la misma fecha de corte reemplaza solo esa foto (no la duplica).
            if fecha_corte_ is None:
                condicion = "_fecha_corte IS NULL"
            else:
                condicion = f"_fecha_corte = DATE'{fecha_corte_:%Y-%m-%d}'"
        else:
            condicion = f"_periodo = '{sql_txt(periodo)}'"       # sobrescribe SOLO este periodo
        # una única transacción: si falla, queda lo anterior
        (sdf.write.format("delta").mode("overwrite")
            .option("replaceWhere", condicion)
            .option("mergeSchema", "true").saveAsTable(tabla))
    verificar_sin_datos_personales(tabla)
    # filas de esta carga (en Oferta, solo la foto de esta corrida y no las anteriores)
    filas = spark.table(tabla).where((F.col("_periodo") == periodo) & (F.col("_run_id") == run_id)).count()
    return filas, descartadas, enc


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ============ BLOQUEO: evita dos corridas simultáneas ============
limite = datetime.now() - timedelta(hours=HORAS_BLOQUEO)
ts_limite = f"{limite:%Y-%m-%d %H:%M:%S}"

# Corridas que quedaron EN_CURSO hace más de HORAS_BLOQUEO (por ejemplo, se cayó el kernel): se marcan ABANDONADA
spark.sql(f"""UPDATE tuni_log_ejecuciones SET estado = 'ABANDONADA', fin = current_timestamp()
    WHERE estado = 'EN_CURSO' AND inicio <= TIMESTAMP '{ts_limite}'""")

activas = spark.sql(f"""SELECT COUNT(*) c FROM tuni_log_ejecuciones
    WHERE estado = 'EN_CURSO' AND inicio > TIMESTAMP '{ts_limite}'""").first().c
if activas:
    raise RuntimeError(f"Hay otra corrida EN_CURSO (menos de {HORAS_BLOQUEO} h). Se aborta para evitar conflicto.")

run_id, t_run = str(uuid.uuid4()), datetime.now()
FECHA_CORTE = fecha_corte()
print(f"Run {run_id} | v{VERSION_CODIGO} | modo={MODO} | formato={FORMATO} | categorías={CATS} | "
      f"periodos={sorted(PERIODOS) or 'todos'} | fecha de corte TUNI: {FECHA_CORTE}")
if MODO == "reproceso" and not PERIODOS and len(CATS) == len(CATEGORIAS_VALIDAS):
    print("AVISO: reproceso de TODAS las categorías y TODOS los periodos.")

mensaje = "" if FECHA_CORTE else "Fecha de corte de TUNI no disponible."
detectados = pendientes = ok = errores = 0
estado_run, fallidos = "OK", []

# Se registra el inicio; al final se actualiza esta misma fila
insertar_log("tuni_log_ejecuciones", LOG_EJEC, run_id=run_id, inicio=t_run, estado="EN_CURSO",
             modo=MODO, formato=FORMATO, categorias=", ".join(CATS),
             periodos=", ".join(sorted(PERIODOS)), fecha_corte=FECHA_CORTE, version_codigo=VERSION_CODIGO,
             mensaje=mensaje)

# Si otra corrida registró su inicio antes (o a la vez), esta se retira
t_txt = f"{t_run:%Y-%m-%d %H:%M:%S.%f}"
antes = spark.sql(f"""SELECT COUNT(*) c FROM tuni_log_ejecuciones
    WHERE estado = 'EN_CURSO' AND inicio > TIMESTAMP '{ts_limite}' AND run_id <> '{run_id}'
      AND (inicio < TIMESTAMP '{t_txt}' OR (inicio = TIMESTAMP '{t_txt}' AND run_id < '{run_id}'))""").first().c
if antes:
    spark.sql(f"""UPDATE tuni_log_ejecuciones SET estado = 'ABORTADA', fin = current_timestamp(),
        mensaje = 'Otra corrida estaba en curso' WHERE run_id = '{run_id}'""")
    raise RuntimeError("Otra corrida EN_CURSO empezó antes. Se aborta para evitar conflicto.")

try:
    # 1) Qué hay publicado, filtrado por categorías y periodos pedidos
    cat = [c for c in catalogo()
           if c[0] in CATS and (not PERIODOS or c[1].strip().lower() in PERIODOS)]
    detectados = len(cat)
    sin_datos = set(CATS) - {c[0] for c in cat}
    if sin_datos:
        mensaje = f"{mensaje} Sin archivos en el catálogo para: {sorted(sin_datos)}".strip()
        print("AVISO:", mensaje)

    # 2) Qué falta: incremental = lo que no tenga carga OK; reproceso = todo lo filtrado
    ya_ok = {r.id_archivo for r in
             spark.sql("SELECT DISTINCT id_archivo FROM tuni_log_archivos WHERE estado = 'OK'").collect()}
    pend = [c for c in cat if MODO == "reproceso" or c[0] in SNAPSHOT or c[2] not in ya_ok]
    pendientes = len(pend)
    print(f"Detectados: {detectados} | A procesar: {pendientes}")

    # 3) Procesar archivo por archivo; un error no detiene a los demás
    for categoria, periodo, id_ in pend:
        t0, tabla = datetime.now(), f"tuni_{limpiar(categoria)}"
        carpeta = f"{RAIZ}/{limpiar(categoria)}/{limpiar(periodo)}"
        tmp = f"{carpeta}/_tmp_{run_id[:8]}"
        tecnica = nbytes = filas = archivo = descartadas = enc_usado = None
        try:
            shutil.rmtree(tmp, ignore_errors=True)
            tecnica = descargar_a(id_, tmp)              # descarga a una carpeta temporal
            expandir_zips(tmp)
            nuevos = [f for f in os.listdir(tmp) if f.lower().endswith(EXT)]
            if not nuevos:
                raise RuntimeError(f"No hay archivos {EXT} en la descarga: {os.listdir(tmp)}")
            nbytes = sum(os.path.getsize(f"{tmp}/{f}") for f in nuevos)
            archivo = ", ".join(nuevos)

            # reemplaza el crudo anterior de este formato solo cuando la descarga salió bien
            os.makedirs(carpeta, exist_ok=True)
            borrar_crudo(carpeta)
            for f in nuevos:
                shutil.move(f"{tmp}/{f}", f"{carpeta}/{f}")

            filas, descartadas, enc_usado = cargar(categoria, periodo, id_, carpeta, tabla, run_id, FECHA_CORTE)
            ok += 1; est, err = "OK", None
            print(f"OK    {categoria} {periodo}: {filas} filas ({tecnica}, {enc_usado})"
                  + (f" | columnas descartadas: {descartadas}" if descartadas else ""))
        except Exception as e:  # noqa: BLE001  (un archivo con error no detiene a los demás)
            errores += 1; est, err = "ERROR", str(e)[:1000]
            fallidos.append({"categoria": categoria, "periodo": periodo, "id": id_})
            print(f"ERROR {categoria} {periodo} (id {id_}): {err[:200]}")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)
            if not CONSERVAR_CRUDO:
                borrar_crudo(carpeta)                    # se borra el original, incluso si la carga falló

        t1 = datetime.now()
        insertar_log("tuni_log_archivos", LOG_ARCH, run_id=run_id, id_archivo=id_, categoria=categoria,
                     periodo=periodo, formato=FORMATO, archivo=archivo, estado=est, filas=filas,
                     bytes=nbytes, tecnica=tecnica, ruta_cruda=carpeta, tabla_destino=tabla,
                     inicio=t0, fin=t1, segundos=(t1 - t0).total_seconds(), error=err,
                     fecha_corte=FECHA_CORTE,
                     columnas_descartadas=", ".join(descartadas) if descartadas else None,
                     encoding=enc_usado)

    if errores: estado_run = "CON_ERRORES"

except Exception as e:                  # falla general (p. ej. el catálogo no responde)
    estado_run, mensaje = "FALLO", f"{mensaje} | {str(e)[:500]}"
    raise                               # el pipeline marcará la actividad en rojo
finally:
    spark.sql(f"""UPDATE tuni_log_ejecuciones SET fin = current_timestamp(), estado = '{estado_run}',
        detectados = {detectados}, pendientes = {pendientes}, ok = {ok}, errores = {errores},
        mensaje = '{sql_txt(mensaje)}' WHERE run_id = '{run_id}'""")

# ============ RESUMEN (se imprime y se devuelve al pipeline) ============
resumen = {"run_id": run_id, "version": VERSION_CODIGO, "estado": estado_run, "modo": MODO, "formato": FORMATO,
           "fecha_corte": str(FECHA_CORTE), "detectados": detectados, "procesados": pendientes,
           "ok": ok, "errores": errores, "fallidos": fallidos[:10]}
print("\nResumen:", json.dumps(resumen, ensure_ascii=False))

if errores and FALLAR:
    # el pipeline marca la actividad en rojo y la alerta por correo se dispara
    raise RuntimeError("Corrida con archivos en error: " + json.dumps(resumen, ensure_ascii=False))
notebookutils.notebook.exit(json.dumps(resumen, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
