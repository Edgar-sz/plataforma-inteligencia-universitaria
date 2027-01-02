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

# # Clasificador INEI → Bronce
# 
# Busca en gob.pe la versión más reciente del **Clasificador Nacional de Programas e Instituciones de Educación Superior y Técnico Productiva** (INEI), descarga su listado oficial de programas y lo carga en LH_Bronce **sin limpiar**.
# 
# ## Por qué desde la versión 2022
# Los códigos de campo de TUNI (`codigo_grupo_3`) son los de la versión 2022 del clasificador, no los de la 2018: los códigos de Educación cambiaron entre versiones (en 2022 el 113 es Educación Secundaria y el 131 Educación Especial; en 2018 no). Si el INEI publica una versión nueva con otro formato, la validación la detiene antes de cargar.
# 
# ## Qué hace
# 0. **Busca la versión más reciente**: consulta el buscador de publicaciones del INEI en gob.pe, se queda con la publicación del clasificador de año más alto (nunca anterior a 2022) y saca de su página el enlace del Excel del listado de programas. Si la búsqueda falla o no encuentra el Excel, usa el enlace de la versión 2022 como respaldo y lo deja anotado en el log. La búsqueda corre en cada ejecución; la frecuencia la da la programación del pipeline.
# 1. **Descarga** el Excel a una carpeta temporal, con reintentos y espera creciente ante fallos de red o respuestas 429/5xx, y con tiempo límite. Verifica que la descarga esté completa, que sea un Excel y que tenga un tamaño razonable.
# 2. **No recarga si no cambió**: en modo `incremental`, si el Excel es idéntico (misma huella SHA-256) al de la última carga OK, la corrida termina como `SIN_CAMBIOS` sin tocar las tablas.
# 3. **Valida el formato antes de escribir**: la hoja de estructura de campos, la hoja de programas universitarios, las columnas esperadas en todas las hojas, códigos de 3 dígitos y un mínimo de filas. Si algo cambió, **no carga nada** y la corrida queda `FORMATO_CAMBIADO`.
# 4. **Carga** dos tablas Delta en LH_Bronce (esquema `dbo`), reemplazándolas completas:
#    - `inei_clasificador_campos`: la hoja de estructura de campos (campo amplio de 1 dígito, específico de 2 y detallado de 3).
#    - `inei_clasificador_programas`: todas las hojas de programas (universidad, institutos, escuelas y CETPRO, por nivel) en una sola tabla; `_hoja` indica de qué hoja viene cada fila. La hoja `Resumen` no se carga.
#    Si la segunda escritura falla, la primera vuelve a su versión anterior (`RESTORE`), para no dejar la referencia a medias.
# 5. **Guarda el Excel** tal cual en `Files/raw/inei/clasificador_<año>/` solo después de cargar bien, así el archivo crudo siempre corresponde a lo que hay en las tablas.
# 6. **Registra** la corrida en `inei_log_ejecuciones` (año del clasificador, si el enlace vino de la búsqueda o del respaldo, página y enlace, estado, huella, filas, hojas y mensaje). Estados: `EN_CURSO`, `OK`, `SIN_CAMBIOS`, `FORMATO_CAMBIADO`, `FALLO`.
# 
# ## Qué se toca y qué no
# - Los valores quedan como texto, tal como están en el Excel (sin quitar espacios ni rellenar).
# - En el Excel, el campo amplio y el específico solo aparecen en la primera fila de cada grupo; las filas siguientes vienen vacías. Se dejan así; se rellenan en Plata usando `_fila_excel`, que guarda el orden original.
# - No se cargan los títulos de cada hoja ni las filas totalmente vacías.
# - Los nombres de columna salen de las dos filas de cabecera del Excel, normalizados como en NB_Ingesta (sin tildes, minúsculas, `_`).
# 
# ## Columnas técnicas
# `_hoja`, `_fila_excel`, `_categoria`, `_periodo` (año del clasificador), `_archivo`, `_run_id`, `_cargado_en` y `_fecha_corte` (la fecha del listado que trae el nombre del archivo, por ejemplo 31/12/2022).
# 
# ## Parámetros
# | Parámetro | Valores | Por defecto | Qué hace |
# |---|---|---|---|
# | `modo` | `incremental` o `reproceso` | `incremental` | `reproceso` recarga aunque el Excel no haya cambiado |
# | `fallar_con_errores` | `true` o `false` | `true` | Con `FALLO` o `FORMATO_CAMBIADO`, el notebook termina con falla para que el pipeline avise |
# 
# ## Antes de ejecutar
# Adjunta `LH_Bronce` como lakehouse predeterminado.

# PARAMETERS CELL ********************

# ============ PARÁMETROS (los valores de abajo son los predeterminados) ============
# Desde el pipeline se reemplazan con los "Base parameters" de la actividad Notebook. Todos llegan como texto.
modo               = "incremental"  # incremental (no recarga si el Excel no cambió) | reproceso (recarga siempre)
fallar_con_errores = "true"         # true = el notebook falla al final si la corrida no terminó bien

# CELL ********************

import hashlib
import json
import os
import re
import shutil
import time
import unicodedata
import uuid
from datetime import date, datetime
from html import unescape

import pandas as pd
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# ============ CONSTANTES DEL PROCESO (no son parámetros) ============
VERSION_CODIGO = "1.2"
CATEGORIA      = "Clasificador INEI"
RAIZ_INEI      = "/lakehouse/default/Files/raw/inei"   # requiere lakehouse predeterminado adjunto

# Búsqueda automática de la versión más reciente en gob.pe (buscador de publicaciones del INEI)
URL_BUSQUEDA    = "https://www.gob.pe/busquedas"
PARAMS_BUSQUEDA = {"contenido[]": "publicaciones", "institucion[]": "inei",
                   "term": "clasificador nacional de programas"}
URL_PUBLICACION = "https://www.gob.pe/institucion/inei/informes-publicaciones/{}"
# Enlaces de publicación del clasificador: el año va al final (…-tecnico-productiva-2022)
PATRON_PUBLICACION = re.compile(
    r"/institucion/inei/informes-publicaciones/(\d+-clasificador-nacional-de-programas-e-instituciones"
    r"[a-z0-9-]*?-(\d{4}))(?![a-z0-9-])")
# Excel del listado de programas dentro de la página de la publicación
PATRON_EXCEL = re.compile(
    r"https://cdn\.www\.gob\.pe/uploads/document/file/\d+/[^\"'\s<>]*listado-de-programas[^\"'\s<>]*?"
    r"\.xlsx(?:\?v=\d+)?")
ANIO_MINIMO = 2022                        # nunca se baja a una versión anterior a la validada
# Respaldo si la búsqueda falla: la versión 2022 (la que usa TUNI en sus códigos de campo)
RESPALDO = {"anio": 2022, "origen": "respaldo",
            "url": ("https://cdn.www.gob.pe/uploads/document/file/6264275/"
                    "5355494-listado-de-programas-de-educacion-superior-31-12-2022%282%29.xlsx?v=1715724709"),
            "pagina": URL_PUBLICACION.format("5355494-clasificador-nacional-de-programas-e-instituciones-de-"
                                             "educacion-superior-y-tecnico-productiva-2022")}

TABLA_CAMPOS    = "inei_clasificador_campos"
TABLA_PROGRAMAS = "inei_clasificador_programas"
TABLA_LOG       = "inei_log_ejecuciones"

# Descarga y búsqueda
REINTENTOS    = 4                         # intentos ante fallos de red o respuestas 429/5xx
ESPERA_BASE   = 5                         # segundos; la espera se duplica en cada intento (5, 10, 20...)
TIMEOUT       = (30, 300)                 # (conexión, lectura) en segundos
TAMANO_MINIMO = 100 * 1024                # un Excel más chico que esto no es el listado

# Formato esperado del Excel. Si cambia, no se carga nada y la corrida queda FORMATO_CAMBIADO.
PREFIJO_HOJA_CAMPOS = "estructura"        # hoja "ESTRUCTURA_CAMPOS DE EDUCACIÓN"
HOJAS_EXCLUIDAS     = {"resumen"}         # hojas que no se cargan
HOJA_OBLIGATORIA    = "profesional_universidad"   # programas de pregrado universitario (la que usa el proyecto)
COLUMNAS_CAMPOS = ["campo_amplio_1er_digito_codigo", "campo_amplio_1er_digito_denominacion",
                   "campo_especifico_2do_digito_codigo", "campo_especifico_2do_digito_denominacion",
                   "campo_detallado_3er_digito_codigo", "campo_detallado_3er_digito_denominacion"]
COLUMNAS_PROGRAMAS = COLUMNAS_CAMPOS + ["programas_carreras_codigo", "programas_carreras_denominacion",
                                        "codigo_de_campo_programa", "codigo_de_campo_programa_nivel"]
MINIMO_CAMPOS, MINIMO_PROGRAMAS = 50, 1000    # filas mínimas para aceptar el archivo


class FormatoCambiado(Exception):
    """El Excel no tiene las hojas o columnas esperadas: no se carga nada."""


# ============ UTILIDADES (mismas reglas de nombres que NB_Ingesta) ============
def limpiar(s):
    """Normaliza texto: sin tildes, minúsculas, solo letras/números/_ (para columnas y carpetas)."""
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode()
    return re.sub(r"\W+", "_", s.strip().lower()).strip("_")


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


def clave_hoja(nombre):
    """Nombre de hoja comparable: 'profesional _universidad' y 'profesional_universidad' dan lo mismo."""
    return re.sub(r"_+", "_", limpiar(nombre))


def sql_txt(s):
    """Escapa comillas simples para usar texto dentro de sentencias SQL."""
    return (s or "").replace("'", "''")


# ============ PETICIONES CON REINTENTOS ============
def reintentar(accion, que):
    """Ejecuta accion() con reintentos y espera creciente ante fallos de red o respuestas 429/5xx
    (requests.RequestException). Otros errores no se reintentan. Lanza RuntimeError si se agotan los intentos."""
    ultimo = None
    for i in range(REINTENTOS):
        try:
            return accion()
        except requests.RequestException as e:
            ultimo = e
            if i < REINTENTOS - 1:
                espera = ESPERA_BASE * 2 ** i
                print(f"   {que}: intento {i + 1} falló ({str(e)[:120]}); reintento en {espera} s")
                time.sleep(espera)
    raise RuntimeError(f"{que}: falló tras {REINTENTOS} intentos: {ultimo}")


def revisar_estado(r, url):
    if r.status_code in (429, 500, 502, 503, 504):
        raise requests.HTTPError(f"HTTP {r.status_code}")                # temporal: se reintenta
    if r.status_code >= 400:
        raise RuntimeError(f"HTTP {r.status_code} en {url}")              # no se reintenta


def leer_pagina(url, params=None):
    def una_vez():
        r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=TIMEOUT)
        revisar_estado(r, url)
        return r.text
    return reintentar(una_vez, f"página {url}")


def descargar(url, destino):
    """Descarga por bloques con reintentos. Verifica tamaño y que sea un Excel (.xlsx = ZIP).
    Devuelve (bytes, sha256)."""
    def una_vez():
        with requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, stream=True, timeout=TIMEOUT) as r:
            revisar_estado(r, url)
            esperado = int(r.headers.get("content-length") or 0)
            sha = hashlib.sha256()
            with open(destino, "wb") as f:
                for bloque in r.iter_content(1024 * 1024):
                    f.write(bloque)
                    sha.update(bloque)
        tamano = os.path.getsize(destino)
        if esperado and tamano != esperado:
            raise requests.HTTPError(f"descarga incompleta ({tamano} de {esperado} bytes)")
        with open(destino, "rb") as f:
            if f.read(2) != b"PK":
                raise RuntimeError("la descarga no es un Excel (.xlsx)")   # no se reintenta: es otro contenido
        if tamano < TAMANO_MINIMO:
            raise RuntimeError(f"el Excel pesa {tamano} bytes; se esperaba al menos {TAMANO_MINIMO}")
        return tamano, sha.hexdigest()
    return reintentar(una_vez, "descarga del Excel")


# ============ BÚSQUEDA DEL CLASIFICADOR MÁS RECIENTE ============
def buscar_clasificador():
    """Busca en gob.pe las publicaciones del clasificador, se queda con la de año más alto y saca de su página
    el enlace del Excel del listado de programas. Devuelve {anio, url, pagina, origen}. Lanza un error si algo
    no cuadra (la corrida usa entonces el respaldo)."""
    resultados = leer_pagina(URL_BUSQUEDA, PARAMS_BUSQUEDA).replace("\\/", "/")
    publicaciones = {m.group(1): int(m.group(2)) for m in PATRON_PUBLICACION.finditer(resultados)}
    if not publicaciones:
        raise RuntimeError("la búsqueda no devolvió publicaciones del clasificador")
    slug, anio = max(publicaciones.items(), key=lambda kv: kv[1])
    if anio < ANIO_MINIMO:
        raise RuntimeError(f"la versión más reciente encontrada es {anio}, anterior a {ANIO_MINIMO}")
    pagina = URL_PUBLICACION.format(slug)
    excels = sorted(set(PATRON_EXCEL.findall(unescape(leer_pagina(pagina)))))
    if len(excels) != 1:
        raise RuntimeError(f"se esperaba un Excel de programas en {pagina} y hay {len(excels)}")
    return {"anio": anio, "url": excels[0], "pagina": pagina, "origen": "busqueda"}


def fecha_del_listado(url, anio):
    """Fecha de corte del listado: la que trae el nombre del archivo (31-12-2022) o el 31/12 del año."""
    m = re.search(r"(\d{2})-(\d{2})-(\d{4})", url)
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else date(anio, 12, 31)
    except ValueError:
        return date(anio, 12, 31)


# ============ LECTURA Y VALIDACIÓN DEL EXCEL ============
def leer_hoja(libro, hoja):
    """Lee una hoja del Excel como texto, sin limpiar valores.
    La cabecera son dos filas: la de grupos ("Campo amplio (1er dígito)", con celdas combinadas) y la de
    subtítulos ("Código", "Denominación"). Se unen para formar el nombre de cada columna.
    Devuelve un DataFrame de pandas con la columna _fila_excel (número de fila en el Excel)."""
    crudo = pd.read_excel(libro, sheet_name=hoja, header=None, dtype=str)
    if crudo.empty:
        raise FormatoCambiado(f"Hoja '{hoja}': está vacía")
    primera = crudo[0].fillna("").str.strip().str.lower()
    filas_cabecera = primera.index[primera.str.startswith("campo amplio")]
    if len(filas_cabecera) != 1 or filas_cabecera[0] + 1 >= len(crudo):
        raise FormatoCambiado(f"Hoja '{hoja}': no se encontró una única fila de cabecera 'Campo amplio'")
    i = filas_cabecera[0]
    grupos, subtitulos = crudo.iloc[i].ffill(), crudo.iloc[i + 1]
    nombres = [" ".join(str(x) for x in (g, s) if pd.notna(x)) for g, s in zip(grupos, subtitulos)]
    datos = crudo.iloc[i + 2:].copy()
    datos.columns = nombres_unicos(nombres)
    datos = datos.dropna(how="all")                      # solo se quitan las filas totalmente vacías
    datos.insert(0, "_fila_excel", datos.index + 1)      # el índice 0 es la fila 1 del Excel
    return datos.astype(object).where(datos.notna(), None)


def leer_y_validar(libro):
    """Lee la hoja de campos y todas las de programas y verifica el formato antes de cargar.
    Devuelve (campos, {hoja: programas}). Lanza FormatoCambiado si algo no coincide con lo esperado."""
    with pd.ExcelFile(libro) as x:
        hojas = x.sheet_names
    hoja_campos = [h for h in hojas if clave_hoja(h).startswith(PREFIJO_HOJA_CAMPOS)]
    if len(hoja_campos) != 1:
        raise FormatoCambiado(f"Se esperaba una hoja de estructura de campos y hay {len(hoja_campos)}: {hojas}")
    hojas_programas = [h for h in hojas if h not in hoja_campos and clave_hoja(h) not in HOJAS_EXCLUIDAS]
    if HOJA_OBLIGATORIA not in {clave_hoja(h) for h in hojas_programas}:
        raise FormatoCambiado(f"Falta la hoja de programas universitarios '{HOJA_OBLIGATORIA}'. Hojas: {hojas}")

    campos = leer_hoja(libro, hoja_campos[0])
    if list(campos.columns[1:]) != COLUMNAS_CAMPOS:
        raise FormatoCambiado(f"Columnas de campos distintas: {list(campos.columns[1:])}")
    codigos = campos["campo_detallado_3er_digito_codigo"].dropna().str.strip()
    if len(campos) < MINIMO_CAMPOS or not codigos.str.fullmatch(r"\d{3}").all():
        raise FormatoCambiado(f"Campos: {len(campos)} filas o códigos de 3 dígitos no válidos")

    programas = {}
    for h in hojas_programas:
        pdf = leer_hoja(libro, h)
        if list(pdf.columns[1:]) != COLUMNAS_PROGRAMAS:
            raise FormatoCambiado(f"La hoja '{h}' tiene otras columnas: {list(pdf.columns[1:])}")
        programas[h] = pdf
    total = sum(len(p) for p in programas.values())
    if total < MINIMO_PROGRAMAS:
        raise FormatoCambiado(f"Programas: {total} filas; se esperaban al menos {MINIMO_PROGRAMAS}")
    return (hoja_campos[0], campos), programas


# ============ CARGA A DELTA ============
def a_spark(pdf, hoja, run_id, fuente):
    """Pasa la hoja a Spark con todas las columnas de datos como texto y agrega las columnas técnicas al final.
    fuente: diccionario con periodo, archivo y fecha_corte de la versión descargada."""
    columnas = [c for c in pdf.columns if c != "_fila_excel"]
    esquema = StructType([StructField(c, StringType()) for c in columnas + ["_fila_excel"]])
    filas = [tuple(None if v is None else str(v) for v in fila)
             for fila in pdf[columnas + ["_fila_excel"]].itertuples(index=False)]
    return (spark.createDataFrame(filas, esquema)
            .withColumn("_fila_excel", F.col("_fila_excel").cast("int"))
            .withColumn("_hoja", F.lit(hoja))
            .withColumn("_categoria", F.lit(CATEGORIA))
            .withColumn("_periodo", F.lit(fuente["periodo"]))
            .withColumn("_archivo", F.lit(fuente["archivo"]))
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_cargado_en", F.current_timestamp())
            .withColumn("_fecha_corte", F.lit(fuente["fecha_corte"]).cast("date"))
            .select(*columnas, "_hoja", "_fila_excel", "_categoria", "_periodo",
                    "_archivo", "_run_id", "_cargado_en", "_fecha_corte"))


def version_actual(tabla):
    """Versión Delta vigente de la tabla, o None si todavía no existe."""
    if not spark.catalog.tableExists(tabla):
        return None
    return spark.sql(f"DESCRIBE HISTORY {tabla} LIMIT 1").first()["version"]


def volver_atras(tabla, version):
    """Deja la tabla como estaba antes de la corrida: RESTORE a su versión anterior o DROP si no existía."""
    if version is None:
        spark.sql(f"DROP TABLE IF EXISTS {tabla}")
    else:
        spark.sql(f"RESTORE TABLE {tabla} TO VERSION AS OF {version}")


def reemplazar_tablas(destinos):
    """Reemplaza varias tablas completas. Cada escritura es una transacción; si una falla, las que ya se
    escribieron en esta corrida vuelven a su versión anterior, para no dejar la referencia a medias."""
    anteriores, escritas = {t: version_actual(t) for t in destinos}, []
    try:
        for tabla, sdf in destinos.items():
            sdf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabla)
            escritas.append(tabla)
    except Exception:
        for tabla in escritas:
            volver_atras(tabla, anteriores[tabla])
        raise


# ============ LOG DE EJECUCIONES ============
LOG = {"run_id": "STRING", "inicio": "TIMESTAMP", "fin": "TIMESTAMP", "estado": "STRING", "modo": "STRING",
       "anio_clasificador": "INT", "origen_url": "STRING", "pagina": "STRING",
       "url": "STRING", "archivo": "STRING", "bytes": "BIGINT", "sha256": "STRING",
       "filas_campos": "BIGINT", "filas_programas": "BIGINT", "hojas_programas": "INT",
       "mensaje": "STRING", "version_codigo": "STRING"}


def preparar_log():
    cols = ", ".join(f"{k} {v}" for k, v in LOG.items())
    spark.sql(f"CREATE TABLE IF NOT EXISTS {TABLA_LOG} ({cols}) USING DELTA")
    existentes = {c.name for c in spark.table(TABLA_LOG).schema.fields}
    for k, v in LOG.items():
        if k not in existentes:
            spark.sql(f"ALTER TABLE {TABLA_LOG} ADD COLUMNS ({k} {v})")


def insertar_log(**valores):
    ddl = ", ".join(f"{k} {v.lower()}" for k, v in LOG.items())
    spark.createDataFrame([tuple(valores.get(k) for k in LOG)], ddl).write.mode("append").saveAsTable(TABLA_LOG)


def ultimo_sha_ok():
    fila = spark.sql(f"SELECT sha256 FROM {TABLA_LOG} WHERE estado = 'OK' ORDER BY inicio DESC LIMIT 1").first()
    return fila.sha256 if fila else None


# ============ VALIDACIÓN DE PARÁMETROS ============
MODO   = modo.strip().lower()
FALLAR = fallar_con_errores.strip().lower() in ("true", "1", "si", "sí")
if MODO not in ("incremental", "reproceso"):
    raise ValueError("modo debe ser 'incremental' o 'reproceso'")
preparar_log()

# CELL ********************

# ============ CORRIDA: búsqueda → descarga → validación → carga → archivo crudo ============
run_id, inicio = str(uuid.uuid4()), datetime.now()
estado, avisos, mensaje = "EN_CURSO", [], ""
fuente, nbytes, sha, filas_campos, filas_programas, n_hojas = {}, None, None, None, None, None
tmp = f"{RAIZ_INEI}/_tmp_{run_id[:8]}"
print(f"Run {run_id} | v{VERSION_CODIGO} | modo={MODO}")
insertar_log(run_id=run_id, inicio=inicio, estado=estado, modo=MODO, version_codigo=VERSION_CODIGO)

try:
    # 1) Versión más reciente publicada en gob.pe; si la búsqueda falla, el enlace de respaldo (2022)
    try:
        fuente = buscar_clasificador()
    except Exception as e:  # noqa: BLE001  (la búsqueda es un paso opcional: hay respaldo)
        fuente = dict(RESPALDO)
        avisos.append(f"Búsqueda automática fallida ({str(e)[:200]}); se usa el enlace de respaldo.")
        print("AVISO:", avisos[-1])
    anio = fuente["anio"]
    fuente.update(periodo=str(anio), archivo=f"listado_programas_educacion_superior_{anio}.xlsx",
                  fecha_corte=fecha_del_listado(fuente["url"], anio))
    carpeta = f"{RAIZ_INEI}/clasificador_{anio}"
    print(f"Clasificador {anio} ({fuente['origen']}): {fuente['pagina']}")

    # 2) Descarga a una carpeta temporal (el archivo anterior no se toca todavía)
    os.makedirs(tmp, exist_ok=True)
    nuevo = f"{tmp}/{fuente['archivo']}"
    nbytes, sha = descargar(fuente["url"], nuevo)
    print(f"Descargado: {nbytes:,} bytes | sha256 {sha[:12]}…")

    # 3) Si el Excel es el mismo de la última carga OK y las tablas existen, no se recarga
    tablas_ok = all(spark.catalog.tableExists(t) for t in (TABLA_CAMPOS, TABLA_PROGRAMAS))
    if MODO == "incremental" and tablas_ok and sha == ultimo_sha_ok():
        estado, mensaje = "SIN_CAMBIOS", "El Excel es igual al de la última carga OK: no se recarga."
    else:
        # 4) Lectura y validación del formato ANTES de escribir nada
        (hoja_campos, campos), programas = leer_y_validar(nuevo)
        n_hojas = len(programas)

        # 5) Carga de las dos tablas (si la segunda falla, la primera vuelve a su versión anterior)
        sdf_programas = None
        for h, pdf in programas.items():
            sdf = a_spark(pdf, h, run_id, fuente)
            sdf_programas = sdf if sdf_programas is None else sdf_programas.unionByName(sdf)
        reemplazar_tablas({TABLA_CAMPOS: a_spark(campos, hoja_campos, run_id, fuente),
                           TABLA_PROGRAMAS: sdf_programas})
        filas_campos = spark.table(TABLA_CAMPOS).count()
        filas_programas = spark.table(TABLA_PROGRAMAS).count()

        # 6) Recién ahora se guarda el archivo crudo, para que siempre corresponda a lo cargado
        os.makedirs(carpeta, exist_ok=True)
        shutil.move(nuevo, f"{carpeta}/{fuente['archivo']}")
        estado = "OK"
        mensaje = ", ".join(f"{h}: {len(p)}" for h, p in programas.items())

except FormatoCambiado as e:
    estado, mensaje = "FORMATO_CAMBIADO", f"No se cargó nada: {str(e)[:900]}"
except Exception as e:  # noqa: BLE001  (se registra en el log y se decide al final si el notebook falla)
    estado, mensaje = "FALLO", f"{type(e).__name__}: {str(e)[:900]}"
finally:
    shutil.rmtree(tmp, ignore_errors=True)
    mensaje = " ".join(avisos + [mensaje]).strip()

    def txt(v):
        return f"'{sql_txt(str(v))}'" if v not in (None, "") else "NULL"

    spark.sql(f"""UPDATE {TABLA_LOG} SET fin = current_timestamp(), estado = '{estado}',
        anio_clasificador = {fuente.get('anio') or 'NULL'}, origen_url = {txt(fuente.get('origen'))},
        pagina = {txt(fuente.get('pagina'))}, url = {txt(fuente.get('url'))}, archivo = {txt(fuente.get('archivo'))},
        bytes = {nbytes or 'NULL'}, sha256 = {txt(sha)},
        filas_campos = {filas_campos or 'NULL'}, filas_programas = {filas_programas or 'NULL'},
        hojas_programas = {n_hojas or 'NULL'}, mensaje = {txt(mensaje)}
        WHERE run_id = '{run_id}'""")

# ============ RESUMEN (se imprime y se devuelve al pipeline) ============
resumen = {"run_id": run_id, "version": VERSION_CODIGO, "estado": estado, "modo": MODO,
           "clasificador": fuente.get("anio"), "origen": fuente.get("origen"),
           "filas_campos": filas_campos, "filas_programas": filas_programas, "hojas_programas": n_hojas,
           "mensaje": mensaje[:300]}
print("Resumen:", json.dumps(resumen, ensure_ascii=False))
if estado in ("FALLO", "FORMATO_CAMBIADO") and FALLAR:
    raise RuntimeError(f"Clasificador INEI: {estado}. {mensaje[:500]}")
notebookutils.notebook.exit(json.dumps(resumen, ensure_ascii=False))
