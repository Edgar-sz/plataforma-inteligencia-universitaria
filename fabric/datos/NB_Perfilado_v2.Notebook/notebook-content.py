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

# # Perfilamiento
# 
# Este notebook revisa las tablas de Bronce que usa el proyecto y documenta qué problemas tiene la data antes de limpiarla en Plata. Cada prueba produce un resultado medible (conteos y porcentajes) y una decisión posible para Plata.
# 
# ## Alcance
# - **Tablas revisadas:** postulante, ingresante, matriculado, egresado, docente y oferta universitaria. Las categorías GYT y carnés se cargan, pero no se usan en el proyecto.
# - **Tipos:** en Bronce todas las columnas son texto. Por eso varias pruebas comprueban si cada valor se puede convertir al tipo que le corresponde.
# - **Privacidad:** no se muestran filas con datos de personas. Los resultados son conteos, porcentajes y valores de columnas categóricas con pocos valores distintos.
# - **Ejecución:** manual, no forma parte del pipeline de carga diaria.
# 
# ## Resultados que deja
# Se guardan como tablas Delta en el esquema `perfilado` de LH_Bronce (última celda); las tablas de datos siguen en `dbo`. Cada corrida reemplaza los resultados anteriores y registra la fecha en `_perfilado_en`.
# 
# | Tabla | Contenido |
# |---|---|
# | `perfil_columnas` | Una fila por tabla y columna, con la completitud, la cardinalidad y la longitud (pruebas 3 y 4) |
# | `perfil_formatos` | Una fila por tabla y columna, con valores centinela, tipo sugerido, formatos de fecha, rangos y limpieza del texto (pruebas 3, 5, 6 y 7). Los porcentajes se calculan sobre una muestra; los rangos de fechas y números, sobre la tabla completa |
# | `perfil_periodos` | Una fila por tabla y periodo, con las filas, la estructura y el control de la carga (pruebas 1, 2 y 17) |
# | `perfil_dominios` y `perfil_variantes` | Valores de las columnas categóricas con su frecuencia, y valores que son el mismo texto escrito de distinta forma (prueba 8) |
# | `perfil_pruebas` | Una fila por control de duplicados, identificador de persona, códigos, integridad, coherencia y consistencia temporal (pruebas 9 a 14), con las filas evaluadas, las filas con problema y el porcentaje |
# | `perfil_codigos` | Códigos con más de un nombre y nombres con más de un código (prueba 11), los de más filas primero |
# | `perfil_huerfanos` | Códigos de universidad, programa y local que no existen en la oferta, con los periodos en que aparecen (prueba 12) |
# | `perfil_diccionario` | Significado de cada columna de las tablas anteriores (sección *Diccionario de los resultados*) |
# 
# ## Pruebas
# 
# ### 1. Volumen y cobertura de periodos
# - Filas por periodo y periodos presentes frente a los esperados.
# - Saltos bruscos de volumen entre periodos consecutivos.
# - Tipo de periodo: anual (`2025`) o semestral (`2025-I`, `2025-II`).
# - **Decide en Plata:** qué periodos entran, cómo se unen los anuales con los semestrales y cuándo una carga se considera incompleta.
# 
# ### 2. Estructura entre periodos
# - Columnas presentes en cada periodo; columnas que aparecen, desaparecen o cambian de nombre.
# - Columnas vacías por completo en algún periodo.
# - **Decide:** el esquema canónico de Plata y el mapeo de nombres antiguos a nombres nuevos.
# 
# ### 3. Completitud
# - Nulos y vacíos (cadena vacía o solo espacios) por columna y por periodo.
# - Valores centinela que representan "sin dato": `NULL`, `N/A`, `SIN DATO`, `-`, `0`, `99`, `9999`, `1900-01-01`.
# - Columnas vacías al 100 % o con un único valor.
# - **Decide:** cómo tratar los faltantes (nulo o "No informado"), qué columnas se descartan y cuáles son obligatorias.
# 
# ### 4. Cardinalidad y valores distintos
# - Valores distintos por columna y porcentaje de unicidad.
# - Columnas constantes y candidatas a llave.
# - Valores más frecuentes, solo en columnas categóricas de baja cardinalidad.
# - **Decide:** qué columna es llave, código, atributo o dimensión.
# 
# ### 5. Conversión de tipos
# - Porcentaje de valores que se convierte a entero, decimal, fecha, indicador (`SI/NO`, `S/N`, `1/0`) y GUID.
# - Formatos de fecha distintos dentro de una misma columna; separadores decimales; ceros a la izquierda en códigos (los códigos no se convierten a entero).
# - **Decide:** el tipo final de cada columna y qué filas que no convierten van a cuarentena.
# 
# ### 6. Rangos y plausibilidad
# - Mínimo y máximo de columnas numéricas y de fechas.
# - Años fuera de rango, edades imposibles, fechas futuras, valores negativos.
# - **Decide:** límites de validez y filtros de calidad.
# 
# ### 7. Formato y limpieza del texto
# - Espacios al inicio, al final o repetidos; mayúsculas y minúsculas mezcladas.
# - Tildes y caracteres extraños (`�`, `Ã`); saltos de línea, comillas y caracteres no imprimibles.
# - Longitud mínima y máxima.
# - **Decide:** las reglas de normalización (recortar espacios, unificar mayúsculas, tratar tildes).
# 
# ### 8. Dominios categóricos
# - Lista completa de valores, con su frecuencia, de cada columna categórica (sexo, nacionalidad, nivel académico, modalidad, tipo de gestión, categoría docente, tipo de licenciamiento y similares).
# - Variantes de escritura de un mismo valor y valores desconocidos.
# - **Decide:** los catálogos de homologación y los valores permitidos.
# 
# ### 9. Duplicados y unicidad
# - Filas completamente repetidas (se compara una huella de todas las columnas de datos).
# - Filas con más de la mitad de las columnas vacías: posibles registros partidos en dos líneas.
# - Repeticiones por llave candidata de cada tabla (por ejemplo, persona, periodo, universidad y programa) y filas con la llave incompleta.
# - **Decide:** la regla de deduplicación y cuál fila conservar.
# 
# ### 10. Identificador de persona
# - Vacíos y formato del identificador.
# - Personas con más de un sexo o año de nacimiento dentro de una misma base.
# - Cobertura entre bases: postulantes que figuran como ingresantes y aparecen en la base de ingresantes, ingresantes y egresados que aparecen como matriculados, y si coinciden el sexo y el año de nacimiento.
# - **Decide:** la llave de persona de Plata y las reglas de cohortes.
# 
# ### 11. Códigos de universidad, programa, grupo y local
# - Formato y largo de cada código (por ejemplo, ubigeos que perdieron el cero a la izquierda).
# - Un código con varios nombres y un nombre con varios códigos, dentro de su contexto: el código de programa solo es único dentro de su universidad.
# - Un local con más de un ubigeo.
# - **Decide:** la llave compuesta de programa (universidad más código) y la homologación de nombres.
# 
# ### 12. Integridad referencial entre bases
# - Universidades, programas y locales de las bases de eventos que no existen en la oferta vigente.
# - Filas y códigos huérfanos por base, con el primer y el último periodo en que aparece cada código: un programa que solo aparece en periodos antiguos probablemente cerró.
# - **Decide:** qué se une por llave, qué va a "no identificado" y qué dimensiones se construyen desde los hechos.
# 
# ### 13. Coherencia entre columnas
# - Edad y año de nacimiento dentro de rangos posibles, y a qué fecha está calculada la edad (periodo o fecha de corte).
# - Nota promedio en la escala de 0 a 20, notas en cero y créditos negativos.
# - Opciones de postulación que repiten un programa.
# - Coordenadas de los locales dentro del territorio peruano.
# - **Decide:** las reglas de calidad de Plata y los registros a cuarentena.
# 
# ### 14. Consistencia temporal
# - El periodo que aparece dentro de los datos coincide con `_periodo`.
# - Fechas invertidas (inicio posterior al fin), fechas fuera del periodo, fechas posteriores a la fecha de corte y años de ingreso imposibles.
# - **Decide:** la validación del periodo, para no contar dos veces.
# 
# ### 15. Columnas sensibles
# - No se ejecuta: el proyecto no analiza columnas sensibles.
# 
# ### 16. Atributos propios de cada base
# - Postulante: las tres opciones de programa (completitud, repeticiones entre opciones), modalidad de ingreso y resultado.
# - Ingresante y matriculado: año de ingreso, sede o local, periodo.
# - Egresado: periodo de egreso, créditos y nota promedio.
# - Docente: categoría, dedicación, grado académico y condición de investigador.
# - Oferta: tipo y duración del licenciamiento, duración del programa, autorización por local, coordenadas (rango válido), dirección y modalidad de estudio.
# - **Decide:** las columnas que llegan a cada tabla de Plata.
# 
# ### 17. Control de la carga
# - Conciliación de las filas de cada periodo con el log de archivos.
# - Columnas técnicas completas, `_run_id` único por periodo, `_fecha_corte` constante.
# - Oferta solo con la versión vigente: un único `_run_id` y una única `_fecha_corte`.
# - **Decide:** el nivel de confianza en la ingesta y las pruebas de regresión para cargas futuras.
# 
# ## Clasificación de los hallazgos
# | Severidad | Significado |
# |---|---|
# | Crítica | Impide usar la columna o la tabla |
# | Alta | Altera cálculos o uniones |
# | Media | Afecta la presentación o la consistencia |
# | Baja | Cosmética |
# 
# Cada hallazgo termina en una decisión: **corregir**, **estandarizar**, **homologar**, **descartar**, **enviar a cuarentena** o **conservar**.
# 
# ## Entregable
# Las tablas del esquema `perfilado` de LH_Bronce, que alimentan las reglas de calidad y de homologación de Plata.


# CELL ********************

# Configuración del perfilamiento de Bronce
from datetime import datetime

from pyspark.sql import functions as F

# Un texto que no coincide con el formato de fecha produce nulo en lugar de un error.
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

TABLAS = [
    "tuni_oferta_universitaria",
    "tuni_egresado",
    "tuni_docente",
    "tuni_ingresante",
    "tuni_postulante",
    "tuni_matriculado",
]

# Categoría con la que cada tabla figura en tuni_log_archivos.
CATEGORIA_LOG = {
    "tuni_oferta_universitaria": "Oferta universitaria",
    "tuni_egresado": "Egresado",
    "tuni_docente": "Docente",
    "tuni_ingresante": "Ingresante",
    "tuni_postulante": "Postulante",
    "tuni_matriculado": "Matriculado",
}

# Una columna con hasta este número de valores distintos se trata como categórica.
MAX_VALORES_CATEGORICA = 50

# Fragmentos del nombre de una columna que indican identificación de personas o datos de discapacidad.
PALABRAS_IDENTIFICADOR = ("guid", "identificador", "persona", "documento")
PALABRAS_SENSIBLE = ("discap",)

# Textos que representan "sin dato" (se comparan en minúsculas y sin espacios en los extremos).
VALORES_SIN_DATO = [
    "null", "none", "nan", "n/a", "na", "n.a.", "s/d", "sin dato", "sin datos",
    "-", "--", "?", "desconocido", "no informado", "no aplica",
]
# Códigos numéricos que suelen usarse como "sin dato". El cero se cuenta aparte porque a veces es un valor válido.
CODIGOS_SIN_DATO = ["-1", "99", "999", "9999"]
# Fechas de relleno habituales.
FECHAS_RELLENO = ["1900-01-01", "1899-12-31", "0001-01-01", "9999-12-31", "01/01/1900"]
# El orden importa: ante un valor ambiguo (05/03/2024) se prefiere el primer formato que lo interpreta.
FORMATOS_FECHA = ["yyyy-MM-dd", "dd/MM/yyyy", "MM/dd/yyyy", "dd-MM-yyyy", "yyyy/MM/dd"]
FECHA_MINIMA = "1900-01-01"

# El perfil de formatos analiza, como máximo, esta cantidad de filas por tabla (muestra aleatoria con semilla fija).
# Las fechas y los números se miden siempre sobre la tabla completa. Con None se analizan todas las filas.
FILAS_MUESTRA = 500000
# Porcentaje de valores que debe tener la forma de un tipo para sugerirlo.
UMBRAL_TIPO = 98.0


def es_identificador(columna):
    """Indica si el nombre de la columna corresponde a un identificador de persona."""
    return any(p in columna.lower() for p in PALABRAS_IDENTIFICADOR)


def es_sensible(columna):
    """Indica si el nombre de la columna corresponde a un dato de discapacidad."""
    return any(p in columna.lower() for p in PALABRAS_SENSIBLE)


def porcentaje(parte, total):
    """Porcentaje con dos decimales; devuelve 0 cuando el total es cero."""
    return round(100.0 * parte / total, 2) if total else 0.0

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Lectura de las tablas de Bronce
DFS = {t: spark.table(t) for t in TABLAS}

for t, df in DFS.items():
    print(f"{t}: {len(df.columns)} columnas")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Perfil de columnas
from pyspark.sql.types import BooleanType, DoubleType, LongType, StringType, StructField, StructType

ESQUEMA_COLUMNAS = StructType([
    StructField("tabla", StringType()),
    StructField("columna", StringType()),
    StructField("filas", LongType()),
    StructField("nulos", LongType()),
    StructField("vacios", LongType()),
    StructField("sin_dato", LongType()),
    StructField("pct_faltante", DoubleType()),
    StructField("distintos_aprox", LongType()),
    StructField("long_min", LongType()),
    StructField("long_max", LongType()),
    StructField("es_identificador", BooleanType()),
    StructField("es_sensible", BooleanType()),
])


def perfil_columnas(nombre_tabla):
    """Calcula por columna la completitud, la cardinalidad y la longitud.

    Todas las medidas se obtienen en una única lectura de la tabla y son exactas, salvo los valores distintos,
    que son aproximados. Los formatos, los tipos y los rangos se miden en perfil_formatos.
    pct_faltante suma los nulos, los vacíos (cadena vacía o solo espacios) y los textos de VALORES_SIN_DATO.
    """
    df = spark.table(nombre_tabla)
    expresiones = [F.count(F.lit(1)).alias("__filas")]
    for c in df.columns:
        col = F.col(f"`{c}`")
        txt = F.trim(col)
        expresiones += [
            F.count(F.when(col.isNull(), 1)).alias(f"{c}__nulos"),
            F.count(F.when(txt == "", 1)).alias(f"{c}__vacios"),
            F.count(F.when(F.lower(txt).isin(VALORES_SIN_DATO), 1)).alias(f"{c}__sin_dato"),
            F.approx_count_distinct(col).alias(f"{c}__distintos"),
            F.min(F.length(col)).alias(f"{c}__lmin"),
            F.max(F.length(col)).alias(f"{c}__lmax"),
        ]
    medidas = df.agg(*expresiones).first().asDict()
    total = medidas["__filas"]

    filas = []
    for c in df.columns:
        faltantes = medidas[f"{c}__nulos"] + medidas[f"{c}__vacios"] + medidas[f"{c}__sin_dato"]
        filas.append((
            nombre_tabla, c, total,
            medidas[f"{c}__nulos"], medidas[f"{c}__vacios"], medidas[f"{c}__sin_dato"], porcentaje(faltantes, total),
            medidas[f"{c}__distintos"], medidas[f"{c}__lmin"], medidas[f"{c}__lmax"],
            es_identificador(c), es_sensible(c),
        ))
    return spark.createDataFrame(filas, ESQUEMA_COLUMNAS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Perfil de columnas: oferta universitaria
perfil = perfil_columnas("tuni_oferta_universitaria")
print("filas del resultado:", perfil.count(), "| columnas de la tabla:", len(DFS["tuni_oferta_universitaria"].columns))
display(perfil.orderBy(F.desc("pct_faltante")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ejecución del perfil de columnas para las tablas de Bronce
from functools import reduce

from pyspark.sql import DataFrame

PERFIL_COLUMNAS = {}
for t in TABLAS:
    inicio = datetime.now()
    PERFIL_COLUMNAS[t] = perfil_columnas(t)
    print(f"{t}: {(datetime.now() - inicio).total_seconds():.0f} s")

perfil_cols = reduce(DataFrame.unionByName, PERFIL_COLUMNAS.values())
display(perfil_cols.groupBy("tabla").count().orderBy("tabla"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Perfil de periodos
import re

ESQUEMA_PERIODOS = StructType([
    StructField("tabla", StringType()),
    StructField("periodo", StringType()),
    StructField("tipo_periodo", StringType()),
    StructField("filas", LongType()),
    StructField("filas_periodo_anterior", LongType()),
    StructField("variacion_pct", DoubleType()),
    StructField("columnas_con_datos", LongType()),
    StructField("columnas_vacias", LongType()),
    StructField("lista_columnas_vacias", StringType()),
    StructField("columnas_que_aparecen", StringType()),
    StructField("columnas_que_dejan", StringType()),
    StructField("filas_log", LongType()),
    StructField("dif_con_log", LongType()),
    StructField("run_ids", LongType()),
    StructField("fechas_corte", LongType()),
    StructField("filas_tecnicas_incompletas", LongType()),
])

COLUMNAS_TECNICAS = ["_categoria", "_periodo", "_id_archivo", "_run_id", "_cargado_en", "_fecha_corte"]


def tipo_periodo(periodo):
    """Clasifica el periodo como anual (2025), semestral (2025-I, 2025-II) u otro."""
    if re.fullmatch(r"\d{4}", periodo or ""):
        return "anual"
    if re.fullmatch(r"\d{4}-(I|II)", periodo or ""):
        return "semestral"
    return "otro"


def perfil_periodos(nombre_tabla):
    """Calcula por periodo el volumen, la variación, la estructura, la diferencia con el log y el control de la carga.

    Estructura: columnas que aparecen o dejan de tener datos respecto del periodo anterior.
    Control de la carga: cantidad de _run_id y de _fecha_corte distintos, y filas con alguna columna técnica vacía.
    """
    df = spark.table(nombre_tabla)
    columnas = [c for c in df.columns if not c.startswith("_")]
    tecnicas = [c for c in COLUMNAS_TECNICAS if c in df.columns]

    incompleta = F.lit(False)
    for c in tecnicas:
        incompleta = incompleta | F.col(c).isNull()

    expresiones = [
        F.count(F.lit(1)).alias("__filas"),
        F.countDistinct("_run_id").alias("__run_ids"),
        F.countDistinct("_fecha_corte").alias("__fechas_corte"),
        F.count(F.when(incompleta, 1)).alias("__tecnicas_incompletas"),
    ]
    for c in columnas:
        col = F.col(f"`{c}`")
        expresiones.append(F.max(F.when(col.isNotNull() & (F.trim(col) != ""), 1)).alias(c))
    por_periodo = sorted(
        (r.asDict() for r in df.groupBy("_periodo").agg(*expresiones).collect()),
        key=lambda r: (r["_periodo"] is None, r["_periodo"] or ""),
    )

    filas_log = {}
    registros_log = (spark.table("tuni_log_archivos")
                     .filter((F.col("estado") == "OK") & (F.col("categoria") == CATEGORIA_LOG[nombre_tabla]))
                     .orderBy("fin").select("periodo", "filas").collect())
    for r in registros_log:
        filas_log[r["periodo"]] = r["filas"]    # ante varias cargas, prevalece la más reciente

    filas, anterior, vacias_anteriores = [], None, None
    for r in por_periodo:
        vacias = [c for c in columnas if r[c] is None]
        n = r["__filas"]
        variacion = round(100.0 * (n - anterior) / anterior, 2) if anterior else None
        en_log = filas_log.get(r["_periodo"])
        if vacias_anteriores is None:
            aparecen, dejan = [], []
        else:
            aparecen = [c for c in vacias_anteriores if c not in vacias]
            dejan = [c for c in vacias if c not in vacias_anteriores]
        filas.append((
            nombre_tabla, r["_periodo"], tipo_periodo(r["_periodo"]), n, anterior, variacion,
            len(columnas) - len(vacias), len(vacias), ", ".join(vacias) or None,
            ", ".join(aparecen) or None, ", ".join(dejan) or None,
            en_log, None if en_log is None else n - en_log,
            r["__run_ids"], r["__fechas_corte"], r["__tecnicas_incompletas"],
        ))
        anterior, vacias_anteriores = n, vacias
    return spark.createDataFrame(filas, ESQUEMA_PERIODOS)



PERFIL_PERIODOS = {}
for t in TABLAS:
    inicio = datetime.now()
    PERFIL_PERIODOS[t] = perfil_periodos(t)
    print(f"{t}: {(datetime.now() - inicio).total_seconds():.0f} s")

perfil_per = reduce(DataFrame.unionByName, PERFIL_PERIODOS.values())
display(perfil_per.orderBy("tabla", "periodo"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Perfil de dominios
ESQUEMA_DOMINIOS = StructType([
    StructField("tabla", StringType()),
    StructField("columna", StringType()),
    StructField("valor", StringType()),
    StructField("frecuencia", LongType()),
    StructField("pct", DoubleType()),
])

MAX_VALORES_POR_COLUMNA = 200    # se conservan los valores más frecuentes de cada columna


def perfil_dominios(nombre_tabla, perfil):
    """Calcula los valores y su frecuencia en las columnas categóricas que no identifican personas.

    El parámetro perfil es el DataFrame de perfil_columnas, del que se obtienen las columnas candidatas.
    """
    df = spark.table(nombre_tabla)
    pc = perfil.filter(F.col("tabla") == nombre_tabla)
    total = pc.select("filas").first()["filas"]
    candidatas = [r["columna"] for r in pc.filter(
        (F.col("distintos_aprox") > 0)
        & (F.col("distintos_aprox") <= MAX_VALORES_CATEGORICA)
        & (~F.col("es_identificador"))
        & (~F.col("columna").startswith("_"))
    ).select("columna").collect()]

    filas = []
    for c in candidatas:
        frecuencias = (df.groupBy(F.col(f"`{c}`").cast("string").alias("valor")).count()
                       .orderBy(F.desc("count")).limit(MAX_VALORES_POR_COLUMNA).collect())
        filas += [(nombre_tabla, c, r["valor"], r["count"], porcentaje(r["count"], total)) for r in frecuencias]
    return spark.createDataFrame(filas, ESQUEMA_DOMINIOS)


PERFIL_DOMINIOS = {}
for t in TABLAS:
    inicio = datetime.now()
    PERFIL_DOMINIOS[t] = perfil_dominios(t, perfil_cols)
    print(f"{t}: {(datetime.now() - inicio).total_seconds():.0f} s")

perfil_dom = reduce(DataFrame.unionByName, PERFIL_DOMINIOS.values())
display(perfil_dom.groupBy("tabla").agg(
    F.countDistinct("columna").alias("columnas_categoricas"), F.count("*").alias("valores")).orderBy("tabla"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Perfil de formatos, tipos y rangos
ESQUEMA_FORMATOS = StructType([
    StructField("tabla", StringType()),
    StructField("columna", StringType()),
    StructField("filas_muestra", LongType()),
    StructField("validos", LongType()),
    StructField("pct_codigos_sin_dato", DoubleType()),
    StructField("pct_ceros", DoubleType()),
    StructField("pct_fecha_relleno", DoubleType()),
    StructField("pct_entero", DoubleType()),
    StructField("pct_decimal_punto", DoubleType()),
    StructField("pct_decimal_coma", DoubleType()),
    StructField("pct_ceros_izquierda", DoubleType()),
    StructField("pct_indicador", DoubleType()),
    StructField("pct_guid", DoubleType()),
    StructField("formatos_fecha", StringType()),
    StructField("pct_fecha", DoubleType()),
    StructField("fecha_min", StringType()),
    StructField("fecha_max", StringType()),
    StructField("fechas_futuras", LongType()),
    StructField("fechas_antes_minimo", LongType()),
    StructField("num_min", DoubleType()),
    StructField("num_max", DoubleType()),
    StructField("num_negativos", LongType()),
    StructField("num_ceros", LongType()),
    StructField("pct_espacios_borde", DoubleType()),
    StructField("pct_espacios_dobles", DoubleType()),
    StructField("pct_mayusculas", DoubleType()),
    StructField("pct_minusculas", DoubleType()),
    StructField("pct_caracteres_raros", DoubleType()),
    StructField("pct_no_imprimibles", DoubleType()),
    StructField("pct_saltos_linea", DoubleType()),
    StructField("pct_comillas", DoubleType()),
    StructField("pct_con_tildes", DoubleType()),
    StructField("tipo_sugerido", StringType()),
])

PATRON_ENTERO = r"^[+-]?[0-9]+$"
PATRON_DECIMAL_PUNTO = r"^[+-]?[0-9]+\.[0-9]+$"
PATRON_DECIMAL_COMA = r"^[+-]?[0-9]+,[0-9]+$"
PATRON_NUMERO = r"^[+-]?[0-9]+([.,][0-9]+)?$"
PATRON_CEROS_IZQUIERDA = r"^0[0-9]+$"
PATRON_FORMA_FECHA = r"^[0-9]{1,4}[-/][0-9]{1,2}[-/][0-9]{1,4}$"
PATRON_GUID = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
VALORES_INDICADOR = ["si", "sí", "no", "s", "n", "1", "0", "true", "false", "verdadero", "falso", "y", "yes"]


def formatos_de_texto(col):
    """Condiciones de formato sobre el valor tal como llegó (sin recortar)."""
    return {
        "espacios_borde": col != F.trim(col),
        "espacios_dobles": col.rlike(r"\s{2,}"),
        "mayusculas": (col == F.upper(col)) & (col != F.lower(col)),
        "minusculas": (col == F.lower(col)) & (col != F.upper(col)),
        "caracteres_raros": col.rlike(r"�|Ã[ -¿]|â€"),
        "no_imprimibles": col.rlike(r"[\x00-\x08\x0B\x0C\x0E-\x1F]"),
        "saltos_linea": col.rlike(r"[\r\n]"),
        "comillas": col.rlike(r"[\"'`]"),
        "con_tildes": col.rlike(r"[áéíóúÁÉÍÓÚñÑ]"),
    }


def tipo_sugerido(validos, p):
    """Devuelve el tipo que mejor describe la columna a partir de los porcentajes encontrados."""
    numerico = p["entero"] + p["decimal_punto"] + p["decimal_coma"]
    if validos == 0:
        return "vacia"
    if p["guid"] >= UMBRAL_TIPO:
        return "guid"
    if p["indicador"] >= UMBRAL_TIPO:
        return "indicador"
    if p["entero"] >= UMBRAL_TIPO:
        return "codigo_texto" if p["ceros_izquierda"] > 0 else "entero"
    if numerico >= UMBRAL_TIPO:
        return "decimal"
    if p["fecha"] >= UMBRAL_TIPO:
        return "fecha"
    if max(numerico, p["fecha"]) >= 50:
        return "mixta"
    return "texto"


def perfil_formatos(nombre_tabla, perfil):
    """Calcula por columna los centinelas, la forma de los valores, el formato del texto y los rangos.

    Etapa A, sobre una muestra: porcentajes sobre los valores válidos (no nulos, no vacíos y no 'sin dato').
    Etapa B, sobre la tabla completa y solo para las columnas con forma de fecha o de número: formatos de fecha,
    rango, fechas futuras y negativos. Los extremos se miden en la tabla completa para no perder valores raros.
    Los valores no se conservan: el resultado son porcentajes y conteos.
    """
    df = spark.table(nombre_tabla)
    pc = perfil.filter(F.col("tabla") == nombre_tabla)
    total = pc.select("filas").first()["filas"]
    columnas = [r["columna"] for r in pc.filter(
        (F.col("pct_faltante") < 100) & (~F.col("columna").startswith("_"))
    ).select("columna").collect()]

    if FILAS_MUESTRA and total > FILAS_MUESTRA:
        muestra = df.sample(fraction=FILAS_MUESTRA / total, seed=42)
    else:
        muestra = df

    def valido(c):
        col, v = F.col(f"`{c}`"), F.trim(F.col(f"`{c}`"))
        return col.isNotNull() & (v != "") & ~F.lower(v).isin(VALORES_SIN_DATO)

    # Etapa A
    expresiones = [F.count(F.lit(1)).alias("__filas")]
    for c in columnas:
        col, v, ok = F.col(f"`{c}`"), F.trim(F.col(f"`{c}`")), valido(c)
        reglas = {
            "codigos": v.isin(CODIGOS_SIN_DATO),
            "ceros": v == "0",
            "relleno": v.isin(FECHAS_RELLENO),
            "entero": v.rlike(PATRON_ENTERO),
            "dec_punto": v.rlike(PATRON_DECIMAL_PUNTO),
            "dec_coma": v.rlike(PATRON_DECIMAL_COMA),
            "ceros_izq": v.rlike(PATRON_CEROS_IZQUIERDA),
            "indicador": F.lower(v).isin(VALORES_INDICADOR),
            "guid": v.rlike(PATRON_GUID),
            "forma_fecha": v.rlike(PATRON_FORMA_FECHA),
            **formatos_de_texto(col),
        }
        expresiones.append(F.count(F.when(ok, 1)).alias(f"{c}__validos"))
        for nombre, condicion in reglas.items():
            expresiones.append(F.count(F.when(ok & condicion, 1)).alias(f"{c}__{nombre}"))
    a = muestra.agg(*expresiones).first().asDict()

    # Columnas candidatas a la etapa B
    fechas = [c for c in columnas if a[f"{c}__validos"] and 100.0 * a[f"{c}__forma_fecha"] / a[f"{c}__validos"] >= 50]
    numeros = [c for c in columnas if c not in fechas and a[f"{c}__validos"]
               and 100.0 * (a[f"{c}__entero"] + a[f"{c}__dec_punto"] + a[f"{c}__dec_coma"]) / a[f"{c}__validos"] >= 50
               and 100.0 * a[f"{c}__ceros_izq"] / a[f"{c}__validos"] < 1]

    # Etapa B
    expresiones = []
    for c in fechas:
        v, ok = F.trim(F.col(f"`{c}`")), valido(c)
        forma = v.rlike(PATRON_FORMA_FECHA)
        analizadas = [F.to_date(v, f) for f in FORMATOS_FECHA]
        final = F.coalesce(*analizadas)
        expresiones.append(F.count(F.when(ok, 1)).alias(f"{c}__validos_b"))
        for k in range(len(FORMATOS_FECHA)):
            acumulada = F.coalesce(*analizadas[:k + 1])
            expresiones.append(F.count(F.when(ok & forma, F.when(acumulada.isNotNull(), 1))).alias(f"{c}__acum{k}"))
        expresiones += [
            F.min(F.when(ok & forma, final)).alias(f"{c}__fmin"),
            F.max(F.when(ok & forma, final)).alias(f"{c}__fmax"),
            F.count(F.when(ok & forma, F.when(final > F.current_date(), 1))).alias(f"{c}__futuras"),
            F.count(F.when(ok & forma, F.when(final < F.lit(FECHA_MINIMA).cast("date"), 1))).alias(f"{c}__antiguas"),
        ]
    for c in numeros:
        v, ok = F.trim(F.col(f"`{c}`")), valido(c)
        x = F.when(ok & v.rlike(PATRON_NUMERO), F.regexp_replace(v, ",", ".").cast("double"))
        expresiones += [
            F.min(x).alias(f"{c}__nmin"), F.max(x).alias(f"{c}__nmax"),
            F.count(F.when(x < 0, 1)).alias(f"{c}__negativos"),
            F.count(F.when(x == 0, 1)).alias(f"{c}__nceros"),
        ]
    b = df.agg(*expresiones).first().asDict() if expresiones else {}

    filas = []
    for c in columnas:
        n = a[f"{c}__validos"]
        p = {k: porcentaje(a[f"{c}__{k}"], n) for k in
             ("codigos", "ceros", "relleno", "entero", "dec_punto", "dec_coma", "ceros_izq", "indicador", "guid")}
        texto = {k: porcentaje(a[f"{c}__{k}"], n) for k in
                 ("espacios_borde", "espacios_dobles", "mayusculas", "minusculas", "caracteres_raros",
                  "no_imprimibles", "saltos_linea", "comillas", "con_tildes")}

        formatos, pct_fecha, fmin, fmax, futuras, antiguas = None, 0.0, None, None, None, None
        if c in fechas:
            nb = b[f"{c}__validos_b"]
            previo, partes = 0, []
            for k, formato in enumerate(FORMATOS_FECHA):
                aporte = b[f"{c}__acum{k}"] - previo
                if nb and 100.0 * aporte / nb >= 1:
                    partes.append(f"{formato} {porcentaje(aporte, nb)} %")
                previo = b[f"{c}__acum{k}"]
            formatos = " | ".join(partes) or None
            pct_fecha = porcentaje(previo, nb)
            fmin, fmax = b[f"{c}__fmin"], b[f"{c}__fmax"]
            fmin, fmax = (str(fmin) if fmin else None), (str(fmax) if fmax else None)
            futuras, antiguas = b[f"{c}__futuras"], b[f"{c}__antiguas"]

        nmin = nmax = negativos = nceros = None
        if c in numeros:
            nmin, nmax = b[f"{c}__nmin"], b[f"{c}__nmax"]
            negativos, nceros = b[f"{c}__negativos"], b[f"{c}__nceros"]

        tipo = tipo_sugerido(n, {
            "entero": p["entero"], "decimal_punto": p["dec_punto"], "decimal_coma": p["dec_coma"],
            "ceros_izquierda": p["ceros_izq"], "indicador": p["indicador"], "guid": p["guid"], "fecha": pct_fecha,
        })
        filas.append((
            nombre_tabla, c, a["__filas"], n,
            p["codigos"], p["ceros"], p["relleno"], p["entero"], p["dec_punto"], p["dec_coma"], p["ceros_izq"],
            p["indicador"], p["guid"],
            formatos, pct_fecha, fmin, fmax, futuras, antiguas,
            nmin, nmax, negativos, nceros,
            texto["espacios_borde"], texto["espacios_dobles"], texto["mayusculas"], texto["minusculas"],
            texto["caracteres_raros"], texto["no_imprimibles"], texto["saltos_linea"], texto["comillas"],
            texto["con_tildes"], tipo,
        ))
    return spark.createDataFrame(filas, ESQUEMA_FORMATOS)


PERFIL_FORMATOS = {}
for t in TABLAS:
    inicio = datetime.now()
    PERFIL_FORMATOS[t] = perfil_formatos(t, perfil_cols)
    print(f"{t}: {(datetime.now() - inicio).total_seconds():.0f} s")

perfil_fmt = reduce(DataFrame.unionByName, PERFIL_FORMATOS.values())
display(perfil_fmt.groupBy("tabla", "tipo_sugerido").count().orderBy("tabla", "tipo_sugerido"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Variantes de escritura en las columnas categóricas
import unicodedata

ESQUEMA_VARIANTES = StructType([
    StructField("tabla", StringType()),
    StructField("columna", StringType()),
    StructField("valor_normalizado", StringType()),
    StructField("variantes", LongType()),
    StructField("filas", LongType()),
    StructField("escrituras", StringType()),
])


def normalizar(valor):
    """Minúsculas, sin tildes y con los espacios colapsados."""
    sin_tildes = "".join(c for c in unicodedata.normalize("NFD", valor) if unicodedata.category(c) != "Mn")
    return re.sub(r"\s+", " ", sin_tildes).strip().lower()


def perfil_variantes(dominios):
    """Detecta valores que son el mismo texto escrito de distintas formas.

    Parte del perfil de dominios, que ya contiene todos los valores de las columnas categóricas,
    por lo que no vuelve a leer las tablas.
    """
    grupos = {}
    for r in dominios.select("tabla", "columna", "valor", "frecuencia").collect():
        if r["valor"] is None:
            continue
        grupos.setdefault((r["tabla"], r["columna"], normalizar(r["valor"])), []).append((r["valor"], r["frecuencia"]))
    filas = []
    for (tabla, columna, clave), valores in grupos.items():
        if len(valores) > 1:
            valores.sort(key=lambda x: -x[1])
            filas.append((tabla, columna, clave, len(valores), sum(f for _, f in valores),
                          " | ".join(v for v, _ in valores[:6])))
    return spark.createDataFrame(filas, ESQUEMA_VARIANTES)


perfil_var = perfil_variantes(perfil_dom)
display(perfil_var.orderBy("tabla", "columna", F.desc("filas")))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Configuración de las pruebas de duplicados, identificadores, códigos, integridad y coherencia (pruebas 9 a 14)
# Las llaves, los formatos y las relaciones son hipótesis sobre cómo deberían venir los datos: cada prueba mide
# cuántas filas las cumplen. Los resultados son solo conteos; nunca se guardan valores de identificadores de personas.
from functools import reduce

from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

spark.conf.set("spark.sql.ansi.enabled", "false")   # un cast inválido produce nulo en lugar de un error

# ---------- Prueba 9: duplicados ----------
# Llaves candidatas de cada tabla. Una tabla puede tener más de una (por ejemplo, el docente por periodo y cada grado).
LLAVES = {
    "tuni_matriculado": {"matricula": ["guid_persona", "_periodo", "codigo_inei", "codigo_siu_programa"]},
    "tuni_ingresante": {"ingreso": ["guid_persona", "_periodo", "codigo_inei", "codigo_siu_programa"]},
    "tuni_postulante": {"postulacion": ["guid_persona", "_periodo", "codigo_inei", "proceso_admision",
                                        "codigo_siu_programa_primera_opcion"]},
    "tuni_egresado": {"egreso": ["identificador_persona", "_periodo", "codigo_inei", "codigo_siu_programa"]},
    "tuni_docente": {
        "docente_por_periodo": ["guid_persona", "_periodo", "codigo_inei"],
        "grado_del_docente": ["guid_persona", "_periodo", "codigo_inei", "tipo_grado_titulo",
                              "denominacion_entidad", "fecha_expedicion_diploma"],
    },
    "tuni_oferta_universitaria": {
        "programa_en_local": ["entidad_codigo_inei", "programa_codigo", "local_codigo"],
        "programa_en_local_y_modalidad": ["entidad_codigo_inei", "programa_codigo", "local_codigo",
                                          "local_modalidad_estudio"],
    },
}
# Una fila con más de esta fracción de columnas vacías puede ser un registro partido en dos líneas.
UMBRAL_FILA_INCOMPLETA = 0.5

# ---------- Prueba 10: identificador de persona ----------
ID_PERSONA = {
    "tuni_matriculado": "guid_persona",
    "tuni_ingresante": "guid_persona",
    "tuni_postulante": "guid_persona",
    "tuni_egresado": "identificador_persona",
    "tuni_docente": "guid_persona",
}
# Atributos que no deberían cambiar para una misma persona.
ATRIBUTOS_ESTABLES = ["sexo", "anio_nacimiento"]
PATRON_GUID = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
# Cobertura entre bases: (base de origen, base donde la persona debería aparecer, filtro opcional del origen).
CRUCES_PERSONA = [
    ("tuni_postulante", "tuni_ingresante", "upper(trim(es_ingresante)) = 'SI'"),
    ("tuni_ingresante", "tuni_matriculado", None),
    ("tuni_egresado", "tuni_matriculado", None),
]

# ---------- Prueba 11: códigos ----------
# Formato esperado de cada columna de código (se revisa en todas las tablas que la tienen).
PATRON_INEI = r"^[0-9]{8}[0-9A-Z]$"
PATRON_PROGRAMA = r"^[0-9]{1,4}$"
PATRON_LOCAL = r"^[A-Z]{1,3}[0-9]{2}(L[0-9]{2})?$"
PATRON_UBIGEO = r"^[0-9]{6}$"
FORMATO_CODIGOS = {
    "codigo_inei": PATRON_INEI,
    "entidad_codigo_inei": PATRON_INEI,
    "codigo_siu_programa": PATRON_PROGRAMA,
    "programa_codigo": PATRON_PROGRAMA,
    "codigo_siu_programa_primera_opcion": PATRON_PROGRAMA,
    "codigo_siu_programa_segunda_opcion": PATRON_PROGRAMA,
    "codigo_siu_programa_tercera_opcion": PATRON_PROGRAMA,
    "codigo_local": PATRON_LOCAL,
    "local_codigo": PATRON_LOCAL,
    "codigo_ubigeo_inei_local": PATRON_UBIGEO,
    "local_codigo_ubigeo_inei_local": PATRON_UBIGEO,
}
# Relaciones código → nombre: (relación, columnas de contexto, código, nombre, revisar también nombre → código).
# El contexto es lo que hace único al código; por ejemplo, el código de programa solo es único dentro de su universidad.
REL_UNIVERSIDAD = ("universidad", [], "codigo_inei", "nombre_entidad", True)
REL_PROGRAMA = ("programa", ["codigo_inei"], "codigo_siu_programa", "nombre_programa", True)
REL_GRUPO_3 = ("grupo_3", [], "codigo_grupo_3", "nombre_grupo_3", True)
RELACIONES_CODIGO = {
    "tuni_oferta_universitaria": [
        ("universidad", [], "entidad_codigo_inei", "entidad_nombre_entidad", True),
        ("programa", ["entidad_codigo_inei"], "programa_codigo", "programa_nombre", True),
        ("grupo_3", [], "programa_codigo_grupo_3", "programa_nombre_grupo_3", True),
        ("local_ubigeo", ["entidad_codigo_inei"], "local_codigo", "local_codigo_ubigeo_inei_local", False),
    ],
    "tuni_matriculado": [
        REL_UNIVERSIDAD, REL_PROGRAMA, REL_GRUPO_3,
        ("local_ubigeo", ["codigo_inei"], "codigo_local", "codigo_ubigeo_inei_local", False),
    ],
    "tuni_ingresante": [REL_UNIVERSIDAD, REL_PROGRAMA, REL_GRUPO_3],
    "tuni_egresado": [REL_UNIVERSIDAD, REL_PROGRAMA, REL_GRUPO_3],
    "tuni_postulante": [
        REL_UNIVERSIDAD,
        ("programa", ["codigo_inei"], "codigo_siu_programa_primera_opcion", "nombre_programa_primera_opcion", True),
        ("grupo_3", [], "codigo_grupo_3_primera_opcion", "nombre_grupo_3_primera_o", True),
    ],
    "tuni_docente": [("universidad", [], "codigo_inei", "entidad", True)],
}

# ---------- Prueba 12: integridad entre bases ----------
# La referencia es la oferta vigente. Un código que no está en la oferta puede ser un programa o local que ya cerró
# (esperable en periodos antiguos) o un error: el detalle muestra en qué periodos aparece cada código.
REFERENCIAS = {
    "universidad": ("tuni_oferta_universitaria", ["entidad_codigo_inei"]),
    "programa": ("tuni_oferta_universitaria", ["entidad_codigo_inei", "programa_codigo"]),
    "local": ("tuni_oferta_universitaria", ["entidad_codigo_inei", "local_codigo"]),
}
# (tabla, referencia, columnas de la tabla en el mismo orden que las de la referencia)
INTEGRIDAD = [
    ("tuni_matriculado", "universidad", ["codigo_inei"]),
    ("tuni_matriculado", "programa", ["codigo_inei", "codigo_siu_programa"]),
    ("tuni_matriculado", "local", ["codigo_inei", "codigo_local"]),
    ("tuni_ingresante", "universidad", ["codigo_inei"]),
    ("tuni_ingresante", "programa", ["codigo_inei", "codigo_siu_programa"]),
    ("tuni_egresado", "universidad", ["codigo_inei"]),
    ("tuni_egresado", "programa", ["codigo_inei", "codigo_siu_programa"]),
    ("tuni_postulante", "universidad", ["codigo_inei"]),
    ("tuni_postulante", "programa", ["codigo_inei", "codigo_siu_programa_primera_opcion"]),
    ("tuni_postulante", "programa", ["codigo_inei", "codigo_siu_programa_segunda_opcion"]),
    ("tuni_postulante", "programa", ["codigo_inei", "codigo_siu_programa_tercera_opcion"]),
    ("tuni_docente", "universidad", ["codigo_inei"]),
]
# Máximo de filas de detalle por control (códigos en conflicto o huérfanos, los de más filas primero).
MAX_DETALLE = 200

# ---------- Utilidades comunes ----------
P9, P10, P11, P12 = "9. Duplicados", "10. Persona", "11. Códigos", "12. Integridad"
P13, P14 = "13. Coherencia", "14. Temporal"

ESQUEMA_PRUEBAS = StructType([
    StructField("tabla", StringType()),
    StructField("prueba", StringType()),
    StructField("control", StringType()),
    StructField("descripcion", StringType()),
    StructField("columnas", StringType()),
    StructField("evaluados", LongType()),
    StructField("con_problema", LongType()),
    StructField("pct", DoubleType()),
    StructField("detalle", StringType()),
])
RESULTADOS_PRUEBAS = {}   # una lista de filas por celda de prueba; volver a correr una celda reemplaza sus filas


def iniciar(*pruebas):
    """Vacía los resultados de las pruebas indicadas antes de volver a calcularlas."""
    for p in pruebas:
        RESULTADOS_PRUEBAS[p] = []


def registrar(tabla, prueba, control, descripcion, columnas, evaluados, con_problema, detalle=None):
    """Agrega una fila al resultado de las pruebas."""
    evaluados, con_problema = int(evaluados or 0), int(con_problema or 0)
    RESULTADOS_PRUEBAS.setdefault(prueba, []).append(
        (tabla, prueba, control, descripcion, ", ".join(columnas), evaluados, con_problema,
         porcentaje(con_problema, evaluados), detalle))


def mostrar(*pruebas):
    """Muestra los resultados de las pruebas indicadas, con los problemas más frecuentes primero."""
    filas = [f for p in pruebas for f in RESULTADOS_PRUEBAS.get(p, [])]
    display(spark.createDataFrame(filas, ESQUEMA_PRUEBAS).orderBy("tabla", "prueba", F.desc("pct")))


def existen(tabla, columnas):
    """True si la tabla tiene todas las columnas; si falta alguna, avisa y el control se omite."""
    faltan = [c for c in columnas if c not in DFS[tabla].columns]
    if faltan:
        print(f"  AVISO {tabla}: se omite un control porque faltan las columnas {faltan}")
    return not faltan


def campo(nombre):
    """Columna por nombre, aunque tenga caracteres especiales."""
    return F.col(f"`{nombre}`")


def texto(nombre):
    """Texto recortado; el texto vacío pasa a nulo."""
    v = F.trim(campo(nombre))
    return F.when(v == "", F.lit(None).cast("string")).otherwise(v)


def cronometro(etiqueta, inicio):
    print(f"{etiqueta}: {(datetime.now() - inicio).total_seconds():.0f} s")


print("Pruebas configuradas para:", sorted(set(LLAVES) | set(ID_PERSONA) | set(RELACIONES_CODIGO)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Prueba 9: duplicados y unicidad
def prueba_duplicados(tabla):
    """Filas idénticas, filas casi vacías (posibles registros partidos) y repeticiones por cada llave candidata."""
    df = DFS[tabla]
    columnas = [c for c in df.columns if not c.startswith("_")]

    # Una huella (hash de 64 bits) por fila resume todas las columnas de datos: dos filas idénticas tienen la misma.
    # Los nulos se reemplazan por un marcador para que (a, nulo) y (nulo, a) no den la misma huella.
    huella = F.xxhash64(*[F.coalesce(campo(c).cast("string"), F.lit("\u0000")) for c in columnas])
    vacias = sum(F.when(texto(c).isNull(), 1).otherwise(0) for c in columnas)
    por_huella = (df.select(huella.alias("huella"),
                            (vacias > len(columnas) * UMBRAL_FILA_INCOMPLETA).cast("int").alias("incompleta"))
                  .groupBy("huella").agg(F.count("*").alias("n"), F.max("incompleta").alias("incompleta")))
    r = por_huella.agg(
        F.sum("n").alias("filas"),
        F.sum(F.when(F.col("n") > 1, F.col("n") - 1)).alias("sobrantes"),
        F.count(F.when(F.col("n") > 1, 1)).alias("grupos"),
        F.sum(F.when(F.col("incompleta") == 1, F.col("n"))).alias("incompletas"),
    ).first()
    total = r["filas"]
    registrar(tabla, P9, "filas_identicas",
              "Copias sobrantes de filas con todas las columnas de datos iguales", ["todas las columnas de datos"],
              total, r["sobrantes"], f"grupos de filas repetidas: {r['grupos']}")
    registrar(tabla, P9, "filas_casi_vacias",
              f"Filas con más del {UMBRAL_FILA_INCOMPLETA:.0%} de las columnas vacías (posibles registros partidos)",
              ["todas las columnas de datos"], total, r["incompletas"])

    for nombre, llave in LLAVES.get(tabla, {}).items():
        if not existen(tabla, llave):
            continue
        claves = [f"k{i}" for i in range(len(llave))]
        completa = reduce(lambda a, b: a & b, [F.col(k).isNotNull() for k in claves])
        por_llave = df.select(*[texto(c).alias(k) for c, k in zip(llave, claves)]).groupBy(*claves).count()
        r = por_llave.agg(
            F.sum(F.when(~completa, F.col("count"))).alias("incompletas"),
            F.sum(F.when(completa, F.col("count"))).alias("con_llave"),
            F.count(F.when(completa & (F.col("count") > 1), 1)).alias("llaves_repetidas"),
            F.sum(F.when(completa & (F.col("count") > 1), F.col("count"))).alias("filas_repetidas"),
            F.max(F.when(completa, F.col("count"))).alias("maximo"),
        ).first()
        registrar(tabla, P9, f"llave_{nombre}", f"Filas que comparten la llave candidata '{nombre}'", llave,
                  r["con_llave"], r["filas_repetidas"],
                  f"llaves repetidas: {r['llaves_repetidas']} | máximo de filas por llave: {r['maximo']}")
        registrar(tabla, P9, f"llave_{nombre}_incompleta", f"Filas con alguna columna de la llave '{nombre}' vacía",
                  llave, total, r["incompletas"])


iniciar(P9)
for t in TABLAS:
    inicio = datetime.now()
    prueba_duplicados(t)
    cronometro(t, inicio)
mostrar(P9)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Prueba 10: identificador de persona
def prueba_persona(tabla):
    """Vacíos, formato del identificador y personas con atributos que cambian dentro de la misma base."""
    id_ = ID_PERSONA[tabla]
    if not existen(tabla, [id_]):
        return
    df, persona = DFS[tabla], texto(id_)
    r = df.agg(
        F.count(F.lit(1)).alias("filas"),
        F.count(F.when(persona.isNull(), 1)).alias("vacios"),
        F.count(F.when(persona.isNotNull() & ~persona.rlike(PATRON_GUID), 1)).alias("otro_formato"),
    ).first()
    registrar(tabla, P10, "persona_vacia", "Filas sin identificador de persona", [id_], r["filas"], r["vacios"])
    registrar(tabla, P10, "persona_otro_formato", "Identificadores que no tienen la forma de un GUID", [id_],
              r["filas"] - r["vacios"], r["otro_formato"])

    atributos = [a for a in ATRIBUTOS_ESTABLES if a in df.columns]
    if atributos:
        por_persona = (df.filter(persona.isNotNull()).groupBy(persona.alias("persona"))
                       .agg(*[F.countDistinct(texto(a)).alias(a) for a in atributos]))
        r = por_persona.agg(F.count(F.lit(1)).alias("personas"),
                            *[F.count(F.when(F.col(a) > 1, 1)).alias(a) for a in atributos]).first()
        for a in atributos:
            registrar(tabla, P10, f"persona_con_varios_{a}", f"Personas con más de un valor de {a} en la misma base",
                      [id_, a], r["personas"], r[a])


def atributos_por_persona(tabla, atributos, filtro=None):
    """Una fila por persona con el menor valor de cada atributo y una marca de presencia."""
    df = DFS[tabla] if filtro is None else DFS[tabla].filter(filtro)
    persona = texto(ID_PERSONA[tabla])
    return (df.filter(persona.isNotNull()).groupBy(persona.alias("persona"))
            .agg(F.lit(1).alias("presente"), *[F.min(texto(a)).alias(a) for a in atributos]))


def prueba_cruce(origen, destino, filtro):
    """Personas del origen que no aparecen en el destino y, entre las que aparecen, atributos que no coinciden."""
    if not (existen(origen, [ID_PERSONA[origen]]) and existen(destino, [ID_PERSONA[destino]])):
        return
    atributos = [a for a in ATRIBUTOS_ESTABLES if a in DFS[origen].columns and a in DFS[destino].columns]
    a = atributos_por_persona(origen, atributos, filtro)
    b = atributos_por_persona(destino, atributos).select(
        "persona", F.col("presente").alias("en_destino"), *[F.col(x).alias(f"d_{x}") for x in atributos])
    cruce = a.join(b, "persona", "left")
    r = cruce.agg(
        F.count(F.lit(1)).alias("personas"),
        F.count(F.when(F.col("en_destino").isNull(), 1)).alias("ausentes"),
        *[F.count(F.when(F.col("en_destino").isNotNull() & (F.col(x) != F.col(f"d_{x}")), 1)).alias(x)
          for x in atributos],
    ).first()
    condicion = f" ({filtro})" if filtro else ""
    registrar(origen, P10, f"persona_no_esta_en_{destino}",
              f"Personas de {origen}{condicion} que no aparecen en {destino}", [ID_PERSONA[origen]],
              r["personas"], r["ausentes"])
    for x in atributos:
        registrar(origen, P10, f"persona_con_{x}_distinto_en_{destino}",
                  f"Personas que aparecen en {destino} con otro valor de {x}", [ID_PERSONA[origen], x],
                  r["personas"] - r["ausentes"], r[x])


iniciar(P10)
for t in TABLAS:
    if t in ID_PERSONA:
        inicio = datetime.now()
        prueba_persona(t)
        cronometro(t, inicio)
for origen, destino, filtro in CRUCES_PERSONA:
    inicio = datetime.now()
    prueba_cruce(origen, destino, filtro)
    cronometro(f"{origen} -> {destino}", inicio)
mostrar(P10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Prueba 11: códigos de universidad, programa, grupo y local
ESQUEMA_CODIGOS = StructType([
    StructField("tabla", StringType()),
    StructField("relacion", StringType()),
    StructField("control", StringType()),
    StructField("contexto", StringType()),
    StructField("valor", StringType()),
    StructField("distintos", LongType()),
    StructField("valores", StringType()),
    StructField("filas", LongType()),
])
DETALLE_CODIGOS = []


def prueba_formato_codigos(tabla):
    """Valores de cada columna de código que no siguen el formato esperado, con la distribución de largos."""
    df = DFS[tabla]
    for columna, patron in FORMATO_CODIGOS.items():
        if columna not in df.columns:
            continue
        v = texto(columna)
        grupos = (df.filter(v.isNotNull())
                  .groupBy(F.length(v).alias("largo"), (~v.rlike(patron)).alias("fuera")).count().collect())
        con_valor = sum(g["count"] for g in grupos)
        fuera = sum(g["count"] for g in grupos if g["fuera"])
        largos = {}
        for g in grupos:
            largos[g["largo"]] = largos.get(g["largo"], 0) + g["count"]
        registrar(tabla, P11, f"formato_{columna}", f"Valores de {columna} fuera del formato {patron}", [columna],
                  con_valor, fuera, "largos: " + " | ".join(f"{k}: {n}" for k, n in sorted(largos.items())))


def conflictos(pares, agrupar, contar, tabla, relacion, control, descripcion, columnas):
    """Registra los valores de 'agrupar' que tienen más de un valor de 'contar', y guarda los de más filas."""
    contexto, valor = agrupar[:-1], agrupar[-1]
    por_valor = pares.groupBy(*agrupar).agg(
        F.count(F.lit(1)).alias("distintos"), F.sum("count").alias("filas"),
        F.concat_ws(" | ", F.slice(F.sort_array(F.collect_list(contar)), 1, 5)).alias("valores"))
    r = por_valor.agg(F.count(F.lit(1)).alias("total"),
                      F.count(F.when(F.col("distintos") > 1, 1)).alias("conflictos"),
                      F.sum(F.when(F.col("distintos") > 1, F.col("filas"))).alias("filas")).first()
    registrar(tabla, P11, control, descripcion, columnas, r["total"], r["conflictos"],
              f"filas afectadas: {r['filas'] or 0}")
    contexto_txt = F.concat_ws("|", *contexto) if contexto else F.lit(None).cast("string")
    detalle = (por_valor.filter(F.col("distintos") > 1).orderBy(F.desc("filas")).limit(MAX_DETALLE)
               .select(contexto_txt.alias("contexto"), F.col(valor).alias("valor"), "distintos", "valores", "filas")
               .collect())
    DETALLE_CODIGOS.extend((tabla, relacion, control, d["contexto"], d["valor"], d["distintos"], d["valores"],
                            d["filas"]) for d in detalle)


def prueba_relaciones(tabla):
    """Un código con varios nombres y, cuando corresponde, un nombre con varios códigos (dentro de su contexto)."""
    for relacion, contexto, codigo, nombre, inverso in RELACIONES_CODIGO.get(tabla, []):
        columnas = contexto + [codigo, nombre]
        if not existen(tabla, columnas):
            continue
        # Pares distintos (contexto, código, nombre) con su número de filas: todo lo demás se calcula sobre ellos.
        pares = (DFS[tabla].select(*[texto(c).alias(c) for c in columnas])
                 .filter(F.col(codigo).isNotNull() & F.col(nombre).isNotNull())
                 .groupBy(*columnas).count().cache())
        conflictos(pares, contexto + [codigo], nombre, tabla, relacion, f"{relacion}_codigo_con_varios_nombres",
                   f"Códigos de {relacion} con más de un valor de {nombre}", columnas)
        if inverso:
            conflictos(pares, contexto + [nombre], codigo, tabla, relacion, f"{relacion}_nombre_con_varios_codigos",
                       f"Valores de {nombre} con más de un código de {relacion}", columnas)
        pares.unpersist()


iniciar(P11)
DETALLE_CODIGOS = []
for t in TABLAS:
    inicio = datetime.now()
    prueba_formato_codigos(t)
    prueba_relaciones(t)
    cronometro(t, inicio)
perfil_codigos = spark.createDataFrame(DETALLE_CODIGOS, ESQUEMA_CODIGOS)
mostrar(P11)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Prueba 12: integridad referencial entre bases
ESQUEMA_HUERFANOS = StructType([
    StructField("tabla", StringType()),
    StructField("referencia", StringType()),
    StructField("columnas", StringType()),
    StructField("clave", StringType()),
    StructField("filas", LongType()),
    StructField("periodo_desde", StringType()),
    StructField("periodo_hasta", StringType()),
])
DETALLE_HUERFANOS = []


def claves_referencia(referencia):
    """Claves distintas de la tabla de referencia, recortadas y sin vacíos."""
    tabla, columnas = REFERENCIAS[referencia]
    return (DFS[tabla].select(*[texto(c).alias(f"k{i}") for i, c in enumerate(columnas)])
            .dropna().distinct())


def prueba_integridad(tabla, referencia, columnas):
    """Filas y claves de la tabla que no existen en la referencia, con los periodos en que aparecen."""
    if not existen(tabla, columnas):
        return
    claves = [f"k{i}" for i in range(len(columnas))]
    por_clave = (DFS[tabla].select(*[texto(c).alias(k) for c, k in zip(columnas, claves)], "_periodo")
                 .dropna(subset=claves)
                 .groupBy(*claves).agg(F.count(F.lit(1)).alias("filas"),
                                       F.min("_periodo").alias("desde"), F.max("_periodo").alias("hasta"))
                 .cache())
    huerfanas = por_clave.join(F.broadcast(claves_referencia(referencia)), claves, "left_anti")
    total = por_clave.agg(F.count(F.lit(1)).alias("claves"), F.sum("filas").alias("filas")).first()
    sin_ref = huerfanas.agg(F.count(F.lit(1)).alias("claves"), F.sum("filas").alias("filas")).first()
    tabla_ref = REFERENCIAS[referencia][0]
    registrar(tabla, P12, f"{referencia}_sin_referencia",
              f"Filas cuyo {referencia} no existe en {tabla_ref}", columnas, total["filas"], sin_ref["filas"],
              f"claves sin referencia: {sin_ref['claves']} de {total['claves']}")
    detalle = (huerfanas.orderBy(F.desc("filas")).limit(MAX_DETALLE)
               .select(F.concat_ws("|", *claves).alias("clave"), "filas", "desde", "hasta").collect())
    DETALLE_HUERFANOS.extend((tabla, referencia, ", ".join(columnas), d["clave"], d["filas"], d["desde"], d["hasta"])
                             for d in detalle)
    por_clave.unpersist()


iniciar(P12)
DETALLE_HUERFANOS = []
for tabla, referencia, columnas in INTEGRIDAD:
    inicio = datetime.now()
    prueba_integridad(tabla, referencia, columnas)
    cronometro(f"{tabla} · {referencia} ({columnas[-1]})", inicio)
perfil_huerfanos = spark.createDataFrame(DETALLE_HUERFANOS, ESQUEMA_HUERFANOS)
mostrar(P12)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Pruebas 13 y 14: coherencia entre columnas y consistencia temporal
# Cada regla es (prueba, control, descripción, columnas, cuándo se puede evaluar, cuándo hay problema), en SQL.
# Una fila solo se evalúa si tiene los datos que la regla necesita; si le faltan, no cuenta como problema.
ANIO_PERIODO = "CAST(substr(_periodo, 1, 4) AS INT)"
ANIO_CORTE = "year(_fecha_corte)"


def fecha(columna):
    """SQL que convierte el texto a fecha probando FORMATOS_FECHA sobre sus 10 primeros caracteres."""
    v = f"substr(trim(`{columna}`), 1, 10)"
    return "coalesce(" + ", ".join(f"to_date({v}, '{f}')" for f in FORMATOS_FECHA) + ")"


def numero(columna):
    """SQL que convierte el texto a número aceptando la coma decimal."""
    return f"CAST(replace(trim(`{columna}`), ',', '.') AS DOUBLE)"


def regla_periodo(columna, semestral=False):
    """La columna de periodo de los datos coincide con _periodo (2025-1 equivale a 2025-I y 2025-2 a 2025-II)."""
    v = f"trim(CAST(`{columna}` AS STRING))"
    if semestral:
        v = f"regexp_replace(regexp_replace({v}, '-2$', '-II'), '-1$', '-I')"
    return (P14, "periodo_distinto", f"{columna} no corresponde con _periodo", [columna, "_periodo"],
            f"trim(`{columna}`) <> ''", f"{v} <> _periodo")


def regla_fechas_invertidas(inicio, fin, control):
    return (P14, control, f"{inicio} posterior a {fin}", [inicio, fin],
            f"{fecha(inicio)} IS NOT NULL AND {fecha(fin)} IS NOT NULL", f"{fecha(inicio)} > {fecha(fin)}")


def regla_fecha_en_periodo(columna, tolerancia):
    return (P14, f"{columna}_fuera_del_periodo",
            f"El año de {columna} se aleja más de {tolerancia} año(s) del año del periodo", [columna, "_periodo"],
            f"{fecha(columna)} IS NOT NULL", f"abs(year({fecha(columna)}) - {ANIO_PERIODO}) > {tolerancia}")


def regla_fecha_futura(columna):
    return (P14, f"{columna}_futura", f"{columna} posterior a la fecha de corte", [columna, "_fecha_corte"],
            f"{fecha(columna)} IS NOT NULL AND _fecha_corte IS NOT NULL", f"{fecha(columna)} > _fecha_corte")


def reglas_edad(edad_min, edad_max):
    """Rango de la edad y del año de nacimiento, y a qué fecha está calculada la edad (periodo o fecha de corte)."""
    edad, nac = numero("edad"), numero("anio_nacimiento")
    ambos = f"{edad} IS NOT NULL AND {nac} IS NOT NULL"
    return [
        (P13, "edad_fuera_de_rango", f"Edad menor que {edad_min} o mayor que {edad_max}", ["edad"],
         f"{edad} IS NOT NULL", f"{edad} < {edad_min} OR {edad} > {edad_max}"),
        (P13, "nacimiento_fuera_de_rango", "Año de nacimiento anterior a 1920 o posterior al año del periodo menos 10",
         ["anio_nacimiento"], f"{nac} IS NOT NULL", f"{nac} < 1920 OR {nac} > {ANIO_PERIODO} - 10"),
        (P13, "edad_distinta_al_periodo", "La edad difiere en más de 1 del año del periodo menos el año de nacimiento",
         ["edad", "anio_nacimiento", "_periodo"], ambos, f"abs({edad} - ({ANIO_PERIODO} - {nac})) > 1"),
        (P13, "edad_distinta_al_corte", "La edad difiere en más de 1 del año de corte menos el año de nacimiento",
         ["edad", "anio_nacimiento", "_fecha_corte"], f"{ambos} AND _fecha_corte IS NOT NULL",
         f"abs({edad} - ({ANIO_CORTE} - {nac})) > 1"),
    ]


OPCION_1, OPCION_2, OPCION_3 = (f"trim(codigo_siu_programa_{o}_opcion)" for o in ("primera", "segunda", "tercera"))
COHERENCIA = {
    "tuni_matriculado": [
        regla_periodo("periodo_estandarizado", semestral=True),
        (P14, "ingreso_posterior_al_periodo", "Año de ingreso posterior al año del periodo", ["anio_periodo_ingreso"],
         f"{numero('anio_periodo_ingreso')} IS NOT NULL", f"{numero('anio_periodo_ingreso')} > {ANIO_PERIODO}"),
        (P14, "ingreso_muy_antiguo", "Año de ingreso anterior a 1960", ["anio_periodo_ingreso"],
         f"{numero('anio_periodo_ingreso')} IS NOT NULL", f"{numero('anio_periodo_ingreso')} < 1960"),
        regla_fechas_invertidas("fecha_inicio_periodo", "fecha_fin_periodo", "periodo_con_fechas_invertidas"),
        regla_fecha_en_periodo("fecha_inicio_periodo", 1),
        *reglas_edad(14, 90),
    ],
    "tuni_ingresante": [regla_periodo("proceso_estandarizado"), *reglas_edad(14, 90)],
    "tuni_postulante": [
        regla_periodo("proceso_estandarizado"),
        (P13, "opcion_repetida", "La segunda o la tercera opción repite un programa de una opción anterior",
         ["codigo_siu_programa_primera_opcion", "codigo_siu_programa_segunda_opcion",
          "codigo_siu_programa_tercera_opcion"],
         f"{OPCION_1} <> '' AND {OPCION_2} <> ''",
         f"{OPCION_2} = {OPCION_1} OR ({OPCION_3} <> '' AND ({OPCION_3} = {OPCION_1} OR {OPCION_3} = {OPCION_2}))"),
        *reglas_edad(14, 90),
    ],
    "tuni_egresado": [
        regla_periodo("anio"),
        regla_fecha_en_periodo("fecha_egreso", 0),
        regla_fecha_futura("fecha_egreso"),
        (P13, "nota_fuera_de_escala", "Nota promedio fuera de la escala de 0 a 20", ["nota_promedio"],
         f"{numero('nota_promedio')} IS NOT NULL", f"{numero('nota_promedio')} NOT BETWEEN 0 AND 20"),
        (P13, "nota_en_cero", "Nota promedio igual a 0 (posible valor sin dato)", ["nota_promedio"],
         f"{numero('nota_promedio')} IS NOT NULL", f"{numero('nota_promedio')} = 0"),
        (P13, "creditos_negativos", "Créditos aprobados negativos", ["creditos_aprobados"],
         f"{numero('creditos_aprobados')} IS NOT NULL", f"{numero('creditos_aprobados')} < 0"),
        *reglas_edad(16, 90),
    ],
    "tuni_docente": [
        regla_periodo("periodo_estandar", semestral=True),
        regla_fechas_invertidas("fecha_inicio_periodo", "fecha_fin_periodo", "periodo_con_fechas_invertidas"),
        regla_fechas_invertidas("fecha_calificacion_inicio", "fecha_calificacion_fin",
                                "calificacion_con_fechas_invertidas"),
        regla_fecha_futura("fecha_expedicion_diploma"),
        (P14, "diploma_muy_antiguo", "Diploma expedido antes de 1950", ["fecha_expedicion_diploma"],
         f"{fecha('fecha_expedicion_diploma')} IS NOT NULL", f"year({fecha('fecha_expedicion_diploma')}) < 1950"),
        *reglas_edad(20, 95),
    ],
    "tuni_oferta_universitaria": [
        (P13, "coordenadas_fuera_de_peru", "Latitud o longitud fuera del territorio peruano",
         ["local_latitud_ubicacion", "local_longitud_ubicacion"],
         f"{numero('local_latitud_ubicacion')} IS NOT NULL AND {numero('local_longitud_ubicacion')} IS NOT NULL",
         (f"{numero('local_latitud_ubicacion')} NOT BETWEEN -18.5 AND 0.1 "
          f"OR {numero('local_longitud_ubicacion')} NOT BETWEEN -81.5 AND -68.5")),
        regla_fecha_futura("entidad_fecha_resolucion_entidad"),
    ],
}


def prueba_coherencia(tabla):
    """Evalúa todas las reglas de la tabla en una sola lectura."""
    reglas = [r for r in COHERENCIA.get(tabla, []) if existen(tabla, r[3])]
    if not reglas:
        return
    expresiones = []
    for i, (_, _, _, _, evaluable, problema) in enumerate(reglas):
        expresiones += [F.count(F.when(F.expr(f"({evaluable})"), 1)).alias(f"e{i}"),
                        F.count(F.when(F.expr(f"({evaluable}) AND ({problema})"), 1)).alias(f"p{i}")]
    r = DFS[tabla].agg(*expresiones).first()
    for i, (prueba, control, descripcion, columnas, _, _) in enumerate(reglas):
        registrar(tabla, prueba, control, descripcion, columnas, r[f"e{i}"], r[f"p{i}"])


iniciar(P13, P14)
for t in TABLAS:
    inicio = datetime.now()
    prueba_coherencia(t)
    cronometro(t, inicio)
mostrar(P13, P14)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Diccionario de los resultados
# 
# Significado de cada columna de las tablas del esquema `perfilado`. Las tablas tienen siempre `tabla` (tabla de Bronce analizada) y `_perfilado_en` (fecha y hora de la corrida), que no se repiten abajo. Los porcentajes van de 0 a 100 y se redondean a dos decimales. El mismo contenido se guarda en `perfilado.perfil_diccionario` y como descripción de cada columna.
# 
# ### `perfil_columnas`
# Una fila por tabla y columna de Bronce. Se calcula sobre todas las filas.
# 
# | Columna | Significado |
# |---|---|
# | `columna` | Columna analizada; las que empiezan con `_` son columnas técnicas de la ingesta |
# | `filas` | Total de filas de la tabla |
# | `nulos` | Filas con la columna nula |
# | `vacios` | Filas con cadena vacía o solo espacios |
# | `sin_dato` | Filas con un texto que significa "sin dato" (null, n/a, s/d, -, desconocido, no aplica y similares) |
# | `pct_faltante` | Porcentaje de filas sin dato útil: (nulos + vacios + sin_dato) / filas × 100 |
# | `distintos_aprox` | Cantidad aproximada de valores distintos (margen de error cercano al 5 %). Con 50 o menos, la columna se trata como categórica |
# | `long_min` | Longitud mínima del valor, en caracteres |
# | `long_max` | Longitud máxima del valor, en caracteres |
# | `es_identificador` | Verdadero si el nombre indica un identificador de persona (guid, identificador, persona, documento); sus valores no aparecen en ningún resultado |
# | `es_sensible` | Verdadero si el nombre indica un dato de discapacidad |
# 
# ### `perfil_periodos`
# Una fila por tabla y periodo cargado (`_periodo`).
# 
# | Columna | Significado |
# |---|---|
# | `periodo` | Valor de `_periodo` |
# | `tipo_periodo` | anual (2025), semestral (2025-I, 2025-II) u otro |
# | `filas` | Filas del periodo |
# | `filas_periodo_anterior` | Filas del periodo anterior de la misma tabla; vacío en el primero |
# | `variacion_pct` | Cambio de volumen frente al periodo anterior: (filas - filas_periodo_anterior) / filas_periodo_anterior × 100 |
# | `columnas_con_datos` | Columnas de datos con al menos un valor en el periodo |
# | `columnas_vacias` | Columnas de datos sin ningún valor en el periodo |
# | `lista_columnas_vacias` | Nombres de las columnas vacías, separados por comas |
# | `columnas_que_aparecen` | Columnas con datos en este periodo que estaban vacías en el anterior |
# | `columnas_que_dejan` | Columnas vacías en este periodo que tenían datos en el anterior |
# | `filas_log` | Filas que registró `tuni_log_archivos` en la última carga correcta del periodo |
# | `dif_con_log` | filas - filas_log; lo esperado es 0 |
# | `run_ids` | Cantidad de `_run_id` distintos en el periodo; lo esperado es 1 |
# | `fechas_corte` | Cantidad de `_fecha_corte` distintas en el periodo; lo esperado es 1 |
# | `filas_tecnicas_incompletas` | Filas con alguna columna técnica vacía (`_categoria`, `_periodo`, `_id_archivo`, `_run_id`, `_cargado_en`, `_fecha_corte`); lo esperado es 0 |
# 
# ### `perfil_dominios`
# Una fila por valor de cada columna categórica que no identifica personas (hasta 200 valores por columna, los más frecuentes).
# 
# | Columna | Significado |
# |---|---|
# | `columna` | Columna categórica: 50 valores distintos o menos según `perfil_columnas` |
# | `valor` | Valor tal como está en Bronce, sin limpiar; vacío representa los nulos |
# | `frecuencia` | Filas de la tabla con ese valor |
# | `pct` | Porcentaje de filas de la tabla con ese valor: frecuencia / filas totales de la tabla × 100. Los porcentajes de una columna suman 100 salvo que se haya cortado en 200 valores |
# 
# ### `perfil_formatos`
# Una fila por tabla y columna con datos. Los porcentajes `pct_` se calculan sobre una muestra aleatoria de hasta 500 000 filas por tabla (semilla fija) y sobre los valores válidos de esa muestra; las fechas y los números (`formatos_fecha`, `pct_fecha`, mínimos, máximos y conteos) se miden en la tabla completa.
# 
# | Columna | Significado |
# |---|---|
# | `columna` | Columna analizada (solo columnas de datos que no están vacías al 100 %) |
# | `filas_muestra` | Filas de la muestra analizada |
# | `validos` | Valores de la muestra que no son nulos, vacíos ni "sin dato"; es la base de los porcentajes |
# | `pct_codigos_sin_dato` | Valores -1, 99, 999 o 9999, que suelen usarse como "sin dato" |
# | `pct_ceros` | Valores exactamente iguales a 0 |
# | `pct_fecha_relleno` | Fechas de relleno: 1900-01-01, 1899-12-31, 0001-01-01, 9999-12-31, 01/01/1900 |
# | `pct_entero` | Valores con forma de número entero |
# | `pct_decimal_punto` | Valores con forma de decimal con punto (12.5) |
# | `pct_decimal_coma` | Valores con forma de decimal con coma (12,5) |
# | `pct_ceros_izquierda` | Enteros que empiezan con 0 (0123): indican un código que no debe convertirse a número |
# | `pct_indicador` | Valores de tipo sí/no: si, no, s, n, 1, 0, true, false y similares |
# | `pct_guid` | Valores con formato GUID estándar (8-4-4-4-12 caracteres hexadecimales, sin llaves) |
# | `formatos_fecha` | Formatos de fecha encontrados y su porcentaje (solo los que superan el 1 %); solo en columnas con forma de fecha |
# | `pct_fecha` | Porcentaje de valores válidos que se convierten a fecha con alguno de los formatos |
# | `fecha_min` | Fecha más antigua encontrada |
# | `fecha_max` | Fecha más reciente encontrada |
# | `fechas_futuras` | Fechas posteriores al día en que se corrió el perfilado |
# | `fechas_antes_minimo` | Fechas anteriores al 1900-01-01 |
# | `num_min` | Valor mínimo (solo columnas numéricas sin ceros a la izquierda; la coma se lee como decimal) |
# | `num_max` | Valor máximo |
# | `num_negativos` | Cantidad de valores negativos |
# | `num_ceros` | Cantidad de valores iguales a 0 |
# | `pct_espacios_borde` | Valores con espacios al inicio o al final |
# | `pct_espacios_dobles` | Valores con dos o más espacios seguidos |
# | `pct_mayusculas` | Valores escritos completamente en mayúsculas |
# | `pct_minusculas` | Valores escritos completamente en minúsculas |
# | `pct_caracteres_raros` | Valores con signos de codificación rota (�, Ã©, â€) |
# | `pct_no_imprimibles` | Valores con caracteres de control no imprimibles |
# | `pct_saltos_linea` | Valores con saltos de línea |
# | `pct_comillas` | Valores con comillas simples, dobles o acento grave |
# | `pct_con_tildes` | Valores con tildes o ñ |
# | `tipo_sugerido` | Tipo propuesto para Plata, cuando al menos el 98 % de los valores válidos lo cumple: guid, indicador, entero, codigo_texto (entero con ceros a la izquierda), decimal o fecha. mixta: entre 50 % y 98 % numérico o fecha. texto: el resto. vacia: sin valores válidos |
# 
# ### `perfil_variantes`
# Una fila por grupo de valores de una columna categórica que son el mismo texto escrito de distinta forma.
# 
# | Columna | Significado |
# |---|---|
# | `columna` | Columna categórica analizada |
# | `valor_normalizado` | Valor en minúsculas, sin tildes y con los espacios colapsados; es lo que agrupa las escrituras |
# | `variantes` | Cantidad de escrituras distintas que comparten el valor normalizado |
# | `filas` | Filas de la tabla sumando todas las escrituras |
# | `escrituras` | Hasta 6 escrituras, la más frecuente primero, separadas por ` \| ` |
# 
# ### `perfil_pruebas`
# Una fila por control de las pruebas 9 a 14 en cada tabla. Es el resumen principal de la calidad de Bronce.
# 
# | Columna | Significado |
# |---|---|
# | `prueba` | Número y nombre de la prueba: 9. Duplicados, 10. Persona, 11. Códigos, 12. Integridad, 13. Coherencia, 14. Temporal |
# | `control` | Nombre corto del control, único dentro de la tabla |
# | `descripcion` | Qué se considera un problema en ese control |
# | `columnas` | Columnas que intervienen en el control |
# | `evaluados` | Elementos a los que se pudo aplicar el control: filas en la mayoría; códigos o personas distintas en los controles de varios nombres, varios códigos o varios atributos. Se excluyen los que no tienen los datos necesarios |
# | `con_problema` | Elementos evaluados que no cumplen el control |
# | `pct` | Porcentaje con problema: con_problema / evaluados × 100 |
# | `detalle` | Información adicional del control; por ejemplo, grupos de filas repetidas, distribución de largos o filas afectadas |
# 
# ### `perfil_codigos`
# Detalle de la prueba 11: códigos con más de un nombre y nombres con más de un código (hasta 200 por control, los de más filas primero).
# 
# | Columna | Significado |
# |---|---|
# | `relacion` | Par código-nombre revisado: universidad, programa, grupo_3 (grupo INEI) o local_ubigeo |
# | `control` | El mismo nombre de control que en `perfil_pruebas` |
# | `contexto` | Valores que acotan la comparación, separados por `\|`; por ejemplo, el código de universidad, porque un código de programa solo es único dentro de su universidad. Vacío si no aplica |
# | `valor` | Código (o nombre) que tiene más de un nombre (o código) |
# | `distintos` | Cantidad de nombres (o códigos) distintos asociados a ese valor |
# | `valores` | Hasta 5 de esos nombres (o códigos), en orden alfabético, separados por ` \| ` |
# | `filas` | Filas de la tabla con ese valor |
# 
# ### `perfil_huerfanos`
# Detalle de la prueba 12: claves de universidad, programa o local que aparecen en una base de eventos pero no en la oferta vigente (hasta 200 por control, las de más filas primero).
# 
# | Columna | Significado |
# |---|---|
# | `referencia` | Entidad buscada en la oferta: universidad, programa o local |
# | `columnas` | Columnas que forman la clave |
# | `clave` | Valor de la clave que no existe en la oferta, con sus partes separadas por `\|` |
# | `filas` | Filas de la tabla con esa clave |
# | `periodo_desde` | Primer periodo en que aparece la clave |
# | `periodo_hasta` | Último periodo en que aparece la clave; si es antiguo, lo más probable es que el programa o local haya cerrado |


# CELL ********************

# Diccionario de los resultados: una descripción por columna de cada tabla del esquema perfilado.
# La celda de guardado lo escribe como perfilado.perfil_diccionario y como comentario de cada columna.
COMUNES = {
    "tabla": "Tabla de Bronce analizada (esquema dbo)",
    "_perfilado_en": "Fecha y hora de la corrida del perfilado que generó la fila",
}

DICCIONARIO = {
    "perfil_columnas": {
        "tabla": COMUNES["tabla"],
        "columna": "Columna analizada; las que empiezan con _ son columnas técnicas de la ingesta",
        "filas": "Total de filas de la tabla",
        "nulos": "Filas con la columna nula",
        "vacios": "Filas con cadena vacía o solo espacios",
        "sin_dato": (
            "Filas con un texto que significa \"sin dato\" (null, n/a, s/d, -, desconocido, no aplica y similares)"
        ),
        "pct_faltante": "Porcentaje de filas sin dato útil: (nulos + vacios + sin_dato) / filas × 100",
        "distintos_aprox": (
            "Cantidad aproximada de valores distintos (margen de error cercano al 5 %). Con 50 o menos, la "
            "columna se trata como categórica"
        ),
        "long_min": "Longitud mínima del valor, en caracteres",
        "long_max": "Longitud máxima del valor, en caracteres",
        "es_identificador": (
            "Verdadero si el nombre indica un identificador de persona (guid, identificador, persona, documento);"
            " sus valores no aparecen en ningún resultado"
        ),
        "es_sensible": "Verdadero si el nombre indica un dato de discapacidad",
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_periodos": {
        "tabla": COMUNES["tabla"],
        "periodo": "Valor de _periodo",
        "tipo_periodo": "anual (2025), semestral (2025-I, 2025-II) u otro",
        "filas": "Filas del periodo",
        "filas_periodo_anterior": "Filas del periodo anterior de la misma tabla; vacío en el primero",
        "variacion_pct": (
            "Cambio de volumen frente al periodo anterior: (filas - filas_periodo_anterior) / "
            "filas_periodo_anterior × 100"
        ),
        "columnas_con_datos": "Columnas de datos con al menos un valor en el periodo",
        "columnas_vacias": "Columnas de datos sin ningún valor en el periodo",
        "lista_columnas_vacias": "Nombres de las columnas vacías, separados por comas",
        "columnas_que_aparecen": "Columnas con datos en este periodo que estaban vacías en el anterior",
        "columnas_que_dejan": "Columnas vacías en este periodo que tenían datos en el anterior",
        "filas_log": "Filas que registró tuni_log_archivos en la última carga correcta del periodo",
        "dif_con_log": "filas - filas_log; lo esperado es 0",
        "run_ids": "Cantidad de _run_id distintos en el periodo; lo esperado es 1",
        "fechas_corte": "Cantidad de _fecha_corte distintas en el periodo; lo esperado es 1",
        "filas_tecnicas_incompletas": (
            "Filas con alguna columna técnica vacía (_categoria, _periodo, _id_archivo, _run_id, _cargado_en, "
            "_fecha_corte); lo esperado es 0"
        ),
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_dominios": {
        "tabla": COMUNES["tabla"],
        "columna": "Columna categórica: 50 valores distintos o menos según perfil_columnas",
        "valor": "Valor tal como está en Bronce, sin limpiar; vacío representa los nulos",
        "frecuencia": "Filas de la tabla con ese valor",
        "pct": (
            "Porcentaje de filas de la tabla con ese valor: frecuencia / filas totales de la tabla × 100. Los "
            "porcentajes de una columna suman 100 salvo que se haya cortado en 200 valores"
        ),
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_formatos": {
        "tabla": COMUNES["tabla"],
        "columna": "Columna analizada (solo columnas de datos que no están vacías al 100 %)",
        "filas_muestra": "Filas de la muestra analizada",
        "validos": "Valores de la muestra que no son nulos, vacíos ni \"sin dato\"; es la base de los porcentajes",
        "pct_codigos_sin_dato": "Valores -1, 99, 999 o 9999, que suelen usarse como \"sin dato\"",
        "pct_ceros": "Valores exactamente iguales a 0",
        "pct_fecha_relleno": "Fechas de relleno: 1900-01-01, 1899-12-31, 0001-01-01, 9999-12-31, 01/01/1900",
        "pct_entero": "Valores con forma de número entero",
        "pct_decimal_punto": "Valores con forma de decimal con punto (12.5)",
        "pct_decimal_coma": "Valores con forma de decimal con coma (12,5)",
        "pct_ceros_izquierda": "Enteros que empiezan con 0 (0123): indican un código que no debe convertirse a número",
        "pct_indicador": "Valores de tipo sí/no: si, no, s, n, 1, 0, true, false y similares",
        "pct_guid": "Valores con formato GUID estándar (8-4-4-4-12 caracteres hexadecimales, sin llaves)",
        "formatos_fecha": (
            "Formatos de fecha encontrados y su porcentaje (solo los que superan el 1 %); solo en columnas con "
            "forma de fecha"
        ),
        "pct_fecha": "Porcentaje de valores válidos que se convierten a fecha con alguno de los formatos",
        "fecha_min": "Fecha más antigua encontrada",
        "fecha_max": "Fecha más reciente encontrada",
        "fechas_futuras": "Fechas posteriores al día en que se corrió el perfilado",
        "fechas_antes_minimo": "Fechas anteriores al 1900-01-01",
        "num_min": "Valor mínimo (solo columnas numéricas sin ceros a la izquierda; la coma se lee como decimal)",
        "num_max": "Valor máximo",
        "num_negativos": "Cantidad de valores negativos",
        "num_ceros": "Cantidad de valores iguales a 0",
        "pct_espacios_borde": "Valores con espacios al inicio o al final",
        "pct_espacios_dobles": "Valores con dos o más espacios seguidos",
        "pct_mayusculas": "Valores escritos completamente en mayúsculas",
        "pct_minusculas": "Valores escritos completamente en minúsculas",
        "pct_caracteres_raros": "Valores con signos de codificación rota (�, Ã©, â€)",
        "pct_no_imprimibles": "Valores con caracteres de control no imprimibles",
        "pct_saltos_linea": "Valores con saltos de línea",
        "pct_comillas": "Valores con comillas simples, dobles o acento grave",
        "pct_con_tildes": "Valores con tildes o ñ",
        "tipo_sugerido": (
            "Tipo propuesto para Plata, cuando al menos el 98 % de los valores válidos lo cumple: guid, "
            "indicador, entero, codigo_texto (entero con ceros a la izquierda), decimal o fecha. mixta: entre 50 "
            "% y 98 % numérico o fecha. texto: el resto. vacia: sin valores válidos"
        ),
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_variantes": {
        "tabla": COMUNES["tabla"],
        "columna": "Columna categórica analizada",
        "valor_normalizado": (
            "Valor en minúsculas, sin tildes y con los espacios colapsados; es lo que agrupa las escrituras"
        ),
        "variantes": "Cantidad de escrituras distintas que comparten el valor normalizado",
        "filas": "Filas de la tabla sumando todas las escrituras",
        "escrituras": "Hasta 6 escrituras, la más frecuente primero, separadas por  | ",
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_pruebas": {
        "tabla": COMUNES["tabla"],
        "prueba": (
            "Número y nombre de la prueba: 9. Duplicados, 10. Persona, 11. Códigos, 12. Integridad, 13. "
            "Coherencia, 14. Temporal"
        ),
        "control": "Nombre corto del control, único dentro de la tabla",
        "descripcion": "Qué se considera un problema en ese control",
        "columnas": "Columnas que intervienen en el control",
        "evaluados": (
            "Elementos a los que se pudo aplicar el control: filas en la mayoría; códigos o personas distintas en"
            " los controles de varios nombres, varios códigos o varios atributos. Se excluyen los que no tienen "
            "los datos necesarios"
        ),
        "con_problema": "Elementos evaluados que no cumplen el control",
        "pct": "Porcentaje con problema: con_problema / evaluados × 100",
        "detalle": (
            "Información adicional del control; por ejemplo, grupos de filas repetidas, distribución de largos o "
            "filas afectadas"
        ),
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_codigos": {
        "tabla": COMUNES["tabla"],
        "relacion": "Par código-nombre revisado: universidad, programa, grupo_3 (grupo INEI) o local_ubigeo",
        "control": "El mismo nombre de control que en perfil_pruebas",
        "contexto": (
            "Valores que acotan la comparación, separados por |; por ejemplo, el código de universidad, porque un"
            " código de programa solo es único dentro de su universidad. Vacío si no aplica"
        ),
        "valor": "Código (o nombre) que tiene más de un nombre (o código)",
        "distintos": "Cantidad de nombres (o códigos) distintos asociados a ese valor",
        "valores": "Hasta 5 de esos nombres (o códigos), en orden alfabético, separados por  | ",
        "filas": "Filas de la tabla con ese valor",
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_huerfanos": {
        "tabla": COMUNES["tabla"],
        "referencia": "Entidad buscada en la oferta: universidad, programa o local",
        "columnas": "Columnas que forman la clave",
        "clave": "Valor de la clave que no existe en la oferta, con sus partes separadas por |",
        "filas": "Filas de la tabla con esa clave",
        "periodo_desde": "Primer periodo en que aparece la clave",
        "periodo_hasta": (
            "Último periodo en que aparece la clave; si es antiguo, lo más probable es que el programa o local "
            "haya cerrado"
        ),
        "_perfilado_en": COMUNES["_perfilado_en"],
    },
    "perfil_diccionario": {
        "tabla": "Tabla de resultados del esquema perfilado",
        "columna": "Columna de esa tabla",
        "descripcion": "Significado de la columna y cómo se calcula",
    },
}

perfil_diccionario = spark.createDataFrame(
    [(tabla, columna, texto) for tabla, columnas in DICCIONARIO.items() for columna, texto in columnas.items()],
    "tabla string, columna string, descripcion string",
)
display(perfil_diccionario)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Guardado de los resultados como tablas Delta en el esquema perfilado de LH_Bronce (las tablas de datos siguen en dbo)
ESQUEMA_DESTINO = "perfilado"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {ESQUEMA_DESTINO}")

filas_pruebas = [f for filas in RESULTADOS_PRUEBAS.values() for f in filas]
perfil_pruebas = spark.createDataFrame(filas_pruebas, ESQUEMA_PRUEBAS)

# tabla de destino -> variable del notebook que tiene el resultado
RESULTADOS = {
    "perfil_columnas": "perfil_cols",
    "perfil_periodos": "perfil_per",
    "perfil_dominios": "perfil_dom",
    "perfil_formatos": "perfil_fmt",
    "perfil_variantes": "perfil_var",
    "perfil_pruebas": "perfil_pruebas",
    "perfil_codigos": "perfil_codigos",
    "perfil_huerfanos": "perfil_huerfanos",
    "perfil_diccionario": "perfil_diccionario",
}


def con_descripciones(df, tabla):
    """Agrega a cada columna su descripción del diccionario; Delta la guarda como comentario de la columna."""
    descripciones = DICCIONARIO.get(tabla, {})
    return df.select([
        F.col(c).alias(c, metadata={"comment": descripciones[c]}) if c in descripciones else F.col(c)
        for c in df.columns
    ])


momento = datetime.now()
for tabla, variable in RESULTADOS.items():
    df = globals().get(variable)
    if df is None:
        print(f"{ESQUEMA_DESTINO}.{tabla}: se omite, falta correr la celda que calcula {variable}")
        continue
    if tabla != "perfil_diccionario":
        df = df.withColumn("_perfilado_en", F.lit(momento).cast("timestamp"))
    (con_descripciones(df, tabla)
       .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(f"{ESQUEMA_DESTINO}.{tabla}"))
    print(f"{ESQUEMA_DESTINO}.{tabla}: {spark.table(f'{ESQUEMA_DESTINO}.{tabla}').count()} filas")

sin_descripcion = [f"{t}.{c}" for t in RESULTADOS if spark.catalog.tableExists(f"{ESQUEMA_DESTINO}.{t}")
                   for c in spark.table(f"{ESQUEMA_DESTINO}.{t}").columns if c not in DICCIONARIO.get(t, {})]
print("Columnas sin descripción:", ", ".join(sin_descripcion) or "ninguna")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
