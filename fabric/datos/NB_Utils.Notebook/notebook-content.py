# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# # NB_Utils
# 
# Funciones compartidas de la capa Plata: limpieza de texto y códigos, tipado, reglas de calidad, cuarentena, carga,
# mantenimiento de tablas y log.
# 
# - **Uso:** `%run NB_Utils` al inicio de NB_Plata. Todas las constantes y funciones quedan disponibles en ese notebook.
# - **Regla:** este notebook solo define constantes y funciones. No lee tablas ni ejecuta nada al cargarse, para que
#   GitHub Actions pueda importarlo y probarlo (`tests/test_nb_utils.py`).
# - **Convención:** las funciones de columna reciben el nombre de la columna y devuelven una expresión (`Column`); las
#   funciones de tabla reciben un DataFrame y devuelven otro.

# CELL ********************

# Constantes
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

# Textos que significan "sin dato" (se comparan en mayúsculas y sin espacios en los extremos).
VALORES_SIN_DATO = ["", "-", "--", "?", "NULL", "NONE", "N/A", "NA", "S/D", "SIN DATO", "SIN INFORMACIÓN",
                    "NO INFORMADO", "NO APLICA", "NO PRECISA LOCAL"]

# Formatos de fecha encontrados en el perfilado. Se prueban en este orden.
FORMATOS_FECHA = ["yyyy-MM-dd", "dd/MM/yyyy"]

# Códigos que deben tener un largo fijo (se completan con ceros a la izquierda). Se aplica por prefijo del nombre,
# así "codigo_grupo_3" también cubre "codigo_grupo_3_primera_opcion".
LARGO_CODIGO = {"codigo_ubigeo_inei_local": 6, "codigo_grupo_3": 3}

# Textos que significan sí y no en las columnas de tipo indicador.
VALORES_VERDADERO = ["SI", "SÍ", "S", "1", "TRUE"]
VALORES_FALSO = ["NO", "N", "0", "FALSE"]


def configurar_sesion(spark):
    """Un valor que no se puede convertir queda en nulo en lugar de detener la carga."""
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Texto y códigos


def limpiar_texto(columna):
    """Quita espacios sobrantes y convierte los textos "sin dato" en nulo."""
    texto = F.regexp_replace(F.trim(F.col(columna)), r"\s+", " ")
    return F.when(F.upper(texto).isin(VALORES_SIN_DATO), None).otherwise(texto)


def limpiar_guid(columna):
    """Identificador de persona sin llaves y en minúsculas: {ABC-123} -> abc-123."""
    return F.lower(F.regexp_replace(limpiar_texto(columna), r"[{}]", ""))


def normalizar_codigo(columna, largo=None):
    """Código en mayúsculas, sin guion bajo final y, si se indica, completado con ceros hasta el largo."""
    codigo = F.regexp_replace(F.upper(limpiar_texto(columna)), r"_+$", "")
    if largo:
        codigo = F.when(codigo.rlike(r"^[0-9]+$"), F.lpad(codigo, largo, "0")).otherwise(codigo)
    return codigo


def normalizar_sexo(columna):
    """Femenino o F -> F; Masculino o M -> M; cualquier otro valor -> nulo."""
    inicial = F.upper(F.substring(limpiar_texto(columna), 1, 1))
    return F.when(inicial.isin("F", "M"), inicial)


def largo_de_codigo(columna):
    """Largo fijo que corresponde a la columna según LARGO_CODIGO, o None."""
    for prefijo, largo in LARGO_CODIGO.items():
        if columna.startswith(prefijo):
            return largo
    return None

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Tipado


def a_numero(columna):
    """Texto a número decimal; acepta coma o punto como separador decimal (5,00 y 48.000)."""
    return F.regexp_replace(limpiar_texto(columna), ",", ".").cast("double")


def a_entero(columna):
    return a_numero(columna).cast("int")


def a_decimal(columna):
    return a_numero(columna)


def a_fecha(columna):
    """Texto a fecha. Se toman los primeros 10 caracteres para ignorar la hora (2024-03-15 00:00:00.0000000)."""
    texto = F.substring(limpiar_texto(columna), 1, 10)
    return F.coalesce(*[F.to_date(texto, formato) for formato in FORMATOS_FECHA])


def a_booleano(columna):
    """SI/NO (y variantes) a verdadero o falso; cualquier otro valor -> nulo."""
    valor = F.upper(limpiar_texto(columna))
    return F.when(valor.isin(VALORES_VERDADERO), True).when(valor.isin(VALORES_FALSO), False)


CONVERSIONES = {"enteros": a_entero, "decimales": a_decimal, "fechas": a_fecha, "booleanos": a_booleano}


def aplicar_tipos(df, config):
    """Convierte las columnas listadas en config["enteros"], ["decimales"], ["fechas"] y ["booleanos"]."""
    tipo_de = {c: grupo for grupo in CONVERSIONES for c in config.get(grupo, [])}
    faltan = [c for c in tipo_de if c not in df.columns]
    if faltan:
        raise ValueError(f"Columnas de la configuración que no existen en la tabla: {faltan}")
    return df.select([
        CONVERSIONES[tipo_de[c]](c).alias(c) if c in tipo_de else F.col(c)
        for c in df.columns
    ])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Estandarización de la tabla


def renombrar(df, mapa):
    """Renombra columnas con un diccionario {nombre_actual: nombre_nuevo}."""
    for actual, nuevo in mapa.items():
        df = df.withColumnRenamed(actual, nuevo)
    return df


def expresion_estandar(columna):
    """Limpieza que le corresponde a una columna según su nombre."""
    if columna.startswith("_"):
        return F.col(columna)                      # columnas técnicas de la ingesta: sin cambios
    if columna == "guid_persona":
        return limpiar_guid(columna)
    if columna == "sexo":
        return normalizar_sexo(columna)
    if columna.startswith("codigo"):
        return normalizar_codigo(columna, largo_de_codigo(columna))
    return limpiar_texto(columna)


def estandarizar(df):
    """Aplica la limpieza común a todas las columnas en un solo select."""
    return df.select([expresion_estandar(c).alias(c) for c in df.columns])


def agregar_periodo(df):
    """Año y semestre del periodo de carga: 2024 -> (2024, nulo); 2024-II -> (2024, 2)."""
    return (df.withColumn("anio_periodo", F.substring("_periodo", 1, 4).cast("int"))
              .withColumn("semestre_periodo",
                          F.when(F.col("_periodo").endswith("-II"), 2)
                           .when(F.col("_periodo").endswith("-I"), 1)))


def agregar_columnas(df, expresiones):
    """Columnas calculadas con expresiones SQL: {"edad_en_periodo": "anio_periodo - anio_nacimiento"}."""
    for nombre, expresion in expresiones.items():
        df = df.withColumn(nombre, F.expr(expresion))
    return df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Reglas de calidad


def contar_filas(df, reglas):
    """Cuántas filas cumplen cada condición, en una sola pasada. reglas: [(nombre, condición SQL)]."""
    if not reglas:
        return {}
    fila = df.agg(*[F.sum(F.when(F.expr(cond), 1).otherwise(0)).alias(nombre) for nombre, cond in reglas]).first()
    return {k: int(v or 0) for k, v in fila.asDict().items()}


def texto_alertas(df, reglas):
    """Alertas que ya tenía la fila más los nombres de las reglas que cumple, separados por "; ". Sin alertas -> nulo."""
    actual = F.col("_alertas") if "_alertas" in df.columns else F.lit(None).cast("string")
    texto = F.concat_ws("; ", actual, *[F.when(F.expr(cond), F.lit(nombre)) for nombre, cond in reglas])
    return F.when(texto != "", texto)


def anular_valores(df, reglas):
    """Deja en nulo los valores imposibles, marca la fila y cuenta cuántas filas afectó cada regla.

    reglas: lista de (nombre, columnas, condición SQL). Todas las condiciones se evalúan sobre los valores
    originales, así el orden de las reglas no cambia el resultado.
    La fila afectada lleva el nombre de la regla en _alertas y el valor anulado en _valores_originales (JSON), así la
    evidencia del error queda en Plata sin ensuciar las columnas de análisis.
    Devuelve (DataFrame, {nombre: filas afectadas}).
    """
    conteos = contar_filas(df, [(nombre, cond) for nombre, _, cond in reglas])
    condiciones = {}
    for _, columnas, cond in reglas:
        for c in columnas:
            condiciones.setdefault(c, []).append(F.expr(cond))
    anular = {}
    for c, lista in condiciones.items():
        alguna = lista[0]
        for otra in lista[1:]:
            alguna = alguna | otra
        anular[c] = alguna
    if anular:
        originales = F.to_json(F.struct(*[F.when(cond, F.col(c).cast("string")).alias(c) for c, cond in anular.items()]))
        originales = F.when(originales != "{}", originales)
    else:
        originales = F.lit(None).cast("string")
    resultado = [F.when(anular[c], None).otherwise(F.col(c)).alias(c) if c in anular else F.col(c)
                 for c in df.columns if c not in ("_alertas", "_valores_originales")]
    resultado.append(texto_alertas(df, [(nombre, cond) for nombre, _, cond in reglas]).alias("_alertas"))
    resultado.append(originales.alias("_valores_originales"))
    return df.select(resultado), conteos


def marcar_alertas(df, reglas):
    """Marca las filas con datos incoherentes sin cambiar ningún valor, porque no se sabe cuál de ellos está mal.

    reglas: {nombre: condición SQL}. Agrega el nombre a _alertas. Devuelve (DataFrame, {nombre: filas afectadas}).
    """
    if not reglas:
        return df, {}
    return df.withColumn("_alertas", texto_alertas(df, reglas.items())), contar_filas(df, list(reglas.items()))


def reglas_obligatorias(columnas):
    """Una regla de cuarentena por columna obligatoria: la fila sin ese dato no se puede usar."""
    return {f"falta_{c}": f"{c} IS NULL" for c in columnas}


def separar_cuarentena(df, reglas):
    """Separa las filas que incumplen alguna regla. reglas: {motivo: condición SQL de la fila inválida}.

    Devuelve (validos, rechazados); los rechazados llevan la columna _motivo con todas las reglas incumplidas.
    """
    motivos = [F.when(F.expr(cond), F.lit(motivo)) for motivo, cond in reglas.items()]
    marcado = df.withColumn("_motivo", F.concat_ws("; ", *motivos))
    validos = marcado.filter(F.col("_motivo") == "").drop("_motivo")
    rechazados = marcado.filter(F.col("_motivo") != "")
    return validos, rechazados


def quitar_duplicados(df, llave, preferir=None, agregar=None):
    """Conserva una fila por llave. Devuelve (unicos, duplicados).

    preferir: columnas o expresiones SQL que deciden qué fila se conserva; se queda la de mayor valor (por ejemplo,
    es_ingresante verdadero antes que falso) y los nulos van al final. Sin preferencia, se conserva cualquiera de las
    filas repetidas.
    agregar: {columna: "min" o "max"}: la fila conservada toma el mínimo o el máximo de su llave, para no perder, por
    ejemplo, el rango de fechas de las filas que se quitan.
    """
    orden = [F.expr(c).desc_nulls_last() for c in (preferir or [])] or [F.lit(1)]
    ventana = Window.partitionBy(*llave).orderBy(*orden)
    numerado = df.withColumn("_n", F.row_number().over(ventana))
    for c, funcion in (agregar or {}).items():
        numerado = numerado.withColumn(c, getattr(F, funcion)(c).over(Window.partitionBy(*llave)))
    unicos = numerado.filter(F.col("_n") == 1).drop("_n")
    duplicados = numerado.filter(F.col("_n") > 1).drop("_n")
    return unicos, duplicados


def quitar_copias_exactas(df):
    """Quita las filas idénticas en todas las columnas de datos. Devuelve (unicas, copias).

    Las columnas técnicas (empiezan con _) no se comparan porque cambian con cada carga; _periodo sí, para no borrar
    una fila por su copia en el archivo de otro periodo.
    """
    columnas = [c for c in df.columns if not c.startswith("_") or c == "_periodo"]
    return quitar_duplicados(df, columnas)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Carga, mantenimiento y log


def texto_sql(valor):
    """Escapa las comillas simples para usar el valor dentro de una condición SQL."""
    return str(valor).replace("'", "''")


def condicion_periodos(periodos, columna="_periodo"):
    """Condición SQL para reemplazar solo los periodos indicados: _periodo IN ('2024-I', '2024-II')."""
    lista = ", ".join(f"'{texto_sql(p)}'" for p in sorted(periodos))
    return f"{columna} IN ({lista})"


def periodos_a_procesar(spark, tabla_bronce, tabla_plata):
    """Periodos de Bronce que son nuevos o que se volvieron a cargar desde la última carga a Plata.

    Compara el _run_id de cada periodo en Bronce con el _run_id_bronce guardado en Plata.
    """
    bronce = spark.table(tabla_bronce).select("_periodo", "_run_id").distinct()
    if spark.catalog.tableExists(tabla_plata):
        plata = (spark.table(tabla_plata)
                 .select("_periodo", F.col("_run_id_bronce").alias("_run_id")).distinct())
        bronce = bronce.join(plata, ["_periodo", "_run_id"], "left_anti")
    return sorted(r["_periodo"] for r in bronce.select("_periodo").distinct().collect())


def agregar_auditoria(df, run_id):
    """Columnas de trazabilidad de Plata; se quitan las técnicas de Bronce que ya no aportan."""
    return (df.withColumnRenamed("_run_id", "_run_id_bronce")
              .drop("_categoria", "_id_archivo", "_cargado_en")
              .withColumn("_run_id_plata", F.lit(run_id))
              .withColumn("_procesado_en", F.current_timestamp()))


def escribir_tabla(df, tabla, condicion=None):
    """Crea la tabla la primera vez; después reemplaza solo las filas de la condición, o toda la tabla si no hay.

    En los dos casos es una sola transacción de Delta: si falla, queda la versión anterior.
    """
    if not df.sparkSession.catalog.tableExists(tabla):
        df.write.format("delta").saveAsTable(tabla)
    elif condicion:
        (df.write.format("delta").mode("overwrite")
           .option("replaceWhere", condicion).option("mergeSchema", "true").saveAsTable(tabla))
    else:
        (df.write.format("delta").mode("overwrite")
           .option("overwriteSchema", "true").saveAsTable(tabla))


def guardar_cuarentena(rechazados, tabla, periodos, run_id, destino="tuni_cuarentena"):
    """Guarda los rechazados de una tabla en la cuarentena común, con la fila completa como JSON.

    Reemplaza lo anterior de esa tabla y esos periodos, así una nueva corrida no duplica los rechazos.
    """
    datos = [c for c in rechazados.columns if c != "_motivo"]
    filas = rechazados.select(
        F.lit(tabla).alias("tabla"),
        F.col("_periodo"),
        F.col("_motivo"),
        F.to_json(F.struct(*datos)).alias("fila"),
        F.col("_run_id").alias("_run_id_bronce"),
        F.lit(run_id).alias("_run_id_plata"),
        F.current_timestamp().alias("_procesado_en"),
    )
    condicion = f"tabla = '{texto_sql(tabla)}' AND {condicion_periodos(periodos)}"
    escribir_tabla(filas, destino, condicion)


def mantener_tabla(spark, tabla, retencion_horas=168):
    """Compacta los archivos pequeños que dejan las cargas (OPTIMIZE) y borra los que ya no usa ninguna versión
    reciente (VACUUM). Con 168 horas se conservan siete días de versiones anteriores para consultar o restaurar."""
    spark.sql(f"OPTIMIZE {tabla}")
    spark.sql(f"VACUUM {tabla} RETAIN {retencion_horas} HOURS")


ESQUEMA_LOG_PLATA = StructType([
    StructField("run_id", StringType()),
    StructField("tabla", StringType()),
    StructField("modo", StringType()),
    StructField("periodos", StringType()),
    StructField("estado", StringType()),
    StructField("filas_bronce", LongType()),
    StructField("filas_plata", LongType()),
    StructField("copias_exactas", LongType()),
    StructField("duplicados", LongType()),
    StructField("cuarentena", LongType()),
    StructField("valores_anulados", LongType()),
    StructField("detalle_anulados", StringType()),
    StructField("filas_con_alertas", LongType()),
    StructField("detalle_alertas", StringType()),
    StructField("error", StringType()),
    StructField("inicio", TimestampType()),
    StructField("fin", TimestampType()),
    StructField("segundos", LongType()),
])


def registrar_log(spark, fila, destino="tuni_log_plata"):
    """Agrega una fila al log de Plata. fila: diccionario con las columnas de ESQUEMA_LOG_PLATA."""
    valores = tuple(fila.get(c) for c in ESQUEMA_LOG_PLATA.fieldNames())
    (spark.createDataFrame([valores], ESQUEMA_LOG_PLATA).write.format("delta").mode("append")
          .option("mergeSchema", "true").saveAsTable(destino))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
