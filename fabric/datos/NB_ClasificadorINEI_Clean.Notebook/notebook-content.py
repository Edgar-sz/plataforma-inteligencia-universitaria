# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "6d4f4964-0a87-48c2-9053-c8d833895fff",
# META       "default_lakehouse_name": "LH_Plata",
# META       "default_lakehouse_workspace_id": "790e1805-0bbc-4d8e-9ca6-7c019722d094",
# META       "known_lakehouses": [
# META         {
# META           "id": "6d4f4964-0a87-48c2-9053-c8d833895fff"
# META         },
# META         {
# META           "id": "d32e3610-03ed-40c7-840d-0aadd1161605"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # NB_ClasificadorINEI_Clean
# 
# Limpia las dos tablas del Clasificador Nacional de Programas del INEI que carga NB_ClasificadorINEI_Raw en Bronce y las deja en LH_Plata, listas para homologar campos y carreras en Oro.
# 
# ## Entradas y salidas
# | | Tablas |
# |---|---|
# | Lee (LH_Bronce) | `inei_clasificador_campos`, `inei_clasificador_programas` |
# | Escribe (LH_Plata) | Las mismas dos tablas, más las filas rechazadas en `tuni_cuarentena` y una fila por tabla en `tuni_log_plata` (las tablas comunes de Plata) |
# 
# ## Qué hace
# 1. Lee de Bronce solo las versiones nuevas o recargadas del clasificador (modo incremental) o todas (modo reproceso). La versión es el año del clasificador (`_periodo`): cada versión se reemplaza completa y las anteriores se conservan, porque los códigos de TUNI corresponden a una versión concreta.
# 2. Pone nombres cortos a las columnas y estandariza: texto sin espacios sobrantes y códigos en mayúsculas, completados con ceros a la izquierda (campo amplio 1 dígito, específico 2, detallado 3, programa 5).
# 3. Rellena hacia abajo el campo amplio, el específico y el detallado, que el Excel solo escribe en la primera fila de cada grupo (orden original: `_fila_excel`).
# 4. **Campos:** valida que cada código empiece con el de su nivel superior (el específico con el amplio y el detallado con el específico).
# 5. **Programas:**
#    - Descarta las filas de estructura: las que solo traen el campo, sin programa.
#    - Agrega el tipo de institución (Universidad, IEST, IESP, EEST, EESP, ESFA, IES, CETPRO) y el nivel de formación (auxiliar técnico, técnico, profesional técnico, profesional, maestría, doctorado, segunda especialidad), según la hoja de origen.
#    - Recalcula el código de campo y programa (detallado + programa) y el código con nivel (+ dígito del nivel). Si el Excel traía otro valor, se corrige: el valor publicado queda en `_valores_originales` y la fila se marca en `_alertas`.
#    - Verifica que el campo detallado exista en la tabla de campos de la misma versión.
# 6. Envía a cuarentena las filas sin datos obligatorios o con códigos de formato inválido.
# 7. Quita copias exactas y filas repetidas por la llave:
#    - campos: versión + campo detallado;
#    - programas: versión + tipo de institución + nivel + código de campo y programa (el mismo programa aparece en varias hojas, por ejemplo IES e IEST).
# 8. Escribe solo las versiones procesadas y mantiene la tabla (OPTIMIZE y VACUUM).
# 
# Las funciones comunes están en NB_Utils.
# 
# ## Ejecución
# - Manual: ejecutar todo. Desde el pipeline: después de NB_ClasificadorINEI_Raw.
# - Si una tabla falla, se registra en el log; al final el notebook falla si hubo errores y `fallar_con_errores = true`.

# PARAMETERS CELL ********************

# ============ PARÁMETROS (los valores de abajo son los predeterminados) ============
modo               = "incremental"  # incremental (solo versiones nuevas o recargadas en Bronce) | reproceso
fallar_con_errores = "true"         # true = el notebook falla al final si alguna tabla dio error

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

%run NB_Utils

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Configuración de la corrida
import json
import re
import unicodedata
import uuid
from datetime import datetime

from pyspark.sql import Window

configurar_sesion(spark)

RUN_ID = str(uuid.uuid4())
MODO = modo.strip().lower()
ORIGEN = "LH_Bronce.dbo"     # Bronce se lee por su nombre completo; Plata es el lakehouse predeterminado
if MODO not in ("incremental", "reproceso"):
    raise ValueError(f"modo debe ser 'incremental' o 'reproceso', no '{modo}'")

CAMPOS, PROGRAMAS = "inei_clasificador_campos", "inei_clasificador_programas"

# Nombres cortos para las columnas que vienen de las cabeceras del Excel
RENOMBRAR = {
    "campo_amplio_1er_digito_codigo": "codigo_campo_amplio",
    "campo_amplio_1er_digito_denominacion": "nombre_campo_amplio",
    "campo_especifico_2do_digito_codigo": "codigo_campo_especifico",
    "campo_especifico_2do_digito_denominacion": "nombre_campo_especifico",
    "campo_detallado_3er_digito_codigo": "codigo_campo_detallado",
    "campo_detallado_3er_digito_denominacion": "nombre_campo_detallado",
    "programas_carreras_codigo": "codigo_programa",
    "programas_carreras_denominacion": "nombre_programa",
    "codigo_de_campo_programa": "codigo_campo_programa",
    "codigo_de_campo_programa_nivel": "codigo_campo_programa_nivel",
}
# Largo fijo de cada código (se completa con ceros a la izquierda si el Excel perdió el cero inicial)
LARGO = {"codigo_campo_amplio": 1, "codigo_campo_especifico": 2, "codigo_campo_detallado": 3, "codigo_programa": 5}
# Columnas que el Excel escribe solo en la primera fila de cada grupo
RELLENAR_CAMPOS = ["codigo_campo_amplio", "nombre_campo_amplio", "codigo_campo_especifico", "nombre_campo_especifico"]
RELLENAR_PROGRAMAS = RELLENAR_CAMPOS + ["codigo_campo_detallado", "nombre_campo_detallado"]

# Nivel de formación según el inicio del nombre de la hoja (en este orden) y el dígito que le da el INEI
NIVELES = [
    ("segunda_especialid", "Segunda especialidad", "9"),
    ("doctorado", "Doctorado", "8"),
    ("maestria", "Maestría", "7"),
    ("profesional_tecnico", "Profesional técnico", "5"),
    ("profesional", "Profesional", "6"),
    ("auxiliar_tecnico", "Auxiliar técnico", "3"),
    ("tecnico", "Técnico", "4"),
]
# Tipo de institución según el final del nombre de la hoja
TIPOS = {"universidad": "Universidad", "iest": "IEST", "iesp": "IESP", "eest": "EEST", "eesp": "EESP",
         "esfa": "ESFA", "ies": "IES", "cetpro": "CETPRO"}

ORDEN_CAMPOS = ["anio_clasificador", "codigo_campo_amplio", "nombre_campo_amplio", "codigo_campo_especifico",
                "nombre_campo_especifico", "codigo_campo_detallado", "nombre_campo_detallado"]
ORDEN_PROGRAMAS = ORDEN_CAMPOS[:1] + ["tipo_institucion", "nivel_formacion"] + ORDEN_CAMPOS[1:] + [
    "codigo_programa", "nombre_programa", "codigo_campo_programa", "codigo_campo_programa_nivel"]

print(f"Run {RUN_ID} | modo={MODO}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Pasos de la limpieza


def clave_hoja(nombre):
    """Nombre de hoja comparable: sin tildes, minúsculas y un solo _ ('profesional técnico_IES' -> profesional_tecnico_ies)."""
    s = unicodedata.normalize("NFKD", nombre).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[\W_]+", "_", s).strip("_")


def nivel_y_tipo(hoja):
    """(nivel de formación, dígito del nivel, tipo de institución) de una hoja; None si no se reconoce."""
    clave = clave_hoja(hoja)
    nivel = next(((n, d) for prefijo, n, d in NIVELES if clave.startswith(prefijo)), (None, None))
    tipo = TIPOS.get(clave.rsplit("_", 1)[-1])
    return nivel[0], nivel[1], tipo


def versiones_a_procesar(origen, destino):
    if MODO == "incremental":
        return periodos_a_procesar(spark, origen, destino)
    return sorted(r["_periodo"] for r in spark.table(origen).select("_periodo").distinct().collect())


def preparar(df):
    """Nombres cortos, limpieza de texto y códigos con su largo fijo, y año del clasificador."""
    df = estandarizar(renombrar(df, RENOMBRAR))
    for c, largo in LARGO.items():
        if c in df.columns:
            df = df.withColumn(c, normalizar_codigo(c, largo))
    return df.withColumn("anio_clasificador", F.col("_periodo").cast("int"))


def rellenar(df, columnas, grupo):
    """Rellena hacia abajo, en el orden del Excel, los valores que solo vienen en la primera fila del grupo."""
    ventana = (Window.partitionBy(*grupo).orderBy("_fila_excel")
               .rowsBetween(Window.unboundedPreceding, Window.currentRow))
    for c in columnas:
        df = df.withColumn(c, F.last(c, ignorenulls=True).over(ventana))
    return df


def corregir_codigos(df, reglas):
    """Corrige códigos que no cuadran con su cálculo. reglas: [(nombre, columna, expresión SQL del valor correcto)].

    Reutiliza anular_valores: el valor publicado queda en _valores_originales y la regla en _alertas; después la
    celda toma el valor calculado. Si la celda venía vacía, toma el calculado sin alerta."""
    anular = [(nombre, [c], f"{c} IS NOT NULL AND {c} <> {calculo}") for nombre, c, calculo in reglas]
    df, conteos = anular_valores(df, anular)
    for _, c, calculo in reglas:
        df = df.withColumn(c, F.coalesce(F.col(c), F.expr(calculo)))
    return df, conteos


def cerrar(nombre, unicos, rechazados, versiones, orden):
    """Escribe las versiones procesadas, la cuarentena y el mantenimiento de la tabla."""
    salida = agregar_auditoria(unicos.drop("_fila_excel"), RUN_ID)
    tecnicas = [c for c in salida.columns if c.startswith("_")]
    escribir_tabla(salida.select(*orden, *tecnicas), nombre, condicion_periodos(versiones))
    guardar_cuarentena(rechazados, nombre, versiones, RUN_ID)
    mantener_tabla(spark, nombre)


def procesar_campos():
    origen = f"{ORIGEN}.{CAMPOS}"
    versiones = versiones_a_procesar(origen, CAMPOS)
    if not versiones:
        return {"estado": "SIN_CAMBIOS", "periodos": ""}
    base = spark.table(origen).filter(F.col("_periodo").isin(versiones)).drop("_hoja")
    df = rellenar(preparar(base), RELLENAR_CAMPOS, ["_periodo"]).cache()

    reglas = reglas_obligatorias(["codigo_campo_amplio", "codigo_campo_especifico", "codigo_campo_detallado",
                                  "nombre_campo_detallado"])
    reglas.update({
        "codigo_con_formato_invalido": "NOT (codigo_campo_amplio RLIKE '^[0-9]$' AND codigo_campo_especifico "
                                       "RLIKE '^[0-9]{2}$' AND codigo_campo_detallado RLIKE '^[0-9]{3}$')",
        "jerarquia_no_cuadra": "left(codigo_campo_especifico, 1) <> codigo_campo_amplio "
                               "OR left(codigo_campo_detallado, 2) <> codigo_campo_especifico",
    })
    unicas, copias = quitar_copias_exactas(df)
    validos, rechazados = separar_cuarentena(unicas, reglas)
    unicos, duplicados = quitar_duplicados(validos, ["_periodo", "codigo_campo_detallado"], ["-_fila_excel"])
    unicos = unicos.withColumn("_alertas", F.lit(None).cast("string")).withColumn(
        "_valores_originales", F.lit(None).cast("string"))
    cerrar(CAMPOS, unicos, rechazados, versiones, ORDEN_CAMPOS)

    conteos = {"estado": "OK", "periodos": ", ".join(versiones), "filas_bronce": df.count(),
               "copias_exactas": copias.count(), "cuarentena": rechazados.count(), "duplicados": duplicados.count(),
               "valores_anulados": 0, "filas_con_alertas": 0}
    conteos["filas_plata"] = (conteos["filas_bronce"] - conteos["copias_exactas"] - conteos["cuarentena"]
                              - conteos["duplicados"])
    df.unpersist()
    return conteos


def procesar_programas():
    origen = f"{ORIGEN}.{PROGRAMAS}"
    versiones = versiones_a_procesar(origen, PROGRAMAS)
    if not versiones:
        return {"estado": "SIN_CAMBIOS", "periodos": ""}
    bronce = spark.table(origen).filter(F.col("_periodo").isin(versiones))
    df = rellenar(preparar(bronce), RELLENAR_PROGRAMAS, ["_periodo", "_hoja"]).cache()
    filas_bronce = df.count()

    # Filas de estructura: el Excel lista cada campo aunque no tenga programas en ese nivel
    estructura = "codigo_programa IS NULL AND nombre_programa IS NULL"
    filas_estructura = df.filter(estructura).count()
    programas = df.filter(f"NOT ({estructura})")

    # Nivel de formación y tipo de institución según la hoja (hay pocas hojas: se arma un mapa pequeño)
    hojas = [r["_hoja"] for r in programas.select("_hoja").distinct().collect()]
    mapa = spark.createDataFrame([(h, *nivel_y_tipo(h)) for h in hojas],
                                 "_hoja string, nivel_formacion string, _digito_nivel string, tipo_institucion string")
    programas = programas.join(F.broadcast(mapa), "_hoja", "left")

    # Códigos compuestos: se recalculan y, si el Excel traía otro valor, se corrigen
    programas, corregidos = corregir_codigos(programas, [
        ("codigo_campo_programa_corregido", "codigo_campo_programa",
         "concat(codigo_campo_detallado, codigo_programa)"),
        ("codigo_nivel_corregido", "codigo_campo_programa_nivel",
         "concat(codigo_campo_detallado, codigo_programa, _digito_nivel)"),
    ])

    # El campo detallado debe existir en la tabla de campos de la misma versión (ya cargada en Plata)
    campos = (spark.table(CAMPOS).select("_periodo", "codigo_campo_detallado").distinct()
              .withColumn("_campo_existe", F.lit(True)))
    programas = programas.join(campos, ["_periodo", "codigo_campo_detallado"], "left")

    reglas = reglas_obligatorias(["codigo_campo_detallado", "codigo_programa", "nombre_programa",
                                  "nivel_formacion", "tipo_institucion"])
    reglas.update({
        "codigo_con_formato_invalido": "NOT (codigo_campo_detallado RLIKE '^[0-9]{3}$' "
                                       "AND codigo_programa RLIKE '^[0-9]{5}$')",
        "campo_detallado_no_existe": "_campo_existe IS NULL",
    })
    # Copias exactas: se comparan las columnas de datos (tipo de institución y nivel incluidos), no la hoja ni la fila
    unicas, copias = quitar_copias_exactas(programas)
    validos, rechazados = separar_cuarentena(unicas, reglas)
    llave = ["_periodo", "tipo_institucion", "nivel_formacion", "codigo_campo_programa"]
    unicos, duplicados = quitar_duplicados(validos, llave, ["-_fila_excel"])
    cerrar(PROGRAMAS, unicos.drop("_digito_nivel", "_campo_existe"),
           rechazados.drop("_digito_nivel", "_campo_existe"), versiones, ORDEN_PROGRAMAS)

    conteos = {"estado": "OK", "periodos": ", ".join(versiones), "filas_bronce": filas_bronce,
               "copias_exactas": copias.count(), "cuarentena": rechazados.count(), "duplicados": duplicados.count(),
               "valores_anulados": sum(corregidos.values()),
               "detalle_anulados": "; ".join(f"{k}: {v}" for k, v in corregidos.items() if v) or None,
               "filas_con_alertas": unicos.filter(F.col("_alertas").isNotNull()).count(),
               "detalle_alertas": f"filas_de_estructura_descartadas: {filas_estructura}"}
    conteos["filas_plata"] = (filas_bronce - filas_estructura - conteos["copias_exactas"] - conteos["cuarentena"]
                              - conteos["duplicados"])
    df.unpersist()
    return conteos

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ejecución: primero campos (programas se valida contra ellos) y luego programas
resultados = []
for nombre, proceso in ((CAMPOS, procesar_campos), (PROGRAMAS, procesar_programas)):
    inicio = datetime.now()
    try:
        fila = proceso()
    except Exception as e:  # noqa: BLE001  (se registra en el log y se decide al final si el notebook falla)
        fila = {"estado": "ERROR", "error": str(e)[:2000]}
    fin = datetime.now()
    fila.update({"run_id": RUN_ID, "tabla": nombre, "modo": MODO, "inicio": inicio, "fin": fin,
                 "segundos": int((fin - inicio).total_seconds())})
    registrar_log(spark, fila)
    resultados.append(fila)
    print(f"{nombre}: {fila['estado']} | {fila.get('filas_plata', '-')} filas en Plata | {fila['segundos']} s")
    if fila["estado"] == "ERROR":
        print("   error:", fila["error"][:300])

errores = [r["tabla"] for r in resultados if r["estado"] == "ERROR"]
resumen = {"run_id": RUN_ID, "modo": MODO, "tablas": len(resultados), "errores": errores}
if errores and fallar_con_errores.strip().lower() == "true":
    raise RuntimeError(f"Limpieza del clasificador con errores: {json.dumps(resumen, ensure_ascii=False)}")
notebookutils.notebook.exit(json.dumps(resumen, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
