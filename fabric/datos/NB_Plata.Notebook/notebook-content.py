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

# # NB_Plata
# 
# Limpia, tipa y valida las seis bases de Bronce y las deja en LH_Plata, listas para el modelo de Oro.
# 
# ## Entradas y salidas
# | | Tablas |
# |---|---|
# | Lee (LH_Bronce) | `tuni_matriculado`, `tuni_ingresante`, `tuni_postulante`, `tuni_egresado`, `tuni_docente`, `tuni_oferta_universitaria` |
# | Escribe (LH_Plata) | Las mismas seis tablas, más `tuni_cuarentena` (filas rechazadas de todas las bases) y `tuni_log_plata` (una fila por tabla procesada) |
# 
# ## Qué hace con cada tabla
# 1. Lee de Bronce solo los periodos nuevos o recargados (modo incremental) o todos (modo reproceso).
# 2. Descarta las columnas de discapacidad y renombra las que difieren entre bases.
# 3. Estandariza: texto sin espacios sobrantes, "sin dato" a nulo, identificador de persona sin llaves, sexo F/M,
#    códigos en mayúsculas y ubigeo con seis dígitos.
# 4. Convierte cada columna a su tipo (entero, decimal, fecha, booleano).
# 5. Anula los valores imposibles (edad fuera de rango, nota fuera de escala) y los cuenta: el valor queda nulo, la
#    fila se marca en `_alertas` y el valor original se guarda en `_valores_originales`. Los datos incoherentes
#    (edad que no cuadra con el año de nacimiento) solo se marcan.
# 6. Envía a cuarentena las filas sin los datos obligatorios.
# 7. Quita las copias exactas (si la tabla lo indica) y luego las filas repetidas por la llave de la tabla.
# 8. Escribe: reemplaza solo los periodos procesados; la oferta se reemplaza completa.
# 9. Mantiene la tabla: compacta los archivos pequeños (OPTIMIZE) y borra los de versiones con más de 7 días (VACUUM).
# 
# Las reglas de cada tabla salen del perfilado de Bronce (esquema `perfilado` de LH_Bronce). Las funciones están en
# NB_Utils.
# 
# ## Ejecución
# - Manual: ejecutar todo. Desde el pipeline: después de NB_Ingesta, con los mismos parámetros por nombre.
# - Si una tabla falla, se registra el error en el log y se sigue con las demás; al final el notebook falla si hubo
#   errores y `fallar_con_errores = true`.


# PARAMETERS CELL ********************

# ============ PARÁMETROS (los valores de abajo son los predeterminados) ============
tablas             = "TODAS"        # TODAS | tuni_matriculado,tuni_egresado,...
modo               = "incremental"  # incremental | reproceso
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

# Configuración de la corrida y de cada tabla
import json
import uuid
from datetime import datetime

configurar_sesion(spark)

RUN_ID = str(uuid.uuid4())
MODO = modo.strip().lower()
ORIGEN = "LH_Bronce.dbo"     # Bronce se lee por su nombre completo; Plata es el lakehouse predeterminado

# Columnas de discapacidad: no se usan en el observatorio, no pasan a Plata.
COLUMNAS_DISCAPACIDAD = [
    "cert_gravedad", "egresado_cert_gravedad", "gravedad", "discapacitado",
    "des_discapacidad_de_comunicacion", "des_discapacidad_de_conducta", "des_discapacidad_de_destreza",
    "des_discapacidad_de_disposicion", "des_discapacidad_de_locomocion", "des_discapacidad_de_situacion",
    "des_discapacidad_del_cuidado",
]

EDAD_FUERA_DE_RANGO = ("edad_fuera_de_rango", ["edad"], "edad < 13 OR edad > 90")
NACIMIENTO_FUERA_DE_RANGO = ("nacimiento_fuera_de_rango", ["anio_nacimiento"],
                             "anio_nacimiento < 1920 OR anio_nacimiento > anio_periodo - 13")
# TUNI calcula la edad con el año de nacimiento: si no cuadran, uno de los dos datos está mal (solo se marca).
EDAD_NO_CUADRA = {"edad_no_cuadra": "abs(anio_periodo - anio_nacimiento - edad) > 1"}
# El periodo del archivo está en romanos (2021-II) y periodo_estandarizado en números (2021-2): deben coincidir.
PERIODO_NO_CUADRA = {"periodo_no_cuadra": "NOT (periodo_estandarizado <=> concat(anio_periodo, '-', semestre_periodo))"}
# Días que la fecha de inicio cae fuera del semestre del archivo (I: marzo a julio, II: agosto a diciembre); 0 = dentro.
DIAS_FUERA_DEL_SEMESTRE = (
    "CASE WHEN fecha_inicio_periodo IS NOT NULL AND semestre_periodo IS NOT NULL THEN greatest("
    "datediff(make_date(anio_periodo, IF(semestre_periodo = 1, 3, 8), 1), fecha_inicio_periodo), "
    "datediff(fecha_inicio_periodo, make_date(anio_periodo, IF(semestre_periodo = 1, 7, 12), 31)), 0) END"
)

OPCION = {
    n: [f"codigo_siu_programa_{n}_opcion", f"nombre_programa_{n}_opcion",
        f"codigo_grupo_1_{n}_opcion", f"nombre_grupo_1_{n}_o", f"codigo_grupo_3_{n}_opcion", f"nombre_grupo_3_{n}_o"]
    for n in ("segunda", "tercera")
}

# Una entrada por tabla. La clave es el nombre de la tabla, igual en Bronce y en Plata.
#   por_periodo   True: se reemplazan solo los periodos procesados. False: se reemplaza la tabla completa.
#   obligatorias  sin estos datos la fila va a cuarentena.
#   copias_exactas True: antes de la llave se quitan las filas idénticas en todas las columnas de datos.
#   llave         una fila por combinación; preferir decide cuál se conserva entre las repetidas y agregar
#                 guarda en ella el mínimo o el máximo de la llave.
#   anular        (nombre, columnas, condición): si la condición se cumple, las columnas quedan en nulo, la fila
#                 se marca en _alertas y el valor original queda en _valores_originales.
#   alertar       {nombre: condición}: datos incoherentes; la fila se marca en _alertas sin cambiar valores.
#   derivadas     columnas calculadas con expresiones SQL.
TABLAS = {
    "tuni_matriculado": {
        "por_periodo": True,
        "obligatorias": ["guid_persona", "codigo_inei", "codigo_siu_programa"],
        "copias_exactas": True,
        "llave": ["guid_persona", "periodo_estandarizado", "codigo_inei", "codigo_siu_programa"],
        # Entre filas repetidas se conserva la que empieza dentro del semestre o la más cercana a él (menos días fuera).
        "preferir": [f"-({DIAS_FUERA_DEL_SEMESTRE})"],
        "enteros": ["anio_nacimiento", "edad", "anio_periodo_ingreso"],
        "fechas": ["fecha_inicio_periodo", "fecha_fin_periodo"],
        "booleanos": ["es_local_principal"],
        "alertar": {**EDAD_NO_CUADRA, **PERIODO_NO_CUADRA},
        "anular": [
            EDAD_FUERA_DE_RANGO, NACIMIENTO_FUERA_DE_RANGO,
            ("ingreso_fuera_de_rango", ["anio_periodo_ingreso"],
             "anio_periodo_ingreso < 1960 OR anio_periodo_ingreso > anio_periodo"),
        ],
    },
    "tuni_ingresante": {
        "por_periodo": True,
        "obligatorias": ["guid_persona", "codigo_inei", "codigo_siu_programa"],
        "copias_exactas": True,
        # Un ingreso por persona, programa y año. Las repetidas solo cambian el nombre del programa: orden fijo.
        "llave": ["guid_persona", "_periodo", "codigo_inei", "codigo_siu_programa"],
        "preferir": ["nombre_programa"],
        "enteros": ["anio_nacimiento", "edad"],
        "booleanos": ["es_sede_principal"],
        "alertar": EDAD_NO_CUADRA,
        "anular": [EDAD_FUERA_DE_RANGO, NACIMIENTO_FUERA_DE_RANGO],
    },
    "tuni_postulante": {
        "por_periodo": True,
        "obligatorias": ["guid_persona", "codigo_inei", "codigo_siu_programa_primera_opcion"],
        "copias_exactas": True,
        # Una fila por postulación. Entre repetidas se conserva la que dice que ingresó; el resto del orden es fijo
        # para que cada corrida conserve la misma fila.
        "llave": ["guid_persona", "codigo_inei", "proceso_admision", "modalidad_ingreso",
                  "codigo_siu_programa_primera_opcion"],
        "preferir": ["es_ingresante", "codigo_siu_programa_segunda_opcion", "codigo_siu_programa_tercera_opcion",
                     "codigo_siu_filial"],
        "enteros": ["anio_nacimiento", "edad"],
        "booleanos": ["es_ingresante", "es_sede_principal"],
        "alertar": EDAD_NO_CUADRA,
        # Semestre del proceso, comparable con matriculado y docente: -0 y -1 van al semestre 1; -2, -3 y -4 al 2
        # (validado cruzando ingresantes con su primer semestre de matrícula). proceso_admision queda como viene.
        "derivadas": {
            "periodo_estandarizado": ("concat(left(proceso_admision, 4), '-', CASE "
                                      "WHEN proceso_admision RLIKE '-[01]$' THEN '1' "
                                      "WHEN proceso_admision RLIKE '-[234]$' THEN '2' END)"),
        },
        "anular": [
            EDAD_FUERA_DE_RANGO, NACIMIENTO_FUERA_DE_RANGO,
            ("segunda_opcion_repetida", OPCION["segunda"],
             "codigo_siu_programa_segunda_opcion = codigo_siu_programa_primera_opcion"),
            ("tercera_opcion_repetida", OPCION["tercera"],
             ("codigo_siu_programa_tercera_opcion IN "
              "(codigo_siu_programa_primera_opcion, codigo_siu_programa_segunda_opcion)")),
        ],
    },
    "tuni_egresado": {
        "por_periodo": True,
        "renombrar": {"identificador_persona": "guid_persona"},
        "obligatorias": ["guid_persona", "codigo_inei", "codigo_siu_programa"],
        "copias_exactas": True,
        # Egresado se trabaja por año (el archivo): una persona cuenta una vez por programa y año.
        "llave": ["guid_persona", "_periodo", "codigo_inei", "codigo_siu_programa"],
        "preferir": ["fecha_egreso"],       # entre filas repetidas se conserva el egreso más reciente
        "enteros": ["anio_nacimiento", "edad", "anio"],
        "decimales": ["creditos_aprobados", "nota_promedio"],
        "fechas": ["fecha_egreso"],
        "booleanos": ["es_sede_principal"],
        # En egresado la edad está calculada a la fecha de corte, no al periodo.
        "alertar": {"edad_no_cuadra": "abs(year(_fecha_corte) - anio_nacimiento - edad) > 1"},
        "anular": [
            EDAD_FUERA_DE_RANGO, NACIMIENTO_FUERA_DE_RANGO,
            ("nota_fuera_de_escala", ["nota_promedio"], "nota_promedio <= 0 OR nota_promedio > 20"),
            ("creditos_no_validos", ["creditos_aprobados"], "creditos_aprobados <= 0"),
        ],
        # En egresado la edad viene calculada a la fecha de corte; esta la calcula al periodo, como las demás bases.
        "derivadas": {"edad_en_periodo": "anio_periodo - anio_nacimiento"},
    },
    "tuni_docente": {
        "por_periodo": True,
        "obligatorias": ["guid_persona", "codigo_inei"],
        "copias_exactas": True,
        # Un docente una vez por universidad, semestre y nivel donde dicta. Las filas repetidas solo cambian en el
        # subperiodo (Anual, Semestral...): se conserva la Semestral o, si no hay, la que empieza dentro del semestre,
        # y la fila guarda la fecha de inicio más temprana y la de fin más tardía.
        "llave": ["guid_persona", "codigo_inei", "periodo_estandar", "nivel_academico"],
        "preferir": ["periodo_lectivo = 'Semestral'", f"-({DIAS_FUERA_DEL_SEMESTRE})"],
        "agregar": {"fecha_inicio_periodo": "min", "fecha_fin_periodo": "max"},
        "enteros": ["anio_nacimiento", "edad"],
        "fechas": ["fecha_calificacion_inicio", "fecha_calificacion_fin", "fecha_expedicion_diploma",
                   "fecha_inicio_periodo", "fecha_fin_periodo"],
        "alertar": EDAD_NO_CUADRA,
        "anular": [
            EDAD_FUERA_DE_RANGO, NACIMIENTO_FUERA_DE_RANGO,
            ("diploma_fuera_de_rango", ["fecha_expedicion_diploma"],
             "fecha_expedicion_diploma > current_date() OR year(fecha_expedicion_diploma) < 1940"),
        ],
    },
    "tuni_oferta_universitaria": {
        "por_periodo": False,
        # Mismos nombres que en las bases de eventos para las columnas que sirven para unir.
        "renombrar": {
            "entidad_codigo_inei": "codigo_inei",
            "entidad_nombre_entidad": "nombre_entidad",
            "programa_codigo": "codigo_siu_programa",
            "programa_nombre": "nombre_programa",
            "programa_codigo_grupo_1": "codigo_grupo_1",
            "programa_nombre_grupo_1": "nombre_grupo_1",
            "programa_codigo_grupo_3": "codigo_grupo_3",
            "programa_nombre_grupo_3": "nombre_grupo_3",
            "local_codigo": "codigo_local",
            "local_codigo_ubigeo_inei_local": "codigo_ubigeo_inei_local",
        },
        "obligatorias": ["codigo_inei", "codigo_siu_programa"],
        "copias_exactas": True,
        # Un programa una vez por universidad y local. Desempate fijo entre repetidas: el ubigeo menor.
        "llave": ["codigo_inei", "codigo_siu_programa", "codigo_local"],
        "preferir": ["-cast(codigo_ubigeo_inei_local AS int)"],
        "enteros": ["entidad_duracion_licenciamiento"],
        "decimales": ["programa_duracion", "local_latitud_ubicacion", "local_longitud_ubicacion"],
        "fechas": ["entidad_fecha_resolucion_entidad"],
        "booleanos": ["local_es_principal"],
        "anular": [
            ("coordenadas_fuera_de_peru", ["local_latitud_ubicacion", "local_longitud_ubicacion"],
             ("local_latitud_ubicacion NOT BETWEEN -18.5 AND 0.1 "
              "OR local_longitud_ubicacion NOT BETWEEN -81.5 AND -68.5")),
        ],
    },
}

SELECCION = list(TABLAS) if tablas.strip().upper() == "TODAS" else [t.strip() for t in tablas.split(",")]
desconocidas = [t for t in SELECCION if t not in TABLAS]
if desconocidas or MODO not in ("incremental", "reproceso"):
    raise ValueError(f"Parámetros no válidos: tablas desconocidas {desconocidas}, modo '{modo}'")

print(f"Run {RUN_ID} | modo={MODO} | tablas={SELECCION}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Proceso de una tabla


def procesar_tabla(nombre, cfg):
    """Lleva una tabla de Bronce a Plata y devuelve los conteos para el log."""
    origen = f"{ORIGEN}.{nombre}"
    bronce = spark.table(origen)
    if MODO == "incremental":
        periodos = periodos_a_procesar(spark, origen, nombre)
    else:
        periodos = sorted(r["_periodo"] for r in bronce.select("_periodo").distinct().collect())
    if not periodos:
        return {"estado": "SIN_CAMBIOS", "periodos": ""}

    df = bronce.filter(F.col("_periodo").isin(periodos))
    df = df.drop(*[c for c in COLUMNAS_DISCAPACIDAD if c in df.columns])
    df = renombrar(df, cfg.get("renombrar", {}))
    df = estandarizar(df)
    df = agregar_periodo(df)
    df = aplicar_tipos(df, cfg)
    base = df.cache()        # se usa varias veces: conteos, cuarentena, duplicados y escritura

    if cfg.get("copias_exactas"):
        df, copias = quitar_copias_exactas(base)
    else:
        df, copias = base, base.limit(0)
    df, anulados = anular_valores(df, cfg.get("anular", []))
    df, alertas = marcar_alertas(df, cfg.get("alertar", {}))
    df = agregar_columnas(df, cfg.get("derivadas", {}))
    validos, rechazados = separar_cuarentena(df, reglas_obligatorias(cfg["obligatorias"]))
    unicos, duplicados = quitar_duplicados(validos, cfg["llave"], cfg.get("preferir"), cfg.get("agregar"))

    condicion = condicion_periodos(periodos) if cfg["por_periodo"] else None
    escribir_tabla(agregar_auditoria(unicos, RUN_ID), nombre, condicion)
    guardar_cuarentena(rechazados, nombre, periodos, RUN_ID)
    mantener_tabla(spark, nombre)

    conteos = {
        "estado": "OK",
        "periodos": ", ".join(periodos),
        "filas_bronce": base.count(),
        "cuarentena": rechazados.count(),
        "copias_exactas": copias.count(),
        "duplicados": duplicados.count(),
        "valores_anulados": sum(anulados.values()),
        "detalle_anulados": "; ".join(f"{k}: {v}" for k, v in anulados.items() if v) or None,
        "filas_con_alertas": unicos.filter(F.col("_alertas").isNotNull()).count(),
        "detalle_alertas": "; ".join(f"{k}: {v}" for k, v in alertas.items() if v) or None,
    }
    conteos["filas_plata"] = (conteos["filas_bronce"] - conteos["copias_exactas"] - conteos["cuarentena"]
                              - conteos["duplicados"])
    base.unpersist()
    return conteos

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Ejecución: una tabla a la vez; si una falla, se registra y se sigue con la siguiente
resultados = []
for nombre in SELECCION:
    inicio = datetime.now()
    try:
        fila = procesar_tabla(nombre, TABLAS[nombre])
    except Exception as e:  # noqa: BLE001  (una tabla con error no detiene a las demás)
        fila = {"estado": "ERROR", "error": str(e)[:2000]}
    fin = datetime.now()
    fila.update({"run_id": RUN_ID, "tabla": nombre, "modo": MODO, "inicio": inicio, "fin": fin,
                 "segundos": int((fin - inicio).total_seconds())})
    registrar_log(spark, fila)
    resultados.append(fila)
    print(f"{nombre}: {fila['estado']} | {fila.get('filas_plata', '-')} filas en Plata | {fila['segundos']} s")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Mantenimiento de las tablas comunes (las de cada base se mantienen al cargarlas) y resumen de la corrida
for comun in ("tuni_cuarentena", "tuni_log_plata"):
    if spark.catalog.tableExists(comun):
        mantener_tabla(spark, comun)

display(spark.table("tuni_log_plata").filter(F.col("run_id") == RUN_ID).orderBy("inicio"))

errores = [r["tabla"] for r in resultados if r["estado"] == "ERROR"]
resumen = {"run_id": RUN_ID, "modo": MODO, "tablas": len(resultados), "errores": errores}
if errores and fallar_con_errores.strip().lower() == "true":
    raise RuntimeError(f"Plata terminó con errores: {json.dumps(resumen, ensure_ascii=False)}")
notebookutils.notebook.exit(json.dumps(resumen, ensure_ascii=False))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
