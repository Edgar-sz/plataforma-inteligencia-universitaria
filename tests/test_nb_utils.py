"""Pruebas de las funciones compartidas de NB_Utils (limpieza, tipado, reglas de calidad y cuarentena de Plata)."""
from datetime import date

import pytest


def valores(df, columna):
    return [r[columna] for r in df.collect()]


@pytest.fixture(scope="module")
def u(nb_utils, spark):
    nb_utils.configurar_sesion(spark)
    return nb_utils


def test_limpiar_texto(u, spark):
    df = spark.createDataFrame([("  Lima   Norte ",), ("n/a",), ("",), ("No precisa local",), (None,)], "t string")
    assert valores(df.select(u.limpiar_texto("t").alias("t")), "t") == ["Lima Norte", None, None, None, None]


def test_limpiar_guid(u, spark):
    df = spark.createDataFrame([("{ABC-12F}",), (" abc-12f ",), (None,)], "g string")
    assert valores(df.select(u.limpiar_guid("g").alias("g")), "g") == ["abc-12f", "abc-12f", None]


def test_normalizar_codigo(u, spark):
    df = spark.createDataFrame([(" sl01_ ",), ("12",), ("A1",)], "c string")
    assert valores(df.select(u.normalizar_codigo("c").alias("c")), "c") == ["SL01", "12", "A1"]
    assert valores(df.select(u.normalizar_codigo("c", 3).alias("c")), "c") == ["SL01", "012", "A1"]


def test_normalizar_sexo(u, spark):
    df = spark.createDataFrame([("Femenino",), ("M",), ("masculino",), ("X",), (None,)], "s string")
    assert valores(df.select(u.normalizar_sexo("s").alias("s")), "s") == ["F", "M", "M", None, None]


def test_largo_de_codigo(u):
    assert u.largo_de_codigo("codigo_ubigeo_inei_local") == 6
    assert u.largo_de_codigo("codigo_grupo_3_primera_opcion") == 3
    assert u.largo_de_codigo("codigo_inei") is None


def test_conversiones(u, spark):
    df = spark.createDataFrame(
        [("48.000", "5,00", "2024-03-15 00:00:00.0000000", "SI"),
         ("12", "15.5", "15/03/2024", "no"),
         ("N/A", "x", "texto", "?")],
        "e string, d string, f string, b string")
    out = df.select(u.a_entero("e").alias("e"), u.a_decimal("d").alias("d"),
                    u.a_fecha("f").alias("f"), u.a_booleano("b").alias("b")).collect()
    assert [r["e"] for r in out] == [48, 12, None]
    assert [r["d"] for r in out] == [5.0, 15.5, None]
    assert [r["f"] for r in out] == [date(2024, 3, 15), date(2024, 3, 15), None]
    assert [r["b"] for r in out] == [True, False, None]


def test_aplicar_tipos(u, spark):
    df = spark.createDataFrame([("20", "2024-01-31", "SI", "texto")], "edad string, f string, ok string, otro string")
    out = u.aplicar_tipos(df, {"enteros": ["edad"], "fechas": ["f"], "booleanos": ["ok"]})
    assert dict(out.dtypes) == {"edad": "int", "f": "date", "ok": "boolean", "otro": "string"}
    with pytest.raises(ValueError):
        u.aplicar_tipos(df, {"enteros": ["no_existe"]})


def test_estandarizar_y_periodo(u, spark):
    df = spark.createDataFrame(
        [("{AB-1}", "Femenino", "10101", " Lima ", "2024-II", "run1")],
        "guid_persona string, sexo string, codigo_ubigeo_inei_local string, nombre string, _periodo string, "
        "_run_id string")
    r = u.agregar_periodo(u.estandarizar(df)).first()
    assert (r["guid_persona"], r["sexo"], r["codigo_ubigeo_inei_local"], r["nombre"]) == ("ab-1", "F", "010101", "Lima")
    assert (r["anio_periodo"], r["semestre_periodo"], r["_run_id"]) == (2024, 2, "run1")
    anual = u.agregar_periodo(spark.createDataFrame([("2024",)], "_periodo string")).first()
    assert (anual["anio_periodo"], anual["semestre_periodo"]) == (2024, None)


def test_anular_valores(u, spark):
    df = spark.createDataFrame([(15, 30), (120, 0), (None, 25)], "edad int, nota int")
    reglas = [("edad_fuera_de_rango", ["edad"], "edad < 14 OR edad > 90"),
              ("nota_fuera_de_escala", ["nota"], "nota <= 0 OR nota > 20")]
    out, conteos = u.anular_valores(df, reglas)
    assert conteos == {"edad_fuera_de_rango": 1, "nota_fuera_de_escala": 3}
    assert valores(out, "edad") == [15, None, None]
    assert valores(out, "nota") == [None, None, None]


def test_anular_usa_valores_originales(u, spark):
    """La tercera opción se compara con la segunda original, aunque la segunda también se anule."""
    df = spark.createDataFrame([("1", "1", "1")], "p1 string, p2 string, p3 string")
    reglas = [("segunda", ["p2"], "p2 = p1"), ("tercera", ["p3"], "p3 IN (p1, p2)")]
    r = u.anular_valores(df, reglas)[0].first()
    assert (r["p1"], r["p2"], r["p3"]) == ("1", None, None)


def test_anular_marca_la_fila(u, spark):
    """La fila afectada lleva la regla en _alertas y el valor anulado en _valores_originales; la sana queda sin marca."""
    df = spark.createDataFrame([(15, 10), (120, 30), (20, 12)], "edad int, nota int")
    reglas = [("edad_fuera_de_rango", ["edad"], "edad > 90"), ("nota_fuera_de_escala", ["nota"], "nota > 20")]
    out = u.anular_valores(df, reglas)[0]
    assert valores(out, "_alertas") == [None, "edad_fuera_de_rango; nota_fuera_de_escala", None]
    assert valores(out, "_valores_originales") == [None, '{"edad":"120","nota":"30"}', None]


def test_marcar_alertas(u, spark):
    """Solo marca: no cambia valores y suma la alerta a las que ya tenía la fila."""
    df = spark.createDataFrame([(2024, 2000, 24, None), (2024, 2000, 30, "edad_fuera_de_rango")],
                               "anio_periodo int, anio_nacimiento int, edad int, _alertas string")
    out, conteos = u.marcar_alertas(df, {"edad_no_cuadra": "abs(anio_periodo - anio_nacimiento - edad) > 1"})
    assert conteos == {"edad_no_cuadra": 1}
    assert valores(out, "edad") == [24, 30]
    assert valores(out, "_alertas") == [None, "edad_fuera_de_rango; edad_no_cuadra"]

def test_separar_cuarentena(u, spark):
    df = spark.createDataFrame([("a", "x"), (None, "y"), (None, None)], "guid string, cod string")
    validos, rechazados = u.separar_cuarentena(df, u.reglas_obligatorias(["guid", "cod"]))
    assert validos.count() == 1 and "_motivo" not in validos.columns
    assert sorted(valores(rechazados, "_motivo")) == ["falta_guid", "falta_guid; falta_cod"]


def test_quitar_duplicados(u, spark):
    df = spark.createDataFrame([("a", "2024", False), ("a", "2024", True), ("b", "2024", None)],
                               "guid string, periodo string, ingresa boolean")
    unicos, duplicados = u.quitar_duplicados(df, ["guid", "periodo"], ["ingresa"])
    assert sorted((r["guid"], r["ingresa"]) for r in unicos.collect()) == [("a", True), ("b", None)]
    assert duplicados.count() == 1
    sin_preferencia, _ = u.quitar_duplicados(df, ["guid", "periodo"])
    assert sin_preferencia.count() == 2


def test_quitar_duplicados_con_expresion(u, spark):
    df = spark.createDataFrame([("a", 40), ("a", 0), ("a", None), ("b", None)], "guid string, dias_fuera int")
    unicos, _ = u.quitar_duplicados(df, ["guid"], ["-dias_fuera"])
    assert sorted((r["guid"], r["dias_fuera"]) for r in unicos.collect()) == [("a", 0), ("b", None)]


def test_quitar_duplicados_agregando(u, spark):
    df = spark.createDataFrame([("a", "Anual", date(2021, 4, 1), date(2022, 3, 31)),
                                ("a", "Semestral", date(2021, 8, 20), date(2021, 12, 20))],
                               "guid string, lectivo string, inicio date, fin date")
    unicos, duplicados = u.quitar_duplicados(df, ["guid"], ["lectivo = 'Semestral'"], {"inicio": "min", "fin": "max"})
    fila = unicos.first()
    assert (fila["lectivo"], fila["inicio"], fila["fin"]) == ("Semestral", date(2021, 4, 1), date(2022, 3, 31))
    assert duplicados.count() == 1


def test_quitar_copias_exactas(u, spark):
    # Las dos primeras solo difieren en columnas técnicas: son copia. La tercera es de otro periodo: se queda.
    df = spark.createDataFrame([("a", 20, "2024-I", "r1"), ("a", 20, "2024-I", "r2"), ("a", 20, "2024-II", "r1"),
                                ("a", 21, "2024-I", "r1")], "guid string, edad int, _periodo string, _run_id string")
    unicas, copias = u.quitar_copias_exactas(df)
    assert unicas.count() == 3
    assert copias.count() == 1


def test_condicion_periodos(u):
    assert u.condicion_periodos(["2024-II", "2024-I"]) == "_periodo IN ('2024-I', '2024-II')"
    assert u.texto_sql("O'Higgins") == "O''Higgins"


def test_agregar_auditoria(u, spark):
    df = spark.createDataFrame([("x", "r1", "c", "a", "2024")],
                               "dato string, _run_id string, _categoria string, _id_archivo string, _periodo string")
    out = u.agregar_auditoria(df, "plata1")
    assert set(out.columns) == {"dato", "_run_id_bronce", "_periodo", "_run_id_plata", "_procesado_en"}
    assert out.first()["_run_id_plata"] == "plata1"


def test_mantener_tabla(u):
    class SparkFalso:
        def __init__(self):
            self.sentencias = []

        def sql(self, texto):
            self.sentencias.append(texto)

    falso = SparkFalso()
    u.mantener_tabla(falso, "tuni_egresado")
    assert falso.sentencias == ["OPTIMIZE tuni_egresado", "VACUUM tuni_egresado RETAIN 168 HOURS"]
