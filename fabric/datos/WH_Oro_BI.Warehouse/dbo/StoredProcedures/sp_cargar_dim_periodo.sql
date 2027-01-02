/* =====================================================================================================
   WH_Oro_BI · 02_dimensiones.sql
   Procedimientos que cargan las dimensiones desde LH_Plata (mismo workspace, lectura entre bases:
   LH_Plata.dbo.<tabla>). Ejecutar después de 01_tablas.sql. Los llama dbo.sp_cargar_oro (04).

   - dim_periodo      : agrega los periodos nuevos; las marcas se recalculan al final (sp_actualizar_marcas_periodo).
   - dim_universidad  : MERGE (tipo 1, sin historia). Valores del periodo más reciente; la oferta vigente manda.
   - dim_local        : MERGE (tipo 1). Locales de la oferta, de la matrícula y filiales de las demás bases.
   - dim_carrera      : MERGE (tipo 1) desde inei_equivalencia_programas + campos del clasificador INEI.
   - dim_programa     : SCD tipo 2 (universidad + código SIU); historia de nombre, campo y nivel por periodo.
   dim_periodo tiene solo semestres y una fila 'AAAA-0' por año (registros sin semestre conocido): ingreso toma el
   semestre de postulantes o matrícula, postulación el de su proceso y egreso el de periodo_egreso.
   Oro guarda solo desde 2022 (los hechos, dim_periodo y las fuentes de universidad y local se filtran; dim_programa
   queda filtrada por su unión con dim_periodo).
   ===================================================================================================== */

CREATE   PROCEDURE dbo.sp_cargar_dim_periodo
AS
BEGIN
    SET NOCOUNT ON;

    -- Solo semestres, más una fila 'AAAA-0' por año para los registros sin semestre conocido.
    DELETE FROM dbo.dim_periodo WHERE anio < 2022 OR tipo_periodo NOT IN ('semestre', 'sin semestre');

    WITH semestres AS (
        SELECT DISTINCT periodo_estandarizado AS codigo FROM LH_Plata.dbo.tuni_matriculado
        UNION SELECT DISTINCT periodo_estandar      FROM LH_Plata.dbo.tuni_docente
        UNION SELECT DISTINCT periodo_estandarizado FROM LH_Plata.dbo.tuni_postulante
        UNION SELECT DISTINCT periodo_egreso        FROM LH_Plata.dbo.tuni_egresado
    ),
    anios AS (
        SELECT DISTINCT LEFT(codigo, 4) AS anio FROM semestres WHERE codigo LIKE '[12][0-9][0-9][0-9]-[12]'
        UNION SELECT DISTINCT _periodo FROM LH_Plata.dbo.tuni_ingresante
        UNION SELECT DISTINCT _periodo FROM LH_Plata.dbo.tuni_egresado
        UNION SELECT DISTINCT _periodo FROM LH_Plata.dbo.tuni_postulante
    ),
    codigos AS (
        SELECT codigo FROM semestres WHERE codigo LIKE '[12][0-9][0-9][0-9]-[12]'
        UNION
        SELECT anio + '-0' FROM anios WHERE anio LIKE '[12][0-9][0-9][0-9]'
    )
    INSERT INTO dbo.dim_periodo (codigo_periodo, tipo_periodo, anio, semestre, orden, en_ventana_comun,
                                 universidades_matricula, es_incompleto)
    SELECT c.codigo,
           CASE WHEN RIGHT(c.codigo, 1) = '0' THEN 'sin semestre' ELSE 'semestre' END,
           CAST(LEFT(c.codigo, 4) AS smallint),
           CAST(RIGHT(c.codigo, 1) AS smallint),
           CAST(LEFT(c.codigo, 4) AS int) * 10 + CAST(RIGHT(c.codigo, 1) AS int),
           0, NULL, 0
    FROM codigos AS c
    WHERE c.codigo >= '2022'
      AND NOT EXISTS (SELECT 1 FROM dbo.dim_periodo AS d WHERE d.codigo_periodo = c.codigo);
END;

GO