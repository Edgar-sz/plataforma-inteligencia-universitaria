/* ---------- Marcas de la dimensión de tiempo ----------
   Se recalculan al final de cada corrida (la tabla es pequeña). */
CREATE   PROCEDURE dbo.sp_actualizar_marcas_periodo
AS
BEGIN
    SET NOCOUNT ON;

    -- Ventana común: años cargados a la vez en postulación, ingreso, matrícula y egreso
    UPDATE dbo.dim_periodo
    SET en_ventana_comun = CASE WHEN anio IN (
            SELECT CAST(LEFT(periodo, 4) AS smallint) FROM dbo.ctl_carga WHERE tabla = 'fact_postulacion'
            INTERSECT
            SELECT CAST(LEFT(periodo, 4) AS smallint) FROM dbo.ctl_carga WHERE tabla = 'fact_ingreso'
            INTERSECT
            SELECT CAST(LEFT(periodo, 4) AS smallint) FROM dbo.ctl_carga WHERE tabla = 'fact_matricula'
            INTERSECT
            SELECT CAST(LEFT(periodo, 4) AS smallint) FROM dbo.ctl_carga WHERE tabla = 'fact_egreso')
        THEN 1 ELSE 0 END;

    -- Universidades con matrícula (semestre; en las filas 'AAAA-0', las del año)
    UPDATE p
    SET universidades_matricula = u.universidades
    FROM dbo.dim_periodo AS p
    JOIN (SELECT codigo_periodo, COUNT(DISTINCT codigo_inei) AS universidades
          FROM dbo.fact_matricula GROUP BY codigo_periodo) AS u
      ON u.codigo_periodo = p.codigo_periodo;

    UPDATE p
    SET universidades_matricula = u.universidades
    FROM dbo.dim_periodo AS p
    JOIN (SELECT pe.anio, COUNT(DISTINCT f.codigo_inei) AS universidades
          FROM dbo.fact_matricula AS f
          JOIN dbo.dim_periodo AS pe ON pe.codigo_periodo = f.codigo_periodo
          GROUP BY pe.anio) AS u
      ON u.anio = p.anio
    WHERE p.tipo_periodo = 'sin semestre';

    -- Incompleto: menos del 90 % de las universidades del mejor periodo anterior del mismo tipo
    UPDATE p
    SET es_incompleto = CASE WHEN p.universidades_matricula < 0.9 * a.maximo THEN 1 ELSE 0 END
    FROM dbo.dim_periodo AS p
    LEFT JOIN (SELECT x.codigo_periodo, MAX(y.universidades_matricula) AS maximo
               FROM dbo.dim_periodo AS x
               JOIN dbo.dim_periodo AS y ON y.tipo_periodo = x.tipo_periodo AND y.orden < x.orden
               GROUP BY x.codigo_periodo) AS a
      ON a.codigo_periodo = p.codigo_periodo;
END;

GO