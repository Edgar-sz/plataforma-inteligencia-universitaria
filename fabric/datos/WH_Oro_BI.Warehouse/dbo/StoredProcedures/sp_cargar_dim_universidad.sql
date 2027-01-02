CREATE   PROCEDURE dbo.sp_cargar_dim_universidad
AS
BEGIN
    SET NOCOUNT ON;

    WITH fuentes AS (        -- orden = periodo en que se vio el valor; la oferta vigente (999999) gana
        SELECT codigo_inei, nombre_entidad AS nombre, tipo_entidad, tipo_gestion, tipo_constitucion, licencia,
               MAX(anio_periodo * 10 + semestre_periodo) AS orden
        FROM LH_Plata.dbo.tuni_matriculado
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licencia
        UNION ALL
        SELECT codigo_inei, entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licencia,
               MAX(anio_periodo * 10 + semestre_periodo)
        FROM LH_Plata.dbo.tuni_docente
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licencia
        UNION ALL
        SELECT codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado,
               MAX(anio_periodo * 10 + 1)
        FROM LH_Plata.dbo.tuni_ingresante
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado
        UNION ALL
        SELECT codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado,
               MAX(anio_periodo * 10 + 1)
        FROM LH_Plata.dbo.tuni_postulante
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado
        UNION ALL
        SELECT codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado,
               MAX(anio_periodo * 10 + 1)
        FROM LH_Plata.dbo.tuni_egresado
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, nombre_entidad, tipo_entidad, tipo_gestion, tipo_constitucion, licenciado
        UNION ALL
        SELECT codigo_inei, nombre_entidad, entidad_tipo_entidad, entidad_tipo_gestion, entidad_tipo_constitucion,
               entidad_tipo_autorizacion, 999999
        FROM LH_Plata.dbo.tuni_oferta_universitaria
        GROUP BY codigo_inei, nombre_entidad, entidad_tipo_entidad, entidad_tipo_gestion, entidad_tipo_constitucion,
                 entidad_tipo_autorizacion
    ),
    ultimo AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY codigo_inei
                                     ORDER BY orden DESC, CASE WHEN tipo_constitucion IS NULL THEN 1 ELSE 0 END) AS rn
        FROM fuentes
    ),
    oferta AS (
        SELECT codigo_inei, MAX(entidad_fecha_resolucion_entidad) AS fecha_resolucion,
               MAX(entidad_duracion_licenciamiento) AS anios
        FROM LH_Plata.dbo.tuni_oferta_universitaria
        GROUP BY codigo_inei
    )
    MERGE dbo.dim_universidad AS t
    USING (SELECT u.codigo_inei, u.nombre, u.tipo_entidad, u.tipo_gestion, u.tipo_constitucion, u.licencia,
                  o.fecha_resolucion, o.anios
           FROM ultimo AS u
           LEFT JOIN oferta AS o ON o.codigo_inei = u.codigo_inei
           WHERE u.rn = 1) AS s
    ON t.codigo_inei = s.codigo_inei
    WHEN MATCHED THEN UPDATE SET
        nombre_universidad = s.nombre, tipo_entidad = s.tipo_entidad, tipo_gestion = s.tipo_gestion,
        tipo_constitucion = s.tipo_constitucion, licencia = s.licencia, fecha_resolucion_licencia = s.fecha_resolucion,
        anios_licenciamiento = s.anios, actualizado_en = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN INSERT (codigo_inei, nombre_universidad, tipo_entidad, tipo_gestion, tipo_constitucion,
                                  licencia, fecha_resolucion_licencia, anios_licenciamiento, actualizado_en)
        VALUES (s.codigo_inei, s.nombre, s.tipo_entidad, s.tipo_gestion, s.tipo_constitucion, s.licencia,
                s.fecha_resolucion, s.anios, SYSUTCDATETIME());
END;

GO