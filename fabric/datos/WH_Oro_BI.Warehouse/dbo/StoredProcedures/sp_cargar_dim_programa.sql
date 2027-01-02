/* SCD tipo 2. Por cada periodo nuevo (en orden) se toma el nombre, campo y nivel dominante de cada programa
   (universidad + código SIU) en las bases de eventos. Si cambió respecto de la versión vigente, esa versión se
   cierra (hasta_orden) y se abre una nueva. Los periodos ya procesados no se vuelven a versionar. */
CREATE   PROCEDURE dbo.sp_cargar_dim_programa
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @ultimo int = COALESCE((SELECT MAX(CAST(periodo AS int)) FROM dbo.ctl_carga
                                    WHERE tabla = 'dim_programa'), 0);
    DECLARE @orden int;

    TRUNCATE TABLE dbo.stg_programa_observado;

    WITH observado AS (
        SELECT m.codigo_inei, m.codigo_siu_programa, p.orden, m.nivel_academico, m.nombre_programa,
               m.codigo_grupo_3, m.nombre_grupo_3, COUNT_BIG(*) AS filas
        FROM LH_Plata.dbo.tuni_matriculado AS m
        JOIN dbo.dim_periodo AS p ON p.codigo_periodo = m.periodo_estandarizado
        WHERE p.orden > @ultimo
        GROUP BY m.codigo_inei, m.codigo_siu_programa, p.orden, m.nivel_academico, m.nombre_programa,
                 m.codigo_grupo_3, m.nombre_grupo_3
        UNION ALL
        SELECT i.codigo_inei, i.codigo_siu_programa, p.orden, i.nivel_academico, i.nombre_programa,
               i.codigo_grupo_3, i.nombre_grupo_3, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_ingresante AS i
        JOIN dbo.dim_periodo AS p ON p.codigo_periodo = i._periodo + '-0'
        WHERE p.orden > @ultimo
        GROUP BY i.codigo_inei, i.codigo_siu_programa, p.orden, i.nivel_academico, i.nombre_programa,
                 i.codigo_grupo_3, i.nombre_grupo_3
        UNION ALL
        SELECT e.codigo_inei, e.codigo_siu_programa, p.orden, e.nivel_academico, e.nombre_programa,
               e.codigo_grupo_3, e.nombre_grupo_3, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_egresado AS e
        JOIN dbo.dim_periodo AS p ON p.codigo_periodo = CASE WHEN e.periodo_egreso LIKE e._periodo + '-[12]' THEN e.periodo_egreso ELSE e._periodo + '-0' END
        WHERE p.orden > @ultimo
        GROUP BY e.codigo_inei, e.codigo_siu_programa, p.orden, e.nivel_academico, e.nombre_programa,
                 e.codigo_grupo_3, e.nombre_grupo_3
        UNION ALL
        SELECT s.codigo_inei, s.codigo_siu_programa_primera_opcion, p.orden, s.nivel_academico,
               s.nombre_programa_primera_opcion, s.codigo_grupo_3_primera_opcion, s.nombre_grupo_3_primera_o,
               COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_postulante AS s
        JOIN dbo.dim_periodo AS p ON p.codigo_periodo = CASE WHEN s.periodo_estandarizado LIKE s._periodo + '-[12]' THEN s.periodo_estandarizado ELSE s._periodo + '-0' END
        WHERE p.orden > @ultimo
        GROUP BY s.codigo_inei, s.codigo_siu_programa_primera_opcion, p.orden, s.nivel_academico,
                 s.nombre_programa_primera_opcion, s.codigo_grupo_3_primera_opcion, s.nombre_grupo_3_primera_o
    ),
    dominante AS (           -- si en un periodo hay varios nombres, gana el que tiene más filas
        SELECT *, ROW_NUMBER() OVER (PARTITION BY codigo_inei, codigo_siu_programa, orden
                                     ORDER BY filas DESC, nombre_programa) AS rn
        FROM observado
        WHERE codigo_siu_programa IS NOT NULL
    )
    INSERT INTO dbo.stg_programa_observado (codigo_inei, codigo_siu_programa, orden, nivel_academico,
                                            nombre_programa, codigo_grupo_3, nombre_grupo_3)
    SELECT codigo_inei, codigo_siu_programa, orden, nivel_academico, nombre_programa, codigo_grupo_3, nombre_grupo_3
    FROM dominante
    WHERE rn = 1;

    -- Periodos a recorrer en orden. Fabric Warehouse no permite asignar una variable con una consulta que use
    -- otra variable, así que el siguiente periodo se toma de esta tabla y se borra al terminar cada vuelta.
    TRUNCATE TABLE dbo.stg_ordenes_pendientes;
    INSERT INTO dbo.stg_ordenes_pendientes (orden) SELECT DISTINCT orden FROM dbo.stg_programa_observado;

    SET @orden = (SELECT MIN(orden) FROM dbo.stg_ordenes_pendientes);
    WHILE @orden IS NOT NULL
    BEGIN
        -- 1) Cerrar la versión vigente de los programas que cambiaron en este periodo
        UPDATE d
        SET hasta_orden = @orden, es_vigente = 0, actualizado_en = SYSUTCDATETIME()
        FROM dbo.dim_programa AS d
        JOIN dbo.stg_programa_observado AS s
          ON s.codigo_inei = d.codigo_inei AND s.codigo_siu_programa = d.codigo_siu_programa AND s.orden = @orden
        WHERE d.es_vigente = 1 AND d.id_programa > 0
          AND (ISNULL(d.nombre_programa, '') <> ISNULL(s.nombre_programa, '')
               OR ISNULL(d.codigo_grupo_3, '') <> ISNULL(s.codigo_grupo_3, '')
               OR ISNULL(d.nivel_academico, '') <> ISNULL(s.nivel_academico, ''));

        -- 2) Abrir una versión para los programas sin versión vigente (nuevos o recién cerrados)
        INSERT INTO dbo.dim_programa (id_programa, codigo_inei, codigo_siu_programa, nivel_academico, nombre_programa,
                                      codigo_grupo_3, nombre_grupo_3, desde_orden, hasta_orden, es_vigente,
                                      en_oferta_vigente, duracion_anios, modalidad_estudio, actualizado_en, creado_en)
        SELECT m.max_id + ROW_NUMBER() OVER (ORDER BY s.codigo_inei, s.codigo_siu_programa), s.codigo_inei,
               s.codigo_siu_programa, s.nivel_academico, s.nombre_programa, s.codigo_grupo_3, s.nombre_grupo_3,
               @orden, NULL, 1, 0, NULL, NULL, SYSUTCDATETIME(), SYSUTCDATETIME()
        FROM dbo.stg_programa_observado AS s
        CROSS JOIN (SELECT CASE WHEN MAX(id_programa) > 0 THEN MAX(id_programa) ELSE 0 END AS max_id
                    FROM dbo.dim_programa) AS m
        WHERE s.orden = @orden
          AND NOT EXISTS (SELECT 1 FROM dbo.dim_programa AS d
                          WHERE d.codigo_inei = s.codigo_inei AND d.codigo_siu_programa = s.codigo_siu_programa
                            AND d.es_vigente = 1);

        DELETE FROM dbo.stg_ordenes_pendientes WHERE orden = @orden;
        SET @orden = (SELECT MIN(orden) FROM dbo.stg_ordenes_pendientes);
    END;

    -- Último periodo versionado
    IF EXISTS (SELECT 1 FROM dbo.stg_programa_observado)
    BEGIN
        DELETE FROM dbo.ctl_carga WHERE tabla = 'dim_programa';
        INSERT INTO dbo.ctl_carga (tabla, periodo, procesado_en_plata, filas_plata, cargado_en)
        SELECT 'dim_programa', CAST(MAX(orden) AS varchar(12)), NULL, COUNT_BIG(*), SYSUTCDATETIME()
        FROM dbo.stg_programa_observado;
    END;

    -- Atributos actuales desde la oferta vigente (solo en la versión vigente)
    UPDATE dbo.dim_programa
    SET en_oferta_vigente = 0, duracion_anios = NULL, modalidad_estudio = NULL
    WHERE en_oferta_vigente = 1;

    UPDATE d
    SET en_oferta_vigente = 1, duracion_anios = o.duracion, modalidad_estudio = o.modalidad,
        actualizado_en = SYSUTCDATETIME()
    FROM dbo.dim_programa AS d
    JOIN (SELECT codigo_inei, codigo_siu_programa, MAX(programa_duracion) AS duracion,
                 MAX(local_modalidad_estudio) AS modalidad
          FROM LH_Plata.dbo.tuni_oferta_universitaria
          GROUP BY codigo_inei, codigo_siu_programa) AS o
      ON o.codigo_inei = d.codigo_inei AND o.codigo_siu_programa = d.codigo_siu_programa
    WHERE d.es_vigente = 1 AND d.id_programa > 0;
END;

GO