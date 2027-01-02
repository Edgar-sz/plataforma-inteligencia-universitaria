CREATE   PROCEDURE dbo.sp_cargar_dim_local
AS
BEGIN
    SET NOCOUNT ON;

    WITH fuentes AS (        -- prioridad: oferta (trae coordenadas) > matrícula > filiales > local de egreso
                             -- los códigos de filial (ingreso, postulación) casi no coinciden con los de local
        SELECT codigo_inei, codigo_local, local_es_principal AS es_principal, local_departamento AS departamento,
               local_provincia AS provincia, local_distrito AS distrito, codigo_ubigeo_inei_local AS ubigeo,
               local_latitud_ubicacion AS latitud, local_longitud_ubicacion AS longitud, 1 AS prioridad,
               COUNT_BIG(*) AS filas
        FROM LH_Plata.dbo.tuni_oferta_universitaria
        GROUP BY codigo_inei, codigo_local, local_es_principal, local_departamento, local_provincia, local_distrito,
                 codigo_ubigeo_inei_local, local_latitud_ubicacion, local_longitud_ubicacion
        UNION ALL
        SELECT codigo_inei, codigo_local, es_local_principal, departamento_local, provincia_local, distrito_local,
               codigo_ubigeo_inei_local, NULL, NULL, 2, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_matriculado
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, codigo_local, es_local_principal, departamento_local, provincia_local, distrito_local,
                 codigo_ubigeo_inei_local
        UNION ALL
        SELECT codigo_inei, codigo_siu_filial, es_sede_principal, departamento_filial, provincia_filial,
               NULL, NULL, NULL, NULL, 3, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_ingresante
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, codigo_siu_filial, es_sede_principal, departamento_filial, provincia_filial
        UNION ALL
        SELECT codigo_inei, codigo_siu_filial, es_sede_principal, departamento_filial, provincia_filial,
               NULL, NULL, NULL, NULL, 3, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_postulante
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, codigo_siu_filial, es_sede_principal, departamento_filial, provincia_filial
        UNION ALL
        SELECT codigo_inei, local_egreso, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 4, COUNT_BIG(*)
        FROM LH_Plata.dbo.tuni_egresado
        WHERE _periodo >= '2022'
        GROUP BY codigo_inei, local_egreso
    ),
    elegido AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY codigo_inei, codigo_local ORDER BY prioridad, filas DESC) AS rn
        FROM fuentes
        WHERE codigo_local IS NOT NULL
    ),
    con_id AS (              -- id existente o el siguiente libre para los locales nuevos
        SELECT e.*,
               COALESCE(t.id_local,
                        m.max_id + ROW_NUMBER() OVER (PARTITION BY CASE WHEN t.id_local IS NULL THEN 1 ELSE 0 END
                                                      ORDER BY e.codigo_inei, e.codigo_local)) AS id_local
        FROM elegido AS e
        LEFT JOIN dbo.dim_local AS t ON t.codigo_inei = e.codigo_inei AND t.codigo_local = e.codigo_local
        CROSS JOIN (SELECT CASE WHEN MAX(id_local) > 0 THEN MAX(id_local) ELSE 0 END AS max_id
                    FROM dbo.dim_local) AS m
        WHERE e.rn = 1
    )
    MERGE dbo.dim_local AS t
    USING con_id AS s
    ON t.codigo_inei = s.codigo_inei AND t.codigo_local = s.codigo_local
    WHEN MATCHED THEN UPDATE SET
        tipo_ubicacion = CASE WHEN s.prioridad = 3 THEN 'filial' ELSE 'local' END, es_principal = s.es_principal, departamento = s.departamento, provincia = s.provincia, distrito = s.distrito,
        codigo_ubigeo = s.ubigeo, latitud = s.latitud, longitud = s.longitud, actualizado_en = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN INSERT (id_local, codigo_inei, codigo_local, tipo_ubicacion, es_principal, departamento,
                                  provincia, distrito, codigo_ubigeo, latitud, longitud, actualizado_en, creado_en)
        VALUES (s.id_local, s.codigo_inei, s.codigo_local, CASE WHEN s.prioridad = 3 THEN 'filial' ELSE 'local' END,
                s.es_principal, s.departamento, s.provincia, s.distrito, s.ubigeo, s.latitud, s.longitud,
                SYSUTCDATETIME(), SYSUTCDATETIME());
END;

GO