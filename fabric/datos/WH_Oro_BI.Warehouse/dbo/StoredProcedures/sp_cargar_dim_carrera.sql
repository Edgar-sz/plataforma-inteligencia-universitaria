CREATE   PROCEDURE dbo.sp_cargar_dim_carrera
AS
BEGIN
    SET NOCOUNT ON;

    WITH campos AS (         -- jerarquía de campos del clasificador INEI más reciente, por campo de 3 dígitos
        SELECT codigo_campo_amplio, nombre_campo_amplio, codigo_campo_especifico, nombre_campo_especifico,
               codigo_campo_detallado, nombre_campo_detallado
        FROM LH_Plata.dbo.inei_clasificador_campos
        WHERE anio_clasificador = (SELECT MAX(anio_clasificador) FROM LH_Plata.dbo.inei_clasificador_campos)
    ),
    fuente AS (
        SELECT e.nivel_academico, e.codigo_grupo_3, e.nombre_programa, e.codigo_programa_homologado,
               e.nombre_programa_homologado, e.familia_carrera, c.codigo_campo_amplio, c.nombre_campo_amplio,
               c.codigo_campo_especifico, c.nombre_campo_especifico, c.nombre_campo_detallado,
               e.resultado, e.decision_origen, e.confianza_decision
        FROM LH_Plata.dbo.inei_equivalencia_programas AS e
        LEFT JOIN campos AS c ON c.codigo_campo_detallado = e.codigo_grupo_3
    ),
    con_id AS (
        SELECT f.*,
               COALESCE(t.id_carrera,
                        m.max_id + ROW_NUMBER() OVER (PARTITION BY CASE WHEN t.id_carrera IS NULL THEN 1 ELSE 0 END
                                                      ORDER BY f.nivel_academico, f.codigo_grupo_3, f.nombre_programa))
                   AS id_carrera
        FROM fuente AS f
        LEFT JOIN dbo.dim_carrera AS t
               ON t.nivel_academico = f.nivel_academico AND t.codigo_grupo_3 = f.codigo_grupo_3
              AND t.nombre_programa = f.nombre_programa
        CROSS JOIN (SELECT CASE WHEN MAX(id_carrera) > 0 THEN MAX(id_carrera) ELSE 0 END AS max_id
                    FROM dbo.dim_carrera) AS m
    )
    MERGE dbo.dim_carrera AS t
    USING con_id AS s
    ON t.nivel_academico = s.nivel_academico AND t.codigo_grupo_3 = s.codigo_grupo_3
       AND t.nombre_programa = s.nombre_programa
    WHEN MATCHED THEN UPDATE SET
        codigo_programa_homologado = s.codigo_programa_homologado,
        nombre_programa_homologado = s.nombre_programa_homologado, familia_carrera = s.familia_carrera,
        codigo_campo_amplio = s.codigo_campo_amplio, nombre_campo_amplio = s.nombre_campo_amplio,
        codigo_campo_especifico = s.codigo_campo_especifico, nombre_campo_especifico = s.nombre_campo_especifico,
        nombre_campo_detallado = s.nombre_campo_detallado, resultado_homologacion = s.resultado,
        decision_origen = s.decision_origen, confianza_decision = s.confianza_decision,
        actualizado_en = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN INSERT (id_carrera, nivel_academico, codigo_grupo_3, nombre_programa,
                                  codigo_programa_homologado, nombre_programa_homologado, familia_carrera,
                                  codigo_campo_amplio, nombre_campo_amplio, codigo_campo_especifico,
                                  nombre_campo_especifico, nombre_campo_detallado, resultado_homologacion,
                                  decision_origen, confianza_decision, actualizado_en, creado_en)
        VALUES (s.id_carrera, s.nivel_academico, s.codigo_grupo_3, s.nombre_programa, s.codigo_programa_homologado,
                s.nombre_programa_homologado, s.familia_carrera, s.codigo_campo_amplio, s.nombre_campo_amplio,
                s.codigo_campo_especifico, s.nombre_campo_especifico, s.nombre_campo_detallado, s.resultado,
                s.decision_origen, s.confianza_decision, SYSUTCDATETIME(), SYSUTCDATETIME());
END;

GO