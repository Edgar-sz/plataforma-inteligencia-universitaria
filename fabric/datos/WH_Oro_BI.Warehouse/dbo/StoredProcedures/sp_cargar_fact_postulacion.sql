/* ---------- Postulación ---------- */
CREATE   PROCEDURE dbo.sp_cargar_fact_postulacion
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @tabla varchar(40) = 'fact_postulacion';

    DELETE FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla;
    INSERT INTO dbo.ctl_periodos_pendientes (tabla, periodo, accion, procesado_en_plata, filas_plata)
    SELECT @tabla, COALESCE(p.periodo, c.periodo),
           CASE WHEN p.periodo IS NULL THEN 'borrar' WHEN c.periodo IS NULL THEN 'nuevo' ELSE 'recargar' END,
           p.procesado_en, p.filas
    FROM (SELECT _periodo AS periodo, MAX(_procesado_en) AS procesado_en, COUNT_BIG(*) AS filas
          FROM LH_Plata.dbo.tuni_postulante WHERE _periodo >= '2022' GROUP BY _periodo) AS p
    FULL OUTER JOIN (SELECT periodo, procesado_en_plata, cargado_en FROM dbo.ctl_carga WHERE tabla = @tabla) AS c
      ON c.periodo = p.periodo
    LEFT JOIN (SELECT _periodo,                      -- periodos con filas sin llave (-1)
                      MAX(CASE WHEN id_carrera = -1 THEN 1 ELSE 0 END) AS sin_carrera,
                      MAX(CASE WHEN id_local = -1 THEN 1 ELSE 0 END) AS sin_local,
                      MAX(CASE WHEN id_programa = -1 THEN 1 ELSE 0 END) AS sin_programa
               FROM dbo.fact_postulacion GROUP BY _periodo) AS f
      ON f._periodo = c.periodo
    CROSS JOIN (SELECT (SELECT MAX(creado_en) FROM dbo.dim_carrera) AS carrera_nueva,
                       (SELECT MAX(creado_en) FROM dbo.dim_local) AS local_nuevo,
                       (SELECT MAX(creado_en) FROM dbo.dim_programa) AS programa_nuevo) AS n
    WHERE p.periodo IS NULL OR c.periodo IS NULL OR c.procesado_en_plata <> p.procesado_en
       -- o apareció una llave nueva después de cargar un periodo que tiene filas en -1
       OR (f.sin_carrera = 1 AND n.carrera_nueva > c.cargado_en)
       OR (f.sin_local = 1 AND n.local_nuevo > c.cargado_en)
       OR (f.sin_programa = 1 AND n.programa_nuevo > c.cargado_en);

    IF NOT EXISTS (SELECT 1 FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla) RETURN;

    BEGIN TRANSACTION;
    DELETE FROM dbo.fact_postulacion
    WHERE _periodo IN (SELECT periodo FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla);

    INSERT INTO dbo.fact_postulacion (codigo_periodo, codigo_inei, nivel_academico, id_local,
                                      id_carrera, id_programa, modalidad_ingreso, modalidad_ingreso_grupo,
                                      es_ingresante, guid_persona, sexo, anio_nacimiento, nacionalidad,
                                      departamento_nacimiento, _periodo)
    SELECT CASE WHEN s.periodo_estandarizado LIKE s._periodo + '-[12]' THEN s.periodo_estandarizado ELSE s._periodo + '-0' END,
           s.codigo_inei, s.nivel_academico,
           COALESCE(l.id_local, -1), COALESCE(c.id_carrera, -1), COALESCE(pr.id_programa, -1),
           s.modalidad_ingreso, s.modalidad_ingreso_grupo, s.es_ingresante, s.guid_persona, s.sexo,
           s.anio_nacimiento, s.nacionalidad, s.departamento_nacimiento, s._periodo
    FROM LH_Plata.dbo.tuni_postulante AS s
    JOIN dbo.ctl_periodos_pendientes AS pp ON pp.tabla = @tabla AND pp.periodo = s._periodo AND pp.accion <> 'borrar'
    LEFT JOIN dbo.dim_periodo AS pe ON pe.codigo_periodo = CASE WHEN s.periodo_estandarizado LIKE s._periodo + '-[12]' THEN s.periodo_estandarizado ELSE s._periodo + '-0' END
    LEFT JOIN dbo.dim_local AS l ON l.codigo_inei = s.codigo_inei AND l.codigo_local = s.codigo_siu_filial
    LEFT JOIN dbo.dim_carrera AS c
           ON c.nivel_academico = s.nivel_academico AND c.codigo_grupo_3 = s.codigo_grupo_3_primera_opcion
          AND c.nombre_programa = s.nombre_programa_primera_opcion
    LEFT JOIN dbo.dim_programa AS pr
           ON pr.codigo_inei = s.codigo_inei AND pr.codigo_siu_programa = s.codigo_siu_programa_primera_opcion
          AND pr.desde_orden <= pe.orden AND (pr.hasta_orden IS NULL OR pe.orden < pr.hasta_orden);

    EXEC dbo.sp_cerrar_periodos @tabla;
    COMMIT TRANSACTION;
END;

GO