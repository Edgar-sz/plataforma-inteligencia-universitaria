/* ---------- Oferta vigente ----------
   Plata la reemplaza completa en cada corrida (un solo _periodo, 'Sin Periodo'); aquí también. */
CREATE   PROCEDURE dbo.sp_cargar_fact_oferta
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @tabla varchar(40) = 'fact_oferta';

    DELETE FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla;
    INSERT INTO dbo.ctl_periodos_pendientes (tabla, periodo, accion, procesado_en_plata, filas_plata)
    SELECT @tabla, COALESCE(p.periodo, c.periodo),
           CASE WHEN p.periodo IS NULL THEN 'borrar' WHEN c.periodo IS NULL THEN 'nuevo' ELSE 'recargar' END,
           p.procesado_en, p.filas
    FROM (SELECT _periodo AS periodo, MAX(_procesado_en) AS procesado_en, COUNT_BIG(*) AS filas
          FROM LH_Plata.dbo.tuni_oferta_universitaria GROUP BY _periodo) AS p
    FULL OUTER JOIN (SELECT periodo, procesado_en_plata FROM dbo.ctl_carga WHERE tabla = @tabla) AS c
      ON c.periodo = p.periodo
    WHERE p.periodo IS NULL OR c.periodo IS NULL OR c.procesado_en_plata <> p.procesado_en;

    IF NOT EXISTS (SELECT 1 FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla) RETURN;

    BEGIN TRANSACTION;
    DELETE FROM dbo.fact_oferta;

    INSERT INTO dbo.fact_oferta (codigo_inei, nivel_academico, id_local, id_carrera, id_programa, duracion_anios,
                                 tipo_autorizacion_local, modalidad_estudio, _periodo)
    SELECT o.codigo_inei, o.programa_nivel_academico,
           COALESCE(l.id_local, -1), COALESCE(c.id_carrera, -1), COALESCE(pr.id_programa, -1),
           o.programa_duracion, o.programa_tipo_autorizacion_local, o.local_modalidad_estudio, o._periodo
    FROM LH_Plata.dbo.tuni_oferta_universitaria AS o
    LEFT JOIN dbo.dim_local AS l ON l.codigo_inei = o.codigo_inei AND l.codigo_local = o.codigo_local
    LEFT JOIN dbo.dim_carrera AS c
           ON c.nivel_academico = o.programa_nivel_academico AND c.codigo_grupo_3 = o.codigo_grupo_3
          AND c.nombre_programa = o.nombre_programa
    LEFT JOIN dbo.dim_programa AS pr
           ON pr.codigo_inei = o.codigo_inei AND pr.codigo_siu_programa = o.codigo_siu_programa
          AND pr.es_vigente = 1 AND pr.id_programa > 0;

    EXEC dbo.sp_cerrar_periodos @tabla;
    COMMIT TRANSACTION;
END;

GO