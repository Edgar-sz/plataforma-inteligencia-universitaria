/* ---------- Docente ---------- */
CREATE   PROCEDURE dbo.sp_cargar_fact_docente
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @tabla varchar(40) = 'fact_docente';

    DELETE FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla;
    INSERT INTO dbo.ctl_periodos_pendientes (tabla, periodo, accion, procesado_en_plata, filas_plata)
    SELECT @tabla, COALESCE(p.periodo, c.periodo),
           CASE WHEN p.periodo IS NULL THEN 'borrar' WHEN c.periodo IS NULL THEN 'nuevo' ELSE 'recargar' END,
           p.procesado_en, p.filas
    FROM (SELECT _periodo AS periodo, MAX(_procesado_en) AS procesado_en, COUNT_BIG(*) AS filas
          FROM LH_Plata.dbo.tuni_docente WHERE _periodo >= '2022' GROUP BY _periodo) AS p
    FULL OUTER JOIN (SELECT periodo, procesado_en_plata FROM dbo.ctl_carga WHERE tabla = @tabla) AS c
      ON c.periodo = p.periodo
    WHERE p.periodo IS NULL OR c.periodo IS NULL OR c.procesado_en_plata <> p.procesado_en;

    IF NOT EXISTS (SELECT 1 FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla) RETURN;

    BEGIN TRANSACTION;
    DELETE FROM dbo.fact_docente
    WHERE _periodo IN (SELECT periodo FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla);

    INSERT INTO dbo.fact_docente (codigo_periodo, codigo_inei, nivel_academico, guid_persona, sexo, anio_nacimiento,
                                  nacionalidad, departamento_nacimiento, tipo_grado_titulo, pais_grado,
                                  condicion_laboral, categoria_docente, regimen_dedicacion, nivel_investigador,
                                  _periodo)
    SELECT d.periodo_estandar, d.codigo_inei, d.nivel_academico, d.guid_persona, d.sexo, d.anio_nacimiento,
           d.nacionalidad, d.departamento_nacimiento, d.tipo_grado_titulo, d.pais_entidad, d.condicion_laboral,
           d.categoria_docente, d.regimen_dedicacion, d.nivel_investigador, d._periodo
    FROM LH_Plata.dbo.tuni_docente AS d
    JOIN dbo.ctl_periodos_pendientes AS pp ON pp.tabla = @tabla AND pp.periodo = d._periodo AND pp.accion <> 'borrar';

    EXEC dbo.sp_cerrar_periodos @tabla;
    COMMIT TRANSACTION;
END;

GO