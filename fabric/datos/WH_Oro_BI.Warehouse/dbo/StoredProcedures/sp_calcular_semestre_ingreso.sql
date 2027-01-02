/* ---------- Semestre de ingreso ----------
   Regla (docs/Decisiones.md, sección 6), en este orden:
     1. postulante: misma persona, universidad, año y programa de primera opción, con es_ingresante = 1;
     2. matrícula: primer periodo de la persona en el mismo año, universidad y programa;
     3. sin dato.
   Se recalcula solo en los años que cambiaron en esta corrida en ingreso, postulación o matrícula. */
CREATE   PROCEDURE dbo.sp_calcular_semestre_ingreso
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE i
    SET codigo_periodo = COALESCE(p.periodo, m.periodo, i._periodo + '-0'),
        fuente_semestre_ingreso = CASE WHEN p.periodo IS NOT NULL THEN 'postulante'
                                       WHEN m.periodo IS NOT NULL THEN 'matricula'
                                       ELSE 'sin dato' END
    FROM dbo.fact_ingreso AS i
    LEFT JOIN (SELECT guid_persona, codigo_inei, _periodo AS anio,
                      codigo_siu_programa_primera_opcion AS codigo_siu_programa,
                      MIN(periodo_estandarizado) AS periodo
               FROM LH_Plata.dbo.tuni_postulante
               WHERE es_ingresante = 1
               GROUP BY guid_persona, codigo_inei, _periodo, codigo_siu_programa_primera_opcion) AS p
           ON p.guid_persona = i.guid_persona AND p.codigo_inei = i.codigo_inei AND p.anio = i._periodo
          AND p.codigo_siu_programa = i.codigo_siu_programa
    LEFT JOIN (SELECT guid_persona, codigo_inei, CAST(anio_periodo AS varchar(4)) AS anio, codigo_siu_programa,
                      MIN(periodo_estandarizado) AS periodo
               FROM LH_Plata.dbo.tuni_matriculado
               WHERE CAST(anio_periodo AS varchar(4)) IN
                     (SELECT LEFT(periodo, 4) FROM dbo.ctl_periodos_pendientes
                      WHERE tabla IN ('fact_ingreso', 'fact_postulacion', 'fact_matricula') AND accion <> 'borrar')
               GROUP BY guid_persona, codigo_inei, anio_periodo, codigo_siu_programa) AS m
           ON m.guid_persona = i.guid_persona AND m.codigo_inei = i.codigo_inei AND m.anio = i._periodo
          AND m.codigo_siu_programa = i.codigo_siu_programa
    WHERE i._periodo IN (SELECT LEFT(periodo, 4) FROM dbo.ctl_periodos_pendientes
                         WHERE tabla IN ('fact_ingreso', 'fact_postulacion', 'fact_matricula') AND accion <> 'borrar');
END;

GO