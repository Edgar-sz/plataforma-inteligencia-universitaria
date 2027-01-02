/* =====================================================================================================
   WH_Oro_BI · 03_hechos.sql
   Carga incremental de los hechos desde LH_Plata. Ejecutar después de 02_dimensiones.sql.

   Cómo decide qué cargar (igual para todos los hechos)
     Plata reemplaza periodos completos y marca cada fila con _procesado_en. Por cada periodo se compara
     MAX(_procesado_en) de Plata con lo guardado en ctl_carga:
       - periodo que no está en ctl_carga            -> 'nuevo'    (se inserta)
       - periodo con otra marca de Plata              -> 'recargar' (se borra y se vuelve a insertar)
       - periodo en ctl_carga que ya no está en Plata -> 'borrar'
     Los periodos sin cambios no se tocan. Borrado, inserción y control van en una sola transacción.
     También se recarga un periodo con filas sin llave (-1 en carrera, local o programa) si después de cargarlo
     apareció una llave nueva en esa dimensión (creado_en), por ejemplo una carrera recién homologada.
     Oro guarda solo desde 2022: los periodos anteriores de Plata no se leen y, si ya estaban, salen como 'borrar'.
   ===================================================================================================== */

/* Guarda en ctl_carga la marca de Plata de los periodos cargados en esta corrida. */
CREATE   PROCEDURE dbo.sp_cerrar_periodos @tabla varchar(40)
AS
BEGIN
    SET NOCOUNT ON;
    DELETE FROM dbo.ctl_carga
    WHERE tabla = @tabla
      AND periodo IN (SELECT periodo FROM dbo.ctl_periodos_pendientes WHERE tabla = @tabla);

    INSERT INTO dbo.ctl_carga (tabla, periodo, procesado_en_plata, filas_plata, cargado_en)
    SELECT tabla, periodo, procesado_en_plata, filas_plata, SYSUTCDATETIME()
    FROM dbo.ctl_periodos_pendientes
    WHERE tabla = @tabla AND accion <> 'borrar';
END;

GO