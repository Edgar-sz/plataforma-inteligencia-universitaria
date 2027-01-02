CREATE   PROCEDURE dbo.sp_cargar_oro
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @run_id varchar(36) = CAST(NEWID() AS varchar(36));
    DECLARE @paso varchar(60), @inicio datetime2(6), @detalle varchar(2000);

    BEGIN TRY
        SET @paso = 'dim_periodo';     SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_dim_periodo;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        SET @paso = 'dim_universidad'; SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_dim_universidad;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        SET @paso = 'dim_local';       SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_dim_local;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        SET @paso = 'dim_carrera';     SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_dim_carrera;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        SET @paso = 'dim_programa';    SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_dim_programa;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        -- El detalle usa el nombre literal: Fabric no permite asignar una variable con una consulta que use otra.
        SET @paso = 'fact_matricula';  SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_matricula;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_matricula');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'fact_ingreso';    SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_ingreso;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_ingreso');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'fact_postulacion'; SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_postulacion;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_postulacion');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'fact_egreso';     SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_egreso;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_egreso');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'fact_docente';    SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_docente;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_docente');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'fact_oferta';     SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_cargar_fact_oferta;
        SET @detalle = (SELECT STRING_AGG(accion + ' ' + periodo, ', ') FROM dbo.ctl_periodos_pendientes
                        WHERE tabla = 'fact_oferta');
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', @detalle, @inicio;

        SET @paso = 'semestre_ingreso'; SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_calcular_semestre_ingreso;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;

        SET @paso = 'marcas_periodo';  SET @inicio = SYSUTCDATETIME();
        EXEC dbo.sp_actualizar_marcas_periodo;
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'OK', NULL, @inicio;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        SET @detalle = LEFT(ERROR_MESSAGE(), 2000);
        EXEC dbo.sp_registrar_paso @run_id, @paso, 'ERROR', @detalle, @inicio;
        THROW;
    END CATCH;
END;

GO