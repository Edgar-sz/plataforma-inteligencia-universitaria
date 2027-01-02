/* =====================================================================================================
   WH_Oro_BI · 04_orquestador.sql
   dbo.sp_cargar_oro ejecuta la carga completa de Oro en orden y deja un registro por paso en log_carga_oro.
   En el pipeline va después de NB_Plata y NB_ClasificadorINEI_Match (actividad "Procedimiento almacenado").

   Orden: dimensiones (periodo, universidad, local, carrera, programa) -> hechos -> semestre de ingreso -> marcas.
   Si un paso falla: se deshace la transacción abierta, se registra el error y el procedimiento falla.
   Como cada hecho guarda su avance en ctl_carga, la siguiente corrida solo carga lo que faltó.
   ===================================================================================================== */

CREATE   PROCEDURE dbo.sp_registrar_paso
    @run_id varchar(36), @paso varchar(60), @estado varchar(10), @detalle varchar(2000), @inicio datetime2(6)
AS
BEGIN
    SET NOCOUNT ON;
    INSERT INTO dbo.log_carga_oro (run_id, paso, estado, detalle, inicio, fin)
    VALUES (@run_id, @paso, @estado, @detalle, @inicio, SYSUTCDATETIME());
END;

GO