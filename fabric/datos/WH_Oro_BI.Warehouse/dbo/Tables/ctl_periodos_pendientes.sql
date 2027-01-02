CREATE TABLE [dbo].[ctl_periodos_pendientes] (
    [tabla]              VARCHAR (40)  NOT NULL,
    [periodo]            VARCHAR (12)  NOT NULL,
    [accion]             VARCHAR (10)  NOT NULL,
    [procesado_en_plata] DATETIME2 (6) NULL,
    [filas_plata]        BIGINT        NULL
);


GO