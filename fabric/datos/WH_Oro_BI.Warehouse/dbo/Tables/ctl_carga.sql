CREATE TABLE [dbo].[ctl_carga] (
    [tabla]              VARCHAR (40)  NOT NULL,
    [periodo]            VARCHAR (12)  NOT NULL,
    [procesado_en_plata] DATETIME2 (6) NULL,
    [filas_plata]        BIGINT        NULL,
    [cargado_en]         DATETIME2 (6) NOT NULL
);


GO