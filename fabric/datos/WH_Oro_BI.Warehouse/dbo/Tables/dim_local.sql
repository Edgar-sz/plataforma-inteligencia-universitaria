CREATE TABLE [dbo].[dim_local] (
    [id_local]       INT           NOT NULL,
    [codigo_inei]    VARCHAR (12)  NOT NULL,
    [codigo_local]   VARCHAR (10)  NOT NULL,
    [tipo_ubicacion] VARCHAR (8)   NULL,
    [es_principal]   BIT           NULL,
    [departamento]   VARCHAR (40)  NULL,
    [provincia]      VARCHAR (80)  NULL,
    [distrito]       VARCHAR (80)  NULL,
    [codigo_ubigeo]  VARCHAR (6)   NULL,
    [latitud]        FLOAT (53)    NULL,
    [longitud]       FLOAT (53)    NULL,
    [actualizado_en] DATETIME2 (6) NOT NULL,
    [creado_en]      DATETIME2 (6) NULL
);


GO

ALTER TABLE [dbo].[dim_local]
    ADD CONSTRAINT [PK_dim_local] PRIMARY KEY NONCLUSTERED ([id_local] ASC) NOT ENFORCED;


GO