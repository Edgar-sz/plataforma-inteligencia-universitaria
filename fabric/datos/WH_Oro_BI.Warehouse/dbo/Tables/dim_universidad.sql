CREATE TABLE [dbo].[dim_universidad] (
    [codigo_inei]               VARCHAR (12)  NOT NULL,
    [nombre_universidad]        VARCHAR (200) NULL,
    [tipo_entidad]              VARCHAR (60)  NULL,
    [tipo_gestion]              VARCHAR (20)  NULL,
    [tipo_constitucion]         VARCHAR (60)  NULL,
    [licencia]                  VARCHAR (40)  NULL,
    [fecha_resolucion_licencia] DATE          NULL,
    [anios_licenciamiento]      SMALLINT      NULL,
    [actualizado_en]            DATETIME2 (6) NOT NULL
);


GO

ALTER TABLE [dbo].[dim_universidad]
    ADD CONSTRAINT [PK_dim_universidad] PRIMARY KEY NONCLUSTERED ([codigo_inei] ASC) NOT ENFORCED;


GO