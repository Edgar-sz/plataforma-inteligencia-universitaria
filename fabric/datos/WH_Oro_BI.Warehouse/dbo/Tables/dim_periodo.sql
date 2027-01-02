CREATE TABLE [dbo].[dim_periodo] (
    [codigo_periodo]          VARCHAR (7)  NOT NULL,
    [tipo_periodo]            VARCHAR (12) NOT NULL,
    [anio]                    SMALLINT     NOT NULL,
    [semestre]                SMALLINT     NOT NULL,
    [orden]                   INT          NOT NULL,
    [en_ventana_comun]        BIT          NOT NULL,
    [universidades_matricula] INT          NULL,
    [es_incompleto]           BIT          NOT NULL
);


GO

ALTER TABLE [dbo].[dim_periodo]
    ADD CONSTRAINT [PK_dim_periodo] PRIMARY KEY NONCLUSTERED ([codigo_periodo] ASC) NOT ENFORCED;


GO