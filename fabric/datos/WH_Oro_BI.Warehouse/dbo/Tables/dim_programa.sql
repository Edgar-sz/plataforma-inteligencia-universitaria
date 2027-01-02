CREATE TABLE [dbo].[dim_programa] (
    [id_programa]         INT           NOT NULL,
    [codigo_inei]         VARCHAR (12)  NOT NULL,
    [codigo_siu_programa] VARCHAR (10)  NOT NULL,
    [nivel_academico]     VARCHAR (40)  NULL,
    [nombre_programa]     VARCHAR (300) NULL,
    [codigo_grupo_3]      VARCHAR (3)   NULL,
    [nombre_grupo_3]      VARCHAR (160) NULL,
    [desde_orden]         INT           NOT NULL,
    [hasta_orden]         INT           NULL,
    [es_vigente]          BIT           NOT NULL,
    [en_oferta_vigente]   BIT           NOT NULL,
    [duracion_anios]      FLOAT (53)    NULL,
    [modalidad_estudio]   VARCHAR (60)  NULL,
    [actualizado_en]      DATETIME2 (6) NOT NULL,
    [creado_en]           DATETIME2 (6) NULL
);


GO

ALTER TABLE [dbo].[dim_programa]
    ADD CONSTRAINT [PK_dim_programa] PRIMARY KEY NONCLUSTERED ([id_programa] ASC) NOT ENFORCED;


GO