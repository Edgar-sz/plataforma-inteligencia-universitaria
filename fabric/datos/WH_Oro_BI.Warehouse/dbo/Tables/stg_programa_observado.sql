CREATE TABLE [dbo].[stg_programa_observado] (
    [codigo_inei]         VARCHAR (12)  NOT NULL,
    [codigo_siu_programa] VARCHAR (10)  NOT NULL,
    [orden]               INT           NOT NULL,
    [nivel_academico]     VARCHAR (40)  NULL,
    [nombre_programa]     VARCHAR (300) NULL,
    [codigo_grupo_3]      VARCHAR (3)   NULL,
    [nombre_grupo_3]      VARCHAR (160) NULL
);


GO