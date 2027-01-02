CREATE TABLE [dbo].[dim_carrera] (
    [id_carrera]                 INT           NOT NULL,
    [nivel_academico]            VARCHAR (40)  NOT NULL,
    [codigo_grupo_3]             VARCHAR (3)   NOT NULL,
    [nombre_programa]            VARCHAR (300) NOT NULL,
    [codigo_programa_homologado] VARCHAR (12)  NULL,
    [nombre_programa_homologado] VARCHAR (300) NULL,
    [familia_carrera]            VARCHAR (60)  NULL,
    [codigo_campo_amplio]        VARCHAR (1)   NULL,
    [nombre_campo_amplio]        VARCHAR (120) NULL,
    [codigo_campo_especifico]    VARCHAR (2)   NULL,
    [nombre_campo_especifico]    VARCHAR (120) NULL,
    [nombre_campo_detallado]     VARCHAR (160) NULL,
    [resultado_homologacion]     VARCHAR (40)  NULL,
    [decision_origen]            VARCHAR (20)  NULL,
    [confianza_decision]         VARCHAR (10)  NULL,
    [actualizado_en]             DATETIME2 (6) NOT NULL,
    [creado_en]                  DATETIME2 (6) NULL
);


GO

ALTER TABLE [dbo].[dim_carrera]
    ADD CONSTRAINT [PK_dim_carrera] PRIMARY KEY NONCLUSTERED ([id_carrera] ASC) NOT ENFORCED;


GO