CREATE TABLE [dbo].[fact_postulacion] (
    [codigo_periodo]          VARCHAR (7)   NOT NULL,
    [codigo_inei]             VARCHAR (12)  NOT NULL,
    [nivel_academico]         VARCHAR (40)  NULL,
    [id_local]                INT           NOT NULL,
    [id_carrera]              INT           NOT NULL,
    [id_programa]             INT           NOT NULL,
    [modalidad_ingreso]       VARCHAR (120) NULL,
    [modalidad_ingreso_grupo] VARCHAR (60)  NULL,
    [es_ingresante]           BIT           NULL,
    [guid_persona]            VARCHAR (40)  NOT NULL,
    [sexo]                    VARCHAR (12)  NULL,
    [anio_nacimiento]         SMALLINT      NULL,
    [nacionalidad]            VARCHAR (60)  NULL,
    [departamento_nacimiento] VARCHAR (40)  NULL,
    [_periodo]                VARCHAR (10)  NOT NULL
);


GO