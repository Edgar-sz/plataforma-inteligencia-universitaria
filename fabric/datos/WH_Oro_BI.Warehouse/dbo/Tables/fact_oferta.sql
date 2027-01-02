CREATE TABLE [dbo].[fact_oferta] (
    [codigo_inei]             VARCHAR (12) NOT NULL,
    [nivel_academico]         VARCHAR (40) NULL,
    [id_local]                INT          NOT NULL,
    [id_carrera]              INT          NOT NULL,
    [id_programa]             INT          NOT NULL,
    [duracion_anios]          FLOAT (53)   NULL,
    [tipo_autorizacion_local] VARCHAR (40) NULL,
    [modalidad_estudio]       VARCHAR (60) NULL,
    [_periodo]                VARCHAR (12) NOT NULL
);


GO