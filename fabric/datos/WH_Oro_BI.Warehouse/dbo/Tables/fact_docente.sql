CREATE TABLE [dbo].[fact_docente] (
    [codigo_periodo]          VARCHAR (7)  NOT NULL,
    [codigo_inei]             VARCHAR (12) NOT NULL,
    [nivel_academico]         VARCHAR (40) NULL,
    [guid_persona]            VARCHAR (40) NOT NULL,
    [sexo]                    VARCHAR (12) NULL,
    [anio_nacimiento]         SMALLINT     NULL,
    [nacionalidad]            VARCHAR (60) NULL,
    [departamento_nacimiento] VARCHAR (40) NULL,
    [tipo_grado_titulo]       VARCHAR (40) NULL,
    [pais_grado]              VARCHAR (60) NULL,
    [condicion_laboral]       VARCHAR (40) NULL,
    [categoria_docente]       VARCHAR (60) NULL,
    [regimen_dedicacion]      VARCHAR (40) NULL,
    [nivel_investigador]      VARCHAR (40) NULL,
    [_periodo]                VARCHAR (10) NOT NULL
);


GO