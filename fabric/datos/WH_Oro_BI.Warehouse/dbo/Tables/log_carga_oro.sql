CREATE TABLE [dbo].[log_carga_oro] (
    [run_id]  VARCHAR (36)   NOT NULL,
    [paso]    VARCHAR (60)   NOT NULL,
    [estado]  VARCHAR (10)   NOT NULL,
    [detalle] VARCHAR (2000) NULL,
    [inicio]  DATETIME2 (6)  NOT NULL,
    [fin]     DATETIME2 (6)  NOT NULL
);


GO