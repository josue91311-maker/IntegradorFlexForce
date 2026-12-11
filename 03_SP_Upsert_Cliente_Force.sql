-- ==========================================================================================
-- ARCHIVO: 03_SP_Upsert_Cliente_Force.sql
-- PROYECTO: IntegradorFlexForce
-- BASE DE DATOS DESTINO: BDForceGVD
-- OBJETIVO: Insertar o actualizar en cascada un Cliente (cli_Cliente + per_Persona)
--           y su Dirección Principal (dir_Direccion + dir_EntidadDireccion)
--           respetando todas las restricciones CHECK y UNIQUE de BDForceGVD.
-- ==========================================================================================

USE [BDForceGVD]
GO

CREATE OR ALTER PROCEDURE dbo.usp_Sync_UpsertCliente
    -- Parámetros del Cliente
    @ID_Cliente_Origen          int,
    @CodigoCliente              nvarchar(50),
    @TipoPersona                nvarchar(20)  = '3',
    @TipoDocIdentidad           nvarchar(20)  = '1',
    @DocIdentidad               nvarchar(20)  = '',
    @NombreCompleto             nvarchar(255),
    @NombreComercial            nvarchar(255) = NULL,
    @PrimerNombre               nvarchar(100) = '',
    @SegundoNombre              nvarchar(100) = '',
    @ApellidoPaterno            nvarchar(100) = '',
    @ApellidoMaterno            nvarchar(100) = '',
    @CodigoTipoCliente          nvarchar(50)  = 'GENERAL',
    @CodigoCategoriaCliente     nvarchar(50)  = 'CAT_A',
    @CodigoTipoNegocio          nvarchar(50)  = '0',
    @Email                      nvarchar(150) = NULL,
    @Telefono                   nvarchar(50)  = '',
    @Contacto                   nvarchar(150) = '',
    @PuestoContacto             nvarchar(100) = '',
    @ExceptuadoPercepcion       bit           = 0,
    @Observacion                nvarchar(max) = '',
    @EstadoCliente              bit           = 1,
    
    -- Parámetros de la Dirección Principal
    @ID_Direccion_Origen        int,
    @EsPrincipal                bit           = 1,
    @CodigoTipoDireccion        nvarchar(20)  = 'FIS',
    @Direccion                  nvarchar(250) = 'SIN DIRECCION',
    @Referencia                 nvarchar(255) = '',
    @Ubigeo                     nvarchar(10)  = '150101',
    @CodigoDepartamento         nvarchar(10)  = '15',
    @CodigoProvincia            nvarchar(10)  = '01',
    @CodigoDistrito             nvarchar(10)  = '01',
    @Latitud                    decimal(10,8) = 0,
    @Longitud                   decimal(11,8) = 0,
    @EstadoDireccion            bit           = 1,
    
    -- Parámetros de Campos Libres y Características (cli_CamposCliente)
    @Campo1                     nvarchar(255) = NULL,
    @Campo2                     nvarchar(255) = NULL,
    @Campo3                     nvarchar(255) = NULL,
    @Campo4                     nvarchar(255) = NULL,
    @Campo5                     nvarchar(255) = NULL,
    @CaracteristicasJson        nvarchar(max) = NULL,

    -- Descripciones reales de maestros secundarios desde ERP Antiguo (opcionales)
    @CodigoRealCategoriaCliente nvarchar(50)  = NULL,
    @DescripcionCategoriaCliente nvarchar(255) = NULL,
    @DescripcionTipoNegocio     nvarchar(255) = NULL,
    
    -- Parámetro de salida
    @IDClienteGenerado          int OUTPUT
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    BEGIN TRY
        BEGIN TRANSACTION;

        -- -------------------------------------------------------------
        -- PASO 1: RESOLUCIÓN DE CLAVES FORÁNEAS (CATÁLOGOS Y MAESTROS SECUNDARIOS)
        -- -------------------------------------------------------------
        -- 1.A TIPO DE PERSONA (NAT vs JUR según RUC 20... de 11 dígitos)
        IF NOT EXISTS (SELECT 1 FROM cat_TipoPersona)
        BEGIN
            INSERT INTO cat_TipoPersona (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion)
            VALUES ('NAT', 'Persona Natural', 1, GETDATE(), GETDATE()),
                   ('JUR', 'Persona Juridica', 1, GETDATE(), GETDATE());
        END

        DECLARE @DocLimpioEval nvarchar(20) = LTRIM(RTRIM(ISNULL(@DocIdentidad, '')));
        DECLARE @CodTipoPersonaResuelto nvarchar(20) = CASE
            WHEN LEN(@DocLimpioEval) = 11 AND LEFT(@DocLimpioEval, 2) = '20' THEN 'JUR'
            WHEN UPPER(LTRIM(RTRIM(ISNULL(@TipoPersona, '')))) IN ('JUR', '2') THEN 'JUR'
            ELSE 'NAT'
        END;

        DECLARE @IDTipoPersona int;
        SELECT TOP 1 @IDTipoPersona = ID
        FROM cat_TipoPersona
        WHERE Codigo = @CodTipoPersonaResuelto
           OR (@CodTipoPersonaResuelto = 'JUR' AND Descripcion LIKE '%Jur%dica%')
           OR (@CodTipoPersonaResuelto = 'NAT' AND Descripcion LIKE '%Natural%')
        ORDER BY Estado DESC, ID ASC;

        IF @IDTipoPersona IS NULL SELECT TOP 1 @IDTipoPersona = ID FROM cat_TipoPersona WHERE Estado = 1 ORDER BY ID ASC;

        -- 1.B TIPO DE DOCUMENTO DE IDENTIDAD (DNI=1, RUC=6, CE=4, PAS=7)
        DECLARE @IDTipoDocIdentidad int;
        SELECT TOP 1 @IDTipoDocIdentidad = ID
        FROM cat_TipoDocIdentidad
        WHERE Codigo = @TipoDocIdentidad
           OR Abreviacion = @TipoDocIdentidad
           OR (@TipoDocIdentidad = '6' AND (Abreviacion = 'RUC' OR Descripcion LIKE '%Contribuyente%' OR Descripcion LIKE '%RUC%'))
           OR (@TipoDocIdentidad = '1' AND (Abreviacion = 'DNI' OR Descripcion LIKE '%DNI%'))
           OR (@TipoDocIdentidad = '4' AND (Abreviacion IN ('CE', 'CEX') OR Descripcion LIKE '%Extranjer%'))
        ORDER BY Estado DESC, ID ASC;

        IF @IDTipoDocIdentidad IS NULL AND NULLIF(LTRIM(RTRIM(@TipoDocIdentidad)), '') IS NOT NULL
        BEGIN
            DECLARE @DescTipoDocNuevo nvarchar(150) = CASE @TipoDocIdentidad
                WHEN '6' THEN 'Registro Unico de Contribuyentes'
                WHEN '1' THEN 'Libreta Electoral DNI'
                WHEN '4' THEN 'Carnet de Extranjería'
                WHEN '7' THEN 'Pasaporte'
                ELSE 'Documento ' + @TipoDocIdentidad
            END;
            DECLARE @AbrevTipoDocNuevo nvarchar(20) = CASE @TipoDocIdentidad
                WHEN '6' THEN 'RUC'
                WHEN '1' THEN 'DNI'
                WHEN '4' THEN 'CE'
                WHEN '7' THEN 'PAS'
                ELSE @TipoDocIdentidad
            END;
            INSERT INTO cat_TipoDocIdentidad (Codigo, Descripcion, Abreviacion, Estado, FechaCreacion, FechaModificacion)
            VALUES (@TipoDocIdentidad, @DescTipoDocNuevo, @AbrevTipoDocNuevo, 1, GETDATE(), GETDATE());
            SET @IDTipoDocIdentidad = SCOPE_IDENTITY();
        END
        IF @IDTipoDocIdentidad IS NULL SELECT TOP 1 @IDTipoDocIdentidad = ID FROM cat_TipoDocIdentidad WHERE Estado = 1 ORDER BY ID ASC;

        -- 1.C RESOLVER / AUTO-CREAR CATEGORIA CLIENTE CON CÓDIGO Y DESCRIPCIÓN REAL (cat_CategoriaCliente)
        DECLARE @IDCategoriaCliente int;
        DECLARE @IDCatExtra int = TRY_CAST(@CodigoCategoriaCliente AS int);
        DECLARE @DescCatReal nvarchar(255) = NULLIF(LTRIM(RTRIM(@DescripcionCategoriaCliente)), '');
        DECLARE @CodCatReal nvarchar(50) = NULLIF(LTRIM(RTRIM(@CodigoRealCategoriaCliente)), '');

        SELECT TOP 1 @IDCategoriaCliente = ID 
        FROM cat_CategoriaCliente 
        WHERE (@IDCatExtra IS NOT NULL AND IDExtra = @IDCatExtra)
           OR Codigo = @CodigoCategoriaCliente
           OR (@CodCatReal IS NOT NULL AND @IDCatExtra IS NOT NULL AND Codigo = CONCAT(@CodCatReal, @IDCatExtra));

        IF @IDCategoriaCliente IS NOT NULL AND @DescCatReal IS NOT NULL
        BEGIN
            UPDATE cat_CategoriaCliente
            SET Descripcion = @DescCatReal,
                IDExtra = ISNULL(IDExtra, @IDCatExtra),
                FechaModificacion = GETDATE()
            WHERE ID = @IDCategoriaCliente
              AND (Descripcion LIKE 'CATEGORIA %' OR Descripcion = '');
        END

        IF @IDCategoriaCliente IS NULL AND @CodigoCategoriaCliente IS NOT NULL AND @CodigoCategoriaCliente <> '0'
        BEGIN
            DECLARE @CodCatInsert nvarchar(50) = COALESCE(@CodCatReal, @CodigoCategoriaCliente);
            IF EXISTS (SELECT 1 FROM cat_CategoriaCliente WHERE Codigo = @CodCatInsert)
            BEGIN
                SET @CodCatInsert = LEFT(CONCAT(@CodCatInsert, ISNULL(CAST(@IDCatExtra AS varchar(15)), '_X')), 50);
            END

            INSERT INTO cat_CategoriaCliente (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion, IDExtra)
            VALUES (
                @CodCatInsert,
                ISNULL(@DescCatReal, 'CATEGORIA ' + @CodigoCategoriaCliente),
                1, GETDATE(), GETDATE(), @IDCatExtra
            );
            SET @IDCategoriaCliente = SCOPE_IDENTITY();
        END
        IF @IDCategoriaCliente IS NULL SELECT TOP 1 @IDCategoriaCliente = ID FROM cat_CategoriaCliente WHERE Estado = 1 ORDER BY ID ASC;

        -- -------------------------------------------------------------
        -- 1.D TIPO DE CLIENTE (cat_TipoCliente): ID 1 (O PRIMER ACTIVO / AUTO-SEMILLA SI VACÍA)
        -- -------------------------------------------------------------
        DECLARE @IDTipoCliente int;
        SELECT TOP 1 @IDTipoCliente = ID FROM cat_TipoCliente WHERE ID = 1;
        IF @IDTipoCliente IS NULL SELECT TOP 1 @IDTipoCliente = ID FROM cat_TipoCliente ORDER BY ID ASC;
        IF @IDTipoCliente IS NULL
        BEGIN
            INSERT INTO cat_TipoCliente (Codigo, Descripcion) VALUES ('001', 'GENERAL');
            SET @IDTipoCliente = SCOPE_IDENTITY();
        END

        -- 1.E RESOLVER / AUTO-CREAR TIPO DE NEGOCIO CON DESCRIPCIÓN REAL (cat_TipoNegocio)
        DECLARE @IDTipoNegocio int;
        DECLARE @IDGiroExtra int = TRY_CAST(@CodigoTipoNegocio AS int);
        DECLARE @DescGiroReal nvarchar(255) = NULLIF(LTRIM(RTRIM(@DescripcionTipoNegocio)), '');

        SELECT TOP 1 @IDTipoNegocio = ID 
        FROM cat_TipoNegocio 
        WHERE (@IDGiroExtra IS NOT NULL AND IDExtra = @IDGiroExtra)
           OR Codigo = @CodigoTipoNegocio;

        IF @IDTipoNegocio IS NOT NULL AND @DescGiroReal IS NOT NULL
        BEGIN
            UPDATE cat_TipoNegocio
            SET Descripcion = @DescGiroReal,
                IDExtra = ISNULL(IDExtra, @IDGiroExtra),
                FechaModificacion = GETDATE()
            WHERE ID = @IDTipoNegocio
              AND (Descripcion LIKE 'GIRO %' OR Descripcion = '');
        END

        IF @IDTipoNegocio IS NULL AND @CodigoTipoNegocio IS NOT NULL AND @CodigoTipoNegocio <> '0'
        BEGIN
            DECLARE @CodGiroInsert nvarchar(50) = @CodigoTipoNegocio;
            IF EXISTS (SELECT 1 FROM cat_TipoNegocio WHERE Codigo = @CodGiroInsert)
                SET @CodGiroInsert = LEFT(CONCAT(@CodGiroInsert, '_', ISNULL(@IDGiroExtra, 1)), 50);

            INSERT INTO cat_TipoNegocio (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion, IDExtra)
            VALUES (
                @CodGiroInsert,
                ISNULL(@DescGiroReal, 'GIRO ' + @CodigoTipoNegocio),
                1, GETDATE(), GETDATE(), @IDGiroExtra
            );
            SET @IDTipoNegocio = SCOPE_IDENTITY();
        END
        IF @IDTipoNegocio IS NULL SELECT TOP 1 @IDTipoNegocio = ID FROM cat_TipoNegocio WHERE Estado = 1 ORDER BY ID ASC;

        -- 1.F TIPO DE DIRECCIÓN (cat_TipoDireccion)
        DECLARE @IDTipoDireccion int;
        SELECT TOP 1 @IDTipoDireccion = ID FROM cat_TipoDireccion WHERE Codigo = @CodigoTipoDireccion;
        IF @IDTipoDireccion IS NULL SELECT TOP 1 @IDTipoDireccion = ID FROM cat_TipoDireccion WHERE Estado = 1 ORDER BY ID ASC;
        IF @IDTipoDireccion IS NULL
        BEGIN
            INSERT INTO cat_TipoDireccion (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion)
            VALUES ('FIS', 'Fiscal / Principal', 1, GETDATE(), GETDATE());
            SET @IDTipoDireccion = SCOPE_IDENTITY();
        END

        -- -------------------------------------------------------------
        -- REGLA EMAIL (Cumplir estrictamente CHK_Cliente_Email: '%_@__%.__%')
        -- -------------------------------------------------------------
        SET @Email = LTRIM(RTRIM(@Email));
        IF @Email = '' OR @Email NOT LIKE '%_@__%.__%' OR @Email LIKE '% %'
        BEGIN
            SET @Email = NULL;
        END

        -- -------------------------------------------------------------
        -- REGLA DOCIDENTIDAD: Manejo de vacíos y unicidad (UQ_Cliente_DocIdentidad)
        -- -------------------------------------------------------------
        SET @DocIdentidad = LTRIM(RTRIM(ISNULL(@DocIdentidad, '')));
        IF @DocIdentidad IN ('', '0', '00', '00000000', '-', '.', 'SD')
        BEGIN
            SET @DocIdentidad = 'SD-' + CAST(@ID_Cliente_Origen AS varchar(16));
        END

        -- -------------------------------------------------------------
        -- PASO 2: INSERT O UPDATE EN cli_Cliente (POR IDExtra O Codigo)
        -- -------------------------------------------------------------
        DECLARE @IDCliente int;
        SELECT TOP 1 @IDCliente = ID 
        FROM cli_Cliente 
        WHERE IDExtra = @ID_Cliente_Origen;

        IF @IDCliente IS NULL
        BEGIN
            SELECT TOP 1 @IDCliente = ID 
            FROM cli_Cliente 
            WHERE Codigo = @CodigoCliente;
        END

        IF @IDCliente IS NULL
        BEGIN
            -- Si es un cliente NUEVO pero su DocIdentidad (ej. '8152933') ya está repetido
            -- en otro cliente dentro de Force, le concatenamos su ID_Cliente_Origen para no
            -- violar el índice único UQ_Cliente_DocIdentidad y permitir que el cliente se cree.
            IF EXISTS (SELECT 1 FROM cli_Cliente WHERE DocIdentidad = @DocIdentidad)
            BEGIN
                SET @DocIdentidad = LEFT(@DocIdentidad, 10) + '-' + CAST(@ID_Cliente_Origen AS varchar(9));
            END

            INSERT INTO cli_Cliente (
                IDTipoPersona, IDTipoDocIdentidad, DocIdentidad,
                ApellidoPaterno, ApellidoMaterno, PrimerNombre, SegundoNombre,
                NombreCompleto, NombreComercial, Codigo,
                IDTipoCliente, IDCategoriaCliente, IDTipoNegocio,
                Email, Exceptuadopercepcion, Observacion,
                Estado, FechaCreacion, FechaModificacion, Eliminado, IDExtra
            )
            VALUES (
                @IDTipoPersona, @IDTipoDocIdentidad, @DocIdentidad,
                @ApellidoPaterno, @ApellidoMaterno, @PrimerNombre, @SegundoNombre,
                @NombreCompleto, @NombreComercial, @CodigoCliente,
                @IDTipoCliente, @IDCategoriaCliente, @IDTipoNegocio,
                @Email, @ExceptuadoPercepcion, @Observacion,
                @EstadoCliente, GETDATE(), GETDATE(), 0, @ID_Cliente_Origen
            );

            SET @IDCliente = SCOPE_IDENTITY();
        END
        ELSE
        BEGIN
            -- Si el cliente YA EXISTE en Force pero el DocIdentidad que viene del ERP antiguo
            -- (ej. '8152933') ya está ocupado por OTRO cliente distinto (ID <> @IDCliente),
            -- conservamos su DocIdentidad actual en Force para no disparar UQ_Cliente_DocIdentidad.
            DECLARE @DocIdentidadSeguro nvarchar(20) = @DocIdentidad;
            IF EXISTS (SELECT 1 FROM cli_Cliente WHERE DocIdentidad = @DocIdentidad AND ID <> @IDCliente)
            BEGIN
                SELECT @DocIdentidadSeguro = DocIdentidad FROM cli_Cliente WHERE ID = @IDCliente;
            END

            DECLARE @CodigoSeguro nvarchar(50) = @CodigoCliente;
            IF EXISTS (SELECT 1 FROM cli_Cliente WHERE Codigo = @CodigoCliente AND ID <> @IDCliente)
            BEGIN
                SELECT @CodigoSeguro = Codigo FROM cli_Cliente WHERE ID = @IDCliente;
            END

            UPDATE cli_Cliente
            SET IDExtra = NULL
            WHERE IDExtra = @ID_Cliente_Origen AND ID <> @IDCliente;

            UPDATE cli_Cliente
            SET 
                Codigo               = @CodigoSeguro,
                IDTipoPersona        = ISNULL(@IDTipoPersona, IDTipoPersona),
                IDTipoDocIdentidad   = ISNULL(@IDTipoDocIdentidad, IDTipoDocIdentidad),
                DocIdentidad         = @DocIdentidadSeguro,
                ApellidoPaterno      = CASE WHEN @ApellidoPaterno <> '' THEN @ApellidoPaterno ELSE ApellidoPaterno END,
                ApellidoMaterno      = CASE WHEN @ApellidoMaterno <> '' THEN @ApellidoMaterno ELSE ApellidoMaterno END,
                PrimerNombre         = CASE WHEN @PrimerNombre <> '' THEN @PrimerNombre ELSE PrimerNombre END,
                NombreCompleto       = @NombreCompleto,
                NombreComercial      = ISNULL(@NombreComercial, NombreComercial),
                IDTipoCliente        = ISNULL(@IDTipoCliente, IDTipoCliente),
                IDCategoriaCliente   = ISNULL(@IDCategoriaCliente, IDCategoriaCliente),
                IDTipoNegocio        = ISNULL(@IDTipoNegocio, IDTipoNegocio),
                Email                = CASE WHEN @Email IS NOT NULL THEN @Email ELSE Email END,
                Exceptuadopercepcion = @ExceptuadoPercepcion,
                Observacion          = ISNULL(@Observacion, Observacion),
                Estado               = @EstadoCliente,
                Eliminado            = 0,
                FechaModificacion    = GETDATE(),
                IDExtra              = @ID_Cliente_Origen
            WHERE ID = @IDCliente;
        END

        SET @IDClienteGenerado = @IDCliente;

        -- -------------------------------------------------------------
        -- PASO 2.1: SINCRONIZAR TABLA per_Persona (TipoEntidad = 'CLIENTE')
        -- -------------------------------------------------------------
        IF EXISTS (SELECT 1 FROM per_Persona WHERE IDCliente = @IDCliente AND TipoEntidad = 'CLIENTE')
        BEGIN
            UPDATE per_Persona
            SET 
                NombreCompleto     = @NombreCompleto,
                NombreComercial    = @NombreComercial,
                IDTipoDocIdentidad = @IDTipoDocIdentidad,
                Email              = CASE WHEN @Email IS NOT NULL THEN @Email ELSE Email END,
                Observacion        = LEFT(ISNULL(@Observacion, ''), 500),
                Estado             = @EstadoCliente,
                FechaModificacion  = GETDATE()
            WHERE IDCliente = @IDCliente AND TipoEntidad = 'CLIENTE';
        END
        ELSE
        BEGIN
            INSERT INTO per_Persona (
                TipoEntidad, IDCliente, NombreCompleto, NombreComercial,
                DocIdentidad, IDTipoDocIdentidad, Telefono, Email,
                Observacion, Estado, FechaCreacion, FechaModificacion, Eliminado
            )
            VALUES (
                'CLIENTE', @IDCliente, @NombreCompleto, @NombreComercial,
                @DocIdentidad, @IDTipoDocIdentidad, NULLIF(@Telefono, ''), @Email,
                LEFT(ISNULL(@Observacion, ''), 500), @EstadoCliente, GETDATE(), GETDATE(), 0
            );
        END

        -- -------------------------------------------------------------
        -- PASO 2.2: CAMPOS ADICIONALES Y CARACTERÍSTICAS (cli_CamposCliente)
        -- -------------------------------------------------------------
        IF OBJECT_ID('dbo.cli_CamposCliente', 'U') IS NULL
        BEGIN
            CREATE TABLE dbo.cli_CamposCliente (
                ID int IDENTITY(1,1) NOT NULL PRIMARY KEY,
                IDCliente int NOT NULL UNIQUE CONSTRAINT FK_CamposCliente_Cliente REFERENCES dbo.cli_Cliente(ID) ON DELETE CASCADE,
                Campo1 nvarchar(255) NULL,
                Campo2 nvarchar(255) NULL,
                Campo3 nvarchar(255) NULL,
                Campo4 nvarchar(255) NULL,
                Campo5 nvarchar(255) NULL,
                Caracteristicas nvarchar(max) NULL,
                CamposAdicionales nvarchar(max) NULL,
                FechaCreacion datetime2(7) DEFAULT GETDATE(),
                FechaModificacion datetime2(7) DEFAULT GETDATE()
            );
        END

        IF EXISTS (SELECT 1 FROM dbo.cli_CamposCliente WHERE IDCliente = @IDCliente)
        BEGIN
            UPDATE dbo.cli_CamposCliente
            SET 
                Campo1 = COALESCE(NULLIF(@Campo1, ''), Campo1),
                Campo2 = COALESCE(NULLIF(@Campo2, ''), Campo2),
                Campo3 = COALESCE(NULLIF(@Campo3, ''), Campo3),
                Campo4 = COALESCE(NULLIF(@Campo4, ''), Campo4),
                Campo5 = COALESCE(NULLIF(@Campo5, ''), Campo5),
                Caracteristicas = CASE WHEN @CaracteristicasJson IS NOT NULL AND LTRIM(RTRIM(@CaracteristicasJson)) <> '' 
                                      THEN @CaracteristicasJson 
                                      ELSE Caracteristicas END,
                FechaModificacion = GETDATE()
            WHERE IDCliente = @IDCliente;
        END
        ELSE
        BEGIN
            INSERT INTO dbo.cli_CamposCliente (
                IDCliente, Campo1, Campo2, Campo3, Campo4, Campo5, Caracteristicas, FechaCreacion, FechaModificacion
            )
            VALUES (
                @IDCliente, NULLIF(@Campo1, ''), NULLIF(@Campo2, ''), NULLIF(@Campo3, ''), NULLIF(@Campo4, ''), NULLIF(@Campo5, ''), 
                NULLIF(@CaracteristicasJson, ''), GETDATE(), GETDATE()
            );
        END

        -- -------------------------------------------------------------
        -- PASO 3: INSERT O UPDATE EN dir_Direccion (POR IDExtra)
        -- -------------------------------------------------------------
        -- Si el cliente no tiene dirección física real ('SIN DIRECCION', 'S/D', etc.) y la vista le asignó su mismo ID_Cliente_Origen,
        -- usar el valor en negativo (-@ID_Cliente_Origen) para jamás colisionar con el PKID de la dirección real de otro cliente.
        IF (@Direccion IN ('SIN DIRECCION', 'Sin Dirección', 'Sin Direccion', 'S/D', 'S / D', 'SD', 'S.D.', 'S/DIR', 'NO TIENE', 'S/N', 'S N') 
            OR @Direccion IS NULL 
            OR LTRIM(RTRIM(@Direccion)) = '')
           AND @ID_Direccion_Origen = @ID_Cliente_Origen 
           AND @ID_Direccion_Origen > 0
        BEGIN
            SET @ID_Direccion_Origen = -@ID_Cliente_Origen;
            SET @Direccion = 'SIN DIRECCION';
        END

        DECLARE @IDDireccion int;
        SELECT TOP 1 @IDDireccion = ID 
        FROM dir_Direccion 
        WHERE IDExtra = @ID_Direccion_Origen;

        -- Resolver IDs Geográficos (País y Ubigeo dinámicos)
        DECLARE @IDPais int, @IDDpto int, @IDProv int, @IDDist int;
        SELECT TOP 1 @IDPais = ID FROM cat_Pais WHERE ID = 1;
        IF @IDPais IS NULL SELECT TOP 1 @IDPais = ID FROM cat_Pais ORDER BY ID ASC;

        SELECT TOP 1 @IDDpto = ID FROM cat_Departamento WHERE Codigo = @CodigoDepartamento;
        SELECT TOP 1 @IDProv = ID FROM cat_Provincia WHERE Codigo = @CodigoProvincia AND IDDepartamento = @IDDpto;
        SELECT TOP 1 @IDDist = ID FROM cat_Distrito WHERE Codigo = @CodigoDistrito AND IDProvincia = @IDProv;

        IF @IDDireccion IS NULL
        BEGIN
            INSERT INTO dir_Direccion (
                IDTipoDireccion, Direccion, Referencia, Ubigeo,
                IDPais, IDDepartamento, IDProvincia, IDDistrito,
                Latitud, Longitud, Estado, FechaCreacion, FechaModificacion,
                Eliminado, IDExtra
            )
            VALUES (
                @IDTipoDireccion, @Direccion, @Referencia, @Ubigeo,
                @IDPais, @IDDpto, @IDProv, @IDDist,
                @Latitud, @Longitud, @EstadoDireccion, GETDATE(), GETDATE(),
                0, @ID_Direccion_Origen
            );

            SET @IDDireccion = SCOPE_IDENTITY();
        END
        ELSE
        BEGIN
            UPDATE dir_Direccion
            SET 
                IDTipoDireccion   = @IDTipoDireccion,
                Direccion         = CASE WHEN @Direccion IN ('SIN DIRECCION', 'S/D', 'Sin Dirección') AND ISNULL(Direccion, '') NOT IN ('', 'SIN DIRECCION', 'S/D') THEN Direccion ELSE @Direccion END,
                Referencia        = @Referencia,
                Ubigeo            = @Ubigeo,
                IDDepartamento    = ISNULL(@IDDpto, IDDepartamento),
                IDProvincia       = ISNULL(@IDProv, IDProvincia),
                IDDistrito        = ISNULL(@IDDist, IDDistrito),
                Latitud           = @Latitud,
                Longitud          = @Longitud,
                Estado            = @EstadoDireccion,
                FechaModificacion = GETDATE()
            WHERE ID = @IDDireccion OR IDExtra = @ID_Direccion_Origen;
        END

        -- -------------------------------------------------------------
        -- PASO 4: VINCULACIÓN EN dir_EntidadDireccion (TipoEntidad = 'CLIENTE')
        -- NOTA: BDForceGVD tiene el índice único UQ_EntidadDireccion_Principal
        -- que restringe a un cliente a tener MÁXIMO UNA dirección con EsPrincipal = 1.
        -- Si esta dirección es principal (@EsPrincipal = 1), apagamos cualquier otra previa.
        -- -------------------------------------------------------------
        IF @EsPrincipal = 1
        BEGIN
            UPDATE dir_EntidadDireccion
            SET EsPrincipal = 0, FechaModificacion = GETDATE()
            WHERE TipoEntidad = 'CLIENTE' 
              AND IDEntidad = @IDCliente 
              AND IDDireccion <> @IDDireccion 
              AND EsPrincipal = 1;
        END

        DECLARE @IDEntidadDireccion int;
        SELECT TOP 1 @IDEntidadDireccion = ID 
        FROM dir_EntidadDireccion 
        WHERE TipoEntidad = 'CLIENTE' AND IDEntidad = @IDCliente AND IDDireccion = @IDDireccion;

        IF @IDEntidadDireccion IS NULL
        BEGIN
            INSERT INTO dir_EntidadDireccion (
                TipoEntidad, IDEntidad, IDDireccion, EsPrincipal, Estado,
                FechaCreacion, FechaModificacion, IDExtra
            )
            VALUES (
                'CLIENTE', @IDCliente, @IDDireccion, @EsPrincipal, @EstadoDireccion,
                GETDATE(), GETDATE(), @ID_Direccion_Origen
            );

            SET @IDEntidadDireccion = SCOPE_IDENTITY();
        END
        ELSE
        BEGIN
            UPDATE dir_EntidadDireccion
            SET 
                EsPrincipal       = @EsPrincipal,
                Estado            = @EstadoDireccion,
                FechaModificacion = GETDATE(),
                IDExtra           = @ID_Direccion_Origen
            WHERE ID = @IDEntidadDireccion;
        END

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH
END
GO
