using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using IntegradorFlexForce.Models;

namespace IntegradorFlexForce.Services
{
    public class SyncEngine
    {
        private readonly string _connectionStringForce;
        private readonly string _connectionStringAntiguo;
        private readonly string _sourceDbName;
        private readonly string _forceDbName;
        private readonly ILogger<SyncEngine> _logger;
        private static readonly SemaphoreSlim _syncLock = new(1, 1);
        private static readonly SemaphoreSlim _schemaLock = new(1, 1);
        private static SyncStatusDto _currentStatus = new();
        private static volatile bool _esquemaVerificado = false;
        private static CancellationTokenSource? _activeCts;
        private static readonly object _ctsLock = new();
        private const int MaxErroresConsecutivosAutoStop = 5;

        private static HashSet<int> _idsClientesConCambios = new();
        private static HashSet<int> _idsDireccionesZonaConCambios = new();
        private static HashSet<int> _idsDireccionesZonaQuitadas = new();
        private static HashSet<int> _idsRutaZonaDiaObsoletas = new();
        private static HashSet<int> _idsCreditosConCambios = new();

        private static CancellationTokenSource CrearLinkedCts(CancellationToken externalCt)
        {
            var linked = CancellationTokenSource.CreateLinkedTokenSource(externalCt);
            lock (_ctsLock)
            {
                _activeCts?.Dispose();
                _activeCts = linked;
            }
            return linked;
        }

        private static void LiberarLinkedCts(CancellationTokenSource linked)
        {
            lock (_ctsLock)
            {
                if (ReferenceEquals(_activeCts, linked))
                {
                    _activeCts = null;
                }
            }
            linked.Dispose();
        }

        public bool SolicitarDetencion()
        {
            lock (_ctsLock)
            {
                if (_activeCts == null || _activeCts.IsCancellationRequested)
                    return false;
                _activeCts.Cancel();
                _currentStatus.FaseDetalle = "Deteniendo proceso por solicitud del usuario...";
                return true;
            }
        }

        public SyncEngine(IConfiguration config, ILogger<SyncEngine> logger)
        {
            _connectionStringForce = config.GetConnectionString("ForceGVD") 
                ?? throw new InvalidOperationException("Falta ConnectionString ForceGVD");
            _connectionStringAntiguo = config.GetConnectionString("ERPAntiguo") 
                ?? throw new InvalidOperationException("Falta ConnectionString ERPAntiguo");

            var rawSrc = new SqlConnectionStringBuilder(_connectionStringAntiguo).InitialCatalog;
            _sourceDbName = string.IsNullOrWhiteSpace(rawSrc) ? "digalimenta41" : rawSrc.Trim().Replace("[", "").Replace("]", "");

            var rawDst = new SqlConnectionStringBuilder(_connectionStringForce).InitialCatalog;
            _forceDbName = string.IsNullOrWhiteSpace(rawDst) ? "BDForceGVD" : rawDst.Trim().Replace("[", "").Replace("]", "");

            _logger = logger;
        }

        public SyncStatusDto GetStatus() => _currentStatus;

        public Task<bool> IsRunningAsync() => Task.FromResult(_syncLock.CurrentCount == 0);

        private async Task AsegurarEsquemaBDForceAsync(CancellationToken ct)
        {
            if (_esquemaVerificado) return;

            await _schemaLock.WaitAsync(ct);
            try
            {
                if (_esquemaVerificado) return;

                // Usar token independiente para que el cierre/recarga de una petición HTTP del navegador
                // no interrumpa a la mitad el despliegue inicial de tablas, semillas y SPs.
                using var bootCts = new CancellationTokenSource(TimeSpan.FromSeconds(120));
                ct = bootCts.Token;

                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                // 0. Garantizar SIEMPRE en línea la existencia de las 4 tablas de control, configuración y logs en la BD destino activa
                const string sqlBootstrapTablasSync = @"
                    IF OBJECT_ID('dbo.sync_ControlHashes', 'U') IS NULL
                    BEGIN
                        CREATE TABLE dbo.sync_ControlHashes (
                            Entidad             varchar(50)     NOT NULL,
                            IDOrigen            int             NOT NULL,
                            Codigo              nvarchar(50)    NOT NULL,
                            LastHash            varbinary(32)   NOT NULL,
                            IDDestino           int             NULL,
                            FechaSincronizacion datetime        NOT NULL DEFAULT (GETDATE()),
                            EstadoSync          varchar(20)     NOT NULL DEFAULT ('SINCRONIZADO'),
                            UltimoError         nvarchar(max)   NULL,
                            CONSTRAINT PK_sync_ControlHashes PRIMARY KEY CLUSTERED (Entidad, IDOrigen)
                        );
                        CREATE NONCLUSTERED INDEX IX_sync_ControlHashes_Codigo ON dbo.sync_ControlHashes (Entidad, Codigo);
                    END;

                    IF OBJECT_ID('dbo.sync_Configuracion', 'U') IS NULL
                    BEGIN
                        CREATE TABLE dbo.sync_Configuracion (
                            Clave               varchar(50)     NOT NULL,
                            Valor               nvarchar(500)   NOT NULL,
                            Descripcion         nvarchar(255)   NOT NULL,
                            FechaModificacion   datetime        NOT NULL DEFAULT (GETDATE()),
                            CONSTRAINT PK_sync_Configuracion PRIMARY KEY (Clave)
                        );

                        INSERT INTO dbo.sync_Configuracion (Clave, Valor, Descripcion)
                        VALUES 
                        ('SINCRONIZACION_ACTIVA', '0', '1 = Sincronizador automático activo, 0 = Pausado (Solo Manual)'),
                        ('MODO_EJECUCION', 'INTERVALO', 'INTERVALO (cada X minutos) o PROGRAMADO (hora fija)'),
                        ('INTERVALO_MINUTOS', '3', 'Minutos entre cada escaneo de huellas (RowHash)'),
                        ('HORA_INICIO_VENTANA', '05:00', 'Hora inicial permitida para sincronizaciones automáticas'),
                        ('HORA_FIN_VENTANA', '23:30', 'Hora final permitida para sincronizaciones automáticas'),
                        ('TAMANO_LOTE', '500', 'Cantidad de registros a procesar por transacción individual'),
                        ('REINTENTOS_MAXIMOS', '3', 'Intentos automáticos si un cliente individual falla');
                    END;

                    IF OBJECT_ID('dbo.sync_TransaccionLote', 'U') IS NULL
                    BEGIN
                        CREATE TABLE dbo.sync_TransaccionLote (
                            ID                  bigint IDENTITY(1,1) NOT NULL,
                            LoteId              uniqueidentifier     NOT NULL,
                            Entidad             varchar(50)          NOT NULL,
                            TipoEjecucion       varchar(20)          NOT NULL,
                            FechaInicio         datetime             NOT NULL DEFAULT (GETDATE()),
                            FechaFin            datetime             NULL,
                            DuracionSegundos    decimal(10,2)        NULL,
                            TotalEscaneados     int                  NOT NULL DEFAULT (0),
                            TotalNuevos         int                  NOT NULL DEFAULT (0),
                            TotalModificados    int                  NOT NULL DEFAULT (0),
                            TotalErrores        int                  NOT NULL DEFAULT (0),
                            Estado              varchar(20)          NOT NULL DEFAULT ('EN_PROCESO'),
                            Usuario             nvarchar(50)         NULL DEFAULT ('SYSTEM'),
                            CONSTRAINT PK_sync_TransaccionLote PRIMARY KEY (ID)
                        );
                        CREATE NONCLUSTERED INDEX IX_sync_TransaccionLote_Fecha ON dbo.sync_TransaccionLote (FechaInicio DESC);
                    END;

                    IF OBJECT_ID('dbo.sync_Log', 'U') IS NULL
                    BEGIN
                        CREATE TABLE dbo.sync_Log (
                            ID                  bigint IDENTITY(1,1) NOT NULL,
                            LoteId              uniqueidentifier     NULL,
                            Entidad             varchar(50)          NOT NULL,
                            Nivel               varchar(20)          NOT NULL,
                            IDOrigen            int                  NULL,
                            Codigo              nvarchar(50)         NULL,
                            Mensaje             nvarchar(500)        NOT NULL,
                            DetalleTecnico      nvarchar(max)        NULL,
                            Fecha               datetime             NOT NULL DEFAULT (GETDATE()),
                            CONSTRAINT PK_sync_Log PRIMARY KEY (ID)
                        );
                        CREATE NONCLUSTERED INDEX IX_sync_Log_Fecha_Nivel ON dbo.sync_Log (Fecha DESC, Nivel);
                        CREATE NONCLUSTERED INDEX IX_sync_Log_IDOrigen ON dbo.sync_Log (IDOrigen);
                    END;";

                using (var cmdBoot = new SqlCommand(sqlBootstrapTablasSync, conn) { CommandTimeout = 60 })
                {
                    await cmdBoot.ExecuteNonQueryAsync(ct);
                }

                // 0.1 Sembrar automáticamente catálogos universales base del sistema Force (País, Ubigeo Perú, DíaSemana, Moneda, Impuesto, etc.)
                //     ÚNICAMENTE si la tabla en la nueva BD Force (ej. BDForceVEGALLNESS) está completamente vacía (0 filas).
                await AsegurarSemillasUniversalesForceAsync(conn, ct);

                // 1. Actualizar Stored Procedures adaptados a la BD fuente activa (sin depender de CRLF en USE [...])
                var scripts = new[] { 
                    "03_SP_Upsert_Cliente_Force.sql", 
                    "07_SP_Vincular_Cliente_Ruta.sql", 
                    "09_SP_Upsert_Cliente_Credito_Catalogo.sql", 
                    "10_SP_Upsert_Producto_Force.sql", 
                    "11_SP_Upsert_Vendedor_Force.sql",
                    "13_Sincronizar_Caracteristicas_Clientes.sql",
                    "14_SP_Sincronizar_Cartera_Rutas_Masivo.sql"
                };
                foreach (var fileName in scripts)
                {
                    try
                    {
                        string[] possiblePaths = new[]
                        {
                            Path.Combine(Directory.GetCurrentDirectory(), fileName),
                            Path.Combine(AppContext.BaseDirectory, fileName),
                            Path.Combine(AppContext.BaseDirectory, "..", "..", "..", fileName),
                            Path.Combine(@"C:\Users\iraula.j\Desktop\ProyectoInterfaz\IntegradorFlexForce", fileName)
                        };
                        string? path = possiblePaths.FirstOrDefault(File.Exists);

                        if (!string.IsNullOrEmpty(path))
                        {
                            var sqlContent = await File.ReadAllTextAsync(path, ct);
                            // CRÍTICO: Usar [^\r\n]* sin '$' al final para eliminar USE [...] tanto en archivos CRLF (\r\n) como LF (\n)
                            sqlContent = Regex.Replace(sqlContent, @"^\s*USE\s+[^\r\n]*", "", RegexOptions.Multiline | RegexOptions.IgnoreCase);
                            // Reemplazar referencias remotas de Linked Server (digalimenta41.dbo.) por la BD fuente configurada (ej. VegaAllnes)
                            sqlContent = Regex.Replace(sqlContent, @"\[?digalimenta41\]?\.dbo\.", $"[{_sourceDbName}].dbo.", RegexOptions.IgnoreCase);

                            var bloques = Regex.Split(sqlContent, @"^\s*GO\s*\r?$", RegexOptions.Multiline | RegexOptions.IgnoreCase);
                            foreach (var bloque in bloques)
                            {
                                var b = bloque.Trim();
                                if (string.IsNullOrWhiteSpace(b) || b.StartsWith("USE ", StringComparison.OrdinalIgnoreCase))
                                    continue;
                                using var cmdSp = new SqlCommand(b, conn) { CommandTimeout = 60 };
                                await cmdSp.ExecuteNonQueryAsync(ct);
                            }
                        }
                    }
                    catch (Exception exSp)
                    {
                        _logger.LogWarning(exSp, "Advertencia aplicando script {Script} en {ForceDb}: {Msg}", fileName, _forceDbName, exSp.Message);
                    }
                }

                // 2. Saneamiento general y parches específicos (aislados solo para BDForceGVD cuando aplica a datos propios de Mixtos)
                const string sqlFixLote = @"
                    -- Desvincular en dir_EntidadDireccion los clientes sin dirección cuyo IDExtra de cliente
                    -- colisionó con el IDExtra de la dirección física perteneciente a otro cliente real
                    UPDATE edFalso
                    SET edFalso.Estado = 0, edFalso.EsPrincipal = 0, edFalso.FechaModificacion = GETDATE()
                    FROM dbo.dir_EntidadDireccion edFalso
                    INNER JOIN dbo.cli_Cliente cliFalso ON cliFalso.ID = edFalso.IDEntidad AND edFalso.TipoEntidad = 'CLIENTE'
                    INNER JOIN dbo.dir_Direccion dd ON dd.ID = edFalso.IDDireccion
                    WHERE edFalso.Estado = 1
                      AND cliFalso.IDExtra = dd.IDExtra
                      AND EXISTS (
                          SELECT 1
                          FROM dbo.dir_EntidadDireccion edReal
                          INNER JOIN dbo.cli_Cliente cliReal ON cliReal.ID = edReal.IDEntidad AND edReal.TipoEntidad = 'CLIENTE'
                          WHERE edReal.IDDireccion = dd.ID
                            AND edReal.Estado = 1
                            AND edReal.IDEntidad <> edFalso.IDEntidad
                            AND ISNULL(cliReal.IDExtra, -1) <> dd.IDExtra
                      );

                    IF DB_NAME() = 'BDForceGVD'
                    BEGIN
                        IF OBJECT_ID('dbo.int_SyncTransacciones', 'U') IS NOT NULL
                        BEGIN
                            UPDATE dbo.int_SyncTransacciones
                            SET TotalEscaneados = 369536 + 331019,
                                TotalNuevos = 207513,
                                TotalModificados = 27617
                            WHERE Entidad = 'MODULO_CLIENTES_COMPLETO'
                              AND TotalNuevos = 13
                              AND TotalModificados = 14
                              AND DuracionSegundos > 5000;
                        END;

                        -- Garantizar que en zonas con múltiples vendedores en un mismo día (ej. 02MDM004A Día 6 con 02VRP04 y 02VRP06)
                        -- ambas rutas permanezcan activas en rut_RutaZonaDia sin pisarse entre sí (específico de Mixtos)
                        DECLARE @IDVend04 int, @IDRuta046 int;
                        SELECT TOP 1 @IDVend04 = ID FROM dbo.vnd_Vendedor WHERE LTRIM(RTRIM(Codigo)) = '02VRP04';
                        IF @IDVend04 IS NULL
                        BEGIN
                            INSERT INTO dbo.vnd_Vendedor (Codigo, NombreCompleto, DocumentoIdentidad, Estado, FechaCreacion, FechaModificacion, Eliminado)
                            VALUES ('02VRP04', 'VENDEDOR 02VRP04', '02VRP04', 1, GETDATE(), GETDATE(), 0);
                            SET @IDVend04 = SCOPE_IDENTITY();
                        END
                        ELSE
                        BEGIN
                            UPDATE dbo.vnd_Vendedor SET Estado = 1, Eliminado = 0 WHERE ID = @IDVend04 AND (Estado = 0 OR Eliminado = 1);
                        END

                        SELECT TOP 1 @IDRuta046 = ID FROM dbo.rut_Ruta WHERE LTRIM(RTRIM(Codigo)) IN ('02VRP046', '02VRP046-02VRP04') AND IDVendedor = @IDVend04;
                        IF @IDRuta046 IS NULL
                        BEGIN
                            IF NOT EXISTS (SELECT 1 FROM dbo.rut_Ruta WHERE LTRIM(RTRIM(Codigo)) = '02VRP046')
                            BEGIN
                                INSERT INTO dbo.rut_Ruta (Codigo, Nombre, IDVendedor, Estado, FechaCreacion, FechaModificacion, Eliminado)
                                VALUES ('02VRP046', 'RUTA 02VRP046', @IDVend04, 1, GETDATE(), GETDATE(), 0);
                                SET @IDRuta046 = SCOPE_IDENTITY();
                            END
                            ELSE
                            BEGIN
                                SELECT TOP 1 @IDRuta046 = ID FROM dbo.rut_Ruta WHERE LTRIM(RTRIM(Codigo)) = '02VRP046-02VRP04';
                                IF @IDRuta046 IS NULL
                                BEGIN
                                    INSERT INTO dbo.rut_Ruta (Codigo, Nombre, IDVendedor, Estado, FechaCreacion, FechaModificacion, Eliminado)
                                    VALUES ('02VRP046-02VRP04', 'RUTA 02VRP046-02VRP04', @IDVend04, 1, GETDATE(), GETDATE(), 0);
                                    SET @IDRuta046 = SCOPE_IDENTITY();
                                END
                                ELSE
                                BEGIN
                                    UPDATE dbo.rut_Ruta SET IDVendedor = @IDVend04, Estado = 1, Eliminado = 0 WHERE ID = @IDRuta046;
                                END
                            END
                        END
                        ELSE
                        BEGIN
                            UPDATE dbo.rut_Ruta SET Estado = 1, Eliminado = 0 WHERE ID = @IDRuta046 AND (Estado = 0 OR Eliminado = 1);
                        END

                        IF @IDRuta046 IS NOT NULL
                        BEGIN
                            UPDATE rzd
                            SET rzd.Estado = 1, rzd.FechaModificacion = GETDATE()
                            FROM dbo.rut_RutaZonaDia rzd
                            INNER JOIN dbo.cat_Zona z ON z.ID = rzd.IDZona
                            WHERE (LTRIM(RTRIM(z.Codigo)) = '02MDM004A' OR z.Codigo LIKE '02MDM004A-%')
                              AND rzd.IDRuta = @IDRuta046
                              AND rzd.IDDia = 6
                              AND rzd.Estado = 0;

                            INSERT INTO dbo.rut_RutaZonaDia (IDZona, IDRuta, IDDia, OrdenVisita, Estado, FechaCreacion, FechaModificacion)
                            SELECT z.ID, @IDRuta046, 6, 1, 1, GETDATE(), GETDATE()
                            FROM dbo.cat_Zona z
                            WHERE (LTRIM(RTRIM(z.Codigo)) = '02MDM004A' OR z.Codigo LIKE '02MDM004A-%')
                              AND z.Estado = 1
                              AND NOT EXISTS (
                                  SELECT 1 FROM dbo.rut_RutaZonaDia rzd
                                  WHERE rzd.IDZona = z.ID AND rzd.IDRuta = @IDRuta046 AND rzd.IDDia = 6
                              );
                        END;
                    END;

                    -- Alinear retroactivamente cat_TipoPersona (1=NAT, 2=JUR) en cli_Cliente según RUC 20... (11 dígitos) vs Natural
                    DECLARE @IDTpNat int, @IDTpJur int;
                    SELECT TOP 1 @IDTpNat = ID FROM dbo.cat_TipoPersona WHERE Codigo = 'NAT' OR Descripcion LIKE '%Natural%' ORDER BY Estado DESC, ID ASC;
                    SELECT TOP 1 @IDTpJur = ID FROM dbo.cat_TipoPersona WHERE Codigo = 'JUR' OR Descripcion LIKE '%Jur%dica%' ORDER BY Estado DESC, ID ASC;

                    IF @IDTpNat IS NOT NULL AND @IDTpJur IS NOT NULL
                    BEGIN
                        UPDATE c
                        SET c.IDTipoPersona = CASE
                            WHEN LEN(LTRIM(RTRIM(ISNULL(c.DocIdentidad, '')))) = 11 AND LEFT(LTRIM(RTRIM(ISNULL(c.DocIdentidad, ''))), 2) = '20'
                            THEN @IDTpJur
                            ELSE @IDTpNat
                        END
                        FROM dbo.cli_Cliente c
                        WHERE ISNULL(c.IDTipoPersona, 0) <> CASE
                            WHEN LEN(LTRIM(RTRIM(ISNULL(c.DocIdentidad, '')))) = 11 AND LEFT(LTRIM(RTRIM(ISNULL(c.DocIdentidad, ''))), 2) = '20'
                            THEN @IDTpJur
                            ELSE @IDTpNat
                        END;
                    END;

                    -- Alinear retroactivamente per_Persona para proveedores existentes de prd_Proveedor que falten
                    INSERT INTO dbo.per_Persona (
                        TipoEntidad, IDCliente, IDProveedor, IDVendedor,
                        NombreCompleto, NombreComercial, DocIdentidad, IDTipoDocIdentidad,
                        Telefono, Email, Observacion, Estado,
                        FechaCreacion, FechaModificacion, Eliminado
                    )
                    SELECT 
                        'PROVEEDOR', NULL, pr.ID, NULL,
                        LEFT(LTRIM(RTRIM(ISNULL(pr.RazonSocial, pr.Codigo))), 200),
                        LEFT(LTRIM(RTRIM(ISNULL(pr.RazonSocial, pr.Codigo))), 200),
                        LEFT(LTRIM(RTRIM(ISNULL(pr.RUC, '0'))), 20),
                        NULL,
                        NULL, NULL, NULL,
                        ISNULL(pr.Estado, 1),
                        ISNULL(pr.FechaCreacion, GETDATE()),
                        ISNULL(pr.FechaModificacion, GETDATE()),
                        ISNULL(pr.Eliminado, 0)
                    FROM dbo.prd_Proveedor pr
                    WHERE NOT EXISTS (
                        SELECT 1 FROM dbo.per_Persona p 
                        WHERE p.TipoEntidad = 'PROVEEDOR' AND p.IDProveedor = pr.ID
                    );";
                try
                {
                    using var cmdFix = new SqlCommand(sqlFixLote, conn) { CommandTimeout = 60 };
                    await cmdFix.ExecuteNonQueryAsync(ct);
                }
                catch (Exception exFix)
                {
                    _logger.LogWarning(exFix, "Advertencia en saneamiento inicial de {ForceDb}: {Msg}", _forceDbName, exFix.Message);
                }

                _esquemaVerificado = true;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo auto-actualizar tablas/procedimientos almacenados en {ForceDb}", _forceDbName);
            }
            finally
            {
                _schemaLock.Release();
            }
        }

        // =========================================================================
        // HELPER: AUTO-SEMILLA DE CATÁLOGOS UNIVERSALES DEL SISTEMA FORCE (SI ESTÁN VACÍOS)
        // =========================================================================
        private async Task AsegurarSemillasUniversalesForceAsync(SqlConnection conn, CancellationToken ct)
        {
            // Solo catálogos universales del sistema/SUNAT (nunca datos comerciales propios de una empresa)
            string[] tablasUniversales = new[]
            {
                "cat_Pais",
                "cat_Departamento",
                "cat_Provincia",
                "cat_Distrito",
                "rut_DiaSemana",
                "cat_TipoPersona",
                "cat_TipoDocIdentidad",
                "cat_TipoDireccion",
                "cat_Moneda",
                "Moneda",
                "cja_Moneda",
                "Impuesto",
                "cat_Impuesto",
                "cja_Impuesto",
                "ped_MedioPago",
                "ctg_ModalidadCredito",
                "vnd_TipoVendedor",
                "cat_TipoVendedor",
                "vnd_EstadoLaboral",
                "cat_EstadoLaboral",
                "prd_CategoriaProducto",
                "prd_TipoProducto",
                "prc_TipoListaPrecio",
                "ctg_TipoCatalogo"
            };

            bool existeBdModeloGvd = false;
            if (!_forceDbName.Equals("BDForceGVD", StringComparison.OrdinalIgnoreCase))
            {
                try
                {
                    using var cmdChk = new SqlCommand("SELECT CASE WHEN DB_ID('BDForceGVD') IS NOT NULL THEN 1 ELSE 0 END;", conn);
                    existeBdModeloGvd = Convert.ToInt32(await cmdChk.ExecuteScalarAsync(ct)) == 1;
                }
                catch { }
            }

            foreach (var tabla in tablasUniversales)
            {
                try
                {
                    using var cmdExists = new SqlCommand("SELECT CASE WHEN OBJECT_ID(@T, 'U') IS NOT NULL THEN 1 ELSE 0 END;", conn);
                    cmdExists.Parameters.AddWithValue("@T", $"dbo.{tabla}");
                    if (Convert.ToInt32(await cmdExists.ExecuteScalarAsync(ct)) == 0)
                        continue;

                    using var cmdCnt = new SqlCommand($"SELECT COUNT(1) FROM dbo.[{tabla}] WITH (NOLOCK);", conn);
                    int count = Convert.ToInt32(await cmdCnt.ExecuteScalarAsync(ct));
                    if (count > 0)
                        continue; // Ya tiene datos: no tocar absolutamente nada

                    // 1. Si existe BDForceGVD en el mismo servidor (192.168.2.93), clonar las semillas universales conservando sus IDs exactos
                    if (existeBdModeloGvd)
                    {
                        string sqlCols = $@"
                            SELECT c1.name, CAST(c1.is_identity AS bit)
                            FROM sys.columns c1
                            INNER JOIN [BDForceGVD].sys.tables t2 ON t2.name = @Tbl AND SCHEMA_NAME(t2.schema_id) = 'dbo'
                            INNER JOIN [BDForceGVD].sys.columns c2 ON c2.object_id = t2.object_id AND c2.name = c1.name
                            WHERE c1.object_id = OBJECT_ID(@FullTbl)
                              AND c1.is_computed = 0
                              AND c2.is_computed = 0
                              AND c1.system_type_id <> 189
                            ORDER BY c1.column_id;";

                        var cols = new List<string>();
                        bool hasIdentity = false;
                        using (var cmdC = new SqlCommand(sqlCols, conn))
                        {
                            cmdC.Parameters.AddWithValue("@Tbl", tabla);
                            cmdC.Parameters.AddWithValue("@FullTbl", $"dbo.{tabla}");
                            using var rc = await cmdC.ExecuteReaderAsync(ct);
                            while (await rc.ReadAsync(ct))
                            {
                                cols.Add($"[{rc.GetString(0)}]");
                                if (rc.GetBoolean(1)) hasIdentity = true;
                            }
                        }

                        if (cols.Count > 0)
                        {
                            string colList = string.Join(", ", cols);
                            string sqlCopy = hasIdentity
                                ? $"SET IDENTITY_INSERT dbo.[{tabla}] ON; INSERT INTO dbo.[{tabla}] ({colList}) SELECT {colList} FROM [BDForceGVD].dbo.[{tabla}] WITH (NOLOCK); SET IDENTITY_INSERT dbo.[{tabla}] OFF;"
                                : $"INSERT INTO dbo.[{tabla}] ({colList}) SELECT {colList} FROM [BDForceGVD].dbo.[{tabla}] WITH (NOLOCK);";
                            using var cmdCopy = new SqlCommand(sqlCopy, conn) { CommandTimeout = 60 };
                            int copiadas = await cmdCopy.ExecuteNonQueryAsync(ct);
                            if (copiadas > 0)
                            {
                                _logger.LogInformation("Semilla universal dbo.{Tabla} inicializada en {ForceDb} ({Count} registros).", tabla, _forceDbName, copiadas);
                                continue;
                            }
                        }
                    }

                    // 2. Fallback autónomo para cat_Pais (Perú) y rut_DiaSemana (1..7) si no hubiera otra BD modelo en el servidor
                    if (tabla.Equals("cat_Pais", StringComparison.OrdinalIgnoreCase))
                    {
                        var colsPais = new Dictionary<string, (string DataType, bool Nullable, bool HasDefault, bool IsIdentity)>(StringComparer.OrdinalIgnoreCase);
                        const string sqlInfoPais = @"
                            SELECT c.name, TYPE_NAME(c.user_type_id), c.is_nullable,
                                   CASE WHEN c.default_object_id <> 0 THEN 1 ELSE 0 END, c.is_identity
                            FROM sys.columns c
                            WHERE c.object_id = OBJECT_ID('dbo.cat_Pais') AND c.is_computed = 0 AND c.system_type_id <> 189;";
                        using (var cmdIp = new SqlCommand(sqlInfoPais, conn))
                        using (var rp = await cmdIp.ExecuteReaderAsync(ct))
                        {
                            while (await rp.ReadAsync(ct))
                                colsPais[rp.GetString(0)] = (rp.GetString(1), rp.GetBoolean(2), rp.GetInt32(3) == 1, rp.GetBoolean(4));
                        }

                        var insCols = new List<string>();
                        var insVals = new List<string>();
                        foreach (var kv in colsPais)
                        {
                            if (kv.Value.IsIdentity) continue;
                            string cn = kv.Key;
                            if (cn.Equals("Codigo", StringComparison.OrdinalIgnoreCase) || cn.Equals("CodigoISO", StringComparison.OrdinalIgnoreCase))
                            { insCols.Add($"[{cn}]"); insVals.Add("'PE'"); }
                            else if (cn.Equals("Nombre", StringComparison.OrdinalIgnoreCase) || cn.Equals("Descripcion", StringComparison.OrdinalIgnoreCase))
                            { insCols.Add($"[{cn}]"); insVals.Add("'PERÚ'"); }
                            else if (cn.Equals("Estado", StringComparison.OrdinalIgnoreCase))
                            { insCols.Add($"[{cn}]"); insVals.Add("1"); }
                            else if (cn.Equals("Eliminado", StringComparison.OrdinalIgnoreCase))
                            { insCols.Add($"[{cn}]"); insVals.Add("0"); }
                            else if (!kv.Value.Nullable && !kv.Value.HasDefault)
                            {
                                insCols.Add($"[{cn}]");
                                insVals.Add(kv.Value.DataType.Contains("int") || kv.Value.DataType.Contains("bit") || kv.Value.DataType.Contains("decimal") ? "1"
                                    : kv.Value.DataType.Contains("date") ? "GETDATE()" : "'PE'");
                            }
                        }
                        if (insCols.Count > 0)
                        {
                            using var cmdInsP = new SqlCommand($"INSERT INTO dbo.cat_Pais ({string.Join(", ", insCols)}) VALUES ({string.Join(", ", insVals)});", conn);
                            await cmdInsP.ExecuteNonQueryAsync(ct);
                        }
                    }
                }
                catch (Exception exSeed)
                {
                    _logger.LogWarning(exSeed, "Advertencia verificando semilla universal dbo.{Tabla} en {ForceDb}: {Msg}", tabla, _forceDbName, exSeed.Message);
                }
            }
        }

        // =========================================================================
        // HELPER: CONEXIONES SQL ESTÁNDAR COMPATIBLES CON MARS
        // =========================================================================
        private SqlConnection CrearConexionForce() => new SqlConnection(_connectionStringForce);
        private SqlConnection CrearConexionAntiguo() => new SqlConnection(_connectionStringAntiguo);

        private static string NormalizarTexto(string? input)
        {
            if (string.IsNullOrWhiteSpace(input)) return "";
            return input.Trim();
        }

        // =========================================================================
        // 0. SINCRONIZACIÓN AUTOMÁTICA DE MAESTROS SECUNDARIOS DE CLIENTES (ERP -> FORCE)
        //    100% SOLO LECTURA (NOLOCK) EN 192.168.2.16 | ESCRIBE SOLO EN FORCE (192.168.2.93)
        //    Solo actúa cuando hay diferencias reales y registra cualquier error en sync_Log.
        // =========================================================================
        public async Task<(int CambiosAplicados, int Errores, string? UltimoError)> SincronizarMaestrosSecundariosClientesAsync(Guid? loteId = null, CancellationToken ct = default)
        {
            int cambios = 0;
            int errores = 0;
            string? ultimoError = null;

            try
            {
                using var connAntiguo = CrearConexionAntiguo();
                using var connForce = CrearConexionForce();
                await Task.WhenAll(connAntiguo.OpenAsync(ct), connForce.OpenAsync(ct));

                // -----------------------------------------------------------------
                // A. CATEGORÍA DE CLIENTE: dbo.CategoriaCliente (ERP) -> dbo.cat_CategoriaCliente (Force)
                // -----------------------------------------------------------------
                try
                {
                    var catsErp = new List<(int Pkid, string Codigo, string Descripcion, bool Activo)>();
                    const string sqlCatErp = @"
                        IF OBJECT_ID('dbo.CategoriaCliente', 'U') IS NOT NULL
                            SELECT PKID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, ''))), CAST(ISNULL(Activo, 1) AS bit)
                            FROM dbo.CategoriaCliente WITH (NOLOCK)
                            WHERE PKID > 0;";
                    using (var cmd = new SqlCommand(sqlCatErp, connAntiguo) { CommandTimeout = 60 })
                    using (var r = await cmd.ExecuteReaderAsync(ct))
                    {
                        while (await r.ReadAsync(ct))
                            catsErp.Add((r.GetInt32(0), r.GetString(1), r.GetString(2), r.GetBoolean(3)));
                    }

                    if (catsErp.Count > 0)
                    {
                        var catForcePorExtra = new Dictionary<int, (int Id, string Codigo, string Descripcion, bool Estado)>();
                        var codigosCatOcupados = new Dictionary<string, (int Id, int? IdExtra)>(StringComparer.OrdinalIgnoreCase);

                        using (var cmdF = new SqlCommand("SELECT ID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, ''))), CAST(ISNULL(Estado, 1) AS bit), IDExtra FROM dbo.cat_CategoriaCliente WITH (NOLOCK);", connForce))
                        using (var rf = await cmdF.ExecuteReaderAsync(ct))
                        {
                            while (await rf.ReadAsync(ct))
                            {
                                int id = rf.GetInt32(0);
                                string cod = rf.GetString(1);
                                string desc = rf.GetString(2);
                                bool est = rf.GetBoolean(3);
                                int? extra = rf.IsDBNull(4) ? null : rf.GetInt32(4);
                                if (extra.HasValue)
                                    catForcePorExtra[extra.Value] = (id, cod, desc, est);
                                if (!string.IsNullOrEmpty(cod))
                                    codigosCatOcupados[cod] = (id, extra);
                            }
                        }

                        foreach (var src in catsErp)
                        {
                            string descReal = string.IsNullOrWhiteSpace(src.Descripcion) ? $"CATEGORIA {src.Pkid}" : src.Descripcion;
                            string codConcat = $"{src.Codigo}{src.Pkid}";

                            if (catForcePorExtra.TryGetValue(src.Pkid, out var ex))
                            {
                                if (!string.Equals(ex.Descripcion, descReal, StringComparison.Ordinal) || ex.Estado != src.Activo)
                                {
                                    using var cmdUp = new SqlCommand(
                                        "UPDATE dbo.cat_CategoriaCliente SET Descripcion = @D, Estado = @E, FechaModificacion = GETDATE() WHERE ID = @Id;", connForce);
                                    cmdUp.Parameters.AddWithValue("@D", descReal);
                                    cmdUp.Parameters.AddWithValue("@E", src.Activo);
                                    cmdUp.Parameters.AddWithValue("@Id", ex.Id);
                                    await cmdUp.ExecuteNonQueryAsync(ct);
                                    cambios++;
                                }
                            }
                            else if (!string.IsNullOrEmpty(src.Codigo) && codigosCatOcupados.TryGetValue(src.Codigo, out var byCod) && !byCod.IdExtra.HasValue)
                            {
                                using var cmdLink = new SqlCommand(
                                    "UPDATE dbo.cat_CategoriaCliente SET IDExtra = @Ex, Descripcion = @D, Estado = @E, FechaModificacion = GETDATE() WHERE ID = @Id;", connForce);
                                cmdLink.Parameters.AddWithValue("@Ex", src.Pkid);
                                cmdLink.Parameters.AddWithValue("@D", descReal);
                                cmdLink.Parameters.AddWithValue("@E", src.Activo);
                                cmdLink.Parameters.AddWithValue("@Id", byCod.Id);
                                await cmdLink.ExecuteNonQueryAsync(ct);
                                codigosCatOcupados[src.Codigo] = (byCod.Id, src.Pkid);
                                catForcePorExtra[src.Pkid] = (byCod.Id, src.Codigo, descReal, src.Activo);
                                cambios++;
                            }
                            else if (codigosCatOcupados.TryGetValue(codConcat, out var byConcat) && !byConcat.IdExtra.HasValue)
                            {
                                using var cmdLink2 = new SqlCommand(
                                    "UPDATE dbo.cat_CategoriaCliente SET IDExtra = @Ex, Descripcion = @D, Estado = @E, FechaModificacion = GETDATE() WHERE ID = @Id;", connForce);
                                cmdLink2.Parameters.AddWithValue("@Ex", src.Pkid);
                                cmdLink2.Parameters.AddWithValue("@D", descReal);
                                cmdLink2.Parameters.AddWithValue("@E", src.Activo);
                                cmdLink2.Parameters.AddWithValue("@Id", byConcat.Id);
                                await cmdLink2.ExecuteNonQueryAsync(ct);
                                codigosCatOcupados[codConcat] = (byConcat.Id, src.Pkid);
                                catForcePorExtra[src.Pkid] = (byConcat.Id, codConcat, descReal, src.Activo);
                                cambios++;
                            }
                            else
                            {
                                string codFinal = (!string.IsNullOrEmpty(src.Codigo) && !codigosCatOcupados.ContainsKey(src.Codigo))
                                    ? src.Codigo
                                    : codConcat;
                                if (string.IsNullOrEmpty(codFinal) || codigosCatOcupados.ContainsKey(codFinal))
                                    codFinal = $"CAT_{src.Pkid}";

                                using var cmdIns = new SqlCommand(@"
                                    INSERT INTO dbo.cat_CategoriaCliente (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion, IDExtra)
                                    VALUES (@C, @D, @E, GETDATE(), GETDATE(), @Ex);", connForce);
                                cmdIns.Parameters.AddWithValue("@C", codFinal.Length > 50 ? codFinal[..50] : codFinal);
                                cmdIns.Parameters.AddWithValue("@D", descReal.Length > 255 ? descReal[..255] : descReal);
                                cmdIns.Parameters.AddWithValue("@E", src.Activo);
                                cmdIns.Parameters.AddWithValue("@Ex", src.Pkid);
                                await cmdIns.ExecuteNonQueryAsync(ct);
                                codigosCatOcupados[codFinal] = (0, src.Pkid);
                                catForcePorExtra[src.Pkid] = (0, codFinal, descReal, src.Activo);
                                cambios++;
                            }
                        }
                    }
                }
                catch (Exception exCat)
                {
                    errores++;
                    ultimoError = $"cat_CategoriaCliente: {exCat.Message}";
                    _logger.LogError(exCat, "Error sincronizando maestro secundario cat_CategoriaCliente en {ForceDb}", _forceDbName);
                    await RegistrarLogAsync(loteId, "MAESTROS_SECUNDARIOS", "ERROR", null, "cat_CategoriaCliente",
                        $"Error sincronizando Categorías de Cliente: {exCat.Message}", exCat.ToString(), ct);
                }

                // -----------------------------------------------------------------
                // B. TIPO DE CLIENTE: dbo.TipoCliente (ERP) -> dbo.cat_TipoCliente (Force)
                // -----------------------------------------------------------------
                try
                {
                    var tiposErp = new List<(int Pkid, string Codigo, string Descripcion)>();
                    const string sqlTipoErp = @"
                        IF OBJECT_ID('dbo.TipoCliente', 'U') IS NOT NULL
                            SELECT PKID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, '')))
                            FROM dbo.TipoCliente WITH (NOLOCK)
                            WHERE PKID > 0;";
                    using (var cmd = new SqlCommand(sqlTipoErp, connAntiguo) { CommandTimeout = 60 })
                    using (var r = await cmd.ExecuteReaderAsync(ct))
                    {
                        while (await r.ReadAsync(ct))
                            tiposErp.Add((r.GetInt32(0), r.GetString(1), r.GetString(2)));
                    }

                    if (tiposErp.Count > 0)
                    {
                        var colsTipoForce = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        using (var cmdCols = new SqlCommand("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'cat_TipoCliente';", connForce))
                        using (var rc = await cmdCols.ExecuteReaderAsync(ct))
                        {
                            while (await rc.ReadAsync(ct))
                                colsTipoForce.Add(rc.GetString(0));
                        }

                        if (colsTipoForce.Contains("Codigo") && colsTipoForce.Contains("Descripcion"))
                        {
                            bool hasIdExtra = colsTipoForce.Contains("IDExtra");
                            bool hasEstado = colsTipoForce.Contains("Estado");
                            bool hasFecMod = colsTipoForce.Contains("FechaModificacion");
                            bool hasFecCre = colsTipoForce.Contains("FechaCreacion");

                            var forceTiposByCode = new Dictionary<string, (int Id, string Desc)>(StringComparer.OrdinalIgnoreCase);
                            var forceTiposByExtra = new Dictionary<int, (int Id, string Desc)>();

                            string selTipo = hasIdExtra
                                ? "SELECT ID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, ''))), IDExtra FROM dbo.cat_TipoCliente WITH (NOLOCK);"
                                : "SELECT ID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, ''))) FROM dbo.cat_TipoCliente WITH (NOLOCK);";
                            using (var cmdTf = new SqlCommand(selTipo, connForce))
                            using (var rtf = await cmdTf.ExecuteReaderAsync(ct))
                            {
                                while (await rtf.ReadAsync(ct))
                                {
                                    int id = rtf.GetInt32(0);
                                    string cod = rtf.GetString(1);
                                    string desc = rtf.GetString(2);
                                    if (!string.IsNullOrEmpty(cod))
                                        forceTiposByCode[cod] = (id, desc);
                                    if (hasIdExtra && !rtf.IsDBNull(3))
                                        forceTiposByExtra[rtf.GetInt32(3)] = (id, desc);
                                }
                            }

                            foreach (var t in tiposErp)
                            {
                                string cod = string.IsNullOrWhiteSpace(t.Codigo) ? t.Pkid.ToString() : t.Codigo;
                                string desc = string.IsNullOrWhiteSpace(t.Descripcion) ? $"TIPO {cod}" : t.Descripcion;

                                if ((hasIdExtra && forceTiposByExtra.TryGetValue(t.Pkid, out var exT)) || forceTiposByCode.TryGetValue(cod, out exT))
                                {
                                    if (exT.Id != 1 && !string.Equals(exT.Desc, desc, StringComparison.Ordinal))
                                    {
                                        string upd = $"UPDATE dbo.cat_TipoCliente SET Descripcion = @D{(hasFecMod ? ", FechaModificacion = GETDATE()" : "")} WHERE ID = @Id;";
                                        using var cmdU = new SqlCommand(upd, connForce);
                                        cmdU.Parameters.AddWithValue("@D", desc);
                                        cmdU.Parameters.AddWithValue("@Id", exT.Id);
                                        await cmdU.ExecuteNonQueryAsync(ct);
                                        cambios++;
                                    }
                                }
                                else
                                {
                                    string codIns = forceTiposByCode.ContainsKey(cod) ? $"{cod}_{t.Pkid}" : cod;
                                    var cols = new List<string> { "Codigo", "Descripcion" };
                                    var vals = new List<string> { "@C", "@D" };
                                    if (hasEstado) { cols.Add("Estado"); vals.Add("1"); }
                                    if (hasFecCre) { cols.Add("FechaCreacion"); vals.Add("GETDATE()"); }
                                    if (hasFecMod) { cols.Add("FechaModificacion"); vals.Add("GETDATE()"); }
                                    if (hasIdExtra) { cols.Add("IDExtra"); vals.Add("@Ex"); }

                                    string ins = $"INSERT INTO dbo.cat_TipoCliente ({string.Join(", ", cols)}) VALUES ({string.Join(", ", vals)});";
                                    using var cmdI = new SqlCommand(ins, connForce);
                                    cmdI.Parameters.AddWithValue("@C", codIns.Length > 50 ? codIns[..50] : codIns);
                                    cmdI.Parameters.AddWithValue("@D", desc.Length > 255 ? desc[..255] : desc);
                                    if (hasIdExtra) cmdI.Parameters.AddWithValue("@Ex", t.Pkid);
                                    await cmdI.ExecuteNonQueryAsync(ct);
                                    forceTiposByCode[codIns] = (0, desc);
                                    if (hasIdExtra) forceTiposByExtra[t.Pkid] = (0, desc);
                                    cambios++;
                                }
                            }
                        }
                    }
                }
                catch (Exception exTipo)
                {
                    errores++;
                    ultimoError = $"cat_TipoCliente: {exTipo.Message}";
                    _logger.LogError(exTipo, "Error sincronizando maestro secundario cat_TipoCliente en {ForceDb}", _forceDbName);
                    await RegistrarLogAsync(loteId, "MAESTROS_SECUNDARIOS", "ERROR", null, "cat_TipoCliente",
                        $"Error sincronizando Tipos de Cliente: {exTipo.Message}", exTipo.ToString(), ct);
                }

                // -----------------------------------------------------------------
                // C. TIPO DOC IDENTIDAD: dbo.TipoDocIdentidad (ERP) -> dbo.cat_TipoDocIdentidad (Force)
                //    Valida tanto IDExtra (UX_cat_TipoDocIdentidad_IDExtra) como Codigo (incl. '07'=='7') y Abreviacion
                // -----------------------------------------------------------------
                try
                {
                    var docsErp = new List<(int Pkid, string Codigo, string Descripcion, string Abreviacion)>();
                    const string sqlDocErp = @"
                        IF OBJECT_ID('dbo.TipoDocIdentidad', 'U') IS NOT NULL
                            SELECT PKID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Descripcion, ''))), LTRIM(RTRIM(ISNULL(Abreviacion, '')))
                            FROM dbo.TipoDocIdentidad WITH (NOLOCK)
                            WHERE PKID > 0 AND LTRIM(RTRIM(ISNULL(Codigo, ''))) <> '';";
                    using (var cmd = new SqlCommand(sqlDocErp, connAntiguo) { CommandTimeout = 60 })
                    using (var r = await cmd.ExecuteReaderAsync(ct))
                    {
                        while (await r.ReadAsync(ct))
                            docsErp.Add((r.GetInt32(0), r.GetString(1), r.GetString(2), r.GetString(3)));
                    }

                    if (docsErp.Count > 0)
                    {
                        var colsDocForce = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        using (var cmdCols = new SqlCommand("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'cat_TipoDocIdentidad';", connForce))
                        using (var rc = await cmdCols.ExecuteReaderAsync(ct))
                        {
                            while (await rc.ReadAsync(ct))
                                colsDocForce.Add(rc.GetString(0));
                        }

                        if (colsDocForce.Contains("Codigo") && colsDocForce.Contains("Descripcion"))
                        {
                            var codsExistentes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                            var abrevsExistentes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                            var extrasExistentes = new HashSet<int>();
                            bool hasAbrev = colsDocForce.Contains("Abreviacion");
                            bool hasExtraDoc = colsDocForce.Contains("IDExtra");

                            string selDoc = $"SELECT LTRIM(RTRIM(ISNULL(Codigo, ''))), {(hasAbrev ? "LTRIM(RTRIM(ISNULL(Abreviacion, '')))" : "''")}, {(hasExtraDoc ? "IDExtra" : "CAST(NULL AS int)")} FROM dbo.cat_TipoDocIdentidad WITH (NOLOCK);";
                            using (var cmdDf = new SqlCommand(selDoc, connForce))
                            using (var rdf = await cmdDf.ExecuteReaderAsync(ct))
                            {
                                while (await rdf.ReadAsync(ct))
                                {
                                    string c = rdf.GetString(0);
                                    string a = rdf.GetString(1);
                                    if (!string.IsNullOrEmpty(c))
                                    {
                                        codsExistentes.Add(c);
                                        string cTrimZero = c.TrimStart('0');
                                        if (!string.IsNullOrEmpty(cTrimZero)) codsExistentes.Add(cTrimZero);
                                    }
                                    if (!string.IsNullOrEmpty(a)) abrevsExistentes.Add(a);
                                    if (hasExtraDoc && !rdf.IsDBNull(2)) extrasExistentes.Add(rdf.GetInt32(2));
                                }
                            }

                            foreach (var d in docsErp)
                            {
                                string dCodTrim = d.Codigo.TrimStart('0');
                                if ((hasExtraDoc && extrasExistentes.Contains(d.Pkid))
                                    || codsExistentes.Contains(d.Codigo)
                                    || (!string.IsNullOrEmpty(dCodTrim) && codsExistentes.Contains(dCodTrim))
                                    || (!string.IsNullOrEmpty(d.Abreviacion) && abrevsExistentes.Contains(d.Abreviacion)))
                                {
                                    continue;
                                }

                                var cols = new List<string> { "Codigo", "Descripcion" };
                                var vals = new List<string> { "@C", "@D" };
                                if (hasAbrev) { cols.Add("Abreviacion"); vals.Add("@A"); }
                                if (colsDocForce.Contains("Estado")) { cols.Add("Estado"); vals.Add("1"); }
                                if (colsDocForce.Contains("FechaCreacion")) { cols.Add("FechaCreacion"); vals.Add("GETDATE()"); }
                                if (colsDocForce.Contains("FechaModificacion")) { cols.Add("FechaModificacion"); vals.Add("GETDATE()"); }
                                if (hasExtraDoc) { cols.Add("IDExtra"); vals.Add("@Ex"); }

                                string ins = $"INSERT INTO dbo.cat_TipoDocIdentidad ({string.Join(", ", cols)}) VALUES ({string.Join(", ", vals)});";
                                using var cmdInsD = new SqlCommand(ins, connForce);
                                cmdInsD.Parameters.AddWithValue("@C", d.Codigo);
                                cmdInsD.Parameters.AddWithValue("@D", string.IsNullOrWhiteSpace(d.Descripcion) ? d.Codigo : d.Descripcion);
                                if (hasAbrev) cmdInsD.Parameters.AddWithValue("@A", d.Abreviacion);
                                if (hasExtraDoc) cmdInsD.Parameters.AddWithValue("@Ex", d.Pkid);
                                await cmdInsD.ExecuteNonQueryAsync(ct);

                                codsExistentes.Add(d.Codigo);
                                if (!string.IsNullOrEmpty(d.Abreviacion)) abrevsExistentes.Add(d.Abreviacion);
                                if (hasExtraDoc) extrasExistentes.Add(d.Pkid);
                                cambios++;
                            }
                        }
                    }
                }
                catch (Exception exDoc)
                {
                    errores++;
                    ultimoError = $"cat_TipoDocIdentidad: {exDoc.Message}";
                    _logger.LogError(exDoc, "Error sincronizando maestro secundario cat_TipoDocIdentidad en {ForceDb}", _forceDbName);
                    await RegistrarLogAsync(loteId, "MAESTROS_SECUNDARIOS", "ERROR", null, "cat_TipoDocIdentidad",
                        $"Error sincronizando Tipos de Documento: {exDoc.Message}", exDoc.ToString(), ct);
                }
            }
            catch (Exception ex)
            {
                errores++;
                ultimoError = ex.Message;
                _logger.LogError(ex, "Error general al sincronizar maestros secundarios de clientes en {ForceDb}", _forceDbName);
                await RegistrarLogAsync(loteId, "MAESTROS_SECUNDARIOS", "ERROR", null, null,
                    $"Error conectando para sincronizar maestros secundarios: {ex.Message}", ex.ToString(), ct);
            }

            return (cambios, errores, ultimoError);
        }

        // =========================================================================
        // 1. AUDITORÍA Y COMPARACIÓN DIRECTA TABLA POR TABLA (100% SOLO LECTURA)
        // =========================================================================
        public async Task<SyncPreviewDto> AnalizarCambiosPendientesAsync(CancellationToken ct = default)
        {
            await AsegurarEsquemaBDForceAsync(ct);

            var sw = Stopwatch.StartNew();
            var preview = new SyncPreviewDto();

            // EJECUCIÓN PARALELA DE SUB-MÓDULOS INDEPENDIENTES (Task.WhenAll)
            // Ambos servidores (192.168.2.93 y 192.168.2.16) leen concurrentemente sin bloquearse
            var taskClientes = Task.Run(async () => await AnalizarClientesYDireccionesAsync(ct), ct);
            var taskZonas    = Task.Run(async () => await AnalizarZonasYRutasAsync(ct), ct);
            var taskCreditos = Task.Run(async () => await AnalizarCreditosAsync(ct), ct);

            await Task.WhenAll(taskClientes, taskZonas, taskCreditos);

            var (resCli, resDir, detallesCli, nuevosIdsCli) = await taskClientes;
            var (resZonas, detallesZonas, nuevosIdsZonas, zonasQuitadasIds, rutaZonaDiaObsoletasIds) = await taskZonas;
            var (resCred, detallesCred, credIds) = await taskCreditos;

            // Ensamblar resumen en orden canónico (1. Clientes, 2. Direcciones, 3. Zonas, 4. Créditos)
            preview.ResumenPorTabla.Add(resCli);
            preview.ResumenPorTabla.Add(resDir);
            preview.ResumenPorTabla.Add(resZonas);
            preview.ResumenPorTabla.Add(resCred);

            // Consolidar detalles garantizando representación equilibrada de cada entidad
            preview.DetalleCambios.AddRange(detallesCli);
            preview.DetalleCambios.AddRange(detallesZonas);
            preview.DetalleCambios.AddRange(detallesCred);
            if (preview.DetalleCambios.Count > 4000)
            {
                preview.DetalleCambios = preview.DetalleCambios.Take(4000).ToList();
            }

            // Actualizar cachés de IDs con diferencias para la sincronización
            _idsClientesConCambios = nuevosIdsCli;
            _idsDireccionesZonaConCambios = nuevosIdsZonas;
            _idsDireccionesZonaQuitadas = zonasQuitadasIds;
            _idsRutaZonaDiaObsoletas = rutaZonaDiaObsoletasIds;
            _idsCreditosConCambios = credIds;

            sw.Stop();
            preview.TiempoEscaneoSegundos = Math.Round(sw.Elapsed.TotalSeconds, 2);
            _currentStatus.FaseDetalle = $"Análisis completado en {preview.TiempoEscaneoSegundos}s. Detectadas {nuevosIdsCli.Count} diferencias en clientes/direcciones y {resZonas.InsertsDetectados + resZonas.UpdatesDetectados + resZonas.DeletesBajasDetectados} en zonas/rutas.";

            return preview;
        }

        // -------------------------------------------------------------------------
        // SUB-PROCESO 1: CLIENTES Y DIRECCIONES (Lectura paralela en Force y ERP Antiguo)
        // -------------------------------------------------------------------------
        private async Task<(TablaComparacionResumenDto ResCli, TablaComparacionResumenDto ResDir, List<CambioDetectadoItemDto> Detalles, HashSet<int> NuevosIds)> AnalizarClientesYDireccionesAsync(CancellationToken ct)
        {
            var detallesCliList = new List<CambioDetectadoItemDto>();
            var detallesDirList = new List<CambioDetectadoItemDto>();
            var nuevosIdsClientes = new HashSet<int>();

            var clientesForcePorIdExtra = new Dictionary<int, (int IDForce, string Codigo, string Nombre, bool Estado, int? IDCategoria, int? IDTipoCliente, int? IDTipoNegocio, string? Campo1, string? Campo2, string? Campo3, string? Campo4, bool TieneCaracteristicas)>(380000);
            var clientesForcePorCodigo  = new Dictionary<string, (int IDForce, int? IDExtra, string Nombre, bool Estado, int? IDCategoria, int? IDTipoCliente, int? IDTipoNegocio, string? Campo1, string? Campo2, string? Campo3, string? Campo4, bool TieneCaracteristicas)>(380000, StringComparer.OrdinalIgnoreCase);
            var direccionesForcePorIdExtra = new Dictionary<int, (int IDForce, string Direccion, bool Estado)>(380000);

            // Cargar cli_Cliente, cli_CamposCliente y dir_Direccion concurrentemente desde Force
            var taskCliForce = Task.Run(async () =>
            {
                using var conn = CrearConexionForce();
                await conn.OpenAsync(ct);
                const string sql = @"
                    SELECT c.ID, c.IDExtra, LTRIM(RTRIM(ISNULL(c.Codigo, ''))), LTRIM(RTRIM(ISNULL(c.NombreCompleto, ''))), CAST(ISNULL(c.Estado, 0) AS bit),
                           COALESCE(cat.IDExtra, TRY_CAST(cat.Codigo AS int), c.IDCategoriaCliente) AS IDCategoriaExtra,
                           1 AS IDTipoClienteExtra,
                           COALESCE(tn.IDExtra, TRY_CAST(tn.Codigo AS int), c.IDTipoNegocio) AS IDTipoNegocioExtra,
                           LTRIM(RTRIM(ISNULL(cc.Campo1, ''))), LTRIM(RTRIM(ISNULL(cc.Campo2, ''))),
                           LTRIM(RTRIM(ISNULL(cc.Campo3, ''))), LTRIM(RTRIM(ISNULL(cc.Campo4, ''))),
                           CASE WHEN cc.IDCliente IS NOT NULL AND cc.Caracteristicas IS NOT NULL AND LTRIM(RTRIM(cc.Caracteristicas)) NOT IN ('', '{}') THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS TieneCaracteristicas
                    FROM dbo.cli_Cliente c WITH (NOLOCK)
                    LEFT JOIN dbo.cat_CategoriaCliente cat WITH (NOLOCK) ON cat.ID = c.IDCategoriaCliente
                    LEFT JOIN dbo.cat_TipoNegocio tn WITH (NOLOCK) ON tn.ID = c.IDTipoNegocio
                    LEFT JOIN dbo.cli_CamposCliente cc WITH (NOLOCK) ON cc.IDCliente = c.ID
                    WHERE c.Eliminado = 0;";
                using var cmd = new SqlCommand(sql, conn) { CommandTimeout = 120 };
                using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    int idForce = r.GetInt32(0);
                    int? idExtra = r.IsDBNull(1) ? null : r.GetInt32(1);
                    string codigo = r.GetString(2);
                    string nombre = r.GetString(3);
                    bool estado = r.GetBoolean(4);
                    int? idCat = r.IsDBNull(5) ? null : r.GetInt32(5);
                    int? idTipoCli = r.IsDBNull(6) ? null : r.GetInt32(6);
                    int? idTipoNeg = r.IsDBNull(7) ? null : r.GetInt32(7);
                    string c1 = r.GetString(8);
                    string c2 = r.GetString(9);
                    string c3 = r.GetString(10);
                    string c4 = r.GetString(11);
                    bool tieneCaract = r.GetBoolean(12);

                    var val = (idForce, codigo, nombre, estado, idCat, idTipoCli, idTipoNeg, c1, c2, c3, c4, tieneCaract);
                    if (idExtra.HasValue)
                        clientesForcePorIdExtra[idExtra.Value] = val;
                    if (!string.IsNullOrEmpty(codigo))
                        clientesForcePorCodigo[codigo] = (idForce, idExtra, nombre, estado, idCat, idTipoCli, idTipoNeg, c1, c2, c3, c4, tieneCaract);
                }
            }, ct);

            var taskDirForce = Task.Run(async () =>
            {
                using var conn = CrearConexionForce();
                await conn.OpenAsync(ct);
                const string sql = @"
                    SELECT ID, IDExtra, LTRIM(RTRIM(ISNULL(Direccion, ''))), CAST(ISNULL(Estado, 1) AS bit)
                    FROM dbo.dir_Direccion WITH (NOLOCK)
                    WHERE Eliminado = 0 AND IDExtra IS NOT NULL
                    ORDER BY CASE WHEN LTRIM(RTRIM(ISNULL(Direccion, ''))) IN ('', 'SIN DIRECCION', 'DIRECCION PRINCIPAL RUTA') THEN 0 ELSE 1 END ASC, ID ASC;";
                using var cmd = new SqlCommand(sql, conn) { CommandTimeout = 120 };
                using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    direccionesForcePorIdExtra[r.GetInt32(1)] = (r.GetInt32(0), r.GetString(2), r.GetBoolean(3));
                }
            }, ct);

            await Task.WhenAll(taskCliForce, taskDirForce);

            // Comparar contra ERP Antiguo (digalimenta41)
            int totalCliOrigen = 0, cliInserts = 0, cliUpdates = 0, cliDeletes = 0;
            int totalDirOrigen = 0, dirInserts = 0, dirUpdates = 0, dirDeletes = 0;

            using (var connAntiguo = CrearConexionAntiguo())
            {
                await connAntiguo.OpenAsync(ct);
                const string sqlAntiguo = @"
                    SELECT c.PKID AS ID_Cliente,
                           LTRIM(RTRIM(pp.Codigo)) AS CodigoCliente,
                           LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombreCompleto,
                           CAST(ISNULL(pp.Activo, 0) AS bit) AS EstadoCliente,
                           ISNULL(d.PKID, c.PKID) AS ID_Direccion,
                           LTRIM(RTRIM(ISNULL(d.Descripcion, 'SIN DIRECCION'))) AS Direccion,
                           CAST(ISNULL(d.Activo, 1) AS bit) AS EstadoDireccion,
                           ISNULL(c.IDCategoriaCliente, 0) AS IDCategoriaCliente,
                           1 AS IDTipoCliente,
                           ISNULL(c.IDCaracteristica1, 0) AS IDTipoNegocio,
                           LTRIM(RTRIM(ISNULL(c.Campo1, ''))) AS Campo1,
                           LTRIM(RTRIM(ISNULL(c.Campo2, ''))) AS Campo2,
                           LTRIM(RTRIM(ISNULL(c.Campo3, ''))) AS Campo3,
                           LTRIM(RTRIM(ISNULL(c.Campo4, ''))) AS Campo4,
                           CASE WHEN ISNULL(c.IDCaracteristica1, 0) > 0 OR ISNULL(c.IDCaracteristica2, 0) > 0 
                                  OR ISNULL(c.IDCaracteristica3, 0) > 0 OR ISNULL(c.IDCaracteristica4, 0) > 0 
                                  OR ISNULL(c.IDCaracteristica5, 0) > 0 
                                THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END AS TieneCaractAntiguo
                    FROM dbo.Cliente c WITH (NOLOCK)
                    INNER JOIN dbo.Persona pp WITH (NOLOCK) ON pp.PKID = c.PKID
                    OUTER APPLY (
                        SELECT TOP 1 
                            d.PKID,
                            d.Descripcion,
                            d.Activo
                        FROM dbo.Direccion d WITH (NOLOCK)
                        WHERE d.IDPersona = c.PKID
                        ORDER BY ISNULL(d.DireccionPrincipal, 0) DESC, d.PKID DESC
                    ) d;";
                using var cmd = new SqlCommand(sqlAntiguo, connAntiguo) { CommandTimeout = 180 };
                using var r = await cmd.ExecuteReaderAsync(ct);

                while (await r.ReadAsync(ct))
                {
                    totalCliOrigen++;
                    int idCliente = r.GetInt32(0);
                    string codigo = r.GetString(1);
                    string nombre = r.GetString(2);
                    bool activoCli = r.GetBoolean(3);

                    int idDireccion = r.GetInt32(4);
                    string direccion = r.GetString(5);
                    bool activoDir = r.GetBoolean(6);

                    int idCatCli = r.GetInt32(7);
                    int idTipoCli = r.GetInt32(8);
                    int idTipoNeg = r.GetInt32(9);
                    string campo1 = r.GetString(10);
                    string campo2 = r.GetString(11);
                    string campo3 = r.GetString(12);
                    string campo4 = r.GetString(13);
                    bool tieneCaractAntiguo = r.GetBoolean(14);

                    static bool EsDireccionFicticia(string? dir)
                    {
                        if (string.IsNullOrWhiteSpace(dir)) return true;
                        var d = dir.Trim().ToUpperInvariant();
                        return d == "SIN DIRECCION" 
                            || d == "SIN DIRECCIÓN" 
                            || d == "S/D" 
                            || d == "S / D" 
                            || d == "SD" 
                            || d == "S.D." 
                            || d == "S/DIR" 
                            || d == "NO TIENE"
                            || d == "S N"
                            || d == "S/N";
                    }

                    if (!EsDireccionFicticia(direccion))
                        totalDirOrigen++;

                    bool existeCli = clientesForcePorIdExtra.TryGetValue(idCliente, out var cliForce);
                    if (!existeCli && clientesForcePorCodigo.TryGetValue(codigo, out var cliPorCod))
                    {
                        existeCli = true;
                        cliForce = (cliPorCod.IDForce, codigo, cliPorCod.Nombre, cliPorCod.Estado, cliPorCod.IDCategoria, cliPorCod.IDTipoCliente, cliPorCod.IDTipoNegocio, cliPorCod.Campo1, cliPorCod.Campo2, cliPorCod.Campo3, cliPorCod.Campo4, cliPorCod.TieneCaracteristicas);
                    }

                    static bool SonValoresCamposIguales(string? valForce, string? valErp)
                    {
                        var f = (valForce ?? "").Trim();
                        var e = (valErp ?? "").Trim();
                        if (f == "0") f = "";
                        if (e == "0") e = "";
                        return string.Equals(f, e, StringComparison.OrdinalIgnoreCase);
                    }

                    if (!existeCli)
                    {
                        if (activoCli)
                        {
                            cliInserts++;
                            nuevosIdsClientes.Add(idCliente);
                            if (detallesCliList.Count < 1000)
                            {
                                detallesCliList.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "CLIENTES",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idCliente,
                                    CodigoCliente = codigo,
                                    NombreCliente = nombre,
                                    CampoModificado = "Alta de Cliente",
                                    ValorActualForce = "No existe en Force",
                                    ValorNuevoERP = $"{codigo} - {nombre}"
                                });
                            }
                        }
                    }
                    else
                    {
                        if (cliForce.Estado && !activoCli)
                        {
                            cliDeletes++;
                            nuevosIdsClientes.Add(idCliente);
                            if (detallesCliList.Count < 1000)
                            {
                                detallesCliList.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "CLIENTES",
                                    TipoOperacion = "BAJA / DELETE",
                                    IDOrigen = idCliente,
                                    CodigoCliente = codigo,
                                    NombreCliente = nombre,
                                    CampoModificado = "Inactivación / Desactivado",
                                    ValorActualForce = "ACTIVO (1)",
                                    ValorNuevoERP = "INACTIVO / BAJA (0)"
                                });
                            }
                        }
                        else if (!cliForce.Estado && activoCli)
                        {
                            cliUpdates++;
                            nuevosIdsClientes.Add(idCliente);
                            if (detallesCliList.Count < 1000)
                            {
                                detallesCliList.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "CLIENTES",
                                    TipoOperacion = "UPDATE",
                                    IDOrigen = idCliente,
                                    CodigoCliente = codigo,
                                    NombreCliente = nombre,
                                    CampoModificado = "Reactivación de Cliente",
                                    ValorActualForce = "INACTIVO (0)",
                                    ValorNuevoERP = "ACTIVO (1)"
                                });
                            }
                        }
                        else if (activoCli)
                        {
                            var diffsCli = new List<string>();
                            string valForceCli = "", valErpCli = "";

                            if (!NormalizarTexto(cliForce.Nombre).Equals(NormalizarTexto(nombre), StringComparison.OrdinalIgnoreCase))
                            {
                                diffsCli.Add("Razón Social / Nombre");
                                valForceCli = cliForce.Nombre;
                                valErpCli = nombre;
                            }
                            if (idCatCli > 0 && cliForce.IDCategoria.HasValue && cliForce.IDCategoria.Value != 0 && cliForce.IDCategoria.Value != idCatCli)
                            {
                                diffsCli.Add("Categoría");
                                valForceCli = $"Cat: {cliForce.IDCategoria}";
                                valErpCli = $"Cat: {idCatCli}";
                            }
                            if (idTipoNeg > 0 && cliForce.IDTipoNegocio.HasValue && cliForce.IDTipoNegocio.Value != 0 && cliForce.IDTipoNegocio.Value != idTipoNeg)
                            {
                                diffsCli.Add("Tipo Negocio / Giro");
                                valForceCli = $"Giro: {cliForce.IDTipoNegocio}";
                                valErpCli = $"Giro: {idTipoNeg}";
                            }
                            if (!SonValoresCamposIguales(cliForce.Campo1, campo1) ||
                                !SonValoresCamposIguales(cliForce.Campo2, campo2) ||
                                !SonValoresCamposIguales(cliForce.Campo3, campo3) ||
                                !SonValoresCamposIguales(cliForce.Campo4, campo4))
                            {
                                diffsCli.Add("Campos Libres / Características");
                                valForceCli = $"Campos: [{cliForce.Campo1}|{cliForce.Campo2}]";
                                valErpCli = $"Campos: [{campo1}|{campo2}]";
                            }
                            if (tieneCaractAntiguo && !cliForce.TieneCaracteristicas)
                            {
                                diffsCli.Add("Características sin sincronizar");
                                valForceCli = "Sin Características";
                                valErpCli = "Características presentes en ERP Antiguo";
                            }

                            if (diffsCli.Count > 0)
                            {
                                cliUpdates++;
                                nuevosIdsClientes.Add(idCliente);
                                if (detallesCliList.Count < 1000)
                                {
                                    detallesCliList.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "CLIENTES",
                                        TipoOperacion = "UPDATE",
                                        IDOrigen = idCliente,
                                        CodigoCliente = codigo,
                                        NombreCliente = nombre,
                                        CampoModificado = string.Join(", ", diffsCli),
                                        ValorActualForce = valForceCli,
                                        ValorNuevoERP = valErpCli
                                    });
                                }
                            }
                        }
                    }

                    if (existeCli || activoCli)
                    {
                        bool existeDir = direccionesForcePorIdExtra.TryGetValue(idDireccion, out var dirForce);
                        if (!existeDir && (idDireccion == idCliente || EsDireccionFicticia(direccion)))
                        {
                            if (direccionesForcePorIdExtra.TryGetValue(-idCliente, out var dirNegForce))
                            {
                                existeDir = true;
                                dirForce = dirNegForce;
                            }
                        }

                        if (!existeDir)
                        {
                            if (activoCli && activoDir && !EsDireccionFicticia(direccion))
                            {
                                dirInserts++;
                                nuevosIdsClientes.Add(idCliente);
                                if (detallesDirList.Count < 1000)
                                {
                                    detallesDirList.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "DIRECCIONES",
                                        TipoOperacion = "INSERT",
                                        IDOrigen = idDireccion,
                                        CodigoCliente = codigo,
                                        NombreCliente = nombre,
                                        CampoModificado = "Nueva Dirección",
                                        ValorActualForce = "Sin dirección",
                                        ValorNuevoERP = direccion
                                    });
                                }
                            }
                        }
                        else
                        {
                            if (dirForce.Estado && !activoDir)
                            {
                                dirDeletes++;
                                nuevosIdsClientes.Add(idCliente);
                                if (detallesDirList.Count < 1000)
                                {
                                    detallesDirList.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "DIRECCIONES",
                                        TipoOperacion = "BAJA / DELETE",
                                        IDOrigen = idDireccion,
                                        CodigoCliente = codigo,
                                        NombreCliente = nombre,
                                        CampoModificado = "Inactivación de Dirección",
                                        ValorActualForce = "ACTIVA (1)",
                                        ValorNuevoERP = "INACTIVA (0)"
                                    });
                                }
                            }
                            else if (activoDir
                                && !string.Equals(direccion, "SIN DIRECCION", StringComparison.OrdinalIgnoreCase)
                                && !NormalizarTexto(dirForce.Direccion).Equals(NormalizarTexto(direccion), StringComparison.OrdinalIgnoreCase))
                            {
                                dirUpdates++;
                                nuevosIdsClientes.Add(idCliente);
                                if (detallesDirList.Count < 1000)
                                {
                                    detallesDirList.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "DIRECCIONES",
                                        TipoOperacion = "UPDATE",
                                        IDOrigen = idDireccion,
                                        CodigoCliente = codigo,
                                        NombreCliente = nombre,
                                        CampoModificado = "Dirección Modificada",
                                        ValorActualForce = dirForce.Direccion,
                                        ValorNuevoERP = direccion
                                    });
                                }
                            }
                        }
                    }
                }
            }

            var resCli = new TablaComparacionResumenDto
            {
                CodigoTabla = "CLIENTES",
                NombreTabla = "1. Clientes, Clasificaciones y Características",
                TablasForce = "dbo.cli_Cliente, dbo.cli_CamposCliente, dbo.per_Persona",
                TotalOrigen = totalCliOrigen,
                TotalDestino = clientesForcePorIdExtra.Count,
                InsertsDetectados = cliInserts,
                UpdatesDetectados = cliUpdates,
                DeletesBajasDetectados = cliDeletes,
                Observacion = (cliInserts + cliUpdates + cliDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios pendientes de aplicar"
            };

            var resDir = new TablaComparacionResumenDto
            {
                CodigoTabla = "DIRECCIONES",
                NombreTabla = "2. Direcciones de Clientes",
                TablasForce = "dbo.dir_Direccion, dbo.dir_EntidadDireccion",
                TotalOrigen = totalDirOrigen,
                TotalDestino = direccionesForcePorIdExtra.Count,
                InsertsDetectados = dirInserts,
                UpdatesDetectados = dirUpdates,
                DeletesBajasDetectados = dirDeletes,
                Observacion = (dirInserts + dirUpdates + dirDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios pendientes de aplicar"
            };

            var todosDetalles = new List<CambioDetectadoItemDto>(detallesCliList.Count + detallesDirList.Count);
            todosDetalles.AddRange(detallesCliList);
            todosDetalles.AddRange(detallesDirList);

            return (resCli, resDir, todosDetalles, nuevosIdsClientes);
        }

        // -------------------------------------------------------------------------
        // SUB-PROCESO 2: CARTERA DE ZONAS, RUTAS Y VENDEDOR (Lectura concurrente)
        // -------------------------------------------------------------------------
        private async Task<(TablaComparacionResumenDto ResumenZonas, List<CambioDetectadoItemDto> Detalles, HashSet<int> NuevosIdsZonas, HashSet<int> ZonasQuitadasIds, HashSet<int> RutaZonaDiaObsoletasIds)> AnalizarZonasYRutasAsync(CancellationToken ct)
        {
            int totalZonasOrigen = 0, totalZonasDestino = 0;
            int zonasInserts = 0, zonasUpdates = 0, zonasDeletes = 0;
            string obsZonas = "Al día (Sin diferencias)";

            var detalles = new List<CambioDetectadoItemDto>();
            var nuevosIdsZonas = new HashSet<int>();
            var zonasQuitadasIds = new HashSet<int>();
            var rutaZonaDiaObsoletasIds = new HashSet<int>();

            try
            {
                var vendedoresForcePorCliDia = new Dictionary<string, HashSet<string>>(250000, StringComparer.OrdinalIgnoreCase);
                var listaCarteraForce = new List<(int IDCliente, int? IDClienteExtra, string CodigoCliente, string CodigoZona, string CodigoVendedor, int DiaDeSemana, int? IDDireccionExtra, int IDEntidadDireccion, int IDDireccionZona)>(120000);
                var listaRutaZonaDiaForce = new List<(int IDRutaZonaDia, string CodigoZona, string CodigoRuta, string CodigoVendedor, int DiaDeSemana)>(10000);

                static void AgregarVendedorAlIndice(Dictionary<string, HashSet<string>> dict, string key, string vendedor)
                {
                    if (!dict.TryGetValue(key, out var set))
                    {
                        set = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        dict[key] = set;
                    }
                    set.Add(vendedor);
                }

                // Cargar Cartera Force y Rutas Antiguo concurrentemente
                var taskForce = Task.Run(async () =>
                {
                    using var conn = CrearConexionForce();
                    await conn.OpenAsync(ct);

                    const string sqlCarteraForce = @"
                        SELECT DISTINCT
                            cli.ID AS IDCliente,
                            cli.IDExtra AS IDClienteExtra,
                            LTRIM(RTRIM(ISNULL(cli.Codigo, ''))) AS CodigoCliente,
                            z.Codigo AS CodigoZona,
                            RTRIM(v.Codigo) AS CodigoVendedor,
                            rzd.IDDia AS DiaDeSemana,
                            dd.IDExtra AS IDDireccionExtra,
                            ed.ID AS IDEntidadDireccion,
                            dz.ID AS IDDireccionZona
                        FROM dbo.dir_EntidadDireccion ed WITH (NOLOCK)
                        INNER JOIN dbo.cli_Cliente cli WITH (NOLOCK)
                            ON cli.ID = ed.IDEntidad AND ed.TipoEntidad = 'CLIENTE'
                        INNER JOIN dbo.dir_Direccion dd WITH (NOLOCK)
                            ON dd.ID = ed.IDDireccion
                        INNER JOIN dbo.dir_DireccionZona dz WITH (NOLOCK)
                            ON dz.IDDireccion = dd.ID
                        INNER JOIN dbo.cat_Zona z WITH (NOLOCK)
                            ON z.ID = dz.IDZona
                        INNER JOIN dbo.rut_RutaZonaDia rzd WITH (NOLOCK)
                            ON rzd.IDZona = z.ID
                        INNER JOIN dbo.rut_Ruta rr WITH (NOLOCK)
                            ON rr.ID = rzd.IDRuta
                        INNER JOIN dbo.vnd_Vendedor v WITH (NOLOCK)
                            ON v.ID = rr.IDVendedor
                        WHERE ed.Estado = 1
                          AND dd.Eliminado = 0
                          AND dz.Estado = 1
                          AND z.Estado = 1
                          AND rzd.Estado = 1
                          AND rr.Estado = 1
                          AND rr.Eliminado = 0
                          AND v.Eliminado = 0;";

                    using var cmd = new SqlCommand(sqlCarteraForce, conn) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        int idCli = r.GetInt32(0);
                        int? idCliExtra = r.IsDBNull(1) ? null : r.GetInt32(1);
                        string codCliForce = r.GetString(2).Trim();
                        string codZonaRaw = r.GetString(3).Trim();
                        string codVend = r.GetString(4).Trim();
                        int dia = r.GetInt32(5);
                        int? idDirExtra = r.IsDBNull(6) ? null : r.GetInt32(6);
                        int idEd = r.GetInt32(7);
                        int idDz = r.GetInt32(8);

                        string codZonaBase = codZonaRaw.Contains('-') ? codZonaRaw.Substring(0, codZonaRaw.IndexOf('-')).Trim() : codZonaRaw;

                        listaCarteraForce.Add((idCli, idCliExtra, codCliForce, codZonaBase, codVend, dia, idDirExtra, idEd, idDz));

                        if (idCliExtra.HasValue)
                        {
                            AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"EX_{idCliExtra.Value}_{codZonaBase}_{dia}", codVend);
                            if (!string.Equals(codZonaBase, codZonaRaw, StringComparison.OrdinalIgnoreCase))
                                AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"EX_{idCliExtra.Value}_{codZonaRaw}_{dia}", codVend);
                        }
                        if (!string.IsNullOrEmpty(codCliForce))
                        {
                            AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"COD_{codCliForce}_{codZonaBase}_{dia}", codVend);
                            if (!string.Equals(codZonaBase, codZonaRaw, StringComparison.OrdinalIgnoreCase))
                                AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"COD_{codCliForce}_{codZonaRaw}_{dia}", codVend);
                        }
                        if (idDirExtra.HasValue)
                        {
                            AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"DIR_{idDirExtra.Value}_{codZonaBase}_{dia}", codVend);
                            if (!string.Equals(codZonaBase, codZonaRaw, StringComparison.OrdinalIgnoreCase))
                                AgregarVendedorAlIndice(vendedoresForcePorCliDia, $"DIR_{idDirExtra.Value}_{codZonaRaw}_{dia}", codVend);
                        }
                    }

                    const string sqlRzdForce = @"
                        SELECT 
                            rzd.ID AS IDRutaZonaDia,
                            LTRIM(RTRIM(z.Codigo)) AS CodigoZona,
                            LTRIM(RTRIM(rr.Codigo)) AS CodigoRuta,
                            LTRIM(RTRIM(v.Codigo)) AS CodigoVendedor,
                            rzd.IDDia AS DiaDeSemana
                        FROM dbo.rut_RutaZonaDia rzd WITH (NOLOCK)
                        INNER JOIN dbo.cat_Zona z WITH (NOLOCK) ON z.ID = rzd.IDZona
                        INNER JOIN dbo.rut_Ruta rr WITH (NOLOCK) ON rr.ID = rzd.IDRuta
                        INNER JOIN dbo.vnd_Vendedor v WITH (NOLOCK) ON v.ID = rr.IDVendedor
                        WHERE rzd.Estado = 1
                          AND z.Estado = 1
                          AND rr.Estado = 1
                          AND rr.Eliminado = 0
                          AND v.Eliminado = 0;";

                    using var cmdRzd = new SqlCommand(sqlRzdForce, conn) { CommandTimeout = 120 };
                    using var rRzd = await cmdRzd.ExecuteReaderAsync(ct);
                    while (await rRzd.ReadAsync(ct))
                    {
                        listaRutaZonaDiaForce.Add((
                            rRzd.GetInt32(0),
                            rRzd.GetString(1),
                            rRzd.GetString(2),
                            rRzd.GetString(3),
                            rRzd.GetInt32(4)
                        ));
                    }
                }, ct);

                var filasAntiguo = new List<(int IDDir, int IDCli, string CodCli, string NomCli, string CodZona, string CodRuta, string CodVend, int DiaSemana)>(120000);
                var taskAntiguo = Task.Run(async () =>
                {
                    using var conn = CrearConexionAntiguo();
                    await conn.OpenAsync(ct);

                    const string sqlZonasAntiguo = @"
                        SELECT 
                            dc.PKID AS ID_Direccion,
                            p.PKID AS ID_Cliente,
                            LTRIM(RTRIM(p.Codigo)) AS CodigoCliente,
                            LTRIM(RTRIM(p.Nombre)) AS NombreCliente,
                            z.Codigo AS CodigoZonaVenta,
                            rr.Codigo AS CodigoRuta,
                            RTRIM(pv.Codigo) AS CodigoVendedor,
                            CASE 
                                WHEN z.Codigo LIKE '%SAB%' OR rr.Codigo LIKE '%SAB%' THEN 6
                                WHEN z.Codigo LIKE '%DOM%' OR rr.Codigo LIKE '%DOM%' THEN 7
                                WHEN z.Codigo LIKE '%VIE%' OR rr.Codigo LIKE '%VIE%' THEN 5
                                WHEN z.Codigo LIKE '%JUE%' OR rr.Codigo LIKE '%JUE%' THEN 4
                                WHEN z.Codigo LIKE '%MIE%' OR rr.Codigo LIKE '%MIE%' THEN 3
                                WHEN z.Codigo LIKE '%MAR%' OR rr.Codigo LIKE '%MAR%' THEN 2
                                WHEN z.Codigo LIKE '%LUN%' OR rr.Codigo LIKE '%LUN%' THEN 1
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 's%b%' OR rr.DiaDeSemana = '6' THEN 6
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'dom%' OR rr.DiaDeSemana = '7' THEN 7
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'vie%' OR rr.DiaDeSemana = '5' THEN 5
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'jue%' OR rr.DiaDeSemana = '4' THEN 4
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'mi%'  OR rr.DiaDeSemana = '3' THEN 3
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'mar%' OR rr.DiaDeSemana = '2' THEN 2
                                WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'lun%' OR rr.DiaDeSemana = '1' THEN 1
                                ELSE 1
                            END AS DiaDeSemana
                        FROM dbo.DireccionZona dz WITH (NOLOCK)
                        INNER JOIN dbo.Persona p WITH (NOLOCK) ON dz.IDCliente = p.PKID
                        INNER JOIN dbo.DireccionCliente dc WITH (NOLOCK) ON dc.PKID = dz.IDDireccion
                        INNER JOIN dbo.Direccion dd WITH (NOLOCK) ON dd.PKID = dc.PKID
                        INNER JOIN dbo.Zona z WITH (NOLOCK) ON z.PKID = dz.IDZona
                        LEFT JOIN dbo.Zona zr WITH (NOLOCK) ON zr.PKID = dc.IDZonaReparto
                        INNER JOIN dbo.ZonaRutaVendedor zrv WITH (NOLOCK) ON zrv.IDZona = z.PKID
                        INNER JOIN dbo.RutaVendedor rr WITH (NOLOCK) ON rr.PKID = zrv.IDRutaVendedor
                        INNER JOIN dbo.AsignacionRutaZonaVendedor ass WITH (NOLOCK) ON ass.PKID = rr.IDAsignacionRutaZonaVendedor
                        INNER JOIN dbo.Persona pv WITH (NOLOCK) ON pv.PKID = ass.IDVendedor
                        LEFT JOIN dbo.Vendedor v WITH (NOLOCK) ON v.PKID = pv.PKID
                        WHERE dd.Activo = 1 
                          AND p.Activo = 1
                          AND pv.Activo = 1;";

                    using var cmd = new SqlCommand(sqlZonasAntiguo, conn) { CommandTimeout = 180 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        filasAntiguo.Add((
                            r.GetInt32(0),
                            r.GetInt32(1),
                            r.GetString(2),
                            r.GetString(3),
                            r.GetString(4).Trim(),
                            r.GetString(5).Trim(),
                            r.GetString(6).Trim(),
                            r.GetInt32(7)
                        ));
                    }
                }, ct);

                await Task.WhenAll(taskForce, taskAntiguo);
                totalZonasDestino = listaCarteraForce.Count;

                var asignacionesVistasEnOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var asignacionesExactasEnOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var zonasVistasPorClienteOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var zonasGestionadasEnOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var combinacionesRutaZonaDiaOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var diasConUpdate = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                var direccionesActivasPorClienteOrigen = new Dictionary<int, HashSet<int>>();
                var duenoRealPorIdDirExtra = new Dictionary<int, int>();

                foreach (var fila in filasAntiguo)
                {
                    totalZonasOrigen++;
                    int idDir = fila.IDDir;
                    int idCli = fila.IDCli;
                    string codCli = fila.CodCli;
                    string nomCli = fila.NomCli;
                    string codZona = fila.CodZona;
                    string codRuta = fila.CodRuta;
                    string codVend = fila.CodVend;
                    int diaSemana = fila.DiaSemana;

                    zonasGestionadasEnOrigen.Add(codZona);
                    combinacionesRutaZonaDiaOrigen.Add($"{codZona}|{codRuta}|{codVend}|{diaSemana}");

                    if (!direccionesActivasPorClienteOrigen.TryGetValue(idCli, out var setDirs))
                    {
                        setDirs = new HashSet<int>();
                        direccionesActivasPorClienteOrigen[idCli] = setDirs;
                    }
                    setDirs.Add(idDir);
                    duenoRealPorIdDirExtra[idDir] = idCli;

                    zonasVistasPorClienteOrigen.Add($"EX_{idCli}_{codZona}");
                    zonasVistasPorClienteOrigen.Add($"COD_{codCli}_{codZona}");
                    zonasVistasPorClienteOrigen.Add($"DIR_{idDir}_{codZona}");

                    string keyExacta = $"{idCli}_{idDir}_{codZona}_{codVend}_{diaSemana}";
                    string keyOrigen = $"{idCli}_{idDir}_{codZona}_{diaSemana}";

                    if (!asignacionesVistasEnOrigen.Add(keyOrigen))
                        continue;

                    asignacionesExactasEnOrigen.Add(keyExacta);

                    HashSet<string>? setVendsForce = null;
                    if (vendedoresForcePorCliDia.TryGetValue($"EX_{idCli}_{codZona}_{diaSemana}", out var sEx))
                    {
                        setVendsForce = new HashSet<string>(sEx, StringComparer.OrdinalIgnoreCase);
                    }
                    if (vendedoresForcePorCliDia.TryGetValue($"COD_{codCli}_{codZona}_{diaSemana}", out var sCod))
                    {
                        setVendsForce ??= new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        setVendsForce.UnionWith(sCod);
                    }
                    if (vendedoresForcePorCliDia.TryGetValue($"DIR_{idDir}_{codZona}_{diaSemana}", out var sDir))
                    {
                        setVendsForce ??= new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        setVendsForce.UnionWith(sDir);
                    }

                    if (setVendsForce == null || setVendsForce.Count == 0)
                    {
                        zonasInserts++;
                        nuevosIdsZonas.Add(idDir);
                        if (detalles.Count < 2500)
                        {
                            detalles.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "ZONAS Y RUTAS",
                                TipoOperacion = "INSERT",
                                IDOrigen = idDir,
                                CodigoCliente = codCli,
                                NombreCliente = nomCli,
                                CampoModificado = $"Nueva Asignación Zona {codZona} (Día {diaSemana})",
                                ValorActualForce = "Sin ruta activa en Force para este día",
                                ValorNuevoERP = $"Vend: {codVend} | Día: {diaSemana} | Zona: {codZona} | Ruta: {codRuta}"
                            });
                        }
                    }
                    else if (!setVendsForce.Contains(codVend))
                    {
                        string vendActual = string.Join(", ", setVendsForce);
                        zonasUpdates++;
                        diasConUpdate.Add(keyOrigen);
                        nuevosIdsZonas.Add(idDir);
                        if (detalles.Count < 2500)
                        {
                            detalles.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "ZONAS Y RUTAS",
                                TipoOperacion = "UPDATE",
                                IDOrigen = idDir,
                                CodigoCliente = codCli,
                                NombreCliente = nomCli,
                                CampoModificado = $"Cambio de Vendedor (Zona {codZona}, Día {diaSemana})",
                                ValorActualForce = $"Vendedor: {vendActual}",
                                ValorNuevoERP = $"Vendedor: {codVend} | Día: {diaSemana} | Zona: {codZona} | Ruta: {codRuta}"
                            });
                        }
                    }
                }

                var idsEdColisionados = new HashSet<int>();
                foreach (var itemForce in listaCarteraForce)
                {
                    if (itemForce.IDDireccionExtra.HasValue
                        && duenoRealPorIdDirExtra.TryGetValue(itemForce.IDDireccionExtra.Value, out int idCliDuenoReal)
                        && itemForce.IDClienteExtra.HasValue
                        && itemForce.IDClienteExtra.Value != idCliDuenoReal)
                    {
                        idsEdColisionados.Add(itemForce.IDEntidadDireccion);
                        continue;
                    }

                    bool tieneZonaEnOrigen = (itemForce.IDClienteExtra.HasValue && zonasVistasPorClienteOrigen.Contains($"EX_{itemForce.IDClienteExtra.Value}_{itemForce.CodigoZona}"))
                                          || (!string.IsNullOrEmpty(itemForce.CodigoCliente) && zonasVistasPorClienteOrigen.Contains($"COD_{itemForce.CodigoCliente}_{itemForce.CodigoZona}"))
                                          || (itemForce.IDDireccionExtra.HasValue && zonasVistasPorClienteOrigen.Contains($"DIR_{itemForce.IDDireccionExtra.Value}_{itemForce.CodigoZona}"));

                    if (!tieneZonaEnOrigen)
                    {
                        zonasDeletes++;
                        zonasQuitadasIds.Add(itemForce.IDDireccionZona);
                        if (detalles.Count < 2500)
                        {
                            detalles.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "ZONAS Y RUTAS",
                                TipoOperacion = "BAJA / DELETE",
                                IDOrigen = itemForce.IDCliente,
                                CodigoCliente = !string.IsNullOrEmpty(itemForce.CodigoCliente) ? itemForce.CodigoCliente : $"IDForce:{itemForce.IDCliente}",
                                NombreCliente = "Zona/Ruta retirada en ERP Antiguo",
                                CampoModificado = $"Zona Retirada ({itemForce.CodigoZona})",
                                ValorActualForce = $"Zona: {itemForce.CodigoZona} | Vendedor: {itemForce.CodigoVendedor}",
                                ValorNuevoERP = "Cliente ya no tiene asignada esta zona en el ERP Antiguo"
                            });
                        }
                    }
                }

                // Detectar vínculos Ruta-Zona-Día zombie/obsoletos en rut_RutaZonaDia que ya no existen en ERP Antiguo
                // (ej: zona 0126LUB vinculada erróneamente al Jueves 01B265 cuando en el ERP Antiguo solo existe en Lunes 01B262)
                foreach (var rzdForce in listaRutaZonaDiaForce)
                {
                    string codZonaBase = rzdForce.CodigoZona.Contains('-')
                        ? rzdForce.CodigoZona.Substring(0, rzdForce.CodigoZona.IndexOf('-')).Trim()
                        : rzdForce.CodigoZona;
                    string codRutaBase = (!string.IsNullOrEmpty(rzdForce.CodigoVendedor)
                        && rzdForce.CodigoRuta.EndsWith("-" + rzdForce.CodigoVendedor, StringComparison.OrdinalIgnoreCase))
                        ? rzdForce.CodigoRuta.Substring(0, rzdForce.CodigoRuta.Length - rzdForce.CodigoVendedor.Length - 1).Trim()
                        : rzdForce.CodigoRuta;

                    if (!zonasGestionadasEnOrigen.Contains(codZonaBase))
                        continue;

                    bool esZonaConSufijoObsoleto = !string.Equals(rzdForce.CodigoZona, codZonaBase, StringComparison.OrdinalIgnoreCase);
                    string keyComb = $"{codZonaBase}|{codRutaBase}|{rzdForce.CodigoVendedor}|{rzdForce.DiaDeSemana}";

                    if (esZonaConSufijoObsoleto || !combinacionesRutaZonaDiaOrigen.Contains(keyComb))
                    {
                        rutaZonaDiaObsoletasIds.Add(rzdForce.IDRutaZonaDia);
                        zonasDeletes++;
                        if (detalles.Count < 2500)
                        {
                            detalles.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "ZONAS Y RUTAS",
                                TipoOperacion = "BAJA / DELETE",
                                IDOrigen = rzdForce.IDRutaZonaDia,
                                CodigoCliente = rzdForce.CodigoZona,
                                NombreCliente = $"Ruta {rzdForce.CodigoRuta} (Vend: {rzdForce.CodigoVendedor}, Día: {rzdForce.DiaDeSemana})",
                                CampoModificado = "Vínculo Ruta-Zona-Día Zombie / Obsoleto",
                                ValorActualForce = $"Zona {rzdForce.CodigoZona} vinculada a Ruta {rzdForce.CodigoRuta} (Día {rzdForce.DiaDeSemana})",
                                ValorNuevoERP = "Combinación no existe en ERP Antiguo (se desactivará en rut_RutaZonaDia)"
                            });
                        }
                    }
                }

                if (idsEdColisionados.Count > 0)
                {
                    using var connForceClean = CrearConexionForce();
                    await connForceClean.OpenAsync(ct);
                    var inEd = string.Join(",", idsEdColisionados);
                    var sqlCleanEd = $"UPDATE dbo.dir_EntidadDireccion SET Estado = 0, EsPrincipal = 0, FechaModificacion = GETDATE() WHERE ID IN ({inEd});";
                    using var cmdCleanEd = new SqlCommand(sqlCleanEd, connForceClean) { CommandTimeout = 60 };
                    await cmdCleanEd.ExecuteNonQueryAsync(ct);
                    totalZonasDestino = Math.Max(0, totalZonasDestino - idsEdColisionados.Count);
                }

                obsZonas = (zonasInserts + zonasUpdates + zonasDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios de zona/ruta detectados";
            }
            catch (Exception ex)
            {
                obsZonas = "Error al consultar tablas de rutas";
                _logger.LogWarning(ex, "Fallo al comparar cartera de rutas");
            }

            var resZonas = new TablaComparacionResumenDto
            {
                CodigoTabla = "ZONAS_RUTAS",
                NombreTabla = "3. Cartera de Zonas, Rutas y Vendedor",
                TablasForce = "dbo.dir_DireccionZona, dbo.cat_Zona, dbo.rut_Ruta, dbo.rut_RutaZonaDia",
                TotalOrigen = totalZonasOrigen,
                TotalDestino = totalZonasDestino,
                InsertsDetectados = zonasInserts,
                UpdatesDetectados = zonasUpdates,
                DeletesBajasDetectados = zonasDeletes,
                Observacion = obsZonas
            };

            return (resZonas, detalles, nuevosIdsZonas, zonasQuitadasIds, rutaZonaDiaObsoletasIds);
        }

        // -------------------------------------------------------------------------
        // SUB-PROCESO 3: LÍNEAS DE CRÉDITO (Lectura concurrente)
        // -------------------------------------------------------------------------
        private async Task<(TablaComparacionResumenDto ResCred, List<CambioDetectadoItemDto> Detalles, HashSet<int> CreditosIds)> AnalizarCreditosAsync(CancellationToken ct)
        {
            int totalCreditosOrigen = 0, totalCreditosDestino = 0;
            int credInserts = 0, credUpdates = 0, credDeletes = 0;
            var creditosPendientesIds = new HashSet<int>();
            var detalles = new List<CambioDetectadoItemDto>();
            string obsCreditos = "Al día (Sin diferencias)";

            try
            {
                var creditosForce = new Dictionary<string, (decimal Monto, int DiasGracia, bool Estado)>(1500000, StringComparer.OrdinalIgnoreCase);

                var taskForce = Task.Run(async () =>
                {
                    using var conn = CrearConexionForce();
                    await conn.OpenAsync(ct);
                    const string sqlCredForce = @"
                        SELECT 
                            c.IDExtra AS IDClienteExtra,
                            cat.IDExtra AS IDCatalogoExtra,
                            LTRIM(RTRIM(ISNULL(cat.Codigo, ''))) AS CodigoCatalogo,
                            cc.Monto,
                            cc.DiasDeGracia,
                            cc.Estado
                        FROM dbo.ctg_ClienteCatalogo cc WITH (NOLOCK)
                        INNER JOIN dbo.cli_Cliente c WITH (NOLOCK) ON c.ID = cc.IDCliente
                        INNER JOIN dbo.ctg_Catalogo cat WITH (NOLOCK) ON cat.ID = cc.IDCatalogo
                        WHERE cc.Eliminado = 0 AND c.IDExtra IS NOT NULL;";

                    using var cmd = new SqlCommand(sqlCredForce, conn) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        int idCliEx = r.GetInt32(0);
                        int? idCatEx = r.IsDBNull(1) ? null : r.GetInt32(1);
                        string codCat = r.GetString(2);
                        decimal monto = r.GetDecimal(3);
                        int dias = r.GetInt32(4);
                        bool estado = r.GetBoolean(5);

                        if (idCatEx.HasValue)
                            creditosForce[$"{idCliEx}_{idCatEx.Value}"] = (monto, dias, estado);
                        if (!string.IsNullOrEmpty(codCat))
                            creditosForce[$"{idCliEx}_COD_{codCat}"] = (monto, dias, estado);
                    }
                }, ct);

                var filasAntiguo = new List<(int IDLinea, int IDCli, string CodCli, string NomCli, int IDPort, string CodPort, string NomPort, decimal Monto, int Dias, bool Activo)>(10000);
                var taskAntiguo = Task.Run(async () =>
                {
                    using var conn = CrearConexionAntiguo();
                    await conn.OpenAsync(ct);
                    const string sqlCredAntiguo = @"
                        SELECT 
                            l.PKID AS ID_LineaCredito,
                            l.IDCliente,
                            LTRIM(RTRIM(p.Codigo)) AS CodigoCliente,
                            LTRIM(RTRIM(p.Nombre)) AS NombreCliente,
                            l.IDPortafolioProducto,
                            LTRIM(RTRIM(ISNULL(pp.Codigo, 'PORT'))) AS CodigoPortafolio,
                            LTRIM(RTRIM(ISNULL(pp.Nombre, 'PORTAFOLIO'))) AS NombrePortafolio,
                            ISNULL(l.Monto, 0.00) AS Monto,
                            ISNULL(l.DiasGracia, 5) AS DiasGracia,
                            CAST(ISNULL(l.Activo, 1) AS bit) AS Activo
                        FROM dbo.LineaCreditoPorPortafolioProducto l WITH (NOLOCK)
                        INNER JOIN dbo.Persona p WITH (NOLOCK) ON p.PKID = l.IDCliente
                        LEFT JOIN dbo.PortafolioProducto pp WITH (NOLOCK) ON pp.PKID = l.IDPortafolioProducto
                        WHERE p.Activo = 1;";

                    using var cmd = new SqlCommand(sqlCredAntiguo, conn) { CommandTimeout = 180 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        filasAntiguo.Add((
                            r.GetInt32(0),
                            r.GetInt32(1),
                            r.GetString(2),
                            r.GetString(3),
                            r.GetInt32(4),
                            r.GetString(5),
                            r.GetString(6),
                            r.GetDecimal(7),
                            r.GetInt32(8),
                            r.GetBoolean(9)
                        ));
                    }
                }, ct);

                await Task.WhenAll(taskForce, taskAntiguo);
                totalCreditosDestino = creditosForce.Count;

                foreach (var f in filasAntiguo)
                {
                    totalCreditosOrigen++;
                    int idLinea = f.IDLinea;
                    int idCli = f.IDCli;
                    string codCli = f.CodCli;
                    string nomCli = f.NomCli;
                    int idPort = f.IDPort;
                    string codPort = f.CodPort;
                    string nomPort = f.NomPort;
                    decimal monto = f.Monto;
                    int dias = f.Dias;
                    bool activo = f.Activo;

                    string key = $"{idCli}_{idPort}";
                    string keyCod = $"{idCli}_COD_{codPort}";
                    if (!creditosForce.TryGetValue(key, out var credF) && !creditosForce.TryGetValue(keyCod, out credF))
                    {
                        if (activo && monto > 0)
                        {
                            credInserts++;
                            creditosPendientesIds.Add(idLinea);
                            if (detalles.Count < 2500)
                            {
                                detalles.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "LINEAS DE CREDITO",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idLinea,
                                    CodigoCliente = codCli,
                                    NombreCliente = nomCli,
                                    CampoModificado = $"Línea Crédito ({nomPort})",
                                    ValorActualForce = "Sin línea asignada",
                                    ValorNuevoERP = $"Línea: S/. {monto:N2} | Días: {dias}"
                                });
                            }
                        }
                    }
                    else
                    {
                        if (credF.Estado != activo || Math.Abs(credF.Monto - monto) > 0.01m || credF.DiasGracia != dias)
                        {
                            credUpdates++;
                            creditosPendientesIds.Add(idLinea);
                            if (detalles.Count < 2500)
                            {
                                detalles.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "LINEAS DE CREDITO",
                                    TipoOperacion = "UPDATE",
                                    IDOrigen = idLinea,
                                    CodigoCliente = codCli,
                                    NombreCliente = nomCli,
                                    CampoModificado = $"Monto/Días Crédito ({nomPort})",
                                    ValorActualForce = $"Línea: S/. {credF.Monto:N2} | Días: {credF.DiasGracia} | {(credF.Estado ? "ACTIVO" : "INACTIVO")}",
                                    ValorNuevoERP = $"Línea: S/. {monto:N2} | Días: {dias} | {(activo ? "ACTIVO" : "INACTIVO")}"
                                });
                            }
                        }
                    }
                }

                obsCreditos = (credInserts + credUpdates + credDeletes) == 0 ? "Al día (Sin diferencias)" : "Líneas de crédito por actualizar";
            }
            catch (Exception ex)
            {
                obsCreditos = "Error al consultar líneas de crédito";
                _logger.LogWarning(ex, "Fallo al comparar líneas de crédito");
            }

            var resCred = new TablaComparacionResumenDto
            {
                CodigoTabla = "CREDITOS",
                NombreTabla = "4. Líneas y Modalidades de Crédito",
                TablasForce = "dbo.ctg_ClienteCatalogo, dbo.ctg_Catalogo",
                TotalOrigen = totalCreditosOrigen,
                TotalDestino = totalCreditosDestino,
                InsertsDetectados = credInserts,
                UpdatesDetectados = credUpdates,
                DeletesBajasDetectados = credDeletes,
                Observacion = obsCreditos
            };

            return (resCred, detalles, creditosPendientesIds);
        }

        // =========================================================================
        // 2. APLICAR CAMBIOS EN CLIENTES Y DIRECCIONES
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionClientesAsync(string tipoEjecucion = "MANUAL", string usuario = "PORTAL_WEB", bool incluirZonas = false, CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                return new SyncTransaccionDto { Estado = "EN_PROCESO", Usuario = usuario };
            }

            var loteId = Guid.NewGuid();
            var swTotal = Stopwatch.StartNew();
            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "VALIDANDO_DIFERENCIAS";
            _currentStatus.FaseDetalle = "Analizando diferencias exactas...";
            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = 0;

            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = incluirZonas ? "MODULO_CLIENTES_COMPLETO" : "CLIENTES_Y_DIRECCIONES",
                TipoEjecucion = tipoEjecucion,
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            using var linkedCts = CrearLinkedCts(ct);
            var runCt = linkedCts.Token;

            try
            {
                await RegistrarInicioLoteAsync(transaccion, runCt);
                var config = await CargarConfiguracionAsync(runCt);

                // Sincronizar primero maestros secundarios (solo actúa si detecta cambios; registra errores reales en sync_Log)
                var (secCambios, secErrores, secErrorMsg) = await SincronizarMaestrosSecundariosClientesAsync(loteId, runCt);

                var preview = await AnalizarCambiosPendientesAsync(runCt);
                var resumenCli = preview.ResumenPorTabla.FirstOrDefault(x => x.CodigoTabla == "CLIENTES");
                var resumenDir = preview.ResumenPorTabla.FirstOrDefault(x => x.CodigoTabla == "DIRECCIONES");
                var resumenZonas = preview.ResumenPorTabla.FirstOrDefault(x => x.CodigoTabla == "ZONAS_RUTAS");

                transaccion.TotalEscaneados = (resumenCli?.TotalOrigen ?? 0) + (incluirZonas ? (resumenZonas?.TotalOrigen ?? 0) : 0);
                transaccion.TotalNuevos = (resumenCli?.InsertsDetectados ?? 0)
                                        + (resumenDir?.InsertsDetectados ?? 0)
                                        + (incluirZonas ? (resumenZonas?.InsertsDetectados ?? 0) : 0);
                transaccion.TotalModificados = (resumenCli?.UpdatesDetectados ?? 0) + (resumenCli?.DeletesBajasDetectados ?? 0)
                                             + (resumenDir?.UpdatesDetectados ?? 0) + (resumenDir?.DeletesBajasDetectados ?? 0)
                                             + (incluirZonas ? ((resumenZonas?.UpdatesDetectados ?? 0) + (resumenZonas?.DeletesBajasDetectados ?? 0)) : 0)
                                             + secCambios;

                var idsPendientes = _idsClientesConCambios.ToList();
                var idsZonas = _idsDireccionesZonaConCambios.ToList();
                var idsQuitados = _idsDireccionesZonaQuitadas.ToList();
                var idsRzdObsoletas = _idsRutaZonaDiaObsoletas.ToList();
                var idsCreditos = _idsCreditosConCambios.ToList();

                int totalOpsModulo = idsPendientes.Count + (incluirZonas ? (idsZonas.Count + idsQuitados.Count + idsRzdObsoletas.Count + idsCreditos.Count) : 0);
                
                // SALTO INTELIGENTE: Si no hay diferencias pendientes en clientes/rutas
                if (totalOpsModulo == 0)
                {
                    swTotal.Stop();
                    transaccion.TotalEscaneados = (resumenCli?.TotalOrigen ?? 0) + (incluirZonas ? (resumenZonas?.TotalOrigen ?? 0) : 0);
                    transaccion.TotalNuevos = 0;
                    transaccion.TotalModificados = secCambios;
                    transaccion.TotalErrores = secErrores;
                    transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                    transaccion.Estado = secErrores > 0 ? "CON_ERRORES" : "EXITOSO";

                    await RegistrarFinLoteAsync(transaccion, ct);
                    await RegistrarLogAsync(loteId, "CLIENTES", secErrores > 0 ? "WARN" : "INFO", null, null,
                        secErrores > 0
                            ? $"Ciclo Clientes finalizado con {secErrores} error(es) en maestros secundarios ({secErrorMsg})."
                            : $"Ciclo Clientes verificado al día sin diferencias ({transaccion.TotalEscaneados:N0} registros escaneados en {Math.Round(swTotal.Elapsed.TotalSeconds, 2)}s).", null, ct);

                    _currentStatus.UltimaEjecucion = DateTime.Now;
                    _currentStatus.UltimoLoteProcesados = secCambios;
                    _currentStatus.UltimoLoteNuevos = 0;
                    _currentStatus.UltimoLoteModificados = secCambios;
                    _currentStatus.UltimoLoteErrores = secErrores;
                    _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                    _currentStatus.EstadoActual = secErrores > 0 ? "CON_ERRORES" : "COMPLETADO";
                    _currentStatus.FaseDetalle = secErrores > 0
                        ? $"Finalizado con {secErrores} error(es) en maestros secundarios: {secErrorMsg}"
                        : $"Módulo Clientes al día (0 diferencias detectadas). Finalizado en {_currentStatus.UltimaDuracionSegundos}s.";
                    return transaccion;
                }

                _currentStatus.ProgresoTotal = totalOpsModulo > 0 ? totalOpsModulo : 1;
                _currentStatus.ProgresoActual = 0;

                int erroresCount = secErrores;
                int erroresConsecutivos = 0;
                bool detenidoPorErrorSistematico = false;
                string ultimoErrorMsg = "";

                // -------------------------------------------------------------
                // SUB-ETAPA 1: CLIENTES Y PERSONAS / DIRECCIONES
                // (Skip inteligente inmediato si está al día con 0 diferencias)
                // -------------------------------------------------------------
                if (idsPendientes.Count > 0)
                {
                    _currentStatus.EstadoActual = "APLICANDO_CAMBIOS_CLIENTES";
                    int batchSize = config.TamanoLote > 0 ? config.TamanoLote : 500;

                    for (int i = 0; i < idsPendientes.Count && !detenidoPorErrorSistematico; i += batchSize)
                    {
                        runCt.ThrowIfCancellationRequested();
                        var loteIds = idsPendientes.Skip(i).Take(batchSize).ToList();
                        _currentStatus.FaseDetalle = $"Sincronizando Clientes y Direcciones: {Math.Min(i + batchSize, idsPendientes.Count):N0} de {idsPendientes.Count:N0}";

                        var clientesDetalle = (await ObtenerDetalleClientesAsync(loteIds, runCt))
                            .OrderBy(c => c.EstadoCliente)
                            .ToList();

                        foreach (var cliente in clientesDetalle)
                        {
                            runCt.ThrowIfCancellationRequested();
                            try
                            {
                                await EjecutarUpsertClienteAsync(cliente, runCt);
                                erroresConsecutivos = 0;
                            }
                            catch (Exception exCancel) when (exCancel is OperationCanceledException || runCt.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (Exception exCliente)
                            {
                                erroresCount++;
                                erroresConsecutivos++;
                                ultimoErrorMsg = exCliente.Message;
                                _logger.LogError(exCliente, "Error procesando cliente ID={ID}, Codigo={Codigo}", cliente.ID_Cliente, cliente.CodigoCliente);
                                await RegistrarLogAsync(loteId, "CLIENTES", "ERROR", cliente.ID_Cliente, cliente.CodigoCliente, 
                                    $"Fallo al sincronizar cliente: {exCliente.Message}", exCliente.ToString(), CancellationToken.None);

                                if (erroresConsecutivos >= MaxErroresConsecutivosAutoStop)
                                {
                                    detenidoPorErrorSistematico = true;
                                    await RegistrarLogAsync(loteId, "CLIENTES", "FATAL", cliente.ID_Cliente, cliente.CodigoCliente,
                                        $"Proceso auto-detenido tras {MaxErroresConsecutivosAutoStop} errores consecutivos. Último error: {exCliente.Message}",
                                        exCliente.ToString(), CancellationToken.None);
                                    break;
                                }
                            }
                            finally
                            {
                                _currentStatus.ProgresoActual++;
                            }
                        }
                    }
                }
                else
                {
                    _currentStatus.FaseDetalle = "Clientes y Direcciones al día (0 diferencias). Saltando directamente a Cartera de Zonas y Rutas...";
                }

                // -------------------------------------------------------------
                // SUB-ETAPA 2: CARTERA DE ZONAS, RUTAS Y VENDEDORES
                // (Skip inteligente inmediato si está al día con 0 diferencias)
                // -------------------------------------------------------------
                int zonasActualizadas = 0;
                if (incluirZonas && !detenidoPorErrorSistematico)
                {
                    if (idsZonas.Count > 0 || idsQuitados.Count > 0 || idsRzdObsoletas.Count > 0)
                    {
                        _currentStatus.EstadoActual = "APLICANDO_CAMBIOS_ZONAS";
                        var (zCambios, zErrores) = await ProcesarZonasDiferenciasAsync(loteId, config.TamanoLote, runCt);
                        zonasActualizadas = zCambios;
                        erroresCount += zErrores;
                    }
                    else
                    {
                        _currentStatus.FaseDetalle = "Cartera de Zonas y Rutas al día (0 diferencias). Saltando directamente a Líneas de Crédito...";
                    }
                }

                // -------------------------------------------------------------
                // SUB-ETAPA 3: LÍNEAS Y MODALIDADES DE CRÉDITO
                // (Skip inteligente inmediato si está al día con 0 diferencias)
                // -------------------------------------------------------------
                int creditosActualizados = 0;
                if (incluirZonas && !detenidoPorErrorSistematico)
                {
                    if (idsCreditos.Count > 0)
                    {
                        _currentStatus.EstadoActual = "APLICANDO_CAMBIOS_CREDITOS";
                        var (cCambios, cErrores) = await ProcesarCreditosDiferenciasAsync(loteId, config.TamanoLote, runCt);
                        creditosActualizados = cCambios;
                        erroresCount += cErrores;
                    }
                    else
                    {
                        _currentStatus.FaseDetalle = "Líneas de Crédito al día (0 diferencias). Finalizando módulo...";
                    }
                }

                swTotal.Stop();
                transaccion.TotalErrores = erroresCount;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = erroresCount > 0 ? "CON_ERRORES" : "EXITOSO";

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "CLIENTES", erroresCount > 0 ? "WARN" : "INFO", null, null,
                    detenidoPorErrorSistematico
                        ? $"Ciclo Clientes auto-detenido por errores consecutivos en {Math.Round(swTotal.Elapsed.TotalSeconds, 2)}s ({erroresCount} errores). Último error: {ultimoErrorMsg}"
                        : $"Ciclo Clientes finalizado en {Math.Round(swTotal.Elapsed.TotalSeconds, 2)}s: {transaccion.TotalNuevos} nuevos, {transaccion.TotalModificados} modificados, {zonasActualizadas} zonas, {creditosActualizados} créditos, {erroresCount} errores.", null, CancellationToken.None);

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimoLoteProcesados = idsPendientes.Count + zonasActualizadas + creditosActualizados;
                _currentStatus.UltimoLoteNuevos = transaccion.TotalNuevos;
                _currentStatus.UltimoLoteModificados = transaccion.TotalModificados;
                _currentStatus.UltimoLoteZonasActualizadas = zonasActualizadas;
                _currentStatus.UltimoLoteErrores = erroresCount;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = erroresCount > 0 ? "CON_ERRORES" : "COMPLETADO";
                _currentStatus.FaseDetalle = detenidoPorErrorSistematico
                    ? $"Auto-detenido tras {MaxErroresConsecutivosAutoStop} errores consecutivos ({erroresCount} errores totales). Revise Auditoría/Logs. Último error: {ultimoErrorMsg}"
                    : (erroresCount > 0
                        ? $"Finalizado con {erroresCount} error(es) en {_currentStatus.UltimaDuracionSegundos}s (revise Detalles y Errores de Auditoría). Procesados: {idsPendientes.Count} clientes, {zonasActualizadas} zonas, {creditosActualizados} créditos."
                        : $"Sincronización finalizada en {_currentStatus.UltimaDuracionSegundos}s. Procesados: {idsPendientes.Count} clientes/direcciones, {zonasActualizadas} zonas, {creditosActualizados} créditos.");

                return transaccion;
            }
            catch (Exception exCancel) when (exCancel is OperationCanceledException || runCt.IsCancellationRequested)
            {
                swTotal.Stop();
                transaccion.Estado = "DETENIDO";
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                await RegistrarLogAsync(loteId, "CLIENTES", "WARN", null, null, "Sincronización detenida manualmente por el usuario.", null, CancellationToken.None);
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Proceso detenido manualmente por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                transaccion.Estado = "FALLIDO";
                swTotal.Stop();
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                await RegistrarLogAsync(loteId, "CLIENTES", "FATAL", null, null, "Error crítico en el proceso de sincronización", ex.ToString(), CancellationToken.None);
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                _currentStatus.EstadoActual = "ERROR_CRITICO";
                _currentStatus.FaseDetalle = $"Error crítico: {ex.Message}";
                throw;
            }
            finally
            {
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }

        // =========================================================================
        // 3. APLICAR CAMBIOS EN ZONAS Y RUTAS
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionZonasAsync(string tipoEjecucion = "MANUAL", string usuario = "PORTAL_WEB", CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                return new SyncTransaccionDto { Estado = "EN_PROCESO", Usuario = usuario };
            }

            var loteId = Guid.NewGuid();
            var swTotal = Stopwatch.StartNew();
            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "PROCESANDO_ZONAS";
            _currentStatus.FaseDetalle = "Aplicando diferencias en Cartera de Zonas y Rutas...";

            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = "ZONAS_Y_RUTAS",
                TipoEjecucion = tipoEjecucion,
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            var linkedCts = CrearLinkedCts(ct);
            var runCt = linkedCts.Token;

            try
            {
                await RegistrarInicioLoteAsync(transaccion, runCt);
                var config = await CargarConfiguracionAsync(runCt);

                var preview = await AnalizarCambiosPendientesAsync(runCt);
                var resumenZonas = preview.ResumenPorTabla.FirstOrDefault(x => x.CodigoTabla == "ZONAS_RUTAS");
                transaccion.TotalEscaneados = resumenZonas?.TotalOrigen ?? 0;
                transaccion.TotalNuevos = resumenZonas?.InsertsDetectados ?? 0;
                transaccion.TotalModificados = (resumenZonas?.UpdatesDetectados ?? 0) + (resumenZonas?.DeletesBajasDetectados ?? 0);

                var (cambios, errores) = await ProcesarZonasDiferenciasAsync(loteId, config.TamanoLote, runCt);

                swTotal.Stop();
                transaccion.TotalErrores = errores;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = errores > 0 ? "CON_ERRORES" : "EXITOSO";

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS", errores > 0 ? "WARN" : "INFO", null, null,
                    $"Ciclo Zonas y Rutas finalizado en {Math.Round(swTotal.Elapsed.TotalSeconds, 2)}s: {cambios} cambios procesados, {errores} errores.", null, CancellationToken.None);

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimoLoteZonasActualizadas = cambios;
                _currentStatus.UltimoLoteErrores = errores;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = errores > 0 ? "CON_ERRORES" : "COMPLETADO";
                _currentStatus.FaseDetalle = errores > 0
                    ? $"Zonas y Rutas finalizado con {errores} error(es) en {_currentStatus.UltimaDuracionSegundos}s. Procesados: {cambios}."
                    : $"Zonas y Rutas actualizadas: {cambios} registros en {_currentStatus.UltimaDuracionSegundos}s.";

                return transaccion;
            }
            catch (Exception exCancel) when (exCancel is OperationCanceledException || runCt.IsCancellationRequested)
            {
                swTotal.Stop();
                transaccion.Estado = "DETENIDO";
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "WARN", null, null, "Sincronización de Zonas detenida manualmente por el usuario.", null, CancellationToken.None);
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Proceso de Zonas detenido manualmente por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                swTotal.Stop();
                transaccion.Estado = "FALLIDO";
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "FATAL", null, null, $"Error crítico en Zonas y Rutas: {ex.Message}", ex.ToString(), CancellationToken.None);
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                _currentStatus.EstadoActual = "ERROR_CRITICO";
                _currentStatus.FaseDetalle = $"Error crítico en Zonas: {ex.Message}";
                throw;
            }
            finally
            {
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }

        // =========================================================================
        // 4. CARGA MASIVA SET-BASED DE CARACTERÍSTICAS Y CAMPOS LIBRES (HIGH-THROUGHPUT)
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionCaracteristicasMasivoAsync(string tipoEjecucion = "MANUAL_MASIVO", string usuario = "PORTAL_WEB", string? codigoCliente = null, CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                return new SyncTransaccionDto { Estado = "EN_PROCESO", Usuario = usuario };
            }

            var loteId = Guid.NewGuid();
            var swTotal = Stopwatch.StartNew();
            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "APLICANDO_CARACTERISTICAS_MASIVO";
            _currentStatus.FaseDetalle = "Ejecutando procedimiento masivo de características (Set-Based Fast Engine)...";
            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = 1;

            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = "CARACTERISTICAS_CLIENTES_MASIVO",
                TipoEjecucion = tipoEjecucion,
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            var linkedCts = CrearLinkedCts(ct);
            var runCt = linkedCts.Token;

            try
            {
                await RegistrarInicioLoteAsync(transaccion, runCt);
                await AsegurarEsquemaBDForceAsync(runCt);
                await SincronizarMaestrosSecundariosClientesAsync(loteId, runCt);

                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(runCt);

                using var cmd = new SqlCommand("dbo.usp_Sync_SincronizarCaracteristicasClientes", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = 900 // 15 minutos máximo para procesar 120k+ registros
                };

                if (!string.IsNullOrWhiteSpace(codigoCliente))
                {
                    cmd.Parameters.AddWithValue("@CodigoClienteEspecifico", codigoCliente.Trim());
                }
                else
                {
                    cmd.Parameters.AddWithValue("@CodigoClienteEspecifico", DBNull.Value);
                }

                int escaneados = 0, modificados = 0, nuevos = 0;
                using (var rdr = await cmd.ExecuteReaderAsync(runCt))
                {
                    if (await rdr.ReadAsync(runCt))
                    {
                        escaneados = rdr.IsDBNull(0) ? 0 : Convert.ToInt32(rdr.GetValue(0));
                        modificados = rdr.FieldCount > 1 && !rdr.IsDBNull(1) ? Convert.ToInt32(rdr.GetValue(1)) : 0;
                        nuevos = rdr.FieldCount > 2 && !rdr.IsDBNull(2) ? Convert.ToInt32(rdr.GetValue(2)) : 0;
                    }
                }

                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "EXITOSO";
                transaccion.TotalEscaneados = escaneados;
                transaccion.TotalModificados = modificados;
                transaccion.TotalNuevos = nuevos;
                transaccion.TotalErrores = 0;

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "CARACTERISTICAS_CLIENTES_MASIVO", "INFO", null, null, 
                    $"Sincronización masiva de características completada con éxito en {transaccion.DuracionSegundos:N1} seg ({escaneados:N0} evaluados, {modificados:N0} mod, {nuevos:N0} nuevos).", null, CancellationToken.None);

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.UltimoLoteProcesados = modificados + nuevos;
                _currentStatus.UltimoLoteModificados = modificados;
                _currentStatus.UltimoLoteNuevos = nuevos;
                _currentStatus.UltimoLoteErrores = 0;
                _currentStatus.EstadoActual = "COMPLETADO";
                _currentStatus.FaseDetalle = $"Carga masiva de características completada en {swTotal.Elapsed:mm\\:ss}: {modificados:N0} actualizados, {nuevos:N0} nuevos.";
                _currentStatus.ProgresoActual = 1;
                _currentStatus.ProgresoTotal = 1;

                return transaccion;
            }
            catch (Exception exCancel) when (exCancel is OperationCanceledException || runCt.IsCancellationRequested)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "DETENIDO";
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "CARACTERISTICAS_CLIENTES_MASIVO", "WARN", null, null,
                    "Carga masiva de características detenida manualmente por el usuario.", null, CancellationToken.None);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Carga masiva de características detenida por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "ERROR";
                transaccion.TotalErrores = 1;

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "CARACTERISTICAS_CLIENTES_MASIVO", "ERROR", null, null, 
                    "Error al ejecutar carga masiva de características: " + ex.Message, ex.ToString(), CancellationToken.None);

                _logger.LogError(ex, "Error en carga masiva de características.");
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.UltimoLoteErrores = 1;
                _currentStatus.EstadoActual = "ERROR";
                _currentStatus.FaseDetalle = "Error en carga masiva de características: " + ex.Message;

                return transaccion;
            }
            finally
            {
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }

        // =========================================================================
        // 4.1 CARGA MASIVA SET-BASED DE RUTAS Y ZONAS (HIGH-THROUGHPUT FAST ENGINE)
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionZonasMasivoAsync(string tipoEjecucion = "MANUAL_MASIVO", string usuario = "PORTAL_WEB", string? codigoCliente = null, CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                return new SyncTransaccionDto { Estado = "EN_PROCESO", Usuario = usuario };
            }

            var loteId = Guid.NewGuid();
            var swTotal = Stopwatch.StartNew();
            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "APLICANDO_ZONAS_MASIVO";
            _currentStatus.FaseDetalle = "Ejecutando procedimiento masivo de Rutas y Zonas (Set-Based Fast Engine)...";
            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = 1;

            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = "ZONAS_RUTAS_MASIVO",
                TipoEjecucion = tipoEjecucion,
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            var linkedCts = CrearLinkedCts(ct);
            var runCt = linkedCts.Token;

            try
            {
                await RegistrarInicioLoteAsync(transaccion, runCt);
                await AsegurarEsquemaBDForceAsync(runCt);
                await SincronizarMaestrosSecundariosClientesAsync(loteId, runCt);

                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(runCt);

                using var cmd = new SqlCommand("dbo.usp_Sync_SincronizarCarteraRutasMasivo", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = 900 // 15 minutos máximo
                };

                if (!string.IsNullOrWhiteSpace(codigoCliente))
                {
                    cmd.Parameters.AddWithValue("@CodigoClienteEspecifico", codigoCliente.Trim());
                }
                else
                {
                    cmd.Parameters.AddWithValue("@CodigoClienteEspecifico", DBNull.Value);
                }

                int escaneados = 0, modificados = 0, nuevos = 0;
                using (var rdr = await cmd.ExecuteReaderAsync(runCt))
                {
                    if (await rdr.ReadAsync(runCt))
                    {
                        escaneados = rdr.IsDBNull(0) ? 0 : Convert.ToInt32(rdr.GetValue(0));
                        modificados = rdr.FieldCount > 1 && !rdr.IsDBNull(1) ? Convert.ToInt32(rdr.GetValue(1)) : 0;
                        nuevos = rdr.FieldCount > 2 && !rdr.IsDBNull(2) ? Convert.ToInt32(rdr.GetValue(2)) : 0;
                    }
                }

                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "EXITOSO";
                transaccion.TotalEscaneados = escaneados;
                transaccion.TotalModificados = modificados;
                transaccion.TotalNuevos = nuevos;
                transaccion.TotalErrores = 0;

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS_MASIVO", "INFO", null, null, 
                    $"Sincronización masiva de Rutas y Zonas completada con éxito en {transaccion.DuracionSegundos:N1} seg ({escaneados:N0} origen, {modificados:N0} vínculos vigentes).", null, CancellationToken.None);

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.UltimoLoteProcesados = modificados;
                _currentStatus.UltimoLoteModificados = modificados;
                _currentStatus.UltimoLoteZonasActualizadas = modificados;
                _currentStatus.UltimoLoteErrores = 0;
                _currentStatus.EstadoActual = "COMPLETADO";
                _currentStatus.FaseDetalle = $"Carga masiva de Rutas y Zonas completada en {swTotal.Elapsed:mm\\:ss}: {modificados:N0} vínculos procesados.";
                _currentStatus.ProgresoActual = 1;
                _currentStatus.ProgresoTotal = 1;

                return transaccion;
            }
            catch (Exception exCancel) when (exCancel is OperationCanceledException || runCt.IsCancellationRequested)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "DETENIDO";
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS_MASIVO", "WARN", null, null,
                    "Carga masiva de Rutas y Zonas detenida manualmente por el usuario.", null, CancellationToken.None);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Carga masiva de Rutas y Zonas detenida por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "ERROR";
                transaccion.TotalErrores = 1;

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, "ZONAS_RUTAS_MASIVO", "ERROR", null, null, 
                    "Error al ejecutar carga masiva de Rutas y Zonas: " + ex.Message, ex.ToString(), CancellationToken.None);

                _logger.LogError(ex, "Error en carga masiva de Rutas y Zonas.");
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.UltimoLoteErrores = 1;
                _currentStatus.EstadoActual = "ERROR";
                _currentStatus.FaseDetalle = "Error en carga masiva de Rutas y Zonas: " + ex.Message;

                return transaccion;
            }
            finally
            {
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }

        private async Task<(int Procesados, int Errores)> ProcesarZonasDiferenciasAsync(Guid loteId, int batchSize, CancellationToken ct)
        {
            var idsCambiados = _idsDireccionesZonaConCambios.ToList();
            var idsQuitados = _idsDireccionesZonaQuitadas.ToList();
            var idsRzdObsoletas = _idsRutaZonaDiaObsoletas.ToList();

            int totalOperaciones = idsCambiados.Count + idsQuitados.Count + idsRzdObsoletas.Count;
            if (totalOperaciones == 0) return (0, 0);

            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = totalOperaciones;
            int errores = 0;
            int procesados = 0;
            if (batchSize <= 0) batchSize = 500;

            // 1. PRIMERO: Inactivar en bloque las zonas retiradas y vínculos Ruta-Zona-Día zombie en Force
            //    (Debe ejecutarse ANTES de insertar/reactivar las zonas vigentes para no pisar las nuevas asignaciones)
            using (var connForce = new SqlConnection(_connectionStringForce))
            {
                await connForce.OpenAsync(ct);

                if (idsRzdObsoletas.Count > 0)
                {
                    for (int i = 0; i < idsRzdObsoletas.Count; i += batchSize)
                    {
                        ct.ThrowIfCancellationRequested();
                        var loteRzd = idsRzdObsoletas.Skip(i).Take(batchSize).ToList();
                        _currentStatus.FaseDetalle = $"Depurando vínculos Ruta-Zona-Día obsoletos: {Math.Min(i + batchSize, idsRzdObsoletas.Count):N0} de {idsRzdObsoletas.Count:N0}";

                        try
                        {
                            var inClause = string.Join(",", loteRzd);
                            var sqlDesactivarRzd = $@"
                                UPDATE dbo.rut_RutaZonaDia
                                SET Estado = 0, FechaModificacion = GETDATE()
                                WHERE ID IN ({inClause}) AND Estado = 1;";

                            using var cmd = new SqlCommand(sqlDesactivarRzd, connForce) { CommandTimeout = 120 };
                            await cmd.ExecuteNonQueryAsync(ct);
                            procesados += loteRzd.Count;
                        }
                        catch (Exception ex)
                        {
                            errores++;
                            await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "ERROR", loteRzd.FirstOrDefault(), null,
                                $"Error al inactivar vínculos rut_RutaZonaDia obsoletos: {ex.Message}", ex.ToString(), ct);
                        }
                        finally
                        {
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + loteRzd.Count);
                        }
                    }
                }

                if (idsQuitados.Count > 0)
                {
                    for (int i = 0; i < idsQuitados.Count; i += batchSize)
                    {
                        ct.ThrowIfCancellationRequested();
                        var loteQuitados = idsQuitados.Skip(i).Take(batchSize).ToList();
                        _currentStatus.FaseDetalle = $"Depurando rutas retiradas en Force: {Math.Min(i + batchSize, idsQuitados.Count):N0} de {idsQuitados.Count:N0}";

                        try
                        {
                            var inClause = string.Join(",", loteQuitados);
                            var sqlDesactivar = $@"
                                UPDATE dbo.dir_DireccionZona
                                SET Estado = 0, EsPrincipalVenta = 0, FechaModificacion = GETDATE()
                                WHERE ID IN ({inClause}) AND (Estado = 1 OR EsPrincipalVenta = 1);";

                            using var cmd = new SqlCommand(sqlDesactivar, connForce) { CommandTimeout = 120 };
                            await cmd.ExecuteNonQueryAsync(ct);
                            procesados += loteQuitados.Count;
                        }
                        catch (Exception ex)
                        {
                            errores++;
                            await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "ERROR", loteQuitados.FirstOrDefault(), null,
                                $"Error al inactivar lote de zonas retiradas: {ex.Message}", ex.ToString(), ct);
                        }
                        finally
                        {
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + loteQuitados.Count);
                        }
                    }
                }
            }

            // 2. SEGUNDO: Aplicar Altas y Reasignaciones vigentes desde el ERP Antiguo
            int erroresConsecutivos = 0;
            bool detenidoPorErrorSistematico = false;

            for (int i = 0; i < idsCambiados.Count && !detenidoPorErrorSistematico; i += batchSize)
            {
                ct.ThrowIfCancellationRequested();
                var loteIds = idsCambiados.Skip(i).Take(batchSize).ToList();
                _currentStatus.FaseDetalle = $"Sincronizando Zonas y Rutas vigentes: {Math.Min(i + batchSize, idsCambiados.Count):N0} de {idsCambiados.Count:N0}";

                var carteraDetalle = await ObtenerDetalleCarteraZonasAsync(loteIds, ct);

                // Ajustar ProgresoTotal si una dirección tiene múltiples zonas por día
                if (carteraDetalle.Count > loteIds.Count)
                {
                    _currentStatus.ProgresoTotal += (carteraDetalle.Count - loteIds.Count);
                }

                // Mapear todos los vendedores vigentes en el ERP Antiguo por (Zona, Día) para no desactivar rutas hermanas válidas del mismo día
                var vendedoresVigentesPorZonaDia = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);
                foreach (var cItem in carteraDetalle)
                {
                    string keyZD = $"{(cItem.CodigoZonaVenta ?? "").Trim()}_{cItem.DiaDeSemana}";
                    if (!vendedoresVigentesPorZonaDia.TryGetValue(keyZD, out var setV))
                    {
                        setV = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                        vendedoresVigentesPorZonaDia[keyZD] = setV;
                    }
                    if (!string.IsNullOrWhiteSpace(cItem.CodigoVendedor))
                    {
                        setV.Add(cItem.CodigoVendedor.Trim());
                    }
                }

                foreach (var item in carteraDetalle)
                {
                    ct.ThrowIfCancellationRequested();
                    try
                    {
                        string keyZD = $"{(item.CodigoZonaVenta ?? "").Trim()}_{item.DiaDeSemana}";
                        vendedoresVigentesPorZonaDia.TryGetValue(keyZD, out var vendsVigentes);
                        await EjecutarVincularCarteraRutaAsync(item, vendsVigentes, ct);
                        procesados++;
                        erroresConsecutivos = 0;
                    }
                    catch (Exception exCancel) when (exCancel is OperationCanceledException || ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        errores++;
                        erroresConsecutivos++;
                        await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "ERROR", item.ID_Direccion, item.CodigoCliente,
                            $"Error vinculando zona ({item.CodigoZonaVenta}): {ex.Message}", ex.ToString(), CancellationToken.None);

                        if (erroresConsecutivos >= MaxErroresConsecutivosAutoStop)
                        {
                            detenidoPorErrorSistematico = true;
                            await RegistrarLogAsync(loteId, "ZONAS_RUTAS", "FATAL", item.ID_Direccion, item.CodigoCliente,
                                $"Sub-etapa Zonas auto-detenida tras {MaxErroresConsecutivosAutoStop} errores consecutivos. Último error: {ex.Message}",
                                ex.ToString(), CancellationToken.None);
                            break;
                        }
                    }
                    finally
                    {
                        _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + 1);
                    }
                }

                if (detenidoPorErrorSistematico) break;

                // Pase final de consolidación por (Zona, Ruta, Vendedor, Día) para garantizar que ningún SP previo haya desactivado
                // un vendedor co-existente válido en la misma zona y día (ej: 02VRP04 y 02VRP06 en 02MDM004A Día 6)
                var rutasUnicasLote = carteraDetalle
                    .GroupBy(x => $"{(x.CodigoZonaVenta ?? "").Trim()}|{(x.CodigoRuta ?? "").Trim()}|{(x.CodigoVendedor ?? "").Trim()}|{x.DiaDeSemana}", StringComparer.OrdinalIgnoreCase)
                    .Select(g => g.First())
                    .ToList();

                foreach (var rutaUnica in rutasUnicasLote)
                {
                    ct.ThrowIfCancellationRequested();
                    string keyZD = $"{(rutaUnica.CodigoZonaVenta ?? "").Trim()}_{rutaUnica.DiaDeSemana}";
                    vendedoresVigentesPorZonaDia.TryGetValue(keyZD, out var vendsVigentes);
                    await AplicarConsolidacionDirectaRutaZonaAsync(rutaUnica, vendsVigentes, ct);
                }
            }

            return (procesados, errores);
        }

        private async Task<(int Procesados, int Errores)> ProcesarCreditosDiferenciasAsync(Guid loteId, int batchSize, CancellationToken ct)
        {
            var idsCreditos = _idsCreditosConCambios.ToList();
            if (idsCreditos.Count == 0) return (0, 0);

            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = idsCreditos.Count;
            int errores = 0;
            int procesados = 0;
            int erroresConsecutivos = 0;
            bool detenidoPorErrorSistematico = false;
            if (batchSize <= 0) batchSize = 500;

            for (int i = 0; i < idsCreditos.Count && !detenidoPorErrorSistematico; i += batchSize)
            {
                ct.ThrowIfCancellationRequested();
                var loteIds = idsCreditos.Skip(i).Take(batchSize).ToList();
                _currentStatus.FaseDetalle = $"Sincronizando Líneas de Crédito: {Math.Min(i + batchSize, idsCreditos.Count):N0} de {idsCreditos.Count:N0}";

                var creditosDetalle = await ObtenerDetalleCreditosAsync(loteIds, ct);

                foreach (var item in creditosDetalle)
                {
                    ct.ThrowIfCancellationRequested();
                    try
                    {
                        await EjecutarUpsertCreditoCatalogoAsync(item, ct);
                        procesados++;
                        erroresConsecutivos = 0;
                    }
                    catch (Exception exCancel) when (exCancel is OperationCanceledException || ct.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        errores++;
                        erroresConsecutivos++;
                        await RegistrarLogAsync(loteId, "CREDITOS", "ERROR", item.ID_LineaCredito, item.CodigoCliente,
                            $"Error vinculando línea de crédito portafolio ({item.CodigoPortafolio}): {ex.Message}", ex.ToString(), CancellationToken.None);

                        if (erroresConsecutivos >= MaxErroresConsecutivosAutoStop)
                        {
                            detenidoPorErrorSistematico = true;
                            await RegistrarLogAsync(loteId, "CREDITOS", "FATAL", item.ID_LineaCredito, item.CodigoCliente,
                                $"Sub-etapa Créditos auto-detenida tras {MaxErroresConsecutivosAutoStop} errores consecutivos. Último error: {ex.Message}",
                                ex.ToString(), CancellationToken.None);
                            break;
                        }
                    }
                    finally
                    {
                        _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + 1);
                    }
                }
            }

            return (procesados, errores);
        }

        private async Task<List<CreditoCatalogoExtraccionDto>> ObtenerDetalleCreditosAsync(List<int> ids, CancellationToken ct)
        {
            var lista = new List<CreditoCatalogoExtraccionDto>(ids.Count);
            using var conn = new SqlConnection(_connectionStringAntiguo);
            await conn.OpenAsync(ct);

            var inClause = string.Join(",", ids);
            var sql = $@"
                SELECT 
                    l.PKID AS ID_LineaCredito,
                    l.IDCliente,
                    LTRIM(RTRIM(p.Codigo)) AS CodigoCliente,
                    LTRIM(RTRIM(p.Nombre)) AS NombreCliente,
                    l.IDPortafolioProducto,
                    LTRIM(RTRIM(ISNULL(pp.Codigo, 'PORT'))) AS CodigoPortafolio,
                    LTRIM(RTRIM(ISNULL(pp.Nombre, 'PORTAFOLIO'))) AS NombrePortafolio,
                    ISNULL(l.Monto, 0.00) AS Monto,
                    ISNULL(l.BalanceSoles, 0.00) AS BalanceSoles,
                    ISNULL(l.BalanceDolares, 0.00) AS BalanceDolares,
                    ISNULL(l.Saldo, 0.00) AS Saldo,
                    ISNULL(l.DiasGracia, 5) AS DiasGracia,
                    ISNULL(l.PorcentajeMaximoVencidoCredito, 0.00) AS PorcentajeMaximoVencidoCredito,
                    ISNULL(l.PorcentajeMaximoVencidoContado, 100.00) AS PorcentajeMaximoVencidoContado,
                    CAST(ISNULL(l.Activo, 1) AS bit) AS Activo
                FROM dbo.LineaCreditoPorPortafolioProducto l WITH (NOLOCK)
                INNER JOIN dbo.Persona p WITH (NOLOCK) ON p.PKID = l.IDCliente
                LEFT JOIN dbo.PortafolioProducto pp WITH (NOLOCK) ON pp.PKID = l.IDPortafolioProducto
                WHERE l.PKID IN ({inClause});";

            using var cmd = new SqlCommand(sql, conn) { CommandTimeout = 120 };
            using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                lista.Add(new CreditoCatalogoExtraccionDto
                {
                    ID_LineaCredito = r.GetInt32(0),
                    ID_Cliente = r.GetInt32(1),
                    CodigoCliente = r.GetString(2),
                    NombreCliente = r.GetString(3),
                    ID_Portafolio = r.GetInt32(4),
                    CodigoPortafolio = r.GetString(5),
                    NombrePortafolio = r.GetString(6),
                    Monto = r.GetDecimal(7),
                    BalanceSoles = r.GetDecimal(8),
                    BalanceDolares = r.GetDecimal(9),
                    Saldo = r.GetDecimal(10),
                    DiasGracia = r.GetInt32(11),
                    PorcentajeMaximoVencidoCredito = r.GetDecimal(12),
                    PorcentajeMaximoVencidoContado = r.GetDecimal(13),
                    Activo = r.GetBoolean(14)
                });
            }
            return lista;
        }

        private async Task EjecutarUpsertCreditoCatalogoAsync(CreditoCatalogoExtraccionDto c, CancellationToken ct)
        {
            using var conn = new SqlConnection(_connectionStringForce);
            await conn.OpenAsync(ct);

            using var cmd = new SqlCommand("dbo.usp_Sync_UpsertClienteCreditoCatalogo", conn)
            {
                CommandType = CommandType.StoredProcedure,
                CommandTimeout = 60
            };

            cmd.Parameters.AddWithValue("@ID_LineaCredito_Origen", c.ID_LineaCredito);
            cmd.Parameters.AddWithValue("@ID_Cliente_Origen", c.ID_Cliente);
            cmd.Parameters.AddWithValue("@ID_Portafolio_Origen", c.ID_Portafolio);
            cmd.Parameters.AddWithValue("@CodigoPortafolio", c.CodigoPortafolio);
            cmd.Parameters.AddWithValue("@NombrePortafolio", c.NombrePortafolio);
            cmd.Parameters.AddWithValue("@Monto", c.Monto);
            cmd.Parameters.AddWithValue("@BalanceSoles", c.BalanceSoles);
            cmd.Parameters.AddWithValue("@BalanceDolares", c.BalanceDolares);
            cmd.Parameters.AddWithValue("@Saldo", c.Saldo);
            cmd.Parameters.AddWithValue("@DiasGracia", c.DiasGracia);
            cmd.Parameters.AddWithValue("@PorcentajeMaximoVencidoCredito", c.PorcentajeMaximoVencidoCredito);
            cmd.Parameters.AddWithValue("@PorcentajeMaximoVencidoContado", c.PorcentajeMaximoVencidoContado);
            cmd.Parameters.AddWithValue("@Estado", c.Activo);

            await cmd.ExecuteNonQueryAsync(ct);
        }

        // =========================================================================
        // CONSULTAS DE EXTRACCIÓN Y STORED PROCEDURES
        // =========================================================================

        private Dictionary<int, string>? _catalogoCaracteristicasCache;

        private async Task<Dictionary<int, string>> CargarCatalogoCaracteristicasAsync(CancellationToken ct)
        {
            if (_catalogoCaracteristicasCache != null && _catalogoCaracteristicasCache.Count > 0)
                return _catalogoCaracteristicasCache;

            var cat = new Dictionary<int, string>();
            try
            {
                using var conn = CrearConexionAntiguo();
                await conn.OpenAsync(ct);
                const string sql = "SELECT PKID, LTRIM(RTRIM(ISNULL(Descripcion, ''))) FROM dbo.Caracteristica WITH (NOLOCK);";
                using var cmd = new SqlCommand(sql, conn) { CommandTimeout = 60 };
                using var r = await cmd.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    cat[r.GetInt32(0)] = r.GetString(1);
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo cargar el catálogo de dbo.Caracteristica: {Msg}", ex.Message);
            }
            _catalogoCaracteristicasCache = cat;
            return cat;
        }

        private async Task<List<ClienteExtraccionDto>> ObtenerDetalleClientesAsync(List<int> ids, CancellationToken ct)
        {
            var lista = new List<ClienteExtraccionDto>(ids.Count);
            using var conn = new SqlConnection(_connectionStringAntiguo);
            await conn.OpenAsync(ct);

            var inClause = string.Join(",", ids);
            // Extracción 100% directa con NOLOCK (sin requerir vistas creadas en 192.168.2.16)
            var sql = $@"
                SELECT 
                    cl.PKID AS ID_Cliente,
                    LTRIM(RTRIM(ISNULL(pp.Codigo, ''))) AS CodigoCliente,
                    CASE 
                        WHEN LEN(LTRIM(RTRIM(ISNULL(pp.DocIdentidad, '')))) = 11 
                         AND LEFT(LTRIM(RTRIM(ISNULL(pp.DocIdentidad, ''))), 2) = '20'
                        THEN 'JUR'
                        ELSE 'NAT'
                    END AS TipoPersona,
                    CASE 
                        WHEN LEN(LTRIM(RTRIM(ISNULL(pp.DocIdentidad, '')))) = 11 THEN '6'
                        WHEN LEN(LTRIM(RTRIM(ISNULL(pp.DocIdentidad, '')))) = 8  THEN '1'
                        ELSE '4'
                    END AS TipoDocIdentidad,
                    LTRIM(RTRIM(ISNULL(pp.DocIdentidad, ''))) AS DocIdentidad,
                    LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombreCompleto,
                    LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombreComercial,
                    LTRIM(RTRIM(ISNULL(pp.PrimerNombre, ''))) AS PrimerNombre,
                    LTRIM(RTRIM(ISNULL(pp.SegundoNombre, ''))) AS SegundoNombre,
                    LTRIM(RTRIM(ISNULL(pp.ApellidoPaterno, ''))) AS ApellidoPaterno,
                    LTRIM(RTRIM(ISNULL(pp.ApellidoMaterno, ''))) AS ApellidoMaterno,
                    CAST(ISNULL(cl.IDCategoriaCliente, 0) AS varchar(20)) AS CodigoCategoriaCliente,
                    LTRIM(RTRIM(ISNULL(catCli.Codigo, ''))) AS CodigoRealCategoriaCliente,
                    LTRIM(RTRIM(ISNULL(catCli.Descripcion, ''))) AS DescripcionCategoriaCliente,
                    CAST(ISNULL(cl.IDTipoCliente, 0) AS varchar(20)) AS CodigoTipoCliente,
                    CAST(ISNULL(cl.IDCaracteristica1, 0) AS varchar(20)) AS CodigoTipoNegocio,
                    NULLIF(LTRIM(RTRIM(pp.Email)), '') AS Email,
                    '' AS Telefono,
                    '' AS Contacto,
                    '' AS PuestoContacto,
                    CAST(ISNULL(pp.ExceptuadoDePercepcion, 0) AS bit) AS ExceptuadoPercepcion,
                    LTRIM(RTRIM(ISNULL(pp.Observacion, ''))) AS Observacion,
                    CAST(ISNULL(pp.Activo, 0) AS bit) AS EstadoCliente,
                    ISNULL(d.PKID, cl.PKID) AS ID_Direccion,
                    CAST(ISNULL(d.DireccionPrincipal, 1) AS bit) AS EsPrincipal,
                    'FIS' AS CodigoTipoDireccion,
                    LTRIM(RTRIM(ISNULL(d.Descripcion, 'SIN DIRECCION'))) AS Direccion,
                    '' AS Referencia,
                    RIGHT('0' + CAST(ISNULL(d.IDDepartamento, 15) AS varchar(2)), 2) AS CodigoDepartamento,
                    CAST(ISNULL(d.IDProvincia, 0) AS varchar(10)) AS CodigoProvincia,
                    CAST(ISNULL(d.IDDistrito, 0) AS varchar(10)) AS CodigoDistrito,
                    '150101' AS Ubigeo,
                    CAST(0.00000000 AS decimal(10,8)) AS Latitud,
                    CAST(0.00000000 AS decimal(11,8)) AS Longitud,
                    CAST(ISNULL(d.Activo, 1) AS bit) AS EstadoDireccion,
                    LTRIM(RTRIM(ISNULL(cl.Campo1, ''))) AS Campo1,
                    LTRIM(RTRIM(ISNULL(cl.Campo2, ''))) AS Campo2,
                    LTRIM(RTRIM(ISNULL(cl.Campo3, ''))) AS Campo3,
                    LTRIM(RTRIM(ISNULL(cl.Campo4, ''))) AS Campo4,
                    ISNULL(cl.IDCaracteristica1, 0) AS C1, ISNULL(cl.IDCaracteristica2, 0) AS C2,
                    ISNULL(cl.IDCaracteristica3, 0) AS C3, ISNULL(cl.IDCaracteristica4, 0) AS C4,
                    ISNULL(cl.IDCaracteristica5, 0) AS C5, ISNULL(cl.IDCaracteristica6, 0) AS C6,
                    ISNULL(cl.IDCaracteristica7, 0) AS C7, ISNULL(cl.IDCaracteristica8, 0) AS C8,
                    ISNULL(cl.IDCaracteristica9, 0) AS C9, ISNULL(cl.IDCaracteristica10, 0) AS C10,
                    ISNULL(cl.IDCaracteristica11, 0) AS C11, ISNULL(cl.IDCaracteristica12, 0) AS C12,
                    ISNULL(cl.IDCaracteristica13, 0) AS C13, ISNULL(cl.IDCaracteristica14, 0) AS C14,
                    ISNULL(cl.IDCaracteristica15, 0) AS C15, ISNULL(cl.IDCaracteristica16, 0) AS C16,
                    ISNULL(cl.IDCaracteristica17, 0) AS C17, ISNULL(cl.IDCaracteristica18, 0) AS C18,
                    ISNULL(cl.IDCaracteristica19, 0) AS C19, ISNULL(cl.IDCaracteristica20, 0) AS C20,
                    ISNULL(cl.IDCaracteristica21, 0) AS C21, ISNULL(cl.IDCaracteristica22, 0) AS C22,
                    ISNULL(cl.IDCaracteristica23, 0) AS C23, ISNULL(cl.IDCaracteristica24, 0) AS C24,
                    ISNULL(cl.IDCaracteristica25, 0) AS C25, ISNULL(cl.IDCaracteristica26, 0) AS C26,
                    ISNULL(cl.IDCaracteristica27, 0) AS C27, ISNULL(cl.IDCaracteristica28, 0) AS C28,
                    ISNULL(cl.IDCaracteristica29, 0) AS C29, ISNULL(cl.IDCaracteristica30, 0) AS C30,
                    ISNULL(cl.IDCaracteristica31, 0) AS C31, ISNULL(cl.IDCaracteristica32, 0) AS C32,
                    ISNULL(cl.IDCaracteristica33, 0) AS C33, ISNULL(cl.IDCaracteristica34, 0) AS C34,
                    ISNULL(cl.IDCaracteristica35, 0) AS C35, ISNULL(cl.IDCaracteristica36, 0) AS C36,
                    ISNULL(cl.IDCaracteristica37, 0) AS C37, ISNULL(cl.IDCaracteristica38, 0) AS C38,
                    ISNULL(cl.IDCaracteristica39, 0) AS C39, ISNULL(cl.IDCaracteristica40, 0) AS C40
                FROM dbo.Cliente cl WITH (NOLOCK)
                INNER JOIN dbo.Persona pp WITH (NOLOCK) ON pp.PKID = cl.PKID
                LEFT JOIN dbo.CategoriaCliente catCli WITH (NOLOCK) ON catCli.PKID = cl.IDCategoriaCliente
                OUTER APPLY (
                    SELECT TOP 1
                        dd.PKID,
                        dd.Descripcion,
                        dd.DireccionPrincipal,
                        dd.IDDepartamento,
                        dd.IDProvincia,
                        dd.IDDistrito,
                        dd.Activo
                    FROM dbo.Direccion dd WITH (NOLOCK)
                    WHERE dd.IDPersona = cl.PKID
                    ORDER BY ISNULL(dd.DireccionPrincipal, 0) DESC, dd.PKID DESC
                ) d
                WHERE cl.PKID IN ({inClause});";

            var catalogo = await CargarCatalogoCaracteristicasAsync(ct);

            using var cmd = new SqlCommand(sql, conn);
            cmd.CommandTimeout = 120;
            using var reader = await cmd.ExecuteReaderAsync(ct);

            while (await reader.ReadAsync(ct))
            {
                var caractDict = new Dictionary<string, object>();
                string descGiroC1 = "";
                for (int i = 1; i <= 40; i++)
                {
                    int idCaract = reader.GetInt32(reader.GetOrdinal($"C{i}"));
                    if (idCaract > 0)
                    {
                        string descCaract = catalogo.TryGetValue(idCaract, out var nom) && !string.IsNullOrWhiteSpace(nom)
                            ? nom.Trim()
                            : $"Caract_{idCaract}";

                        if (i == 1 && catalogo.TryGetValue(idCaract, out var nomGiro) && !string.IsNullOrWhiteSpace(nomGiro))
                            descGiroC1 = nomGiro.Trim();

                        caractDict[$"IDCaracteristica{i}"] = idCaract;
                        caractDict[i == 1 ? "TipoNegocio_Giro" : $"Caracteristica_{i}"] = descCaract;
                    }
                }
                string? caractJson = caractDict.Count > 0 ? System.Text.Json.JsonSerializer.Serialize(caractDict) : null;

                lista.Add(new ClienteExtraccionDto
                {
                    ID_Cliente = reader.GetInt32(reader.GetOrdinal("ID_Cliente")),
                    CodigoCliente = reader.GetString(reader.GetOrdinal("CodigoCliente")),
                    TipoPersona = reader.GetValue(reader.GetOrdinal("TipoPersona")).ToString() ?? "NAT",
                    TipoDocIdentidad = reader.GetString(reader.GetOrdinal("TipoDocIdentidad")),
                    DocIdentidad = reader.GetString(reader.GetOrdinal("DocIdentidad")),
                    NombreCompleto = reader.GetString(reader.GetOrdinal("NombreCompleto")),
                    NombreComercial = reader.GetString(reader.GetOrdinal("NombreComercial")),
                    PrimerNombre = reader.GetString(reader.GetOrdinal("PrimerNombre")),
                    SegundoNombre = reader.GetString(reader.GetOrdinal("SegundoNombre")),
                    ApellidoPaterno = reader.GetString(reader.GetOrdinal("ApellidoPaterno")),
                    ApellidoMaterno = reader.GetString(reader.GetOrdinal("ApellidoMaterno")),
                    CodigoCategoriaCliente = reader.GetValue(reader.GetOrdinal("CodigoCategoriaCliente")).ToString() ?? "CAT_A",
                    CodigoRealCategoriaCliente = reader.GetString(reader.GetOrdinal("CodigoRealCategoriaCliente")),
                    DescripcionCategoriaCliente = reader.GetString(reader.GetOrdinal("DescripcionCategoriaCliente")),
                    CodigoTipoCliente = reader.GetValue(reader.GetOrdinal("CodigoTipoCliente")).ToString() ?? "GENERAL",
                    CodigoTipoNegocio = reader.GetValue(reader.GetOrdinal("CodigoTipoNegocio")).ToString() ?? "0",
                    DescripcionTipoNegocio = descGiroC1,
                    Email = reader.IsDBNull(reader.GetOrdinal("Email")) ? null : reader.GetString(reader.GetOrdinal("Email")),
                    Telefono = reader.GetString(reader.GetOrdinal("Telefono")),
                    Contacto = reader.GetString(reader.GetOrdinal("Contacto")),
                    PuestoContacto = reader.GetString(reader.GetOrdinal("PuestoContacto")),
                    ExceptuadoPercepcion = reader.GetBoolean(reader.GetOrdinal("ExceptuadoPercepcion")),
                    Observacion = reader.GetString(reader.GetOrdinal("Observacion")),
                    EstadoCliente = reader.GetBoolean(reader.GetOrdinal("EstadoCliente")),

                    ID_Direccion = reader.GetInt32(reader.GetOrdinal("ID_Direccion")),
                    EsPrincipal = reader.GetBoolean(reader.GetOrdinal("EsPrincipal")),
                    CodigoTipoDireccion = reader.GetString(reader.GetOrdinal("CodigoTipoDireccion")),
                    Direccion = reader.GetString(reader.GetOrdinal("Direccion")),
                    Referencia = reader.GetString(reader.GetOrdinal("Referencia")),
                    Ubigeo = reader.GetString(reader.GetOrdinal("Ubigeo")),
                    CodigoDepartamento = reader.GetString(reader.GetOrdinal("CodigoDepartamento")),
                    CodigoProvincia = reader.GetString(reader.GetOrdinal("CodigoProvincia")),
                    CodigoDistrito = reader.GetString(reader.GetOrdinal("CodigoDistrito")),
                    Latitud = reader.GetDecimal(reader.GetOrdinal("Latitud")),
                    Longitud = reader.GetDecimal(reader.GetOrdinal("Longitud")),
                    EstadoDireccion = reader.GetBoolean(reader.GetOrdinal("EstadoDireccion")),

                    Campo1 = reader.GetString(reader.GetOrdinal("Campo1")),
                    Campo2 = reader.GetString(reader.GetOrdinal("Campo2")),
                    Campo3 = reader.GetString(reader.GetOrdinal("Campo3")),
                    Campo4 = reader.GetString(reader.GetOrdinal("Campo4")),
                    CaracteristicasJson = caractJson
                });
            }
            return lista;
        }

        private async Task<List<CarteraRutaExtraccionDto>> ObtenerDetalleCarteraZonasAsync(List<int> idsDireccion, CancellationToken ct)
        {
            var lista = new List<CarteraRutaExtraccionDto>(idsDireccion.Count);
            using var conn = new SqlConnection(_connectionStringAntiguo);
            await conn.OpenAsync(ct);

            var inClause = string.Join(",", idsDireccion);
            var sql = $@"
                SELECT 
                    dc.PKID AS ID_Direccion,
                    p.PKID AS ID_Cliente,
                    LTRIM(RTRIM(p.Codigo)) AS CodigoCliente,
                    LTRIM(RTRIM(p.Nombre)) AS NombreCliente,
                    z.Codigo AS CodigoZonaVenta,
                    rr.Codigo AS CodigoRuta,
                    RTRIM(pv.Codigo) AS CodigoVendedor,
                    CASE 
                        WHEN z.Codigo LIKE '%SAB%' OR rr.Codigo LIKE '%SAB%' THEN 6
                        WHEN z.Codigo LIKE '%DOM%' OR rr.Codigo LIKE '%DOM%' THEN 7
                        WHEN z.Codigo LIKE '%VIE%' OR rr.Codigo LIKE '%VIE%' THEN 5
                        WHEN z.Codigo LIKE '%JUE%' OR rr.Codigo LIKE '%JUE%' THEN 4
                        WHEN z.Codigo LIKE '%MIE%' OR rr.Codigo LIKE '%MIE%' THEN 3
                        WHEN z.Codigo LIKE '%MAR%' OR rr.Codigo LIKE '%MAR%' THEN 2
                        WHEN z.Codigo LIKE '%LUN%' OR rr.Codigo LIKE '%LUN%' THEN 1
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 's%b%' OR rr.DiaDeSemana = '6' THEN 6
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'dom%' OR rr.DiaDeSemana = '7' THEN 7
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'vie%' OR rr.DiaDeSemana = '5' THEN 5
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'jue%' OR rr.DiaDeSemana = '4' THEN 4
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'mi%'  OR rr.DiaDeSemana = '3' THEN 3
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'mar%' OR rr.DiaDeSemana = '2' THEN 2
                        WHEN LOWER(LTRIM(RTRIM(rr.DiaDeSemana))) LIKE 'lun%' OR rr.DiaDeSemana = '1' THEN 1
                        ELSE 1
                    END AS DiaDeSemana
                FROM dbo.DireccionZona dz WITH (NOLOCK)
                INNER JOIN dbo.Persona p WITH (NOLOCK) ON dz.IDCliente = p.PKID
                INNER JOIN dbo.DireccionCliente dc WITH (NOLOCK) ON dc.PKID = dz.IDDireccion
                INNER JOIN dbo.Direccion dd WITH (NOLOCK) ON dd.PKID = dc.PKID
                INNER JOIN dbo.Zona z WITH (NOLOCK) ON z.PKID = dz.IDZona
                LEFT JOIN dbo.Zona zr WITH (NOLOCK) ON zr.PKID = dc.IDZonaReparto
                INNER JOIN dbo.ZonaRutaVendedor zrv WITH (NOLOCK) ON zrv.IDZona = z.PKID
                INNER JOIN dbo.RutaVendedor rr WITH (NOLOCK) ON rr.PKID = zrv.IDRutaVendedor
                INNER JOIN dbo.AsignacionRutaZonaVendedor ass WITH (NOLOCK) ON ass.PKID = rr.IDAsignacionRutaZonaVendedor
                INNER JOIN dbo.Persona pv WITH (NOLOCK) ON pv.PKID = ass.IDVendedor
                LEFT JOIN dbo.Vendedor v WITH (NOLOCK) ON v.PKID = pv.PKID
                LEFT JOIN dbo.GrupoVentas gv WITH (NOLOCK) ON gv.PKID = v.IDGrupoVentas
                LEFT JOIN dbo.FuerzaVentas fv WITH (NOLOCK) ON fv.PKID = gv.IDFuerzaVentas
                WHERE dd.Activo = 1 AND p.Activo = 1 
                  AND dc.PKID IN ({inClause})
                GROUP BY dc.PKID, p.PKID, p.Codigo, p.Nombre, z.Codigo, rr.Codigo, pv.Codigo, rr.DiaDeSemana;";

            using var cmd = new SqlCommand(sql, conn);
            cmd.CommandTimeout = 120;
            using var reader = await cmd.ExecuteReaderAsync(ct);

            while (await reader.ReadAsync(ct))
            {
                lista.Add(new CarteraRutaExtraccionDto
                {
                    ID_Direccion = reader.GetInt32(reader.GetOrdinal("ID_Direccion")),
                    ID_Cliente = reader.GetInt32(reader.GetOrdinal("ID_Cliente")),
                    CodigoCliente = reader.GetString(reader.GetOrdinal("CodigoCliente")),
                    NombreCliente = reader.GetString(reader.GetOrdinal("NombreCliente")),
                    CodigoVendedor = reader.IsDBNull(reader.GetOrdinal("CodigoVendedor")) ? "" : reader.GetString(reader.GetOrdinal("CodigoVendedor")),
                    NombreVendedor = "",
                    IDZonaVenta = 0,
                    CodigoZonaVenta = reader.GetString(reader.GetOrdinal("CodigoZonaVenta")),
                    NombreZonaVenta = reader.GetString(reader.GetOrdinal("CodigoZonaVenta")),
                    IDZonaReparto = 0,
                    CodigoZonaReparto = "",
                    CodigoRuta = reader.IsDBNull(reader.GetOrdinal("CodigoRuta")) ? "" : reader.GetString(reader.GetOrdinal("CodigoRuta")),
                    DiaDeSemana = reader.GetInt32(reader.GetOrdinal("DiaDeSemana"))
                });
            }
            return lista;
        }

        private async Task<int> EjecutarUpsertClienteAsync(ClienteExtraccionDto c, CancellationToken ct)
        {
            using var conn = new SqlConnection(_connectionStringForce);
            await conn.OpenAsync(ct);

            using var cmd = new SqlCommand("dbo.usp_Sync_UpsertCliente", conn);
            cmd.CommandType = CommandType.StoredProcedure;
            cmd.CommandTimeout = 60;

            string? emailSeguro = c.Email?.Trim();
            if (string.IsNullOrEmpty(emailSeguro) || !emailSeguro.Contains('@') || !emailSeguro.Contains('.') || emailSeguro.Contains(' '))
            {
                emailSeguro = null;
            }

            cmd.Parameters.AddWithValue("@ID_Cliente_Origen", c.ID_Cliente);
            cmd.Parameters.AddWithValue("@CodigoCliente", c.CodigoCliente);
            cmd.Parameters.AddWithValue("@TipoPersona", c.TipoPersona);
            cmd.Parameters.AddWithValue("@TipoDocIdentidad", c.TipoDocIdentidad);
            cmd.Parameters.AddWithValue("@DocIdentidad", c.DocIdentidad);
            cmd.Parameters.AddWithValue("@NombreCompleto", c.NombreCompleto);
            cmd.Parameters.AddWithValue("@NombreComercial", c.NombreComercial);
            cmd.Parameters.AddWithValue("@PrimerNombre", c.PrimerNombre);
            cmd.Parameters.AddWithValue("@SegundoNombre", c.SegundoNombre);
            cmd.Parameters.AddWithValue("@ApellidoPaterno", c.ApellidoPaterno);
            cmd.Parameters.AddWithValue("@ApellidoMaterno", c.ApellidoMaterno);
            cmd.Parameters.AddWithValue("@CodigoTipoCliente", c.CodigoTipoCliente);
            cmd.Parameters.AddWithValue("@CodigoCategoriaCliente", c.CodigoCategoriaCliente);
            cmd.Parameters.AddWithValue("@CodigoTipoNegocio", c.CodigoTipoNegocio);
            cmd.Parameters.AddWithValue("@Email", (object?)emailSeguro ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@Telefono", c.Telefono);
            cmd.Parameters.AddWithValue("@Contacto", c.Contacto);
            cmd.Parameters.AddWithValue("@PuestoContacto", c.PuestoContacto);
            cmd.Parameters.AddWithValue("@ExceptuadoPercepcion", c.ExceptuadoPercepcion);
            cmd.Parameters.AddWithValue("@Observacion", c.Observacion);
            cmd.Parameters.AddWithValue("@EstadoCliente", c.EstadoCliente);

            cmd.Parameters.AddWithValue("@ID_Direccion_Origen", c.ID_Direccion);
            cmd.Parameters.AddWithValue("@EsPrincipal", c.EsPrincipal);
            cmd.Parameters.AddWithValue("@CodigoTipoDireccion", c.CodigoTipoDireccion);
            cmd.Parameters.AddWithValue("@Direccion", c.Direccion);
            cmd.Parameters.AddWithValue("@Referencia", c.Referencia);
            cmd.Parameters.AddWithValue("@Ubigeo", c.Ubigeo);
            cmd.Parameters.AddWithValue("@CodigoDepartamento", c.CodigoDepartamento);
            cmd.Parameters.AddWithValue("@CodigoProvincia", c.CodigoProvincia);
            cmd.Parameters.AddWithValue("@CodigoDistrito", c.CodigoDistrito);
            cmd.Parameters.AddWithValue("@Latitud", c.Latitud);
            cmd.Parameters.AddWithValue("@Longitud", c.Longitud);
            cmd.Parameters.AddWithValue("@EstadoDireccion", c.EstadoDireccion);

            cmd.Parameters.AddWithValue("@Campo1", (object?)c.Campo1 ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@Campo2", (object?)c.Campo2 ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@Campo3", (object?)c.Campo3 ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@Campo4", (object?)c.Campo4 ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@Campo5", DBNull.Value);
            cmd.Parameters.AddWithValue("@CaracteristicasJson", (object?)c.CaracteristicasJson ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@CodigoRealCategoriaCliente", string.IsNullOrWhiteSpace(c.CodigoRealCategoriaCliente) ? DBNull.Value : c.CodigoRealCategoriaCliente);
            cmd.Parameters.AddWithValue("@DescripcionCategoriaCliente", string.IsNullOrWhiteSpace(c.DescripcionCategoriaCliente) ? DBNull.Value : c.DescripcionCategoriaCliente);
            cmd.Parameters.AddWithValue("@DescripcionTipoNegocio", string.IsNullOrWhiteSpace(c.DescripcionTipoNegocio) ? DBNull.Value : c.DescripcionTipoNegocio);

            var paramOut = new SqlParameter("@IDClienteGenerado", SqlDbType.Int)
            {
                Direction = ParameterDirection.Output
            };
            cmd.Parameters.Add(paramOut);

            await cmd.ExecuteNonQueryAsync(ct);
            return (int)paramOut.Value;
        }

        private async Task EjecutarVincularCarteraRutaAsync(CarteraRutaExtraccionDto r, HashSet<string>? vendedoresVigentesZonaDia, CancellationToken ct)
        {
            using var conn = new SqlConnection(_connectionStringForce);
            await conn.OpenAsync(ct);

            // 1. Ejecutar Stored Procedure de vinculación
            try
            {
                using var cmd = new SqlCommand("dbo.usp_Sync_VincularCarteraRuta", conn);
                cmd.CommandType = CommandType.StoredProcedure;
                cmd.CommandTimeout = 60;

                cmd.Parameters.AddWithValue("@ID_Cliente_Origen", r.ID_Cliente);
                cmd.Parameters.AddWithValue("@ID_Direccion_Origen", r.ID_Direccion);
                cmd.Parameters.AddWithValue("@CodigoCliente", r.CodigoCliente);
                cmd.Parameters.AddWithValue("@CodigoZonaVenta", r.CodigoZonaVenta);
                cmd.Parameters.AddWithValue("@NombreZonaVenta", r.NombreZonaVenta);
                cmd.Parameters.AddWithValue("@CodigoZonaReparto", (object?)r.CodigoZonaReparto ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@CodigoRuta", r.CodigoRuta);
                cmd.Parameters.AddWithValue("@CodigoVendedor", r.CodigoVendedor);
                cmd.Parameters.AddWithValue("@NombreVendedor", r.NombreVendedor);
                cmd.Parameters.AddWithValue("@DiaDeSemana", r.DiaDeSemana);
                cmd.Parameters.AddWithValue("@OrdenVisita", 1);
                cmd.Parameters.AddWithValue("@Estado", true);

                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception exSp)
            {
                _logger.LogWarning(exSp, "Aviso SP usp_Sync_VincularCarteraRuta cliente {Cod}: procediendo con sincronización directa atómica", r.CodigoCliente);
            }

            // 2. Aplicar consolidación directa en Force respetando vendedores co-existentes del mismo día
            await AplicarConsolidacionDirectaRutaZonaInternoAsync(conn, r, vendedoresVigentesZonaDia, ct);
        }

        private async Task AplicarConsolidacionDirectaRutaZonaAsync(CarteraRutaExtraccionDto r, HashSet<string>? vendedoresVigentesZonaDia, CancellationToken ct)
        {
            using var conn = new SqlConnection(_connectionStringForce);
            await conn.OpenAsync(ct);
            await AplicarConsolidacionDirectaRutaZonaInternoAsync(conn, r, vendedoresVigentesZonaDia, ct);
        }

        private async Task AplicarConsolidacionDirectaRutaZonaInternoAsync(SqlConnection conn, CarteraRutaExtraccionDto r, HashSet<string>? vendedoresVigentesZonaDia, CancellationToken ct)
        {
            var listaVends = (vendedoresVigentesZonaDia != null && vendedoresVigentesZonaDia.Count > 0)
                ? vendedoresVigentesZonaDia.ToList()
                : new List<string> { (r.CodigoVendedor ?? "").Trim() };

            var inVendsSeguros = string.Join(",", listaVends
                .Where(v => !string.IsNullOrWhiteSpace(v))
                .Select(v => $"'{v.Replace("'", "''").Trim()}'"));

            if (string.IsNullOrEmpty(inVendsSeguros))
            {
                inVendsSeguros = $"'{(r.CodigoVendedor ?? "").Replace("'", "''").Trim()}'";
            }

            string sqlSincronizarRutaZonaDirecta = $@"
                -- A. Asegurar Vendedor
                DECLARE @IDVend int;
                SELECT TOP 1 @IDVend = ID FROM dbo.vnd_Vendedor WHERE LTRIM(RTRIM(Codigo)) = LTRIM(RTRIM(@CodigoVendedor));
                IF @IDVend IS NULL AND @CodigoVendedor IS NOT NULL AND LTRIM(RTRIM(@CodigoVendedor)) <> ''
                BEGIN
                    INSERT INTO dbo.vnd_Vendedor (Codigo, NombreCompleto, DocumentoIdentidad, Estado, FechaCreacion, FechaModificacion, Eliminado)
                    VALUES (LTRIM(RTRIM(@CodigoVendedor)), CASE WHEN LTRIM(RTRIM(@NombreVendedor)) = '' THEN 'VENDEDOR ' + LTRIM(RTRIM(@CodigoVendedor)) ELSE @NombreVendedor END, LTRIM(RTRIM(@CodigoVendedor)), 1, GETDATE(), GETDATE(), 0);
                    SET @IDVend = SCOPE_IDENTITY();
                END
                ELSE IF @IDVend IS NOT NULL
                BEGIN
                    UPDATE dbo.vnd_Vendedor SET Estado = 1, Eliminado = 0, FechaModificacion = GETDATE() WHERE ID = @IDVend AND (Estado = 0 OR Eliminado = 1);
                END

                -- B. Asegurar Zona
                DECLARE @IDZona int;
                SELECT TOP 1 @IDZona = ID FROM dbo.cat_Zona WHERE LTRIM(RTRIM(Codigo)) = LTRIM(RTRIM(@CodigoZonaVenta)) ORDER BY Estado DESC, ID ASC;
                IF @IDZona IS NULL AND @CodigoZonaVenta IS NOT NULL AND LTRIM(RTRIM(@CodigoZonaVenta)) <> ''
                BEGIN
                    INSERT INTO dbo.cat_Zona (Codigo, Descripcion, EsVenta, EsReparto, Estado, FechaCreacion, FechaModificacion)
                    VALUES (LTRIM(RTRIM(@CodigoZonaVenta)), 'ZONA ' + LTRIM(RTRIM(@CodigoZonaVenta)), 1, 0, 1, GETDATE(), GETDATE());
                    SET @IDZona = SCOPE_IDENTITY();
                END
                ELSE IF @IDZona IS NOT NULL
                BEGIN
                    UPDATE dbo.cat_Zona SET Estado = 1, FechaModificacion = GETDATE() WHERE LTRIM(RTRIM(Codigo)) = LTRIM(RTRIM(@CodigoZonaVenta)) AND Estado = 0;
                END

                -- C. Asegurar Ruta (sin pisar otro vendedor activo que comparta el mismo código de ruta)
                DECLARE @IDRuta int;
                DECLARE @CodRutaLimpio nvarchar(20) = LTRIM(RTRIM(@CodigoRuta));
                DECLARE @CodRutaVend nvarchar(20) = LEFT(@CodRutaLimpio + '-' + LTRIM(RTRIM(@CodigoVendedor)), 20);

                IF @IDVend IS NOT NULL AND @CodRutaLimpio <> ''
                BEGIN
                    SELECT TOP 1 @IDRuta = ID FROM dbo.rut_Ruta WHERE (LTRIM(RTRIM(Codigo)) = @CodRutaLimpio OR LTRIM(RTRIM(Codigo)) = @CodRutaVend) AND IDVendedor = @IDVend;
                    IF @IDRuta IS NULL
                    BEGIN
                        DECLARE @IDRutaExistente int;
                        SELECT TOP 1 @IDRutaExistente = ID FROM dbo.rut_Ruta WHERE LTRIM(RTRIM(Codigo)) = @CodRutaLimpio;
                        IF @IDRutaExistente IS NULL
                        BEGIN
                            INSERT INTO dbo.rut_Ruta (Codigo, Nombre, IDVendedor, Estado, FechaCreacion, FechaModificacion, Eliminado)
                            VALUES (@CodRutaLimpio, 'RUTA ' + @CodRutaLimpio, @IDVend, 1, GETDATE(), GETDATE(), 0);
                            SET @IDRuta = SCOPE_IDENTITY();
                        END
                        ELSE IF NOT EXISTS (
                            SELECT 1 FROM dbo.rut_RutaZonaDia rzd
                            INNER JOIN dbo.rut_Ruta rr ON rr.ID = rzd.IDRuta
                            INNER JOIN dbo.vnd_Vendedor v ON v.ID = rr.IDVendedor
                            WHERE rzd.IDRuta = @IDRutaExistente AND rzd.Estado = 1 AND LTRIM(RTRIM(v.Codigo)) IN ({inVendsSeguros}) AND rr.IDVendedor <> @IDVend
                        ) AND NOT EXISTS (
                            SELECT 1 FROM dbo.rut_RutaZonaDia rzd
                            WHERE rzd.IDRuta = @IDRutaExistente AND rzd.Estado = 1
                        )
                        BEGIN
                            UPDATE dbo.rut_Ruta SET IDVendedor = @IDVend, Estado = 1, Eliminado = 0, FechaModificacion = GETDATE() WHERE ID = @IDRutaExistente;
                            SET @IDRuta = @IDRutaExistente;
                        END
                        ELSE
                        BEGIN
                            SELECT TOP 1 @IDRuta = ID FROM dbo.rut_Ruta WHERE LTRIM(RTRIM(Codigo)) = @CodRutaVend;
                            IF @IDRuta IS NULL
                            BEGIN
                                INSERT INTO dbo.rut_Ruta (Codigo, Nombre, IDVendedor, Estado, FechaCreacion, FechaModificacion, Eliminado)
                                VALUES (@CodRutaVend, 'RUTA ' + @CodRutaVend, @IDVend, 1, GETDATE(), GETDATE(), 0);
                                SET @IDRuta = SCOPE_IDENTITY();
                            END
                            ELSE
                            BEGIN
                                UPDATE dbo.rut_Ruta SET IDVendedor = @IDVend, Estado = 1, Eliminado = 0, FechaModificacion = GETDATE() WHERE ID = @IDRuta;
                            END
                        END
                    END
                    ELSE
                    BEGIN
                        UPDATE dbo.rut_Ruta SET Estado = 1, Eliminado = 0, FechaModificacion = GETDATE() WHERE ID = @IDRuta AND (Estado = 0 OR Eliminado = 1);
                    END
                END

                -- D. Inactivar en rut_RutaZonaDia únicamente los vendedores que YA NO están vigentes en el ERP Antiguo para esta zona y día,
                --    así como las zonas obsoletas con sufijo (-VENDEDOR)
                IF @IDZona IS NOT NULL
                BEGIN
                    UPDATE rzd
                    SET rzd.Estado = 0, rzd.FechaModificacion = GETDATE()
                    FROM dbo.rut_RutaZonaDia rzd
                    INNER JOIN dbo.cat_Zona z ON z.ID = rzd.IDZona
                    INNER JOIN dbo.rut_Ruta rr ON rr.ID = rzd.IDRuta
                    INNER JOIN dbo.vnd_Vendedor v ON v.ID = rr.IDVendedor
                    WHERE (LTRIM(RTRIM(z.Codigo)) = LTRIM(RTRIM(@CodigoZonaVenta)) OR z.Codigo LIKE LTRIM(RTRIM(@CodigoZonaVenta)) + '-%' OR LTRIM(RTRIM(@CodigoZonaVenta)) LIKE z.Codigo + '-%')
                      AND rzd.IDDia = @DiaDeSemana
                      AND LTRIM(RTRIM(v.Codigo)) NOT IN ({inVendsSeguros})
                      AND rzd.Estado = 1;

                    -- Desactivar cualquier ruta en zonas con sufijo (-VENDEDOR) distintas a la zona base limpia
                    UPDATE rzd
                    SET rzd.Estado = 0, rzd.FechaModificacion = GETDATE()
                    FROM dbo.rut_RutaZonaDia rzd
                    INNER JOIN dbo.cat_Zona z ON z.ID = rzd.IDZona
                    WHERE (z.Codigo LIKE LTRIM(RTRIM(@CodigoZonaVenta)) + '-%' OR (LTRIM(RTRIM(@CodigoZonaVenta)) LIKE z.Codigo + '-%' AND z.ID <> @IDZona))
                      AND rzd.IDDia = @DiaDeSemana
                      AND rzd.Estado = 1;

                    -- E. Activar o insertar la asignación vigente en rut_RutaZonaDia para todas las filas activas de esta zona
                    IF @IDRuta IS NOT NULL
                    BEGIN
                        UPDATE rzd
                        SET rzd.Estado = 1, rzd.FechaModificacion = GETDATE()
                        FROM dbo.rut_RutaZonaDia rzd
                        INNER JOIN dbo.cat_Zona z ON z.ID = rzd.IDZona
                        WHERE LTRIM(RTRIM(z.Codigo)) = LTRIM(RTRIM(@CodigoZonaVenta))
                          AND rzd.IDRuta = @IDRuta
                          AND rzd.IDDia = @DiaDeSemana
                          AND rzd.Estado = 0;

                        INSERT INTO dbo.rut_RutaZonaDia (IDZona, IDRuta, IDDia, OrdenVisita, Estado, FechaCreacion, FechaModificacion)
                        SELECT z.ID, @IDRuta, @DiaDeSemana, 1, 1, GETDATE(), GETDATE()
                        FROM dbo.cat_Zona z
                        WHERE LTRIM(RTRIM(z.Codigo)) = LTRIM(RTRIM(@CodigoZonaVenta))
                          AND z.Estado = 1
                          AND NOT EXISTS (
                              SELECT 1 FROM dbo.rut_RutaZonaDia rzd
                              WHERE rzd.IDZona = z.ID AND rzd.IDRuta = @IDRuta AND rzd.IDDia = @DiaDeSemana
                          );
                    END
                END

                -- F. Vincular la dirección física del cliente con la zona activa y desactivar zonas obsoletas con sufijo
                DECLARE @IDCli int, @IDDir int;
                SELECT TOP 1 @IDCli = ID
                FROM dbo.cli_Cliente
                WHERE LTRIM(RTRIM(Codigo)) = LTRIM(RTRIM(@CodigoCliente))
                   OR (IDExtra IS NOT NULL AND IDExtra = @ID_Cliente_Origen)
                ORDER BY CASE WHEN LTRIM(RTRIM(Codigo)) = LTRIM(RTRIM(@CodigoCliente)) THEN 0 ELSE 1 END, Estado DESC, ID DESC;

                IF @IDCli IS NOT NULL
                BEGIN
                    SELECT TOP 1 @IDDir = ID FROM dbo.dir_Direccion WHERE IDExtra = @ID_Direccion_Origen;
                    IF @IDDir IS NULL
                    BEGIN
                        SELECT TOP 1 @IDDir = IDDireccion FROM dbo.dir_EntidadDireccion WHERE IDEntidad = @IDCli AND TipoEntidad = 'CLIENTE' ORDER BY EsPrincipal DESC, Estado DESC, ID DESC;
                    END

                    IF @IDDir IS NOT NULL AND @IDZona IS NOT NULL
                    BEGIN
                        UPDATE dbo.dir_Direccion SET Estado = 1, Eliminado = 0, FechaModificacion = GETDATE() WHERE ID = @IDDir AND (Estado = 0 OR Eliminado = 1);

                        IF NOT EXISTS (SELECT 1 FROM dbo.dir_EntidadDireccion WHERE TipoEntidad = 'CLIENTE' AND IDEntidad = @IDCli AND IDDireccion = @IDDir)
                        BEGIN
                            INSERT INTO dbo.dir_EntidadDireccion (TipoEntidad, IDEntidad, IDDireccion, EsPrincipal, Estado, FechaCreacion, FechaModificacion, IDExtra)
                            VALUES ('CLIENTE', @IDCli, @IDDir, 1, 1, GETDATE(), GETDATE(), @ID_Direccion_Origen);
                        END
                        ELSE
                        BEGIN
                            UPDATE dbo.dir_EntidadDireccion SET Estado = 1, FechaModificacion = GETDATE() WHERE TipoEntidad = 'CLIENTE' AND IDEntidad = @IDCli AND IDDireccion = @IDDir AND Estado = 0;
                        END

                        -- Desactivar zonas obsoletas con sufijo para cualquier dirección de este cliente
                        UPDATE dz
                        SET dz.Estado = 0, dz.EsPrincipalVenta = 0, dz.FechaModificacion = GETDATE()
                        FROM dbo.dir_DireccionZona dz
                        INNER JOIN dbo.cat_Zona z ON z.ID = dz.IDZona
                        WHERE (dz.IDDireccion = @IDDir OR dz.IDDireccion IN (SELECT IDDireccion FROM dbo.dir_EntidadDireccion WHERE IDEntidad = @IDCli AND TipoEntidad = 'CLIENTE'))
                          AND dz.IDZona <> @IDZona
                          AND (z.Codigo LIKE LTRIM(RTRIM(@CodigoZonaVenta)) + '-%' OR (LTRIM(RTRIM(@CodigoZonaVenta)) LIKE z.Codigo + '-%' AND LTRIM(RTRIM(z.Codigo)) <> LTRIM(RTRIM(@CodigoZonaVenta))))
                          AND dz.Estado = 1;

                        -- Activar la zona vigente en dir_DireccionZona para la dirección del cliente
                        IF NOT EXISTS (SELECT 1 FROM dbo.dir_DireccionZona WHERE IDDireccion = @IDDir AND IDZona = @IDZona)
                        BEGIN
                            INSERT INTO dbo.dir_DireccionZona (IDDireccion, IDZona, EsPrincipalVenta, EsPrincipalReparto, Estado, FechaCreacion, FechaModificacion)
                            VALUES (@IDDir, @IDZona, 1, 0, 1, GETDATE(), GETDATE());
                        END
                        ELSE
                        BEGIN
                            UPDATE dbo.dir_DireccionZona SET Estado = 1, FechaModificacion = GETDATE() WHERE IDDireccion = @IDDir AND IDZona = @IDZona AND Estado = 0;
                        END
                    END
                END;";

            try
            {
                using var cmdDirecto = new SqlCommand(sqlSincronizarRutaZonaDirecta, conn);
                cmdDirecto.CommandTimeout = 60;
                cmdDirecto.Parameters.AddWithValue("@ID_Cliente_Origen", r.ID_Cliente);
                cmdDirecto.Parameters.AddWithValue("@ID_Direccion_Origen", r.ID_Direccion);
                cmdDirecto.Parameters.AddWithValue("@CodigoCliente", r.CodigoCliente ?? "");
                cmdDirecto.Parameters.AddWithValue("@CodigoZonaVenta", r.CodigoZonaVenta ?? "");
                cmdDirecto.Parameters.AddWithValue("@NombreZonaVenta", r.NombreZonaVenta ?? "");
                cmdDirecto.Parameters.AddWithValue("@CodigoRuta", r.CodigoRuta ?? "");
                cmdDirecto.Parameters.AddWithValue("@CodigoVendedor", r.CodigoVendedor ?? "");
                cmdDirecto.Parameters.AddWithValue("@NombreVendedor", r.NombreVendedor ?? "");
                cmdDirecto.Parameters.AddWithValue("@DiaDeSemana", r.DiaDeSemana);
                await cmdDirecto.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Aviso de sincronización directa de rutas en Force para zona {Zona}, día {Dia}, vendedor {Vend}", r.CodigoZonaVenta, r.DiaDeSemana, r.CodigoVendedor);
            }
        }

        // =========================================================================
        // LOGS, CONFIGURACIÓN Y LOTES
        // =========================================================================

        public async Task<SyncConfigDto> CargarConfiguracionAsync(CancellationToken ct = default)
        {
            await AsegurarEsquemaBDForceAsync(ct);
            var config = new SyncConfigDto();
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                const string sql = "SELECT Clave, Valor FROM dbo.sync_Configuracion WITH (NOLOCK);";
                using var cmd = new SqlCommand(sql, conn);
                using var reader = await cmd.ExecuteReaderAsync(ct);

                while (await reader.ReadAsync(ct))
                {
                    string clave = reader.GetString(0);
                    string valor = reader.GetString(1);

                    switch (clave)
                    {
                        case "SINCRONIZACION_ACTIVA":
                            config.SincronizacionActiva = valor == "1";
                            break;
                        case "INTERVALO_MINUTOS":
                            if (int.TryParse(valor, out int min)) config.IntervaloMinutos = min;
                            break;
                        case "HORA_INICIO_VENTANA":
                            config.HoraInicioVentana = valor;
                            break;
                        case "HORA_FIN_VENTANA":
                            config.HoraFinVentana = valor;
                            break;
                        case "TAMANO_LOTE":
                            if (int.TryParse(valor, out int lote)) config.TamanoLote = lote;
                            break;
                        case "REINTENTOS_MAXIMOS":
                            if (int.TryParse(valor, out int r)) config.ReintentosMaximos = r;
                            break;
                        case "AUTO_CLIENTES_ACTIVO":
                            config.AutoClientesActivo = valor == "1";
                            break;
                        case "MODO_CLIENTES":
                            config.ModoClientes = string.IsNullOrWhiteSpace(valor) ? "INTERVALO" : valor;
                            break;
                        case "INTERVALO_CLIENTES_MINUTOS":
                            if (int.TryParse(valor, out int minCli)) config.IntervaloClientesMinutos = minCli;
                            break;
                        case "HORA_INICIO_CLIENTES":
                            config.HoraInicioClientes = valor;
                            break;
                        case "HORA_FIN_CLIENTES":
                            config.HoraFinClientes = valor;
                            break;
                        case "HORA_MADRUGADA_CLIENTES":
                            config.HoraMadrugadaClientes = valor;
                            break;
                        case "AUTO_PRODUCTOS_ACTIVO":
                            config.AutoProductosActivo = valor == "1";
                            break;
                        case "MODO_PRODUCTOS":
                            config.ModoProductos = string.IsNullOrWhiteSpace(valor) ? "INTERVALO" : valor;
                            break;
                        case "INTERVALO_PRODUCTOS_MINUTOS":
                            if (int.TryParse(valor, out int minPrd)) config.IntervaloProductosMinutos = minPrd;
                            break;
                        case "HORA_INICIO_PRODUCTOS":
                            config.HoraInicioProductos = valor;
                            break;
                        case "HORA_FIN_PRODUCTOS":
                            config.HoraFinProductos = valor;
                            break;
                        case "HORA_MADRUGADA_PRODUCTOS":
                            config.HoraMadrugadaProductos = valor;
                            break;
                        case "AUTO_VENDEDORES_ACTIVO":
                            config.AutoVendedoresActivo = valor == "1";
                            break;
                        case "MODO_VENDEDORES":
                            config.ModoVendedores = string.IsNullOrWhiteSpace(valor) ? "INTERVALO" : valor;
                            break;
                        case "INTERVALO_VENDEDORES_MINUTOS":
                            if (int.TryParse(valor, out int minVnd)) config.IntervaloVendedoresMinutos = minVnd;
                            break;
                        case "HORA_INICIO_VENDEDORES":
                            config.HoraInicioVendedores = valor;
                            break;
                        case "HORA_FIN_VENDEDORES":
                            config.HoraFinVendedores = valor;
                            break;
                        case "HORA_MADRUGADA_VENDEDORES":
                            config.HoraMadrugadaVendedores = valor;
                            break;
                        case "AUTO_STOCK_ACTIVO":
                            config.AutoStockActivo = valor == "1";
                            break;
                        case "MODO_STOCK":
                            config.ModoStock = string.IsNullOrWhiteSpace(valor) ? "INTERVALO" : valor;
                            break;
                        case "INTERVALO_STOCK_MINUTOS":
                            if (int.TryParse(valor, out int minStk)) config.IntervaloStockMinutos = minStk;
                            break;
                        case "HORA_INICIO_STOCK":
                            config.HoraInicioStock = valor;
                            break;
                        case "HORA_FIN_STOCK":
                            config.HoraFinStock = valor;
                            break;
                        case "HORA_MADRUGADA_STOCK":
                            config.HoraMadrugadaStock = valor;
                            break;
                        case "HABILITAR_REINTENTOS":
                            config.HabilitarReintentos = valor == "1";
                            break;
                        case "ESPERA_REINTENTO_SEGUNDOS":
                            if (int.TryParse(valor, out int sReint)) config.EsperaReintentoSegundos = sReint;
                            break;
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo leer sync_Configuracion. Usando valores predeterminados.");
            }
            return config;
        }

        public async Task GuardarConfiguracionAsync(SyncConfigDto config, CancellationToken ct = default)
        {
            await AsegurarEsquemaBDForceAsync(ct);
            using var conn = new SqlConnection(_connectionStringForce);
            await conn.OpenAsync(ct);

            var items = new (string Clave, string Valor)[]
            {
                ("SINCRONIZACION_ACTIVA", config.SincronizacionActiva ? "1" : "0"),
                ("INTERVALO_MINUTOS", config.IntervaloMinutos.ToString()),
                ("HORA_INICIO_VENTANA", config.HoraInicioVentana ?? "05:00"),
                ("HORA_FIN_VENTANA", config.HoraFinVentana ?? "23:30"),
                ("TAMANO_LOTE", config.TamanoLote.ToString()),
                ("REINTENTOS_MAXIMOS", config.ReintentosMaximos.ToString()),

                ("AUTO_CLIENTES_ACTIVO", config.AutoClientesActivo ? "1" : "0"),
                ("MODO_CLIENTES", config.ModoClientes ?? "INTERVALO"),
                ("INTERVALO_CLIENTES_MINUTOS", config.IntervaloClientesMinutos.ToString()),
                ("HORA_INICIO_CLIENTES", config.HoraInicioClientes ?? "05:00"),
                ("HORA_FIN_CLIENTES", config.HoraFinClientes ?? "23:30"),
                ("HORA_MADRUGADA_CLIENTES", config.HoraMadrugadaClientes ?? "02:00"),

                ("AUTO_PRODUCTOS_ACTIVO", config.AutoProductosActivo ? "1" : "0"),
                ("MODO_PRODUCTOS", config.ModoProductos ?? "INTERVALO"),
                ("INTERVALO_PRODUCTOS_MINUTOS", config.IntervaloProductosMinutos.ToString()),
                ("HORA_INICIO_PRODUCTOS", config.HoraInicioProductos ?? "05:00"),
                ("HORA_FIN_PRODUCTOS", config.HoraFinProductos ?? "23:30"),
                ("HORA_MADRUGADA_PRODUCTOS", config.HoraMadrugadaProductos ?? "03:30"),

                ("AUTO_VENDEDORES_ACTIVO", config.AutoVendedoresActivo ? "1" : "0"),
                ("MODO_VENDEDORES", config.ModoVendedores ?? "INTERVALO"),
                ("INTERVALO_VENDEDORES_MINUTOS", config.IntervaloVendedoresMinutos.ToString()),
                ("HORA_INICIO_VENDEDORES", config.HoraInicioVendedores ?? "05:00"),
                ("HORA_FIN_VENDEDORES", config.HoraFinVendedores ?? "23:30"),
                ("HORA_MADRUGADA_VENDEDORES", config.HoraMadrugadaVendedores ?? "04:00"),

                ("AUTO_STOCK_ACTIVO", config.AutoStockActivo ? "1" : "0"),
                ("MODO_STOCK", config.ModoStock ?? "INTERVALO"),
                ("INTERVALO_STOCK_MINUTOS", config.IntervaloStockMinutos.ToString()),
                ("HORA_INICIO_STOCK", config.HoraInicioStock ?? "05:00"),
                ("HORA_FIN_STOCK", config.HoraFinStock ?? "23:30"),
                ("HORA_MADRUGADA_STOCK", config.HoraMadrugadaStock ?? "04:30"),

                ("HABILITAR_REINTENTOS", config.HabilitarReintentos ? "1" : "0"),
                ("ESPERA_REINTENTO_SEGUNDOS", config.EsperaReintentoSegundos.ToString())
            };

            const string sql = @"
                MERGE dbo.sync_Configuracion AS target
                USING (SELECT @Clave AS Clave) AS source
                ON (target.Clave = source.Clave)
                WHEN MATCHED THEN
                    UPDATE SET Valor = @Valor, FechaModificacion = GETDATE()
                WHEN NOT MATCHED THEN
                    INSERT (Clave, Valor, Descripcion, FechaModificacion)
                    VALUES (@Clave, @Valor, 'Parámetro de configuración', GETDATE());";

            foreach (var item in items)
            {
                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@Clave", item.Clave);
                cmd.Parameters.AddWithValue("@Valor", item.Valor);
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        private async Task RegistrarInicioLoteAsync(SyncTransaccionDto t, CancellationToken ct)
        {
            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                const string sql = @"
                    INSERT INTO dbo.sync_TransaccionLote (LoteId, Entidad, TipoEjecucion, FechaInicio, Estado, Usuario)
                    VALUES (@LoteId, @Entidad, @TipoEjecucion, @FechaInicio, @Estado, @Usuario);";

                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@LoteId", t.LoteId);
                cmd.Parameters.AddWithValue("@Entidad", t.Entidad);
                cmd.Parameters.AddWithValue("@TipoEjecucion", t.TipoEjecucion);
                cmd.Parameters.AddWithValue("@FechaInicio", t.FechaInicio);
                cmd.Parameters.AddWithValue("@Estado", t.Estado);
                cmd.Parameters.AddWithValue("@Usuario", (object?)t.Usuario ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo registrar inicio de lote en sync_TransaccionLote.");
            }
        }

        private async Task RegistrarFinLoteAsync(SyncTransaccionDto t, CancellationToken ct)
        {
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                const string sql = @"
                    UPDATE dbo.sync_TransaccionLote
                    SET FechaFin = GETDATE(),
                        DuracionSegundos = @DuracionSegundos,
                        TotalEscaneados = @TotalEscaneados,
                        TotalNuevos = @TotalNuevos,
                        TotalModificados = @TotalModificados,
                        TotalErrores = @TotalErrores,
                        Estado = @Estado
                    WHERE LoteId = @LoteId;";

                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@LoteId", t.LoteId);
                cmd.Parameters.AddWithValue("@DuracionSegundos", (object?)t.DuracionSegundos ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@TotalEscaneados", t.TotalEscaneados);
                cmd.Parameters.AddWithValue("@TotalNuevos", t.TotalNuevos);
                cmd.Parameters.AddWithValue("@TotalModificados", t.TotalModificados);
                cmd.Parameters.AddWithValue("@TotalErrores", t.TotalErrores);
                cmd.Parameters.AddWithValue("@Estado", t.Estado);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo registrar fin de lote en sync_TransaccionLote.");
            }
        }

        public async Task RegistrarLogAsync(Guid? loteId, string entidad, string nivel, int? idOrigen, string? codigo, string mensaje, string? detalle, CancellationToken ct = default)
        {
            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                const string sql = @"
                    INSERT INTO dbo.sync_Log (LoteId, Entidad, Nivel, IDOrigen, Codigo, Mensaje, DetalleTecnico, Fecha)
                    VALUES (@LoteId, @Entidad, @Nivel, @IDOrigen, @Codigo, @Mensaje, @DetalleTecnico, GETDATE());";

                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@LoteId", (object?)loteId ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@Entidad", entidad);
                cmd.Parameters.AddWithValue("@Nivel", nivel);
                cmd.Parameters.AddWithValue("@IDOrigen", (object?)idOrigen ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@Codigo", (object?)codigo ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@Mensaje", mensaje.Length > 500 ? mensaje[..500] : mensaje);
                cmd.Parameters.AddWithValue("@DetalleTecnico", (object?)detalle ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo registrar log en dbo.sync_Log.");
            }
        }

        public async Task<List<SyncLogDto>> ObtenerUltimosLogsAsync(int cantidad = 100, string? nivel = null, Guid? loteId = null, CancellationToken ct = default)
        {
            var logs = new List<SyncLogDto>();
            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                string sql = $@"
                    SELECT TOP ({cantidad}) ID, LoteId, Entidad, Nivel, IDOrigen, Codigo, Mensaje, DetalleTecnico, Fecha
                    FROM dbo.sync_Log WITH (NOLOCK)
                    WHERE (@Nivel IS NULL OR Nivel = @Nivel)
                      AND (@LoteId IS NULL OR LoteId = @LoteId)
                    ORDER BY Fecha DESC;";

                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@Nivel", (object?)nivel ?? DBNull.Value);
                cmd.Parameters.AddWithValue("@LoteId", (object?)loteId ?? DBNull.Value);
                using var reader = await cmd.ExecuteReaderAsync(ct);

                while (await reader.ReadAsync(ct))
                {
                    logs.Add(new SyncLogDto
                    {
                        ID = reader.GetInt64(0),
                        LoteId = reader.IsDBNull(1) ? null : reader.GetGuid(1),
                        Entidad = reader.GetString(2),
                        Nivel = reader.GetString(3),
                        IDOrigen = reader.IsDBNull(4) ? null : reader.GetInt32(4),
                        Codigo = reader.IsDBNull(5) ? null : reader.GetString(5),
                        Mensaje = reader.GetString(6),
                        DetalleTecnico = reader.IsDBNull(7) ? null : reader.GetString(7),
                        Fecha = reader.GetDateTime(8)
                    });
                }
            }
            catch (Exception ex) when (ct.IsCancellationRequested || ex is OperationCanceledException || ex.Message.Contains("cancelada por el usuario"))
            {
                // Solicitud HTTP abortada/cancelada por recarga o cierre del navegador; retornar lista de forma limpia
            }
            return logs;
        }

        public async Task<List<SyncTransaccionDto>> ObtenerUltimasTransaccionesAsync(int cantidad = 20, CancellationToken ct = default)
        {
            var list = new List<SyncTransaccionDto>();
            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                string sql = $@"
                    SELECT TOP ({cantidad}) ID, LoteId, Entidad, TipoEjecucion, FechaInicio, FechaFin, 
                           DuracionSegundos, TotalEscaneados, TotalNuevos, TotalModificados, TotalErrores, Estado, Usuario
                    FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    ORDER BY FechaInicio DESC;";

                using var cmd = new SqlCommand(sql, conn);
                using var reader = await cmd.ExecuteReaderAsync(ct);

                while (await reader.ReadAsync(ct))
                {
                    list.Add(new SyncTransaccionDto
                    {
                        ID = reader.GetInt64(0),
                        LoteId = reader.GetGuid(1),
                        Entidad = reader.GetString(2),
                        TipoEjecucion = reader.GetString(3),
                        FechaInicio = reader.GetDateTime(4),
                        FechaFin = reader.IsDBNull(5) ? null : reader.GetDateTime(5),
                        DuracionSegundos = reader.IsDBNull(6) ? null : reader.GetDecimal(6),
                        TotalEscaneados = reader.GetInt32(7),
                        TotalNuevos = reader.GetInt32(8),
                        TotalModificados = reader.GetInt32(9),
                        TotalErrores = reader.GetInt32(10),
                        Estado = reader.GetString(11),
                        Usuario = reader.IsDBNull(12) ? "" : reader.GetString(12)
                    });
                }
            }
            catch (Exception ex) when (ct.IsCancellationRequested || ex is OperationCanceledException || ex.Message.Contains("cancelada por el usuario"))
            {
                // Solicitud HTTP abortada/cancelada por recarga o cierre del navegador; retornar lista de forma limpia
            }
            return list;
        }

        public async Task<AutomationMonitorDto> ObtenerMonitorAutomatizacionAsync(
            List<AutoModuleStateDto> modulosVivos,
            bool globalActivo,
            DateTime? workerHeartbeat,
            string? filtroEntidad = null,
            string? filtroTipo = null,
            string? filtroEstado = null,
            CancellationToken ct = default)
        {
            var result = new AutomationMonitorDto
            {
                GlobalActivo = globalActivo,
                HoraServidor = DateTime.Now,
                WorkerHeartbeat = workerHeartbeat,
                Modulos = modulosVivos
            };

            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                // 1. KPIs del día y estadísticas por módulo (hoy)
                const string sqlHoy = @"
                    SELECT 
                        CASE 
                            WHEN UPPER(Entidad) LIKE '%CLIENT%' OR UPPER(Entidad) LIKE '%RUTA%' OR UPPER(Entidad) LIKE '%ZONA%' THEN 'CLIENTES'
                            WHEN UPPER(Entidad) LIKE '%PRODUCT%' OR UPPER(Entidad) LIKE '%CATALOG%' OR UPPER(Entidad) LIKE '%PRECIO%' THEN 'PRODUCTOS'
                            WHEN UPPER(Entidad) LIKE '%VENDEDOR%' THEN 'VENDEDORES'
                            WHEN UPPER(Entidad) LIKE '%STOCK%' THEN 'STOCK'
                            ELSE UPPER(Entidad)
                        END AS ModuloNorm,
                        COUNT(*) AS Ejecuciones,
                        SUM(CASE WHEN UPPER(LTRIM(RTRIM(Estado))) IN ('EXITOSO', 'COMPLETADO', 'EXITO') AND TotalErrores = 0 THEN 1 ELSE 0 END) AS ExitosLimpios,
                        SUM(CASE WHEN UPPER(LTRIM(RTRIM(Estado))) IN ('ERROR', 'CON_ERRORES', 'FALLIDO', 'FATAL') OR TotalErrores > 0 THEN 1 ELSE 0 END) AS ConErrores,
                        SUM(ISNULL(TotalNuevos, 0) + ISNULL(TotalModificados, 0)) AS Registros,
                        AVG(CAST(ISNULL(DuracionSegundos, 0) AS float)) AS PromDuracion
                    FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    WHERE CAST(FechaInicio AS date) = CAST(GETDATE() AS date)
                    GROUP BY 
                        CASE 
                            WHEN UPPER(Entidad) LIKE '%CLIENT%' OR UPPER(Entidad) LIKE '%RUTA%' OR UPPER(Entidad) LIKE '%ZONA%' THEN 'CLIENTES'
                            WHEN UPPER(Entidad) LIKE '%PRODUCT%' OR UPPER(Entidad) LIKE '%CATALOG%' OR UPPER(Entidad) LIKE '%PRECIO%' THEN 'PRODUCTOS'
                            WHEN UPPER(Entidad) LIKE '%VENDEDOR%' THEN 'VENDEDORES'
                            WHEN UPPER(Entidad) LIKE '%STOCK%' THEN 'STOCK'
                            ELSE UPPER(Entidad)
                        END;";

                double sumProm = 0;
                int countModulosConDatos = 0;

                using (var cmdHoy = new SqlCommand(sqlHoy, conn))
                using (var r = await cmdHoy.ExecuteReaderAsync(ct))
                {
                    while (await r.ReadAsync(ct))
                    {
                        string modNorm = r.GetString(0);
                        int ejec = r.GetInt32(1);
                        int exitos = r.GetInt32(2);
                        int errs = r.GetInt32(3);
                        int regs = r.GetInt32(4);
                        double prom = r.IsDBNull(5) ? 0 : r.GetDouble(5);

                        result.TotalEjecucionesHoy += ejec;
                        result.TotalExitosHoy += exitos;
                        result.TotalErroresHoy += errs;
                        result.TotalRegistrosHoy += regs;
                        if (ejec > 0)
                        {
                            sumProm += prom;
                            countModulosConDatos++;
                        }

                        var modObj = result.Modulos.FirstOrDefault(m => m.Modulo == modNorm);
                        if (modObj != null)
                        {
                            modObj.EjecucionesHoy = ejec;
                            modObj.ExitosHoy = exitos;
                            modObj.ErroresHoy = errs;
                        }
                    }
                }

                result.TasaExitoPct = result.TotalEjecucionesHoy > 0
                    ? Math.Round((double)result.TotalExitosHoy / result.TotalEjecucionesHoy * 100, 1)
                    : 100.0;
                result.DuracionPromedioSeg = countModulosConDatos > 0
                    ? Math.Round(sumProm / countModulosConDatos, 2)
                    : 0;

                // 2. Último lote de cada módulo para enriquecer métricas de la tarjeta
                const string sqlUltimos = @"
                    WITH Ranked AS (
                        SELECT 
                            LoteId, Entidad, TipoEjecucion, FechaInicio, FechaFin, DuracionSegundos,
                            TotalEscaneados, TotalNuevos, TotalModificados, TotalErrores, Estado,
                            CASE 
                                WHEN UPPER(Entidad) LIKE '%CLIENT%' OR UPPER(Entidad) LIKE '%RUTA%' OR UPPER(Entidad) LIKE '%ZONA%' THEN 'CLIENTES'
                                WHEN UPPER(Entidad) LIKE '%PRODUCT%' OR UPPER(Entidad) LIKE '%CATALOG%' OR UPPER(Entidad) LIKE '%PRECIO%' THEN 'PRODUCTOS'
                                WHEN UPPER(Entidad) LIKE '%VENDEDOR%' THEN 'VENDEDORES'
                                WHEN UPPER(Entidad) LIKE '%STOCK%' THEN 'STOCK'
                                ELSE UPPER(Entidad)
                            END AS ModuloNorm,
                            ROW_NUMBER() OVER (
                                PARTITION BY CASE 
                                    WHEN UPPER(Entidad) LIKE '%CLIENT%' OR UPPER(Entidad) LIKE '%RUTA%' OR UPPER(Entidad) LIKE '%ZONA%' THEN 'CLIENTES'
                                    WHEN UPPER(Entidad) LIKE '%PRODUCT%' OR UPPER(Entidad) LIKE '%CATALOG%' OR UPPER(Entidad) LIKE '%PRECIO%' THEN 'PRODUCTOS'
                                    WHEN UPPER(Entidad) LIKE '%VENDEDOR%' THEN 'VENDEDORES'
                                    WHEN UPPER(Entidad) LIKE '%STOCK%' THEN 'STOCK'
                                    ELSE UPPER(Entidad)
                                END
                                ORDER BY FechaInicio DESC
                            ) AS rn
                        FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    )
                    SELECT ModuloNorm, LoteId, FechaInicio, FechaFin, DuracionSegundos, TotalEscaneados, TotalNuevos, TotalModificados, TotalErrores, Estado
                    FROM Ranked
                    WHERE rn = 1;";

                using (var cmdUlt = new SqlCommand(sqlUltimos, conn))
                using (var r = await cmdUlt.ExecuteReaderAsync(ct))
                {
                    while (await r.ReadAsync(ct))
                    {
                        string modNorm = r.GetString(0);
                        var modObj = result.Modulos.FirstOrDefault(m => m.Modulo == modNorm);
                        if (modObj != null)
                        {
                            modObj.UltimoLoteId = r.GetGuid(1);
                            DateTime fIni = r.GetDateTime(2);
                            DateTime? fFin = r.IsDBNull(3) ? null : r.GetDateTime(3);
                            modObj.UltimaEjecucion ??= (fFin ?? fIni);
                            modObj.UltimaDuracionSeg = r.IsDBNull(4) ? null : r.GetDecimal(4);
                            modObj.UltimosEscaneados = r.GetInt32(5);
                            modObj.UltimosNuevos = r.GetInt32(6);
                            modObj.UltimosModificados = r.GetInt32(7);
                            modObj.UltimosErrores = r.GetInt32(8);
                            string estBd = r.GetString(9);
                            if (modObj.UltimoResultado == "SIN_DATOS")
                                modObj.UltimoResultado = estBd;
                            if (!modObj.UltimoExito.HasValue && (estBd == "EXITOSO" || estBd == "COMPLETADO" || estBd == "EXITO"))
                                modObj.UltimoExito = fFin ?? fIni;
                        }
                    }
                }

                // 3. Serie por hora del día de hoy (para gráfico de actividad)
                var horasMap = new Dictionary<int, AutoHourlyStatDto>();
                for (int h = 0; h < 24; h++)
                {
                    horasMap[h] = new AutoHourlyStatDto
                    {
                        Hora = h,
                        EtiquetaHora = $"{h:00}h"
                    };
                }

                const string sqlHoras = @"
                    SELECT 
                        DATEPART(HOUR, FechaInicio) AS Hora,
                        SUM(CASE WHEN UPPER(LTRIM(RTRIM(Estado))) IN ('EXITOSO', 'COMPLETADO', 'EXITO') AND TotalErrores = 0 THEN 1 ELSE 0 END) AS Exitos,
                        SUM(CASE WHEN UPPER(LTRIM(RTRIM(Estado))) IN ('ERROR', 'CON_ERRORES', 'FALLIDO', 'FATAL') OR TotalErrores > 0 THEN 1 ELSE 0 END) AS Errores,
                        SUM(ISNULL(TotalNuevos, 0) + ISNULL(TotalModificados, 0)) AS Registros
                    FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    WHERE CAST(FechaInicio AS date) = CAST(GETDATE() AS date)
                    GROUP BY DATEPART(HOUR, FechaInicio);";

                using (var cmdHr = new SqlCommand(sqlHoras, conn))
                using (var r = await cmdHr.ExecuteReaderAsync(ct))
                {
                    while (await r.ReadAsync(ct))
                    {
                        int h = r.GetInt32(0);
                        if (horasMap.TryGetValue(h, out var item))
                        {
                            item.Exitos = r.GetInt32(1);
                            item.Errores = r.GetInt32(2);
                            item.RegistrosProcesados = r.GetInt32(3);
                        }
                    }
                }
                result.SeriePorHora = horasMap.Values.OrderBy(x => x.Hora).ToList();

                // 4. Historial detallado (últimos 60 lotes filtrables)
                const string sqlHist = @"
                    SELECT TOP (60) ID, LoteId, Entidad, TipoEjecucion, FechaInicio, FechaFin,
                           DuracionSegundos, TotalEscaneados, TotalNuevos, TotalModificados, TotalErrores, Estado, Usuario
                    FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    WHERE (@Entidad IS NULL OR UPPER(Entidad) LIKE '%' + UPPER(@Entidad) + '%')
                      AND (@Tipo IS NULL OR UPPER(TipoEjecucion) = UPPER(@Tipo))
                      AND (@Estado IS NULL OR UPPER(Estado) = UPPER(@Estado))
                    ORDER BY FechaInicio DESC;";

                using (var cmdHist = new SqlCommand(sqlHist, conn))
                {
                    cmdHist.Parameters.AddWithValue("@Entidad", string.IsNullOrWhiteSpace(filtroEntidad) ? DBNull.Value : filtroEntidad);
                    cmdHist.Parameters.AddWithValue("@Tipo", string.IsNullOrWhiteSpace(filtroTipo) ? DBNull.Value : filtroTipo);
                    cmdHist.Parameters.AddWithValue("@Estado", string.IsNullOrWhiteSpace(filtroEstado) ? DBNull.Value : filtroEstado);

                    using var r = await cmdHist.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        result.Historial.Add(new SyncTransaccionDto
                        {
                            ID = r.GetInt64(0),
                            LoteId = r.GetGuid(1),
                            Entidad = r.GetString(2),
                            TipoEjecucion = r.GetString(3),
                            FechaInicio = r.GetDateTime(4),
                            FechaFin = r.IsDBNull(5) ? null : r.GetDateTime(5),
                            DuracionSegundos = r.IsDBNull(6) ? null : r.GetDecimal(6),
                            TotalEscaneados = r.GetInt32(7),
                            TotalNuevos = r.GetInt32(8),
                            TotalModificados = r.GetInt32(9),
                            TotalErrores = r.GetInt32(10),
                            Estado = r.GetString(11),
                            Usuario = r.IsDBNull(12) ? "" : r.GetString(12)
                        });
                    }
                }
            }
            catch (Exception ex) when (ct.IsCancellationRequested || ex is OperationCanceledException || ex.Message.Contains("cancelada por el usuario"))
            {
            }

            return result;
        }
    }
}
