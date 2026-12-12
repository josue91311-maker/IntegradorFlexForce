using System;
using System.Collections.Generic;
using System.Data;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using IntegradorFlexForce.Models;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;

namespace IntegradorFlexForce.Services
{
    public class SyncStockEngine
    {
        private readonly string _connectionStringForce;
        private readonly string _connectionStringAntiguo;
        private readonly string _sourceDbName;
        private readonly ILogger<SyncStockEngine> _logger;
        private static readonly SemaphoreSlim _syncLock = new(1, 1);
        private static CancellationTokenSource? _activeCts;
        private static readonly object _ctsLock = new();

        private readonly SyncStatusDto _currentStatus = new();
        private SyncPreviewDto? _lastPreview;

        public SyncStockEngine(IConfiguration config, ILogger<SyncStockEngine> logger)
        {
            _connectionStringForce = config.GetConnectionString("ForceGVD") ?? "";
            _connectionStringAntiguo = config.GetConnectionString("ERPAntiguo") ?? "";
            var rawSrc = string.IsNullOrWhiteSpace(_connectionStringAntiguo)
                ? "digalimenta41"
                : new SqlConnectionStringBuilder(_connectionStringAntiguo).InitialCatalog;
            _sourceDbName = string.IsNullOrWhiteSpace(rawSrc) ? "digalimenta41" : rawSrc.Trim().Replace("[", "").Replace("]", "");
            _logger = logger;

            _ = Task.Run(PrecargarUltimoEstadoAsync);
        }

        public SyncStatusDto GetCurrentStatus() => _currentStatus;
        public SyncPreviewDto? GetLastPreview() => _lastPreview;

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
                _currentStatus.FaseDetalle = "Deteniendo proceso de Stock por solicitud del usuario...";
                return true;
            }
        }

        private async Task RegistrarLogStockAsync(Guid loteId, string nivel, string mensaje, string? detalle)
        {
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(CancellationToken.None);
                const string sql = @"
                    INSERT INTO dbo.sync_Log (LoteId, Entidad, Nivel, Mensaje, DetalleTecnico, FechaRegistro)
                    VALUES (@LoteId, 'STOCK', @Nivel, @Mensaje, @Detalle, GETDATE());";
                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@LoteId", loteId);
                cmd.Parameters.AddWithValue("@Nivel", nivel);
                cmd.Parameters.AddWithValue("@Mensaje", mensaje);
                cmd.Parameters.AddWithValue("@Detalle", (object?)detalle ?? DBNull.Value);
                await cmd.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch (Exception exLog)
            {
                _logger.LogWarning(exLog, "No se pudo registrar log de Stock en sync_Log.");
            }
        }

        private async Task PrecargarUltimoEstadoAsync()
        {
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync();

                const string sql = @"
                    IF OBJECT_ID('dbo.sync_TransaccionLote', 'U') IS NOT NULL
                    SELECT TOP 1 FechaInicio, DuracionSegundos, TotalEscaneados, TotalNuevos, TotalModificados, TotalErrores, Estado
                    FROM dbo.sync_TransaccionLote WITH (NOLOCK)
                    WHERE Entidad = 'STOCK'
                    ORDER BY ID DESC;";

                using var cmd = new SqlCommand(sql, conn);
                using var r = await cmd.ExecuteReaderAsync();
                if (await r.ReadAsync())
                {
                    _currentStatus.UltimaEjecucion = r.GetDateTime(0);
                    _currentStatus.UltimaDuracionSegundos = r.IsDBNull(1) ? 0 : Convert.ToDouble(r.GetDecimal(1));
                    _currentStatus.UltimoLoteProcesados = (r.IsDBNull(3) ? 0 : r.GetInt32(3)) + (r.IsDBNull(4) ? 0 : r.GetInt32(4));
                    _currentStatus.UltimoLoteErrores = r.IsDBNull(5) ? 0 : r.GetInt32(5);
                    _currentStatus.EstadoActual = (r.GetString(6) == "COMPLETADO" || r.GetString(6) == "EXITOSO") ? "COMPLETADO" : (r.GetString(6) == "FALLIDO" ? "ERROR" : "EN_ESPERA");
                    _currentStatus.FaseDetalle = $"Última ejecución: {_currentStatus.UltimoLoteProcesados} actualizados ({_currentStatus.UltimoLoteErrores} errores).";
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo precargar último estado del módulo de Stock.");
            }
        }

        private bool _esquemaVerificado = false;
        public async Task AsegurarEsquemaBDForceAsync(CancellationToken ct)
        {
            if (_esquemaVerificado) return;
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                string fileName = "12_SP_Sincronizar_Stock_Force.sql";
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
                    // Eliminar USE [...] tanto en CRLF como LF para mantener siempre la BD destino configurada
                    sqlContent = Regex.Replace(sqlContent, @"^\s*USE\s+[^\r\n]*", "", RegexOptions.Multiline | RegexOptions.IgnoreCase);
                    // Protección: nunca crear SPs con suplantación (evita error 15517 si el owner 'dbo' de la BD está huérfano)
                    sqlContent = Regex.Replace(sqlContent, @"WITH\s+EXECUTE\s+AS\s+OWNER", "", RegexOptions.IgnoreCase);
                    // Calificar explícitamente la BD fuente en OPENQUERY(SVBD7524, ...) para no caer en el catálogo por defecto del login remoto
                    sqlContent = Regex.Replace(sqlContent, @"\bFROM\s+ProductoAlmacen\b", $"FROM [{_sourceDbName}].dbo.ProductoAlmacen", RegexOptions.IgnoreCase);

                    var bloques = Regex.Split(sqlContent, @"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase);
                    foreach (var bloque in bloques)
                    {
                        var b = bloque.Trim();
                        if (string.IsNullOrWhiteSpace(b) || b.StartsWith("USE ", StringComparison.OrdinalIgnoreCase))
                            continue;
                        using var cmdSp = new SqlCommand(b, conn) { CommandTimeout = 60 };
                        await cmdSp.ExecuteNonQueryAsync(ct);
                    }
                }

                _esquemaVerificado = true;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "AsegurarEsquemaBDForceAsync (Stock): No se pudo aplicar 12_SP_Sincronizar_Stock_Force.sql: {Msg}", ex.Message);
            }
        }

        // =========================================================================
        // 0. SINCRONIZAR ALMACENES Y SUCURSALES SECUNDARIOS (ERP -> FORCE inv_Almacen)
        //    100% SOLO LECTURA (NOLOCK) EN 192.168.2.16 | ESCRIBE SOLO EN FORCE (192.168.2.93)
        // =========================================================================
        public async Task SincronizarAlmacenesSecundariosAsync(CancellationToken ct = default)
        {
            if (string.IsNullOrWhiteSpace(_connectionStringAntiguo) || string.IsNullOrWhiteSpace(_connectionStringForce))
                return;

            try
            {
                using var connAntiguo = new SqlConnection(_connectionStringAntiguo);
                using var connForce = new SqlConnection(_connectionStringForce);
                await Task.WhenAll(connAntiguo.OpenAsync(ct), connForce.OpenAsync(ct));

                // 1. Asegurar Sucursales referenciadas en dbo.cat_Sucursal
                var sucsErp = new List<(int Pkid, string Codigo, string Nombre, bool Activo)>();
                const string sqlSucErp = @"
                    IF OBJECT_ID('dbo.Sucursal', 'U') IS NOT NULL
                        SELECT PKID, LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Nombre, ''))), CAST(ISNULL(Activo, 1) AS bit)
                        FROM dbo.Sucursal WITH (NOLOCK)
                        WHERE PKID > 0;";
                using (var cmdS = new SqlCommand(sqlSucErp, connAntiguo) { CommandTimeout = 60 })
                using (var rs = await cmdS.ExecuteReaderAsync(ct))
                {
                    while (await rs.ReadAsync(ct))
                        sucsErp.Add((rs.GetInt32(0), rs.GetString(1), rs.GetString(2), rs.GetBoolean(3)));
                }

                var sucForcePorExtra = new Dictionary<int, int>();
                var sucForcePorCod = new Dictionary<string, (int Id, int? Extra)>(StringComparer.OrdinalIgnoreCase);

                using (var cmdSf = new SqlCommand("SELECT ID, LTRIM(RTRIM(ISNULL(Codigo, ''))), IDExtra FROM dbo.cat_Sucursal WITH (NOLOCK);", connForce))
                using (var rsf = await cmdSf.ExecuteReaderAsync(ct))
                {
                    while (await rsf.ReadAsync(ct))
                    {
                        int id = rsf.GetInt32(0);
                        string cod = rsf.GetString(1);
                        int? ex = rsf.IsDBNull(2) ? null : rsf.GetInt32(2);
                        if (ex.HasValue) sucForcePorExtra[ex.Value] = id;
                        if (!string.IsNullOrEmpty(cod)) sucForcePorCod[cod] = (id, ex);
                    }
                }

                foreach (var s in sucsErp)
                {
                    if (sucForcePorExtra.ContainsKey(s.Pkid)) continue;

                    string descS = string.IsNullOrWhiteSpace(s.Nombre) ? $"SUCURSAL {s.Pkid}" : s.Nombre;
                    if (!string.IsNullOrEmpty(s.Codigo) && sucForcePorCod.TryGetValue(s.Codigo, out var byCod) && !byCod.Extra.HasValue)
                    {
                        using var cmdUpS = new SqlCommand("UPDATE dbo.cat_Sucursal SET IDExtra = @Ex, Descripcion = @D, Estado = @E, FechaModificacion = GETDATE() WHERE ID = @Id;", connForce);
                        cmdUpS.Parameters.AddWithValue("@Ex", s.Pkid);
                        cmdUpS.Parameters.AddWithValue("@D", descS);
                        cmdUpS.Parameters.AddWithValue("@E", s.Activo);
                        cmdUpS.Parameters.AddWithValue("@Id", byCod.Id);
                        await cmdUpS.ExecuteNonQueryAsync(ct);
                        sucForcePorExtra[s.Pkid] = byCod.Id;
                        sucForcePorCod[s.Codigo] = (byCod.Id, s.Pkid);
                    }
                    else
                    {
                        string codIns = (!string.IsNullOrEmpty(s.Codigo) && !sucForcePorCod.ContainsKey(s.Codigo))
                            ? s.Codigo
                            : $"{s.Codigo}_{s.Pkid}";
                        using var cmdInS = new SqlCommand(@"
                            INSERT INTO dbo.cat_Sucursal (Codigo, Descripcion, Estado, FechaCreacion, FechaModificacion, IDExtra)
                            OUTPUT INSERTED.ID
                            VALUES (@C, @D, @E, GETDATE(), GETDATE(), @Ex);", connForce);
                        cmdInS.Parameters.AddWithValue("@C", codIns.Length > 50 ? codIns[..50] : codIns);
                        cmdInS.Parameters.AddWithValue("@D", descS.Length > 255 ? descS[..255] : descS);
                        cmdInS.Parameters.AddWithValue("@E", s.Activo);
                        cmdInS.Parameters.AddWithValue("@Ex", s.Pkid);
                        int newId = Convert.ToInt32(await cmdInS.ExecuteScalarAsync(ct));
                        sucForcePorExtra[s.Pkid] = newId;
                        sucForcePorCod[codIns] = (newId, s.Pkid);
                    }
                }

                int fallbackSucursalId = sucForcePorExtra.Values.FirstOrDefault();
                if (fallbackSucursalId == 0 && sucForcePorCod.Count > 0)
                    fallbackSucursalId = sucForcePorCod.Values.First().Id;

                // 2. Sincronizar dbo.Almacen (ERP) -> dbo.inv_Almacen (Force) con mismo Código y Nombre real
                var almsErp = new List<(int Pkid, int IdSucErp, bool EsTransito, string Codigo, string Nombre, string Direccion, bool Activo, bool RecDist, bool RecCent, bool Importacion, bool SugCompra, bool GestCosto)>();
                const string sqlAlmErp = @"
                    IF OBJECT_ID('dbo.Almacen', 'U') IS NOT NULL
                        SELECT PKID, ISNULL(IDSucursal, 0), CAST(ISNULL(EsTransito, 0) AS bit),
                               LTRIM(RTRIM(ISNULL(Codigo, ''))), LTRIM(RTRIM(ISNULL(Nombre, ''))),
                               LTRIM(RTRIM(ISNULL(Direccion, ''))), CAST(ISNULL(Activo, 1) AS bit),
                               CAST(ISNULL(RecepcionDistribuida, 0) AS bit),
                               CAST(ISNULL(RecepcionCentralizada, 0) AS bit),
                               CAST(ISNULL(Importacion, 0) AS bit),
                               CAST(ISNULL(SugerenciaCompra, 0) AS bit),
                               CAST(ISNULL(GestionaCostoPromedio, 1) AS bit)
                        FROM dbo.Almacen WITH (NOLOCK)
                        WHERE PKID > 0;";
                using (var cmdA = new SqlCommand(sqlAlmErp, connAntiguo) { CommandTimeout = 60 })
                using (var ra = await cmdA.ExecuteReaderAsync(ct))
                {
                    while (await ra.ReadAsync(ct))
                    {
                        almsErp.Add((
                            ra.GetInt32(0), ra.GetInt32(1), ra.GetBoolean(2),
                            ra.GetString(3), ra.GetString(4), ra.GetString(5), ra.GetBoolean(6),
                            ra.GetBoolean(7), ra.GetBoolean(8), ra.GetBoolean(9), ra.GetBoolean(10), ra.GetBoolean(11)
                        ));
                    }
                }

                if (almsErp.Count == 0) return;

                var colsAlmForce = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                using (var cmdCols = new SqlCommand("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = 'inv_Almacen';", connForce))
                using (var rc = await cmdCols.ExecuteReaderAsync(ct))
                {
                    while (await rc.ReadAsync(ct))
                        colsAlmForce.Add(rc.GetString(0));
                }

                if (!colsAlmForce.Contains("Nombre") || !colsAlmForce.Contains("IDExtra"))
                    return;

                bool hasCodigo = colsAlmForce.Contains("Codigo");
                bool hasIdSuc = colsAlmForce.Contains("IDSucursal");
                bool hasDir = colsAlmForce.Contains("Direccion");
                bool hasTrans = colsAlmForce.Contains("EsTransito");
                bool hasEstado = colsAlmForce.Contains("Estado");
                bool hasElim = colsAlmForce.Contains("Eliminado");
                bool hasFecCre = colsAlmForce.Contains("FechaCreacion");
                bool hasFecMod = colsAlmForce.Contains("FechaModificacion");
                bool hasRecDist = colsAlmForce.Contains("RecepcionDistribuida");
                bool hasRecCent = colsAlmForce.Contains("RecepcionCentralizada");
                bool hasImport = colsAlmForce.Contains("Importacion");
                bool hasSugComp = colsAlmForce.Contains("SugerenciaCompra");
                bool hasGestCosto = colsAlmForce.Contains("GestionaCostoPromedio");

                var almForcePorExtra = new Dictionary<int, (int Id, string Nombre, bool Estado)>();
                var codigosAlmOcupados = new Dictionary<string, (int Id, int? Extra)>(StringComparer.OrdinalIgnoreCase);
                var nombresAlmSinExtra = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);

                string selAlm = $"SELECT ID, {(hasCodigo ? "LTRIM(RTRIM(ISNULL(Codigo, '')))" : "''")}, LTRIM(RTRIM(ISNULL(Nombre, ''))), {(hasEstado ? "CAST(ISNULL(Estado, 1) AS bit)" : "CAST(1 AS bit)")}, IDExtra FROM dbo.inv_Almacen WITH (NOLOCK);";
                using (var cmdAf = new SqlCommand(selAlm, connForce))
                using (var raf = await cmdAf.ExecuteReaderAsync(ct))
                {
                    while (await raf.ReadAsync(ct))
                    {
                        int id = raf.GetInt32(0);
                        string cod = raf.GetString(1);
                        string nom = raf.GetString(2);
                        bool est = raf.GetBoolean(3);
                        int? ex = raf.IsDBNull(4) ? null : raf.GetInt32(4);

                        if (ex.HasValue)
                            almForcePorExtra[ex.Value] = (id, nom, est);
                        else if (!string.IsNullOrEmpty(nom) && !nombresAlmSinExtra.ContainsKey(nom))
                            nombresAlmSinExtra[nom] = id;

                        if (!string.IsNullOrEmpty(cod))
                            codigosAlmOcupados[cod] = (id, ex);
                    }
                }

                foreach (var a in almsErp)
                {
                    string nomReal = string.IsNullOrWhiteSpace(a.Nombre) ? $"ALMACEN {a.Pkid}" : a.Nombre;
                    int idSucForce = sucForcePorExtra.TryGetValue(a.IdSucErp, out int sId) ? sId : fallbackSucursalId;

                    if (almForcePorExtra.TryGetValue(a.Pkid, out var exA))
                    {
                        if (!string.Equals(exA.Nombre, nomReal, StringComparison.Ordinal) || exA.Estado != a.Activo)
                        {
                            var sets = new List<string> { "Nombre = @N" };
                            if (hasEstado) sets.Add("Estado = @E");
                            if (hasDir) sets.Add("Direccion = @Dir");
                            if (hasTrans) sets.Add("EsTransito = @Tr");
                            if (hasIdSuc && idSucForce > 0) sets.Add("IDSucursal = @Suc");
                            if (hasFecMod) sets.Add("FechaModificacion = GETDATE()");

                            using var cmdUpA = new SqlCommand($"UPDATE dbo.inv_Almacen SET {string.Join(", ", sets)} WHERE ID = @Id;", connForce);
                            cmdUpA.Parameters.AddWithValue("@N", nomReal);
                            if (hasEstado) cmdUpA.Parameters.AddWithValue("@E", a.Activo);
                            if (hasDir) cmdUpA.Parameters.AddWithValue("@Dir", a.Direccion);
                            if (hasTrans) cmdUpA.Parameters.AddWithValue("@Tr", a.EsTransito);
                            if (hasIdSuc && idSucForce > 0) cmdUpA.Parameters.AddWithValue("@Suc", idSucForce);
                            cmdUpA.Parameters.AddWithValue("@Id", exA.Id);
                            await cmdUpA.ExecuteNonQueryAsync(ct);
                        }
                    }
                    else if (!string.IsNullOrEmpty(a.Codigo) && codigosAlmOcupados.TryGetValue(a.Codigo, out var byCodA) && !byCodA.Extra.HasValue)
                    {
                        var sets = new List<string> { "IDExtra = @Ex", "Nombre = @N" };
                        if (hasEstado) sets.Add("Estado = @E");
                        if (hasFecMod) sets.Add("FechaModificacion = GETDATE()");
                        using var cmdLnk = new SqlCommand($"UPDATE dbo.inv_Almacen SET {string.Join(", ", sets)} WHERE ID = @Id;", connForce);
                        cmdLnk.Parameters.AddWithValue("@Ex", a.Pkid);
                        cmdLnk.Parameters.AddWithValue("@N", nomReal);
                        if (hasEstado) cmdLnk.Parameters.AddWithValue("@E", a.Activo);
                        cmdLnk.Parameters.AddWithValue("@Id", byCodA.Id);
                        await cmdLnk.ExecuteNonQueryAsync(ct);
                        codigosAlmOcupados[a.Codigo] = (byCodA.Id, a.Pkid);
                        almForcePorExtra[a.Pkid] = (byCodA.Id, nomReal, a.Activo);
                    }
                    else if (nombresAlmSinExtra.TryGetValue(nomReal, out int idByName))
                    {
                        var sets = new List<string> { "IDExtra = @Ex" };
                        if (hasEstado) sets.Add("Estado = @E");
                        if (hasFecMod) sets.Add("FechaModificacion = GETDATE()");
                        using var cmdLnkN = new SqlCommand($"UPDATE dbo.inv_Almacen SET {string.Join(", ", sets)} WHERE ID = @Id;", connForce);
                        cmdLnkN.Parameters.AddWithValue("@Ex", a.Pkid);
                        if (hasEstado) cmdLnkN.Parameters.AddWithValue("@E", a.Activo);
                        cmdLnkN.Parameters.AddWithValue("@Id", idByName);
                        await cmdLnkN.ExecuteNonQueryAsync(ct);
                        nombresAlmSinExtra.Remove(nomReal);
                        almForcePorExtra[a.Pkid] = (idByName, nomReal, a.Activo);
                    }
                    else
                    {
                        // Si el código ya está ocupado por otro almacén (ej. dos almacenes con Codigo='0003' en VegaAllnes), sufijar PKID
                        string codAlmFinal = (!string.IsNullOrEmpty(a.Codigo) && !codigosAlmOcupados.ContainsKey(a.Codigo))
                            ? a.Codigo
                            : (string.IsNullOrEmpty(a.Codigo) ? $"ALM-{a.Pkid}" : $"{a.Codigo}-{a.Pkid}");

                        var cols = new List<string> { "Nombre", "IDExtra" };
                        var vals = new List<string> { "@N", "@Ex" };
                        if (hasCodigo) { cols.Add("Codigo"); vals.Add("@C"); }
                        if (hasIdSuc && idSucForce > 0) { cols.Add("IDSucursal"); vals.Add("@Suc"); }
                        if (hasDir) { cols.Add("Direccion"); vals.Add("@Dir"); }
                        if (hasTrans) { cols.Add("EsTransito"); vals.Add("@Tr"); }
                        if (hasRecDist) { cols.Add("RecepcionDistribuida"); vals.Add("@RD"); }
                        if (hasRecCent) { cols.Add("RecepcionCentralizada"); vals.Add("@RC"); }
                        if (hasImport) { cols.Add("Importacion"); vals.Add("@Imp"); }
                        if (hasSugComp) { cols.Add("SugerenciaCompra"); vals.Add("@SC"); }
                        if (hasGestCosto) { cols.Add("GestionaCostoPromedio"); vals.Add("@GC"); }
                        if (hasEstado) { cols.Add("Estado"); vals.Add("@E"); }
                        if (hasElim) { cols.Add("Eliminado"); vals.Add("0"); }
                        if (hasFecCre) { cols.Add("FechaCreacion"); vals.Add("GETDATE()"); }
                        if (hasFecMod) { cols.Add("FechaModificacion"); vals.Add("GETDATE()"); }

                        using var cmdInsA = new SqlCommand($"INSERT INTO dbo.inv_Almacen ({string.Join(", ", cols)}) VALUES ({string.Join(", ", vals)});", connForce);
                        cmdInsA.Parameters.AddWithValue("@N", nomReal.Length > 150 ? nomReal[..150] : nomReal);
                        cmdInsA.Parameters.AddWithValue("@Ex", a.Pkid);
                        if (hasCodigo) cmdInsA.Parameters.AddWithValue("@C", codAlmFinal.Length > 50 ? codAlmFinal[..50] : codAlmFinal);
                        if (hasIdSuc && idSucForce > 0) cmdInsA.Parameters.AddWithValue("@Suc", idSucForce);
                        if (hasDir) cmdInsA.Parameters.AddWithValue("@Dir", a.Direccion.Length > 250 ? a.Direccion[..250] : a.Direccion);
                        if (hasTrans) cmdInsA.Parameters.AddWithValue("@Tr", a.EsTransito);
                        if (hasRecDist) cmdInsA.Parameters.AddWithValue("@RD", a.RecDist);
                        if (hasRecCent) cmdInsA.Parameters.AddWithValue("@RC", a.RecCent);
                        if (hasImport) cmdInsA.Parameters.AddWithValue("@Imp", a.Importacion);
                        if (hasSugComp) cmdInsA.Parameters.AddWithValue("@SC", a.SugCompra);
                        if (hasGestCosto) cmdInsA.Parameters.AddWithValue("@GC", a.GestCosto);
                        if (hasEstado) cmdInsA.Parameters.AddWithValue("@E", a.Activo);
                        await cmdInsA.ExecuteNonQueryAsync(ct);

                        codigosAlmOcupados[codAlmFinal] = (0, a.Pkid);
                        almForcePorExtra[a.Pkid] = (0, nomReal, a.Activo);
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Advertencia al sincronizar almacenes secundarios (dbo.Almacen -> dbo.inv_Almacen): {Msg}", ex.Message);
            }
        }

        // =========================================================================
        // 1. ESCANEAR Y COMPARAR DIFERENCIAS DE STOCK (100% SOLO LECTURA)
        // =========================================================================
        public async Task<SyncPreviewDto> AnalizarCambiosPendientesAsync(CancellationToken ct = default)
        {
            await AsegurarEsquemaBDForceAsync(ct);
            await SincronizarAlmacenesSecundariosAsync(ct);
            var sw = Stopwatch.StartNew();
            var preview = new SyncPreviewDto { FechaAnalisis = DateTime.Now };

            int totalOrigen = 0, totalDestino = 0;
            int insertsDetectados = 0, updatesDetectados = 0;
            string observacionStock = "100% Sincronizado";
            const int maxDetalle = 500;
            int detalleCount = 0;

            try
            {
                using var connForce = new SqlConnection(_connectionStringForce);
                await connForce.OpenAsync(ct);

                // Consulta rápida local para obtener conteo de diferencias sin bloquear
                string sqlDiff = $@"
                    SET TRANSACTION ISOLATION LEVEL READ UNCOMMITTED;

                    IF OBJECT_ID('tempdb..#StageStockPreview') IS NOT NULL DROP TABLE #StageStockPreview;

                    SELECT 
                        pa.IDProducto, pa.IDAlmacen, 
                        ISNULL(pa.Capacidad, 0) AS Capacidad,
                        ISNULL(pa.StockFisico, 0) AS StockFisico,
                        ISNULL(pa.StockContable, 0) AS StockContable,
                        ISNULL(pa.StockPorEntregar, 0) AS StockPorEntregar,
                        ISNULL(pa.StockPorRecibir, 0) AS StockPorRecibir,
                        pa.Activo,
                        BINARY_CHECKSUM(
                            pa.Capacidad, pa.StockFisico, pa.StockContable, 
                            pa.StockPorEntregar, pa.StockPorRecibir, 
                            pa.TiempoDeEntrega, pa.FrecuenciaDeCompra, 
                            pa.CantidadMinima, pa.StockMinimo, pa.Activo
                        ) AS HashRemoto
                    INTO #StageStockPreview
                    FROM OPENQUERY(SVBD7524, '
                        SELECT 
                            pa.IDProducto, pa.IDAlmacen, pa.Capacidad, pa.StockFisico, pa.StockContable,
                            pa.StockPorEntregar, pa.StockPorRecibir, pa.TiempoDeEntrega, pa.FrecuenciaDeCompra,
                            pa.CantidadMinima, pa.StockMinimo, pa.Activo
                        FROM [{_sourceDbName}].dbo.ProductoAlmacen pa WITH (NOLOCK)
                    ') pa;

                    SELECT 
                        (SELECT COUNT(*) FROM #StageStockPreview) AS TotalOrigen,
                        (SELECT COUNT(*) FROM dbo.inv_ProductoAlmacen WITH (NOLOCK)) AS TotalDestino,
                        (
                            SELECT COUNT(*) 
                            FROM #StageStockPreview rem
                            INNER JOIN dbo.prd_Producto p ON p.IDExtra = rem.IDProducto
                            INNER JOIN dbo.inv_Almacen a ON a.IDExtra = rem.IDAlmacen
                            WHERE NOT EXISTS (
                                SELECT 1 FROM dbo.inv_ProductoAlmacen loc 
                                WHERE loc.IDProducto = p.ID AND loc.IDAlmacen = a.ID
                            )
                        ) AS TotalNuevos,
                        (
                            SELECT COUNT(*)
                            FROM #StageStockPreview rem
                            INNER JOIN dbo.prd_Producto p ON p.IDExtra = rem.IDProducto
                            INNER JOIN dbo.inv_Almacen a ON a.IDExtra = rem.IDAlmacen
                            INNER JOIN dbo.inv_ProductoAlmacen loc ON loc.IDProducto = p.ID AND loc.IDAlmacen = a.ID
                            WHERE BINARY_CHECKSUM(
                                loc.Capacidad, loc.StockFisico, loc.StockContable, 
                                loc.StockPorEntregar, loc.StockPorRecibir, 
                                loc.TiempoDeEntrega, loc.FrecuenciaDeCompra, 
                                loc.CantidadMinima, loc.StockMinimo, loc.Estado
                            ) <> rem.HashRemoto
                        ) AS TotalModificados;

                    -- Muestra de los primeros con cambios (Nuevos INSERT + Modificados UPDATE) para la grilla
                    SELECT TOP 100
                        'INSERT' AS TipoOperacion,
                        p.IDExtra AS IDProductoOrigen,
                        p.Codigo AS CodigoProducto,
                        p.Nombre AS NombreProducto,
                        a.Nombre AS NombreAlmacen,
                        0 AS StockFisicoActual,
                        rem.StockFisico AS StockFisicoNuevo,
                        0 AS StockPorEntregarActual,
                        rem.StockPorEntregar AS StockPorEntregarNuevo
                    FROM #StageStockPreview rem
                    INNER JOIN dbo.prd_Producto p ON p.IDExtra = rem.IDProducto
                    INNER JOIN dbo.inv_Almacen a ON a.IDExtra = rem.IDAlmacen
                    WHERE NOT EXISTS (
                        SELECT 1 FROM dbo.inv_ProductoAlmacen loc 
                        WHERE loc.IDProducto = p.ID AND loc.IDAlmacen = a.ID
                    )
                    UNION ALL
                    SELECT TOP 100
                        'UPDATE' AS TipoOperacion,
                        p.IDExtra AS IDProductoOrigen,
                        p.Codigo AS CodigoProducto,
                        p.Nombre AS NombreProducto,
                        a.Nombre AS NombreAlmacen,
                        loc.StockFisico AS StockFisicoActual,
                        rem.StockFisico AS StockFisicoNuevo,
                        loc.StockPorEntregar AS StockPorEntregarActual,
                        rem.StockPorEntregar AS StockPorEntregarNuevo
                    FROM #StageStockPreview rem
                    INNER JOIN dbo.prd_Producto p ON p.IDExtra = rem.IDProducto
                    INNER JOIN dbo.inv_Almacen a ON a.IDExtra = rem.IDAlmacen
                    INNER JOIN dbo.inv_ProductoAlmacen loc ON loc.IDProducto = p.ID AND loc.IDAlmacen = a.ID
                    WHERE BINARY_CHECKSUM(
                        loc.Capacidad, loc.StockFisico, loc.StockContable, 
                        loc.StockPorEntregar, loc.StockPorRecibir, 
                        loc.TiempoDeEntrega, loc.FrecuenciaDeCompra, 
                        loc.CantidadMinima, loc.StockMinimo, loc.Estado
                    ) <> rem.HashRemoto;

                    DROP TABLE #StageStockPreview;
                ";

                string sqlExec = @"
                    IF OBJECT_ID('dbo.usp_Sync_PreviewStock', 'P') IS NOT NULL
                        EXEC dbo.usp_Sync_PreviewStock @Top = 100;
                    ELSE
                    BEGIN
                " + sqlDiff + @"
                    END;
                ";

                using var cmd = new SqlCommand(sqlExec, connForce) { CommandTimeout = 120 };
                using var reader = await cmd.ExecuteReaderAsync(ct);

                if (await reader.ReadAsync(ct))
                {
                    totalOrigen = reader.GetInt32(0);
                    totalDestino = reader.GetInt32(1);
                    insertsDetectados = reader.GetInt32(2);
                    updatesDetectados = reader.GetInt32(3);
                }

                if (await reader.NextResultAsync(ct))
                {
                    while (await reader.ReadAsync(ct) && detalleCount < maxDetalle)
                    {
                        bool tieneTipoOp = reader.GetFieldType(0) == typeof(string) || reader.GetName(0).Equals("TipoOperacion", StringComparison.OrdinalIgnoreCase);

                        string tipoOp = tieneTipoOp ? (reader.IsDBNull(0) ? "UPDATE" : reader.GetString(0)) : "UPDATE";
                        int colOffset = tieneTipoOp ? 1 : 0;

                        int idProd = reader.GetInt32(colOffset + 0);
                        string codProd = reader.IsDBNull(colOffset + 1) ? "" : reader.GetString(colOffset + 1).Trim();
                        string nomProd = reader.IsDBNull(colOffset + 2) ? "" : reader.GetString(colOffset + 2).Trim();
                        string nomAlm = reader.IsDBNull(colOffset + 3) ? "" : reader.GetString(colOffset + 3).Trim();
                        int stockFisAct = reader.GetInt32(colOffset + 4);
                        int stockFisNue = reader.GetInt32(colOffset + 5);
                        int stockEntAct = reader.GetInt32(colOffset + 6);
                        int stockEntNue = reader.GetInt32(colOffset + 7);

                        preview.DetalleCambios.Add(new CambioDetectadoItemDto
                        {
                            Tabla = "STOCK_INVENTARIO",
                            TipoOperacion = tipoOp,
                            IDOrigen = idProd,
                            CodigoCliente = codProd,
                            NombreCliente = $"{nomProd} [{nomAlm}]",
                            CampoModificado = tipoOp == "INSERT" ? "Nuevo Producto en Almacén" : "StockFisico / StockPorEntregar",
                            ValorActualForce = tipoOp == "INSERT" ? "Sin registro en Almacén" : $"Fis: {stockFisAct} | Entr: {stockEntAct}",
                            ValorNuevoERP = $"Fis: {stockFisNue} | Entr: {stockEntNue}"
                        });
                        detalleCount++;
                    }
                }
                if (insertsDetectados + updatesDetectados > 0)
                {
                    observacionStock = $"{insertsDetectados + updatesDetectados:N0} registros requieren actualización de stock";
                }
                else if (totalOrigen > 0 && totalDestino == 0)
                {
                    using var cmdDiag = new SqlCommand(@"
                        SELECT 
                            (SELECT COUNT(1) FROM dbo.prd_Producto WITH (NOLOCK) WHERE IDExtra IS NOT NULL),
                            (SELECT COUNT(1) FROM dbo.inv_Almacen WITH (NOLOCK) WHERE IDExtra IS NOT NULL);", connForce);
                    using var rd = await cmdDiag.ExecuteReaderAsync(ct);
                    if (await rd.ReadAsync(ct))
                    {
                        int prodsVinculados = rd.GetInt32(0);
                        int almsVinculados = rd.GetInt32(1);
                        observacionStock = prodsVinculados == 0
                            ? $"Requiere sincronizar Productos primero ({totalOrigen:N0} registros en ERP)"
                            : $"Sin cruces producto/almacén listos ({prodsVinculados:N0} prods, {almsVinculados:N0} alms)";
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error al generar vista previa de diferencias de stock.");
            }

            preview.ResumenPorTabla.Add(new TablaComparacionResumenDto
            {
                CodigoTabla = "STOCK_INVENTARIO",
                NombreTabla = "Stock en Línea por Almacén",
                TablasForce = "inv_ProductoAlmacen",
                TotalOrigen = totalOrigen,
                TotalDestino = totalDestino,
                InsertsDetectados = insertsDetectados,
                UpdatesDetectados = updatesDetectados,
                DeletesBajasDetectados = 0,
                Observacion = observacionStock
            });

            sw.Stop();
            preview.TiempoEscaneoSegundos = Math.Round(sw.Elapsed.TotalSeconds, 2);
            _lastPreview = preview;
            return preview;
        }

        // =========================================================================
        // 2. EJECUTAR SINCRONIZACIÓN DE STOCK (TRANSACCIONAL CON ROWLOCK)
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionStockAsync(string tipoEjecucion = "AUTOMATICO", string usuario = "SYSTEM", CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                throw new InvalidOperationException("Ya existe una sincronización de Stock en ejecución.");
            }

            var swTotal = Stopwatch.StartNew();
            var loteId = Guid.NewGuid();
            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = "STOCK",
                TipoEjecucion = tipoEjecucion,
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "EJECUTANDO";
            _currentStatus.FaseDetalle = "Ejecutando motor diferencial de Stock directo en Force (192.168.2.93)...";
            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = 100;

            var linkedCts = CrearLinkedCts(ct);
            ct = linkedCts.Token;

            try
            {
                await AsegurarEsquemaBDForceAsync(ct);
                await SincronizarAlmacenesSecundariosAsync(ct);

                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                using var cmd = new SqlCommand("dbo.usp_Sync_SincronizarStock_Directo", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = 300 // 5 minutos timeout para alta concurrencia
                };

                cmd.Parameters.AddWithValue("@TipoEjecucion", tipoEjecucion);
                cmd.Parameters.AddWithValue("@Usuario", usuario);
                cmd.Parameters.AddWithValue("@LoteId", loteId);

                var pTotalRemotos = new SqlParameter("@TotalRemotos", SqlDbType.Int) { Direction = ParameterDirection.Output };
                var pTotalActualizados = new SqlParameter("@TotalActualizados", SqlDbType.Int) { Direction = ParameterDirection.Output };
                var pTotalInsertados = new SqlParameter("@TotalInsertados", SqlDbType.Int) { Direction = ParameterDirection.Output };

                cmd.Parameters.Add(pTotalRemotos);
                cmd.Parameters.Add(pTotalActualizados);
                cmd.Parameters.Add(pTotalInsertados);

                _currentStatus.FaseDetalle = "Comparando hashes de stock y actualizando registros modificados...";
                await cmd.ExecuteNonQueryAsync(ct);

                int remotos = pTotalRemotos.Value != DBNull.Value ? (int)pTotalRemotos.Value : 0;
                int actualizados = pTotalActualizados.Value != DBNull.Value ? (int)pTotalActualizados.Value : 0;
                int insertados = pTotalInsertados.Value != DBNull.Value ? (int)pTotalInsertados.Value : 0;

                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                transaccion.TotalEscaneados = remotos;
                transaccion.TotalModificados = actualizados;
                transaccion.TotalNuevos = insertados;
                transaccion.TotalErrores = 0;
                transaccion.Estado = "EXITOSO";

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimoLoteProcesados = actualizados + insertados;
                _currentStatus.UltimoLoteModificados = actualizados;
                _currentStatus.UltimoLoteNuevos = insertados;
                _currentStatus.UltimoLoteErrores = 0;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "COMPLETADO";
                _currentStatus.FaseDetalle = (actualizados + insertados == 0)
                    ? $"Stock 100% al día (0 diferencias detectadas). Finalizado en {_currentStatus.UltimaDuracionSegundos}s."
                    : $"Stock sincronizado: {actualizados} actualizados, {insertados} nuevos en {_currentStatus.UltimaDuracionSegundos}s.";
                _currentStatus.ProgresoActual = 100;

                _logger.LogInformation("Sincronización de Stock completada exitosamente. Actualizados: {Act}, Nuevos: {Nuev}, Duración: {Dur}s",
                    actualizados, insertados, _currentStatus.UltimaDuracionSegundos);

                return transaccion;
            }
            catch (OperationCanceledException)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                transaccion.Estado = "DETENIDO";
                await RegistrarLogStockAsync(loteId, "WARN", "Sincronización de Stock detenida manualmente por el usuario.", null);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Proceso de Stock detenido manualmente por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                swTotal.Stop();
                transaccion.FechaFin = DateTime.Now;
                transaccion.DuracionSegundos = (decimal)Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                transaccion.TotalErrores = 1;
                transaccion.Estado = "FALLIDO";

                await RegistrarLogStockAsync(loteId, "ERROR", $"Error en sincronización de Stock: {ex.Message}", ex.ToString());
                _currentStatus.EstadoActual = "ERROR";
                _currentStatus.UltimoLoteErrores = 1;
                _currentStatus.FaseDetalle = $"Error en sincronización de stock: {ex.Message}";
                _logger.LogError(ex, "Error al ejecutar sincronización de Stock.");
                throw;
            }
            finally
            {
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }
    }
}
