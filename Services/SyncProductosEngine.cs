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
    public class SyncProductosEngine
    {
        private readonly string _connectionStringForce;
        private readonly string _connectionStringAntiguo;
        private readonly ILogger<SyncProductosEngine> _logger;
        private static readonly SemaphoreSlim _syncLock = new(1, 1);
        private static CancellationTokenSource? _activeCts;
        private static readonly object _ctsLock = new();
        private const int MaxErroresConsecutivosAutoStop = 5;

        private readonly SyncStatusDto _currentStatus = new();
        private Guid? _activeLoteId;
        private SyncPreviewDto? _lastPreview;

        // Caches de IDs con diferencias detectadas para aplicar en lote
        private HashSet<int> _idsProductosConCambios = new();
        private HashSet<int> _idsProductosInactivarForce = new();

        private HashSet<int> _idsUnidadesConCambios = new();
        private HashSet<int> _idsUnidadesInactivarForce = new();

        private HashSet<int> _idsItemsPortafolioConCambios = new();
        private HashSet<int> _idsCatalogoProductoInactivarForce = new();

        private HashSet<int> _idsEscalasConCambios = new();
        private HashSet<int> _idsEscalasInactivarForce = new();

        public SyncProductosEngine(IConfiguration config, ILogger<SyncProductosEngine> logger)
        {
            _connectionStringForce = config.GetConnectionString("ForceGVD") ?? "";
            _connectionStringAntiguo = config.GetConnectionString("ERPAntiguo") ?? "";
            _logger = logger;
        }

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
                _currentStatus.FaseDetalle = "Deteniendo proceso de Productos por solicitud del usuario...";
                return true;
            }
        }

        public SyncStatusDto GetCurrentStatus() => _currentStatus;
        public SyncPreviewDto? GetLastPreview() => _lastPreview;

        private bool _esquemaVerificado = false;
        private async Task AsegurarEsquemaBDForceAsync(CancellationToken ct)
        {
            if (_esquemaVerificado) return;
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                // 1. Actualizar procedimiento dbo.usp_Sync_UpsertProductoMaestro desde 10_SP_Upsert_Producto_Force.sql
                string fileName = "10_SP_Upsert_Producto_Force.sql";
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
                    sqlContent = Regex.Replace(sqlContent, @"^\s*USE\s+[^\r\n]*", "", RegexOptions.Multiline | RegexOptions.IgnoreCase);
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

                // 2. Alinear retroactivamente per_Persona para proveedores existentes de prd_Proveedor que falten
                const string sqlAlinearProveedores = @"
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
                using var cmdAlinear = new SqlCommand(sqlAlinearProveedores, conn) { CommandTimeout = 60 };
                await cmdAlinear.ExecuteNonQueryAsync(ct);

                // 3. Limpiar automáticamente cualquier escala de precios duplicada activa en BDForceGVD
                const string sqlLimpiarDuplicados = @"
                    -- A. Desactivar duplicados por IDExtra (misma escala de origen)
                    WITH CTE_Duplicados_IDExtra AS (
                        SELECT ID, ROW_NUMBER() OVER (PARTITION BY IDExtra ORDER BY FechaModificacion DESC, ID DESC) AS FilaNumero
                        FROM dbo.prc_PrecioEscala
                        WHERE IDExtra IS NOT NULL AND Eliminado = 0
                    )
                    UPDATE pe
                    SET pe.Eliminado = 1, pe.Esvigente = 0, pe.FechaModificacion = GETDATE()
                    FROM dbo.prc_PrecioEscala pe
                    INNER JOIN CTE_Duplicados_IDExtra d ON d.ID = pe.ID
                    WHERE d.FilaNumero > 1;

                    -- B. Desactivar duplicados por Unidad y Rango (evita renglones repetidos en la toma de pedidos móvil)
                    WITH CTE_Duplicados_UnidadRango AS (
                        SELECT ID, ROW_NUMBER() OVER (PARTITION BY IDUnidadItemListaPrecios, Desde, Hasta ORDER BY FechaModificacion DESC, ID DESC) AS FilaNumero
                        FROM dbo.prc_PrecioEscala
                        WHERE Eliminado = 0
                    )
                    UPDATE pe
                    SET pe.Eliminado = 1, pe.Esvigente = 0, pe.FechaModificacion = GETDATE()
                    FROM dbo.prc_PrecioEscala pe
                    INNER JOIN CTE_Duplicados_UnidadRango d ON d.ID = pe.ID
                    WHERE d.FilaNumero > 1;

                    -- C. Blindar con índice único filtrado para evitar que cualquier proceso vuelva a duplicar
                    IF NOT EXISTS (SELECT * FROM sys.indexes WHERE name = 'UQ_prc_PrecioEscala_IDExtra_Activo')
                    BEGIN
                        CREATE UNIQUE NONCLUSTERED INDEX UQ_prc_PrecioEscala_IDExtra_Activo
                        ON dbo.prc_PrecioEscala (IDExtra)
                        WHERE Eliminado = 0 AND IDExtra IS NOT NULL;
                    END;";
                using var cmdLimpiarPrc = new SqlCommand(sqlLimpiarDuplicados, conn) { CommandTimeout = 60 };
                await cmdLimpiarPrc.ExecuteNonQueryAsync(ct);

                _esquemaVerificado = true;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "AsegurarEsquemaBDForceAsync (Productos): No se pudo aplicar esquema o SPs automáticamente: {Msg}", ex.Message);
            }
        }

        // =========================================================================
        // 1. ESCANEAR Y COMPARAR DIFERENCIAS (SOLO LECTURA EN DIGALIMENTA41)
        // =========================================================================
        public async Task<SyncPreviewDto> AnalizarCambiosPendientesAsync(CancellationToken ct = default)
        {
            await AsegurarEsquemaBDForceAsync(ct);
            var sw = Stopwatch.StartNew();
            var preview = new SyncPreviewDto { FechaAnalisis = DateTime.Now };

            var nuevosIdsProd = new HashSet<int>();
            var inactivarIdsProdForce = new HashSet<int>();

            var nuevosIdsUnid = new HashSet<int>();
            var inactivarIdsUnidForce = new HashSet<int>();

            var nuevosIdsPort = new HashSet<int>();
            var inactivarIdsCatProdForce = new HashSet<int>();

            var nuevosIdsEscala = new HashSet<int>();
            var inactivarIdsEscalaForce = new HashSet<int>();

            const int maxDetallePorSubmodulo = 800;
            int prodDetalleCount = 0;
            int unidDetalleCount = 0;
            int catDetalleCount = 0;
            int prcDetalleCount = 0;

            // ---------------------------------------------------------------------
            // A. COMPARAR CATÁLOGO MAESTRO DE PRODUCTOS, MARCAS, LÍNEAS Y PROVEEDORES
            // ---------------------------------------------------------------------
            int totalProdOrigen = 0, totalProdForce = 0;
            int prodInserts = 0, prodUpdates = 0, prodDeletes = 0;

            var productosForcePorExtra = new Dictionary<int, (int IDForce, string Codigo, string Nombre, int? IDMarcaExtra, string NombreMarca, int? IDLineaExtra, string NombreLinea, int? IDProvExtra, string NombreProv, int? IDSubProvExtra, string NombreSubProv, bool Estado, int? IDCategoria, bool? ImpuestoInafecto, bool TieneImpuesto)>(40000);
            var productosForcePorCodigo = new Dictionary<string, (int IDForce, int? IDExtra, string Nombre, int? IDMarcaExtra, string NombreMarca, int? IDLineaExtra, string NombreLinea, int? IDProvExtra, string NombreProv, int? IDSubProvExtra, string NombreSubProv, bool Estado, int? IDCategoria, bool? ImpuestoInafecto, bool TieneImpuesto)>(40000, StringComparer.OrdinalIgnoreCase);

            try
            {
                using (var connForce = new SqlConnection(_connectionStringForce))
                {
                    await connForce.OpenAsync(ct);

                    const string sqlProdForce = @"
                        SELECT 
                            p.ID,
                            p.IDExtra,
                            LTRIM(RTRIM(ISNULL(p.Codigo, ''))) AS Codigo,
                            LTRIM(RTRIM(ISNULL(p.Nombre, ''))) AS Nombre,
                            m.IDExtra AS IDMarcaExtra,
                            LTRIM(RTRIM(ISNULL(m.Nombre, ''))) AS NombreMarca,
                            l.IDExtra AS IDLineaExtra,
                            LTRIM(RTRIM(ISNULL(l.Nombre, ''))) AS NombreLinea,
                            pr.IDExtra AS IDProvExtra,
                            LTRIM(RTRIM(ISNULL(pr.RazonSocial, ''))) AS NombreProv,
                            sp.IDExtra AS IDSubProvExtra,
                            LTRIM(RTRIM(ISNULL(sp.Nombre, ''))) AS NombreSubProv,
                            CAST(ISNULL(p.Estado, 1) AS bit) AS Estado,
                            p.IDCategoria,
                            CAST(ISNULL(ip.Inafecto, 0) AS bit) AS ImpuestoInafecto,
                            CAST(CASE WHEN ip.IDProducto IS NOT NULL THEN 1 ELSE 0 END AS bit) AS TieneImpuesto
                        FROM dbo.prd_Producto p WITH (NOLOCK)
                        LEFT JOIN dbo.prd_Marca m WITH (NOLOCK) ON m.ID = p.IDMarca
                        LEFT JOIN dbo.prd_LineaProducto l WITH (NOLOCK) ON l.ID = p.IDLinea
                        LEFT JOIN dbo.prd_Proveedor pr WITH (NOLOCK) ON pr.ID = p.IDProveedor
                        LEFT JOIN dbo.prd_SubProveedor sp WITH (NOLOCK) ON sp.ID = p.IDSubProveedor
                        LEFT JOIN dbo.ImpuestoProducto ip WITH (NOLOCK) ON ip.IDProducto = p.ID AND ip.IDImpuesto = 1
                        WHERE p.Eliminado = 0;";

                    using var cmd = new SqlCommand(sqlProdForce, connForce) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        totalProdForce++;
                        int idForce = r.GetInt32(0);
                        int? idExtra = r.IsDBNull(1) ? null : r.GetInt32(1);
                        string cod = r.GetString(2);
                        string nom = r.GetString(3);
                        int? idMarcaEx = r.IsDBNull(4) ? null : r.GetInt32(4);
                        string nomMarca = r.GetString(5);
                        int? idLineaEx = r.IsDBNull(6) ? null : r.GetInt32(6);
                        string nomLinea = r.GetString(7);
                        int? idProvEx = r.IsDBNull(8) ? null : r.GetInt32(8);
                        string nomProv = r.GetString(9);
                        int? idSubProvEx = r.IsDBNull(10) ? null : r.GetInt32(10);
                        string nomSubProv = r.GetString(11);
                        bool est = r.GetBoolean(12);
                        int? idCat = r.IsDBNull(13) ? null : r.GetInt32(13);
                        bool impInafecto = r.GetBoolean(14);
                        bool tieneImp = r.GetBoolean(15);

                        var tuple = (idForce, cod, nom, idMarcaEx, nomMarca, idLineaEx, nomLinea, idProvEx, nomProv, idSubProvEx, nomSubProv, est, idCat, (bool?)impInafecto, tieneImp);
                        if (idExtra.HasValue)
                            productosForcePorExtra[idExtra.Value] = tuple;
                        if (!string.IsNullOrEmpty(cod))
                            productosForcePorCodigo[cod] = (idForce, idExtra, nom, idMarcaEx, nomMarca, idLineaEx, nomLinea, idProvEx, nomProv, idSubProvEx, nomSubProv, est, idCat, (bool?)impInafecto, tieneImp);
                    }
                }

                using (var connAntiguo = new SqlConnection(_connectionStringAntiguo))
                {
                    await connAntiguo.OpenAsync(ct);

                    const string sqlProdAntiguo = @"
                        SELECT 
                            p.PKID AS ID_Producto,
                            LTRIM(RTRIM(ISNULL(ps.Codigo, ''))) AS Codigo,
                            LTRIM(RTRIM(ISNULL(ps.Descripcion, ''))) AS Descripcion,
                            CAST(ISNULL(ps.Activo, 0) AS bit) AS Activo,
                            ISNULL(p.IDMarca, 0) AS IDMarca,
                            LTRIM(RTRIM(ISNULL(m.Descripcion, ''))) AS NombreMarca,
                            ISNULL(ps.IDClaseProductoServicio, 0) AS IDLinea,
                            LTRIM(RTRIM(ISNULL(cps.Descripcion, ''))) AS NombreLinea,
                            ISNULL(p.IDProveedor, 0) AS IDProveedor,
                            LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombreProveedor,
                            ISNULL(subp.PKID, 0) AS IDSubProveedor,
                            ISNULL(subp.Descripcion, '') AS NombreSubProveedor,
                            CAST(ISNULL(p.EsInafecto, 0) AS bit) AS EsInafecto
                        FROM dbo.Producto p WITH (NOLOCK)
                        INNER JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = p.PKID
                        LEFT JOIN dbo.Marca m WITH (NOLOCK) ON m.PKID = p.IDMarca
                        LEFT JOIN dbo.ClaseProductoServicio cps WITH (NOLOCK) ON cps.PKID = ps.IDClaseProductoServicio
                        LEFT JOIN dbo.Proveedor prv WITH (NOLOCK) ON prv.PKID = p.IDProveedor
                        LEFT JOIN dbo.Persona pp WITH (NOLOCK) ON pp.PKID = prv.PKID
                        OUTER APPLY (
                            SELECT TOP 1 c.PKID, LTRIM(RTRIM(c.Descripcion)) AS Descripcion
                            FROM dbo.Caracteristica c WITH (NOLOCK)
                            INNER JOIN dbo.TipoCaracteristica tc WITH (NOLOCK) ON tc.PKID = c.IDTipoCaracteristica
                            WHERE tc.Descripcion = 'SubProveedor'
                              AND c.PKID > 0
                              AND c.PKID IN (
                                  p.IDCaracteristica1, p.IDCaracteristica2, p.IDCaracteristica3, p.IDCaracteristica4, p.IDCaracteristica5,
                                  p.IDCaracteristica6, p.IDCaracteristica7, p.IDCaracteristica8, p.IDCaracteristica9, p.IDCaracteristica10
                              )
                        ) subp;";

                    using var cmd = new SqlCommand(sqlProdAntiguo, connAntiguo) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        totalProdOrigen++;
                        int idProd = r.GetInt32(0);
                        string cod = r.GetString(1);
                        string nom = r.GetString(2);
                        bool activo = r.GetBoolean(3);
                        int idMarca = r.GetInt32(4);
                        string nomMarca = r.GetString(5);
                        int idLinea = r.GetInt32(6);
                        string nomLinea = r.GetString(7);
                        int idProv = r.GetInt32(8);
                        string nomProv = r.GetString(9);
                        int idSubProv = r.GetInt32(10);
                        string nomSubProv = r.GetString(11);
                        bool esInafecto = r.GetBoolean(12);

                        bool encontrado = productosForcePorExtra.TryGetValue(idProd, out var pf);
                        if (!encontrado && !string.IsNullOrEmpty(cod) && productosForcePorCodigo.TryGetValue(cod, out var pfCod))
                        {
                            pf = (pfCod.IDForce, cod, pfCod.Nombre, pfCod.IDMarcaExtra, pfCod.NombreMarca, pfCod.IDLineaExtra, pfCod.NombreLinea, pfCod.IDProvExtra, pfCod.NombreProv, pfCod.IDSubProvExtra, pfCod.NombreSubProv, pfCod.Estado, pfCod.IDCategoria, pfCod.ImpuestoInafecto, pfCod.TieneImpuesto);
                            encontrado = true;
                        }

                        if (!encontrado)
                        {
                            prodInserts++;
                            nuevosIdsProd.Add(idProd);
                            if (prodDetalleCount < maxDetallePorSubmodulo)
                            {
                                prodDetalleCount++;
                                preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "PRODUCTOS",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idProd,
                                    CodigoCliente = cod,
                                    NombreCliente = nom,
                                    CampoModificado = activo ? "Alta de Producto Nuevo (Activo)" : "Alta de Producto (Inactivo)",
                                    ValorActualForce = "No existe en Force",
                                    ValorNuevoERP = $"{cod} - {nom} | Marca: {nomMarca} | Línea: {nomLinea} | Estado: {(activo ? "1 (Activo)" : "0 (Inactivo)")} | IGV: {(esInafecto ? "Inafecto" : "18%")}"
                                });
                            }
                        }
                        else
                        {
                            // Validar baja/inactivación lógica (sin borrado físico)
                            if (pf.Estado && !activo)
                            {
                                prodDeletes++;
                                nuevosIdsProd.Add(idProd);
                                inactivarIdsProdForce.Add(pf.IDForce);
                                if (prodDetalleCount < maxDetallePorSubmodulo)
                                {
                                    prodDetalleCount++;
                                    preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "PRODUCTOS",
                                        TipoOperacion = "DESACTIVAR",
                                        IDOrigen = idProd,
                                        CodigoCliente = cod,
                                        NombreCliente = nom,
                                        CampoModificado = "Inactivación lógica en Force (Estado = 0)",
                                        ValorActualForce = "ACTIVO (1)",
                                        ValorNuevoERP = "INACTIVO (0) - No se elimina"
                                    });
                                }
                                continue;
                            }

                            if (!activo && !pf.Estado) continue; // Ambos inactivos, sin diferencias

                            var diffs = new List<string>();
                            string valForce = "", valErp = "";

                            if (!pf.Estado && activo)
                            {
                                diffs.Add("Reactivación de Producto");
                                valForce = "INACTIVO (0)";
                                valErp = "ACTIVO (1)";
                            }
                            if (!string.Equals(pf.Nombre, nom, StringComparison.OrdinalIgnoreCase) && !string.IsNullOrEmpty(nom))
                            {
                                diffs.Add("Descripción");
                                valForce = pf.Nombre;
                                valErp = nom;
                            }
                            if (!pf.TieneImpuesto || (pf.ImpuestoInafecto.HasValue && pf.ImpuestoInafecto.Value != esInafecto))
                            {
                                diffs.Add("Impuesto (IGV)");
                                valForce = pf.TieneImpuesto ? (pf.ImpuestoInafecto == true ? "Inafecto (0%)" : "Gravado (18%)") : "Sin Impuesto";
                                valErp = esInafecto ? "Inafecto (0%)" : "Gravado (18%)";
                            }
                            if (idMarca > 0 && pf.IDMarcaExtra.HasValue && pf.IDMarcaExtra.Value != idMarca)
                            {
                                diffs.Add("Marca");
                                valForce = $"Marca: {pf.NombreMarca}";
                                valErp = $"Marca: {nomMarca}";
                            }
                            if (idLinea > 0 && pf.IDLineaExtra.HasValue && pf.IDLineaExtra.Value != idLinea)
                            {
                                diffs.Add("Línea");
                                valForce = $"Línea: {pf.NombreLinea}";
                                valErp = $"Línea: {nomLinea}";
                            }
                            if (idProv > 0 && pf.IDProvExtra.HasValue && pf.IDProvExtra.Value != idProv)
                            {
                                diffs.Add("Proveedor");
                                valForce = $"Prov: {pf.NombreProv}";
                                valErp = $"Prov: {nomProv}";
                            }
                            if (idSubProv > 0 && pf.IDSubProvExtra.HasValue && pf.IDSubProvExtra.Value != idSubProv)
                            {
                                diffs.Add("SubProveedor");
                                valForce = $"SubProv: {pf.NombreSubProv}";
                                valErp = $"SubProv: {nomSubProv}";
                            }

                            if (diffs.Count > 0)
                            {
                                prodUpdates++;
                                nuevosIdsProd.Add(idProd);
                                if (prodDetalleCount < maxDetallePorSubmodulo)
                                {
                                    prodDetalleCount++;
                                    preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "PRODUCTOS",
                                        TipoOperacion = "UPDATE",
                                        IDOrigen = idProd,
                                        CodigoCliente = cod,
                                        NombreCliente = nom,
                                        CampoModificado = string.Join(", ", diffs),
                                        ValorActualForce = valForce,
                                        ValorNuevoERP = valErp
                                    });
                                }
                            }
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error al comparar Catálogo de Productos.");
            }

            preview.ResumenPorTabla.Add(new TablaComparacionResumenDto
            {
                CodigoTabla = "PRODUCTOS",
                NombreTabla = "1. Catálogo Maestro de Productos, Impuestos y Clasificación",
                TablasForce = "dbo.prd_Producto, dbo.ImpuestoProducto, dbo.prd_Marca, dbo.prd_LineaProducto, dbo.prd_Proveedor, dbo.prd_SubProveedor",
                TotalOrigen = totalProdOrigen,
                TotalDestino = totalProdForce,
                InsertsDetectados = prodInserts,
                UpdatesDetectados = prodUpdates,
                DeletesBajasDetectados = prodDeletes,
                Observacion = (prodInserts + prodUpdates + prodDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios en productos detectados"
            });

            // ---------------------------------------------------------------------
            // B. COMPARAR PRESENTACIONES Y FACTORES DE CONVERSIÓN (prd_ProductoUnidad)
            // ---------------------------------------------------------------------
            int totalUnidOrigen = 0, totalUnidForce = 0;
            int unidInserts = 0, unidUpdates = 0, unidDeletes = 0;

            try
            {
                var unidadesForcePorExtra = new Dictionary<int, (int IDForce, int? IDProdExtra, string Abrev, decimal Factor, bool EsBase, bool Estado, decimal Alto, decimal Ancho, decimal Largo, decimal Volumen, decimal Peso)>(60000);
                var unidadesForcePorProdAbrev = new Dictionary<string, (int IDForce, int? IDProdExtra, string Abrev, decimal Factor, bool EsBase, bool Estado, decimal Alto, decimal Ancho, decimal Largo, decimal Volumen, decimal Peso)>(60000, StringComparer.OrdinalIgnoreCase);
                var unidadesForcePorCodProdAbrev = new Dictionary<string, (int IDForce, int? IDProdExtra, string Abrev, decimal Factor, bool EsBase, bool Estado, decimal Alto, decimal Ancho, decimal Largo, decimal Volumen, decimal Peso)>(60000, StringComparer.OrdinalIgnoreCase);

                using (var connForce = new SqlConnection(_connectionStringForce))
                {
                    await connForce.OpenAsync(ct);

                    const string sqlUnidForce = @"
                        SELECT 
                            pu.ID,
                            pu.IDExtra,
                            p.IDExtra AS IDProdExtra,
                            LTRIM(RTRIM(ISNULL(p.Codigo, ''))) AS CodigoProducto,
                            LTRIM(RTRIM(ISNULL(pu.Abrev, ''))) AS Abrev,
                            ISNULL(pu.Factor, 1) AS Factor,
                            CAST(ISNULL(pu.EsUnidadBase, 0) AS bit) AS EsBase,
                            CAST(ISNULL(pu.Estado, 1) AS bit) AS Estado,
                            CAST(ISNULL(pu.Alto, 0) AS decimal(10,4)) AS Alto,
                            CAST(ISNULL(pu.Ancho, 0) AS decimal(10,4)) AS Ancho,
                            CAST(ISNULL(pu.Largo, 0) AS decimal(10,4)) AS Largo,
                            CAST(ISNULL(pu.Volumen, 0) AS decimal(12,6)) AS Volumen,
                            CAST(ISNULL(pu.PesoNeto, 0) AS decimal(10,4)) AS PesoNeto
                        FROM dbo.prd_ProductoUnidad pu WITH (NOLOCK)
                        INNER JOIN dbo.prd_Producto p WITH (NOLOCK) ON p.ID = pu.IDProducto
                        WHERE pu.Eliminado = 0 AND p.Eliminado = 0;";

                    using var cmd = new SqlCommand(sqlUnidForce, connForce) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        totalUnidForce++;
                        int idForce = r.GetInt32(0);
                        int? idExtra = r.IsDBNull(1) ? null : r.GetInt32(1);
                        int? idProdEx = r.IsDBNull(2) ? null : r.GetInt32(2);
                        string codProdForce = r.GetString(3);
                        string abrev = r.GetString(4);
                        decimal factor = r.GetDecimal(5);
                        bool esBase = r.GetBoolean(6);
                        bool est = r.GetBoolean(7);
                        decimal alto = r.GetDecimal(8);
                        decimal ancho = r.GetDecimal(9);
                        decimal largo = r.GetDecimal(10);
                        decimal volumen = r.GetDecimal(11);
                        decimal peso = r.GetDecimal(12);

                        var tuple = (idForce, idProdEx, abrev, factor, esBase, est, alto, ancho, largo, volumen, peso);
                        if (idExtra.HasValue)
                            unidadesForcePorExtra[idExtra.Value] = tuple;

                        if (idProdEx.HasValue && !string.IsNullOrEmpty(abrev))
                        {
                            string claveProd = $"{idProdEx.Value}_{abrev.Trim()}_{factor:F4}";
                            unidadesForcePorProdAbrev[claveProd] = tuple;
                        }

                        if (!string.IsNullOrEmpty(codProdForce) && !string.IsNullOrEmpty(abrev))
                        {
                            string claveCod = $"{codProdForce.Trim()}_{abrev.Trim()}_{factor:F4}";
                            unidadesForcePorCodProdAbrev[claveCod] = tuple;
                        }
                    }
                }

                using (var connAntiguo = new SqlConnection(_connectionStringAntiguo))
                {
                    await connAntiguo.OpenAsync(ct);

                    const string sqlUnidAntiguo = @"
                        SELECT 
                            u.PKID AS ID_Unidad,
                            u.IDProductoServicio AS ID_Producto,
                            LTRIM(RTRIM(ISNULL(ps.Codigo, ''))) AS CodigoProducto,
                            LTRIM(RTRIM(ISNULL(ps.Descripcion, ''))) AS NombreProducto,
                            LTRIM(RTRIM(ISNULL(u.Descripcion, ''))) AS NombreUnidad,
                            LTRIM(RTRIM(ISNULL(u.Abreviacion, 'UN'))) AS Abrev,
                            CAST(ISNULL(u.Base, 0) AS bit) AS EsBase,
                            CAST(ISNULL(u.Factor, 1) AS decimal(18,6)) AS Factor,
                            CAST(ISNULL(u.Activo, 0) AS bit) AS Activo,
                            CAST(ISNULL(ps.Activo, 0) AS bit) AS ProdActivo,
                            CAST(ISNULL(u.Alto, 0) AS decimal(10,4)) AS Alto,
                            CAST(ISNULL(u.Ancho, 0) AS decimal(10,4)) AS Ancho,
                            CAST(ISNULL(u.Largo, 0) AS decimal(10,4)) AS Largo,
                            CAST(ISNULL(u.Volumen, 0) AS decimal(12,6)) AS Volumen,
                            CAST(ISNULL(u.Peso, 0) AS decimal(10,4)) AS Peso
                        FROM dbo.Unidad u WITH (NOLOCK)
                        INNER JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = u.IDProductoServicio
                        INNER JOIN dbo.Producto p WITH (NOLOCK) ON p.PKID = ps.PKID;";

                    using var cmd = new SqlCommand(sqlUnidAntiguo, connAntiguo) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        totalUnidOrigen++;
                        int idUnid = r.GetInt32(0);
                        int idProd = r.GetInt32(1);
                        string codProd = r.GetString(2);
                        string nomProd = r.GetString(3);
                        string nomUnid = r.GetString(4);
                        string abrev = r.GetString(5);
                        bool esBase = r.GetBoolean(6);
                        decimal factor = r.GetDecimal(7);
                        bool activo = r.GetBoolean(8);
                        bool prodActivo = r.GetBoolean(9);
                        decimal alto = r.GetDecimal(10);
                        decimal ancho = r.GetDecimal(11);
                        decimal largo = r.GetDecimal(12);
                        decimal volumen = r.GetDecimal(13);
                        decimal peso = r.GetDecimal(14);

                        bool encontrada = unidadesForcePorExtra.TryGetValue(idUnid, out var uf);
                        if (!encontrada && !string.IsNullOrEmpty(abrev))
                        {
                            string claveProd = $"{idProd}_{abrev.Trim()}_{factor:F4}";
                            if (unidadesForcePorProdAbrev.TryGetValue(claveProd, out var ufProd))
                            {
                                uf = ufProd;
                                encontrada = true;
                            }
                            else if (!string.IsNullOrEmpty(codProd))
                            {
                                string claveCod = $"{codProd.Trim()}_{abrev.Trim()}_{factor:F4}";
                                if (unidadesForcePorCodProdAbrev.TryGetValue(claveCod, out var ufCod))
                                {
                                    uf = ufCod;
                                    encontrada = true;
                                }
                            }
                        }

                        if (!encontrada)
                        {
                            unidInserts++;
                            nuevosIdsUnid.Add(idUnid);
                            if (unidDetalleCount < maxDetallePorSubmodulo)
                            {
                                unidDetalleCount++;
                                preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "UNIDADES Y FACTORES",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idUnid,
                                    CodigoCliente = codProd,
                                    NombreCliente = nomProd,
                                    CampoModificado = $"Nueva Presentación ({abrev})" + (!activo ? " [Inactiva]" : ""),
                                    ValorActualForce = "Sin unidad en Force",
                                    ValorNuevoERP = $"Unidad: {nomUnid} ({abrev}) | Factor: {factor:N2} | Base: {(esBase ? "Sí" : "No")} | Estado: {(activo ? "1 (Activo)" : "0 (Inactivo)")}"
                                });
                            }
                        }
                        else
                        {
                            if (uf.Estado && !activo)
                            {
                                unidDeletes++;
                                nuevosIdsUnid.Add(idUnid);
                                inactivarIdsUnidForce.Add(uf.IDForce);
                                if (unidDetalleCount < maxDetallePorSubmodulo)
                                {
                                    unidDetalleCount++;
                                    preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "UNIDADES Y FACTORES",
                                        TipoOperacion = "DESACTIVAR",
                                        IDOrigen = idUnid,
                                        CodigoCliente = codProd,
                                        NombreCliente = nomProd,
                                        CampoModificado = $"Inactivación lógica de Presentación ({abrev})",
                                        ValorActualForce = $"Factor: {uf.Factor:N2} | ACTIVO (1)",
                                        ValorNuevoERP = "INACTIVO (0) - No se elimina"
                                    });
                                }
                                continue;
                            }

                            if (!activo && !uf.Estado) continue;

                            bool diffFactor = Math.Abs(uf.Factor - factor) > 0.001m;
                            bool diffAbrev = !string.Equals(uf.Abrev, abrev, StringComparison.OrdinalIgnoreCase);
                            bool diffBase = uf.EsBase != esBase;
                            bool diffMedidas = Math.Abs(uf.Alto - alto) > 0.001m || Math.Abs(uf.Ancho - ancho) > 0.001m || Math.Abs(uf.Largo - largo) > 0.001m || Math.Abs(uf.Volumen - volumen) > 0.001m || Math.Abs(uf.Peso - peso) > 0.001m;
                            bool diffEstado = !uf.Estado && activo;

                            if (diffFactor || diffAbrev || diffBase || diffMedidas || diffEstado)
                            {
                                unidUpdates++;
                                nuevosIdsUnid.Add(idUnid);
                                if (unidDetalleCount < maxDetallePorSubmodulo)
                                {
                                    unidDetalleCount++;
                                    string motivo = diffFactor ? $"Factor ({abrev})" :
                                                    diffBase ? $"Unidad Base ({abrev})" :
                                                    diffMedidas ? $"Medidas / Peso ({abrev})" :
                                                    $"Actualización Unidad ({abrev})";

                                    preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "UNIDADES Y FACTORES",
                                        TipoOperacion = "UPDATE",
                                        IDOrigen = idUnid,
                                        CodigoCliente = codProd,
                                        NombreCliente = nomProd,
                                        CampoModificado = motivo,
                                        ValorActualForce = $"F:{uf.Factor:N2} | B:{(uf.EsBase ? 1 : 0)} | Med:[{uf.Alto}x{uf.Ancho}x{uf.Largo} P:{uf.Peso:N2}]",
                                        ValorNuevoERP = $"F:{factor:N2} | B:{(esBase ? 1 : 0)} | Med:[{alto}x{ancho}x{largo} P:{peso:N2}]"
                                    });
                                }
                            }
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error al comparar Unidades y Factores de Conversión.");
            }

            preview.ResumenPorTabla.Add(new TablaComparacionResumenDto
            {
                CodigoTabla = "UNIDADES_FACTORES",
                NombreTabla = "2. Presentaciones y Factores de Conversión",
                TablasForce = "dbo.prd_ProductoUnidad, dbo.prd_UnidadMedida",
                TotalOrigen = totalUnidOrigen,
                TotalDestino = totalUnidForce,
                InsertsDetectados = unidInserts,
                UpdatesDetectados = unidUpdates,
                DeletesBajasDetectados = unidDeletes,
                Observacion = (unidInserts + unidUpdates + unidDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios de factor/unidad detectados"
            });

            // ---------------------------------------------------------------------
            // C. COMPARAR CATÁLOGOS Y PORTAFOLIOS DE PRODUCTOS (ctg_CatalogoProducto)
            // ---------------------------------------------------------------------
            int totalCatOrigen = 0, totalCatForce = 0;
            int catInserts = 0, catUpdates = 0, catDeletes = 0;

            try
            {
                // Clave: "{IDPortafolioOrigen}_{IDProductoOrigen}" -> (IDCatalogoProductoForce, Estado)
                var catalogoProdForce = new Dictionary<string, (int IDForce, int IDPortOrigen, int IDProdOrigen, string CodCatalogo, string CodProducto, bool Estado)>(100000, StringComparer.OrdinalIgnoreCase);

                using (var connForce = new SqlConnection(_connectionStringForce))
                {
                    await connForce.OpenAsync(ct);

                    const string sqlCatForce = @"
                        SELECT 
                            cp.ID,
                            c.IDExtra AS IDPortafolioOrigen,
                            p.IDExtra AS IDProductoOrigen,
                            LTRIM(RTRIM(ISNULL(c.Codigo, ''))) AS CodCatalogo,
                            LTRIM(RTRIM(ISNULL(p.Codigo, ''))) AS CodProducto,
                            CAST(ISNULL(cp.Estado, 1) AS bit) AS Estado
                        FROM dbo.ctg_CatalogoProducto cp WITH (NOLOCK)
                        INNER JOIN dbo.ctg_Catalogo c WITH (NOLOCK) ON c.ID = cp.IDCatalogo
                        INNER JOIN dbo.prd_Producto p WITH (NOLOCK) ON p.ID = cp.IDProducto
                        WHERE c.Eliminado = 0 AND p.Eliminado = 0;";

                    using var cmd = new SqlCommand(sqlCatForce, connForce) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        int idCp = r.GetInt32(0);
                        int? idPortEx = r.IsDBNull(1) ? null : r.GetInt32(1);
                        int? idProdEx = r.IsDBNull(2) ? null : r.GetInt32(2);
                        string codCat = r.GetString(3);
                        string codProd = r.GetString(4);
                        bool est = r.GetBoolean(5);

                        if (est) totalCatForce++;

                        if (idPortEx.HasValue && idProdEx.HasValue)
                        {
                            catalogoProdForce[$"{idPortEx.Value}_{idProdEx.Value}"] = (idCp, idPortEx.Value, idProdEx.Value, codCat, codProd, est);
                        }
                        if (!string.IsNullOrEmpty(codCat) && !string.IsNullOrEmpty(codProd))
                        {
                            catalogoProdForce[$"COD_{codCat}_{codProd}"] = (idCp, idPortEx ?? 0, idProdEx ?? 0, codCat, codProd, est);
                        }
                    }
                }

                var clavesVistasEnOrigen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                using (var connAntiguo = new SqlConnection(_connectionStringAntiguo))
                {
                    await connAntiguo.OpenAsync(ct);

                    const string sqlCatAntiguo = @"
                        SELECT 
                            ip.PKID AS ID_ItemPortafolio,
                            ip.IDPortafolioProducto,
                            LTRIM(RTRIM(ISNULL(pp.Codigo, ''))) AS CodigoPortafolio,
                            LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombrePortafolio,
                            CAST(ISNULL(pp.Activo, 1) AS bit) AS PortafolioActivo,
                            ip.IDProducto,
                            LTRIM(RTRIM(ISNULL(ps.Codigo, ISNULL(ip.Codigo, '')))) AS CodigoProducto,
                            LTRIM(RTRIM(ISNULL(ps.Descripcion, ISNULL(ip.Descripcion, '')))) AS NombreProducto,
                            CAST(ISNULL(ps.Activo, 0) AS bit) AS ProductoActivo
                        FROM dbo.ItemPortafolioProductoProducto ip WITH (NOLOCK)
                        INNER JOIN dbo.PortafolioProducto pp WITH (NOLOCK) ON pp.PKID = ip.IDPortafolioProducto
                        LEFT JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = ip.IDProducto
                        WHERE pp.Activo = 1;";

                    using var cmd = new SqlCommand(sqlCatAntiguo, connAntiguo) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        int idItem = r.GetInt32(0);
                        int idPort = r.GetInt32(1);
                        string codPort = r.GetString(2);
                        string nomPort = r.GetString(3);
                        bool portActivo = r.GetBoolean(4);
                        int idProd = r.GetInt32(5);
                        string codProd = r.GetString(6);
                        string nomProd = r.GetString(7);
                        bool prodActivo = r.GetBoolean(8);

                        if (!portActivo) continue; // Solo portafolios activos

                        totalCatOrigen++;
                        string key = $"{idPort}_{idProd}";
                        string keyCod = $"COD_{codPort}_{codProd}";
                        clavesVistasEnOrigen.Add(key);
                        if (!string.IsNullOrEmpty(codPort) && !string.IsNullOrEmpty(codProd))
                            clavesVistasEnOrigen.Add(keyCod);

                        if (!catalogoProdForce.TryGetValue(key, out var cf) && !catalogoProdForce.TryGetValue(keyCod, out cf))
                        {
                            catInserts++;
                            nuevosIdsPort.Add(idItem);
                            if (catDetalleCount < maxDetallePorSubmodulo)
                            {
                                catDetalleCount++;
                                preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "CATALOGOS",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idItem,
                                    CodigoCliente = codProd,
                                    NombreCliente = nomProd,
                                    CampoModificado = $"Producto en Catálogo ({nomPort})",
                                    ValorActualForce = "No asignado al catálogo en Force",
                                    ValorNuevoERP = $"Catálogo: {codPort} - {nomPort} | Producto: {codProd}"
                                });
                            }
                        }
                        else if (!cf.Estado)
                        {
                            catUpdates++;
                            nuevosIdsPort.Add(idItem);
                            if (catDetalleCount < maxDetallePorSubmodulo)
                            {
                                catDetalleCount++;
                                preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "CATALOGOS",
                                    TipoOperacion = "UPDATE",
                                    IDOrigen = idItem,
                                    CodigoCliente = codProd,
                                    NombreCliente = nomProd,
                                    CampoModificado = $"Reactivar en Catálogo ({nomPort})",
                                    ValorActualForce = "INACTIVO (0)",
                                    ValorNuevoERP = $"ACTIVO en {codPort} - {nomPort}"
                                });
                            }
                        }
                    }
                }

                // Detectar productos retirados de un catálogo en el ERP Antiguo
                foreach (var kvp in catalogoProdForce)
                {
                    if (kvp.Value.Estado && !clavesVistasEnOrigen.Contains(kvp.Key))
                    {
                        catDeletes++;
                        inactivarIdsCatProdForce.Add(kvp.Value.IDForce);
                        if (catDetalleCount < maxDetallePorSubmodulo)
                        {
                            catDetalleCount++;
                            preview.DetalleCambios.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "CATALOGOS",
                                TipoOperacion = "BAJA / DELETE",
                                IDOrigen = kvp.Value.IDForce,
                                CodigoCliente = kvp.Value.CodProducto,
                                NombreCliente = $"Catálogo {kvp.Value.CodCatalogo}",
                                CampoModificado = $"Producto retirado de Catálogo ({kvp.Value.CodCatalogo})",
                                ValorActualForce = $"Asignado en Catálogo {kvp.Value.CodCatalogo}",
                                ValorNuevoERP = "Retirado del portafolio en ERP Antiguo"
                            });
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error al comparar Catálogos y Portafolios de Productos.");
            }

            preview.ResumenPorTabla.Add(new TablaComparacionResumenDto
            {
                CodigoTabla = "CATALOGOS_PORTAFOLIO",
                NombreTabla = "3. Catálogos y Portafolios de Productos",
                TablasForce = "dbo.ctg_Catalogo, dbo.ctg_CatalogoProducto",
                TotalOrigen = totalCatOrigen,
                TotalDestino = totalCatForce,
                InsertsDetectados = catInserts,
                UpdatesDetectados = catUpdates,
                DeletesBajasDetectados = catDeletes,
                Observacion = (catInserts + catUpdates + catDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios de catálogo detectados"
            });

            // ---------------------------------------------------------------------
            // D. COMPARAR LISTAS DE PRECIOS Y ESCALAS VIGENTES (prc_PrecioEscala)
            // ---------------------------------------------------------------------
            int totalPrcOrigen = 0, totalPrcForce = 0;
            int prcInserts = 0, prcUpdates = 0, prcDeletes = 0;

            try
            {
                var escalasForcePorExtra = new Dictionary<int, (int IDForce, decimal Precio, decimal PrecioIncImpto, decimal Desde, decimal Hasta, bool EsVigente, string NombreLista, string CodProducto)>(150000);

                using (var connForce = new SqlConnection(_connectionStringForce))
                {
                    await connForce.OpenAsync(ct);

                    const string sqlPrcForce = @"
                        SELECT 
                            pe.ID,
                            pe.IDExtra,
                            ISNULL(pe.Precio, 0) AS Precio,
                            ISNULL(pe.PrecioIncImpto, 0) AS PrecioIncImpto,
                            ISNULL(pe.Desde, 0) AS Desde,
                            ISNULL(pe.Hasta, 0) AS Hasta,
                            CAST(ISNULL(pe.Esvigente, 1) AS bit) AS EsVigente,
                            LTRIM(RTRIM(ISNULL(lp.Nombre, ''))) AS NombreLista,
                            LTRIM(RTRIM(ISNULL(p.Codigo, ''))) AS CodProducto
                        FROM dbo.prc_PrecioEscala pe WITH (NOLOCK)
                        INNER JOIN dbo.prc_PrecioProductoUnidad ppu WITH (NOLOCK) ON ppu.ID = pe.IDUnidadItemListaPrecios
                        INNER JOIN dbo.prc_ItemPrecioProducto ipp WITH (NOLOCK) ON ipp.ID = ppu.IDItemPrecioProducto
                        INNER JOIN dbo.prc_ListaPrecio lp WITH (NOLOCK) ON lp.ID = ipp.IDListaPrecios
                        INNER JOIN dbo.prd_Producto p WITH (NOLOCK) ON p.ID = ipp.IDProducto
                        WHERE pe.Eliminado = 0 AND ipp.Eliminado = 0 AND lp.Eliminado = 0 AND pe.IDExtra IS NOT NULL;";

                    using var cmd = new SqlCommand(sqlPrcForce, connForce) { CommandTimeout = 120 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        int idForce = r.GetInt32(0);
                        int? idExtra = r.IsDBNull(1) ? null : r.GetInt32(1);
                        decimal precio = r.GetDecimal(2);
                        decimal precioIgv = r.GetDecimal(3);
                        decimal desde = r.GetDecimal(4);
                        decimal hasta = r.GetDecimal(5);
                        bool esVig = r.GetBoolean(6);
                        string nomLista = r.GetString(7);
                        string codProd = r.GetString(8);

                        if (esVig) totalPrcForce++;

                        if (idExtra.HasValue)
                        {
                            if (!escalasForcePorExtra.TryGetValue(idExtra.Value, out var existing) || idForce > existing.IDForce)
                            {
                                escalasForcePorExtra[idExtra.Value] = (idForce, precio, precioIgv, desde, hasta, esVig, nomLista, codProd);
                            }
                        }
                    }
                }

                var escalasVistasEnOrigen = new HashSet<int>();

                using (var connAntiguo = new SqlConnection(_connectionStringAntiguo))
                {
                    await connAntiguo.OpenAsync(ct);

                    const string sqlPrcAntiguo = @"
                        SELECT 
                            e.PKID AS ID_Escala,
                            LTRIM(RTRIM(ISNULL(lp.Descripcion, ''))) AS NombreLista,
                            LTRIM(RTRIM(ISNULL(ps.Codigo, ''))) AS CodigoProducto,
                            LTRIM(RTRIM(ISNULL(ps.Descripcion, ''))) AS NombreProducto,
                            LTRIM(RTRIM(ISNULL(u.Abreviacion, 'UN'))) AS AbrevUnidad,
                            CAST(ISNULL(e.Desde, 0) AS decimal(18,4)) AS Desde,
                            CAST(ISNULL(e.Hasta, 999999) AS decimal(18,4)) AS Hasta,
                            CAST(ISNULL(e.Precio, 0) AS decimal(18,6)) AS Precio,
                            CAST(ISNULL(e.PrecioIncImpto, 0) AS decimal(18,6)) AS PrecioIncImpto,
                            CAST(ISNULL(e.EsVigente, 0) AS bit) AS EsVigente
                        FROM dbo.Escala e WITH (NOLOCK)
                        INNER JOIN dbo.UnidadItemListaPrecios uilp WITH (NOLOCK) ON uilp.PKID = e.IDUnidadItemListaPrecios
                        INNER JOIN dbo.ItemListaPrecios ilp WITH (NOLOCK) ON ilp.PKID = uilp.IDItemListaPrecios
                        INNER JOIN dbo.ListaPrecios lp WITH (NOLOCK) ON lp.PKID = ilp.IDListaPrecios
                        INNER JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = ilp.IDProducto
                        INNER JOIN dbo.Unidad u WITH (NOLOCK) ON u.PKID = uilp.IDUnidad
                        WHERE e.EsVigente = 1
                          AND lp.Activo = 1
                          AND ilp.Desactivado = 0
                          AND ps.Activo = 1;";

                    using var cmd = new SqlCommand(sqlPrcAntiguo, connAntiguo) { CommandTimeout = 180 };
                    using var r = await cmd.ExecuteReaderAsync(ct);
                    while (await r.ReadAsync(ct))
                    {
                        totalPrcOrigen++;
                        int idEscala = r.GetInt32(0);
                        string nomLista = r.GetString(1);
                        string codProd = r.GetString(2);
                        string nomProd = r.GetString(3);
                        string abrev = r.GetString(4);
                        decimal desde = r.GetDecimal(5);
                        decimal hasta = r.GetDecimal(6);
                        decimal precio = r.GetDecimal(7);
                        decimal precioIgv = r.GetDecimal(8);

                        escalasVistasEnOrigen.Add(idEscala);

                        if (!escalasForcePorExtra.TryGetValue(idEscala, out var ef))
                        {
                            prcInserts++;
                            nuevosIdsEscala.Add(idEscala);
                            if (prcDetalleCount < maxDetallePorSubmodulo)
                            {
                                prcDetalleCount++;
                                preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                {
                                    Tabla = "PRECIOS Y ESCALAS",
                                    TipoOperacion = "INSERT",
                                    IDOrigen = idEscala,
                                    CodigoCliente = codProd,
                                    NombreCliente = nomProd,
                                    CampoModificado = $"Nuevo Precio en Lista {nomLista} ({abrev})",
                                    ValorActualForce = "Sin escala en Force",
                                    ValorNuevoERP = $"Lista: {nomLista} | S/. {precioIgv:N4} (Neto: S/. {precio:N4})"
                                });
                            }
                        }
                        else
                        {
                            bool diffPrecio = Math.Abs(ef.Precio - precio) > 0.0001m || Math.Abs(ef.PrecioIncImpto - precioIgv) > 0.0001m;
                            bool diffVig = !ef.EsVigente;

                            if (diffPrecio || diffVig)
                            {
                                prcUpdates++;
                                nuevosIdsEscala.Add(idEscala);
                                if (prcDetalleCount < maxDetallePorSubmodulo)
                                {
                                    prcDetalleCount++;
                                    preview.DetalleCambios.Add(new CambioDetectadoItemDto
                                    {
                                        Tabla = "PRECIOS Y ESCALAS",
                                        TipoOperacion = "UPDATE",
                                        IDOrigen = idEscala,
                                        CodigoCliente = codProd,
                                        NombreCliente = nomProd,
                                        CampoModificado = $"Cambio de Precio Lista {nomLista} ({abrev})",
                                        ValorActualForce = $"S/. {ef.PrecioIncImpto:N4} (Neto: S/. {ef.Precio:N4})",
                                        ValorNuevoERP = $"S/. {precioIgv:N4} (Neto: S/. {precio:N4})"
                                    });
                                }
                            }
                        }
                    }
                }

                // Detectar escalas que quedaron vigentes en Force pero ya no están vigentes en ERP Antiguo
                foreach (var kvp in escalasForcePorExtra)
                {
                    if (kvp.Value.EsVigente && !escalasVistasEnOrigen.Contains(kvp.Key))
                    {
                        prcDeletes++;
                        inactivarIdsEscalaForce.Add(kvp.Value.IDForce);
                        if (prcDetalleCount < maxDetallePorSubmodulo)
                        {
                            prcDetalleCount++;
                            preview.DetalleCambios.Add(new CambioDetectadoItemDto
                            {
                                Tabla = "PRECIOS Y ESCALAS",
                                TipoOperacion = "BAJA / DELETE",
                                IDOrigen = kvp.Key,
                                CodigoCliente = kvp.Value.CodProducto,
                                NombreCliente = $"Lista {kvp.Value.NombreLista}",
                                CampoModificado = "Escala dejó de estar vigente",
                                ValorActualForce = $"S/. {kvp.Value.PrecioIncImpto:N4} | VIGENTE",
                                ValorNuevoERP = "NO VIGENTE / INACTIVO"
                            });
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error al comparar Listas de Precios y Escalas.");
            }

            preview.ResumenPorTabla.Add(new TablaComparacionResumenDto
            {
                CodigoTabla = "PRECIOS_ESCALAS",
                NombreTabla = "4. Listas de Precios y Escalas Vigentes",
                TablasForce = "dbo.prc_ListaPrecio, dbo.prc_ItemPrecioProducto, dbo.prc_PrecioProductoUnidad, dbo.prc_PrecioEscala",
                TotalOrigen = totalPrcOrigen,
                TotalDestino = totalPrcForce,
                InsertsDetectados = prcInserts,
                UpdatesDetectados = prcUpdates,
                DeletesBajasDetectados = prcDeletes,
                Observacion = (prcInserts + prcUpdates + prcDeletes) == 0 ? "Al día (Sin diferencias)" : "Cambios de precio detectados"
            });

            sw.Stop();
            preview.TiempoEscaneoSegundos = Math.Round(sw.Elapsed.TotalSeconds, 2);

            _idsProductosConCambios = nuevosIdsProd;
            _idsProductosInactivarForce = inactivarIdsProdForce;
            _idsUnidadesConCambios = nuevosIdsUnid;
            _idsUnidadesInactivarForce = inactivarIdsUnidForce;
            _idsItemsPortafolioConCambios = nuevosIdsPort;
            _idsCatalogoProductoInactivarForce = inactivarIdsCatProdForce;
            _idsEscalasConCambios = nuevosIdsEscala;
            _idsEscalasInactivarForce = inactivarIdsEscalaForce;

            _lastPreview = preview;
            return preview;
        }

        // =========================================================================
        // 2. EJECUTAR SINCRONIZACIÓN DE PRODUCTOS, CATÁLOGO Y PRECIOS EN BDFORCEGVD
        // =========================================================================
        public async Task<SyncTransaccionDto> EjecutarSincronizacionProductosAsync(string subModulo = "TODOS", string usuario = "PORTAL_WEB", CancellationToken ct = default)
        {
            if (!await _syncLock.WaitAsync(0, ct))
            {
                return new SyncTransaccionDto { Estado = "EN_PROCESO", Usuario = usuario };
            }

            var loteId = Guid.NewGuid();
            var swTotal = Stopwatch.StartNew();
            _currentStatus.IsRunning = true;
            _currentStatus.EstadoActual = "SINCRONIZANDO_PRODUCTOS";
            _currentStatus.FaseDetalle = "Analizando diferencias en Productos, Catálogo y Precios...";
            _currentStatus.ProgresoActual = 0;
            _currentStatus.ProgresoTotal = 0;

            var transaccion = new SyncTransaccionDto
            {
                LoteId = loteId,
                Entidad = subModulo == "TODOS" ? "PRODUCTOS" : $"PRODUCTOS_{subModulo}",
                TipoEjecucion = "MANUAL",
                FechaInicio = DateTime.Now,
                Estado = "EN_PROCESO",
                Usuario = usuario
            };

            var linkedCts = CrearLinkedCts(ct);
            var runCt = linkedCts.Token;
            _activeLoteId = loteId;

            try
            {
                await RegistrarInicioLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, transaccion.Entidad, "INFO", null, null,
                    $"Iniciando sincronización manual de Productos (Sub-Módulo: {subModulo})...", null, CancellationToken.None);

                var preview = await AnalizarCambiosPendientesAsync(runCt);

                transaccion.TotalEscaneados = preview.ResumenPorTabla.Sum(x => x.TotalOrigen);
                transaccion.TotalNuevos = preview.ResumenPorTabla.Sum(x => x.InsertsDetectados);
                await ActualizarProgresoLoteAsync(transaccion, 0, 0, ct);

                bool syncProd = subModulo == "TODOS" || subModulo == "PRODUCTOS";
                bool syncUnid = subModulo == "TODOS" || subModulo == "UNIDADES_FACTORES";
                bool syncCat  = subModulo == "TODOS" || subModulo == "CATALOGOS_PORTAFOLIO";
                bool syncPrc  = subModulo == "TODOS" || subModulo == "PRECIOS_ESCALAS";

                int totalOps = (syncProd ? _idsProductosConCambios.Count : 0)
                             + (syncUnid ? _idsUnidadesConCambios.Count : 0)
                             + (syncCat  ? _idsItemsPortafolioConCambios.Count + _idsCatalogoProductoInactivarForce.Count : 0)
                             + (syncPrc  ? _idsEscalasConCambios.Count + _idsEscalasInactivarForce.Count : 0);

                // SALTO INTELIGENTE: Si no hay diferencias (0 cambios en productos/precios), pasar de inmediato
                if (totalOps == 0)
                {
                    swTotal.Stop();
                    transaccion.TotalEscaneados = preview.ResumenPorTabla.Sum(x => x.TotalOrigen);
                    transaccion.TotalNuevos = 0;
                    transaccion.TotalModificados = 0;
                    transaccion.TotalErrores = 0;
                    transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                    transaccion.Estado = "EXITOSO";
                    await RegistrarFinLoteAsync(transaccion, ct);
                    await RegistrarLogAsync(loteId, transaccion.Entidad, "INFO", null, null,
                        $"Ciclo Productos verificado al día sin diferencias ({transaccion.TotalEscaneados:N0} registros escaneados en {Math.Round(swTotal.Elapsed.TotalSeconds, 2)}s).", null, ct);

                    _currentStatus.UltimaEjecucion = DateTime.Now;
                    _currentStatus.UltimoLoteProcesados = 0;
                    _currentStatus.UltimoLoteNuevos = 0;
                    _currentStatus.UltimoLoteModificados = 0;
                    _currentStatus.UltimoLoteErrores = 0;
                    _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                    _currentStatus.EstadoActual = "COMPLETADO";
                    _currentStatus.FaseDetalle = $"Módulo Productos al día (0 diferencias detectadas). Finalizado en {_currentStatus.UltimaDuracionSegundos}s.";
                    return transaccion;
                }

                _currentStatus.ProgresoTotal = Math.Max(1, totalOps);
                int procesados = 0, errores = 0;
                const int batchSize = 500;

                // 1. PRODUCTOS MAESTROS
                if (syncProd && _idsProductosConCambios.Count > 0)
                {
                    var ids = _idsProductosConCambios.ToList();
                    for (int i = 0; i < ids.Count; i += batchSize)
                    {
                        runCt.ThrowIfCancellationRequested();
                        var lote = ids.Skip(i).Take(batchSize).ToList();
                        _currentStatus.FaseDetalle = $"Sincronizando Productos Maestros: {Math.Min(i + batchSize, ids.Count):N0} de {ids.Count:N0}";
                        var (p, e) = await ProcesarLoteProductosMaestrosAsync(lote, runCt);
                        procesados += p;
                        errores += e;
                        _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                        if (e >= MaxErroresConsecutivosAutoStop && p == 0) break;
                    }
                    await RegistrarLogAsync(loteId, "PRODUCTOS", "INFO", null, null,
                        $"Etapa 1 (Productos Maestros): {_idsProductosConCambios.Count:N0} analizados, {procesados:N0} procesados acumulados.", null, CancellationToken.None);
                    await ActualizarProgresoLoteAsync(transaccion, procesados, errores, CancellationToken.None);
                }

                // 2. PRESENTACIONES Y FACTORES
                if (syncUnid && _idsUnidadesConCambios.Count > 0)
                {
                    var ids = _idsUnidadesConCambios.ToList();
                    for (int i = 0; i < ids.Count; i += batchSize)
                    {
                        runCt.ThrowIfCancellationRequested();
                        var lote = ids.Skip(i).Take(batchSize).ToList();
                        _currentStatus.FaseDetalle = $"Sincronizando Presentaciones y Factores: {Math.Min(i + batchSize, ids.Count):N0} de {ids.Count:N0}";
                        var (p, e) = await ProcesarLoteUnidadesAsync(lote, runCt);
                        procesados += p;
                        errores += e;
                        _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                        if (e >= MaxErroresConsecutivosAutoStop && p == 0) break;
                    }
                    await RegistrarLogAsync(loteId, "PRODUCTOS", "INFO", null, null,
                        $"Etapa 2 (Presentaciones y Factores): {_idsUnidadesConCambios.Count:N0} analizados, {procesados:N0} procesados acumulados.", null, CancellationToken.None);
                    await ActualizarProgresoLoteAsync(transaccion, procesados, errores, CancellationToken.None);
                }

                // 3. CATÁLOGOS Y PORTAFOLIOS
                if (syncCat)
                {
                    if (_idsCatalogoProductoInactivarForce.Count > 0)
                    {
                        using var connForce = new SqlConnection(_connectionStringForce);
                        await connForce.OpenAsync(runCt);
                        var idsBaja = _idsCatalogoProductoInactivarForce.ToList();
                        for (int i = 0; i < idsBaja.Count; i += batchSize)
                        {
                            runCt.ThrowIfCancellationRequested();
                            var lote = idsBaja.Skip(i).Take(batchSize).ToList();
                            var sql = $"UPDATE dbo.ctg_CatalogoProducto SET Estado = 0, FechaModificacion = GETDATE() WHERE ID IN ({string.Join(",", lote)});";
                            using var cmd = new SqlCommand(sql, connForce) { CommandTimeout = 60 };
                            await cmd.ExecuteNonQueryAsync(runCt);
                            procesados += lote.Count;
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                        }
                    }

                    if (_idsItemsPortafolioConCambios.Count > 0)
                    {
                        var ids = _idsItemsPortafolioConCambios.ToList();
                        for (int i = 0; i < ids.Count; i += batchSize)
                        {
                            runCt.ThrowIfCancellationRequested();
                            var lote = ids.Skip(i).Take(batchSize).ToList();
                            _currentStatus.FaseDetalle = $"Sincronizando Catálogos y Portafolios: {Math.Min(i + batchSize, ids.Count):N0} de {ids.Count:N0}";
                            var (p, e) = await ProcesarLoteCatalogosAsync(lote, runCt);
                            procesados += p;
                            errores += e;
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                            if (e >= MaxErroresConsecutivosAutoStop && p == 0) break;
                        }
                    }
                    await RegistrarLogAsync(loteId, "PRODUCTOS", "INFO", null, null,
                        $"Etapa 3 (Catálogos y Portafolios): procesados acumulados: {procesados:N0}.", null, CancellationToken.None);
                    await ActualizarProgresoLoteAsync(transaccion, procesados, errores, CancellationToken.None);
                }

                // 4. LISTAS DE PRECIOS Y ESCALAS
                if (syncPrc)
                {
                    if (_idsEscalasInactivarForce.Count > 0)
                    {
                        using var connForce = new SqlConnection(_connectionStringForce);
                        await connForce.OpenAsync(runCt);
                        var idsBaja = _idsEscalasInactivarForce.ToList();
                        for (int i = 0; i < idsBaja.Count; i += batchSize)
                        {
                            runCt.ThrowIfCancellationRequested();
                            var lote = idsBaja.Skip(i).Take(batchSize).ToList();
                            var sql = $"UPDATE dbo.prc_PrecioEscala SET Esvigente = 0, FechaModificacion = GETDATE() WHERE ID IN ({string.Join(",", lote)});";
                            using var cmd = new SqlCommand(sql, connForce) { CommandTimeout = 60 };
                            await cmd.ExecuteNonQueryAsync(runCt);
                            procesados += lote.Count;
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                        }
                    }

                    if (_idsEscalasConCambios.Count > 0)
                    {
                        var ids = _idsEscalasConCambios.ToList();
                        for (int i = 0; i < ids.Count; i += batchSize)
                        {
                            runCt.ThrowIfCancellationRequested();
                            var lote = ids.Skip(i).Take(batchSize).ToList();
                            _currentStatus.FaseDetalle = $"Sincronizando Precios y Escalas: {Math.Min(i + batchSize, ids.Count):N0} de {ids.Count:N0}";
                            var (p, e) = await ProcesarLotePreciosEscalasAsync(lote, runCt);
                            procesados += p;
                            errores += e;
                            _currentStatus.ProgresoActual = Math.Min(_currentStatus.ProgresoTotal, _currentStatus.ProgresoActual + lote.Count);
                            if (e >= MaxErroresConsecutivosAutoStop && p == 0) break;
                        }
                    }
                    await RegistrarLogAsync(loteId, "PRODUCTOS", "INFO", null, null,
                        $"Etapa 4 (Precios y Escalas): procesados acumulados: {procesados:N0}.", null, CancellationToken.None);
                    await ActualizarProgresoLoteAsync(transaccion, procesados, errores, CancellationToken.None);
                }

                swTotal.Stop();
                transaccion.TotalEscaneados = preview.ResumenPorTabla.Sum(x => x.TotalOrigen);
                transaccion.TotalNuevos = preview.ResumenPorTabla.Sum(x => x.InsertsDetectados);
                transaccion.TotalModificados = procesados;
                transaccion.TotalErrores = errores;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = errores > 0 ? "CON_ERRORES" : "EXITOSO";

                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, transaccion.Entidad, errores > 0 ? "WARN" : "INFO", null, null,
                    $"Sincronización de Productos ({subModulo}) completada: {procesados:N0} procesados, {errores:N0} errores en {transaccion.DuracionSegundos}s.", null, CancellationToken.None);

                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimoLoteProcesados = procesados;
                _currentStatus.UltimoLoteErrores = errores;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = errores > 0 ? "CON_ERRORES" : "COMPLETADO";
                _currentStatus.FaseDetalle = errores > 0
                    ? $"Productos finalizado con {errores:N0} error(es) en {_currentStatus.UltimaDuracionSegundos}s ({procesados:N0} procesados). Revise Auditoría/Logs."
                    : $"Sincronización de Productos completada: {procesados:N0} registros en {_currentStatus.UltimaDuracionSegundos}s.";

                return transaccion;
            }
            catch (OperationCanceledException)
            {
                swTotal.Stop();
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "DETENIDO";
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, transaccion.Entidad, "WARN", null, null,
                    $"Sincronización de Productos ({subModulo}) detenida manualmente por el usuario.", null, CancellationToken.None);
                _currentStatus.UltimaEjecucion = DateTime.Now;
                _currentStatus.UltimaDuracionSegundos = Math.Round(swTotal.Elapsed.TotalSeconds, 2);
                _currentStatus.EstadoActual = "DETENIDO";
                _currentStatus.FaseDetalle = "Proceso de Productos detenido manualmente por el usuario.";
                return transaccion;
            }
            catch (Exception ex)
            {
                swTotal.Stop();
                transaccion.TotalErrores++;
                transaccion.DuracionSegundos = (decimal)swTotal.Elapsed.TotalSeconds;
                transaccion.Estado = "FALLIDO";
                await RegistrarFinLoteAsync(transaccion, CancellationToken.None);
                await RegistrarLogAsync(loteId, transaccion.Entidad, "ERROR", null, null,
                    $"Error en sincronización de productos ({subModulo}): {ex.Message}", ex.ToString(), CancellationToken.None);
                _currentStatus.EstadoActual = "FALLIDO";
                _currentStatus.FaseDetalle = $"Error: {ex.Message}";
                throw;
            }
            finally
            {
                _activeLoteId = null;
                LiberarLinkedCts(linkedCts);
                _currentStatus.IsRunning = false;
                _syncLock.Release();
            }
        }

        private async Task<(int Procesados, int Errores)> ProcesarLoteProductosMaestrosAsync(List<int> idsProd, CancellationToken ct)
        {
            int procesados = 0, errores = 0;
            var inClause = string.Join(",", idsProd);

            using var connAntiguo = new SqlConnection(_connectionStringAntiguo);
            await connAntiguo.OpenAsync(ct);

            var sql = $@"
                SELECT 
                    p.PKID AS ID_Producto,
                    LTRIM(RTRIM(ISNULL(ps.Codigo, ''))) AS CodigoProducto,
                    LTRIM(RTRIM(ISNULL(ps.Descripcion, ''))) AS NombreProducto,
                    CAST(ISNULL(ps.Activo, 0) AS bit) AS EstadoProducto,
                    ISNULL(p.IDMarca, 0) AS IDMarca,
                    LTRIM(RTRIM(ISNULL(m.Codigo, ''))) AS CodigoMarca,
                    LTRIM(RTRIM(ISNULL(m.Descripcion, ''))) AS NombreMarca,
                    CAST(ISNULL(m.Activo, 1) AS bit) AS EstadoMarca,
                    ISNULL(ps.IDClaseProductoServicio, 0) AS IDLinea,
                    LTRIM(RTRIM(ISNULL(cps.CodigoClase, ''))) AS CodigoLinea,
                    LTRIM(RTRIM(ISNULL(cps.Descripcion, ''))) AS NombreLinea,
                    CAST(ISNULL(cps.Activo, 1) AS bit) AS EstadoLinea,
                    ISNULL(p.IDProveedor, 0) AS IDProveedor,
                    LTRIM(RTRIM(ISNULL(pp.Codigo, ''))) AS CodigoProveedor,
                    LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS RazonSocialProveedor,
                    LTRIM(RTRIM(ISNULL(pp.DocIdentidad, '0'))) AS RUCProveedor,
                    CAST(ISNULL(pp.Activo, 1) AS bit) AS EstadoProveedor,
                    ISNULL(subp.PKID, 0) AS IDSubProveedor,
                    ISNULL(subp.Descripcion, '') AS NombreSubProveedor,
                    CAST(ISNULL(p.EsInafecto, 0) AS bit) AS EsInafecto
                FROM dbo.Producto p WITH (NOLOCK)
                INNER JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = p.PKID
                LEFT JOIN dbo.Marca m WITH (NOLOCK) ON m.PKID = p.IDMarca
                LEFT JOIN dbo.ClaseProductoServicio cps WITH (NOLOCK) ON cps.PKID = ps.IDClaseProductoServicio
                LEFT JOIN dbo.Proveedor prv WITH (NOLOCK) ON prv.PKID = p.IDProveedor
                LEFT JOIN dbo.Persona pp WITH (NOLOCK) ON pp.PKID = prv.PKID
                OUTER APPLY (
                    SELECT TOP 1 c.PKID, LTRIM(RTRIM(c.Descripcion)) AS Descripcion
                    FROM dbo.Caracteristica c WITH (NOLOCK)
                    INNER JOIN dbo.TipoCaracteristica tc WITH (NOLOCK) ON tc.PKID = c.IDTipoCaracteristica
                    WHERE tc.Descripcion = 'SubProveedor'
                      AND c.PKID > 0
                      AND c.PKID IN (
                          p.IDCaracteristica1, p.IDCaracteristica2, p.IDCaracteristica3, p.IDCaracteristica4, p.IDCaracteristica5,
                          p.IDCaracteristica6, p.IDCaracteristica7, p.IDCaracteristica8, p.IDCaracteristica9, p.IDCaracteristica10
                      )
                ) subp
                WHERE p.PKID IN ({inClause});";

            using var cmdRead = new SqlCommand(sql, connAntiguo) { CommandTimeout = 120 };
            using var r = await cmdRead.ExecuteReaderAsync(ct);

            using var connForce = new SqlConnection(_connectionStringForce);
            await connForce.OpenAsync(ct);

            while (await r.ReadAsync(ct))
            {
                int idProdOrigen = 0;
                try
                {
                    idProdOrigen = r.GetInt32(0);
                    using var cmd = new SqlCommand("dbo.usp_Sync_UpsertProductoMaestro", connForce)
                    {
                        CommandType = CommandType.StoredProcedure,
                        CommandTimeout = 60
                    };
                    cmd.Parameters.AddWithValue("@ID_Producto_Origen", idProdOrigen);
                    cmd.Parameters.AddWithValue("@CodigoProducto", r.GetString(1));
                    cmd.Parameters.AddWithValue("@NombreProducto", r.GetString(2));
                    cmd.Parameters.AddWithValue("@DescripcionProducto", r.GetString(2));
                    cmd.Parameters.AddWithValue("@EstadoProducto", r.GetBoolean(3));
                    cmd.Parameters.AddWithValue("@ID_Marca_Origen", r.GetInt32(4));
                    cmd.Parameters.AddWithValue("@CodigoMarca", r.GetString(5));
                    cmd.Parameters.AddWithValue("@NombreMarca", r.GetString(6));
                    cmd.Parameters.AddWithValue("@EstadoMarca", r.GetBoolean(7));
                    cmd.Parameters.AddWithValue("@ID_Linea_Origen", r.GetInt32(8));
                    cmd.Parameters.AddWithValue("@CodigoLinea", r.GetString(9));
                    cmd.Parameters.AddWithValue("@NombreLinea", r.GetString(10));
                    cmd.Parameters.AddWithValue("@EstadoLinea", r.GetBoolean(11));
                    cmd.Parameters.AddWithValue("@ID_Proveedor_Origen", r.GetInt32(12));
                    cmd.Parameters.AddWithValue("@CodigoProveedor", r.GetString(13));
                    cmd.Parameters.AddWithValue("@RazonSocialProveedor", r.GetString(14));
                    cmd.Parameters.AddWithValue("@RUCProveedor", r.GetString(15));
                    cmd.Parameters.AddWithValue("@EstadoProveedor", r.GetBoolean(16));
                    cmd.Parameters.AddWithValue("@ID_SubProveedor_Origen", r.GetInt32(17));
                    cmd.Parameters.AddWithValue("@NombreSubProveedor", r.GetString(18));
                    cmd.Parameters.AddWithValue("@EsInafecto", r.GetBoolean(19));
                    var pOut = new SqlParameter("@IDProductoGenerado", SqlDbType.Int) { Direction = ParameterDirection.Output };
                    cmd.Parameters.Add(pOut);

                    int reintentos = 0;
                    bool exito = false;
                    while (!exito && reintentos < 4)
                    {
                        try
                        {
                            await cmd.ExecuteNonQueryAsync(ct);
                            exito = true;
                            procesados++;
                        }
                        catch (SqlException sqlEx) when (sqlEx.Number == 1205 && reintentos < 3)
                        {
                            reintentos++;
                            _logger.LogInformation("Deadlock 1205 en producto ID {Id}. Reintentando ({Intento}/3)...", idProdOrigen, reintentos);
                            await Task.Delay(Random.Shared.Next(60, 200) * reintentos, ct);
                        }
                    }
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    errores++;
                    _logger.LogWarning(ex, "Error sincronizando producto ID {Id}", idProdOrigen);
                    await RegistrarLogAsync(_activeLoteId, "PRODUCTOS", "ERROR", idProdOrigen, null,
                        $"Error sincronizando producto: {ex.Message}", ex.ToString(), CancellationToken.None);
                    if (errores >= MaxErroresConsecutivosAutoStop && procesados == 0) break;
                }
            }

            return (procesados, errores);
        }

        private async Task<(int Procesados, int Errores)> ProcesarLoteUnidadesAsync(List<int> idsUnid, CancellationToken ct)
        {
            int procesados = 0, errores = 0;
            var inClause = string.Join(",", idsUnid);

            using var connAntiguo = new SqlConnection(_connectionStringAntiguo);
            await connAntiguo.OpenAsync(ct);

            var sql = $@"
                SELECT 
                    u.PKID AS ID_Unidad,
                    u.IDProductoServicio AS ID_Producto,
                    LTRIM(RTRIM(ISNULL(u.Codigo, ''))) AS CodigoUnidad,
                    LTRIM(RTRIM(ISNULL(u.Descripcion, ''))) AS NombreUnidad,
                    LTRIM(RTRIM(ISNULL(u.Abreviacion, 'UN'))) AS Abreviacion,
                    CAST(ISNULL(u.Base, 0) AS bit) AS EsBase,
                    CAST(ISNULL(u.Factor, 1) AS decimal(18,6)) AS Factor,
                    CAST(ISNULL(u.Peso, 0) AS decimal(10,4)) AS Peso,
                    CAST(ISNULL(u.Volumen, 0) AS decimal(12,6)) AS Volumen,
                    CAST(ISNULL(u.Largo, 0) AS decimal(10,4)) AS Largo,
                    CAST(ISNULL(u.Ancho, 0) AS decimal(10,4)) AS Ancho,
                    CAST(ISNULL(u.Alto, 0) AS decimal(10,4)) AS Alto,
                    CAST(ISNULL(u.Activo, 0) AS bit) AS Activo,
                    LTRIM(RTRIM(ISNULL(ps.Codigo, ''))) AS CodigoProducto
                FROM dbo.Unidad u WITH (NOLOCK)
                INNER JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = u.IDProductoServicio
                WHERE u.PKID IN ({inClause});";

            using var cmdRead = new SqlCommand(sql, connAntiguo) { CommandTimeout = 120 };
            using var r = await cmdRead.ExecuteReaderAsync(ct);

            using var connForce = new SqlConnection(_connectionStringForce);
            await connForce.OpenAsync(ct);

            while (await r.ReadAsync(ct))
            {
                int idUnidadOrigen = 0;
                try
                {
                    idUnidadOrigen = r.GetInt32(0);
                    using var cmd = new SqlCommand("dbo.usp_Sync_UpsertProductoUnidad", connForce)
                    {
                        CommandType = CommandType.StoredProcedure,
                        CommandTimeout = 60
                    };
                    cmd.Parameters.AddWithValue("@ID_Unidad_Origen", idUnidadOrigen);
                    cmd.Parameters.AddWithValue("@ID_Producto_Origen", r.GetInt32(1));
                    cmd.Parameters.AddWithValue("@CodigoUnidad", r.GetString(2));
                    cmd.Parameters.AddWithValue("@NombreUnidad", r.GetString(3));
                    cmd.Parameters.AddWithValue("@Abreviacion", r.GetString(4));
                    cmd.Parameters.AddWithValue("@EsUnidadBase", r.GetBoolean(5));
                    cmd.Parameters.AddWithValue("@Factor", r.GetDecimal(6));
                    cmd.Parameters.AddWithValue("@Peso", r.GetDecimal(7));
                    cmd.Parameters.AddWithValue("@Volumen", r.GetDecimal(8));
                    cmd.Parameters.AddWithValue("@Largo", r.GetDecimal(9));
                    cmd.Parameters.AddWithValue("@Ancho", r.GetDecimal(10));
                    cmd.Parameters.AddWithValue("@Alto", r.GetDecimal(11));
                    cmd.Parameters.AddWithValue("@Estado", r.GetBoolean(12));
                    cmd.Parameters.AddWithValue("@CodigoProducto", r.GetString(13));

                    int reintentos = 0;
                    bool exito = false;
                    while (!exito && reintentos < 4)
                    {
                        try
                        {
                            await cmd.ExecuteNonQueryAsync(ct);
                            exito = true;
                            procesados++;
                        }
                        catch (SqlException sqlEx) when (sqlEx.Number == 1205 && reintentos < 3)
                        {
                            reintentos++;
                            _logger.LogInformation("Deadlock 1205 en unidad ID {Id}. Reintentando ({Intento}/3)...", idUnidadOrigen, reintentos);
                            await Task.Delay(Random.Shared.Next(60, 200) * reintentos, ct);
                        }
                    }
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    errores++;
                    _logger.LogWarning(ex, "Error sincronizando unidad ID {Id}", idUnidadOrigen);
                    await RegistrarLogAsync(_activeLoteId, "PRODUCTOS_UNIDADES", "ERROR", idUnidadOrigen, null,
                        $"Error sincronizando unidad: {ex.Message}", ex.ToString(), CancellationToken.None);
                    if (errores >= MaxErroresConsecutivosAutoStop && procesados == 0) break;
                }
            }

            return (procesados, errores);
        }

        private async Task<(int Procesados, int Errores)> ProcesarLoteCatalogosAsync(List<int> idsItemsPort, CancellationToken ct)
        {
            int procesados = 0, errores = 0;
            var inClause = string.Join(",", idsItemsPort);

            using var connAntiguo = new SqlConnection(_connectionStringAntiguo);
            await connAntiguo.OpenAsync(ct);

            var sql = $@"
                SELECT 
                    ip.IDPortafolioProducto,
                    LTRIM(RTRIM(ISNULL(pp.Codigo, ''))) AS CodigoPortafolio,
                    LTRIM(RTRIM(ISNULL(pp.Nombre, ''))) AS NombrePortafolio,
                    LTRIM(RTRIM(ISNULL(pp.Observacion, ''))) AS ObservacionPortafolio,
                    CAST(ISNULL(pp.Activo, 1) AS bit) AS EstadoPortafolio,
                    ip.IDProducto,
                    LTRIM(RTRIM(ISNULL(ps.Codigo, ISNULL(ip.Codigo, '')))) AS CodigoProducto,
                    LTRIM(RTRIM(ISNULL(ps.Descripcion, ''))) AS NombreProducto,
                    CAST(ISNULL(ps.Activo, 0) AS bit) AS EstadoProducto
                FROM dbo.ItemPortafolioProductoProducto ip WITH (NOLOCK)
                INNER JOIN dbo.PortafolioProducto pp WITH (NOLOCK) ON pp.PKID = ip.IDPortafolioProducto
                LEFT JOIN dbo.ProductoServicio ps WITH (NOLOCK) ON ps.PKID = ip.IDProducto
                WHERE pp.Activo = 1
                  AND ip.PKID IN ({inClause});";

            using var cmdRead = new SqlCommand(sql, connAntiguo) { CommandTimeout = 120 };
            using var r = await cmdRead.ExecuteReaderAsync(ct);

            using var connForce = new SqlConnection(_connectionStringForce);
            await connForce.OpenAsync(ct);

            const string sqlUpsertCatalogoProdDirecto = @"
                DECLARE @IDCat int, @IDProd int;
                SELECT TOP 1 @IDCat = ID FROM dbo.ctg_Catalogo WHERE (IDExtra = @IDPort OR Codigo = @CodPort) AND Eliminado = 0;
                SELECT TOP 1 @IDProd = ID FROM dbo.prd_Producto WHERE (IDExtra = @IDProdEx OR Codigo = @CodProd) AND Eliminado = 0;

                IF @IDCat IS NULL AND @CodPort <> ''
                BEGIN
                    INSERT INTO dbo.ctg_Catalogo (Codigo, Nombre, Descripcion, Estado, FechaCreacion, FechaModificacion, IDExtra, Eliminado)
                    VALUES (@CodPort, @NomPort, @ObsPort, @EstadoPort, GETDATE(), GETDATE(), @IDPort, 0);
                    SET @IDCat = SCOPE_IDENTITY();
                END

                IF @IDProd IS NULL AND @CodProd <> ''
                BEGIN
                    DECLARE @IDMarcaDef int, @IDLineaDef int, @IDCategoriaDef int, @IDProveedorDef int;
                    SELECT TOP 1 @IDMarcaDef = ID FROM dbo.prd_Marca WHERE Estado = 1 AND Eliminado = 0 ORDER BY ID;
                    SELECT TOP 1 @IDLineaDef = ID FROM dbo.prd_LineaProducto WHERE Estado = 1 ORDER BY ID;
                    SELECT TOP 1 @IDCategoriaDef = ID FROM dbo.prd_CategoriaProducto WHERE Estado = 1 ORDER BY ID;
                    SELECT TOP 1 @IDProveedorDef = ID FROM dbo.prd_Proveedor WHERE Estado = 1 AND Eliminado = 0 ORDER BY ID;

                    INSERT INTO dbo.prd_Producto (
                        Codigo, Nombre, Descripcion, IDMarca, IDCategoria, IDLinea, IDProveedor, Estado, Eliminado, IDExtra, FechaCreacion, FechaModificacion
                    )
                    VALUES (
                        @CodProd, ISNULL(NULLIF(@NomProd, ''), @CodProd), ISNULL(NULLIF(@NomProd, ''), @CodProd),
                        ISNULL(@IDMarcaDef, 1), ISNULL(@IDCategoriaDef, 1), ISNULL(@IDLineaDef, 1), ISNULL(@IDProveedorDef, 1),
                        @EstadoProd, 0, @IDProdEx, GETDATE(), GETDATE()
                    );
                    SET @IDProd = SCOPE_IDENTITY();
                END

                IF @IDCat IS NOT NULL AND @IDProd IS NOT NULL
                BEGIN
                    IF NOT EXISTS (SELECT 1 FROM dbo.ctg_CatalogoProducto WHERE IDCatalogo = @IDCat AND IDProducto = @IDProd)
                        INSERT INTO dbo.ctg_CatalogoProducto (IDCatalogo, IDProducto, Estado, FechaCreacion, FechaModificacion)
                        VALUES (@IDCat, @IDProd, 1, GETDATE(), GETDATE());
                    ELSE
                        UPDATE dbo.ctg_CatalogoProducto SET Estado = 1, FechaModificacion = GETDATE()
                        WHERE IDCatalogo = @IDCat AND IDProducto = @IDProd;

                    UPDATE dbo.prd_Producto SET IDExtra = @IDProdEx WHERE ID = @IDProd AND IDExtra IS NULL;
                    UPDATE dbo.ctg_Catalogo SET IDExtra = @IDPort WHERE ID = @IDCat AND IDExtra IS NULL;
                END";

            while (await r.ReadAsync(ct))
            {
                try
                {
                    using var cmd = new SqlCommand(sqlUpsertCatalogoProdDirecto, connForce) { CommandTimeout = 60 };
                    cmd.Parameters.AddWithValue("@IDPort", r.GetInt32(0));
                    cmd.Parameters.AddWithValue("@CodPort", r.GetString(1));
                    cmd.Parameters.AddWithValue("@NomPort", r.GetString(2));
                    cmd.Parameters.AddWithValue("@ObsPort", r.GetString(3));
                    cmd.Parameters.AddWithValue("@EstadoPort", r.GetBoolean(4));
                    cmd.Parameters.AddWithValue("@IDProdEx", r.GetInt32(5));
                    cmd.Parameters.AddWithValue("@CodProd", r.GetString(6));
                    cmd.Parameters.AddWithValue("@NomProd", r.IsDBNull(7) ? "" : r.GetString(7));
                    cmd.Parameters.AddWithValue("@EstadoProd", r.GetBoolean(8));

                    int reintentos = 0;
                    bool exito = false;
                    while (!exito && reintentos < 4)
                    {
                        try
                        {
                            await cmd.ExecuteNonQueryAsync(ct);
                            exito = true;
                            procesados++;
                        }
                        catch (SqlException sqlEx) when (sqlEx.Number == 1205 && reintentos < 3)
                        {
                            reintentos++;
                            await Task.Delay(Random.Shared.Next(60, 200) * reintentos, ct);
                        }
                    }
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    errores++;
                    _logger.LogWarning(ex, "Error sincronizando catálogo producto");
                    await RegistrarLogAsync(_activeLoteId, "PRODUCTOS_CATALOGOS", "ERROR", null, null,
                        $"Error sincronizando catálogo producto: {ex.Message}", ex.ToString(), CancellationToken.None);
                    if (errores >= MaxErroresConsecutivosAutoStop && procesados == 0) break;
                }
            }

            return (procesados, errores);
        }

        private sealed class EscalaOrigenItem
        {
            public int IdEscala { get; set; }
            public int IdUnidadItemLista { get; set; }
            public int IdItemLista { get; set; }
            public int IdListaPrecio { get; set; }
            public string NombreListaPrecio { get; set; } = "";
            public bool EstadoListaPrecio { get; set; }
            public int IdProducto { get; set; }
            public int IdUnidad { get; set; }
            public bool DesactivadoItem { get; set; }
            public bool Credito { get; set; }
            public bool Contado { get; set; }
            public bool PermiteVentaUnidad { get; set; }
            public decimal Desde { get; set; }
            public decimal Hasta { get; set; }
            public decimal Precio { get; set; }
            public decimal PrecioIncImpto { get; set; }
            public decimal UtilidadMonto { get; set; }
            public decimal UtilidadPorcentual { get; set; }
            public bool EsVigente { get; set; }
        }

        private async Task<(int Procesados, int Errores)> ProcesarLotePreciosEscalasAsync(List<int> idsEscalas, CancellationToken ct)
        {
            int procesados = 0, errores = 0;
            var inClause = string.Join(",", idsEscalas);
            var items = new List<EscalaOrigenItem>();

            using (var connAntiguo = new SqlConnection(_connectionStringAntiguo))
            {
                await connAntiguo.OpenAsync(ct);

                var sql = $@"
                    SELECT 
                        e.PKID AS ID_Escala,
                        uilp.PKID AS ID_UnidadItemLista,
                        ilp.PKID AS ID_ItemLista,
                        lp.PKID AS ID_ListaPrecio,
                        LTRIM(RTRIM(ISNULL(lp.Descripcion, ''))) AS NombreListaPrecio,
                        CAST(ISNULL(lp.Activo, 1) AS bit) AS EstadoListaPrecio,
                        ilp.IDProducto AS ID_Producto,
                        uilp.IDUnidad AS ID_Unidad,
                        CAST(ISNULL(ilp.Desactivado, 0) AS bit) AS DesactivadoItem,
                        CAST(ISNULL(ilp.Credito, 1) AS bit) AS Credito,
                        CAST(ISNULL(ilp.Contado, 1) AS bit) AS Contado,
                        CAST(ISNULL(uilp.Venta, 1) AS bit) AS PermiteVentaUnidad,
                        CAST(ISNULL(e.Desde, 0) AS decimal(18,4)) AS Desde,
                        CAST(ISNULL(e.Hasta, 999999) AS decimal(18,4)) AS Hasta,
                        CAST(ISNULL(e.Precio, 0) AS decimal(18,6)) AS Precio,
                        CAST(ISNULL(e.PrecioIncImpto, 0) AS decimal(18,6)) AS PrecioIncImpto,
                        CAST(ISNULL(e.UtilidadMonto, 0) AS decimal(18,6)) AS UtilidadMonto,
                        CAST(ISNULL(e.UtilidadPorcentual, 0) AS decimal(18,6)) AS UtilidadPorcentual,
                        CAST(ISNULL(e.EsVigente, 1) AS bit) AS EsVigente
                    FROM dbo.Escala e WITH (NOLOCK)
                    INNER JOIN dbo.UnidadItemListaPrecios uilp WITH (NOLOCK) ON uilp.PKID = e.IDUnidadItemListaPrecios
                    INNER JOIN dbo.ItemListaPrecios ilp WITH (NOLOCK) ON ilp.PKID = uilp.IDItemListaPrecios
                    INNER JOIN dbo.ListaPrecios lp WITH (NOLOCK) ON lp.PKID = ilp.IDListaPrecios
                    WHERE e.PKID IN ({inClause});";

                using var cmdRead = new SqlCommand(sql, connAntiguo) { CommandTimeout = 120 };
                using var r = await cmdRead.ExecuteReaderAsync(ct);
                while (await r.ReadAsync(ct))
                {
                    items.Add(new EscalaOrigenItem
                    {
                        IdEscala = r.GetInt32(0),
                        IdUnidadItemLista = r.GetInt32(1),
                        IdItemLista = r.GetInt32(2),
                        IdListaPrecio = r.GetInt32(3),
                        NombreListaPrecio = r.GetString(4),
                        EstadoListaPrecio = r.GetBoolean(5),
                        IdProducto = r.GetInt32(6),
                        IdUnidad = r.GetInt32(7),
                        DesactivadoItem = r.GetBoolean(8),
                        Credito = r.GetBoolean(9),
                        Contado = r.GetBoolean(10),
                        PermiteVentaUnidad = r.GetBoolean(11),
                        Desde = r.GetDecimal(12),
                        Hasta = r.GetDecimal(13),
                        Precio = r.GetDecimal(14),
                        PrecioIncImpto = r.GetDecimal(15),
                        UtilidadMonto = r.GetDecimal(16),
                        UtilidadPorcentual = r.GetDecimal(17),
                        EsVigente = r.GetBoolean(18)
                    });
                }
            }

            const string sqlDirectUpdate = @"
                DECLARE @IDTarget int;
                SELECT TOP 1 @IDTarget = ID FROM dbo.prc_PrecioEscala WHERE IDExtra = @ID_Escala_Origen AND Eliminado = 0 ORDER BY ID ASC;
                IF @IDTarget IS NULL
                    SELECT TOP 1 @IDTarget = ID FROM dbo.prc_PrecioEscala WHERE IDExtra = @ID_Escala_Origen ORDER BY ID ASC;

                IF @IDTarget IS NOT NULL
                BEGIN
                    UPDATE dbo.prc_PrecioEscala
                    SET Precio = @Precio,
                        PrecioIncImpto = @PrecioIncImpto,
                        UtilidadMonto = @UtilidadMonto,
                        UtilidadPorcentual = @UtilidadPorcentual,
                        Desde = @Desde,
                        Hasta = @Hasta,
                        Esvigente = @EsVigente,
                        Eliminado = 0,
                        FechaUltimaModificacion = GETDATE(),
                        FechaModificacion = GETDATE()
                    WHERE ID = @IDTarget;

                    -- Desactivar cualquier gemelo duplicado con el mismo IDExtra
                    UPDATE dbo.prc_PrecioEscala
                    SET Eliminado = 1, Esvigente = 0, FechaModificacion = GETDATE()
                    WHERE IDExtra = @ID_Escala_Origen AND ID <> @IDTarget AND Eliminado = 0;
                END;";

            using var connForce = new SqlConnection(_connectionStringForce);
            await connForce.OpenAsync(ct);

            using var cmdUpd = new SqlCommand(sqlDirectUpdate, connForce) { CommandTimeout = 30 };
            cmdUpd.Parameters.Add("@ID_Escala_Origen", SqlDbType.Int);
            cmdUpd.Parameters.Add("@Precio", SqlDbType.Decimal); cmdUpd.Parameters["@Precio"].Precision = 18; cmdUpd.Parameters["@Precio"].Scale = 6;
            cmdUpd.Parameters.Add("@PrecioIncImpto", SqlDbType.Decimal); cmdUpd.Parameters["@PrecioIncImpto"].Precision = 18; cmdUpd.Parameters["@PrecioIncImpto"].Scale = 6;
            cmdUpd.Parameters.Add("@UtilidadMonto", SqlDbType.Decimal); cmdUpd.Parameters["@UtilidadMonto"].Precision = 18; cmdUpd.Parameters["@UtilidadMonto"].Scale = 6;
            cmdUpd.Parameters.Add("@UtilidadPorcentual", SqlDbType.Decimal); cmdUpd.Parameters["@UtilidadPorcentual"].Precision = 18; cmdUpd.Parameters["@UtilidadPorcentual"].Scale = 6;
            cmdUpd.Parameters.Add("@Desde", SqlDbType.Decimal); cmdUpd.Parameters["@Desde"].Precision = 18; cmdUpd.Parameters["@Desde"].Scale = 4;
            cmdUpd.Parameters.Add("@Hasta", SqlDbType.Decimal); cmdUpd.Parameters["@Hasta"].Precision = 18; cmdUpd.Parameters["@Hasta"].Scale = 4;
            cmdUpd.Parameters.Add("@EsVigente", SqlDbType.Bit);
            cmdUpd.Prepare();

            foreach (var it in items)
            {
                try
                {
                    if (connForce.State != ConnectionState.Open)
                    {
                        await connForce.OpenAsync(ct);
                    }

                    cmdUpd.Parameters["@ID_Escala_Origen"].Value = it.IdEscala;
                    cmdUpd.Parameters["@Precio"].Value = it.Precio;
                    cmdUpd.Parameters["@PrecioIncImpto"].Value = it.PrecioIncImpto;
                    cmdUpd.Parameters["@UtilidadMonto"].Value = it.UtilidadMonto;
                    cmdUpd.Parameters["@UtilidadPorcentual"].Value = it.UtilidadPorcentual;
                    cmdUpd.Parameters["@Desde"].Value = it.Desde;
                    cmdUpd.Parameters["@Hasta"].Value = it.Hasta;
                    cmdUpd.Parameters["@EsVigente"].Value = it.EsVigente;

                    int reintentosUpd = 0;
                    int rowsUpdated = 0;
                    while (reintentosUpd < 4)
                    {
                        try
                        {
                            rowsUpdated = await cmdUpd.ExecuteNonQueryAsync(ct);
                            break;
                        }
                        catch (SqlException sqlEx) when (sqlEx.Number == 1205 && reintentosUpd < 3)
                        {
                            reintentosUpd++;
                            await Task.Delay(Random.Shared.Next(60, 200) * reintentosUpd, ct);
                        }
                    }

                    if (rowsUpdated > 0)
                    {
                        procesados++;
                        continue; // Actualizado con éxito inmediato en BDForceGVD
                    }

                    // 2. Si no existía por IDExtra, invocar SP para crear la estructura completa
                    using (var cmd = new SqlCommand("dbo.usp_Sync_UpsertPrecioEscala", connForce))
                    {
                        cmd.CommandType = CommandType.StoredProcedure;
                        cmd.CommandTimeout = 60;
                        cmd.Parameters.AddWithValue("@ID_Escala_Origen", it.IdEscala);
                        cmd.Parameters.AddWithValue("@ID_UnidadItemLista_Origen", it.IdUnidadItemLista);
                        cmd.Parameters.AddWithValue("@ID_ItemLista_Origen", it.IdItemLista);
                        cmd.Parameters.AddWithValue("@ID_ListaPrecio_Origen", it.IdListaPrecio);
                        cmd.Parameters.AddWithValue("@NombreListaPrecio", it.NombreListaPrecio);
                        cmd.Parameters.AddWithValue("@EstadoListaPrecio", it.EstadoListaPrecio);
                        cmd.Parameters.AddWithValue("@ID_Producto_Origen", it.IdProducto);
                        cmd.Parameters.AddWithValue("@ID_Unidad_Origen", it.IdUnidad);
                        cmd.Parameters.AddWithValue("@DesactivadoItem", it.DesactivadoItem);
                        cmd.Parameters.AddWithValue("@Credito", it.Credito);
                        cmd.Parameters.AddWithValue("@Contado", it.Contado);
                        cmd.Parameters.AddWithValue("@PermiteVentaUnidad", it.PermiteVentaUnidad);
                        cmd.Parameters.AddWithValue("@Desde", it.Desde);
                        cmd.Parameters.AddWithValue("@Hasta", it.Hasta);
                        cmd.Parameters.AddWithValue("@Precio", it.Precio);
                        cmd.Parameters.AddWithValue("@PrecioIncImpto", it.PrecioIncImpto);
                        cmd.Parameters.AddWithValue("@UtilidadMonto", it.UtilidadMonto);
                        cmd.Parameters.AddWithValue("@UtilidadPorcentual", it.UtilidadPorcentual);
                        cmd.Parameters.AddWithValue("@EsVigente", it.EsVigente);

                        int reintentos = 0;
                        bool exito = false;
                        while (!exito && reintentos < 4)
                        {
                            try
                            {
                                await cmd.ExecuteNonQueryAsync(ct);
                                exito = true;
                                procesados++;
                            }
                            catch (SqlException sqlEx) when (sqlEx.Number == 1205 && reintentos < 3)
                            {
                                reintentos++;
                                await Task.Delay(Random.Shared.Next(60, 200) * reintentos, ct);
                            }
                        }
                    }
                }
                catch (OperationCanceledException) { throw; }
                catch (Exception ex)
                {
                    errores++;
                    _logger.LogWarning(ex, "Error sincronizando escala precio ID {Id}", it.IdEscala);
                    await RegistrarLogAsync(_activeLoteId, "PRODUCTOS_PRECIOS", "ERROR", it.IdEscala, null,
                        $"Error sincronizando escala precio: {ex.Message}", ex.ToString(), CancellationToken.None);
                    if (errores >= MaxErroresConsecutivosAutoStop && procesados == 0) break;
                }
            }

            return (procesados, errores);
        }

        private async Task RegistrarInicioLoteAsync(SyncTransaccionDto t, CancellationToken ct)
        {
            try
            {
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
                _logger.LogWarning(ex, "No se pudo registrar inicio de lote en sync_TransaccionLote para productos.");
            }
        }

        private async Task ActualizarProgresoLoteAsync(SyncTransaccionDto t, int procesados, int errores, CancellationToken ct)
        {
            try
            {
                using var conn = new SqlConnection(_connectionStringForce);
                await conn.OpenAsync(ct);

                const string sql = @"
                    UPDATE dbo.sync_TransaccionLote
                    SET TotalEscaneados = @TotalEscaneados,
                        TotalNuevos = @TotalNuevos,
                        TotalModificados = @TotalModificados,
                        TotalErrores = @TotalErrores
                    WHERE LoteId = @LoteId;";

                using var cmd = new SqlCommand(sql, conn);
                cmd.Parameters.AddWithValue("@LoteId", t.LoteId);
                cmd.Parameters.AddWithValue("@TotalEscaneados", t.TotalEscaneados);
                cmd.Parameters.AddWithValue("@TotalNuevos", t.TotalNuevos);
                cmd.Parameters.AddWithValue("@TotalModificados", procesados);
                cmd.Parameters.AddWithValue("@TotalErrores", errores);
                await cmd.ExecuteNonQueryAsync(ct);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "No se pudo actualizar progreso en sync_TransaccionLote.");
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
                _logger.LogWarning(ex, "No se pudo registrar fin de lote en sync_TransaccionLote para productos.");
            }
        }

        public async Task RegistrarLogAsync(Guid? loteId, string entidad, string nivel, int? idOrigen, string? codigo, string mensaje, string? detalle, CancellationToken ct = default)
        {
            try
            {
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
                _logger.LogWarning(ex, "No se pudo registrar log en sync_Log para productos.");
            }
        }
    }
}
