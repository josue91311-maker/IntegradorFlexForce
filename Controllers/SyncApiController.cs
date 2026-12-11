using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using IntegradorFlexForce.Models;
using IntegradorFlexForce.Services;

namespace IntegradorFlexForce.Controllers
{
    [ApiController]
    [Route("api/sync")]
    public class SyncApiController : ControllerBase
    {
        private readonly SyncEngine _syncEngine;
        private readonly SyncProductosEngine _syncProductosEngine;
        private readonly SyncVendedoresEngine _syncVendedoresEngine;
        private readonly SyncStockEngine _syncStockEngine;
        private readonly SyncPedidosEngine _syncPedidosEngine;
        private readonly SyncComprobantesEngine _syncComprobantesEngine;
        private readonly TraddeUpdateEngine _traddeUpdateEngine;
        private readonly SyncBackgroundWorker _backgroundWorker;
        private readonly IConfiguration _configuration;
        private readonly IHostEnvironment _env;

        public SyncApiController(
            SyncEngine syncEngine, 
            SyncProductosEngine syncProductosEngine, 
            SyncVendedoresEngine syncVendedoresEngine,
            SyncStockEngine syncStockEngine,
            SyncPedidosEngine syncPedidosEngine,
            SyncComprobantesEngine syncComprobantesEngine,
            TraddeUpdateEngine traddeUpdateEngine,
            SyncBackgroundWorker backgroundWorker,
            IConfiguration configuration,
            IHostEnvironment env)
        {
            _syncEngine = syncEngine;
            _syncProductosEngine = syncProductosEngine;
            _syncVendedoresEngine = syncVendedoresEngine;
            _syncStockEngine = syncStockEngine;
            _syncPedidosEngine = syncPedidosEngine;
            _syncComprobantesEngine = syncComprobantesEngine;
            _traddeUpdateEngine = traddeUpdateEngine;
            _backgroundWorker = backgroundWorker;
            _configuration = configuration;
            _env = env;
        }

        [HttpGet("empresa-info")]
        public IActionResult GetEmpresaInfo()
        {
            string csAntiguo = _configuration.GetConnectionString("ERPAntiguo") ?? "";
            string csForce = _configuration.GetConnectionString("ForceGVD") ?? "";

            string bdFuente = "";
            string srvFuente = "";
            string bdDestino = "";
            string srvDestino = "";

            try
            {
                if (!string.IsNullOrWhiteSpace(csAntiguo))
                {
                    var bSrc = new SqlConnectionStringBuilder(csAntiguo);
                    bdFuente = bSrc.InitialCatalog;
                    srvFuente = bSrc.DataSource;
                }
            }
            catch { }

            try
            {
                if (!string.IsNullOrWhiteSpace(csForce))
                {
                    var bDst = new SqlConnectionStringBuilder(csForce);
                    bdDestino = bDst.InitialCatalog;
                    srvDestino = bDst.DataSource;
                }
            }
            catch { }

            string codigo = _configuration["EmpresaProfile:Codigo"] ?? "MIXTOS";
            string nombre = _configuration["EmpresaProfile:Nombre"] ?? "GVD Mixtos";
            string subtitulo = _configuration["EmpresaProfile:Subtitulo"] ?? $"{bdFuente} ➔ {bdDestino}";
            string colorPrimario = _configuration["EmpresaProfile:ColorPrimario"] ?? "#2563eb";
            string dataDirectory = _configuration["EmpresaProfile:DataDirectory"] ?? $"instancias_data/{codigo}";

            var snapTradde = _traddeUpdateEngine.ObtenerDashboardSnapshot();

            var instancias = _configuration.GetSection("EmpresaProfile:Instancias")
                .GetChildren()
                .Select(s => new
                {
                    codigo = s["Codigo"] ?? "",
                    nombre = s["Nombre"] ?? "",
                    puerto = int.TryParse(s["Puerto"], out int p) ? p : 5050,
                    color = s["Color"] ?? "#2563eb",
                    resumenBd = s["ResumenBd"] ?? ""
                })
                .Where(x => !string.IsNullOrWhiteSpace(x.codigo))
                .ToList();

            return Ok(new
            {
                codigo,
                nombre,
                subtitulo,
                colorPrimario,
                ambiente = _env.EnvironmentName,
                servidorFuente = srvFuente,
                bdFuente,
                servidorDestino = srvDestino,
                bdDestino,
                mongoDatabase = snapTradde.MongoDatabase,
                dataDirectory,
                instancias
            });
        }

        [HttpGet("status")]
        public async Task<IActionResult> GetStatus(CancellationToken ct)
        {
            var status = _syncEngine.GetStatus();
            var config = await _syncEngine.CargarConfiguracionAsync(ct);
            status.SincronizacionActiva = config.SincronizacionActiva;
            status.IntervaloMinutos = config.IntervaloMinutos;
            status.VentanaHoraria = $"{config.HoraInicioVentana} - {config.HoraFinVentana}";

            if (status.UltimaEjecucion == null)
            {
                var ultimosLotes = await _syncEngine.ObtenerUltimasTransaccionesAsync(1, ct);
                if (ultimosLotes.Count > 0)
                {
                    var ultimo = ultimosLotes[0];
                    status.UltimaEjecucion = ultimo.FechaFin ?? ultimo.FechaInicio;
                    status.UltimaDuracionSegundos = (double)(ultimo.DuracionSegundos ?? 0);
                    status.UltimoLoteProcesados = (ultimo.TotalNuevos + ultimo.TotalModificados > 0)
                        ? (ultimo.TotalNuevos + ultimo.TotalModificados)
                        : ultimo.TotalEscaneados;
                    status.UltimoLoteNuevos = ultimo.TotalNuevos;
                    status.UltimoLoteModificados = ultimo.TotalModificados;
                    status.UltimoLoteErrores = ultimo.TotalErrores;
                    if (status.EstadoActual == "EN_ESPERA" && ultimo.Estado == "EXITOSO")
                    {
                        status.EstadoActual = "COMPLETADO";
                        status.FaseDetalle = $"Lote #{ultimo.ID} finalizado con {status.UltimoLoteProcesados:N0} registros procesados ({ultimo.TotalErrores} errores).";
                    }
                }
            }

            return Ok(status);
        }

        [HttpGet("preview")]
        public async Task<IActionResult> PreviewCambios(CancellationToken ct)
        {
            try
            {
                var preview = await _syncEngine.AnalizarCambiosPendientesAsync(ct);
                return Ok(preview);
            }
            catch (Exception ex)
            {
                return StatusCode(500, new { message = "Error al analizar diferencias: " + ex.Message, detalle = ex.ToString() });
            }
        }

        [HttpPost("trigger")]
        public async Task<IActionResult> TriggerManual([FromQuery] string modo = "clientes", CancellationToken ct = default)
        {
            if (await _syncEngine.IsRunningAsync())
            {
                // Esperar hasta 15 segundos si el servicio de fondo está por finalizar su ciclo
                var swWait = System.Diagnostics.Stopwatch.StartNew();
                while (await _syncEngine.IsRunningAsync() && swWait.ElapsedMilliseconds < 15000)
                {
                    await Task.Delay(400, ct);
                }

                if (await _syncEngine.IsRunningAsync())
                {
                    return Conflict(new { message = "El servicio automático en segundo plano está sincronizando un lote. Espere unos segundos a que termine para iniciar el proceso manual." });
                }
            }

            if (modo == "zonas")
            {
                _ = Task.Run(() => _syncEngine.EjecutarSincronizacionZonasAsync("MANUAL", "PORTAL_WEB", CancellationToken.None));
                return Accepted(new { message = "Sincronización manual de Zonas y Rutas iniciada." });
            }
            else if (modo == "todo")
            {
                _ = Task.Run(() => _syncEngine.EjecutarSincronizacionClientesAsync("MANUAL", "PORTAL_WEB", incluirZonas: true, CancellationToken.None));
                return Accepted(new { message = "Sincronización completa (Clientes + Direcciones + Zonas) iniciada." });
            }
            else
            {
                _ = Task.Run(() => _syncEngine.EjecutarSincronizacionClientesAsync("MANUAL", "PORTAL_WEB", incluirZonas: false, CancellationToken.None));
                return Accepted(new { message = "Sincronización manual de Clientes y Direcciones iniciada." });
            }
        }

        [HttpPost("clientes/masivo-caracteristicas")]
        public async Task<IActionResult> SincronizarCaracteristicasMasivo([FromQuery] string? codigo = null, CancellationToken ct = default)
        {
            if (await _syncEngine.IsRunningAsync())
            {
                return Conflict(new { message = "El servicio de sincronización ya se encuentra en ejecución. Espere a que finalice para lanzar el proceso masivo." });
            }

            _ = Task.Run(() => _syncEngine.EjecutarSincronizacionCaracteristicasMasivoAsync("MANUAL_MASIVO", "PORTAL_WEB", codigo, CancellationToken.None));
            return Accepted(new { message = "Carga masiva de Características y Campos (Set-Based Fast Engine) iniciada en segundo plano." });
        }

        [HttpPost("zonas/masivo")]
        public async Task<IActionResult> SincronizarZonasMasivo([FromQuery] string? codigo = null, CancellationToken ct = default)
        {
            if (await _syncEngine.IsRunningAsync())
            {
                return Conflict(new { message = "El servicio de sincronización ya se encuentra en ejecución. Espere a que finalice para lanzar el proceso masivo." });
            }

            _ = Task.Run(() => _syncEngine.EjecutarSincronizacionZonasMasivoAsync("MANUAL_MASIVO", "PORTAL_WEB", codigo, CancellationToken.None));
            return Accepted(new { message = "Carga masiva de Rutas y Zonas (Set-Based Fast Engine) iniciada en segundo plano." });
        }

        [HttpPost("detener")]
        public IActionResult DetenerProceso([FromQuery] string modulo = "todos")
        {
            string mod = (modulo ?? "todos").Trim().ToLowerInvariant();
            bool detenido = false;
            var modulosDetenidos = new System.Collections.Generic.List<string>();

            if (mod == "clientes" || mod == "todos")
            {
                if (_syncEngine.SolicitarDetencion())
                {
                    detenido = true;
                    modulosDetenidos.Add("Clientes");
                }
            }
            if (mod == "productos" || mod == "todos")
            {
                if (_syncProductosEngine.SolicitarDetencion())
                {
                    detenido = true;
                    modulosDetenidos.Add("Productos");
                }
            }
            if (mod == "vendedores" || mod == "todos")
            {
                if (_syncVendedoresEngine.SolicitarDetencion())
                {
                    detenido = true;
                    modulosDetenidos.Add("Vendedores");
                }
            }
            if (mod == "stock" || mod == "todos")
            {
                if (_syncStockEngine.SolicitarDetencion())
                {
                    detenido = true;
                    modulosDetenidos.Add("Stock");
                }
            }

            if (!detenido)
            {
                return Ok(new { detenido = false, message = "No había ningún proceso activo en ejecución para detener en este módulo." });
            }

            return Ok(new
            {
                detenido = true,
                modulos = modulosDetenidos,
                message = $"Señal de detención enviada correctamente ({string.Join(", ", modulosDetenidos)}). Esperando cierre seguro del registro actual..."
            });
        }

        [HttpGet("config")]
        public async Task<IActionResult> GetConfig(CancellationToken ct)
        {
            var config = await _syncEngine.CargarConfiguracionAsync(ct);
            return Ok(config);
        }

        [HttpPost("config")]
        public async Task<IActionResult> SaveConfig([FromBody] SyncConfigDto config, CancellationToken ct)
        {
            await _syncEngine.GuardarConfiguracionAsync(config, ct);
            return Ok(new { message = "Configuración actualizada exitosamente." });
        }

        [HttpGet("logs")]
        public async Task<IActionResult> GetLogs([FromQuery] int top = 100, [FromQuery] string? nivel = null, [FromQuery] Guid? loteId = null, CancellationToken ct = default)
        {
            try
            {
                var logs = await _syncEngine.ObtenerUltimosLogsAsync(top, string.IsNullOrWhiteSpace(nivel) ? null : nivel, loteId, ct);
                return Ok(logs);
            }
            catch (Exception ex) when (ct.IsCancellationRequested || ex is OperationCanceledException || ex.Message.Contains("cancelada por el usuario"))
            {
                return Ok(new List<object>());
            }
        }

        [HttpGet("batches")]
        public async Task<IActionResult> GetBatches([FromQuery] int top = 50, CancellationToken ct = default)
        {
            try
            {
                var batches = await _syncEngine.ObtenerUltimasTransaccionesAsync(top, ct);
                return Ok(batches);
            }
            catch (Exception ex) when (ct.IsCancellationRequested || ex is OperationCanceledException || ex.Message.Contains("cancelada por el usuario"))
            {
                return Ok(new List<object>());
            }
        }

        // =========================================================================
        // ENDPOINTS DEL MÓDULO DE PRODUCTOS, CATÁLOGO Y PRECIOS
        // =========================================================================

        [HttpGet("productos/status")]
        public IActionResult GetProductosStatus()
        {
            return Ok(_syncProductosEngine.GetCurrentStatus());
        }

        [HttpGet("productos/preview")]
        public async Task<IActionResult> PreviewCambiosProductos(CancellationToken ct)
        {
            var preview = await _syncProductosEngine.AnalizarCambiosPendientesAsync(ct);
            return Ok(preview);
        }

        [HttpPost("productos/trigger")]
        public async Task<IActionResult> TriggerProductos([FromQuery] string subModulo = "TODOS", CancellationToken ct = default)
        {
            var current = _syncProductosEngine.GetCurrentStatus();
            if (current.IsRunning)
            {
                var swWait = System.Diagnostics.Stopwatch.StartNew();
                while (_syncProductosEngine.GetCurrentStatus().IsRunning && swWait.ElapsedMilliseconds < 15000)
                {
                    await Task.Delay(400, ct);
                }

                if (_syncProductosEngine.GetCurrentStatus().IsRunning)
                {
                    return Conflict(new { message = "El servicio automático en segundo plano está sincronizando Productos. Espere unos segundos a que termine para iniciar el proceso manual." });
                }
            }

            _ = Task.Run(() => _syncProductosEngine.EjecutarSincronizacionProductosAsync(subModulo.ToUpperInvariant(), "PORTAL_WEB", CancellationToken.None));
            return Accepted(new { message = $"Sincronización de Productos ({subModulo}) iniciada." });
        }

        // =========================================================================
        // ENDPOINTS DEL MÓDULO DE VENDEDORES Y EQUIPOS COMERCIALES
        // =========================================================================

        [HttpGet("vendedores/status")]
        public IActionResult GetVendedoresStatus()
        {
            return Ok(_syncVendedoresEngine.GetCurrentStatus());
        }

        [HttpGet("vendedores/preview")]
        public async Task<IActionResult> PreviewCambiosVendedores(CancellationToken ct)
        {
            var preview = await _syncVendedoresEngine.AnalizarCambiosPendientesAsync(ct);
            return Ok(preview);
        }

        [HttpPost("vendedores/trigger")]
        public async Task<IActionResult> TriggerVendedores(CancellationToken ct = default)
        {
            var current = _syncVendedoresEngine.GetCurrentStatus();
            if (current.IsRunning)
            {
                var swWait = System.Diagnostics.Stopwatch.StartNew();
                while (_syncVendedoresEngine.GetCurrentStatus().IsRunning && swWait.ElapsedMilliseconds < 15000)
                {
                    await Task.Delay(400, ct);
                }

                if (_syncVendedoresEngine.GetCurrentStatus().IsRunning)
                {
                    return Conflict(new { message = "El servicio automático en segundo plano está sincronizando Vendedores. Espere unos segundos a que termine para iniciar el proceso manual." });
                }
            }

            _ = Task.Run(() => _syncVendedoresEngine.EjecutarSincronizacionVendedoresAsync("MANUAL", "PORTAL_WEB", CancellationToken.None));
            return Accepted(new { message = "Sincronización del Módulo de Vendedores iniciada." });
        }

        // =========================================================================
        // ENDPOINTS DEL MÓDULO DE STOCK EN LÍNEA POR ALMACÉN
        // =========================================================================

        [HttpGet("stock/status")]
        public IActionResult GetStockStatus()
        {
            return Ok(_syncStockEngine.GetCurrentStatus());
        }

        [HttpGet("stock/preview")]
        public async Task<IActionResult> PreviewCambiosStock(CancellationToken ct)
        {
            var preview = await _syncStockEngine.AnalizarCambiosPendientesAsync(ct);
            return Ok(preview);
        }

        [HttpPost("stock/trigger")]
        public async Task<IActionResult> TriggerStock(CancellationToken ct = default)
        {
            var current = _syncStockEngine.GetCurrentStatus();
            if (current.IsRunning)
            {
                var swWait = System.Diagnostics.Stopwatch.StartNew();
                while (_syncStockEngine.GetCurrentStatus().IsRunning && swWait.ElapsedMilliseconds < 15000)
                {
                    await Task.Delay(400, ct);
                }

                if (_syncStockEngine.GetCurrentStatus().IsRunning)
                {
                    return Conflict(new { message = "El servicio automático en segundo plano está sincronizando Stock. Espere unos segundos a que termine para iniciar el proceso manual." });
                }
            }

            _ = Task.Run(() => _syncStockEngine.EjecutarSincronizacionStockAsync("MANUAL", "PORTAL_WEB", CancellationToken.None));
            return Accepted(new { message = "Sincronización del Módulo de Stock iniciada." });
        }

        // =========================================================================
        // ENDPOINTS DEL MÓDULO DE PEDIDOS (MIGRACIÓN CONTROLADA SIN TOCAR STOCK)
        // =========================================================================

        [HttpGet("pedidos/vendedores")]
        public async Task<IActionResult> GetVendedoresPedidos(CancellationToken ct)
        {
            var list = await _syncPedidosEngine.ObtenerVendedoresAsync(ct);
            return Ok(list);
        }

        [HttpPost("pedidos/consultar")]
        public async Task<IActionResult> ConsultarPedidos([FromBody] PedidoFiltroRequestDto filtro, CancellationToken ct)
        {
            var res = await _syncPedidosEngine.ConsultarYAlinearPedidosAsync(filtro, ct);
            return Ok(res);
        }

        [HttpGet("pedidos/status")]
        public IActionResult GetPedidosStatus()
        {
            return Ok(_syncPedidosEngine.GetStatus());
        }

        [HttpPost("pedidos/subir")]
        public IActionResult SubirPedidos([FromBody] PedidoSubidaRequestDto req)
        {
            if (_syncPedidosEngine.GetStatus().IsRunning)
                return Conflict(new { message = "Ya hay una carga de pedidos en ejecución. Espere a que termine." });

            if (req.IDsPedidosOrigen == null || req.IDsPedidosOrigen.Count == 0)
                return BadRequest(new { message = "Debe seleccionar al menos un pedido para subir." });

            _ = Task.Run(() => _syncPedidosEngine.EjecutarSubidaPedidosAsync(req.IDsPedidosOrigen, CancellationToken.None));
            return Accepted(new { message = $"Subida iniciada para {req.IDsPedidosOrigen.Count} pedido(s) con protección de stock." });
        }

        // =========================================================================
        // ENDPOINTS DEL MÓDULO DE COMPROBANTES (MIGRACIÓN CON CORRELATIVO EXACTO)
        // =========================================================================

        [HttpPost("comprobantes/consultar")]
        public async Task<IActionResult> ConsultarComprobantes([FromBody] ComprobanteFiltroRequestDto filtro, CancellationToken ct)
        {
            var res = await _syncComprobantesEngine.ConsultarYAlinearComprobantesAsync(filtro, ct);
            return Ok(res);
        }

        [HttpGet("comprobantes/status")]
        public IActionResult GetComprobantesStatus()
        {
            return Ok(_syncComprobantesEngine.GetStatus());
        }

        [HttpPost("comprobantes/subir")]
        public IActionResult SubirComprobantes([FromBody] ComprobanteSubidaRequestDto req)
        {
            if (_syncComprobantesEngine.GetStatus().IsRunning)
                return Conflict(new { message = "Ya hay una carga de comprobantes en ejecución. Espere a que termine." });

            if (req.IDsCpOrigen == null || req.IDsCpOrigen.Count == 0)
                return BadRequest(new { message = "Debe seleccionar al menos un comprobante para subir." });

            _ = Task.Run(() => _syncComprobantesEngine.EjecutarSubidaComprobantesAsync(req.IDsCpOrigen, CancellationToken.None));
            return Accepted(new { message = $"Subida iniciada para {req.IDsCpOrigen.Count} comprobante(s) con correlativo exacto." });
        }

        // =========================================================================
        // MONITOR DE AUTOMATIZACIÓN (TORRE DE CONTROL EN TIEMPO REAL)
        // =========================================================================

        [HttpGet("automation/monitor")]
        public async Task<IActionResult> GetAutomationMonitor(
            [FromQuery] string? entidad = null,
            [FromQuery] string? tipo = null,
            [FromQuery] string? estado = null,
            CancellationToken ct = default)
        {
            var config = await _syncEngine.CargarConfiguracionAsync(ct);
            var modulosVivos = _backgroundWorker.ObtenerEstadoVivoModulos(config);
            var monitor = await _syncEngine.ObtenerMonitorAutomatizacionAsync(
                modulosVivos,
                config.SincronizacionActiva,
                _backgroundWorker.GetLastHeartbeat(),
                entidad,
                tipo,
                estado,
                ct);

            return Ok(monitor);
        }

        // =========================================================================
        // MÓDULO TRADDEUPDATE (BDFORCEGVD -> MONGODB tradde-mixtos)
        // =========================================================================

        [HttpGet("tradde/dashboard")]
        public IActionResult GetTraddeDashboard()
        {
            return Ok(_traddeUpdateEngine.ObtenerDashboardSnapshot());
        }

        [HttpPost("tradde/test-conexion")]
        public async Task<IActionResult> TestTraddeConexion(CancellationToken ct)
        {
            var res = await _traddeUpdateEngine.ProbarConexionesAsync(ct);
            return Ok(res);
        }

        [HttpPost("tradde/ejecutar")]
        public IActionResult EjecutarTradde([FromBody] TraddeExecuteRequestDto req)
        {
            if (req == null)
                return BadRequest(new { message = "Solicitud de ejecución inválida." });

            var (encolados, mensaje) = _traddeUpdateEngine.EncolarEjecucion(req, "MANUAL");
            return Accepted(new { encolados, message = mensaje });
        }

        [HttpPost("tradde/cancelar-cola")]
        public IActionResult CancelarColaTradde()
        {
            int cancelados = _traddeUpdateEngine.LimpiarColaPendiente();
            return Ok(new { cancelados, message = cancelados > 0 ? $"Se cancelaron {cancelados} paso(s) en cola." : "No había pasos pendientes en cola." });
        }

        [HttpPost("tradde/config-global")]
        public IActionResult ActualizarConfigGlobalTradde([FromBody] TraddeUpdateGlobalRequestDto req)
        {
            if (req == null)
                return BadRequest(new { message = "Configuración inválida." });

            _traddeUpdateEngine.ActualizarConfigGlobal(req);
            return Ok(new { message = "Configuración global de TraddeUpdate guardada.", dashboard = _traddeUpdateEngine.ObtenerDashboardSnapshot() });
        }

        [HttpPost("tradde/programar-paso")]
        public IActionResult ProgramarPasoTradde([FromBody] TraddeStepScheduleConfigDto req)
        {
            if (req == null || string.IsNullOrWhiteSpace(req.StepKey))
                return BadRequest(new { message = "Debe especificar StepKey." });

            bool ok = _traddeUpdateEngine.ActualizarProgramacionPaso(req);
            if (!ok)
                return NotFound(new { message = $"No se encontró el paso '{req.StepKey}'." });

            return Ok(new { message = "Programación del paso actualizada.", dashboard = _traddeUpdateEngine.ObtenerDashboardSnapshot() });
        }

        [HttpPost("tradde/validar")]
        public async Task<IActionResult> ValidarTradde([FromBody] TraddeValidateRequestDto? req, CancellationToken ct)
        {
            var dashboard = await _traddeUpdateEngine.ValidarDiferenciasAsync(req, ct);
            return Ok(dashboard);
        }

        [HttpGet("tradde/logs")]
        public IActionResult ObtenerLogsTradde([FromQuery] string? fecha = null)
        {
            return Ok(_traddeUpdateEngine.ObtenerLogsPorFecha(fecha));
        }

        [HttpGet("tradde/logs/descargar")]
        public IActionResult DescargarLogTradde([FromQuery] string? fecha = null)
        {
            string fechaLabel = string.IsNullOrWhiteSpace(fecha) ? System.DateTime.Now.ToString("yyyy-MM-dd") : fecha.Trim();
            string contenido = _traddeUpdateEngine.GenerarTextoLogDescargable(fecha);
            var bytes = System.Text.Encoding.UTF8.GetBytes(contenido);
            return File(bytes, "text/plain; charset=utf-8", $"TraddeUpdate_Log_{fechaLabel}.txt");
        }

        [HttpDelete("tradde/logs")]
        public IActionResult LimpiarLogsTradde()
        {
            int borrados = _traddeUpdateEngine.LimpiarLogsDisco();
            return Ok(new { borrados, message = borrados > 0 ? $"Se eliminaron {borrados} archivo(s) de log." : "No había archivos de log guardados." });
        }
    }
}
