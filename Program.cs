using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using IntegradorFlexForce.Services;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions
{
    Args = args,
    ContentRootPath = Directory.Exists(Path.Combine(AppContext.BaseDirectory, "wwwroot"))
        ? AppContext.BaseDirectory
        : Directory.GetCurrentDirectory()
});

// Soporte nativo tanto para consola (.bat) como para Servicio de Windows (evita Error 1053 y System32)
builder.Host.UseWindowsService();

// Servicios del Framework y API
builder.Services.AddControllers();

// Motor de Sincronización y Servicio de Fondo
builder.Services.AddSingleton<SyncEngine>();
builder.Services.AddSingleton<SyncProductosEngine>();
builder.Services.AddSingleton<SyncVendedoresEngine>();
builder.Services.AddSingleton<SyncStockEngine>();
builder.Services.AddSingleton<SyncPedidosEngine>();
builder.Services.AddSingleton<SyncComprobantesEngine>();
builder.Services.AddSingleton<TraddeUpdateEngine>();
builder.Services.AddSingleton<SyncBackgroundWorker>();
builder.Services.AddSingleton<TraddeUpdateBackgroundWorker>();
builder.Services.AddHostedService(sp => sp.GetRequiredService<SyncBackgroundWorker>());
builder.Services.AddHostedService(sp => sp.GetRequiredService<TraddeUpdateBackgroundWorker>());

// Habilitar CORS si se requiere acceso desde otra IP
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyOrigin().AllowAnyHeader().AllowAnyMethod();
    });
});

var app = builder.Build();

app.UseCors();
app.UseDefaultFiles();
app.UseStaticFiles();

app.MapControllers();

// Fallback al index.html del portal
app.MapFallbackToFile("index.html");

app.Run();
