using System.Data;
using Dapper;
using Dapper.Extensions.PostgreSql;
using Keycloak.AuthServices.Authentication;
using Keycloak.AuthServices.Common;
using Newtonsoft.Json;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);

var services = builder.Services;
services.AddCors();
builder.Logging.SetMinimumLevel(LogLevel.Trace);

var apiDbConnectionString = Environment.GetEnvironmentVariable("API_DB_CS");
var apiKeycloakUrl = Environment.GetEnvironmentVariable("API_KEYCLOAK_URL");
var apiKeycloakRealm = Environment.GetEnvironmentVariable("API_KEYCLOAK_REALM");
var apiKeycloakClientId = Environment.GetEnvironmentVariable("API_KEYCLOAK_CLIENT_ID");
var apiKeycloakSecret = Environment.GetEnvironmentVariable("API_KEYCLOAK_SECRET");


services.AddKeycloakWebApiAuthentication(builder.Configuration, o =>
{
    o.TokenValidationParameters.ValidIssuer = "http://localhost:8080/realms/reports-realm";
    o.TokenValidationParameters.ValidateIssuer = true;
});
services.AddAuthorization();

services.AddDapperForPostgreSQL();

var app = builder.Build();

app.Logger.LogInformation(JsonConvert.SerializeObject(builder.Configuration.GetKeycloakOptions<KeycloakAuthenticationOptions>()));
app.UseCors(o =>  o.AllowAnyOrigin().AllowAnyMethod().AllowAnyHeader());

app.UseAuthentication();
app.UseAuthorization();

app.MapGet("/reports", async(HttpContext context) =>
{
    var logger = context.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger("Reports");
    
    if (!context.User.HasClaim(x => x.Type == "preferred_username"))
    {
        logger.LogWarning("Нет клейма username");
        return Results.Unauthorized();
    }
    
    var username = context.User.Claims.First(x => x.Type == "preferred_username").Value;
    
    try
    {
        var reports = await GetReports(context, username, logger);
        return Results.Ok(reports);
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "Ошибка ({Username})", username);
        return Results.Problem("Ошибка при запросе отчета");
    }
}).RequireAuthorization();

async Task<List<dynamic>> GetReports(HttpContext context, string username, ILogger logger)
{
    if (string.IsNullOrEmpty(apiDbConnectionString))
    {
        throw new InvalidOperationException("Отсутствует строка подключения к бд");
    }

    var connection = new NpgsqlConnection(apiDbConnectionString);
    try
    {
        logger.LogInformation("Open connection..");
        connection.Open();
        
        var sql = @"
SELECT *
FROM public.""UsersTelemetry"" ut
WHERE LOWER(ut.""Username"") = @username";

        logger.LogInformation("username: {Username}", username);
        var reports = (await connection.QueryAsync<dynamic>(sql, new { username })).ToList();
        logger.LogInformation("Результат - {Count} строк", reports.Count);
        
        return reports;
    }
    catch (Exception ex)
    {
        logger.LogError(ex, "Ошибка ({Username})", username);
        throw;
    }
    finally
    {
        if (connection.State == ConnectionState.Open)
        {
            connection.Close();
        }
    }
};

app.Run();
