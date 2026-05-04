using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
var app = builder.Build();

app.Run("http://0.0.0.0:8080");

string dbConn = builder.Configuration.GetConnectionString("Postgres") ?? "";
string rabbitHost = builder.Configuration["RabbitMQ:Host"] ?? "localhost";

app.MapPost("/order", async (string itemName, string userEmail) =>
{
    try
    {
        using var conn = new NpgsqlConnection(dbConn);
        await conn.OpenAsync();
        using var cmd = new NpgsqlCommand("CREATE TABLE IF NOT EXISTS orders (id SERIAL PRIMARY KEY, item TEXT, email TEXT);" +
            "INSERT INTO orders (item, email) VALUES (@i, @e) RETURNING id;", conn);
        cmd.Parameters.AddWithValue("i", itemName);
        cmd.Parameters.AddWithValue("e", userEmail);
        var orderId = await cmd.ExecuteScalarAsync();

        var factory = new ConnectionFactory { HostName = rabbitHost };
        using var connection = await factory.CreateConnectionAsync();
        using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync(
            exchange: "orders_exchange",
            type: ExchangeType.Fanout
        );

        var message = JsonSerializer.Serialize(new
        {
            OrderId = orderId,
            Email = userEmail,
            Item = itemName
        });

        var body = Encoding.UTF8.GetBytes(message);

        await channel.BasicPublishAsync(
            exchange: "orders_exchange",
            routingKey: "",
            body: body
        );

        return Results.Ok($"Замовлення #{orderId} прийнято. Email буде надіслано згодом.");
    }
    catch (Exception ex)
    {
        return Results.Problem(ex.Message);
    }
});
app.MapGet("/health", async () =>
{
    try
    {
        using var conn = new NpgsqlConnection(dbConn);
        await conn.OpenAsync();

        return Results.Ok("DB is ready");
    }
    catch (Exception ex)
    {
        return Results.Problem($"DB not ready: {ex.Message}");
    }
});

app.Run();
