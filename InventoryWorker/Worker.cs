using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace InventoryWorker;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private readonly IConfiguration _config;

    public Worker(ILogger<Worker> logger, IConfiguration config)
    {
        _logger = logger;
        _config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var factory = new ConnectionFactory
        {
            HostName = _config["RabbitMQ:Host"] ?? "localhost"
        };

        using var connection = await factory.CreateConnectionAsync();
        using var channel = await connection.CreateChannelAsync();

        await channel.ExchangeDeclareAsync("orders_exchange", ExchangeType.Fanout);

        var queue = await channel.QueueDeclareAsync();

        await channel.QueueBindAsync(
            queue: queue.QueueName,
            exchange: "orders_exchange",
            routingKey: ""
        );

        var consumer = new AsyncEventingBasicConsumer(channel);

        consumer.ReceivedAsync += async (_, ea) =>
        {
            var msg = Encoding.UTF8.GetString(ea.Body.ToArray());

            _logger.LogWarning(">>> [INVENTORY] Отримано: {msg}", msg);

            await Task.Delay(1000);

            _logger.LogWarning(">>> [INVENTORY] Товар зарезервовано на складі");

            await Task.CompletedTask;
        };

        await channel.BasicConsumeAsync(queue.QueueName, true, consumer);

        while (!stoppingToken.IsCancellationRequested)
            await Task.Delay(1000);
    }
}