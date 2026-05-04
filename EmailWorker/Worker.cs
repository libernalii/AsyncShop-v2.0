namespace EmailWorker;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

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
        string rabbitHost = _config["RabbitMQ:Host"] ?? "localhost";
        await Task.Delay(5000, stoppingToken);

        var factory = new ConnectionFactory { HostName = rabbitHost };
        using var connection = await factory.CreateConnectionAsync();
        using var channel = await connection.CreateChannelAsync(cancellationToken: stoppingToken);

        await channel.ExchangeDeclareAsync("orders_exchange", ExchangeType.Fanout);

       
        var queue = await channel.QueueDeclareAsync();

        await channel.QueueBindAsync(
            queue: queue.QueueName,
            exchange: "orders_exchange",
            routingKey: ""
        );

        await channel.QueueDeclareAsync(queue: "email_queue", durable: false, exclusive: false, autoDelete: false, arguments: null);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (model, ea) =>
        {
            try
            {
                var message = Encoding.UTF8.GetString(ea.Body.ToArray());

                _logger.LogWarning("Отримано: {Message}", message);
                _logger.LogWarning("Обробка email...");

                await Task.Delay(3000, stoppingToken);

                await channel.BasicAckAsync(ea.DeliveryTag, false);

                _logger.LogWarning("Email відправлено");
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Помилка обробки");
            }
        };

        await channel.BasicConsumeAsync(
            queue: "email_queue",
            autoAck: false,  
            consumer: consumer
        );
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(1000, stoppingToken);
        }
    }
}
