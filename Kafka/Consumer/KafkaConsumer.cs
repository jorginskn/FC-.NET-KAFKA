using Confluent.Kafka;

namespace Project_Kafka.Kafka.Consumer;

public class KafkaConsumer
{
    private readonly IConsumer<Ignore, string> _consumer;

    public KafkaConsumer(string bootstrapServers, string groupId, string topic)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = groupId,
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        _consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        _consumer.Subscribe(topic);
    }

    public void StartConsuming(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var result = _consumer.Consume(cancellationToken);

                Console.WriteLine($"Mensagem recebida: {result.Message.Value}");
            }
        }
        catch (OperationCanceledException)
        {
            Console.WriteLine("Consumer encerrado.");
        }
        finally
        {
            _consumer.Close();
        }
    }
}