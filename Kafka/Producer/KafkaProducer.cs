using Confluent.Kafka;

namespace Project_Kafka.Kafka.Producer;

public class KafkaProducer
{
    private readonly IProducer<Null, string> _producer;
    private readonly string _topic;

    public KafkaProducer(string bootstrapServers, string topic)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = bootstrapServers
        };

        _producer = new ProducerBuilder<Null, string>(config).Build();
        _topic = topic;
    }

    public async Task SendMessageAsync(string message)
    {
        try
        {
            var result = await _producer.ProduceAsync(
                _topic,
                new Message<Null, string> { Value = message });

            Console.WriteLine($"Mensagem enviada:");
            Console.WriteLine($"Topic: {result.Topic}");
            Console.WriteLine($"Partition: {result.Partition}");
            Console.WriteLine($"Offset: {result.Offset}");
        }
        catch (ProduceException<Null, string> ex)
        {
            Console.WriteLine($"Erro ao enviar mensagem: {ex.Error.Reason}");
        }
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}