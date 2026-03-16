using Project_Kafka.Kafka.Consumer;
using Project_Kafka.Kafka.Producer;

var bootstrapServers = "localhost:9092";
var topic = "teste-kafka";

var producer = new KafkaProducer(bootstrapServers, topic);
var consumer = new KafkaConsumer(bootstrapServers, "grupo-teste", topic);

var cancellationTokenSource = new CancellationTokenSource();

Task.Run(() =>
{
    consumer.StartConsuming(cancellationTokenSource.Token);
});

Console.WriteLine("Digite uma mensagem para enviar ao Kafka.");
Console.WriteLine("Digite 'sair' para encerrar.");

while (true)
{
    var message = Console.ReadLine();

    if (message == "sair")
        break;

    await producer.SendMessageAsync(message);
}

cancellationTokenSource.Cancel();
producer.Dispose();