📘 Projeto de Estudo – Kafka com .NET
📌 Objetivo do Projeto

Este projeto foi criado com o objetivo de estudar e validar a integração entre aplicações .NET e Apache Kafka, implementando um exemplo simples de:

Producer (Produtor de mensagens)

Consumer (Consumidor de mensagens)

Infraestrutura Kafka local via Docker

Interface de monitoramento via Confluent Control Center

O sistema permite enviar mensagens para um tópico Kafka e consumi-las em tempo real.

🧠 O que é Apache Kafka

O Apache Kafka é uma plataforma distribuída de streaming usada para:

processamento de eventos

comunicação entre microserviços

ingestão de dados em tempo real

pipelines de dados

Kafka funciona como um log distribuído de eventos, onde produtores enviam mensagens e consumidores leem essas mensagens.

🏗️ Arquitetura do Projeto

Arquitetura simplificada do ambiente:

.NET Application
     │
     │ Produce Message
     ▼
Kafka Broker (Docker)
     │
     │ Store Message
     ▼
Consumer (.NET)
     │
     ▼
Process Message

Control Center (UI)
     │
     ▼
Monitor Topics / Messages

📂 Estrutura do Projeto
Project-Kafka
│
├── Kafka
│   ├── Producer
│   │   └── KafkaProducer.cs
│   │
│   ├── Consumer
│   │   └── KafkaConsumer.cs
│
├── Program.cs
│
├── docker-compose.yml
│
└── README.md
⚙️ Infraestrutura – Docker

O Kafka é executado localmente usando Docker Compose.

Componentes:

Kafka Broker

Confluent Control Center

📄 docker-compose.yml
services:
  broker:
    image: confluentinc/cp-kafka:7.7.7
    container_name: kafka-broker
    hostname: broker
    ports:
      - "9092:9092"
    environment:
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_LISTENERS: "INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093"
      KAFKA_ADVERTISED_LISTENERS: "INTERNAL://broker:29092,EXTERNAL://localhost:9092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "INTERNAL"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@broker:9093"
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  control-center:
    image: confluentinc/cp-enterprise-control-center:7.7.7
    container_name: control-center
    depends_on:
      - broker
    ports:
      - "9021:9021"
    environment:
      CONTROL_CENTER_BOOTSTRAP_SERVERS: "broker:29092"
      PORT: 9021
🚀 Subindo o Ambiente

Para iniciar o Kafka:

docker compose up -d

Para verificar containers:

docker ps

Para ver logs:

docker logs kafka-broker
docker logs control-center
🌐 Interface Web (Control Center)

A interface de monitoramento pode ser acessada em:

http://localhost:9021

No Control Center é possível:

visualizar tópicos

visualizar mensagens

verificar consumers

verificar partitions

monitorar cluster

🧩 Implementação do Producer

O Producer é responsável por enviar mensagens para um tópico Kafka.

Classe KafkaProducer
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
        await _producer.ProduceAsync(
            _topic,
            new Message<Null, string> { Value = message });
    }
}
Fluxo do Producer
Application
   │
   ▼
KafkaProducer
   │
   ▼
ProduceAsync()
   │
   ▼
Kafka Topic
📥 Implementação do Consumer

O Consumer escuta um tópico Kafka e processa as mensagens.

Classe KafkaConsumer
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

    public void StartConsuming()
    {
        while (true)
        {
            var result = _consumer.Consume();
            Console.WriteLine(result.Message.Value);
        }
    }
}
🔄 Fluxo de Execução

1️⃣ O Producer envia uma mensagem.

Producer → Kafka Topic

2️⃣ O Kafka armazena a mensagem.

Kafka Topic → Partition → Log

3️⃣ O Consumer lê a mensagem.

Consumer → Consume()

4️⃣ A mensagem é processada.

📌 Conceitos Kafka Aprendidos

Durante a implementação foram explorados os seguintes conceitos:

Broker

Servidor Kafka responsável por armazenar mensagens.

Topic

Canal lógico onde as mensagens são publicadas.

Exemplo:

teste-kafka
Partition

Cada tópico pode ser dividido em partições para paralelismo.

Producer

Aplicação responsável por enviar mensagens.

Consumer

Aplicação responsável por ler mensagens.

Consumer Group

Grupo de consumidores que compartilham a leitura de um tópico.

🧪 Testando a Aplicação

Executar a aplicação .NET:

dotnet run

Enviar mensagens:

hello kafka

Resultado esperado:

Mensagem enviada
Mensagem recebida
📊 Observabilidade

As mensagens podem ser monitoradas no:

Control Center

localhost:9021
📚 Tecnologias Utilizadas

.NET

Confluent.Kafka

Apache Kafka

Docker

Docker Compose

Confluent Control Center

📈 Possíveis Evoluções do Projeto

Melhorias possíveis:

1️⃣ Serialização JSON

Enviar objetos em vez de strings.

OrderCreatedEvent
UserCreatedEvent
2️⃣ Retry e Dead Letter Queue

Para tratamento de erros.

3️⃣ Consumer com BackgroundService

Utilizar Worker Service.

4️⃣ Uso em Microservices

Kafka como barramento de eventos.

🎯 Conclusão

Este projeto demonstra uma implementação básica de mensageria com Apache Kafka em aplicações .NET, incluindo:

envio de mensagens

consumo de mensagens

execução local via Docker

monitoramento via Control Center

A implementação serve como base para estudos e para evoluir para arquiteturas de event-driven microservices.
