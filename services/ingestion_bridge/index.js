/**
 * ingestion_bridge
 * Puente entre RabbitMQ (Exchange 'market_ticks') y Kafka (topic 'historical_ticks').
 */

const amqp = require("amqplib");
const { Kafka } = require("kafkajs");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";
const KAFKA_BOOTSTRAP = process.env.KAFKA_BOOTSTRAP || "kafka:9092";

async function main() {
  const kafka = new Kafka({ brokers: [KAFKA_BOOTSTRAP] });
  const producer = kafka.producer();
  await producer.connect();


  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;
  const conn = await amqp.connect(url);
  const channel = await conn.createChannel();
  await channel.assertExchange("market_ticks", "topic", { durable: false });

  const q = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(q.queue, "market_ticks", "ticks.#");

  console.log("[ingestion_bridge] RabbitMQ → Kafka (historical_ticks)");

  channel.consume(
    q.queue,
    async (msg) => {
      if (!msg) return;
      const tick = JSON.parse(msg.content.toString());
      const asset = tick.asset || "UNKNOWN";
      console.log("[ingestion_bridge] Tick:", tick);

      await producer.send({
        topic: "historical_ticks",
        messages: [{ key: asset, value: JSON.stringify(tick) }]
      });
    },
    { noAck: true }
  );
}

main().catch((err) => console.error("Error en ingestion_bridge:", err));
