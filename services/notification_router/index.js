/**
 * notification_router
 * - Consume señales de Kafka (topic 'trading_signals').
 * - Las convierte en tareas de notificación:
 *    * Encola un mensaje en 'email_queue' (RabbitMQ).
 *    * Publica en un Exchange fanout 'console_alerts'.
 */

const { Kafka } = require("kafkajs");
const amqp = require("amqplib");

const KAFKA_BOOTSTRAP = process.env.KAFKA_BOOTSTRAP || "kafka:9092";
const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";

async function main() {
  const kafka = new Kafka({ brokers: [KAFKA_BOOTSTRAP] });
  const consumer = kafka.consumer({ groupId: "notification_router_group" });

  await consumer.connect();
  await consumer.subscribe({ topic: "trading_signals", fromBeginning: true });

  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;
  const conn = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertQueue("email_queue", { durable: false });
  await channel.assertExchange("console_alerts", "fanout", { durable: false });

  console.log("[notification_router] Kafka → RabbitMQ (email_queue + console_alerts)");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const signal = JSON.parse(message.value.toString());
      console.log("[notification_router] Señal recibida:", signal);

      channel.sendToQueue("email_queue", Buffer.from(JSON.stringify(signal)));

      channel.publish("console_alerts", "", Buffer.from(JSON.stringify(signal)));
    }
  });
}

main().catch((err) => console.error("Error en notification_router:", err));
