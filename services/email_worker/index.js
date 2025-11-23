/**
 * email_worker
 * Worker que simula el envío de emails.
 * Lee señales de la cola 'email_queue' y las imprime como si fueran emails.
 */

const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";  
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";   


async function main() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;
  const conn = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertQueue("email_queue", { durable: false });

  console.log("[email_worker] Esperando mensajes en 'email_queue'...");

  channel.consume(
    "email_queue",
    (msg) => {
      if (!msg) return;
      const signal = JSON.parse(msg.content.toString());
      const asset = signal.asset || "UNKNOWN";
      console.log(
        `[email_worker] ENVIANDO EMAIL: Momento de invertir! Señal de COMPRA para ${asset}`
      );
      channel.ack(msg);
    },
    { noAck: false }
  );
}

main().catch((err) => console.error("Error en email_worker:", err));
