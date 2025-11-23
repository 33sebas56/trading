/**
 * console_alert_worker
 * Consumidor de alertas (fanout).
 * Se suscribe al exchange 'console_alerts' y muestra un mensaje fuerte
 * en consola cada vez que llega una señal.
 */

const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";

async function main() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;
  const conn = await amqp.connect(url);
  const channel = await conn.createChannel();

  await channel.assertExchange("console_alerts", "fanout", { durable: false });

  const q = await channel.assertQueue("", { exclusive: true });
  await channel.bindQueue(q.queue, "console_alerts", "");

  console.log("[console_alert_worker] Esperando alertas...");

  channel.consume(
    q.queue,
    (msg) => {
      if (!msg) return;
      const signal = JSON.parse(msg.content.toString());
      const asset = signal.asset || "UNKNOWN";
      console.log(`*** ALERTA DE SISTEMA: SEÑAL DE COMPRA EN ${asset} ***`);
    },
    { noAck: true }
  );
}

main().catch((err) => console.error("Error en console_alert_worker:", err));
