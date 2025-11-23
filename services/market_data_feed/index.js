/**
 * market_data_feed
 * Simula un feed de mercado (como un exchange).
 * Genera ticks aleatorios y los publica en un Topic Exchange
 * de RabbitMQ llamado 'market_ticks'.
 */

const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "localhost";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";

const ASSETS = ["BTC", "ETH", "EURUSD", "GOOGL"];

/**
 * Intenta conectarse a RabbitMQ. Si falla, reintenta cada 5 segundos.
 */
async function connectRabbitWithRetry() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;

  while (true) {
    try {
      console.log("[market_data_feed] Intentando conectar a RabbitMQ...");
      const conn = await amqp.connect(url);
      const channel = await conn.createChannel();
      await channel.assertExchange("market_ticks", "topic", { durable: false });
      console.log("[market_data_feed] ¡Conectado a RabbitMQ!");
      return { conn, channel };
    } catch (err) {
      console.error(
        "[market_data_feed] No se pudo conectar a RabbitMQ. Reintentando en 5s...",
        err.message
      );
      await new Promise((res) => setTimeout(res, 5000));
    }
  }
}

function generateTick(asset) {
  let price;
  if (asset === "BTC") {
    price = 10000 + Math.random() * 60000;
  } else {
    price = 10 + Math.random() * 2000;
  }
  return { asset, price: Number(price.toFixed(2)) };
}

async function main() {
  const { conn, channel } = await connectRabbitWithRetry();

  try {
    while (true) {
      for (const asset of ASSETS) {
        const tick = generateTick(asset);
        const routingKey = `ticks.crypto.${asset.toLowerCase()}`;

        channel.publish(
          "market_ticks",
          routingKey,
          Buffer.from(JSON.stringify(tick))
        );
        console.log("[market_data_feed] Tick enviado:", tick);
      }
      await new Promise((res) => setTimeout(res, 1000));
    }
  } catch (err) {
    console.error("[market_data_feed] Error de ejecución:", err);
  } finally {
    await conn.close();
  }
}

main().catch((err) => console.error("Error en market_data_feed:", err));
