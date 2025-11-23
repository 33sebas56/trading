/**
 * analytics_engine
 * - Consume ticks de 'historical_ticks'.
 * - Mantiene una ventana de los últimos N precios por asset.
 * - Calcula una SMA y, si el precio actual > SMA * 1.03, genera una señal
 *   en el topic 'trading_signals'.
 */

const { Kafka } = require("kafkajs");

const KAFKA_BOOTSTRAP = process.env.KAFKA_BOOTSTRAP || "kafka:9092";
const WINDOW_SIZE = 3;
const THRESHOLD = 1.03;

async function main() {
  const kafka = new Kafka({ brokers: [KAFKA_BOOTSTRAP] });

  const consumer = kafka.consumer({ groupId: "analytics_engine_group" });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: "historical_ticks", fromBeginning: true });

  const priceHistory = {};

  console.log("[analytics_engine] Escuchando 'historical_ticks'...");

  await consumer.run({
    eachMessage: async ({ message }) => {
      const tick = JSON.parse(message.value.toString());
      const asset = (message.key || tick.asset || "UNKNOWN").toString();
      const price = Number(tick.price);

      if (!priceHistory[asset]) {
        priceHistory[asset] = [];
      }
      const arr = priceHistory[asset];
      arr.push(price);
      if (arr.length > WINDOW_SIZE) arr.shift();

      if (arr.length < WINDOW_SIZE) return;

      const sma = arr.reduce((acc, p) => acc + p, 0) / arr.length;

      if (price > sma * THRESHOLD) {
        const signal = {
          asset,
          signal: "BUY",
          reason: `Momentum Crossover (price ${price} > SMA ${sma.toFixed(2)})`
        };
        console.log("[analytics_engine] Señal generada:", signal);
        await producer.send({
          topic: "trading_signals",
          messages: [{ key: asset, value: JSON.stringify(signal) }]
        });
      }
    }
  });
}

main().catch((err) => console.error("Error en analytics_engine:", err));
