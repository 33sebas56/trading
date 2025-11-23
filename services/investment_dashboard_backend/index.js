/**
 * investment_dashboard_backend
 * - Sirve investment.html y assets estáticos (puerto 8082).
 * - Se conecta a Kafka y escucha el topic 'trading_signals'.
 * - Cada mensaje recibido se envía por WebSocket a los clientes.
 * - NO genera señales falsas ni de demo.
 */

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const { Kafka } = require("kafkajs");
const path = require("path");

const PORT = 8082;
const KAFKA_BOOTSTRAP = process.env.KAFKA_BOOTSTRAP || "kafka:9092";
const KAFKA_TOPIC =
  process.env.KAFKA_TRADING_SIGNALS_TOPIC || "trading_signals";

// --- Express: servir HTML/CSS/JS ---
const app = express();

app.use(express.static(path.join(__dirname, "public")));

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "investment.html"));
});

const server = http.createServer(app);

// --- WebSocket para enviar señales al navegador ---
const wss = new WebSocket.Server({ server });
const clients = new Set();

wss.on("connection", (ws) => {
  clients.add(ws);
  console.log("[investment_dashboard] Cliente conectado. Total:", clients.size);

  ws.on("close", () => {
    clients.delete(ws);
    console.log(
      "[investment_dashboard] Cliente desconectado. Total:",
      clients.size
    );
  });
});

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const ws of clients) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(data);
    }
  }
}

// --- Kafka: consumer con reintentos, sin demos ---
async function startKafkaConsumerWithRetry() {
  while (true) {
    const kafka = new Kafka({ brokers: [KAFKA_BOOTSTRAP] });
    const consumer = kafka.consumer({
      groupId: "investment_dashboard_group",
    });

    try {
      console.log(
        "[investment_dashboard] Intentando conectar a Kafka en",
        KAFKA_BOOTSTRAP
      );

      await consumer.connect();
      await consumer.subscribe({ topic: KAFKA_TOPIC, fromBeginning: false });

      console.log(
        "[investment_dashboard] Conectado a Kafka. Escuchando topic:",
        KAFKA_TOPIC
      );

      await consumer.run({
        eachMessage: async ({ message }) => {
          try {
            const raw = message.value.toString();
            const signal = JSON.parse(raw);

            // Si el producer no puso timestamp, lo añadimos para mostrar hora en el front
            if (!signal.timestamp) {
              signal.timestamp = Date.now();
            }

            console.log("[investment_dashboard] Señal recibida:", signal);
            broadcast(signal);
          } catch (err) {
            console.error(
              "[investment_dashboard] Error procesando mensaje Kafka:",
              err.message
            );
          }
        },
      });

      // Si consumer.run termina (por error interno), volvemos a intentar
      console.log(
        "[investment_dashboard] consumer.run terminó. Reintentando conexión en 5s..."
      );
      await consumer.disconnect();
      await new Promise((res) => setTimeout(res, 5000));
    } catch (err) {
      console.error(
        "[investment_dashboard] Error conectando/leyendo de Kafka:",
        err.message
      );
      try {
        await consumer.disconnect();
      } catch (_) {}
      await new Promise((res) => setTimeout(res, 5000));
    }
  }
}

// --- Arranque del servidor HTTP + WebSocket + Kafka ---
server.listen(PORT, () => {
  console.log(
    `[investment_dashboard] HTTP + WebSocket escuchando en puerto ${PORT}`
  );
  startKafkaConsumerWithRetry().catch((err) =>
    console.error(
      "[investment_dashboard] Error inesperado en consumer Kafka:",
      err
    )
  );
});
