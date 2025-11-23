/**
 * live_dashboard_backend
 * - Consume ticks de RabbitMQ (Exchange 'market_ticks').
 * - Expone un servidor HTTP (Express) en el puerto 8081.
 * - Sirve el HTML / (live_ticker.html) y archivos estáticos.
 * - Mantiene conexiones WebSocket y reenvía los ticks a todos
 *   los clientes conectados (broadcast).
 */

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const amqp = require("amqplib");

const RABBITMQ_HOST = process.env.RABBITMQ_HOST || "rabbitmq";
const RABBITMQ_USER = process.env.RABBITMQ_USER || "user";
const RABBITMQ_PASS = process.env.RABBITMQ_PASS || "pass";
const PORT = 8081;

const app = express();
app.use(express.static("public"));

app.get("/", (req, res) => {
  res.sendFile(__dirname + "/public/live_ticker.html");
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });
const clients = new Set();

wss.on("connection", (ws) => {
  clients.add(ws);
  console.log("[live_dashboard_backend] Cliente conectado. Total:", clients.size);

  ws.on("close", () => {
    clients.delete(ws);
    console.log(
      "[live_dashboard_backend] Cliente desconectado. Total:", 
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

/**
 * Conecta a RabbitMQ con reintentos.
 */
async function startRabbitConsumerWithRetry() {
  const url = `amqp://${RABBITMQ_USER}:${RABBITMQ_PASS}@${RABBITMQ_HOST}:5672`;

  while (true) {
    try {
      console.log("[live_dashboard_backend] Intentando conectar a RabbitMQ...");
      const conn = await amqp.connect(url);
      const channel = await conn.createChannel();

      await channel.assertExchange("market_ticks", "topic", { durable: false });

      const q = await channel.assertQueue("", { exclusive: true });
      await channel.bindQueue(q.queue, "market_ticks", "ticks.#");

      console.log("[live_dashboard_backend] Conectado a RabbitMQ. Esperando ticks...");

      channel.consume(
        q.queue,
        (msg) => {
          if (!msg) return;
          const content = msg.content.toString();
          const tick = JSON.parse(content);
          console.log("[live_dashboard_backend] Tick recibido:", tick);
          broadcast(tick);
        },
        { noAck: true }
      );

      // si llegamos aquí y no hay errores, salimos del bucle (ya estamos consumiendo)
      return;
    } catch (err) {
      console.error(
        "[live_dashboard_backend] No se pudo conectar a RabbitMQ. Reintento en 5s...",
        err.message
      );
      await new Promise((res) => setTimeout(res, 5000));
    }
  }
}

server.listen(PORT, () => {
  console.log(`[live_dashboard_backend] Escuchando en puerto ${PORT}`);
  startRabbitConsumerWithRetry().catch((err) =>
    console.error("Error en Rabbit consumer:", err)
  );
});
