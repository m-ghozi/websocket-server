const express = require("express");
const http = require("http");
const { Server } = require("socket.io");
const amqp = require("amqplib");
const mysql = require("mysql2/promise");

require("dotenv").config();

const app = express();
const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] },
});

// === DB Connection ===
const db = mysql.createPool({
  host: process.env.DB_HOST,
  user: process.env.DB_USER,
  password: process.env.DB_PASS,
  database: process.env.DB_NAME,
});

// === RabbitMQ Consumer ===
async function startConsumer() {
  const conn = await amqp.connect(process.env.AMQP_URL);
  const channel = await conn.createChannel();

  await channel.assertExchange("events", "direct", { durable: true });

  const queue = "websocket_queue";
  await channel.assertQueue(queue, { durable: true });
  channel.bindQueue(queue, "events", "claim.processed");
  channel.bindQueue(queue, "events", "claim.validated");

  channel.consume(queue, async (msg) => {
    if (msg !== null) {
      const event = JSON.parse(msg.content.toString());
      const { claim_id, job_id } = event;

      // Ambil data lengkap dari DB
      const [rows] = await db.execute(
        `
        SELECT
          c.id as claim_id, c.job_id, c.status,
          p.nomor_rm, p.nomor_sep, p.nama_pasien,
          r.resume_medis, r.icd10_codes, r.icd9cm_codes, r.justifications,
          v.is_valid, v.errors, v.warnings, v.inacbg_group, v.estimated_tarif
        FROM claims c
        JOIN patients p ON c.patient_id = p.id
        LEFT JOIN recommendations r ON r.claim_id = c.id
        LEFT JOIN validations v ON v.claim_id = c.id
        WHERE c.job_id = ?
      `,
        [job_id || claim_id],
      );

      if (rows.length > 0) {
        const data = rows[0];
        io.to(job_id).emit("claim_update", {
          ...data,
          icd10_codes: JSON.parse(data.icd10_codes || "{}"),
          icd9cm_codes: JSON.parse(data.icd9cm_codes || "{}"),
          justifications: JSON.parse(data.justifications || "{}"),
          errors: JSON.parse(data.errors || "[]"),
          warnings: JSON.parse(data.warnings || "[]"),
        });
      }

      channel.ack(msg);
    }
  });

  console.log("WebSocket consumer started");
}
startConsumer();

// === Socket.io Connection ===
io.on("connection", (socket) => {
  console.log("Client connected:", socket.id);

  socket.on("watch_claim", (job_id) => {
    socket.join(job_id);
    console.log(`Client watching job_id: ${job_id}`);
  });

  socket.on("disconnect", () => {
    console.log("Client disconnected:", socket.id);
  });
});

// Health check
app.get("/health", (req, res) =>
  res.json({ status: "ok", clients: io.engine.clientsCount }),
);

const PORT = process.env.PORT || 3003;
server.listen(PORT, () => {
  console.log(`WebSocket Server running on :${PORT}`);
});
