--

### WebSocket Server (Node.js + RabbitMQ + MySQL)

Service untuk menerima event dari RabbitMQ dan mengirim update realtime ke client via Socket.IO.

#### ✅ Install dependencies

```bash
npm install
```

#### ✅ Jalankan server

Development (auto-restart):

```bash
npm run dev
```

Production:

```bash
npm start
```

#### ✅ File `.env` contoh

```
PORT=3003
AMQP_URL=amqp://guest:guest@localhost:5672
DB_HOST=localhost
DB_USER=root
DB_PASS=123
DB_NAME=hospital
```

#### ✅ Client contoh

```js
const socket = io("http://localhost:3003");

socket.emit("watch_claim", "JOB-001");

socket.on("claim_update", (data) => {
  console.log("Realtime:", data);
});
```

#### ✅ Health check

```
GET http://localhost:3003/health
```

---
