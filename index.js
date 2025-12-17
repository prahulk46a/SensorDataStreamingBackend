const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const { InfluxDB, Point } = require("@influxdata/influxdb-client");

// ======================
// INFLUX CONFIG
// ======================
// const INFLUX_URL = "http://192.168.0.77:8086";
// const INFLUX_TOKEN = "nHbSXyYgrG_36o_Q_iF6sZD7ucgx7c0wqGfHNYlqtFF06eH4W76MLRpSPOImkCjcuqtJxqb5y_9YAVaFVK5YKA==";
// const ORG = "RNT";
// const BUCKET = "MosquittoTelegraf";

const INFLUX_URL = "http://3.21.10.117:8086";
const INFLUX_TOKEN = "STN772Tr7bF9xzEBHkQ5c9n8xkqZs_NE1IXMOAKkInLDfqPU9miknd9EAT5TkWgwzSGBmB46D-9Fpmvj-hWNtQ==";
const ORG = "RNT";
const BUCKET = "SensorDataDB";


const influxDB = new InfluxDB({ url: INFLUX_URL, token: INFLUX_TOKEN });
// const writeApi = influxDB.getWriteApi(ORG, BUCKET, "ns");
const queryApi = influxDB.getQueryApi(ORG);

// ======================
// EXPRESS + WS SETUP
// ======================
const app = express();
const server = http.createServer(app);

const wss = new WebSocket.Server({
  server,
  path: "/telegraf"
});

console.log("Starting WebSocket server...");

// ======================
// LINE PROTOCOL PARSER
// ======================
function parseLineProtocol(line) {
  const [mt, fieldsPart, timestamp] = line.trim().split(" ");
  if (!mt || !fieldsPart || !timestamp) return null;

  const [measurement, ...tagParts] = mt.split(",");
  const tags = {};
  const fields = {};

  tagParts.forEach(tag => {
    const [k, v] = tag.split("=");
    tags[k] = v;
  });

  fieldsPart.split(",").forEach(field => {
    const [k, raw] = field.split("=");
    let value = raw;

    if (raw.endsWith("i")) value = parseInt(raw);
    else if (!isNaN(raw)) value = parseFloat(raw);
    else if (raw.startsWith('"')) value = raw.replace(/"/g, "");

    fields[k] = value;
  });

  return {
    measurement,
    tags,
    fields,
    timestamp: Number(timestamp)
  };
}

// ======================
// WEBSOCKET → REALTIME WRITE
// ======================
const clients = new Set();

wss.on("connection", (ws) => {
  console.log("✅ WebSocket client connected");
  clients.add(ws);

  ws.on("close", () => {
    console.log("❌ WebSocket client disconnected");
    clients.delete(ws);
  });

  ws.on("error", (err) => console.error("WebSocket error:", err));

  ws.on("message", (message) => {
    const lines = message.toString().split("\n").filter(Boolean);

    for (const line of lines) {
      const parsed = parseLineProtocol(line);
      if (!parsed) continue;

      if (parsed.measurement !== "mqtt_consumer") continue;

      const sensorPayload = {
        measurement: parsed.measurement,
        topic: parsed.tags.topic,
        device: parsed.tags.host || parsed.tags.device_id,
        fields: parsed.fields,
        timestamp: parsed.timestamp
      };

      console.log("📡 SENSOR DATA:", sensorPayload);

      // ✅ BROADCAST TO ALL FRONTEND CLIENTS
      const payload = JSON.stringify(sensorPayload);
      for (const client of clients) {
        if (client.readyState === WebSocket.OPEN) {
          client.send(payload);
        }
      }
    }
  });
});


// ======================
// FETCH PAST 1 DAY DATA
// ======================
app.get("/data/last-1-day", async (_, res) => {
  const fluxQuery = `
    from(bucket: "${BUCKET}")
      |> range(start: -1d)
      |> pivot(rowKey:["_time"], columnKey:["_field"], valueColumn:"_value")
      |> sort(columns: ["_time"])
  `;

  const result = [];

  try {
    for await (const row of queryApi.iterateRows(fluxQuery)) {
      result.push(row);
    }
    res.json(result);
  } catch (err) {
    console.error(err);
    res.status(500).send("Influx query failed");
  }
});

// ======================
// HEALTH CHECK
// ======================
app.get("/health", (_, res) => res.send("OK"));

// ======================
// START SERVER
// ======================
server.listen(3001, () => {
  console.log("Server listening on http://localhost:3001");
});
 