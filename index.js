const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const { InfluxDB, Point } = require("@influxdata/influxdb-client");

const INFLUX_URL = "http://192.168.0.77:8086";
const INFLUX_TOKEN = "tI60npUYGsqOiAXleAAKPbvp_V9aaiPBS2XVdEOyT-lClFejBW1pOvYqV81_juzlpYaLkD5OkwZ_5t4UQuRkLg==";
const ORG = "RNT";
const BUCKET = "SensorDataStreaming";

const influxDB = new InfluxDB({ url: INFLUX_URL, token: INFLUX_TOKEN });
const writeApi = influxDB.getWriteApi(ORG, BUCKET, "ns");
const queryApi = influxDB.getQueryApi(ORG);

const app = express();
const server = http.createServer(app);

const wss = new WebSocket.Server({ server, path: "/telegraf" });
console.log("Starting WebSocket server...");

// Parse line protocol
function parseLineProtocol(line) {
  const [mt, fieldsPart, timestamp] = line.trim().split(" ");
  if (!mt || !fieldsPart || !timestamp) return null;
  const [measurement, ...tagParts] = mt.split(",");
  const tags = {};
  const fields = {};
  tagParts.forEach(tag => { const [k, v] = tag.split("="); tags[k] = v; });
  fieldsPart.split(",").forEach(field => {
    const [k, raw] = field.split("=");
    let value = raw;
    if (raw.endsWith("i")) value = parseInt(raw);
    else if (!isNaN(raw)) value = parseFloat(raw);
    else if (raw.startsWith('"')) value = raw.replace(/"/g, "");
    fields[k] = value;
  });
  return { measurement, tags, fields, timestamp: Number(timestamp) };
}

// WebSocket → Influx
wss.on("connection", ws => {
  console.log("WebSocket client connected");
  ws.on("message", message => {
    const lines = message.toString().split("\n").filter(Boolean);
    const batch = [];

    console.log(`📥 Received ${message} lines`);

    for (const line of lines) {
      if (line.includes("NaN")) continue;

      const parsed = parseLineProtocol(line);
      if (!parsed) continue;
      const point = new Point(parsed.measurement);
      Object.entries(parsed.tags).forEach(([k, v]) => point.tag(k, String(v)));
      Object.entries(parsed.fields).forEach(([k, v]) => typeof v === "number" ? point.floatField(k, v) : point.stringField(k, String(v)));
      point.timestamp(parsed.timestamp);
      writeApi.writePoint(point);
    }
    writeApi.flush();
  });
  ws.on("close", () => console.log("WebSocket client disconnected"));
  ws.on("error", err => console.error("WebSocket error:", err));
});

// Last 1 day history
app.get("/api/history/last-1-day", async (_, res) => {
  const fluxQuery = `
    from(bucket: "${BUCKET}")
      |> range(start: -1d)
      |> pivot(rowKey:["_time"], columnKey:["_field"], valueColumn:"_value")
      |> sort(columns: ["_time"])
  `;

  const result = [];
  try {
    for await (const row of queryApi.iterateRows(fluxQuery)) {
      result.push({
        timestamp: new Date(row._time).getTime() * 1_000_000,
        fields: {
          tags_Temperature: row.Temperature ?? null,
          tags_Humidity: row.Humidity ?? null,
          tags_SoundAnalog: row.SoundAnalog ?? null,
        },
      });
    }
    res.json(result);
  } catch (err) {
    console.error("Influx query failed", err);
    res.status(500).send("Influx query failed");
  }
});

// Custom history
app.get("/api/history", async (req, res) => {
  const { from, to } = req.query;
  if (!from || !to) return res.status(400).send("Missing from/to params");
  const fluxQuery = `
    from(bucket: "${BUCKET}")
      |> range(start: ${Number(from) * 1e9}, stop: ${Number(to) * 1e9})
      |> pivot(rowKey:["_time"], columnKey:["_field"], valueColumn:"_value")
      |> sort(columns: ["_time"])
  `;
  const result = [];
  try {
    for await (const row of queryApi.iterateRows(fluxQuery)) {
      result.push({
        timestamp: new Date(row._time).getTime() * 1_000_000,
        fields: {
          tags_Temperature: row.Temperature ?? null,
          tags_Humidity: row.Humidity ?? null,
          tags_SoundAnalog: row.SoundAnalog ?? null,
        },
      });
    }
    res.json(result);
  } catch (err) {
    console.error("Influx query failed", err);
    res.status(500).send("Influx query failed");
  }
});

// Health check
app.get("/health", (_, res) => res.send("OK"));

// Start server
server.listen(3001, () => console.log("Server listening on http://localhost:3001"));
