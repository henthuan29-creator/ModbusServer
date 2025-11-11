# Node-RED — Installation & Configuration Guide (Docker, Modbus, Kafka) — 2025

> Professional technical guide for development and light production deployments — 2025 edition.

---

## Purpose
This document provides a clear, practical and production-aware walkthrough for running **Node-RED in Docker**, installing required palette nodes for **Modbus** and **Kafka**, configuring example nodes, and applying security and operational best practices relevant to 2025.

---

## Environment & Prerequisites
- Docker (Docker Desktop for Windows/macOS, or Docker Engine on Linux)
- Port `1880` available on the host for Node-RED web UI
- Modbus TCP server and Kafka brokers reachable from the Node-RED container
- Basic understanding of Modbus (Unit ID, Function Code, Register addressing) and Kafka (brokers, topics, acks)

---

## Table of Contents
1. [Install Node-RED on Docker](#install)
2. [Install Node-RED palettes (Modbus, Kafka)](#palettes)
3. [Configure `node-red-contrib-modbus` (annotated)](#modbus)
4. [Configure `@oriolrius/node-red-contrib-kafka` (annotated)](#kafka)
5. [Sample Docker Compose](#compose)
6. [Security & Best Practices (2025)](#security)
7. [Troubleshooting Quick Reference](#troubleshoot)
8. [Useful Commands & Production Checklist](#commands)

---

## 1) Install Node-RED on Docker {#install}

### Quick run (development/demo)
```bash
docker run -it -p 1880:1880 -v myNodeREDdata:/data --name mynodered nodered/node-red
```
**Explanation**:
- `-it` Interactive (useful for debugging); optional in detached production.
- `-p 1880:1880` Map Node-RED UI port from container to host.
- `-v myNodeREDdata:/data` Persist `/data` so flows, credentials and installed nodes survive restarts.
- `--name mynodered` Container name for easy management.
- `nodered/node-red` Official Node-RED image.

Open the UI at: `http://localhost:1880/` (or `http://<host-ip>:1880` if not local).

**Note about `host.docker.internal`:**
- On Docker Desktop for Windows/macOS, `host.docker.internal` resolves to the host machine. On many Linux installations it is not available; alternatives:
  - Run containers on the same Docker network and address services by service name.
  - Use `--network host` (Linux only) — be aware of security implications.
  - Use the host IP address instead.

---

## 2) Install Node-RED palettes (Modbus, Kafka) {#palettes}

### Recommended palette list (versions mentioned are reference examples):
- `@oriolrius/node-red-contrib-kafka` — (e.g. 4.3.1)
- `node-red-contrib-kafka-manager` — (e.g. 0.5.1)
- `node-red-contrib-logger` — (optional)
- `node-red-contrib-modbus` — (e.g. 5.43.0)

### Install via UI (recommended for manual deployments)
1. Open Node-RED UI → top-right menu (☰) → **Manage palette** → **Install** tab.
2. Search the package name and click **Install**.
3. Restart Node-RED if the UI suggests it.

### Install via CLI (automation / troubleshoot)
Install directly into `/data` inside the running container so modules are persisted:
```bash
docker exec -it mynodered bash -c "cd /data && npm install @oriolrius/node-red-contrib-kafka@4.3.1 node-red-contrib-modbus@5.43.0"
# Restart container if required
docker restart mynodered
```

**Important:** Palette nodes are installed under `/data/node_modules` and will persist if the volume is preserved.

---

## 3) `node-red-contrib-modbus` — Configuration (annotated) {#modbus}
Below are recommended example configurations for the two primary elements you will use: the **Modbus client (server configuration)** and the **Modbus read node**.

### A) Modbus client (server configuration)
Use the Modbus client node to define connection parameters to the Modbus/TCP server.

**Example configuration**:
- **Name:** `testTCP`
- **Type:** `TCP`
- **Host:** `host.docker.internal` *(or the Modbus server IP or hostname)*
- **Port:** `502`
- **TCP Type:** `DEFAULT`

**Field explanations**:
- **Name:** Friendly identifier shown in flows (use descriptive names for production: e.g. `modbus-pump-01`).
- **Type:** Transport layer: `TCP` for Modbus/TCP. For serial RTU choose RTU-specific options.
- **Host:** Destination host for the Modbus server. If Node-RED runs in Docker and Modbus runs on the host, `host.docker.internal` often works on Docker Desktop. For Linux you may need a different approach.
- **Port:** Default Modbus TCP port is `502`.
- **TCP Type:** Implementation-specific option; `DEFAULT` is normally correct.

---

### B) Modbus Read node (periodic read)
Use this node to poll registers at a periodic rate.

**Example configuration**:
- **Name:** `Read Unit 1`
- **Topic:** `Topic` (optional label, placed into `msg.topic`)
- **Unit-Id:** `1`
- **FC:** `FC 3: Read Holding Registers`
- **Address:** `0`
- **Quantity:** `2`
- **Poll Rate:** `100` (milliseconds)
- **Delay to activate input:** `0`
- **Server:** `testTCP` (reference to the Modbus client config)

**Field explanations**:
- **Unit-Id:** Modbus slave ID (1..247). If you gateway to multiple devices, ensure the correct Unit ID.
- **FC (Function Code):** `FC3` reads Holding Registers. `FC4` reads Input Registers. Coils/Discrete Inputs use FC1/FC2.
- **Address:** Register offset. **Important**: some devices use 1-based addressing; many Node-RED Modbus nodes expect 0-based. Confirm with the device datasheet and test.
- **Quantity:** Number of 16-bit registers to read. For 32-bit values read 2 registers and combine them appropriately.
- **Poll Rate:** Frequency in milliseconds. Keep this conservative to avoid overloading devices (e.g., 100ms = 10 reads/sec).

---

### Example: Convert registers to 32-bit number (Function node)
```js
// Input: msg.payload assumed to be an array of 16-bit register values
const regs = msg.payload; // e.g. [reg0, reg1]
if (!Array.isArray(regs) || regs.length < 2) return null;
const value = (regs[0] << 16) + (regs[1] & 0xFFFF);
msg.payload = {
  timestamp: new Date().toISOString(),
  unitId: msg.unitId || 1,
  address: msg.address || 0,
  value: value
};
return msg;
```
This converts two 16-bit registers to a single 32-bit unsigned value and packages a JSON payload ready for downstream delivery.

---

## 4) `@oriolrius/node-red-contrib-kafka` — Configuration (annotated) {#kafka}
Example configuration for a Kafka **producer** node to send messages to Kafka topics.

**Producer node example**:
- **Name:** `Send Kafka Unit 1`
- **Broker:** `host.docker.internal:9092` *(or `kafka:9092` when using a Docker network)*
- **Topic:** `plant.line1.unit1` *(use descriptive topic names; avoid numeric-only topics unless intended)*
- **Require Ack:** `1` *(0 = none, 1 = leader, -1 or `all` = all replicas)*
- **Ack Timeout (ms):** `100`
- **Attributes:** `No compression` (optionally enable gzip/snappy for throughput)

**Field explanations**:
- **Broker:** Comma-separated `host:port` list for bootstrap, e.g. `broker1:9092,broker2:9092`.
- **Topic:** Topic name — follow a semantic naming convention, e.g. `env.plant1.machineA.temperature`.
- **Require Ack / Ack Timeout:** Trade-off between latency and durability.
- **Attributes:** Compression and other Kafka-specific producer parameters.

---

### Preparing `msg` for send (example Function node)
```js
// Assume msg.payload is an object produced by the Modbus conversion function
const payloadObj = msg.payload;
msg.payload = JSON.stringify(payloadObj);
// Optional partitioning key
msg.key = String(payloadObj.unitId || 'unknown');
return msg;
```
The Kafka node will send `msg.payload` (string or Buffer). Setting `msg.key` helps control partitioning behavior.

---

## 5) Sample Docker Compose (Node-RED only)
Use this as a base; add Kafka / Zookeeper services if you want a full local stack (see notes below).

```yaml
version: '3.8'
services:
  mynodered:
    image: nodered/node-red:latest
    container_name: mynodered
    restart: unless-stopped
    ports:
      - "1880:1880"
    volumes:
      - mynodered_data:/data
    environment:
      - TZ=Asia/Ho_Chi_Minh
    healthcheck:
      test: ["CMD-SHELL","curl -fs http://localhost:1880 || exit 1"]
      interval: 30s
      timeout: 10s
      retries: 3

volumes:
  mynodered_data:
```

**Notes:**
- If you run Kafka and Node-RED in the same Docker Compose file, use a user-defined network and reference the Kafka service by its service name (e.g., `kafka:9092`) rather than `host.docker.internal`.
- Running a local Kafka cluster for development is fine; for production, use managed Kafka or an HA Kafka cluster with TLS and SASL as required.

---

## 6) Security & Best Practices (2025) {#security}
- **Enable adminAuth** for Node-RED UI. Do not expose the UI publicly without authentication. Generate hashed passwords via Node-RED tools and set them in `settings.js` or via environment variables.
- **Proxy with TLS:** Put Node-RED behind an authenticated reverse proxy (NGINX / Traefik) with TLS termination.
- **Secure Kafka:** Use TLS and SASL authentication for Kafka traffic when crossing untrusted networks.
- **Limit polling rates** to protect Modbus devices. Avoid aggressive polling that may overload devices or network.
- **Resource limits:** apply Docker resource constraints (`cpus`, `mem_limit`) in production.
- **Version control:** enable Projects or export flows to Git to track changes and enable code review for flows.
- **Backups:** back up `/data/flows.json`, credentials, and installed node list. Use persistent volumes and regular snapshots.
- **Monitoring & Logging:** integrate with centralized logging/monitoring (Prometheus + Grafana, or ELK) and set alerts for connection failures and error rates.

---

## 7) Troubleshooting Quick Reference {#troubleshoot}
- **Modbus: Connection refused** → check host/port, firewall, and whether `host.docker.internal` resolves. If on Linux, try the host IP or a shared network.
- **Modbus: Wrong values / offsets** → verify 0-based vs 1-based register addressing in device datasheet.
- **Kafka: Timeout / leader not available** → verify `bootstrap.servers`, `advertised.listeners` on broker, and network connectivity between Node-RED and Kafka brokers.
- **Palette install errors (npm build)** → check permissions on `/data`, presence of build tools for native add-ons (`node-gyp`) and available disk space.
- **Node-RED fails to start after adding a node** → inspect `docker logs mynodered` for version incompatibilities; consider reinstalling the node or updating Node-RED image.

---

## 8) Useful Commands & Production Checklist {#commands}
```bash
# View logs
docker logs -f mynodered
# Open shell inside container
docker exec -it mynodered bash
# Install nodes inside persistent /data
docker exec -it mynodered bash -c "cd /data && npm install node-red-contrib-modbus@5.43.0"
# Restart container
docker restart mynodered
# Export flows from UI: Menu -> Export -> Clipboard -> Flow JSON
```

**Pre-production checklist**
- [ ] Enable adminAuth and HTTPS
- [ ] Validate Modbus & Kafka connectivity in staging
- [ ] Set conservative poll rates to protect devices
- [ ] Backup `/data` volume and flows.json
- [ ] Configure logging + alerts for connection errors
- [ ] Apply resource constraints and healthchecks

---

*End of document — Node-RED Guide 2025*

