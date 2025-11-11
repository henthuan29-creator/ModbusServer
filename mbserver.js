// server.js
const ModbusRTU = require("modbus-serial");
const express = require("express");

// ----- Config -----
const MODBUS_HOST = "0.0.0.0";
const MODBUS_PORT = 502;   // modbus
const HTTP_PORT = 3000;    // api http

// ----- Giả lập dữ liệu cho 30 unit (mỗi unit 100 thanh ghi) -----
const unitData = {};
for (let id = 1; id <= 30; id++) {
  unitData[id] = Array(100).fill(0);
  // Khởi tạo barcode mặc định cho mỗi Unit
  writeBarcodeToUnit(id, `BARCODE_UNIT_${id}`);
}

// ----- Hàm encode chuỗi barcode vào 32 thanh ghi -----
function writeBarcodeToUnit(unitID, barcode) {
  if (!unitData[unitID]) return;
  const maxLen = 64; // 32 registers * 2 bytes
  const bytes = Array.from(Buffer.from(barcode, "ascii").slice(0, maxLen));
  while (bytes.length < maxLen) bytes.push(0); // padding
  for (let i = 0; i < 32; i++) {
    const hi = bytes[i * 2] ?? 0;
    const lo = bytes[i * 2 + 1] ?? 0;
    unitData[unitID][i] = (hi << 8) | lo; // Big-endian ghép 2 byte thành 1 register
  }
  console.log(`🆕 Unit ${unitID} barcode="${barcode}" encoded vào 32 registers đầu`);
}

// ----- Vector cho Modbus -----
const vector = {
  getHoldingRegister: function (addr, unitID, callback) {
    const value = unitData[unitID]?.[addr] ?? 0;
    callback(null, value);
  },

  getMultipleHoldingRegisters: function (addr, length, unitID, callback) {
    const values = unitData[unitID]?.slice(addr, addr + length) || Array(length).fill(0);
    callback(null, values);
  },

  setHoldingRegister: function (addr, value, unitID, callback) {
    if (!unitData[unitID]) return callback(new Error(`Unit ${unitID} not found`));
    unitData[unitID][addr] = value;
    callback();
  },

  setMultipleHoldingRegisters: function (addr, values, unitID, callback) {
    if (!unitData[unitID]) return callback(new Error(`Unit ${unitID} not found`));
    values.forEach((val, i) => unitData[unitID][addr + i] = val);
    callback();
  }
};

// ----- Start Modbus TCP server -----
const serverTCP = new ModbusRTU.ServerTCP(vector, {
  host: MODBUS_HOST,
  port: MODBUS_PORT,
  debug: true
});
console.log(`🟢 Modbus TCP server đang chạy trên ${MODBUS_HOST}:${MODBUS_PORT} (32 registers = 1 barcode)`);

// ----- Start Express HTTP API -----
const app = express();
app.use(express.json());

// 🧾 API đọc barcode hiện tại của 1 unit
app.get("/read-barcode", (req, res) => {
  const unit = parseInt(req.query.unit);
  if (!unitData[unit]) return res.status(400).json({ error: "Unit không tồn tại" });

  const regs = unitData[unit].slice(0, 32);
  const bytes = [];
  regs.forEach(reg => {
    bytes.push((reg >> 8) & 0xFF);
    bytes.push(reg & 0xFF);
  });
  const str = Buffer.from(bytes).toString("ascii").replace(/\0/g, "");
  res.json({ unit, barcode: str });
});

// ✏️ API ghi barcode mới cho unit
app.post("/write-barcode", (req, res) => {
  const unit = parseInt(req.body.unit);
  const barcode = req.body.barcode;
  if (!unitData[unit]) return res.status(400).json({ error: "Unit không tồn tại" });
  if (typeof barcode !== "string" || barcode.length === 0) {
    return res.status(400).json({ error: "Barcode phải là chuỗi không rỗng" });
  }

  writeBarcodeToUnit(unit, barcode);
  res.json({ success: true, unit, barcode });
});

app.listen(HTTP_PORT, () => {
  console.log(`🌐 HTTP API đang chạy tại http://localhost:${HTTP_PORT}`);
});
