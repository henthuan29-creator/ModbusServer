const ModbusRTU = require("modbus-serial");

const HOST = "0.0.0.0"; // IP server Modbus
const PORT = 502;        // Port Modbus server (đổi nếu cần)
const UNIT_ID = 1;        // Unit ID
const REGISTER_ADDR = 0;  // Địa chỉ Holding Register muốn ghi
const NEW_VALUE = 9999;   // Giá trị mới

async function main() {
  const client = new ModbusRTU();

  try {
    console.log(`🔌 Kết nối tới Modbus TCP ${HOST}:${PORT}...`);
    await client.connectTCP(HOST, { port: PORT });
    client.setID(UNIT_ID);

    console.log(`✏️ Ghi giá trị ${NEW_VALUE} vào Unit ${UNIT_ID}, Register ${REGISTER_ADDR}...`);
    await client.writeRegister(REGISTER_ADDR, NEW_VALUE);
    console.log(`✅ Ghi thành công!`);

    // Đọc lại để kiểm tra
    const data = await client.readHoldingRegisters(REGISTER_ADDR, 1);
    console.log(`📖 Giá trị đọc lại: ${data.data[0]}`);

  } catch (err) {
    console.error("❌ Lỗi:", err.message);
  } finally {
    client.close();
    console.log("🔒 Đã đóng kết nối");
  }
}

main();
