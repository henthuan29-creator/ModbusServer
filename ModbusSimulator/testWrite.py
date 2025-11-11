from pymodbus.client import ModbusTcpClient

client = ModbusTcpClient('127.0.0.1', port=1502)
client.connect()

# đọc 6 registers, target unit id = 2
rr = client.read_holding_registers(address=0, count=6, device_id=2)

print("Result:", rr)
# nếu trả về object có .registers
if hasattr(rr, "registers"):
    print("Registers:", rr.registers)

client.close()
