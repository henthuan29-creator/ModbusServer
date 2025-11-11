import json
import os
import uuid
from copy import deepcopy

# 8vcpu 16 thread > 500 tags
# === Mẫu Kafka producer (template) ===
kafka_producer_template = {
    "type": "hm-kafka-producer",
    "z": "flow-1",
    "name": "Send Kafka",
    "broker": "9ec5191961cefe8b",
    "requireAcks": 1,
    "ackTimeoutMs": 100,
    "attributes": 0,
    "useSchemaValidation": False,
    "registryUrl": "http://localhost:8081",
    "schemaSubject": "",
    "schemaVersion": "latest",
    "useRegistryAuth": False,
    "registryUsername": "",
    "registryPassword": "",
    "autoRegister": False,
    "autoSchema": "{\"type\": \"record\", \"name\": \"Message\", \"fields\": [{\"name\": \"id\", \"type\": \"string\"}, {\"name\": \"message\", \"type\": \"string\"}, {\"name\": \"timestamp\", \"type\": \"long\"}]}",
    "validateOnly": False,
    "useiot": False,
    "model": "use",
    "device": "use",
    "iotType": "props",
    "fields": [],
    "x": 820,  # vị trí mặc định (bên phải)
    "y": 120,
    "wires": [[]]
}

# Kafka broker config (giữ nguyên)
kafka_broker_config = {
    "id": "9ec5191961cefe8b",
    "type": "hm-kafka-broker",
    "z": "",
    "name": "Kafka Broker",
    "brokers": "192.168.79.214:19092",
    "clientId": "node-red-producer",
    "kafkaVersion": "3.5.0",
    "ssl": False,
    "sasl": False
}

# Modbus client node (giữ nguyên)
modbus_client_node = {
    "id": "modbus-client-node",
    "type": "modbus-client",
    "name": "testTCP",
    "clienttype": "tcp",
    "bufferCommands": True,
    "stateLogEnabled": False,
    "queueLogEnabled": False,
    "failureLogEnabled": True,
    "tcpHost": "host.docker.internal",
    "tcpPort": 502,
    "tcpType": "DEFAULT",
    "serialPort": "/dev/ttyUSB",
    "serialType": "RTU-BUFFERD",
    "serialBaudrate": 9600,
    "serialDatabits": 8,
    "serialStopbits": 1,
    "serialParity": "none",
    "serialConnectionDelay": 100,
    "serialAsciiResponseStartDelimiter": "0x3A",
    "unit_id": 1,
    "commandDelay": 1,
    "clientTimeout": 1000,
    "reconnectOnTimeout": True,
    "reconnectTimeout": 2000,
    "parallelUnitIdsAllowed": True,
    "showErrors": False,
    "showWarnings": True,
    "showLogs": True
}

# === TẠO producer node cho từng unit và modbus-read nodes trỏ tới producer tương ứng ===
producer_nodes = []
modbus_read_nodes = []

for unit in range(1, 31):
    # id producer dạng dễ đọc để bạn dễ kiểm tra
    producer_id = f"kafka-producer-{unit}"
    producer = deepcopy(kafka_producer_template)
    producer["id"] = producer_id
    producer["name"] = f"Send Kafka Unit {unit}"
    producer["topic"] = str(unit)          # topic = unit id (ví dụ "1")
    # arrange y position to align with modbus-read
    producer["y"] = 60 + unit * 30
    # producer x to the right of modbus-read (modbus-read x = 400)
    producer["x"] = 820

    producer_nodes.append(producer)

    # modbus-read node: wires trỏ trực tiếp tới producer này (output 0),
    read_node = {
        "id": f"modbus-read-{unit}",
        "type": "modbus-read",
        "z": "flow-1",
        "name": f"Read Unit {unit}",
        "topic": "",
        "showStatusActivities": False,
        "logIOActivities": False,
        "showErrors": True,
        "showWarnings": True,
        "unitid": str(unit),
        "dataType": "HoldingRegister",
        "adr": "0",
        "quantity": "2",
        "rate": "100",
        "rateUnit": "ms",
        "delayOnStart": False,
        "startDelayTime": "",
        "server": "modbus-client-node",
        "useIOFile": False,
        "ioFile": "",
        "useIOForPayload": False,
        "emptyMsgOnFail": False,
        "x": 400,
        "y": 60 + unit * 30,
        "wires": [[producer_id], []]  # Gửi vào producer riêng cho unit này
    }
    modbus_read_nodes.append(read_node)

# Xây flow: giữ client + broker trước, rồi các producer, rồi các modbus-read
flow = [modbus_client_node, kafka_broker_config] + producer_nodes + modbus_read_nodes

# === CẤU HÌNH: những type muốn SKIP (không tạo rbe) ===
SKIP_TYPES = {"hm-kafka-broker", "modbus-client"}  # không chèn rbe cho broker và client nodes

def make_rbe_node_for(node, original_targets, flow_id="flow-1"):
    fid = uuid.uuid4().hex[:16]
    wires_for_rbe = [original_targets] if original_targets else [[]]
    rbe_node = {
        "id": fid,
        "type": "rbe",
        "z": flow_id,
        "name": "",
        "func": "rbe",
        "gap": "",
        "start": "",
        "inout": "out",
        "septopics": True,
        "property": "payload",
        "topi": "topic",
        "x": (node.get("x", 600) + 150) if isinstance(node.get("x", None), (int, float)) else 650,
        "y": node.get("y", 320) if isinstance(node.get("y", None), (int, float)) else 320,
        "wires": wires_for_rbe
    }
    return rbe_node, fid

new_flow = []
rbe_nodes = []

for node in flow:
    n = deepcopy(node)

    # Thu thập danh sách target cũ (unique, giữ thứ tự)
    original_targets = []
    if 'wires' in n and isinstance(n['wires'], list):
        for out_list in n['wires']:
            if isinstance(out_list, list):
                for target in out_list:
                    if target and target not in original_targets:
                        original_targets.append(target)

    # Nếu node type nằm trong SKIP_TYPES -> không chèn rbe
    if n.get('type') in SKIP_TYPES:
        new_flow.append(n)
        continue

    # CHỈ tạo rbe khi có ít nhất 1 target (original_targets không rỗng)
    if original_targets:
        flow_id = n.get('z') or "flow-1"
        rbe_node, rbe_id = make_rbe_node_for(n, original_targets, flow_id=flow_id)
        rbe_nodes.append(rbe_node)

        # Thay thế các target trong wires của node bằng rbe_id (giữ cấu trúc outputs)
        if 'wires' in n and isinstance(n['wires'], list):
            new_wires = []
            for out_list in n['wires']:
                if not out_list:
                    new_wires.append([])  # nếu output rỗng giữ rỗng
                else:
                    new_wires.append([rbe_id])
            n['wires'] = new_wires
        else:
            n['wires'] = [[rbe_id]]

        new_flow.append(n)
    else:
        # Không có target -> không tạo rbe, thêm node gốc nguyên vẹn
        new_flow.append(n)

# Thêm các rbe nodes ở cuối flow
new_flow.extend(rbe_nodes)

# Ghi file JSON mới lên Desktop
desktop_path = os.path.join(os.path.expanduser("~"), "Desktop", "modbus_to_kafka_flow_unit_topics.json")

with open(desktop_path, "w", encoding="utf-8") as f:
    json.dump(new_flow, f, indent=2, ensure_ascii=False)

print(f"✅ Đã ghi flow lên: {desktop_path}")
