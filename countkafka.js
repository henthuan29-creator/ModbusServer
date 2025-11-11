const { Kafka } = require('kafkajs');
const moment = require('moment-timezone');

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['192.168.79.214:29092']
});

const topic = 'kafkademo';
const targetTimestampLocal = '2025-08-07 14:24:55'; // giờ Việt Nam
const targetUtc = moment.tz(targetTimestampLocal, 'Asia/Ho_Chi_Minh').utc();

const startMillis = targetUtc.clone().valueOf(); // ms epoch
const endMillis = targetUtc.clone().add(1, 'seconds').valueOf(); // +1s

// Tạo consumer mới với groupId random để luôn đọc từ đầu
const consumer = kafka.consumer({ groupId: 'my-group-' + Date.now() });

(async () => {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  let count = 0;

  await consumer.run({
    eachMessage: async ({ message }) => {
      const timestamp = Number(message.timestamp);
      if (timestamp >= startMillis && timestamp < endMillis) {
        const msgTime = moment.utc(timestamp).tz('Asia/Ho_Chi_Minh');
        count++;
        console.log(`[${msgTime.format('YYYY-MM-DD HH:mm:ss.SSS')}]`, message.value.toString());
      }
    },
  });

  // Dừng sau vài giây
  setTimeout(() => {
    console.log(`👉 Tổng số message tại ${targetTimestampLocal}: ${count}`);
    consumer.disconnect();
  }, 5000);
})();
