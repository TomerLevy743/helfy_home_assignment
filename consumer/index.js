const http = require('node:http');
const { Kafka } = require('kafkajs');
const client = require('prom-client');

const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
const topic = process.env.KAFKA_TOPIC || 'newdb_users';
const groupId = process.env.KAFKA_GROUP_ID || 'helfy-cdc-consumer';
const metricsPort = process.env.METRICS_PORT || 9464;

const registry = new client.Registry();
const messages = new client.Counter({
  name: 'debezium_cdc_messages_total',
  help: 'Number of Debezium change events consumed',
  labelNames: ['table', 'operation'],
  registers: [registry],
});

for (const operation of ['insert', 'update', 'delete']) {
  messages.inc({ table: 'users', operation }, 0);
}

http.createServer(async (request, response) => {
  response.setHeader('Content-Type', registry.contentType);
  response.end(await registry.metrics());
}).listen(metricsPort);

const kafka = new Kafka({ brokers });

async function handleMessage({ topic: messageTopic, message }) {
  if (!message.value) return;

  const decoded = JSON.parse(message.value.toString());
  const event = decoded.payload || decoded;
  const operation = { c: 'insert', r: 'insert', u: 'update', d: 'delete' }[event.op];
  const table = event.source?.table || messageTopic.split('_').slice(1).join('_');

  messages.inc({ table, operation });
  console.log(JSON.stringify({ table, operation, before: event.before, after: event.after }));
}

async function runConsumer() {
  while (true) {
    const consumer = kafka.consumer({ groupId });

    try {
      await consumer.connect();
      await consumer.subscribe({ topic, fromBeginning: true });
      console.log(JSON.stringify({ message: 'Subscribed to Kafka topic', topic }));
      await consumer.run({ eachMessage: handleMessage });
      return;
    } catch (error) {
      console.error(JSON.stringify({ level: 'error', message: 'Kafka consumer startup failed', error: error.message }));
      await consumer.disconnect().catch(() => { });
      await new Promise((resolve) => setTimeout(resolve, 5000));
    }
  }
}

runConsumer();