const fs = require('fs');
const { connectWithRetry, getRetryCount, assertPracticeTopology } = require('/app/shared/rabbit');

const QUEUE = 'notifications.queue';
const RESULTS_EXCHANGE = 'results.notification';
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES) || 3;
const FAIL_RATE = parseInt(process.env.NOTIFICATION_FAIL_RATE) || 0; // not used but kept for symmetry

const PROCESSED_IDS_FILE = '/data/processed-ids.json';
const NOTIFICATION_LOG_FILE = '/data/notification.log';

let processedIds = [];

// load persisted ids if present
try {
  const data = fs.readFileSync(PROCESSED_IDS_FILE, 'utf8');
  processedIds = JSON.parse(data);
  if (!Array.isArray(processedIds)) {
    processedIds = [];
  }
} catch (err) {
  // file doesn't exist or malformed – start fresh
  processedIds = [];
}

async function main() {
  const { connection, channel } = await connectWithRetry(process.env.RABBITMQ_URL);
  await assertPracticeTopology(channel, process.env.DLQ_EXCHANGE || 'orders.dlq.exchange');
  await channel.prefetch(1);

  console.log(`[Notification] Consuming from ${QUEUE}`);

  channel.consume(QUEUE, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const correlationId = msg.properties.headers?.correlationId;
    const retryCount = getRetryCount(msg);

    // idempotency check
    if (processedIds.includes(correlationId)) {
      channel.ack(msg);
      console.log(`[Notification] Duplicate skipped: ${correlationId}`);
      return;
    }

    try {
      const logEntry = {
        correlationId,
        orderId: order.orderId,
        customerId: order.customerId,
        timestamp: new Date().toISOString(),
        message: 'Order received'
      };

      fs.appendFileSync(NOTIFICATION_LOG_FILE, JSON.stringify(logEntry) + '\n');
      processedIds.push(correlationId);
      fs.writeFileSync(PROCESSED_IDS_FILE, JSON.stringify(processedIds));

      channel.ack(msg);
      const resultEvent = {
        correlationId,
        source: 'notification',
        status: 'success',
        timestamp: new Date().toISOString(),
        details: { message: 'Notification logged' }
      };

      channel.publish(RESULTS_EXCHANGE, '', Buffer.from(JSON.stringify(resultEvent)), {
        headers: { correlationId },
        contentType: 'application/json'
      });
      return;
    } catch (err) {
      if (retryCount >= MAX_RETRIES - 1) {
        channel.publish(process.env.DLQ_EXCHANGE, '', msg.content, {
          headers: msg.properties.headers
        });
        channel.ack(msg);
        console.log(`[Notification] → DLQ after ${retryCount + 1} attempts: ${err.message}`);
      } else {
        channel.nack(msg, false, false);
        console.log(`[Notification] → Retry (attempt ${retryCount + 1}): ${err.message}`);
      }
    }
  });
}

main().catch(console.error);

