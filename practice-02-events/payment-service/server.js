const { connectWithRetry, getRetryCount, assertPracticeTopology } = require('/app/shared/rabbit');

const QUEUE = 'payments.queue';
const RESULTS_EXCHANGE = 'results.payment';
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES) || 3;
const FAIL_RATE = parseInt(process.env.PAYMENT_FAIL_RATE) || 20;

async function main() {
  const { connection, channel } = await connectWithRetry(process.env.RABBITMQ_URL);
  await assertPracticeTopology(channel, process.env.DLQ_EXCHANGE || 'orders.dlq.exchange');
  await channel.prefetch(1);

  console.log(`[Payment] Consuming from ${QUEUE}, fail rate: ${FAIL_RATE}%`);

  channel.consume(QUEUE, async (msg) => {
    if (!msg) return;

    const order = JSON.parse(msg.content.toString());
    const correlationId = msg.properties.headers?.correlationId;
    const retryCount = getRetryCount(msg);

    console.log(`[Payment] Processing ${correlationId} (attempt ${retryCount + 1})`);

    try {
      // simulate failure based on configured percentage
      if (Math.random() * 100 < FAIL_RATE) {
        throw new Error('Payment rejected');
      }

      // success path: acknowledge and publish result event
      channel.ack(msg);
      const resultEvent = {
        correlationId,
        source: 'payment',
        status: 'success',
        timestamp: new Date().toISOString(),
        details: { message: 'Payment validated successfully' }
      };

      channel.publish(RESULTS_EXCHANGE, '', Buffer.from(JSON.stringify(resultEvent)), {
        headers: { correlationId },
        contentType: 'application/json'
      });
      return;

    } catch (err) {
      // Retry / DLQ logic (provided as reference — study this for other services)
      if (retryCount >= MAX_RETRIES - 1) {
        channel.publish(process.env.DLQ_EXCHANGE, '', msg.content, {
          headers: msg.properties.headers
        });
        channel.ack(msg);
        console.log(`[Payment] → DLQ after ${retryCount + 1} attempts: ${err.message}`);
      } else {
        channel.nack(msg, false, false);
        console.log(`[Payment] → Retry (attempt ${retryCount + 1}): ${err.message}`);
      }
    }
  });
}

main().catch(console.error);

