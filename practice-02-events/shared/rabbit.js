const amqp = require('amqplib');

const DEFAULT_RETRIES = 10;
const DEFAULT_DELAY = 3000;
const MAX_DELAY = 30000;
const DEFAULT_DLQ_EXCHANGE = 'orders.dlq.exchange';

const MAIN_QUEUES = ['payments.queue', 'inventory.queue', 'notifications.queue'];
const RESULT_TOPOLOGY = [
  { exchange: 'results.payment', queue: 'payment.results' },
  { exchange: 'results.inventory', queue: 'inventory.results' },
  { exchange: 'results.notification', queue: 'notification.results' }
];

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function connectWithRetry(url, retries = DEFAULT_RETRIES, delay = DEFAULT_DELAY) {
  let attempt = 0;
  let lastError;

  while (attempt < retries) {
    try {
      const connection = await amqp.connect(url);
      const channel = await connection.createChannel();

      connection.on('error', (err) => {
        console.error(`[RabbitMQ] Connection error: ${err.message}`);
      });

      connection.on('close', () => {
        console.warn('[RabbitMQ] Connection closed');
      });

      return { connection, channel };
    } catch (err) {
      lastError = err;
      attempt += 1;

      const waitMs = Math.min(delay * Math.pow(2, attempt - 1), MAX_DELAY);
      console.warn(
        `[RabbitMQ] Connection attempt ${attempt}/${retries} failed: ${err.message}. Retrying in ${waitMs}ms`
      );

      if (attempt >= retries) {
        break;
      }

      await sleep(waitMs);
    }
  }

  throw new Error(
    `[RabbitMQ] Unable to connect after ${retries} attempts: ${lastError ? lastError.message : 'Unknown error'}`
  );
}

function getRetryCount(msg) {
  const xDeath = msg?.properties?.headers?.['x-death'];

  if (!Array.isArray(xDeath)) {
    return 0;
  }

  return xDeath.reduce((sum, entry) => sum + (Number(entry?.count) || 0), 0);
}

async function assertPracticeTopology(channel, dlqExchangeName = DEFAULT_DLQ_EXCHANGE) {
  await channel.assertExchange('orders.exchange', 'fanout', { durable: true });
  await channel.assertExchange('orders.retry.exchange', 'direct', { durable: true });
  await channel.assertExchange('orders.return.exchange', 'direct', { durable: true });
  await channel.assertExchange(dlqExchangeName, 'fanout', { durable: true });

  await channel.assertQueue('orders.dlq', { durable: true });
  await channel.bindQueue('orders.dlq', dlqExchangeName, '');

  for (const queueName of MAIN_QUEUES) {
    const retryQueueName = queueName.replace('.queue', '.retry.queue');

    await channel.assertQueue(queueName, {
      durable: true,
      arguments: {
        'x-dead-letter-exchange': 'orders.retry.exchange',
        'x-dead-letter-routing-key': queueName
      }
    });

    await channel.assertQueue(retryQueueName, {
      durable: true,
      arguments: {
        'x-message-ttl': 1000,
        'x-dead-letter-exchange': 'orders.return.exchange',
        'x-dead-letter-routing-key': queueName
      }
    });

    await channel.bindQueue(queueName, 'orders.exchange', '');
    await channel.bindQueue(retryQueueName, 'orders.retry.exchange', queueName);
    await channel.bindQueue(queueName, 'orders.return.exchange', queueName);
  }

  for (const result of RESULT_TOPOLOGY) {
    await channel.assertExchange(result.exchange, 'fanout', { durable: true });
    await channel.assertQueue(result.queue, { durable: true });
    await channel.bindQueue(result.queue, result.exchange, '');
  }
}

module.exports = {
  connectWithRetry,
  getRetryCount,
  assertPracticeTopology
};

