const express = require('express');
const { v4: uuidv4 } = require('uuid');
const { connectWithRetry, assertPracticeTopology } = require('/app/shared/rabbit');

const app = express();
const PORT = process.env.PORT || 3000;

app.use(express.json());

// in-memory store for submitted orders
const orders = [];

app.get('/health', (req, res) => {
  res.status(200).json({ status: 'ok' });
});

app.post('/orders', async (req, res) => {
  try {
    const correlationId = uuidv4();
    const orderId = `ord-${correlationId.slice(0, 8)}`;
    const timestamp = new Date().toISOString();

    const enrichedOrder = {
      ...req.body,
      orderId,
      correlationId,
      timestamp
    };

    // publish to fanout exchange (routing key empty)
    channel.publish(
      'orders.exchange',
      '',
      Buffer.from(JSON.stringify(enrichedOrder)),
      {
        headers: { correlationId },
        contentType: 'application/json'
      }
    );

    orders.push(enrichedOrder);

    res.status(201).json({ correlationId, status: 'accepted' });
  } catch (err) {
    console.error('[Order] publish failed', err);
    res.status(500).json({ error: 'internal error' });
  }
});

app.get('/orders/:correlationId', (req, res) => {
  const { correlationId } = req.params;
  const found = orders.find(o => o.correlationId === correlationId);
  if (found) {
    res.status(200).json(found);
  } else {
    res.status(404).json({ error: 'not found' });
  }
});

let channel;

async function start() {
  const { connection, channel: ch } = await connectWithRetry(process.env.RABBITMQ_URL);
  await assertPracticeTopology(ch, process.env.DLQ_EXCHANGE || 'orders.dlq.exchange');
  channel = ch; // save for use in routes

  app.listen(PORT, () => {
    console.log(`[Order] Listening on port ${PORT}`);
  });
}

start().catch(err => {
  console.error('[Order] failed to start', err);
  process.exit(1);
});
