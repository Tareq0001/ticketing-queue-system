import express from 'express';
import { Queue, Worker } from 'bullmq';
import IORedis from 'ioredis';

const app = express();
app.use(express.json());

const redisConnection = new IORedis({
  host: 'localhost',
  port: 6379,
  maxRetriesPerRequest: null
});

// Queue setup
const ticketQueue = new Queue('Tickets', { connection: redisConnection });

// Worker setup
const ticketWorker = new Worker('Tickets', async job => {
  console.log(`Processing ticket: ${job.id}, data:`, job.data);
  // Simulating processing time
  await new Promise(resolve => setTimeout(resolve, 2000));
  console.log(`Finished processing ticket: ${job.id}`);
}, { connection: redisConnection });

ticketWorker.on('completed', job => {
  console.log(`Job ${job.id} has completed!`);
});

ticketWorker.on('failed', (job, err) => {
  console.log(`Job ${job?.id} has failed with ${err.message}`);
});

// Route to join queue
app.post('/ticket', async (req, res) => {
  try {
    const { userId, details } = req.body;
    const job = await ticketQueue.add('process-ticket', { userId, details });
    res.status(201).json({ message: 'Ticket queued', jobId: job.id });
  } catch (error) {
    console.error(error);
    res.status(500).json({ error: 'Failed to queue ticket' });
  }
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`Ticketing queue system listening on port ${PORT}`);
});
