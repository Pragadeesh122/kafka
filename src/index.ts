import {Kafka} from "kafkajs";
import express, {type Request, type Response} from "express";

const app = express();
app.use(express.json());

const kafka = new Kafka({
  clientId: "my-app",
  brokers: ["localhost:9092"], // Remove duplicate broker
});

// Store consumed messages (in production, use Redis/DB)
const consumedMessages: string[] = [];

// Background consumer service
class KafkaConsumerService {
  private consumer = kafka.consumer({groupId: "test-group"});
  private isRunning = false;

  get_running() {
    return this.isRunning;
  }

  async start() {
    if (this.isRunning) return;

    try {
      await this.consumer.connect();
      await this.consumer.subscribe({
        topic: "test-topic",
        fromBeginning: false,
      });

      this.isRunning = true;

      await this.consumer.run({
        eachMessage: async ({topic, partition, message}) => {
          const value = message.value?.toString() || "";
          console.log(`Received: ${value}`);

          // Store or process the message
          consumedMessages.push(value);

          // Process your business logic here
          await this.processMessage(value);
        },
      });
    } catch (error) {
      console.error("Consumer error:", error);
      this.isRunning = false;
    }
  }

  async stop() {
    if (!this.isRunning) return;
    await this.consumer.disconnect();
    this.isRunning = false;
  }

  private async processMessage(message: string) {
    // Your business logic here
    console.log("Processing message:", message);
  }
}

// Initialize consumer service
const consumerService = new KafkaConsumerService();

// Producer endpoint (keep as is, but reuse connection)
const producer = kafka.producer();
let producerConnected = false;

app.post("/", async (request: Request, response: Response) => {
  try {
    if (!producerConnected) {
      await producer.connect();
      producerConnected = true;
    }

    await producer.send({
      topic: "test-topic",
      messages: [{value: request.body.value}],
    });

    console.log("Message sent successfully");
    response.json({message: "Message sent to Kafka!", status: "success"});
  } catch (error) {
    console.error("Error:", error);
    response.status(500).json({error: "Failed to send message"});
  }
});

// Get consumed messages endpoint
app.get("/messages", (request: Request, response: Response) => {
  response.json({
    messages: consumedMessages,
    count: consumedMessages.length,
  });
});

// Health check
app.get("/", (request: Request, response: Response) => {
  response.json({
    status: "healthy",
    consumer: consumerService.get_running() ? "running" : "stopped",
  });
});

// Start the consumer when server starts
consumerService.start().catch(console.error);

// Graceful shutdown
process.on("SIGINT", async () => {
  console.log("Shutting down gracefully...");
  await consumerService.stop();
  if (producerConnected) {
    await producer.disconnect();
  }
  process.exit(0);
});

app.listen(3000, () => {
  console.log("Server running on http://localhost:3000");
});
