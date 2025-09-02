import {kafka} from "./kafka_initializer.js";

const consumer = kafka.consumer({groupId: `test-group-${Math.random()}`});

await consumer.connect();
await consumer.subscribe({topic: "test-topic", fromBeginning: true});

await consumer.run({
  eachMessage: async ({topic, partition, message}) => {
    console.log("Message #" + message.offset + ":", {
      topic,
      partition,
      value: message.value?.toString(),
      offset: message.offset,
      timestamp: message.timestamp,
    });
  },
});

process.on("SIGINT", async () => {
  await consumer.disconnect();
  process.exit(0);
});
