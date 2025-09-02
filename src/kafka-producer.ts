import {kafka} from "./kafka_initializer.js";
import * as readline from "readline/promises";

const producer = kafka.producer();
await producer.connect();

// const rl = readline.createInterface({
//   input: process.stdin,
//   output: process.stdout,
// });

const response = await fetch("https://api.mfapi.in/mf");

let data = await response.json();

for (let i = 0; i < data.length; i++) {
  await producer.send({
    topic: "test-topic",
    messages: [
      {
        key: `scheme-${data[i].schemeCode}`,
        value: JSON.stringify(data[i]),
      },
    ],
  });
}

type Data = {
  [key: string]: string;
};

const reponse1 = await fetch("https://pokeapi.co/api/v2/");
const data1: Data = await reponse1.json();
const apis: string[] = [];
for (const [key, value] of Object.entries(data1)) {
  apis.push(value);
}

for (let i = 0; i < apis.length; i++) {
  const response = await fetch(apis[i] as string);
  const data = await response.json();
  for (let j = 0; j < data.count; j++) {
    await producer.send({
      topic: "test-topic",
      messages: [
        {
          key: `scheme-${data.count}`,
          value: JSON.stringify(data.results[i]) || "no record",
        },
      ],
    });
  }
}

const response2 = await fetch("http://localhost:3000");
const data2 = await response2.json();

for (let i = 0; i < data2.length; i++) {
  await producer.send({
    topic: "test-topic",
    messages: [
      {
        key: `${data2.RegionID}`,
        value: JSON.stringify(data2[i]),
      },
    ],
  });
}

// while (true) {
//   value = await rl.question("Enter the Messgae : ");
//   if (value == "exit") break;
//   await producer.send({
//     topic: "test-topic",
//     messages: [{value: value}],
//   });
// }

// rl.close();

process.on("SIGINT", async () => {
  await producer.disconnect();
  process.exit(0);
});
