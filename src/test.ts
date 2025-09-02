type Data = {
  [key: string]: string;
};

const response = await fetch("https://pokeapi.co/api/v2/");

const data: Data = await response.json();

console.log("data : ", data);

const apis: string[] = [];

for (const [key, value] of Object.entries(data)) {
  apis.push(value);
}

console.log(apis);

let totalCount = 0;

for (let i = 0; i < apis.length; i++) {
  const response = await fetch(apis[i] as string);
  const data = await response.json();
  console.log("data : ", data);
  totalCount += data.count;
}

console.log(totalCount);
