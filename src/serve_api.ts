import express, {type Request, type Response} from "express";
import fs from "fs";

const app = express();

app.get("/", (req: Request, res: Response) => {
  const data = fs.readFileSync("api.json", "utf-8");
  const refined = JSON.parse(data);
  res.json(refined);
});

app.listen(3000, () => console.log("server runs!"));
