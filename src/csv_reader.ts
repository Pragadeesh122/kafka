import Papa from "papaparse";
import fs from "fs";
import type {AsyncLocalStorage} from "async_hooks";

function parseCSVfile(filepath: string): Promise<any[]> {
  return new Promise((resolve, reject) => {
    const fileContent = fs.readFileSync(filepath, "utf-8");

    Papa.parse(fileContent, {
      header: true,
      dynamicTyping: true,
      skipEmptyLines: true,
      complete: (results) => {
        if (results.errors.length > 0) reject(results.errors);
        else resolve(results.data);
      },
      error: (error: any) => reject(error),
    });
  });
}

(async function () {
  const value = await parseCSVfile(
    "Metro_zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv"
  );
  console.log("Parsed CSV : ", value);
  fs.writeFileSync("api.json", JSON.stringify(value, null, 2));
})();
