import { parseRange, ok, bad } from "../../lib/util.js";
import { syncIOS } from "../../lib/ios.js";

export const handler = async event => {
  if (event.httpMethod !== "POST") return bad("Use POST");
  try {
    return ok(await syncIOS(parseRange(JSON.parse(event.body || "{}"))));
  } catch { return bad("Invalid iOS sync request"); }
};
