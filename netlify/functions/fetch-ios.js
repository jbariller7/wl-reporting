import { httpEndpoint } from "../../lib/http.js";
import { parseRange, ok, bad } from "../../lib/util.js";
import { syncIOS } from "../../lib/ios.js";

export default httpEndpoint(async event => {
  if (event.httpMethod !== "POST") return bad("Use POST");
  try {
    return ok(await syncIOS(parseRange(JSON.parse(event.body || "{}"))));
  } catch { return bad("Invalid iOS sync request"); }
});
