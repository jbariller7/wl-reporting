import { httpEndpoint } from "../../lib/http.js";
import { parseRange, ok, bad } from "../../lib/util.js";
import { etlMeta } from "../../lib/etl.js";

export default httpEndpoint(async (event) => {
  if (event.httpMethod !== "POST") return bad("Use POST");
  const body = event.body ? JSON.parse(event.body) : {};
  const range = parseRange(body);
  range.forceRefresh = body.forceRefresh === true;
  range.includeConfiguration = body.includeConfiguration !== false;
  range.syncPart = body.syncPart || "all";
  const res = await etlMeta(range);
  return ok(res);
});
