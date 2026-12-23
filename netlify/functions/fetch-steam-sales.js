import { httpEndpoint } from "../../lib/http.js";
import { parseRange, ok, bad } from "../../lib/util.js";
import { etlSteamData } from "../../lib/etl.js";

export default httpEndpoint(async (event) => {
  if (event.httpMethod !== "POST") return bad("Use POST");
  const body = event.body ? JSON.parse(event.body) : {};
  const range = parseRange(body);
  range.forceRefresh = body.forceRefresh === true;
  const res = await etlSteamData(range);
  return ok(res);
});
