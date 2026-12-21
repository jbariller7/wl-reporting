import { syncIOS } from "../../lib/ios.js";

export default async () => {
  const now = Date.now();
  const result = await syncIOS({
    sinceUtc: new Date(now - 7 * 86400000).toISOString(),
    untilUtc: new Date(now).toISOString()
  });
  console.log("iOS daily reports", result);
  if (!result.ok && !result.msg.includes("not configured")) throw Error(result.msg);
};
export const config = { schedule: "15 16 * * *" };
