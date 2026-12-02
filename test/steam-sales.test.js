import test from 'node:test';
import assert from 'node:assert/strict';
import { GoogleSpreadsheet } from 'google-spreadsheet';
import { JWT } from 'google-auth-library';
import { replaceSheetDates } from '../lib/db.js';
import { fetchSteamSalesRange } from '../lib/steam-sales.js';

const record = (app = 4205110, extra = {}) => ({ primary_appid: app, country_code: 'FR', currency: 'EUR', gross_units_sold: 1, gross_units_returned: 0, net_units_sold: 1, gross_sales_usd: '24.9900', net_sales_usd: '20.8250', ...extra });
function run(pages, appIds = ['4205110', '4786520', '5185460']) {
  let i = 0;
  return fetchSteamSalesRange({ key: 'test', appIds, sinceUtc: '2026-10-16', untilUtc: '2026-11-01', fetchImpl: async url => {
    if (url.pathname.includes('GetChangedDates')) return { ok: true, json: async () => ({ response: { dates: ['2026/10/30'] } }) };
    const page = pages[i++];
    assert.ok(page, 'unexpected extra page');
    if (page.status) return { ok: false, status: page.status };
    return { ok: true, json: async () => ({ response: page }) };
  }});
}
test('combines records across pages and preserves English, Arabic and Russian', async () => {
  const result = await run([
    { max_id: '10', results: [record(), record(4786520)] },
    { max_id: '20', results: [record(), record(5185460), record(4205110, { gross_units_sold: 0, gross_units_returned: -1, net_units_sold: -1, gross_sales_usd: '0', net_sales_usd: '-20.8250' })] },
    { max_id: '20' }
  ]);
  assert.equal(result.complete, true);
  assert.equal(result.rows.length, 3);
  assert.deepEqual(result.rows.map(r => r.app_id), ['4205110', '4786520', '5185460']);
  assert.equal(result.rows[0].units, 2);
  assert.equal(result.rows[0].refunds, 1);
  assert.equal(result.rows[0].net_units, 1);
  assert.equal(result.rows[0].net_revenue, 20.825);
  assert.equal(result.rows[0].gross_revenue, 49.98);
});
test('unknown apps produce explicit warnings while keeping known-app data', async () => {
  const result = await run([
    { max_id: '10', app_info: [{ appid: 999, app_name: 'Future release' }], results: [record(), record(999)] },
    { max_id: '10', results: [] }
  ]);
  assert.equal(result.complete, false);
  assert.equal(result.rows.length, 1);
  assert.equal(result.missingApps[0].appId, '999');
  assert.match(result.warnings[0], /Future release.*missing from STEAM_APP_ID.*sales AND wishlists/);
});
test('empty advancing pages and 64-bit cursors do not truncate sales', async () => {
  const result = await run([
    { max_id: '9007199254740993', results: [] },
    { max_id: '9007199254740994', results: [record()] },
    { max_id: '9007199254740994', results: [] }
  ]);
  assert.equal(result.rows[0].units, 1);
});
test('incomplete or failed later pages reject the entire fetched snapshot', async () => {
  await assert.rejects(run([{ max_id: '10', results: [record()] }, { status: 503 }]), /HTTP 503/);
  await assert.rejects(run([{ max_id: '10' }]), /incomplete/);
  await assert.rejects(run([{ max_id: '0', results: [record()] }]), /without advancing/);
});
test('missing country is retained rather than failing sync', async () => {
  const result = await run([{ max_id: '10', results: [record(4205110, { country_code: '' })] }, { max_id: '10', results: [] }]);
  assert.equal(result.rows[0].country, 'UNKNOWN');
});

test('Steam replacement retries against current rows after a concurrent sync', async t => {
  const headers = ['date', 'net_revenue', 'ingested_at'];
  const ingestedAt = '2026-12-02T04:01:23.784Z';
  const old = '2026-12-01T04:00:00.000Z';
  const newer = '2026-12-02T04:01:39.387Z';
  let revision = 'original';
  let data = [
    [46352, 120, old],
    [46352, 120, old],
    ['2026-11-25', 75, old],
    ['2026-11-24', 40, old]
  ];
  let writes = 0;
  t.mock.method(GoogleSpreadsheet.prototype, 'loadInfo', function () {
    const sheet = { sheetId: 10, headerValues: headers, loadHeaderRow: async () => {} };
    Object.defineProperty(this, 'sheetsByTitle', { value: { Steam_Sales: sheet } });
  });
  t.mock.method(JWT.prototype, 'request', async ({ url, data: body }) => {
    if (url.includes('fields=namedRanges')) {
      return { data: { namedRanges: [{ name: 'reporting_revision_steam_sales', namedRangeId: revision }] } };
    }
    if (url.includes('/values:batchGet')) {
      return { data: { valueRanges: [0, 2].map(col => ({ values: [data.map(row => row[col])] })) } };
    }

    assert.ok(url.endsWith(':batchUpdate'));
    assert.equal(body.requests[0].deleteNamedRange.namedRangeId, revision);
    if (++writes === 1) {
      // Another writer removed the two copies and moved the corrected day to the end.
      data = [...data.slice(2), [46352, 110, newer]];
      revision = 'concurrent';
      throw new Error('Named range already exists');
    }
    const [, marker, deletion, append] = body.requests;
    assert.deepEqual(deletion.deleteDimension.range, {
      sheetId: 10, dimension: 'ROWS', startIndex: 1, endIndex: 2
    });
    const [date, revenue, timestamp] = append.appendCells.rows[0].values;
    assert.deepEqual(date, {
      userEnteredValue: { numberValue: 46351 },
      userEnteredFormat: { numberFormat: { type: 'DATE', pattern: 'yyyy-mm-dd' } }
    });
    assert.equal(revenue.userEnteredValue.numberValue, 72);
    assert.equal(timestamp.userEnteredValue.stringValue, ingestedAt);
    assert.equal(body.requests.length, 4);
    revision = marker.addNamedRange.namedRange.namedRangeId;
    data = [...data.slice(1), [date.userEnteredValue.numberValue, 72, ingestedAt]];
    return { data: {} };
  });

  const result = await replaceSheetDates('steam_sales', headers, ['2026-11-25', '2026-11-26'], [
    { date: '2026-11-25', net_revenue: 72, ingested_at: ingestedAt },
    { date: '2026-11-26', net_revenue: 120, ingested_at: ingestedAt }
  ], { ingestedAt, typedDate: true });

  assert.deepEqual(result, { cleared: 1, rowCount: 1 });
  assert.equal(writes, 2);
  assert.deepEqual(data, [['2026-11-24', 40, old], [46352, 110, newer], [46351, 72, ingestedAt]]);
});
