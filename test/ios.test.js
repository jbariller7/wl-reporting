import test from 'node:test';
import assert from 'node:assert/strict';
import {generateKeyPairSync} from 'node:crypto';
import {gzipSync} from 'node:zlib';
import {parseSales,syncIOS} from '../lib/ios.js';
import runScheduledSync from '../netlify/functions/cron-ios.mjs';

test('the scheduled job fails visibly when the Apple key is missing', async () => {
 const saved = process.env.ASC_PRIVATE_KEY;
 try {
  delete process.env.ASC_PRIVATE_KEY;
  await assert.rejects(runScheduledSync(), /not configured.*ASC_PRIVATE_KEY/);
 } finally {
  if (saved !== undefined) process.env.ASC_PRIVATE_KEY = saved;
 }
});

const date='2026-12-15';
const report=gzipSync([
  'SKU|Apple Identifier|Product Type Identifier|Units|Developer Proceeds|Currency of Proceeds|Country Code|Begin Date|Customer Price|Parent Identifier',
  'wl|6780447024|1F|12|0|EUR|FR|12/15/2026|0|',
  'wonderlangfull|321|IA1|2|20|EUR|FR|12/15/2026|29.99|wl',
  'wonderlangmonthly|123|IAY|1|0|EUR|FR|12/15/2026|0|wl',
  'wonderlangmonthly|123|IAY|1|5|EUR|FR|12/15/2026|6.99|wl',
  'wonderlangfull|321|IA1|-1|20|EUR|FR|12/15/2026|-29.99|wl',
  'wonderlangfull|321|IA3|1|0|EUR|FR|12/15/2026|0|wl',
  'wl|6780447024|7F|42|0|EUR|FR|12/15/2026|0|',
  'other|1234|IA1|2|20|EUR|FR|12/15/2026|29.99|other'
].join('\n').replaceAll('|','\t'));
test('iOS separates downloads, paid sales, trials and refunds; excludes restores, updates and other apps',()=>{
 const rows=parseSales(report,date,'now');
 assert.equal(rows.length,5);
 assert.deepEqual(rows.map(r=>r.paid_units),[0,2,0,1,-1]);
 assert.equal(rows.reduce((n,r)=>n+r.net_proceeds,0),25);
 assert.equal(rows.reduce((n,r)=>n+r.downloads,0),12);
 assert.throws(()=>parseSales(report,'2026-12-16','now'));
});
test('only replace complete Apple dates, never delete a delayed day or invalid report',async()=>{
 const env={ASC_KEY_ID:'abc',ASC_VENDOR_NUMBER:'1',ASC_ISSUER_ID:'issuer',ASC_PRIVATE_KEY:generateKeyPairSync('ec',{namedCurve:'P-256'}).privateKey.export({format:'pem',type:'pkcs8'})};
 const writes=[];
 const opts={env,write:async(...args)=>writes.push(args),request:async url=>url.includes(date)?new Response(report):new Response(null,{status:404})};
 const range={sinceUtc:date,untilUtc:'2026-12-16'};
 const result=await syncIOS(range,opts);
 assert.equal(result.rows,5);
 assert.equal(result.complete,false);
 assert.deepEqual(writes[0][2],[date]);
 assert.equal((await syncIOS(range,{...opts,request:async()=>new Response('invalid')})).ok,false);
 assert.equal(writes.length,1);
});
