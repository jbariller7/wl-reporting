import { sign } from 'node:crypto';
import { gunzipSync } from 'node:zlib';
import { parse } from 'csv-parse/sync';
import { replaceSheetDates } from './db.js';

export const columns = 'date country sku product_type title units paid_units downloads customer_price customer_currency proceeds_per_unit proceeds_currency net_proceeds subscription parent_sku ingested_at'.split(' ');
const launch = '2026-12-15';
const day = d => new Date(d).toISOString().slice(0,10);
const reportDate = value => String(value).replace(/^(\d\d)\/(\d\d)\/(\d{4})$/, '$3-$1-$2');
const encode = obj => Buffer.from(JSON.stringify(obj)).toString('base64url');

export function token(env) {
  const now = Math.floor(Date.now()/1000);
  const header = encode({alg:'ES256',kid:env.ASC_KEY_ID,typ:'JWT'});
  const data = header+'.'+encode({iss:env.ASC_ISSUER_ID,iat:now,exp:now+600,aud:'appstoreconnect-v1'});
  return data+'.'+sign('sha256',Buffer.from(data),{
    key:env.ASC_PRIVATE_KEY.replace(/\\n/g,'\n'),dsaEncoding:'ieee-p1363'
  }).toString('base64url');
}

export function parseSales(bytes,date,ingested_at,env={}) {
  const raw = bytes[0]===31 ? gunzipSync(bytes,{maxOutputLength:16000000}) : bytes;
  const records = parse(raw,{bom:true,columns:true,delimiter:'\t',skip_empty_lines:true,trim:true});
  const required = ['SKU','Apple Identifier','Product Type Identifier','Units','Developer Proceeds','Currency of Proceeds','Country Code','Begin Date','Customer Price'];
  if (!records.length || required.some(k=>!(k in records[0]))) throw Error('Invalid Apple report header');
  const app = env.ASC_APP_ID || '6780447024';
  const products = new Set((env.ASC_PRODUCTS || 'wonderlangmonthly,wonderlangfull,wonderlangch1,wonderlangch2,wonderlangch3,wonderlangch4').split(',').map(s=>s.trim()));
  const parent = env.ASC_APP_SKU || records.find(r=>r['Apple Identifier']===app)?.SKU;
  const rows=[];
  for(const r of records) {
    const product_type=r['Product Type Identifier'], sku=r.SKU;
    const download=['1','1F','1T'].includes(product_type) && r['Apple Identifier']===app;
    const parent_sku=r['Parent Identifier']||'';
    const purchase=['IA1','IAY','IA9'].includes(product_type) &&
      (parent && parent_sku ? parent===parent_sku : products.has(sku));
    if(!download && !purchase) continue;
    if(reportDate(r['Begin Date'])!==date || (r['End Date'] && reportDate(r['End Date'])!==date)) throw Error('Apple report date mismatch');
    const units=Number(r.Units), proceeds_per_unit=Number(r['Developer Proceeds']), customer_price=Number(r['Customer Price']);
    const proceeds_currency=r['Currency of Proceeds'];
    if(!r.Units || !r['Developer Proceeds'] || ![units,proceeds_per_unit,customer_price].every(Number.isFinite) ||
      (proceeds_per_unit && !/^[A-Z]{3}$/.test(proceeds_currency))) throw Error('Invalid Apple amounts');
    const net_proceeds=units<0 ? -Math.abs(units*proceeds_per_unit) : units*proceeds_per_unit;
    rows.push({date,country:r['Country Code']||'ZZ',sku,product_type,title:r.Title||'',units,
      paid_units:customer_price||net_proceeds ? units : 0,downloads:download?Math.max(0,units):0,
      customer_price,customer_currency:r['Customer Currency']||'',proceeds_per_unit,proceeds_currency,
      net_proceeds,subscription:r.Subscription||'',parent_sku,ingested_at});
  }
  return rows;
}

export async function syncIOS({sinceUtc,untilUtc},{env=process.env,request=fetch,write=replaceSheetDates}={}) {
  const missing=['ASC_VENDOR_NUMBER','ASC_KEY_ID','ASC_ISSUER_ID','ASC_PRIVATE_KEY'].filter(k=>!env[k]);
  if(missing.length) return {ok:false,msg:'App Store Connect is not configured. Missing '+missing.join(', ')};
  const since=Math.max(Date.parse(launch),Date.parse(day(sinceUtc)));
  const until=Math.min(Date.parse(day(untilUtc)),Date.parse(day(Date.now()))-86400000);
  if(until-since>=31*86400000) return {ok:false,msg:'Select up to 31 days per iOS sync.'};
  const ingestedAt=new Date().toISOString(), dates=[], rows=[], warnings=[];
  let jwt;
  try {jwt=token(env)} catch {return {ok:false,msg:'Invalid App Store Connect signing key'}}
  for(let d=since;d<=until;d+=86400000){
    const date=day(d);
    const query=new URLSearchParams();
    for(const [k,v] of Object.entries({frequency:'DAILY',reportDate:date,reportSubType:'SUMMARY',reportType:'SALES',vendorNumber:env.ASC_VENDOR_NUMBER,version:'1_0'})) query.set('filter['+k+']',v);
    try {
      const res=await request('https://api.appstoreconnect.apple.com/v1/salesReports?'+query,{
        headers:{Authorization:'Bearer '+jwt,Accept:'application/a-gzip'},signal:AbortSignal.timeout(8500)});
      if(res.status===404){warnings.push(date+' report unavailable');continue}
      if(!res.ok) return {ok:false,msg:'Apple sales report '+date+' returned HTTP '+res.status};
      const items=parseSales(Buffer.from(await res.arrayBuffer()),date,ingestedAt,env);
      if(!items.length){warnings.push(date+' no matching WonderLang rows');continue}
      rows.push(...items);dates.push(date);
    } catch {return {ok:false,msg:'Unable to download or validate Apple report for '+date}}
  }
  try {
    if(dates.length) await write('ios_sales',columns,dates,rows,{ingestedAt,createSheet:true});
  } catch {return {ok:false,msg:'iOS sheet write failed. Retry sync.'}}
  return {ok:true,rows:rows.length,dates,warnings,complete:!warnings.length,logs:warnings.map(msg=>({msg,time:ingestedAt,type:'warn'}))};
}
