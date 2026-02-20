/**
 * ╔═══════════════════════════════════════════════════════════════╗
 * ║  NEXUS TRADING BACKEND v2.0                                   ║
 * ║  Adaptive Momentum Strategy Engine — Alpaca Paper Trading     ║
 * ╚═══════════════════════════════════════════════════════════════╝
 *
 * Run:  node server.js
 * Port: 3001
 *
 * STRATEGY: NEXUS ADAPTIVE MOMENTUM
 *  Phase 1  Market Regime Detection (BULL / BEAR / CHOPPY)
 *  Phase 2  Sector Rotation Scoring
 *  Phase 3  8-Factor Stock Scoring (RSI,MACD,BB,StochRSI,EMA,Vol,CCI,VWAP)
 *  Phase 4  Kelly + Volatility Position Sizing
 *  Phase 5  ATR-Based Dynamic Stop + 4:1 Risk:Reward Target
 *  Phase 6  Portfolio Heat & Daily Drawdown Guardrails
 *  Phase 7  Smart Multi-Trigger Exit (stop/target/trail/time/technical)
 */

'use strict';
const http    = require('http');
const express = require('express');
const { WebSocketServer, WebSocket } = require('ws');
const path    = require('path');

const PORT       = process.env.PORT || 3001;
const PAPER_URL  = 'https://paper-api.alpaca.markets';
const STREAM_URL = 'wss://stream.data.alpaca.markets/v2/iex';
const WS_SLOTS   = 28;

// ─── UNIVERSE ─────────────────────────────────────────────────────────────────
const UNIVERSE_FLAT = [
  {sym:'AAPL', name:'Apple',              sector:'TECH',       base:228},
  {sym:'MSFT', name:'Microsoft',           sector:'TECH',       base:415},
  {sym:'NVDA', name:'NVIDIA',              sector:'TECH',       base:875},
  {sym:'META', name:'Meta Platforms',      sector:'TECH',       base:605},
  {sym:'GOOGL',name:'Alphabet',            sector:'TECH',       base:175},
  {sym:'AMD',  name:'AMD',                 sector:'TECH',       base:175},
  {sym:'ORCL', name:'Oracle',              sector:'TECH',       base:155},
  {sym:'CRM',  name:'Salesforce',          sector:'TECH',       base:295},
  {sym:'ADBE', name:'Adobe',               sector:'TECH',       base:465},
  {sym:'INTC', name:'Intel',               sector:'TECH',       base:22},
  {sym:'QCOM', name:'Qualcomm',            sector:'TECH',       base:165},
  {sym:'TXN',  name:'Texas Instruments',   sector:'TECH',       base:195},
  {sym:'NOW',  name:'ServiceNow',          sector:'TECH',       base:995},
  {sym:'INTU', name:'Intuit',              sector:'TECH',       base:625},
  {sym:'MU',   name:'Micron',              sector:'TECH',       base:105},
  {sym:'LRCX', name:'Lam Research',        sector:'TECH',       base:855},
  {sym:'KLAC', name:'KLA Corp',            sector:'TECH',       base:785},
  {sym:'PANW', name:'Palo Alto',           sector:'TECH',       base:375},
  {sym:'CRWD', name:'CrowdStrike',         sector:'TECH',       base:395},
  {sym:'AVGO', name:'Broadcom',            sector:'TECH',       base:195, supp:true},
  {sym:'AMAT', name:'Applied Materials',   sector:'TECH',       base:195, supp:true},
  {sym:'SNPS', name:'Synopsys',            sector:'TECH',       base:495, supp:true},
  {sym:'CDNS', name:'Cadence',             sector:'TECH',       base:285, supp:true},
  {sym:'MRVL', name:'Marvell Tech',        sector:'TECH',       base:95,  supp:true},
  {sym:'JNJ',  name:'Johnson & Johnson',   sector:'HEALTH',     base:158},
  {sym:'PFE',  name:'Pfizer',              sector:'HEALTH',     base:28},
  {sym:'UNH',  name:'UnitedHealth',        sector:'HEALTH',     base:585},
  {sym:'ABBV', name:'AbbVie',              sector:'HEALTH',     base:185},
  {sym:'MRK',  name:'Merck',               sector:'HEALTH',     base:125},
  {sym:'LLY',  name:'Eli Lilly',           sector:'HEALTH',     base:805},
  {sym:'BMY',  name:'Bristol-Myers',       sector:'HEALTH',     base:55},
  {sym:'AMGN', name:'Amgen',               sector:'HEALTH',     base:295},
  {sym:'GILD', name:'Gilead',              sector:'HEALTH',     base:95},
  {sym:'ISRG', name:'Intuitive Surgical',  sector:'HEALTH',     base:525},
  {sym:'VRTX', name:'Vertex Pharma',       sector:'HEALTH',     base:455},
  {sym:'REGN', name:'Regeneron',           sector:'HEALTH',     base:815},
  {sym:'TMO',  name:'Thermo Fisher',       sector:'HEALTH',     base:545, supp:true},
  {sym:'DHR',  name:'Danaher',             sector:'HEALTH',     base:235, supp:true},
  {sym:'MCK',  name:'McKesson',            sector:'HEALTH',     base:625, supp:true},
  {sym:'CVS',  name:'CVS Health',          sector:'HEALTH',     base:65,  supp:true},
  {sym:'JPM',  name:'JPMorgan Chase',      sector:'FINANCE',    base:248},
  {sym:'BAC',  name:'Bank of America',     sector:'FINANCE',    base:43},
  {sym:'GS',   name:'Goldman Sachs',       sector:'FINANCE',    base:595},
  {sym:'MS',   name:'Morgan Stanley',      sector:'FINANCE',    base:115},
  {sym:'WFC',  name:'Wells Fargo',         sector:'FINANCE',    base:72},
  {sym:'C',    name:'Citigroup',           sector:'FINANCE',    base:72},
  {sym:'BLK',  name:'BlackRock',           sector:'FINANCE',    base:985},
  {sym:'SCHW', name:'Charles Schwab',      sector:'FINANCE',    base:75},
  {sym:'AXP',  name:'American Express',    sector:'FINANCE',    base:255},
  {sym:'CME',  name:'CME Group',           sector:'FINANCE',    base:225},
  {sym:'PGR',  name:'Progressive',         sector:'FINANCE',    base:235},
  {sym:'V',    name:'Visa',                sector:'FINANCE',    base:285, supp:true},
  {sym:'MA',   name:'Mastercard',          sector:'FINANCE',    base:495, supp:true},
  {sym:'ICE',  name:'ICE',                 sector:'FINANCE',    base:165, supp:true},
  {sym:'AMZN', name:'Amazon',              sector:'CONSUMER',   base:225},
  {sym:'TSLA', name:'Tesla',               sector:'CONSUMER',   base:185},
  {sym:'HD',   name:'Home Depot',          sector:'CONSUMER',   base:395},
  {sym:'NKE',  name:'Nike',                sector:'CONSUMER',   base:85},
  {sym:'MCD',  name:"McDonald's",          sector:'CONSUMER',   base:295},
  {sym:'SBUX', name:'Starbucks',           sector:'CONSUMER',   base:95},
  {sym:'TGT',  name:'Target',              sector:'CONSUMER',   base:145},
  {sym:'LOW',  name:"Lowe's",              sector:'CONSUMER',   base:235},
  {sym:'BKNG', name:'Booking Holdings',    sector:'CONSUMER',   base:4350},
  {sym:'YUM',  name:'Yum! Brands',         sector:'CONSUMER',   base:135},
  {sym:'LULU', name:'Lululemon',           sector:'CONSUMER',   base:275},
  {sym:'WMT',  name:'Walmart',             sector:'CONSUMER',   base:95,  supp:true},
  {sym:'COST', name:'Costco',              sector:'CONSUMER',   base:885, supp:true},
  {sym:'XOM',  name:'ExxonMobil',          sector:'ENERGY',     base:115},
  {sym:'CVX',  name:'Chevron',             sector:'ENERGY',     base:155},
  {sym:'COP',  name:'ConocoPhillips',      sector:'ENERGY',     base:115},
  {sym:'SLB',  name:'SLB',                 sector:'ENERGY',     base:44},
  {sym:'EOG',  name:'EOG Resources',       sector:'ENERGY',     base:125},
  {sym:'VLO',  name:'Valero Energy',       sector:'ENERGY',     base:175},
  {sym:'MPC',  name:'Marathon Petroleum',  sector:'ENERGY',     base:195},
  {sym:'OKE',  name:'ONEOK',               sector:'ENERGY',     base:85},
  {sym:'HAL',  name:'Halliburton',         sector:'ENERGY',     base:35,  supp:true},
  {sym:'KMI',  name:'Kinder Morgan',       sector:'ENERGY',     base:25,  supp:true},
  {sym:'BKR',  name:'Baker Hughes',        sector:'ENERGY',     base:38,  supp:true},
  {sym:'CAT',  name:'Caterpillar',         sector:'INDUSTRIAL', base:385},
  {sym:'GE',   name:'GE Aerospace',        sector:'INDUSTRIAL', base:175},
  {sym:'BA',   name:'Boeing',              sector:'INDUSTRIAL', base:175},
  {sym:'UPS',  name:'United Parcel',       sector:'INDUSTRIAL', base:125},
  {sym:'RTX',  name:'RTX Corp',            sector:'INDUSTRIAL', base:115},
  {sym:'LMT',  name:'Lockheed Martin',     sector:'INDUSTRIAL', base:545},
  {sym:'DE',   name:'Deere & Co',          sector:'INDUSTRIAL', base:385},
  {sym:'MMM',  name:'3M Company',          sector:'INDUSTRIAL', base:125},
  {sym:'GD',   name:'General Dynamics',    sector:'INDUSTRIAL', base:275},
  {sym:'NOC',  name:'Northrop Grumman',    sector:'INDUSTRIAL', base:475},
  {sym:'HON',  name:'Honeywell',           sector:'INDUSTRIAL', base:215, supp:true},
  {sym:'FDX',  name:'FedEx',               sector:'INDUSTRIAL', base:255, supp:true},
  {sym:'EMR',  name:'Emerson Electric',    sector:'INDUSTRIAL', base:115, supp:true},
  {sym:'PWR',  name:'Quanta Services',     sector:'INDUSTRIAL', base:295, supp:true},
  {sym:'FCX',  name:'Freeport-McMoRan',    sector:'MATERIALS',  base:48},
  {sym:'NEM',  name:'Newmont',             sector:'MATERIALS',  base:45},
  {sym:'LIN',  name:'Linde PLC',           sector:'MATERIALS',  base:455},
  {sym:'APD',  name:'Air Products',        sector:'MATERIALS',  base:285},
  {sym:'SHW',  name:'Sherwin-Williams',    sector:'MATERIALS',  base:355},
  {sym:'ECL',  name:'Ecolab',              sector:'MATERIALS',  base:225},
  {sym:'PPG',  name:'PPG Industries',      sector:'MATERIALS',  base:125},
  {sym:'NUE',  name:'Nucor Corp',          sector:'MATERIALS',  base:165},
  {sym:'ALB',  name:'Albemarle',           sector:'MATERIALS',  base:115},
  {sym:'DD',   name:'DuPont',              sector:'MATERIALS',  base:85,  supp:true},
  {sym:'AMT',  name:'American Tower',      sector:'REALESTATE', base:195},
  {sym:'PLD',  name:'Prologis',            sector:'REALESTATE', base:115},
  {sym:'SPG',  name:'Simon Property',      sector:'REALESTATE', base:165},
  {sym:'EQIX', name:'Equinix',             sector:'REALESTATE', base:785},
  {sym:'DLR',  name:'Digital Realty',      sector:'REALESTATE', base:155},
  {sym:'O',    name:'Realty Income',       sector:'REALESTATE', base:55},
  {sym:'PSA',  name:'Public Storage',      sector:'REALESTATE', base:295},
  {sym:'WY',   name:'Weyerhaeuser',        sector:'REALESTATE', base:35},
  {sym:'CBRE', name:'CBRE Group',          sector:'REALESTATE', base:125, supp:true},
  {sym:'NEE',  name:'NextEra Energy',      sector:'UTILITIES',  base:75},
  {sym:'DUK',  name:'Duke Energy',         sector:'UTILITIES',  base:115},
  {sym:'SO',   name:'Southern Company',    sector:'UTILITIES',  base:90},
  {sym:'AEP',  name:'Amer. Electric',      sector:'UTILITIES',  base:90},
  {sym:'EXC',  name:'Exelon',              sector:'UTILITIES',  base:40},
  {sym:'XEL',  name:'Xcel Energy',         sector:'UTILITIES',  base:60},
  {sym:'CEG',  name:'Constellation Energy',sector:'UTILITIES',  base:215},
  {sym:'ED',   name:'Con Edison',          sector:'UTILITIES',  base:95},
  {sym:'ENPH', name:'Enphase Energy',      sector:'UTILITIES',  base:65,  supp:true},
];

const SYM_META = {};
UNIVERSE_FLAT.forEach(s => { SYM_META[s.sym] = s; });

// ─── INDICATORS ───────────────────────────────────────────────────────────────
function ema(p, n) {
  if (!p || p.length < n) return null;
  const k = 2/(n+1);
  let e = p.slice(0,n).reduce((a,b)=>a+b,0)/n;
  for (let i=n; i<p.length; i++) e = p[i]*k + e*(1-k);
  return e;
}
function sma(p, n) {
  if (!p || p.length < n) return null;
  return p.slice(-n).reduce((a,b)=>a+b,0)/n;
}
function rsi(p, n=14) {
  if (!p || p.length < n+1) return null;
  const ch = p.slice(-n-1);
  let g=0, l=0;
  for (let i=1; i<ch.length; i++) { const d=ch[i]-ch[i-1]; d>0?g+=d:l-=d; }
  g/=n; l/=n;
  return l===0 ? 100 : +(100 - 100/(1+g/l)).toFixed(2);
}
function macd(p) {
  if (!p || p.length < 26) return null;
  const e12=ema(p,12), e26=ema(p,26);
  return (e12===null||e26===null) ? null : +(e12-e26).toFixed(4);
}
function macdSignal(p) {
  if (!p || p.length < 35) return null;
  const s=[];
  for (let i=26;i<=p.length;i++) { const m=macd(p.slice(0,i)); if(m!==null) s.push(m); }
  return s.length>=9 ? ema(s,9) : null;
}
function bollinger(p, n=20) {
  if (!p || p.length < n) return null;
  const sl=p.slice(-n), mean=sl.reduce((a,b)=>a+b,0)/n;
  const std=Math.sqrt(sl.reduce((a,x)=>a+(x-mean)**2,0)/n);
  return { upper:mean+2*std, mid:mean, lower:mean-2*std, std };
}
function atr(p, n=14) {
  if (!p || p.length < n+1) return null;
  const trs=[];
  for (let i=1;i<p.length;i++) trs.push(Math.abs(p[i]-p[i-1]));
  if (trs.length < n) return null;
  return trs.slice(-n).reduce((a,b)=>a+b,0)/n;
}
function stochRSI(p, n=14) {
  if (!p || p.length < n*2+1) return null;
  const s=[];
  for (let i=n;i<=p.length;i++) { const r=rsi(p.slice(0,i),n); if(r!==null) s.push(r); }
  if (s.length < n) return null;
  const sl=s.slice(-n), lo=Math.min(...sl), hi=Math.max(...sl);
  return hi===lo ? 50 : +((s[s.length-1]-lo)/(hi-lo)*100).toFixed(1);
}
function trend(p) {
  if (!p || p.length < 50) return 0;
  const e20=ema(p,20), e50=ema(p,50);
  return (e20&&e50) ? (e20>e50?1:-1) : 0;
}
function realizedVol(p, n=20) {
  if (!p || p.length < n+1) return null;
  const rets=[];
  for (let i=1;i<p.length;i++) rets.push(Math.log(p[i]/p[i-1]));
  const recent=rets.slice(-n), mean=recent.reduce((a,b)=>a+b,0)/n;
  const v=recent.reduce((a,r)=>a+(r-mean)**2,0)/n;
  return Math.sqrt(v*252);
}
function cci(p, n=20) {
  if (!p || p.length < n) return null;
  const sl=p.slice(-n), mean=sl.reduce((a,b)=>a+b,0)/n;
  const mad=sl.reduce((a,x)=>a+Math.abs(x-mean),0)/n;
  return mad===0 ? 0 : (p[p.length-1]-mean)/(0.015*mad);
}
function vwap(p, vols) {
  if (!p || !vols || p.length < 2) return null;
  const n=Math.min(p.length,vols.length,20);
  let pvSum=0, vSum=0;
  for (let i=p.length-n; i<p.length; i++) { pvSum+=p[i]*(vols[i]||0); vSum+=vols[i]||0; }
  return vSum>0 ? pvSum/vSum : null;
}

// ─── STATE ────────────────────────────────────────────────────────────────────
const S = {
  apiKey:'', apiSecret:'', connected:false, running:false,
  marketData:{}, priceHistory:{}, volumeHistory:{},
  account:null, startEquity:null,
  positions:{}, positionMeta:{},
  pendingOrders: new Set(),
  tradeLog:[], tick:0,
  regime:'UNKNOWN', sectorScores:{},
  cooldown:{}, marketOpen:false,
  winLoss:[],
  cfg:{
    maxPositions:8, maxPerSector:2, cashReserve:0.20,
    targetPct:5, stopPct:2, posSizePct:15,
    rsiBuy:45, rsiSell:68, minScore:0.50,
    scanMs:10000, useKelly:true, useATR:true, useTrail:true, useTimeStop:true,
  },
};

// ─── MARKET REGIME ────────────────────────────────────────────────────────────
function detectRegime() {
  const syms = Object.keys(S.priceHistory).filter(sym => S.priceHistory[sym].length >= 52);
  if (syms.length < 10) return 'UNKNOWN';
  let above=0, below=0, totalVol=0, volN=0;
  for (const sym of syms) {
    const p=S.priceHistory[sym], e50=ema(p,50), price=p[p.length-1];
    if (e50!==null) price>e50 ? above++ : below++;
    const rv=realizedVol(p,20);
    if (rv!==null) { totalVol+=rv; volN++; }
  }
  const total=above+below; if (total<5) return 'UNKNOWN';
  const breadth=above/total, avgVol=volN>0?totalVol/volN:0.2;
  const prev=S.regime;
  let r;
  if (breadth>0.60 && avgVol<0.30) r='BULL';
  else if (breadth<0.40)            r='BEAR';
  else                              r='CHOPPY';
  if (r!==prev) log(`REGIME: ${prev} -> ${r} (breadth=${(breadth*100).toFixed(0)}% vol=${(avgVol*100).toFixed(1)}%)`);
  S.regime=r;
  return r;
}

function regimeMaxPos()   { if(S.regime==='BULL') return S.cfg.maxPositions; if(S.regime==='BEAR') return Math.max(2,Math.floor(S.cfg.maxPositions/2)); return Math.max(4,Math.floor(S.cfg.maxPositions*0.75)); }
function regimeThreshold(){ if(S.regime==='BEAR') return Math.min(0.80,S.cfg.minScore+0.20); if(S.regime==='CHOPPY') return Math.min(0.70,S.cfg.minScore+0.10); return S.cfg.minScore; }
function regimeSectors(all){ return S.regime==='BEAR' ? all.filter(s=>['HEALTH','UTILITIES','CONSUMER'].includes(s)) : all; }

// ─── SECTOR ROTATION ─────────────────────────────────────────────────────────
function scoreSectors() {
  const sectors=[...new Set(UNIVERSE_FLAT.map(s=>s.sector))];
  const scores={};
  for (const sec of sectors) {
    const stocks=UNIVERSE_FLAT.filter(s=>s.sector===sec);
    let sigs=0,ups=0,rsiRoom=0,n=0;
    for (const s of stocks) {
      const p=S.priceHistory[s.sym], d=S.marketData[s.sym];
      if (!p||p.length<26||!d||d.seeded) continue;
      const r=rsi(p), m=macd(p), t=trend(p);
      n++;
      if (t>0) ups++;
      if (r!==null&&r<S.cfg.rsiBuy) { sigs++; rsiRoom+=(S.cfg.rsiBuy-r)/S.cfg.rsiBuy; }
      if (m!==null&&m>0) sigs+=0.5;
    }
    scores[sec] = n===0 ? 0 : (ups/n)*0.4 + (sigs/(n*1.5))*0.35 + (rsiRoom/n)*0.25;
  }
  S.sectorScores=scores;
  return scores;
}
function sectorMult(sector) { return 0.85 + (S.sectorScores[sector]||0.5)*0.30; }

// ─── KELLY SIZING ─────────────────────────────────────────────────────────────
function kellyFrac() {
  const h=S.winLoss.slice(-30);
  if (h.length<5) return 0.15;
  const wins=h.filter(x=>x>0), losses=h.filter(x=>x<=0);
  if (!wins.length||!losses.length) return 0.15;
  const W=wins.length/h.length;
  const R=(wins.reduce((a,b)=>a+b,0)/wins.length) / Math.abs(losses.reduce((a,b)=>a+b,0)/losses.length || 0.01);
  const k=(W*R-(1-W))/R;
  return Math.min(0.25, Math.max(0.05, k*0.5));
}

function calcSize(sym, equity) {
  const p=S.priceHistory[sym], rv=p?realizedVol(p,20):null;
  const kf=kellyFrac();
  let frac=kf;
  if (rv&&rv>0) frac=kf*(0.18/rv);
  if (S.regime==='BEAR')   frac*=0.60;
  if (S.regime==='CHOPPY') frac*=0.80;
  frac=Math.min(0.25,Math.max(0.05,frac));
  const price=S.marketData[sym]?.price;
  if (!price) return null;
  const qty=Math.floor(equity*frac/price);
  return { qty, cost:qty*price, frac:+(frac*100).toFixed(1) };
}

function calcStopTarget(sym, entry) {
  const p=S.priceHistory[sym];
  const a=p?atr(p,14):null;
  if (a&&a>0) {
    return { stop:+(entry-a*2).toFixed(4), target:+(entry+a*4).toFixed(4), atr:a, rr:2.0, method:'ATR2/4' };
  }
  return { stop:+(entry*(1-S.cfg.stopPct/100)).toFixed(4), target:+(entry*(1+S.cfg.targetPct/100)).toFixed(4), atr:null, rr:S.cfg.targetPct/S.cfg.stopPct, method:'PCT' };
}

// ─── 8-FACTOR SIGNAL SCORING ──────────────────────────────────────────────────
//
//  Factor         Weight   Notes
//  ─────────────  ──────   ─────────────────────────────────────────────
//  RSI depth        22%    Oversold severity below buy threshold
//  MACD histogram   20%    MACD above its signal line
//  Bollinger Band   14%    Price near lower band = statistical undervalue
//  StochRSI         14%    RSI itself oversold = double confirmation
//  EMA trend        12%    EMA20 > EMA50 = structural uptrend
//  Volume surge     10%    Above-average volume confirms the move
//  CCI extreme       5%    CCI < -100 = oversold on 3rd indicator
//  VWAP deviation    3%    Price below VWAP = institutions not yet buying
//
//  Sector rotation multiplier applied after scoring (0.85 - 1.15)
//
function scoreSignal(sym) {
  const d=S.marketData[sym];
  if (!d||d.seeded||!d.price) return null;
  const p=S.priceHistory[sym]||[];
  if (p.length<26) return null;

  const r=rsi(p), m=macd(p), sig=macdSignal(p);
  const bb=bollinger(p), sr=stochRSI(p), tr=trend(p);
  const vols=S.volumeHistory[sym]||[];
  const ci=cci(p), vw=vwap(p,vols);

  if (r===null||m===null) return null;
  if (r>=S.cfg.rsiBuy)    return null;
  if (m<=0)               return null;
  if (d.changePct<=-4)    return null;
  if (tr<0)               return null;

  // Factor scores 0-1
  const f1=Math.min(1,(S.cfg.rsiBuy-r)/S.cfg.rsiBuy);
  const hist=(sig!==null)?m-sig:m;
  const f2=Math.min(1,Math.max(0,hist*8));
  let f3=0.4;
  if (bb) { const rng=bb.upper-bb.lower; if(rng>0) f3=Math.max(0,Math.min(1,1-(d.price-bb.lower)/rng)); }
  const f4=sr!==null?Math.min(1,Math.max(0,(40-sr)/40)):0.3;
  const e20=ema(p,20),e50=ema(p,50);
  let f5=0.5;
  if (e20&&e50&&e50>0) f5=Math.min(1,0.6+(e20-e50)/e50*5);
  let f6=0.4;
  if (vols.length>=3&&d.volume>0) {
    const avg=vols.slice(-20).reduce((a,b)=>a+b,0)/vols.length;
    f6=Math.min(1,Math.max(0,(avg>0?d.volume/avg:1-0.5)/2));
  }
  let f7=0.4;
  if (ci!==null) f7=ci<-100?Math.min(1,(-ci-100)/200):0.2;
  let f8=0.4;
  if (vw&&d.price<vw) f8=Math.min(1,(vw-d.price)/vw*20);

  const raw=f1*0.22+f2*0.20+f3*0.14+f4*0.14+f5*0.12+f6*0.10+f7*0.05+f8*0.03;
  const score=Math.min(1, raw*sectorMult(SYM_META[sym]?.sector||''));

  return {
    score:+score.toFixed(4), raw:+raw.toFixed(4),
    factors:{ rsi:r, macd:+m.toFixed(4), srsi:sr, trend:tr, cci:ci?+ci.toFixed(1):null,
              bbPct:bb?Math.round((d.price-bb.lower)/(bb.upper-bb.lower)*100):null,
              vwap:vw?+vw.toFixed(2):null, f1,f2,f3,f4,f5,f6,f7,f8 },
  };
}

// ─── SELL SIGNAL ENGINE ───────────────────────────────────────────────────────
//
//  EXIT PRIORITY ORDER:
//  A  ATR-based stop (below entry - 2*ATR)         → protect capital first
//  B  Hard % stop fallback (1.5x configured stop)  → catch gaps
//  C  Take profit at target (entry + 4*ATR)        → bank gains
//  D  Trailing stop once halfway to target         → protect profits
//  E  Time stop: 3:50 PM ET (avoid overnight)      → no holding risk
//  F  Overbought reversal (RSI > 68 + MACD cross)  → momentum fading
//  G  Bollinger upper band breach + RSI > 65       → statistically extended
//
function sellReason(sym) {
  const pos=S.positions[sym], meta=S.positionMeta[sym], d=S.marketData[sym];
  if (!pos||!meta||!d||!d.price) return null;

  const price=d.price, avgPx=pos.avgPrice;
  const pnlPct=(price-avgPx)/avgPx*100;
  const p=S.priceHistory[sym]||[];

  if (meta.peakPct===undefined||pnlPct>meta.peakPct) meta.peakPct=pnlPct;

  // A: ATR stop
  if (meta.stopPrice&&price<=meta.stopPrice) return 'ATR_STOP';
  // B: Hard % stop
  if (pnlPct<=-(S.cfg.stopPct*1.5)) return 'STOP_LOSS';
  // C: Take profit
  if (meta.targetPrice&&price>=meta.targetPrice) return 'TAKE_PROFIT';
  // D: Trailing stop
  if (S.cfg.useTrail) {
    const a=p.length>15?atr(p,14):null;
    const halfTgt=meta.targetPrice?(meta.targetPrice-avgPx)*0.5+avgPx:null;
    if (halfTgt&&price>halfTgt&&a) {
      const tStop=price-a*1.5;
      meta.trailStop=Math.max(tStop,meta.trailStop||0);
      if (price<=meta.trailStop) return 'TRAIL_STOP';
    }
  }
  // E: Time stop
  if (S.cfg.useTimeStop&&S.marketOpen&&isNearClose()) return 'TIME_STOP';
  // F+G: Technical
  if (p.length<26) return null;
  const r=rsi(p), m=macd(p), sig=macdSignal(p), bb=bollinger(p);
  if (r!==null&&r>S.cfg.rsiSell&&m!==null&&sig!==null&&m<sig) return 'OVERBOUGHT';
  if (bb&&price>=bb.upper&&r!==null&&r>65) return 'BB_UPPER';
  return null;
}

// ─── PORTFOLIO RISK ────────────────────────────────────────────────────────────
function portfolioHeat(equity) {
  let heat=0;
  for (const [sym,pos] of Object.entries(S.positions)) {
    const meta=S.positionMeta[sym], d=S.marketData[sym];
    if (!meta||!d||!d.price) continue;
    const stopPx=meta.stopPrice||pos.avgPrice*(1-S.cfg.stopPct/100);
    heat+=Math.max(0,(d.price-stopPx)*pos.qty);
  }
  return equity>0?heat/equity:0;
}
function dailyDrawdown(equity) {
  if (!S.startEquity||S.startEquity<=0) return 0;
  return (S.startEquity-equity)/S.startEquity;
}

// ─── ALPACA CLIENT ─────────────────────────────────────────────────────────────
async function alpacaFetch(url, opts={}) {
  const res=await fetch(url,{
    ...opts,
    headers:{ 'APCA-API-KEY-ID':S.apiKey, 'APCA-API-SECRET-KEY':S.apiSecret, 'Content-Type':'application/json', ...(opts.headers||{}) },
  });
  if (!res.ok&&res.status!==204) { const t=await res.text(); throw new Error(`${res.status}: ${t}`); }
  if (res.status===204) return {};
  return res.json();
}
const alpacaGet    = url       => alpacaFetch(url);
const alpacaPost   = (url,b)   => alpacaFetch(url,{method:'POST',body:JSON.stringify(b)});
const alpacaDel    = url       => alpacaFetch(url,{method:'DELETE'});

async function refreshAccount() {
  S.account = await alpacaGet(`${PAPER_URL}/v2/account`);
  if (!S.startEquity) S.startEquity=parseFloat(S.account.equity);
}
async function refreshPositions() {
  const raw=await alpacaGet(`${PAPER_URL}/v2/positions`);
  const np={};
  raw.forEach(p=>{
    np[p.symbol]={ qty:Math.abs(parseFloat(p.qty)), avgPrice:parseFloat(p.avg_entry_price),
      marketValue:parseFloat(p.market_value), unrealizedPL:parseFloat(p.unrealized_pl),
      unrealizedPLpct:parseFloat(p.unrealized_plpc)*100 };
    if (!S.positionMeta[p.symbol]) S.positionMeta[p.symbol]={ openDate:'prior', peakPct:0 };
  });
  for (const s of Object.keys(S.positions)) { if (!np[s]) delete S.positionMeta[s]; }
  S.positions=np;
}
async function importHistory() {
  const orders=await alpacaGet(`${PAPER_URL}/v2/orders?status=filled&limit=500&direction=desc`);
  if (!orders?.length) return;
  const ids=new Set(S.tradeLog.map(t=>t.alpacaOrderId));
  const imp=[];
  for (const o of orders) {
    if (ids.has(o.id)) continue;
    const sym=o.symbol, meta=SYM_META[sym]||{};
    const qty=parseFloat(o.filled_qty||o.qty||0), px=parseFloat(o.filled_avg_price||0);
    imp.push({ id:uid(),alpacaOrderId:o.id,ts:o.filled_at?new Date(o.filled_at).toLocaleTimeString():'—',
      sym,action:o.side.toUpperCase(),shares:qty,price:px,
      cost:o.side==='buy'?px*qty:undefined,proceeds:o.side==='sell'?px*qty:undefined,
      pnl:undefined,reason:'IMPORTED',sector:meta.sector||'—',supp:meta.supp||false,imported:true });
  }
  if (imp.length) { S.tradeLog=[...S.tradeLog,...imp]; log(`Imported ${imp.length} orders`); }
}
async function closePos(sym) {
  try { await alpacaDel(`${PAPER_URL}/v2/positions/${sym}`); return {id:`close-${sym}`}; }
  catch(e) { const pos=S.positions[sym]; if(pos) return alpacaPost(`${PAPER_URL}/v2/orders`,{symbol:sym,qty:String(pos.qty),side:'sell',type:'market',time_in_force:'day'}); throw e; }
}
async function buyOrder(sym,qty) {
  return alpacaPost(`${PAPER_URL}/v2/orders`,{symbol:sym,qty:String(qty),side:'buy',type:'market',time_in_force:'day'});
}

// ─── ALPACA WS STREAM ─────────────────────────────────────────────────────────
const Stream={
  ws:null, ready:false, retries:0, retryTimer:null, batchOffset:0, currentBatch:[],
  connect() {
    if (this.retryTimer) { clearTimeout(this.retryTimer); this.retryTimer=null; }
    if (this.ws) { this.ws._manual=true; try{this.ws.close();}catch(e){} this.ws=null; }
    this.ready=false;
    if (!S.apiKey) return;
    log('WS: connecting...');
    broadcast({type:'stream_status',status:'CONNECTING',color:'amber'});
    const ws=new WebSocket(STREAM_URL);
    this.ws=ws;
    const timer=setTimeout(()=>{ if(ws.readyState!==WebSocket.OPEN){ws._manual=true;ws.close();this.scheduleRetry();} },10000);
    ws.on('open',()=>{ clearTimeout(timer); this.retries=0; ws.send(JSON.stringify({action:'auth',key:S.apiKey,secret:S.apiSecret})); });
    ws.on('message',data=>{ let msgs; try{msgs=JSON.parse(data);}catch{return;} if(!Array.isArray(msgs))msgs=[msgs]; msgs.forEach(m=>this.handle(m)); });
    ws.on('error',e=>{ clearTimeout(timer); log('WS err:'+e.message); });
    ws.on('close',()=>{ clearTimeout(timer); this.ready=false; if(ws._manual)return; broadcast({type:'stream_status',status:'DISCONNECTED',color:'red'}); this.scheduleRetry(); });
  },
  handle(msg) {
    switch(msg.T) {
      case 'success':
        if (msg.msg==='authenticated') { this.subscribe(); }
        break;
      case 'subscription':
        this.ready=true;
        broadcast({type:'stream_status',status:`LIVE ${(msg.trades||[]).length} syms`,color:'green'});
        log(`WS subscribed ${(msg.trades||[]).length} symbols`);
        break;
      case 't': this.onTrade(msg); break;
      case 'b': this.onBar(msg);   break;
      case 'q': this.onQuote(msg); break;
      case 'error': log(`WS ${msg.code}: ${msg.msg}`); if(msg.code===406) return; break;
    }
  },
  onTrade(msg) {
    const sym=msg.S,price=msg.p,size=msg.s||0;
    if (!sym||!price) return;
    if (!S.priceHistory[sym]) S.priceHistory[sym]=[];
    S.priceHistory[sym].push(price);
    if (S.priceHistory[sym].length>80) S.priceHistory[sym].shift();
    const d=S.marketData[sym]||{}, prev=d.prevClose||price;
    S.marketData[sym]={...d,price,change:+(price-prev).toFixed(2),changePct:+((price-prev)/prev*100).toFixed(2),
      high:Math.max(d.high||price,price),low:Math.min(d.low||price,price),volume:(d.volume||0)+size,seeded:false,lastUpdate:Date.now()};
  },
  onBar(msg) {
    const sym=msg.S; if(!sym||!S.marketData[sym]) return;
    const d=S.marketData[sym];
    d.high=Math.max(d.high||0,msg.h); d.low=Math.min(d.low||Infinity,msg.l); d.volume=msg.v||d.volume;
    if (!S.volumeHistory[sym]) S.volumeHistory[sym]=[];
    if (msg.v) { S.volumeHistory[sym].push(msg.v); if(S.volumeHistory[sym].length>30) S.volumeHistory[sym].shift(); }
    if (msg.c&&d.seeded) this.onTrade({S:sym,p:msg.c,s:0});
  },
  onQuote(msg) {
    const sym=msg.S; if(!sym||!S.marketData[sym]) return;
    const price=msg.ap||msg.bp;
    if (price&&price>0&&S.marketData[sym].seeded) this.onTrade({S:sym,p:price,s:0});
  },
  subscribe() {
    const syms=this.nextBatch();
    this.ws.send(JSON.stringify({action:'subscribe',trades:syms,quotes:syms,bars:syms}));
    this.currentBatch=syms;
  },
  nextBatch() {
    const held=Object.keys(S.positions);
    const pool=UNIVERSE_FLAT.map(s=>s.sym).filter(sym=>!held.includes(sym));
    const slots=Math.max(0,WS_SLOTS-held.length);
    this.batchOffset=this.batchOffset%Math.max(1,pool.length);
    const win=[];
    for (let i=0;i<slots&&i<pool.length;i++) win.push(pool[(this.batchOffset+i)%pool.length]);
    this.batchOffset+=slots;
    return [...new Set([...held,...win])].slice(0,WS_SLOTS);
  },
  advance() {
    if (!this.ws||!this.ready||this.ws.readyState!==WebSocket.OPEN) return;
    const prev=[...this.currentBatch], next=this.nextBatch();
    const leaving=prev.filter(s=>!next.includes(s)), arriving=next.filter(s=>!prev.includes(s));
    if (leaving.length)  this.ws.send(JSON.stringify({action:'unsubscribe',trades:leaving,quotes:leaving,bars:leaving}));
    if (arriving.length) this.ws.send(JSON.stringify({action:'subscribe',trades:arriving,quotes:arriving,bars:arriving}));
    this.currentBatch=next;
    const pct=Math.min(100,Math.round(this.batchOffset/UNIVERSE_FLAT.length*100))%101;
    broadcast({type:'stream_status',status:`SCAN ${pct}% • ${next.length} live`,color:'green'});
  },
  scheduleRetry() {
    if (!S.apiKey) return;
    const delay=Math.min(3000*Math.pow(2,this.retries),30000);
    this.retries++;
    this.retryTimer=setTimeout(()=>this.connect(),delay);
    broadcast({type:'stream_status',status:`RECONNECT ${Math.round(delay/1000)}s`,color:'amber'});
  },
};

// ─── STRATEGY LOOP ────────────────────────────────────────────────────────────
let stratTimer=null;
async function runStrategy() {
  if (!S.connected||!S.account) return;
  S.tick++;
  try { await refreshAccount(); await refreshPositions(); } catch(e) { log('Refresh err: '+e.message); }

  Stream.advance();
  detectRegime();
  scoreSectors();

  const equity=parseFloat(S.account.equity||100000);
  const bp=parseFloat(S.account.buying_power||0);

  // Safety checks
  if (dailyDrawdown(equity)>0.05) {
    log('RISK HALT: 5% daily drawdown limit hit'); broadcast({type:'risk_halt',reason:'DRAWDOWN_5PCT'}); broadcastState(); return;
  }
  const heat=portfolioHeat(equity);
  broadcast({type:'portfolio_heat',heat:+(heat*100).toFixed(2),regime:S.regime});

  // ── SELL PASS ──────────────────────────────────────────────────────────────
  for (const sym of Object.keys(S.positions)) {
    if (S.pendingOrders.has(sym)) continue;
    const reason=sellReason(sym); if (!reason) continue;
    const meta=S.positionMeta[sym];
    if (!['ATR_STOP','STOP_LOSS'].includes(reason)&&meta?.openDate===todayStr()) continue; // PDT guard
    const pos=S.positions[sym], d=S.marketData[sym];
    const pnl=d?(d.price-pos.avgPrice)*pos.qty:0;
    S.pendingOrders.add(sym);
    try {
      const order=await closePos(sym);
      const t={id:uid(),alpacaOrderId:order?.id||'closed',ts:tsNow(),sym,action:'SELL',
        shares:pos.qty,price:d?.price||pos.avgPrice,proceeds:(d?.price||pos.avgPrice)*pos.qty,pnl,
        reason,sector:SYM_META[sym]?.sector||'—',supp:SYM_META[sym]?.supp||false,imported:false,regime:S.regime};
      S.tradeLog.unshift(t);
      S.winLoss.push(pnl>0?(pnl/(pos.avgPrice*pos.qty)):-(Math.abs(pnl)/(pos.avgPrice*pos.qty)));
      if (S.winLoss.length>50) S.winLoss.shift();
      log(`SELL ${pos.qty} ${sym} @ $${(d?.price||0).toFixed(2)} -> ${reason} (${pnl>=0?'+':''}$${pnl.toFixed(2)})`);
      broadcast({type:'trade',trade:t});
      delete S.positions[sym]; delete S.positionMeta[sym];
    } catch(e) { log(`SELL ${sym} err: ${e.message}`); }
    S.pendingOrders.delete(sym);
  }

  // ── BUY PASS ───────────────────────────────────────────────────────────────
  const maxPos=regimeMaxPos(), posCount=Object.keys(S.positions).length;
  if (posCount>=maxPos) { broadcastState(); return; }
  if (bp<=equity*S.cfg.cashReserve) { broadcastState(); return; }

  const threshold=regimeThreshold();
  const allowedSec=regimeSectors([...new Set(UNIVERSE_FLAT.map(s=>s.sector))]);

  const candidates=[];
  for (const [sym,d] of Object.entries(S.marketData)) {
    if (S.positions[sym]||S.pendingOrders.has(sym)) continue;
    if ((S.cooldown[sym]||0)>S.tick) continue;
    const meta=SYM_META[sym]; if (!meta) continue;
    if (!allowedSec.includes(meta.sector)) continue;
    const secCnt=Object.keys(S.positions).filter(s=>SYM_META[s]?.sector===meta.sector).length;
    if (secCnt>=S.cfg.maxPerSector) continue;
    const res=scoreSignal(sym);
    if (!res||res.score<threshold) continue;
    candidates.push({sym,score:res.score,factors:res.factors});
  }

  if (!candidates.length) { log(`No candidates (regime:${S.regime} threshold:${threshold.toFixed(2)})`); broadcastState(); return; }
  candidates.sort((a,b)=>b.score-a.score);
  log(`Candidates: ${candidates.slice(0,3).map(c=>`${c.sym}(${c.score.toFixed(2)})`).join(' ')}`);

  const best=candidates[0];
  const sizing=calcSize(best.sym,equity);
  if (!sizing||sizing.qty<1||sizing.cost>bp-equity*S.cfg.cashReserve) { broadcastState(); return; }

  const d=S.marketData[best.sym], m=SYM_META[best.sym]||{};
  const slt=calcStopTarget(best.sym,d.price);
  S.pendingOrders.add(best.sym);
  try {
    const order=await buyOrder(best.sym,sizing.qty);
    S.positions[best.sym]={ qty:sizing.qty, avgPrice:d.price, marketValue:sizing.cost, unrealizedPL:0, unrealizedPLpct:0 };
    S.positionMeta[best.sym]={ openDate:todayStr(),peakPct:0,stopPrice:slt.stop,targetPrice:slt.target,trailStop:null,rr:slt.rr,atr:slt.atr };
    const t={id:uid(),alpacaOrderId:order.id,ts:tsNow(),sym:best.sym,action:'BUY',shares:sizing.qty,
      price:d.price,cost:sizing.cost,pnl:undefined,reason:'SIGNAL',sector:m.sector||'—',supp:m.supp||false,
      imported:false,regime:S.regime,score:best.score.toFixed(3),factors:best.factors,
      stopPrice:slt.stop,targetPrice:slt.target,rr:slt.rr,sizingFrac:sizing.frac,kellyFrac:+(kellyFrac()*100).toFixed(1)};
    S.tradeLog.unshift(t);
    log(`BUY ${sizing.qty} ${best.sym} @ $${d.price.toFixed(2)} score:${best.score.toFixed(3)} stop:$${slt.stop.toFixed(2)} tgt:$${slt.target.toFixed(2)} R:R${slt.rr.toFixed(1)} sz:${sizing.frac}%`);
    broadcast({type:'trade',trade:t});
  } catch(e) { log(`BUY ${best.sym} err: ${e.message}`); }
  S.pendingOrders.delete(best.sym);
  broadcastState();
}

// ─── SEED ─────────────────────────────────────────────────────────────────────
function seedData() {
  UNIVERSE_FLAT.forEach(s=>{
    if (S.marketData[s.sym]&&!S.marketData[s.sym].seeded) return;
    const h=[s.base];
    for (let i=1;i<55;i++) h.push(+(h[i-1]*(1+(Math.random()-0.5)*0.016)).toFixed(4));
    S.priceHistory[s.sym]=h.slice();
    const price=h[h.length-1],prev=h[0];
    S.marketData[s.sym]={price,prevClose:prev,change:+(price-prev).toFixed(2),changePct:+((price-prev)/prev*100).toFixed(2),high:price,low:price,volume:0,seeded:true,lastUpdate:0};
  });
  log(`Seeded ${UNIVERSE_FLAT.length} stocks`);
}

// ─── BROADCAST ────────────────────────────────────────────────────────────────
const clients=new Set();
function broadcast(data) { const p=JSON.stringify(data); clients.forEach(c=>{ if(c.readyState===WebSocket.OPEN) c.send(p); }); }
function broadcastState() {
  broadcast({type:'state',tick:S.tick,regime:S.regime,sectorScores:S.sectorScores,
    account:S.account,positions:S.positions,positionMeta:S.positionMeta,
    tradeLog:S.tradeLog.slice(0,200),running:S.running,botConfig:S.cfg,
    wsReady:Stream.ready,batchPct:Math.min(100,Math.round(Stream.batchOffset/UNIVERSE_FLAT.length*100))%101,
    universeSize:UNIVERSE_FLAT.length,kellyFrac:+(kellyFrac()*100).toFixed(1),
    marketData:S.marketData,priceHistory:Object.fromEntries(Object.entries(S.priceHistory).map(([k,v])=>[k,v.slice(-20)])),
    portfolioHeat:S.account?+(portfolioHeat(parseFloat(S.account.equity||100000))*100).toFixed(2):0,
    marketOpen:S.marketOpen});
}
setInterval(()=>{ if(clients.size>0&&S.connected) broadcastState(); },5000);

// ─── HELPERS ──────────────────────────────────────────────────────────────────
function uid()     { return Math.random().toString(36).slice(2,10); }
function tsNow()   { return new Date().toLocaleTimeString('en-GB',{hour:'2-digit',minute:'2-digit',second:'2-digit'}); }
function todayStr(){ const d=new Date(); return `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-${String(d.getDate()).padStart(2,'0')}`; }
function log(msg)  { console.log(`[${tsNow()}] ${msg}`); }
function isNearClose() {
  const et=new Date(new Date().toLocaleString('en-US',{timeZone:'America/New_York'}));
  return (et.getHours()===15&&et.getMinutes()>=50)||et.getHours()>=16;
}

// ─── EXPRESS APP ──────────────────────────────────────────────────────────────
const app=express();
app.use(express.json());
app.use(express.static(path.join(__dirname,'public')));
app.use((req,res,next)=>{ res.header('Access-Control-Allow-Origin','*'); res.header('Access-Control-Allow-Headers','Content-Type'); res.header('Access-Control-Allow-Methods','GET,POST,DELETE,OPTIONS'); if(req.method==='OPTIONS') return res.sendStatus(200); next(); });

app.post('/api/connect', async (req,res)=>{
  const {key,secret}=req.body;
  if (!key||!secret) return res.status(400).json({error:'key+secret required'});
  S.apiKey=key; S.apiSecret=secret;
  try {
    await refreshAccount();
    S.connected=true;
    seedData();
    await refreshPositions().catch(()=>{});
    await importHistory().catch(()=>{});
    const clk=await alpacaGet(`${PAPER_URL}/v2/clock`).catch(()=>null);
    if (clk) S.marketOpen=clk.is_open;
    Stream.connect();
    log(`Connected: ${S.account?.account_number}`);
    res.json({ok:true,account:S.account,universeSize:UNIVERSE_FLAT.length});
  } catch(e) { S.apiKey=''; S.apiSecret=''; res.status(401).json({error:e.message}); }
});

app.post('/api/disconnect', (req,res)=>{
  S.apiKey=''; S.apiSecret=''; S.connected=false; S.running=false;
  if (stratTimer) { clearInterval(stratTimer); stratTimer=null; }
  if (Stream.ws) { Stream.ws._manual=true; try{Stream.ws.close();}catch(e){} }
  res.json({ok:true});
});

app.post('/api/bot/start', (req,res)=>{
  if (!S.connected) return res.status(400).json({error:'Not connected'});
  S.running=true;
  if (stratTimer) clearInterval(stratTimer);
  stratTimer=setInterval(runStrategy,S.cfg.scanMs);
  broadcast({type:'bot_status',running:true});
  log('Bot started');
  res.json({ok:true});
});

app.post('/api/bot/stop', (req,res)=>{
  S.running=false;
  if (stratTimer) { clearInterval(stratTimer); stratTimer=null; }
  broadcast({type:'bot_status',running:false});
  log('Bot stopped');
  res.json({ok:true});
});

app.post('/api/bot/config', (req,res)=>{
  Object.assign(S.cfg,req.body);
  if (S.running) { clearInterval(stratTimer); stratTimer=setInterval(runStrategy,S.cfg.scanMs); }
  log('Config updated: '+JSON.stringify(req.body));
  res.json({ok:true,config:S.cfg});
});

app.get('/api/state', (req,res)=>{
  res.json({connected:S.connected,running:S.running,regime:S.regime,tick:S.tick,
    account:S.account,positions:S.positions,positionMeta:S.positionMeta,
    tradeLog:S.tradeLog.slice(0,100),sectorScores:S.sectorScores,botConfig:S.cfg,
    universeSize:UNIVERSE_FLAT.length,kellyFrac:+(kellyFrac()*100).toFixed(1),
    marketOpen:S.marketOpen,wsReady:Stream.ready});
});

app.get('/api/universe', (req,res)=>{
  res.json(UNIVERSE_FLAT.map(s=>({...s,price:S.marketData[s.sym]?.price,changePct:S.marketData[s.sym]?.changePct,seeded:S.marketData[s.sym]?.seeded??true})));
});

app.get('/api/market/:sym', (req,res)=>{
  const sym=req.params.sym.toUpperCase(), d=S.marketData[sym];
  if (!d) return res.status(404).json({error:'Not found'});
  const p=S.priceHistory[sym]||[];
  const bb=bollinger(p);
  res.json({...d,sym,rsi:rsi(p),macd:macd(p),macdSig:macdSignal(p),stochRSI:stochRSI(p),
    trend:trend(p),atr:atr(p),cci:cci(p),bb,signal:scoreSignal(sym),
    position:S.positions[sym],positionMeta:S.positionMeta[sym]});
});

app.get('/api/scan', (req,res)=>{
  const cands=[];
  for (const [sym,d] of Object.entries(S.marketData)) {
    if (d.seeded) continue;
    const r=scoreSignal(sym); if (!r) continue;
    cands.push({sym,...r,price:d.price,changePct:d.changePct,sector:SYM_META[sym]?.sector});
  }
  cands.sort((a,b)=>b.score-a.score);
  res.json({regime:S.regime,threshold:regimeThreshold(),total:cands.length,top:cands.slice(0,30)});
});

app.delete('/api/positions/:sym', async(req,res)=>{
  const sym=req.params.sym.toUpperCase();
  if (!S.positions[sym]) return res.status(404).json({error:'Not held'});
  try { await closePos(sym); delete S.positions[sym]; delete S.positionMeta[sym]; res.json({ok:true}); }
  catch(e) { res.status(500).json({error:e.message}); }
});

// ─── SERVER ───────────────────────────────────────────────────────────────────
const server=http.createServer(app);
const wss=new WebSocketServer({server,path:'/ws'});

wss.on('connection', ws=>{
  clients.add(ws);
  log(`Frontend connected (${clients.size} active)`);
  ws.send(JSON.stringify({type:'hello',connected:S.connected,running:S.running,regime:S.regime,
    account:S.account,positions:S.positions,positionMeta:S.positionMeta,tradeLog:S.tradeLog.slice(0,100),
    sectorScores:S.sectorScores,botConfig:S.cfg,universeSize:UNIVERSE_FLAT.length,
    wsReady:Stream.ready,marketData:S.marketData,marketOpen:S.marketOpen}));
  ws.on('close',()=>{ clients.delete(ws); log(`Frontend disconnected (${clients.size} remaining)`); });
  ws.on('message',data=>{ try{ const m=JSON.parse(data); if(m.type==='ping') ws.send(JSON.stringify({type:'pong',ts:Date.now()})); }catch(e){} });
});

server.listen(PORT,()=>{
  log('═'.repeat(62));
  log(`  NEXUS Trading Backend  •  http://localhost:${PORT}`);
  log(`  WebSocket              •  ws://localhost:${PORT}/ws`);
  log(`  Universe               •  ${UNIVERSE_FLAT.length} stocks / ${new Set(UNIVERSE_FLAT.map(s=>s.sector)).size} sectors`);
  log(`  Strategy               •  8-factor adaptive momentum`);
  log('═'.repeat(62));
});
