// Isolated presentation model. No network calls and no claims of real Kafka processing.
export type DrillState = {paused:boolean; submitted:number; settled:number; cash:number; shares:number; ledger:number[]; ages:number[]; logs:string[]};
export const initialDrill=():DrillState=>({paused:false,submitted:0,settled:0,cash:100000,shares:0,ledger:[100000],ages:[],logs:['INFO drill_ready mode=browser_simulation']});
export function stepDrill(s:DrillState,action:'PAUSE'|'RESUME'|'QUEUE'|'TICK'):DrillState {
 const n={...s,ledger:[...s.ledger],ages:[...s.ages],logs:[...s.logs]};
 if(action==='PAUSE'||action==='RESUME'){n.paused=action==='PAUSE';n.logs.push(`INFO consumer_control group=order-validation action=${action}`)}
 if(action==='QUEUE'&&n.submitted<30){n.submitted+=3;n.ages.push(0,0,0);n.logs.push(`INFO orders_accepted count=3 http_status=202 total=${n.submitted}`)}
 if(action==='TICK'){
  n.ages=n.ages.map(v=>v+1);
  if(!n.paused&&n.ages.length){n.ages.shift();n.settled++;n.cash-=200;n.shares++;n.ledger.push(-200);n.logs.push(`INFO order_processed stage=portfolio order_id=SIM-${n.settled} status=SETTLED`)}
 }
 n.logs=n.logs.slice(-50);return n;
}
export function checkDrill(s:DrillState):Record<string,boolean>{return {
 allOrdersSettled:s.submitted===s.settled&&s.ages.length===0,
 oneTradePerSettledOrder:s.shares===s.settled,
 oneLedgerEntryPerSettledOrder:s.ledger.length===s.settled+1,
 cashMatchesLedger:s.cash===s.ledger.reduce((a,b)=>a+b,0),
 positionsMatchLedger:s.shares*200===100000-s.cash,
};}
