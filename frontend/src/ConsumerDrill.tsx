import React,{useEffect,useState} from 'react';
import {api} from './api';
import {demoMode} from './demo';
import {initialDrill,stepDrill,checkDrill} from './drill';

type Snapshot={running:boolean;paused:boolean;pauseRequested:boolean;lag:number|null;pendingOrders:number;oldestPendingSeconds:number;audit:{id:number;action:string;reason:string;created_at:string}[]};
type Verification={passed:boolean;checks:Record<string,boolean>;orders:number};
export function ConsumerDrill({account}:{account:string}){
 const [model,setModel]=useState(initialDrill),[snapshot,setSnapshot]=useState<Snapshot|null>(null),[history,setHistory]=useState<number[]>([]),[verification,setVerification]=useState<Verification|null>(null),[error,setError]=useState(''),[busy,setBusy]=useState(false),[reason,setReason]=useState('Controlled interview drill: validate backlog recovery');
 useEffect(()=>{
  let active=true;
  async function tick(){
   if(demoMode){setModel(s=>stepDrill(s,'TICK'));return;}
   try{const s=await api<Snapshot>('/admin/consumer-drill');if(active){setSnapshot(s);setHistory(h=>[...h,s.lag??0].slice(-60));setError('')}}catch(e){if(active)setError((e as Error).message)}
  }
  tick();const timer=window.setInterval(tick,1000);return()=>{active=false;clearInterval(timer)};
 },[]);
 useEffect(()=>{if(demoMode)setHistory(h=>[...h,model.ages.length].slice(-60))},[model]);
 const paused=demoMode?model.paused:snapshot?.paused,lag=demoMode?model.ages.length:snapshot?.lag,pending=demoMode?model.ages.length:snapshot?.pendingOrders,oldest=demoMode?Math.max(0,...model.ages):snapshot?.oldestPendingSeconds;
 async function action(a:'PAUSE'|'RESUME'|'QUEUE'){
  setBusy(true);setError('');setVerification(null);
  try{
   if(demoMode)setModel(s=>stepDrill(s,a));
   else if(a==='QUEUE'){for(let i=0;i<3;i++)await api(`/accounts/${account}/orders`,'POST',{symbol:'AAPL',side:'BUY',quantity:1},crypto.randomUUID());}
   else setSnapshot(await api<Snapshot>('/admin/consumer-drill','POST',{action:a,reason}));
  }catch(e){setError((e as Error).message)}finally{setBusy(false)}
 }
 async function verify(){
  setBusy(true);try{
   if(demoMode){const checks=checkDrill(model);setVerification({passed:Object.values(checks).every(Boolean),checks,orders:model.submitted})}
   else setVerification(await api<Verification>(`/admin/consumer-drill/accounts/${account}/verify`));
  }catch(e){setError((e as Error).message)}finally{setBusy(false)}
 }
 const logs=demoMode?model.logs:(snapshot?.audit??[]).slice().reverse().map(a=>`${a.created_at} INFO consumer_control action=${a.action} reason=${a.reason}`);
 const max=Math.max(3,...history);
 return <section className="consumer-drill" aria-labelledby="drill-title">
  <div className="drill-hero"><div><span className="eyebrow">RELIABILITY LAB</span><h2 id="drill-title">Keep the API up. Recover the pipeline.</h2><p>Pause validation, accept orders, diagnose the backlog, then prove settlement is consistent.</p></div><span className="subtle-pill">{demoMode?'BROWSER SIMULATION':'LIVE LOCAL BACKEND'}</span></div>
  <p className="drill-disclosure">{demoMode?'Interactive simulation with an isolated paper account. Metrics and logs below are generated in this browser; no Kafka broker is connected.':'Real listener controls for a single local app instance. Controls must be explicitly enabled. Metrics use broker committed offsets; audit records are stored in PostgreSQL.'} <a href="https://github.com/huiyuecs/cloudscaletrade-java/blob/main/docs/CONSUMER_DRILL.md" target="_blank" rel="noreferrer">Read the runbook</a> · <a href="https://github.com/huiyuecs/cloudscaletrade-java/blob/main/reports/consumer-drill-http.json" target="_blank" rel="noreferrer">View real Kafka test evidence</a></p>
  <ol className="drill-steps"><li>Pause validation</li><li>Queue test orders</li><li>Inspect lag &amp; logs</li><li>Resume &amp; verify</li></ol>
  <div className="drill-controls"><button className="secondary" disabled={busy||!!paused} onClick={()=>action('PAUSE')}>Pause consumer</button><button className="secondary" disabled={busy||(demoMode&&model.submitted>=30)} onClick={()=>action('QUEUE')}>Queue 3 test orders</button><button className="primary" disabled={busy||(!paused&&!snapshot?.pauseRequested)} onClick={()=>action('RESUME')}>Resume consumer</button><button className="secondary" disabled={busy} onClick={verify}>Verify consistency</button>{demoMode&&<button className="text-button" onClick={()=>{setModel(initialDrill());setHistory([]);setVerification(null)}}>Reset lab</button>}</div>
  {!demoMode&&<label className="drill-reason">Audit reason<input value={reason} minLength={5} maxLength={500} onChange={e=>setReason(e.target.value)}/></label>}
  {error&&<p role="alert" className="error">{error} {!demoMode&&'Start with compose.drill.yml and sign in as an administrator.'}</p>}
  <div className="metrics drill-metrics"><div className="metric"><span>Validation consumer</span><strong>{paused?'Paused':snapshot?.pauseRequested?'Pausing…':demoMode||snapshot?.running?'Running':snapshot?'Stopped':'Unavailable'}</strong><small>API remains independent</small></div><div className="metric"><span>Consumer lag</span><strong>{lag??'Unavailable'}</strong><small>{demoMode?'Simulated messages':'Broker end offset − committed offset'}</small></div><div className="metric"><span>Pending orders</span><strong>{pending??'—'}</strong><small>Awaiting pipeline completion</small></div><div className="metric"><span>Oldest pending</span><strong>{oldest==null?'—':`${Math.floor(oldest)}s`}</strong><small>Pause alone need not cause errors</small></div></div>
  <div className="drill-grid"><section className="panel"><div className="panel-header"><div><h3>Backlog over time</h3><p>{demoMode?'One-second simulation samples':'One-second UI samples; broker refreshed every three seconds'}</p></div><span className="subtle-pill">{(oldest??0)>15&&(lag??0)>0?'BACKLOG WARNING':'OBSERVING'}</span></div><svg className="drill-chart" viewBox="0 0 600 160" role="img" aria-label="Consumer lag history"><path d="M10 140H590" stroke="#dce4ea"/><polyline points={history.map((v,i)=>`${10+i*580/Math.max(1,history.length-1)},${140-v/max*115}`).join(' ')} fill="none" stroke="#a5ef73" strokeWidth="3"/></svg><p className="drill-caption">Prometheus alert: lag &gt; 0 and oldest pending &gt; 15s, sustained for 10s. The badge above is an immediate UI hint.</p>{!demoMode&&<a href="http://localhost:3000/d/cloudscaletrade" target="_blank" rel="noreferrer">Open full Grafana metrics</a>}</section>
  <section className="panel"><div className="panel-header"><div><h3>{demoMode?'Simulated event log':'Persisted control audit'}</h3><p>{demoMode?'Order IDs and stages help trace recovery':'For processing logs: docker compose logs --since 5m app'}</p></div></div><pre className="drill-log" tabIndex={0}>{logs.length?logs.join('\n'):'No control actions recorded.'}</pre></section></div>
  {verification&&<section className="panel drill-verification" aria-live="polite"><div className="panel-header"><h3>{verification.passed?'Consistency checks passed':'Consistency checks need attention'}</h3><span>{verification.orders} orders · {demoMode?'simulated':'database snapshot'}</span></div><div className="drill-checks">{Object.entries(verification.checks).map(([key,ok])=><div key={key}><strong className={ok?'positive':'negative'}>{ok?'PASS':'FAIL'}</strong><span>{key.replace(/([A-Z])/g,' $1')}</span></div>)}</div><p>A pass verifies the observed snapshot. It does not claim Kafka exactly-once delivery.</p></section>}
  <section className="panel drill-runbook"><h3>What to investigate</h3><p><strong>Signal:</strong> accepted orders stay Submitted, consumer lag rises, settlement slows. HTTP errors can remain at zero.</p><p><strong>Diagnosis:</strong> compare the pause acknowledgement with the control audit; correlate order_id across validation, execution and portfolio logs. Low outbox backlog with high consumer lag points downstream of publication.</p><p><strong>Recovery:</strong> resume validation and watch lag drain. Verify one trade and one ledger entry per settled order, matching cash and positions, and released reservations.</p><p><strong>Time limit:</strong> keep the pause below the 300-second watchdog threshold. Older orders may need explicit, audited recovery.</p></section>
 </section>;
}
