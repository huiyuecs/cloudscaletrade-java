import {test} from 'node:test';
import assert from 'node:assert/strict';
import {initialDrill,stepDrill,checkDrill} from '../src/drill';
test('paused simulation accepts orders without settlement; resume reconciles once',()=>{
 let s=stepDrill(initialDrill(),'PAUSE');s=stepDrill(s,'QUEUE');
 for(let i=0;i<20;i++)s=stepDrill(s,'TICK');
 assert.equal(s.ages.length,3);assert.equal(s.cash,100000);assert.equal(checkDrill(s).allOrdersSettled,false);
 s=stepDrill(s,'RESUME');for(let i=0;i<10;i++)s=stepDrill(s,'TICK');
 assert.equal(s.ages.length,0);assert.equal(s.settled,3);assert.equal(s.cash,99400);assert.equal(s.shares,3);
 assert.ok(Object.values(checkDrill(s)).every(Boolean));
 s.cash++;assert.equal(checkDrill(s).cashMatchesLedger,false);
});
test('simulation reset is isolated and queue is bounded',()=>{
 let s=initialDrill();for(let i=0;i<20;i++)s=stepDrill(s,'QUEUE');assert.equal(s.submitted,30);
 assert.equal(initialDrill().submitted,0);
});
