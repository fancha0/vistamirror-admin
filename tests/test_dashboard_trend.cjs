const {test}=require('node:test');
const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const path=require('node:path');
const source=fs.readFileSync(path.join(__dirname,'../runtime/dashboard.js'),'utf8');
const functions=source.slice(source.indexOf('  function trend()'),source.indexOf('  function openEmbyItem('));
function setup(days=7,width=920,entries=[]){
  const nodes=new Map();
  const node=id=>{if(!nodes.has(id))nodes.set(id,{clientWidth:width,querySelector:()=>null});return nodes.get(id);};
  const ctx={state:{days,chartMode:'bar',trendSelected:'',trendData:{days:entries,checkedAt:new Date().toISOString()}},preview:false,root:{querySelectorAll:()=>[]},$:node,esc:String,text:(id,s)=>node(id).text=s,html:(id,s)=>node(id).html=s};
  vm.createContext(ctx);vm.runInContext(functions+';this.draw=trend;this.select=selectTrendDay;',ctx);
  return {ctx,node};
}
function today(){const d=new Date();return `${d.getFullYear()}-${String(d.getMonth()+1).padStart(2,'0')}-${String(d.getDate()).padStart(2,'0')}`;}
test('stacked bars share a total-based scale and fill wide and narrow containers',()=>{
  for(const width of [920,300]){
    const {ctx,node}=setup(7,width,[{date:today(),movies:6,episodes:4}]);ctx.draw();
    const svg=node('db-chart').html;
    assert(svg.includes(`viewBox="0 0 ${width} 184"`));
    const bars=[...svg.matchAll(/<rect x="[^"]+" y="([^"]+)" width="([^"]+)" height="([^"]+)" rx="2" fill="(#[a-f0-9]+)"/g)];
    assert.equal(bars.length,2);
    assert.equal(bars[0][4],'#438ff2');assert.equal(bars[1][4],'#9273d9');
    assert(Number(bars[1][1])>=18,'top of a mixed stack must stay inside the plot');
    assert.equal(Number(bars[1][1])+Number(bars[1][3]),Number(bars[0][1]));
    assert.equal(node('db-trend-0').text,10);
    assert(node('db-trend-today').text.includes('10 项'));
    assert(node('db-trend-peak').text.includes('10 项'));
  }
});
test('line mode renders separate series and 30 keyboard-accessible daily targets',()=>{
  const {ctx,node}=setup(30,600,[{date:today(),movies:2,episodes:3}]);ctx.state.chartMode='line';ctx.draw();
  const svg=node('db-chart').html;
  assert(svg.includes('stroke="#438ff2"'));assert(svg.includes('stroke="#9273d9"'));
  assert.equal((svg.match(/data-trend-day=/g)||[]).length,30);
  assert.equal((svg.match(/aria-haspopup="dialog"/g)||[]).length,30);
  assert(!svg.includes('rx="2" fill="#438ff2"'));
});
test('classification warnings use the selected period without reclassifying counts',()=>{
  const {ctx,node}=setup(7,600,[{date:today(),movies:15,episodes:0,review:14}]);ctx.state.trendData.partial=true;ctx.draw();
  assert.equal(node('db-trend-1').text,15);assert.equal(node('db-trend-2').text,0);
  assert.equal(node('db-trend-review').hidden,false);assert(node('db-trend-review').text.includes('14 项'));
  assert.equal(node('db-trend-warning').hidden,false);
});
test('unread data stays loading and disables daily navigation; a verified zero day remains inspectable',()=>{
  const {ctx,node}=setup();ctx.state.trendData=null;ctx.draw();
  assert(node('db-chart').html.includes('正在读取'));
  assert.equal(node('db-trend-open').disabled,true);assert.equal(ctx.state.trendBins.length,0);
  ctx.state.trendData={days:[]};ctx.draw();
  assert.equal(node('db-trend-0').text,0);assert.equal(node('db-trend-open').disabled,false);
  assert.equal(node('db-trend-peak').text,'本期暂无新增');
});
test('tooltip shows daily counts and clamps to either edge of the chart',()=>{
  const {ctx,node}=setup(7,300,[{date:today(),movies:2,episodes:1,review:1}]);ctx.draw();
  const tip={offsetWidth:164,style:{}};
  let left=290;
  node('db-chart').getBoundingClientRect=()=>({left:0,width:300});
  node('db-chart').querySelector=selector=>selector.includes('tooltip')?tip:{getBoundingClientRect:()=>({left,width:20})};
  ctx.select(6,true);assert.equal(tip.style.left,'132px');assert(tip.innerHTML.includes('2 部'));assert(tip.innerHTML.includes('分类待核对'));
  left=0;ctx.select(0,true);assert.equal(tip.style.left,'4px');
});
