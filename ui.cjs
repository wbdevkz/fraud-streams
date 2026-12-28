const {JSDOM}=require('jsdom'),assert=require('node:assert/strict')
async function test(){
 const live=process.argv.includes('--live')
 const opt={runScripts:'dangerously',resources:'usable',beforeParse(w){w.fetch=path=>fetch('http://127.0.0.1:8078'+path)}}
 const dom=await (live?JSDOM.fromURL('http://127.0.0.1:8078/',opt):JSDOM.fromFile('docs/index.html',opt))
 try{
 const w=dom.window,d=w.document,$=k=>d.getElementById(k)
 for(let i=0;i<100&&!$('list').children.length;i++)await new Promise(r=>setTimeout(r,100))
 assert.equal(d.querySelectorAll('.pin').length,9)
 if(live){assert.match($('mode').textContent,/Live/);assert.ok($('chart').children.length);return}
 $('play').click()
 const seek=n=>{$('cursor').value=n;$('cursor').dispatchEvent(new w.Event('input'))}
 seek(47)
 const values=()=>[...d.querySelectorAll('output')].map(e=>e.textContent)
 assert.deepEqual(values().slice(0,2),['6,872','387'])
 for(let i=0;i<9;i++){
  d.querySelectorAll('.pin')[i].onclick()
  assert.equal(+$('city').value,i)
  assert.ok($('list').children.length)
 }
 $('reset').click()
 for(let n of ['device','velocity','location']){
  $('rule').value=n;$('rule').onchange()
  assert.ok([...$('list').children].every(b=>b.textContent.includes(n)))
  $('list').firstChild.click();assert.match($('detail').textContent,/TX-/)
 }
 $('metric').value='p95';$('metric').onchange();seek(0)
 assert.match($('scale').textContent,/Peak/)
 assert.equal($('chart').children.length,48)
 }finally{dom.window.close()}
}
test().then(()=>console.log('UI OK')).catch(e=>{console.error(e);process.exitCode=1})
