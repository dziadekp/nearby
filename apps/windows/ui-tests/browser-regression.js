async (page) => {
  const context=await page.context().browser().newContext({viewport:{width:440,height:720}});
  const p=await context.newPage();const errors=[];p.on('pageerror',e=>errors.push(e.message));const checks=[];
  function check(ok,label){if(!ok)throw Error(label);checks.push(label)}
  await p.addInitScript(()=>{
    if(!localStorage.getItem('auditOnboarding'))localStorage.setItem('firstRunDone','1');
    window.audit={calls:[],events:null,waiting:[],failSettings:true,failCancel:false,failAutostart:false,autostart:false,delayed:false};
    window.__TAURI__={core:{invoke:async(name,args)=>{
      audit.calls.push({name,args});
      if(name==='peers')return [{id:'pc',name:'Studio PC',reachable:true},{id:'laptop',name:'Travel laptop',reachable:false}];
      if(name==='this_computer')return 'Demo computer';
      if(name==='settings'){if(audit.failSettings)throw Error('Settings unavailable');return {receive_folder:'Demo folder',log_retention_days:365}}
      if(name==='waiting')return audit.waiting;
      if(name==='pairing_candidates')return [{id:'candidate',name:'New PC'}];
      if(name==='arrivals'||name==='activity')return [];
      if(name==='send_text'||name==='send_paths'||name==='send_clipboard'){
        if(audit.delayed)return new Promise(resolve=>audit.resolveSend=()=>{audit.events({payload:{kind:'sent',send_id:'race'}});resolve('race')});
        audit.events({payload:{kind:'sent',send_id:'race'}});return 'race';
      }
      if(name==='cancel'){if(audit.failCancel)throw Error('Cancellation failed');audit.waiting=[];return null}
      if(name==='autostart_set'){if(audit.failAutostart)throw Error('Startup registration failed');audit.autostart=args.on;return null}
      if(name==='autostart_get')return audit.autostart;
      if(name==='disk_encryption')return 'unknown';return null;
    }},dialog:{open:async()=>['C:\\Demo\\notes.pdf']},event:{listen:async(n,fn)=>{audit.events=fn}},webview:{getCurrentWebview:()=>({onDragDropEvent:async()=>{}})}};
  });
  const url='file://'+process.cwd()+'/apps/windows/ui/index.html'; // run from the repo root
  await p.goto(url);await p.waitForLoadState('networkidle');
  await p.getByRole('button',{name:'Studio PC',exact:true}).focus();await p.keyboard.press('Enter');
  check(await p.getByRole('button',{name:'Studio PC',exact:true}).getAttribute('aria-pressed')==='true','F03 device selected by keyboard');
  await p.locator('#nav-settings').click();await p.getByRole('button',{name:'Retry',exact:true}).waitFor();
  check(await p.locator('#error').isVisible()&&(await p.locator('#error').innerText()).includes('Settings unavailable'),'F01 screen load failure is visible');
  await p.evaluate(()=>audit.failSettings=false);await p.getByRole('button',{name:'Retry',exact:true}).click();await p.locator('#settings-days').waitFor();
  check(await p.locator('#settings-days').inputValue()==='365','F01 retry recovers settings');
  await p.locator('#nav-send').click();await p.locator('#choose-files').click();
  check(await p.locator('#staged-files').innerText().then(t=>t.includes('notes.pdf')),'F10 chosen file is staged');
  check(await p.evaluate(()=>audit.calls.filter(c=>c.name==='send_paths').length)===0,'F10 picker does not send implicitly');
  await p.locator('#send-files').click();await p.getByText('Sent',{exact:true}).waitFor();
  check((await p.locator('#transfers').innerText()).includes('notes.pdf'),'F02 receipt before reply keeps sent state and filename');
  await p.evaluate(()=>audit.delayed=true);await p.locator('#text-box').fill('Submitted draft');await p.locator('#send-text').click();
  check(await p.locator('#send-text').isDisabled(),'F09 duplicate submission disabled');
  await p.getByRole('button',{name:'Travel laptop',exact:true}).click();await p.locator('#text-box').fill('New draft');
  await p.evaluate(()=>audit.resolveSend());await p.waitForFunction(()=>!document.querySelector('#send-clipboard').disabled);
  check(await p.locator('#text-box').inputValue()==='New draft','F09 edited draft survives reply');
  check(await p.evaluate(()=>audit.calls.filter(c=>c.name==='send_text').length===1&&audit.calls.find(c=>c.name==='send_text').args.to==='pc'),'F09 single command captures original destination');
  check((await p.locator('#transfers').innerText()).includes('Studio PC'),'F09 result labels original recipient');
  await p.evaluate(()=>{audit.waiting=[{id:'active',to:'pc',state:'sending',names:['large.zip'],total_bytes:1000,created:1,expires:9999999999}];audit.events({payload:{kind:'progress',send_id:'active',done:10,total:1000}})});
  check(await p.locator('#transfers').getByRole('button',{name:'Cancel',exact:true}).count()===1,'F07 active send has cancel control');
  await p.evaluate(()=>audit.failCancel=true);
  await p.locator('#transfers').getByRole('button',{name:'Cancel',exact:true}).click();
  await p.getByText('Cancellation failed',{exact:true}).waitFor();
  check(await p.locator('#transfers').getByRole('button',{name:'Cancel',exact:true}).isEnabled(),'Failed cancellation preserves actionable transfer');
  await p.evaluate(()=>{audit.failCancel=false;audit.events({payload:{kind:'progress',send_id:'active',done:200,total:1000}})});
  check((await p.locator('#transfers').innerText()).includes('20%'),'Progress remains visible after failed cancellation');
  await p.locator('#nav-transfers').click();await p.getByText('large.zip',{exact:true}).waitFor();
  check((await p.locator('#screen-view').innerText()).includes('Expires'),'F06 queued metadata and expiry displayed');
  check((await p.locator('#screen-view').innerText()).includes('20%'),'F05 transfer screen shows live progress');
  await p.evaluate(()=>{let done=200;audit.stream=setInterval(()=>audit.events({payload:{kind:'progress',send_id:'active',done:++done,total:1000}}),20)});
  await p.waitForFunction(()=>document.querySelector('#screen-view progress')?.value>200);
  await p.evaluate(()=>clearInterval(audit.stream));checks.push('F05 continuous progress is not starved by refresh scheduling');
  await p.evaluate(()=>{audit.waiting=[];audit.events({payload:{kind:'sent',send_id:'active'}})});
  await p.getByText('No transfers are waiting or in progress.').waitFor();checks.push('F05 live Waiting screen reconciles receipt');
  await p.locator('#nav-send').click();await p.locator('#pair-open').click();await p.locator('#pair-type').click();
  await p.getByRole('button',{name:'New PC',exact:true}).focus();await p.keyboard.press('Enter');
  check(await p.getByRole('button',{name:'New PC',exact:true}).getAttribute('aria-pressed')==='true','F03 pairing candidate selected by keyboard');
  await p.locator('#pair-back').click();
  await p.evaluate(()=>{localStorage.setItem('auditOnboarding','1');localStorage.removeItem('firstRunDone')});await p.reload();await p.getByRole('button',{name:'Continue',exact:true}).click();
  await p.evaluate(()=>audit.failAutostart=true);await p.getByRole('button',{name:'Done',exact:true}).click();
  await p.getByRole('button',{name:'Retry',exact:true}).waitFor();
  check(await p.getByText('Startup registration failed',{exact:true}).isVisible(),'F12 startup failure stays visible in onboarding');
  check(await p.evaluate(()=>localStorage.getItem('firstRunDone'))===null,'F12 failure does not mark onboarding completed');
  await p.evaluate(()=>audit.failAutostart=false);await p.getByRole('button',{name:'Retry',exact:true}).click();await p.locator('#nav-send').waitFor();
  check(await p.evaluate(()=>localStorage.getItem('firstRunDone'))==='1','F12 verified retry completes onboarding');
  for(const width of [375,768,1024,1440]){await p.setViewportSize({width,height:800});check(await p.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),'No overflow at '+width)}
  await p.setViewportSize({width:440,height:800});await p.screenshot({path:'windows-ui.png',fullPage:true});
  check(errors.length===0,'No browser script errors');await context.close();return {checks:checks.length,results:checks,errors};
}
