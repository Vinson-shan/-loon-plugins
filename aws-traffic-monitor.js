// AWS 节点流量监控 - Mia for Vinson
// 每小时统计各节点流量累加, 80%/90% 提醒; 手动运行查看汇总
const A=(typeof $argument==='object'&&$argument)?$argument:{};
const MCP_URL=String(A.mcp_url||'https://loon-ios-1f02d8.taild3ec28.ts.net/mcp').trim();
const MCP_KEY=String(A.mcp_key||'').trim();
const GROUPS=[
 {name:'香港',nodes:['香港🇭🇰v4'],quotaGB:50,baselineMB:235},
 {name:'AWS新加坡',nodes:['新加坡🇸🇬v4','新加坡🇸🇬v6'],quotaGB:300,baselineMB:0},
 {name:'AWS日本',nodes:['日本🇯🇵v4','日本🇯🇵v6'],quotaGB:300,baselineMB:22528}
];
const KEY='aws_traffic_v2';
const IS_CRON=!!(typeof $script!=='undefined'&&$script&&(String($script.type||'').toLowerCase()==='cron'||String($script.name||'').indexOf('定時')>=0||String($script.name||'').indexOf('定时')>=0));
function fmt(b){b=Number(b)||0;const u=['B','KB','MB','GB','TB'];let i=0;while(b>=1024&&i<4){b/=1024;i++;}return b.toFixed(2)+' '+u[i];}
function load(){try{return JSON.parse($persistentStore.read(KEY)||'{}');}catch(e){return{};}}
if(!MCP_KEY){
  if(!IS_CRON)$notification.post('AWS 流量监控','未填 MCP Key','请在插件参数填 Loon AI 页面的授权 Key');
  $done();
}else{
  const state=load();state.used=state.used||{};const now=Date.now();
  const since=state.lastCheck?new Date(state.lastCheck).toISOString():new Date(now-3600*1000).toISOString();
  const headers={'Content-Type':'application/json','Authorization':'Bearer '+MCP_KEY,'Accept':'application/json, text/event-stream'};
  function rpc(id,method,params,cb){
    $httpClient.post({url:MCP_URL,timeout:15000,headers:headers,body:JSON.stringify({jsonrpc:'2.0',id:id,method:method,params:params})},function(err,resp,data){
      if(err||!resp){cb(err||'no response');return;}
      try{let t=String(data||'');if(t.indexOf('data:')>=0){const ls=t.split('\n').filter(function(l){return l.indexOf('data:')===0;});t=ls[ls.length-1].slice(5).trim();}
      cb(null,JSON.parse(t),resp.headers||{});}catch(e){cb('parse error');}
    });
  }
  rpc(1,'initialize',{protocolVersion:'2025-03-26',capabilities:{},clientInfo:{name:'aws-monitor',version:'2.0'}},function(err,res,h){
    if(err){if(!IS_CRON)$notification.post('AWS 流量监控','MCP 连接失败',String(err));$done();return;}
    const sid=h['mcp-session-id']||h['Mcp-Session-Id'];if(sid)headers['Mcp-Session-Id']=sid;
    const tasks=[];GROUPS.forEach(function(g){g.nodes.forEach(function(n){tasks.push({g:g,n:n});});});
    let idx=0;
    function next(){
      if(idx>=tasks.length){
        state.lastCheck=now;$persistentStore.write(JSON.stringify(state),KEY);
        const lines=[];let alert='';
        GROUPS.forEach(function(g){
          const quota=g.quotaGB*1024*1024*1024;
          const total=g.baselineMB*1024*1024+(state.used[g.name]||0);
          const pct=total/quota*100;
          lines.push(g.name+': '+fmt(total)+' / '+g.quotaGB+'GB ('+pct.toFixed(1)+'%), 剩余 '+fmt(Math.max(0,quota-total)));
          if(pct>=90)alert='⚠️ '+g.name+' 已用超过 90%';
          else if(pct>=80&&!alert)alert=g.name+' 已用超过 80%';
        });
        const isCron=IS_CRON;
        if(!isCron||alert)$notification.post('AWS 节点流量',alert||'本地统计估算',lines.join('\n'));
        $done();return;
      }
      const t=tasks[idx++];
      rpc(10+idx,'tools/call',{name:'loon_request_stats',arguments:{policy:t.n,since:since}},function(e,r){
        if(!e&&r&&r.result){try{const s=JSON.parse(r.result.content[0].text);
          state.used[t.g.name]=(state.used[t.g.name]||0)+Number(s.uploadBytes||s.totalUploadBytes||0)+Number(s.downloadBytes||s.totalDownloadBytes||0);}catch(x){}}
        next();
      });
    }
    next();
  });
}
