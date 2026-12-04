// Diagnostic overlay only. Apply after sealing/building the unmodified product image.
import {readFileSync,writeFileSync,copyFileSync} from 'node:fs';
const file='web/e2e/server.mjs'; let source=readFileSync(file,'utf8');
const replace=(before,after)=>{if(!source.includes(before))throw Error(`fixture anchor changed: ${before}`);source=source.replace(before,after);};
replace("import { spawn } from 'node:child_process';","import { spawn, spawnSync } from 'node:child_process';");
replace("const configurablePlugin = join(pluginRoot, 'browser-configuration');",`const image=process.env.MTC_DIAGNOSTIC_IMAGE;
if(!image || !/^sha256:[a-f0-9]{64}$/.test(image))throw Error('an inspected final image ID is required');
const containerName='mtc-combined-'+process.pid;
const inventoryRoot=join(testDirectory,'inventory');
mkdirSync(inventoryRoot,{recursive:true});
writeFileSync(join(inventoryRoot,'inventory.json'),'{}');
writeFileSync(join(testDirectory,'install-policy.json'),JSON.stringify({plugin_root:inventoryRoot,allowed_sources:['ghcr.io/memeloop-online/memeloop-token-center-text-playground-plugin'],source_keyless:{'ghcr.io/memeloop-online/memeloop-token-center-text-playground-plugin':{issuer:'https://token.actions.githubusercontent.com',identity:'https://github.com/memeloop-online/memeloop-token-center-example-plugins/.github/workflows/publish-playground.yml@refs/heads/master'}}}));
const configurablePlugin = join(pluginRoot, 'browser-configuration');`);
replace("    if (process.platform === 'win32') application.kill(signal);\n    else process.kill(-application.pid, signal);",`    const result=spawnSync('docker',['kill','--signal',signal,containerName],{encoding:'utf8'});
    if(result.status!==0 && application.exitCode===null)process.stderr.write(result.stderr);`);
const start=source.indexOf('  const prebuiltBinary = process.env.MTC_E2E_BINARY;');
const end=source.indexOf("  application.on('exit'",start);
if(start<0||end<start)throw Error('fixed application spawn anchors changed');
source=source.slice(0,start)+`  const environment={
    MTC_LISTEN: listenHost+':'+listenPort,
    MTC_DATABASE_URL: 'sqlite://'+join(testDirectory,'browser.db')+'?mode=rwc',
    MTC_DATABASE_MAX_CONNECTIONS:'2',MTC_KEY_PEPPER:'browser-e2e-pepper-is-not-a-real-secret-value',
    MTC_SERVICE_TOKEN:process.env.MTC_E2E_SERVICE_TOKEN,
    MTC_ARCHIVE_BACKEND:'filesystem',MTC_ARCHIVE_PATH:join(testDirectory,'archive'),
    MTC_RESPONSES_REQUEST_SPOOL_PATH:requestSpoolPath,MTC_PLUGIN_DIR:pluginRoot,
    MTC_PLUGIN_INVENTORY_FILE:join(inventoryRoot,'inventory.json'),
    MTC_PLUGIN_INSTALL_POLICY_FILE:join(testDirectory,'install-policy.json'),
    MTC_WEB_ROOT:'/usr/share/memeloop-token-center/web',MTC_ALLOW_OAUTH_LOOPBACK:'true',RUST_LOG:'warn',HOME:'/tmp',
  };
  // Same absolute temporary path in both namespaces keeps existing fixture inspection valid.
  const args=['run','--name',containerName,'--read-only','--network','host','--cap-drop','ALL','--security-opt','no-new-privileges',
    '--user',process.getuid()+':'+process.getgid(),'--tmpfs','/tmp:rw,nosuid,nodev,size=128m',
    '--mount','type=bind,src='+testDirectory+',dst='+testDirectory,
    ...Object.entries(environment).flatMap(([key,value])=>['--env',key+'='+value]),image,'serve','--role','all'];
  application=spawn('docker',args,{cwd:repositoryRoot,stdio:'inherit',detached:true});
  writeFileSync(process.env.MTC_DIAGNOSTIC_CONTAINER_RECEIPT,JSON.stringify({image,containerName,args,environment,testDirectory},null,2));
`+source.slice(end);
writeFileSync(file,source);
const runtimeFile='web/e2e/support/runtime.ts';let runtime=readFileSync(runtimeFile,'utf8');
const begin=runtime.indexOf('  // Response delivery precedes background financial acknowledgement.');
const stop=runtime.indexOf('  return {',begin);
if(begin<0||stop<begin)throw Error('fixed inference seed anchors changed');
writeFileSync(runtimeFile,runtime.slice(0,begin)+runtime.slice(stop));
copyFileSync(process.env.MTC_DIAGNOSTIC_BROWSER_SCRIPT,'web/e2e/combined-image-browser.mts');
