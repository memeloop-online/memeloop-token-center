import { readFileSync, writeFileSync, copyFileSync } from 'node:fs';
const file='web/e2e/server.mjs';let s=readFileSync(file,'utf8');
const anchor="const configurablePlugin = join(pluginRoot, 'browser-configuration');";
if(!s.includes(anchor))throw Error('fixed fixture changed');
const prelude=`const inventoryRoot=join(testDirectory,'inventory');
mkdirSync(inventoryRoot,{recursive:true});
writeFileSync(join(inventoryRoot,'inventory.json'),'{}');
writeFileSync(join(testDirectory,'install-policy.json'),JSON.stringify({plugin_root:inventoryRoot,allowed_sources:['ghcr.io/memeloop-online/memeloop-token-center-text-playground-plugin'],source_keyless:{'ghcr.io/memeloop-online/memeloop-token-center-text-playground-plugin':{issuer:'https://token.actions.githubusercontent.com',identity:'https://github.com/memeloop-online/memeloop-token-center-example-plugins/.github/workflows/publish-playground.yml@refs/heads/master'}}}));
`;
s=s.replace(anchor,prelude+anchor).replace('MTC_PLUGIN_DIR: pluginRoot,',"MTC_PLUGIN_DIR: pluginRoot, MTC_PLUGIN_INVENTORY_FILE: join(inventoryRoot,'inventory.json'), MTC_PLUGIN_INSTALL_POLICY_FILE: join(testDirectory,'install-policy.json'),");
writeFileSync(file,s);copyFileSync('scripts/ci/asset-encoding-signed-browser.mts','web/e2e/asset-encoding-signed-browser.mts');

const runtimeFile='web/e2e/support/runtime.ts';let runtime=readFileSync(runtimeFile,'utf8');
const begin=runtime.indexOf('  // Response delivery precedes background financial acknowledgement.');
const end=runtime.indexOf('  return {',begin);
if(begin<0||end<begin)throw Error('fixed inference seed anchors changed');
runtime=runtime.slice(0,begin)+runtime.slice(end);writeFileSync(runtimeFile,runtime);
