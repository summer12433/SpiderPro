"""Deterministic Node/VM regression for delayed CDP document readiness.

No browser, socket, desktop session or external page is opened.
"""
import json
from pathlib import Path
import shutil
import subprocess
import unittest

CODE = Path(__file__).resolve().parents[1]


@unittest.skipUnless(shutil.which('node'), 'Node executable required')
class ChromeDOMReadyTests(unittest.TestCase):
    def probe(self, case):
        harness = r'''
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(process.argv[1], 'utf8');
const which = process.argv[2];
let evaluations = 0, closed = false, childKilled = false;
let stdout = '', stderr = '';
const child = {exitCode: null, signalCode: null, kill(){childKilled = true; this.exitCode = 1;}};
const expectedURL = require('node:url').pathToFileURL('/fixture/local.html').href;
class WS {
  constructor(url) { this.handlers = {}; }
  addEventListener(name, fn) {
    this.handlers[name] = fn;
    if(name === 'open') queueMicrotask(fn);
  }
  send(raw) {
    const q = JSON.parse(raw); let result = {};
    if(q.method === 'Runtime.evaluate') {
      evaluations++;
      const delayed = evaluations < 3;
      const doc = delayed ? {readyState:'loading', title:'', body:null} : {
        readyState:'complete', title:which === 'title' ? 'WRONG' : 'S5 Local Chrome Example',
        body:{dataset:{example:which === 'marker' ? 'WRONG' : 's5-local-chrome'}}
      };
      result = {result:{value:vm.runInNewContext(q.params.expression, {document:doc,JSON})}};
    } else if(q.method === 'Browser.getWindowForTarget') {
      result = {windowId:1,bounds:{width:800,height:600}};
    } else if(q.method === 'Browser.close') { closed=true; child.exitCode=0; }
    queueMicrotask(()=>this.handlers.message({data:JSON.stringify({id:1,result})}));
  }
  close() {}
}
const p = {
  platform:'win32', argv:['node','browser_local.cjs','--browser','/browser.exe','--profile','/profile'],
  stdout:{write(x){stdout+=x;}}, stderr:{write(x){stderr+=x;}}, exitCode:0
};
const context = {
  require(name) {
    if(name==='node:fs/promises') return {
      async lstat(path){return {isFile:()=>path!='/profile',isDirectory:()=>path==='/profile',isSymbolicLink:()=>false};},
      async readFile(){return '12345\n/devtools/browser/test\n';}
    };
    if(name==='node:path') return require('node:path').posix;
    if(name==='node:child_process') return {spawn(){return child;}};
    return require(name);
  }, process:p, WebSocket:WS, __dirname:'/fixture', URL, JSON,
  setTimeout,clearTimeout,
  fetch:async()=>({json:async()=>[{type:'page',url:expectedURL,id:'target',webSocketDebuggerUrl:'ws://127.0.0.1:12345/devtools/page/test'}]})
};
vm.runInNewContext(source,context,{filename:'browser_local.cjs'});
setTimeout(()=>console.log(JSON.stringify({evaluations,closed,childKilled,stdout,stderr,exit:p.exitCode})),400);
'''
        result = subprocess.run(
            [shutil.which('node'), '-e', harness,
             str(CODE / 'examples/s5-local/chrome/browser_local.cjs'), case],
            capture_output=True, text=True, timeout=5,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_waits_for_actual_dom_before_comparing(self):
        r = self.probe('ready')
        self.assertEqual(r['evaluations'], 3)
        self.assertTrue(r['closed'])
        self.assertFalse(r['childKilled'])
        self.assertEqual(r['exit'], 0)
        self.assertEqual(r['stdout'], 'chrome-example:stdout\n')
        self.assertEqual(r['stderr'], 'chrome-example:stderr\n')

    def test_loaded_wrong_title_still_rejected(self):
        r = self.probe('title')
        self.assertEqual(r['exit'], 1)
        self.assertEqual(r['stderr'], 'chrome-example:DOM_TITLE_MISMATCH\n')
        self.assertTrue(r['childKilled'])

    def test_loaded_wrong_marker_still_rejected(self):
        r = self.probe('marker')
        self.assertEqual(r['exit'], 1)
        self.assertEqual(r['stderr'], 'chrome-example:DOM_MARKER_MISMATCH\n')
        self.assertTrue(r['childKilled'])


if __name__ == '__main__':
    unittest.main()
