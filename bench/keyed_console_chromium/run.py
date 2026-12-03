"""Time the production ES module with the production shell and CSS in isolated headless Chromium."""
from hashlib import sha256
from html import unescape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

def proof(root, trial, output):
    js = (root/'alerta/static/operator/console.js').read_bytes()
    html = (root/'alerta/templates/operator.html').read_text()
    css = (root/'alerta/static/operator/console.css').read_text()
    html = re.sub(r'<link rel="stylesheet"[^\n]+>',lambda _:f'<style>{css}</style>',html)
    html = re.sub(r'<script type="module"[^\n]+</script>', lambda _:'<script type="module">'+js.decode()+'\n'+trial.read_text()+'</script>',html)
    html = html.replace('{{ request.script_root }}/','/').replace('{{ interval }}','5000')
    html = re.sub(r'data-replay-ack="[^"]*"', 'data-replay-ack="off"', html)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*a): pass
        def do_GET(self):
            if self.path!='/':
                self.send_error(404);return
            body=html.encode()
            self.send_response(200)
            self.send_header('Content-Type','text/html;charset=utf-8')
            self.send_header('Content-Length',str(len(body)))
            self.end_headers();self.wfile.write(body)
    out=[]
    with ThreadingHTTPServer(('127.0.0.1',0),Handler) as server:
        thread=Thread(target=server.serve_forever,daemon=True);thread.start()
        for i in range(2):
            with TemporaryDirectory(dir=output.parent,prefix='chrome-trial-') as temp:
                cmd=['chromium','--headless','--disable-background-networking','--disable-extensions',
                     '--no-first-run','--no-default-browser-check','--disable-gpu','--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1',
                     '--user-data-dir='+temp,'--window-size=1280,1000','--dump-dom',f'http://127.0.0.1:{server.server_port}/']
                proc=subprocess.run(cmd,text=True,capture_output=True,timeout=55)
                if proc.returncode:
                    raise SystemExit('Chromium failed: '+proc.stderr[-1400:])
                raw=re.search(r'<pre id="verified-result">(.+?)</pre>',proc.stdout,re.S)
                if not raw:
                    raise SystemExit('Missing measurement result: '+proc.stderr[-800:])
                row=json.loads(unescape(raw.group(1)))
                if not row['ok']:
                    raise ValueError(row)
                out.append(row['results'])
        server.shutdown()
        thread.join()
    output.write_text(json.dumps(dict(chromium=subprocess.check_output(['chromium','--version'],text=True).strip(),
        js_sha256=sha256(js).hexdigest(),runs=out),separators=(',',':'))+'\n')
if __name__=='__main__':
    if len(sys.argv) != 3:
        raise SystemExit('Usage: python run.py PATH_TO_CHECKOUT OUTPUT_JSON')
    proof(Path(sys.argv[1]).resolve(), Path(__file__).with_name('cases.js'), Path(sys.argv[2]).resolve())
