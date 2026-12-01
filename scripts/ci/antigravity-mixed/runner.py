"""Runner-only mock/control barrier; runs two actual fixed host test processes."""
import http.server
import json
import os
import pathlib
import subprocess
import threading

entered = threading.Event()
release = threading.Event()
done = threading.Event()
bootstrap = threading.Event()
lock = threading.Lock()
posts = 0

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass  # Never log authorization or the fixture key.
    def reply(self, body=b'{}', status=200):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        if self.path == '/bootstrap': bootstrap.set()
        elif self.path == '/release': release.set()
        elif self.path == '/old-done': done.set()
        elif self.path == '/wait-upstream':
            if not entered.wait(110): return self.reply(status=504)
        elif self.path == '/wait-old-done':
            if not done.wait(110): return self.reply(status=504)
        else: return self.reply(status=404)
        self.reply()
    def do_POST(self):
        global posts
        if self.path != '/v1internal:generateContent': return self.reply(status=404)
        self.rfile.read(int(self.headers.get('Content-Length', '0')))
        with lock: posts += 1
        entered.set()
        if not release.wait(110): return self.reply(status=504)
        self.reply(json.dumps({'response': {'candidates': [{'content': {'parts': [{'inlineData': {'mimeType': 'image/png', 'data': 'bW9jay1wbmc='}}]}}]}}).encode())

server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
env = dict(os.environ, MTC_MIXED_CONTROL=f'http://127.0.0.1:{server.server_port}')
command = ['cargo', 'test', '--locked', '--lib', 'antigravity_mixed_process_adapter', '--', '--ignored', '--nocapture']
old = subprocess.Popen(command, cwd=os.environ['MTC_OLD_HOST'], env=dict(env, MTC_MIXED_PHASE='old'))
new = None
try:
    assert bootstrap.wait(110), 'old bootstrap failed'
    new = subprocess.Popen(command, cwd=os.environ['MTC_NEW_HOST'], env=dict(env, MTC_MIXED_PHASE='new'))
    assert new.wait(timeout=180) == 0, 'candidate adapter failed'
    assert old.wait(timeout=30) == 0, 'old adapter failed'
    assert posts == 1, f'upstream dispatches={posts}'
    pathlib.Path(os.environ['MTC_MIXED_STATE'], 'proof.json').write_text(json.dumps({'posts': posts, 'old_sha': os.environ['MTC_OLD_SHA'], 'new_sha': os.environ['MTC_NEW_SHA'], 'scope': 'two actual fixed test processes, shared PostgreSQL; startup package loading only'}))
finally:
    release.set()
    for process in (old, new):
        if process and process.poll() is None:
            process.terminate()
    server.shutdown()
