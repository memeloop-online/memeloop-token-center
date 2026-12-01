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
        elif self.path == '/submitter-done': done.set()
        elif self.path == '/wait-upstream':
            if not entered.wait(110): return self.reply(status=504)
        elif self.path == '/wait-submitter-done':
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

command = ['cargo', 'test', '--locked', '--lib', 'antigravity_mixed_process_adapter', '--', '--ignored', '--nocapture']
proofs = []
base_state = pathlib.Path(os.environ['MTC_MIXED_STATE'])
for direction, first_host, second_host, database in [
    ('old-submit-new-observe', 'MTC_OLD_HOST', 'MTC_NEW_HOST', 'mixed_old_submit'),
    ('new-submit-old-observe', 'MTC_NEW_HOST', 'MTC_OLD_HOST', 'mixed_new_submit'),
]:
    entered.clear(); release.clear(); done.clear(); bootstrap.clear()
    posts = 0
    state = base_state / direction
    state.mkdir(parents=True, exist_ok=True)
    subprocess.run(['createdb', '--host=localhost', '--username=contract', database],
                   env=dict(os.environ, PGPASSWORD='local-contract'), check=True)
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    env = dict(os.environ, MTC_MIXED_CONTROL=f'http://127.0.0.1:{server.server_port}',
               MTC_MIXED_STATE=str(state),
               MTC_DUAL_HOST_DATABASE_URL=f'postgres://contract:local-contract@localhost:5432/{database}')
    submitter = subprocess.Popen(command, cwd=os.environ[first_host], env=dict(env, MTC_MIXED_ROLE='submitter'))
    observer = None
    try:
        assert bootstrap.wait(110), f'{direction}: submitter bootstrap failed'
        observer = subprocess.Popen(command, cwd=os.environ[second_host], env=dict(env, MTC_MIXED_ROLE='observer'))
        assert observer.wait(timeout=180) == 0, f'{direction}: observer adapter failed'
        assert submitter.wait(timeout=30) == 0, f'{direction}: submitter adapter failed'
        assert posts == 1, f'{direction}: upstream dispatches={posts}'
        proofs.append({'direction': direction, 'database': database, 'posts': posts,
                       'reservations': 1, 'settlements': 1, 'balance_micros': 700000,
                       'replay': 'image_result_not_retained'})
    finally:
        release.set()
        for process in (submitter, observer):
            if process and process.poll() is None:
                process.terminate()
                process.wait(timeout=15)
        server.shutdown()
base_state.joinpath('proof.json').write_text(json.dumps({
    'directions': proofs, 'old_sha': os.environ['MTC_OLD_SHA'], 'new_sha': os.environ['MTC_NEW_SHA'],
    'scope': 'two actual fixed test processes per direction, isolated PostgreSQL databases; startup package loading only'}))
