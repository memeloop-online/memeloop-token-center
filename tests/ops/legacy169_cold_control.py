"""Cold-start the released Control against the live #1216 test database."""
import contextlib
import http.server
import inspect
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

IMAGE = ("harbor.k3s.onetwo.website/library/memeloop-token-center@sha256:"
         "0d021e1c66dec4fc568806b478659ecb136b4a7ceb76d1d4012e2fd6700a907c")
ORIGIN = "https://operator.fixture.invalid"
ISSUER = "https://legacy169.fixture.invalid/"
UID = "a" * 64
COOKIE = "authentik_session=legacy169-ci"
PATH = "/outpost.goauthentik.io/auth/traefik"


class Outpost(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        cookie = self.headers.get("Cookie")
        if (self.path != PATH or cookie not in (COOKIE, COOKIE + "-unknown")
                or self.headers.get("X-Forwarded-Proto") != "https"
                or self.headers.get("X-Forwarded-Host") != "operator.fixture.invalid"):
            self.send_response(401)
        else:
            self.send_response(200)
            self.send_header("X-Authentik-Uid", UID if cookie == COOKIE else "b" * 64)
        self.end_headers()


KUBE = ["kubectl", "--context=default", "-n", "geo-development-test"]
PG_POD = "mtc-legacy169-isolated-pg"


def kube_pod(name, env):
    code = (
        f"import http.server\n{COOKIE= }\n{UID= }\n{PATH= }\n"
        + inspect.getsource(Outpost)
        + "\nhttp.server.ThreadingHTTPServer(('127.0.0.1', 19080), Outpost).serve_forever()\n"
    )
    security = {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}}
    return {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": name, "labels": {"app": "mtc-legacy169-cold-control"}},
        "spec": {
            "automountServiceAccountToken": False, "restartPolicy": "Never",
            "activeDeadlineSeconds": 180,
            "securityContext": {"runAsNonRoot": True, "runAsUser": 10001,
                                "seccompProfile": {"type": "RuntimeDefault"}},
            "containers": [
                {"name": "control", "image": IMAGE, "imagePullPolicy": "Always",
                 "args": ["serve", "--role", "control"], "securityContext": security,
                 "env": [{"name": key, "value": value} for key, value in env.items()],
                 "resources": {"requests": {"cpu": "50m", "memory": "64Mi"},
                               "limits": {"cpu": "1", "memory": "256Mi"}}},
                {"name": "outpost", "image": "harbor.k3s.onetwo.website/docker-io/library/python:3.13-alpine",
                 "command": ["python3", "-c", code], "securityContext": security,
                 "resources": {"requests": {"cpu": "25m", "memory": "24Mi"},
                               "limits": {"cpu": "100m", "memory": "64Mi"}}},
            ],
        },
    }


@contextlib.contextmanager
def kube_control(name, env, local_port):
    forwarded = None
    subprocess.run([*KUBE, "create", "-f", "-"], input=json.dumps(kube_pod(name, env)),
                   text=True, check=True, timeout=15)
    try:
        subprocess.run([*KUBE, "wait", "--for=condition=Ready", f"pod/{name}", "--timeout=100s"],
                       check=True, timeout=110)
        forwarded = subprocess.Popen(
            [*KUBE, "port-forward", "--address=127.0.0.1", f"pod/{name}", f"{local_port}:8080"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        yield
    finally:
        if forwarded is not None:
            forwarded.terminate()
            forwarded.wait(timeout=10)
        print_control_log([*KUBE, "logs", name, "-c", "control", "--tail=24"], env)
        subprocess.run([*KUBE, "delete", "pod", name, "--wait=false", "--ignore-not-found"],
                       stdout=subprocess.DEVNULL, timeout=15)


def print_control_log(command, env):
    logs = subprocess.run(command, capture_output=True, text=True, timeout=10)
    if logs.returncode == 0:
        log = logs.stdout + logs.stderr
        db = env["MTC_DATABASE_URL"]
        for value in filter(None, (db, urllib.parse.urlsplit(db).password,
                                   env["MTC_KEY_PEPPER"], env["MTC_SERVICE_TOKEN"], COOKIE)):
            log = log.replace(value, "[redacted]")
        print(log, end="")


@contextlib.contextmanager
def docker_control(name, env, _local_port):
    cmd = ["docker", "run", "-d", "--pull=never", "--network", "host", "--name", name]
    for key in env:
        cmd.extend(("--env", key))
    subprocess.run([*cmd, IMAGE, "serve", "--role", "control"],
                   env={**os.environ, **env}, stdout=subprocess.DEVNULL,
                   check=True, timeout=30)
    try:
        yield
    finally:
        print_control_log(["docker", "logs", "--tail", "24", name], env)
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=10)


def run(phase, db):
    kube = os.environ.get("MTC_LEGACY169_COLD_TRANSPORT") == "dev-test-kube"
    command = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"]
    if kube:
        command = [*KUBE, "exec", "-i", PG_POD, "--", "env", "PGPASSWORD=synthetic-legacy169-ci-only",
                   *command, "-h", "127.0.0.1", "-U", "legacy169_ci", "-d", urllib.parse.urlsplit(db).path[1:]]

    def sql(statement):
        return subprocess.run(
            command, input=statement,
            env={**os.environ, "PGDATABASE": db}, text=True,
            capture_output=True, check=True, timeout=15,
        ).stdout.strip()

    expected = "operator_identity_links" if phase == "before" else "existing_session_archive_anchor"
    if sql("SELECT name FROM schema_migrations WHERE version=169") != expected:
        raise RuntimeError("unexpected migration receipt")
    if phase == "before":
        sql(f"""
BEGIN;
INSERT INTO service_principals(id,name,status,credential_generation,created_at,updated_at)
VALUES ('00000000-0000-4000-8000-000000000981','legacy169-cold-control','active',1,1000,1000);
INSERT INTO service_credentials(id,service_principal_id,generation,secret_hash,fingerprint,scopes_json,tenant_external_id,created_at)
VALUES ('00000000-0000-4000-8000-000000000982','00000000-0000-4000-8000-000000000981',1,decode(repeat('00',32),'hex'),'legacy169-cold-control','["requests:read"]','legacy169-synthetic',1000);
INSERT INTO operator_identity_links(issuer,subject,service_principal_id)
VALUES ('{ISSUER}','{UID}','00000000-0000-4000-8000-000000000981');
COMMIT;
""")
    with socket.socket() as loopback:
        loopback.bind(("127.0.0.1", 0))
        port = loopback.getsockname()[1]

    def get(path, cookie=None):
        headers = {"Authorization": "Bearer mtc:authentik-browser",
                   "Origin": ORIGIN, "Sec-Fetch-Site": "same-origin"}
        if cookie:
            headers["Cookie"] = cookie
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=4) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as error:
            return error.code, None

    name = "legacy169-cold-" + secrets.token_hex(6)
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Outpost) as outpost:
        thread = threading.Thread(target=outpost.serve_forever, daemon=True)
        thread.start()
        env = {
            "MTC_DATABASE_URL": db, "MTC_RUN_MIGRATIONS_ON_START": "false",
            "MTC_KEY_PEPPER": secrets.token_hex(32), "MTC_SERVICE_TOKEN": secrets.token_hex(32),
            "MTC_LISTEN": f"127.0.0.1:{port}", "MTC_OPERATOR_ORIGIN": ORIGIN,
            "MTC_OPERATOR_AUTHENTIK_ISSUER": ISSUER,
            "MTC_OPERATOR_AUTHENTIK_OUTPOST": f"http://127.0.0.1:{outpost.server_port}{PATH}",
            "MTC_ARCHIVE_BACKEND": "filesystem", "MTC_ARCHIVE_PATH": "/tmp/legacy169-archive",
            "MTC_RESPONSES_REQUEST_SPOOL_PATH": "/tmp/legacy169-spool",
        }
        control = docker_control
        if kube:
            control = kube_control
            env["MTC_DATABASE_URL"] = (
                f"postgres://legacy169_ci:synthetic-legacy169-ci-only@{PG_POD}:5432"
                + urllib.parse.urlsplit(db).path
            )
            env["MTC_LISTEN"] = "127.0.0.1:8080"
            env["MTC_OPERATOR_AUTHENTIK_OUTPOST"] = f"http://127.0.0.1:19080{PATH}"
        with control(name, env, port):
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                try:
                    status, body = get("/readyz")
                    if status == 200 and body["checks"]["database_schema"]["status"] == "ok":
                        break
                except (OSError, ValueError):
                    pass
                time.sleep(1)
            else:
                raise RuntimeError("old Control readiness timed out")
            if get("/ui-assets/operator-login-mode") != (200, {"unified": True}):
                raise RuntimeError("legacy proxy login mode unavailable")
            route = "/internal/v1/tenants"
            allowed, tenants = get(route, COOKIE)
            missing, _ = get(route)
            unknown, _ = get(route, COOKIE + "-unknown")
            print(f"{phase}: ready=200 unified=true bound={allowed} no_cookie={missing} unknown={unknown}", flush=True)
            if (allowed, missing, unknown) != (200, 401, 403) or tenants != [{"external_id": "legacy169-synthetic"}]:
                raise RuntimeError("legacy proxy authorization contract failed")
        outpost.shutdown()
        thread.join(timeout=5)


if __name__ == "__main__":
    database = os.environ["MTC_LEGACY169_ISOLATED_PG_URL"]
    url = urllib.parse.urlsplit(database)
    if (len(sys.argv) != 2 or sys.argv[1] not in ("before", "after")
            or url.scheme not in ("postgres", "postgresql") or url.hostname != "127.0.0.1"
            or not re.fullmatch(r"/mtc_test_[0-9a-f]{32}", url.path)
            or url.query or url.fragment):
        raise SystemExit("requires before/after and the local disposable #1216 database")
    try:
        run(sys.argv[1], database)
    except subprocess.CalledProcessError as error:
        raise SystemExit(f"fixture subprocess failed: {error.returncode}") from None
