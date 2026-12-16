#!/usr/bin/env python3
"""Reuse the bounded reliability drill through the authenticated AWS HTTPS viewer."""
import argparse
import base64
import http.cookiejar
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import threading
from urllib.request import Request, build_opener, HTTPCookieProcessor

from client import Client
import consumer_drill


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--deployment-state', type=Path, required=True,
                        help='Ignored .local/cloud directory from the control plane deployment')
    parser.add_argument('--prepare-operator', action='store_true',
                        help='Create an isolated interview operator and grant ADMIN through the explicit cloud kubeconfig')
    args = parser.parse_args()
    state = args.deployment_state.resolve()
    sites = json.loads((state / 'endpoints.json').read_text())
    access = json.loads((state / 'access.json').read_text())

    class CloudClient(Client):
        def __init__(self):
            self.base = sites['trade'].rstrip('/')
            self.cookies = http.cookiejar.CookieJar()
            self.opener = build_opener(HTTPCookieProcessor(self.cookies))
            self.prepare_lock = threading.Lock()
            basic = base64.b64encode((access['username'] + ':' + access['password']).encode()).decode()
            with self.opener.open(Request(self.base + '/', headers={'Authorization': 'Basic ' + basic}), timeout=40) as response:
                assert response.status == 200
            assert any(c.name == 'forge_demo_session' for c in self.cookies)
            self.csrf = self.call('/auth/csrf')['token']
            self.user = None

    credentials = state / 'trade-operator.json'
    if args.prepare_operator:
        if not credentials.exists():
            fd = os.open(credentials, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'w') as file:
                json.dump({'email': 'interview-operator@example.test', 'password': secrets.token_urlsafe(24), 'registered': False}, file)
        operator = json.loads(credentials.read_text())
        if not operator['registered']:
            CloudClient().call('/auth/register', {'email': operator['email'], 'password': operator['password'], 'name': 'Interview Operator'})
            operator['registered'] = True
            credentials.write_text(json.dumps(operator, indent=2) + '\n')
        # The fixed email is not caller-controlled SQL. No passwords enter command arguments.
        assert operator['email'] == 'interview-operator@example.test'
        subprocess.run(['kubectl', '--kubeconfig', str(state / 'kubeconfig'), '-n', 'cloudscaletrade',
                        'exec', 'postgres-0', '--', 'psql', '-U', 'trade', '-d', 'cloudscaletrade',
                        '-v', 'ON_ERROR_STOP=1', '-c',
                        "UPDATE app_users SET role='ADMIN' WHERE email='interview-operator@example.test';"], check=True)
    operator = json.loads(credentials.read_text())
    os.environ['CST_EMAIL'] = operator['email']
    os.environ['CST_PASSWORD'] = operator['password']
    consumer_drill.Client = CloudClient
    output = state / 'trade-verification.json'
    sys.argv = ['consumer_drill.py', '--hold-seconds', '35', '--output', str(output)]
    consumer_drill.main()
    evidence = json.loads(output.read_text())
    evidence['environment'] = 'AWS EKS / HTTPS with real Kafka and PostgreSQL'
    output.write_text(json.dumps(evidence, indent=2) + '\n')


if __name__ == '__main__':
    main()
