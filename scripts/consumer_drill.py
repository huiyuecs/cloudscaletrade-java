#!/usr/bin/env python3
"""Run a bounded drill against an explicitly enabled local backend. Never prints credentials."""
import argparse
import json
import time
from pathlib import Path
from client import Client


def wait_for(check, timeout=40):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = check()
        if value:
            return value
        time.sleep(1)
    raise RuntimeError('Timed out waiting for consumer state; inspect application logs')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--hold-seconds', type=int, default=35)
    parser.add_argument('--output', default='reports/consumer-drill-http.json')
    args = parser.parse_args()
    if not 5 <= args.hold_seconds <= 90:
        parser.error('--hold-seconds must be 5..90 (below the watchdog deadline)')
    admin = Client()
    admin.login()  # CST_EMAIL/CST_PASSWORD: existing local operator with ADMIN role.
    trader = Client()
    trader.register()  # Dedicated fresh account so strict reconciliation has a defined scope.
    control = '/admin/consumer-drill'
    status = admin.call(control)
    if status['pauseRequested'] or status['paused']:
        raise RuntimeError('Consumer already paused; refusing to take over an existing drill')
    evidence = {'environment': 'local HTTP API with real Kafka/PostgreSQL', 'samples': []}
    orders = []
    try:
        admin.call(control, {'action': 'PAUSE', 'reason': 'Bounded scripted consumer backlog drill'})
        wait_for(lambda: admin.call(control)['paused'])
        for i in range(3):
            orders.append(trader.call('/accounts/' + trader.account + '/orders',
                {'symbol': 'AAPL', 'side': 'BUY', 'quantity': 1}, key='consumer-drill-' + str(i)))
        wait_for(lambda: (admin.call(control)['lag'] or 0) >= 3)
        for _ in range(args.hold_seconds):
            sample = admin.call(control)
            evidence['samples'].append({k: sample[k] for k in ('paused', 'lag', 'pendingOrders', 'oldestPendingSeconds', 'lagSampledAt')})
            time.sleep(1)
        assert all(trader.call('/orders/' + order['id'])['status'] == 'SUBMITTED' for order in orders)
    finally:
        admin.call(control, {'action': 'RESUME', 'reason': 'Finally restore consumer after scripted drill'})
    wait_for(lambda: all(trader.call('/orders/' + order['id'])['status'] == 'SETTLED' for order in orders), 90)
    for i, order in enumerate(orders):
        assert trader.call('/accounts/' + trader.account + '/orders',
            {'symbol': 'AAPL', 'side': 'BUY', 'quantity': 1}, key='consumer-drill-' + str(i))['id'] == order['id']
    wait_for(lambda: admin.call(control)['lag'] == 0)
    evidence['recovered'] = admin.call(control)
    evidence['consistency'] = admin.call(control + '/accounts/' + trader.account + '/verify')
    evidence['orderIds'] = [order['id'] for order in orders]
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    Path(args.output).write_text(json.dumps(evidence, indent=2) + '\n')
    if not evidence['consistency']['passed']:
        raise RuntimeError('Consistency verification failed; report saved to ' + args.output)
    print('PASS: pause, durable acceptance, backlog, resume, deduplication and reconciliation')
    print('Evidence: ' + args.output)


if __name__ == '__main__':
    main()
