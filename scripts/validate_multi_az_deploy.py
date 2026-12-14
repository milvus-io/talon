#!/usr/bin/env python3
"""Validate Helm zone scheduling and Helm and raw topology RBAC."""
import argparse
import sys
import yaml

def subject(name, namespace='talon'):
    return {'kind': 'ServiceAccount', 'name': name, 'namespace': namespace}


def check_grants(objects, prefix, grants):
    roles = [obj for obj in objects if obj['kind'] == 'ClusterRole']
    bindings = [obj for obj in objects if obj['kind'] == 'ClusterRoleBinding']
    assert len(roles) == len(bindings) == len(grants)
    for suffix, (resources, verbs, subjects) in grants.items():
        name = f'{prefix}-{suffix}'
        role, = [obj for obj in roles if obj['metadata']['name'] == name]
        binding, = [obj for obj in bindings if obj['metadata']['name'] == name]
        assert role['rules'] == [{'apiGroups': [''], 'resources': resources, 'verbs': verbs}]
        assert binding['roleRef'] == {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'ClusterRole', 'name': name}
        assert binding['subjects'] == subjects


if sys.argv[1:2] == ['--raw']:
    from pathlib import Path

    parser = argparse.ArgumentParser(description='Validate raw topology RBAC.')
    parser.add_argument('backend', choices=['kubernetes', 'etcd'])
    args = parser.parse_args(sys.argv[2:])
    raw = Path('deploy/kubernetes')
    coordinator, = [obj for obj in yaml.safe_load_all((raw / f'coordinator-{args.backend}.yaml').read_text())
                    if obj['kind'] == 'Deployment']
    account = coordinator['spec']['template']['spec']['serviceAccountName']
    namespace = coordinator['metadata']['namespace']
    manifests = ('coordinator-topology-rbac', f'coordinator-topology-binding-{args.backend}', 'node-zone-rbac')
    objects = [obj for name in manifests
               for obj in yaml.safe_load_all((raw / f'{name}.yaml').read_text())]
    check_grants(objects, 'talon', {
        'coordinator-topology-reader': (['nodes', 'pods'], ['get', 'list', 'watch'],
                                        [subject(account, namespace)]),
        'node-zone-reader': (['nodes'], ['get'], [subject('talon-worker')]),
    })
    print(f'{args.backend}: raw topology RBAC invariants passed')
    sys.exit(0)

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('backend', choices=['kubernetes', 'etcd'])
parser.add_argument('spread', choices=['disabled', 'adaptive', 'strict'])
parser.add_argument('--zones', nargs='+', default=[])
parser.add_argument('--replicas', type=int, nargs=2, metavar=('COORDINATORS', 'WORKERS'))
parser.add_argument('--legacy-reader', action='store_true')
parser.add_argument('--no-worker', action='store_true')
parser.add_argument('--worker-bytes', nargs=4, metavar='BYTES')
args = parser.parse_args()

objects = [obj for obj in yaml.safe_load_all(sys.stdin) if obj]
by_kind = {}
for obj in objects:
    by_kind.setdefault(obj['kind'], []).append(obj)
coordinator, = by_kind['Deployment']
workers = by_kind.get('StatefulSet', [])
assert len(workers) == int(not args.no_worker)
if args.worker_bytes:
    worker, = workers
    env = {item['name']: item.get('value')
           for item in worker['spec']['template']['spec']['containers'][0]['env']}
    for field, expected in zip(('BLOCK_SIZE', 'CAPACITY_BYTES', 'L1_CAPACITY_BYTES', 'L1_PAGE_SIZE_BYTES'),
                               args.worker_bytes):
        name = f'TALON_WORKER_{field}'
        assert env.get(name) == expected, f'{name}: expected {expected!r}, got {env.get(name)!r}'
zone_key = 'topology.kubernetes.io/zone'
prefix = 'app.kubernetes.io/'
accounts = []

workloads = [coordinator, *workers]
if args.replicas:
    assert [workload['spec']['replicas'] for workload in workloads] == args.replicas
for workload in workloads:
    pod = workload['spec']['template']
    spec = pod['spec']
    env = {item['name']: item for item in spec['containers'][0]['env']}
    accounts.append(spec['serviceAccountName'])
    zones = [c for c in spec.get('topologySpreadConstraints', []) if c['topologyKey'] == zone_key]
    affinity = spec.get('affinity', {}).get('nodeAffinity')
    assert zone_key not in spec.get('nodeSelector', {})
    if args.spread == 'disabled':
        assert not zones and affinity is None
        assert not env.keys() & {'TALON_COORDINATOR_ZONE_AFFINITY', 'TALON_NODE_NAME'}
        continue

    zone, = zones
    expected = {'maxSkew': 1, 'topologyKey': zone_key, 'whenUnsatisfiable': 'ScheduleAnyway',
                'labelSelector': {'matchLabels': {prefix + key: pod['metadata']['labels'][prefix + key]
                                                 for key in ('name', 'instance', 'component')}}}
    if args.spread == 'strict':
        assert workload['spec']['replicas'] >= len(args.zones) >= 2
        expected.update(whenUnsatisfiable='DoNotSchedule', minDomains=len(args.zones))
    assert zone == expected
    selector = {'key': zone_key, 'operator': 'In', 'values': args.zones}
    required = {'nodeSelectorTerms': [{'matchExpressions': [selector]}]}
    assert affinity == ({'requiredDuringSchedulingIgnoredDuringExecution': required} if args.zones else None)
    if workload is coordinator:
        assert env['TALON_COORDINATOR_STATE_BACKEND']['value'] == args.backend
        assert env['TALON_COORDINATOR_ZONE_AFFINITY']['value'] == 'true'
    else:
        assert env['TALON_NODE_NAME']['valueFrom']['fieldRef']['fieldPath'] == 'spec.nodeName'


grants = {}
if args.spread != 'disabled':
    grants['coordinator-topology-reader'] = (['nodes', 'pods'], ['get', 'list', 'watch'], [subject(accounts[0])])
    node_readers = [subject(name) for name in accounts[1:]]
    if args.legacy_reader:
        node_readers.append(subject('reader', 'app'))
    if node_readers:
        grants['node-zone-reader'] = (['nodes'], ['get'], node_readers)
check_grants(objects, 'talon-talon', grants)
print(f'{args.backend}: {args.spread} scheduling, discovery and RBAC invariants passed')
