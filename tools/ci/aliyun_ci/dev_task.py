# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements. See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership. The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License. You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied. See the License for the
# specific language governing permissions and limitations
# under the License.


"""Append-only ECS task attempts, serial candidate rounds and exact release."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile
import time
import uuid

from . import dev_cloud as cloud
from . import dev_disk
from . import dev_regression as regression
from . import source_bundle
from .config import positive
from .dev_timing import Timeline, check_identity, receive
from .dev_transport import SSHGuest, guest_connection, preparation_archive
from .lifecycle import delete_exact
from .plan import parse_time


def add_commands(sub):
    run = sub.add_parser('dev-run', help='Validate one committed candidate on a task-owned ECS instance')
    run.add_argument('--task', required=True)
    run.add_argument('--source', required=True, type=Path)
    run.add_argument('--sha', required=True)
    run.add_argument('--test', choices=('oss-smoke', 'rust', 'regression'), default='oss-smoke')
    run.add_argument('--run-input', type=Path, help='Public regression description, never credentials or commands')
    run.add_argument('--rust-filter', help='Exact nextest filter expression for a targeted Rust batch')
    run.add_argument('--request-id', help='Idempotency key for an intentional rerun of the same candidate')
    disk = run.add_mutually_exclusive_group()
    disk.add_argument('--data-disk-id', metavar='D', help='Reuse the retained work disk of a closed task')
    disk.add_argument('--data-disk-size-gib', type=int, metavar='N',
                      help='Size of a new work disk in GiB (defaults to the deployment selection)')
    resume = sub.add_parser('dev-resume', help='Recover the original work disk without importing or running a candidate')
    resume.add_argument('--task', required=True)
    resume.add_argument('--use-template-spot', action='store_true',
                        help='Use the original spot template for replacement after temporary on-demand compute')
    status = sub.add_parser('dev-status', help='Recover the original instance and candidate round')
    status.add_argument('--task', required=True)
    status.add_argument('--follow', action='store_true')
    extend = sub.add_parser('dev-extend', help='Extend this development instance and the deadline for new rounds')
    extend.add_argument('--task', required=True)
    extend.add_argument('--instance-id', required=True, help='Current instance ID from dev-status')
    extend.add_argument('--auto-release', required=True, metavar='YYYY-MM-DDTHH:MM:00Z',
                        help='New absolute UTC release time including the original upload and teardown reserves')
    resize = sub.add_parser('dev-resize', help='Grow the original retained work disk and its mounted ext4 filesystem')
    resize.add_argument('--task', required=True)
    resize.add_argument('--disk-id', required=True, help='Attached work disk ID from dev-status')
    resize.add_argument('--size-gib', type=int, required=True, help='New total capacity in GiB (billable, cannot shrink)')
    close = sub.add_parser('dev-close', help='Recover evidence and release the original instance')
    close.add_argument('--task', required=True)
    close.add_argument('--cancel', action='store_true', help='Cancel an active writer and wait for its actual exit')
    for parser in (run, status, close, resume, extend, resize):
        parser.add_argument('--evidence-root', type=Path, help='Worktree-local parent directory for this observation')


def execute(config, args):
    from .sdk import adapters
    args_root = {'evidence_root': args.evidence_root}
    if args.command == 'dev-run':
        value = run_dev(config, None, None, task=args.task, source=args.source, sha=args.sha, test=args.test,
                        rust_filter=args.rust_filter, request_id=args.request_id, run_input=args.run_input,
                        data_disk_size_gib=args.data_disk_size_gib, data_disk_id=args.data_disk_id,
                        requested_ns=args.requested_ns,
                        requested_utc=args.requested_utc, **args_root)
        return value, int(not value.get('passed'))
    services = adapters(config)
    if args.command == 'dev-resume':
        return resume_dev(config, services['ecs'], services['oss'], task=args.task,
                          use_template_spot=args.use_template_spot, **args_root), 0
    if args.command == 'dev-status':
        value = status_dev(config, services['ecs'], services['oss'], task=args.task, follow=args.follow, **args_root)
        return value, 0
    if args.command == 'dev-resize':
        return resize_dev(config, services['ecs'], services['oss'], task=args.task, disk_id=args.disk_id,
                          size_gib=args.size_gib, **args_root), 0
    if args.command == 'dev-extend':
        return extend_dev(config, services['ecs'], services['oss'], task=args.task, instance_id=args.instance_id,
                          auto_release=args.auto_release, **args_root), 0
    value = close_dev(config, services['ecs'], services['oss'], task=args.task, cancel=args.cancel, **args_root)
    return value, int(value.get('compute') != 'released' or value.get('archive') not in ('verified', 'not_run')
                      or ('disk' in value and value['disk']['state'] not in ('retained', 'not_acquired')))


def evidence_parent(task, source, evidence_root):
    return Path(evidence_root) if evidence_root else Path(source) / 'logs/experiments/aliyun-oss-ubuntu24' / task


def put_local(directory, name, value):
    (directory / name).write_bytes(cloud.encode(value))


# Design: ADR-0413 (docs/adr/ADR-0413-pin-development-runtime-scripts-independently-of-system-images.md)
class Actions:
    """A close competes for precisely the same next slot as a new round."""
    def __init__(self, config, oss, opening, ecs=None):
        self.config, self.ecs, self.oss, self.opening = config, ecs, oss, opening
        self.names = {}
        self.root = cloud.attempt_root(config, opening)

    def base(self, slot):
        return f'{self.root}/actions/{slot}'

    def rows(self):
        number = 1
        while (record := cloud.optional(self.oss, self.base(number) + '/action.json')) is not None:
            if record['slot'] != number:
                raise ValueError('wrong task action slot')
            yield record
            number += 1

    def check_request(self, request, action, identifier):
        expected = make_request(self.opening, action, identifier)
        if request['deadline'] != expected['deadline']:
            # A staged request and its systemd timeout belong to the original round.
            base = cloud.extension_root(self.root, request['deadline'])
            receipt = cloud.optional(self.oss, base + '/confirmed.json')
            if receipt and receipt['instance_id'] == identifier:
                expected['deadline'] = receipt['previous_deadline']
        if request != expected:
            raise ValueError('saved candidate request differs from its original ownership')

    def require_open(self):
        if any(action['kind'] == 'close' for action in self.rows()):
            raise ValueError('the original task is closing')

    def result(self, action):
        slot = action['slot']
        result = cloud.optional(self.oss, self.base(slot) + '/result.json')
        if result and 'disk_owner' in self.opening:
            try:
                name = (cloud.optional(self.oss, self.base(slot) + '/disk-name.json')
                        or self.names.get(slot)
                        or cloud.optional(self.oss, self.base(slot) + '/disk-name-unconfirmed.json'))
            except Exception as error:
                name = dict(self.names.get(slot, {'state': 'unconfirmed'}),
                            record_error=getattr(error, 'code', type(error).__name__))
            if name:
                result['disk_name'] = name
        return result

    def record_source(self, request, source, timeline):
        slot = request['round']
        if 'disk_owner' not in self.opening or slot in self.names:
            return
        base = self.base(slot)
        try:
            confirmed = cloud.optional(self.oss, base + '/disk-name.json')
        except Exception as error:
            self.names[slot] = dict(state='unconfirmed', record_error=getattr(error, 'code', type(error).__name__))
            return
        if confirmed:
            self.names[slot] = confirmed
            return
        report = dev_disk.name_verified(self.config, self.ecs, self.oss, self.opening, request, source)
        self.names[slot] = report
        try:
            # A failed observation must not occupy the write-once confirmation on reconnect.
            if report['state'] == 'confirmed':
                self.names[slot] = cloud.elect(self.oss, base + '/disk-name.json', report)
            else:
                cloud.elect(self.oss, base + '/disk-name-unconfirmed.json', report)
        except Exception as error:
            report['record_error'] = getattr(error, 'code', type(error).__name__)
        try:
            timeline.append('disk-name', dict(round=slot, **report))
        except OSError as error:
            report['local_error'] = type(error).__name__

    @staticmethod
    def check_proposal(actual, proposal):
        if actual.get('kind') != 'round' or any(actual.get(k) != proposal.get(k) for k in
                                                 ('key', 'sha', 'tree', 'test', 'rust_filter', 'input_sha256')):
            raise ValueError('another round or close owns this slot; recover the active request')

    def submit_round(self, proposal):
        rows = list(self.rows())
        if rows and rows[-1]['kind'] == 'close':
            raise ValueError('task is closing; recover and confirm the original release first')
        matching = [r for r in rows if r['key'] == proposal['key']]
        if matching and (proposal['explicit_key'] or matching[-1] == rows[-1]):
            actual = matching[-1]
        else:
            if rows:
                previous = self.result(rows[-1])
                if not previous or not previous.get('writers_exited') or (
                        previous['cleanup'] != 'passed'
                        and (previous['state'], previous['cleanup']) != ('not_started', 'not_run')):
                    raise ValueError('previous round has unconfirmed writer exit or cleanup; recover it before switching SHA')
            slot = len(rows) + 1
            actual = cloud.elect(self.oss, self.base(slot) + '/action.json', dict(proposal, slot=slot))
        self.check_proposal(actual, proposal)
        return actual

    def reserve_close(self, *, released=False):
        while True:
            rows = list(self.rows())
            if rows and rows[-1]['kind'] == 'close':
                return rows
            if not released and rows and rows[-1]['test'] == 'regression':
                result = self.result(rows[-1])
                if (not result or not result['writers_exited'] or result['archive'] not in ('verified', 'not_run')
                        or result['cleanup'] not in ('passed', 'not_run')):
                    return None
            slot = len(rows) + 1
            winner = cloud.elect(self.oss, self.base(slot) + '/action.json', {'kind': 'close', 'slot': slot})
            if winner['kind'] == 'close':
                return [*rows, winner]


def prior_result(config, oss, opening, proposal):
    """An explicit request cannot run again on replacement compute."""
    if not proposal['explicit_key'] or 'previous_attempt' not in opening:
        return None
    for number in range(opening['disk_owner'], opening['attempt']):
        previous = Actions(config, oss, dict(opening, attempt=number))
        for action in previous.rows():
            if action.get('key') == proposal['key']:
                previous.check_proposal(action, proposal)
                result = previous.result(action)
                if not result:
                    raise ValueError('previous compute has an unresolved request; inspect its original evidence')
                return result
    return None


def make_request(opening, action, identifier):
    from .instance.dev_privileged import checkout_path
    task, attempt, number = opening['task'], opening['attempt'], action['slot']
    prep = opening['preparation_sha']
    home = opening['ssh']['home']
    request = {'schema': 1, 'task': task, 'attempt': attempt, 'round': number, 'instance_id': identifier,
            'user': opening['ssh']['user'], 'home': home,
            'image_id': opening['template']['image_id'], 'image_mode': opening['template']['mode'],
            'test': action['test'], 'sha': action['sha'], 'tree': action['tree'], 'rust_filter': action['rust_filter'],
            'bundle_sha256': action['bundle_sha256'], 'preparation_sha': prep,
            'preparation_root': '/opt/novarocks-dev/preparations/' + prep,
            'round_dir': f'{home}/.novarocks-dev/{task}/{attempt}/rounds/{number}',
            'object_store': {'kind': 'aliyun-oss', 'region': opening['region'], 'role_name': opening['role_name'],
                             'bucket': opening['data']['bucket'],
                             'root_prefix': f"{opening['data']['prefix']}/{task}/{attempt}/"},
            'deadline': opening['deadline'], 'qualify': opening['qualify']}
    if 'disk_owner' in opening:
        request['checkout_layout'] = 'fixed'
        if action['test'] in ('rust', 'oss-smoke'):
            request['volume_uuid'] = opening['work_disk']['uuid']
    request['checkout'] = str(checkout_path(request, Path(request['round_dir'])))
    if action['test'] == 'regression':
        request.update(request_id=action['key'], input_sha256=action['input_sha256'], run_input=action['run_input'])
        description = regression.check_request(request)
        request['object_store']['root_prefix'] += f"rounds/{number}/{description['scope']}/"
    if opening.get('image_binding'):
        from .dev_image_binding import digest
        request['image_binding_sha256'] = digest(opening['image_binding'])
        if opening['qualify']:
            request['image_preparation_sha'] = opening['image_binding']['preparation_sha']
    if 'work_disk' in opening:
        request.update(storage_layout=opening['storage_layout'], data_disk_size_gib=opening['data_disk_size_gib'])
    if opening['qualify']:
        store = request['object_store']
        probe = uuid.uuid5(uuid.NAMESPACE_URL, f"{identifier}/{task}/{attempt}/{number}/{action['sha']}")
        request['qualification_probe_uri'] = f"s3://{store['bucket']}/{store['root_prefix']}qualification/{number}-{probe}"
    return request


def publish_input(oss, action, source_dir):
    key = action['source_key']
    receipt = {'sha': action['sha'], 'tree': action['tree'], 'bundle_sha256': action['bundle_sha256']}
    published = cloud.optional(oss, key + '/published.json')
    if published is not None:
        if published != receipt:
            raise ValueError('published source receipt differs from the original request')
        return
    for name in ('source.bundle', 'source.json'):
        oss.put(key + '/' + name, (source_dir / name).read_bytes(), write_once=True)
    oss.put(key + '/published.json', cloud.encode(receipt), write_once=True)


def restore_input(oss, action, directory):
    destination = directory / 'original-source'
    destination.mkdir()
    for name in ('source.bundle', 'source.json'):
        (destination / name).write_bytes(oss.get(action['source_key'] + '/' + name))
    if json.loads((destination / 'source.json').read_bytes())['bundle_sha256'] != action['bundle_sha256']:
        raise ValueError('original source bundle identity differs')
    return destination


def terminal_end(status, request):
    check_identity(status, request)
    if status['state'] != 'terminal':
        return None
    end = status['end']
    check_identity(end, request)
    if end['kind'] != 'end' or type(end['exit_code']) is not int or type(end.get('writers_exited')) is not bool:
        raise ValueError('terminal result lacks a writer exit disposition')
    if any(end.get(k) not in ('passed', 'failed', 'unknown', 'not_run') for k in ('sql', 'cleanup')):
        raise ValueError('invalid terminal SQL or cleanup observation')
    if request['test'] == 'regression':
        regression.check_end(request, end)
    return end


def validate_archive(payload, request, end, *, on_source=None):
    with tarfile.open(fileobj=io.BytesIO(payload), mode='r:gz') as archive:
        names = set()
        for item in archive.getmembers():
            path = Path(item.name)
            if path.is_absolute() or '..' in path.parts or not (item.isfile() or item.isdir()) or item.name in names:
                raise ValueError('unexpected evidence archive member')
            names.add(item.name)
        for name, original in (('end.json', end), ('request.json', request)):
            if name not in names or json.load(archive.extractfile(name)) != original:
                raise ValueError(f'archived {name} differs from the original round')
        if request['test'] == 'regression':
            regression.check_archive(archive, names, request, end)
        elif end['exit_code'] == 0:
            required = {'platform.json', 'source-verified.json', 'fixture.json', 'events.jsonl', 'workload.log'}
            if request['test'] == 'oss-smoke':
                required.update(('artifacts.json', 'server-build-info.json', 'runner-build-info.json', 'results.jsonl'))
            if request['qualify']:
                required.update(('sdk-probe.json', 'image-reuse.json'))
            if missing := sorted(required - names):
                raise ValueError('successful round lacks archived materials: ' + ', '.join(missing))
        if on_source and 'source-verified.json' in names:
            try:
                source = json.load(archive.extractfile('source-verified.json'))
            except (ValueError, UnicodeError, AttributeError):
                source = None
            on_source(source)
    return hashlib.sha256(payload).hexdigest()


def saved_timing(oss, base, timeline):
    complete = cloud.optional(oss, base + '/timing.json')
    if complete:
        return complete
    first = cloud.optional(oss, base + '/first-query.json')
    return first['timing'] if first else timeline.report(False)


def finish_round(oss, actions, action, request, end, guest, timeline, live):
    base = actions.base(action['slot'])
    # Publish timing independently. A reconnect cannot replace the original
    # observer's receipt even if it races collection of the same finished job.
    oss.put(base + '/terminal.json', cloud.encode(end), write_once=True)
    timing = timeline.report(live)
    if live:
        oss.put(base + '/timing.json', cloud.encode(timing), write_once=True)
    finished = actions.result(action)
    if finished is None:
        archive_key = base + '/evidence.tar.gz'
        previous = cloud.optional(oss, base + '/archive.json')
        if previous:
            archive = oss.get(archive_key)
            if hashlib.sha256(archive).hexdigest() != previous['sha256']:
                raise ValueError('original immutable archive digest differs on readback')
        else:
            archive = guest.collect(request)
            validate_archive(archive, request, end)
            oss.put(archive_key, archive, write_once=True)
            expected = hashlib.sha256(archive).digest()
            archive = oss.get(archive_key)
            if hashlib.sha256(archive).digest() != expected:
                raise ValueError('archive readback differs from the uploaded evidence')
        digest = validate_archive(archive, request, end,
                                  on_source=lambda source: actions.record_source(request, source, timeline))
        (timeline.directory / 'evidence.tar.gz').write_bytes(archive)
        evidence = {'key': archive_key, 'sha256': digest, 'bytes': len(archive)}
        oss.put(base + '/archive.json', cloud.encode(evidence), write_once=True)
        native_ok = request['test'] != 'regression' or regression.check_end(request, end)
        sql_ok = end['sql'] == ('passed' if request['test'] == 'oss-smoke' else 'not_run')
        finished = {'schema': 1, **{k: request[k] for k in ('task', 'attempt', 'round', 'instance_id', 'image_id', 'sha',
                                                             'tree', 'test', 'object_store')},
                    'state': 'terminal', 'passed': end['exit_code'] == 0 and sql_ok and native_ok and end['cleanup'] == 'passed' and end['writers_exited'],
                    'archive': 'verified', 'evidence': evidence, 'sql': end['sql'], 'cleanup': end['cleanup'],
                    'writers_exited': end['writers_exited'], 'end': end, 'compute': 'retained'}
        if request['test'] == 'regression':
            finished.update(request_id=request['request_id'], input_sha256=request['input_sha256'],
                            native=end.get('native'), round_dir=request['round_dir'])
        oss.put(base + '/result.json', cloud.encode(finished), write_once=True)
    if name := actions.names.get(action['slot']):
        finished = dict(finished, disk_name=name)
    timeline.mark('archive_verified')
    value = {**finished, 'timing': saved_timing(oss, base, timeline)}
    put_local(timeline.directory, 'result.json', value)
    return value


def observe_round(oss, actions, action, request, guest, timeline, *, allow_start, now, sleep):
    base = actions.base(action['slot'])
    live = allow_start and action['observer'] == timeline.observer
    with ThreadPoolExecutor(max_workers=1) as progress, guest.observe(request) as events:
        try:
            ready, received = next(events)
        except StopIteration:
            raise ConnectionError('guest observation ended before ready') from None
        check_identity(ready, request)
        if ready.get('kind') != 'ready':
            raise ValueError('guest did not establish the original event stream')
        receive(timeline, ready, received, request, live)
        if allow_start:
            if now() >= parse_time(request['deadline']):
                dispatch = cloud.elect(oss, base + '/dispatch.json', {'state': 'cancelled', 'observer': timeline.observer})
                if dispatch['state'] == 'cancelled':
                    result = missing_result(actions, action, actions.opening, request['instance_id'], 'not_started')
                    put_local(timeline.directory, 'result.json', result)
                    return result
                raise TimeoutError('original round deadline expired after dispatch, recover with dev-status')
            dispatch = cloud.elect(oss, base + '/dispatch.json', {'state': 'issued', 'observer': timeline.observer})
            if dispatch['state'] != 'issued':
                raise ValueError('dispatch was closed before a job could start')
            live = live and dispatch['observer'] == timeline.observer
            guest.start(request)
        end, published_q3, naming = None, None, None
        for event, received in events:
            receive(timeline, event, received, request, live)
            if event['kind'] == 'source_ready' and naming is None:
                naming = progress.submit(actions.record_source, request, event, timeline)
            if event['kind'] == 'verified_step' and live and published_q3 is None:
                # Store the original live time outside the ECS while the reader
                # continues consuming subsequent rows and the real cleanup exit.
                record = {'event': event, 'timing': timeline.report(True)}
                published_q3 = progress.submit(oss.put, base + '/first-query.json', cloud.encode(record), write_once=True)
            if event['kind'] == 'end':
                end = event
                break
        if naming is not None:
            naming.result()
        if published_q3 is not None:
            published_q3.result()
        if end is None:
            raise ConnectionError('guest disconnected before the original terminal; recover with dev-status')
    # An end event alone does not prove that all writers actually exited.
    while True:
        status = guest.status(request)
        confirmed = terminal_end(status, request)
        if confirmed:
            if 'verified_source' in status:
                actions.record_source(request, status['verified_source'], timeline)
            if confirmed != end:
                raise ValueError('live stream and confirmed terminal record disagree')
            return finish_round(oss, actions, action, request, end, guest, timeline, live)
        if status['state'] != 'running':
            raise ValueError('guest cannot confirm exit after its terminal event')
        if now() >= parse_time(actions.opening['auto_release']):
            raise TimeoutError('worker exit could not be observed before auto release')
        sleep(1)


def run_dev(config, ecs, oss, *, task, source, sha, test='oss-smoke', rust_filter=None, request_id=None,
            data_disk_size_gib=None, data_disk_id=None, qualify=False, evidence_root=None,
            requested_ns=None, requested_utc=None, run_input=None,
            guest_factory=SSHGuest, now=cloud.utcnow, sleep=time.sleep, build_preparation=preparation_archive):
    cloud.task_root(config, task)
    if data_disk_size_gib is not None:
        positive(data_disk_size_gib, 'data disk size in GiB')
    if test not in ('oss-smoke', 'rust', 'regression') or (rust_filter is not None and
            (test != 'rust' or not rust_filter.strip() or '\0' in rust_filter)):
        raise ValueError('invalid candidate test selection or Rust filter')
    if request_id is not None and not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', request_id):
        raise ValueError('invalid round request id')
    extra = {}
    if test == 'regression':
        if not request_id or run_input is None or qualify or 'work_disk' not in config.data:
            raise ValueError('regression requires --request-id, --run-input and independent development storage')
        description = regression.load_input(run_input)
        extra = dict(input_sha256=regression.digest(description), run_input=description)
    elif run_input is not None:
        raise ValueError('--run-input is only supported for regression')
    timeline = Timeline(evidence_parent(task, source, evidence_root), requested_ns, requested_utc)
    source = Path(source).resolve(strict=True)
    put_local(timeline.directory, 'invocation.json', {'command': 'dev-run', 'source': str(source), 'sha': sha,
              'test': test, 'task': task, 'request_id': request_id, 'rust_filter': rust_filter, 'qualify': qualify,
              'requested_data_disk_id': data_disk_id, 'requested_data_disk_size_gib': data_disk_size_gib})
    source_dir = timeline.directory / 'source'
    manifest = source_bundle.create(source, source_dir, sha=sha)
    if test == 'regression' and not any(m['path'] == 'tools/ci/ecs-regression.sh' and m['mode'] in ('100644', '100755')
                                        for m in manifest['members']):
        raise ValueError('candidate lacks a regular tools/ci/ecs-regression.sh')
    timeline.mark('bundle_prepared')
    if ecs is None and oss is None:
        from .sdk import adapters
        services = adapters(config)
        ecs, oss = services['ecs'], services['oss']
    opening = cloud.open_attempt(config, oss, task, qualify, now, ecs=ecs,
                                 data_disk_size_gib=data_disk_size_gib, data_disk_id=data_disk_id)
    return run_attempt(config, ecs, oss, opening, source_dir, manifest, test, rust_filter, request_id,
                       extra, timeline, guest_factory, now, sleep, build_preparation)


def run_attempt(config, ecs, oss, opening, source_dir, manifest, test, rust_filter, request_id,
                extra, timeline, guest_factory, now, sleep, build_preparation):
    task, sha = opening['task'], manifest['sha']
    if test == 'regression' and ('disk_owner' not in opening or opening['template']['mode'] != 'prebaked'):
        raise ValueError('regression requires a prebaked system image on independent storage')
    if 'disk_owner' in opening:
        saved = cloud.optional(oss, cloud.attempt_root(config, opening) + '/instance.json')
        if saved and not cloud.exact(config, ecs, opening, saved['instance_id']):
            raise ValueError('original instance not visible; verify dev-status and use dev-resume')
    actions = Actions(config, oss, opening, ecs)
    source_key = f"{actions.root}/sources/{manifest['bundle_sha256']}"
    key = request_id or hashlib.sha256(cloud.encode([sha, test, rust_filter])).hexdigest()
    proposal = {'kind': 'round', 'key': key, 'explicit_key': request_id is not None,
                'sha': sha, 'tree': manifest['tree'], 'bundle_sha256': manifest['bundle_sha256'],
                'source_key': source_key, 'test': test, 'rust_filter': rust_filter,
                'observer': timeline.observer, **extra}
    original = prior_result(config, oss, opening, proposal)
    if original is not None:
        put_local(timeline.directory, 'result.json', original)
        return original
    action = actions.submit_round(proposal)
    put_local(timeline.directory, 'attempt.json', opening)
    put_local(timeline.directory, 'action.json', action)
    base = actions.base(action['slot'])
    try:
        if (finished := actions.result(action)) is not None:
            return {**finished, 'timing': saved_timing(oss, base, timeline)}
        if now() >= parse_time(opening['deadline']):
            raise TimeoutError('original work deadline expired')
        # Check the trusted preparation before acquiring a billable instance.
        archive = build_preparation(opening['preparation_sha'], timeline.directory)
        # Archive source while the fixed instance is being allocated and booted.
        # A later submission can recover these exact bytes from another station.
        with ThreadPoolExecutor(max_workers=1) as transfer:
            upload = None
            if action['bundle_sha256'] == manifest['bundle_sha256']:
                upload = transfer.submit(publish_input, oss, action, source_dir)
            instance = cloud.allocate(config, ecs, oss, opening, timeline, now, sleep)
            if upload is not None:
                upload.result()
        request = cloud.elect(oss, base + '/request.json', make_request(opening, action, instance['InstanceId']))
        actions.check_request(request, action, instance['InstanceId'])
        with guest_connection(guest_factory, config, ecs, opening, instance, timeline.directory, timeline, now, sleep, oss=oss) as guest:
            for filename in ('host.json', 'storage.json'):
                path = timeline.directory / filename
                if path.exists():
                    oss.put(base + '/observations/' + timeline.observer + '/' + filename, path.read_bytes(), write_once=True)
            if not cloud.optional(oss, base + '/staged.json'):
                if action['bundle_sha256'] != manifest['bundle_sha256']:
                    source_dir = restore_input(oss, action, timeline.directory)
                guest.stage(request, archive, source_dir)
                oss.put(base + '/staged.json', cloud.encode({'staged': True}), write_once=True)
            existing_dispatch = cloud.optional(oss, base + '/dispatch.json')
            allow_start = True
            if existing_dispatch:
                status = guest.status(request)
                check_identity(status, request)
                if 'verified_source' in status:
                    actions.record_source(request, status['verified_source'], timeline)
                if status['state'] == 'terminal':
                    return finish_round(oss, actions, action, request, terminal_end(status, request), guest, timeline, False)
                if existing_dispatch['state'] != 'issued' or status['state'] not in ('running', 'not_started'):
                    raise ValueError('the original dispatch cannot be confirmed; inspect with dev-status')
                allow_start = status['state'] == 'not_started'
            return observe_round(oss, actions, action, request, guest, timeline, allow_start=allow_start,
                                 now=now, sleep=sleep)
    except BaseException as error:
        value = {'error': type(error).__name__, 'task': task, 'attempt': opening['attempt'], 'round': action['slot'],
                 'timing': timeline.report(action['observer'] == timeline.observer)}
        put_local(timeline.directory, 'interrupted.json', value)
        # Preserve locally even when the error itself was an OSS outage.
        try:
            oss.put(base + '/observations/' + timeline.observer + '.json', cloud.encode(value), write_once=True)
        except Exception:
            pass
        raise


def existing_instance(config, ecs, oss, opening, *, ownership_only=False):
    root = cloud.attempt_root(config, opening)
    saved = cloud.optional(oss, root + '/instance.json')
    if saved:
        identifier = saved['instance_id']
    else:
        identifier = cloud.find_claim(config, ecs, opening)
        if not identifier:
            return None, None
        saved = cloud.elect(oss, root + '/instance.json', {'instance_id': identifier})
        if saved['instance_id'] != identifier:
            raise ValueError('cloud and control archive disagree on the original instance')
    instance = cloud.exact(config, ecs, opening, identifier, ownership_only=ownership_only)
    if instance:
        oss.put(root + '/seen.json', cloud.encode({'instance_id': identifier}), write_once=True)
    return identifier, instance


def missing_result(actions, action, opening, instance_id, disposition):
    no_dispatch = disposition == 'not_started'
    state = 'not_run' if no_dispatch else 'unknown'
    result = {'schema': 1, 'task': opening['task'], 'attempt': opening['attempt'], 'round': action['slot'],
              'instance_id': instance_id, 'image_id': opening['template']['image_id'], 'sha': action['sha'],
              'tree': action['tree'], 'test': action['test'], 'state': disposition, 'passed': False,
              'archive': 'not_run' if no_dispatch else 'missing', 'sql': state, 'cleanup': state,
              'writers_exited': no_dispatch or disposition == 'instance_disappeared',
              'object_store': make_request(opening, action, instance_id)['object_store']}
    base = actions.base(action['slot'])
    terminal = cloud.optional(actions.oss, base + '/terminal.json')
    if terminal:
        result.update(sql=terminal['sql'], cleanup=terminal['cleanup'], end=terminal)
    return cloud.elect(actions.oss, base + '/result.json', result)


def recover_round(config, ecs, oss, opening, actions, action, instance, timeline, *,
                  follow, cancel, guest_factory, now, sleep):
    base = actions.base(action['slot'])
    if (result := actions.result(action)) is not None:
        return {**result, 'timing': saved_timing(oss, base, timeline)}
    identifier = instance['InstanceId']
    if cancel:
        dispatch = cloud.elect(oss, base + '/dispatch.json', {'state': 'cancelled', 'observer': timeline.observer})
        if dispatch['state'] == 'cancelled':
            return missing_result(actions, action, opening, identifier, 'not_started')
    if instance.get('Status') != 'Running':
        return {'task': opening['task'], 'round': action['slot'], 'state': instance.get('Status'), 'compute': 'retained'}
    request = cloud.optional(oss, base + '/request.json')
    if not request or not cloud.optional(oss, base + '/staged.json'):
        return {'task': opening['task'], 'round': action['slot'], 'state': 'staging', 'compute': 'retained'}
    actions.check_request(request, action, identifier)
    cloud.check_role(ecs, opening, identifier)
    with guest_connection(guest_factory, config, ecs, opening, instance, timeline.directory, timeline, now, sleep, oss=oss) as guest:
        status = guest.status(request)
        check_identity(status, request)
        if cancel and status['state'] in ('running', 'unknown', 'not_started'):
            status = guest.cancel(request)
            check_identity(status, request)
        if 'verified_source' in status:
            actions.record_source(request, status['verified_source'], timeline)
        if action['test'] == 'regression' and status['state'] == 'cancelled_before_start':
            return missing_result(actions, action, opening, identifier, 'not_started')
        if (end := terminal_end(status, request)) is not None:
            return finish_round(oss, actions, action, request, end, guest, timeline, False)
        if follow and status['state'] == 'running':
            return observe_round(oss, actions, action, request, guest, timeline, allow_start=False, now=now, sleep=sleep)
        details = {}
        if action['test'] == 'regression':
            from .instance.dev_privileged import unit_name
            details = dict(request_id=action['key'], input_sha256=action['input_sha256'], round_dir=request['round_dir'],
                           unit=unit_name(request), main_pid=status.get('unit', {}).get('MainPID'))
        if action['slot'] in actions.names:
            details['disk_name'] = actions.names[action['slot']]
        return {**details, 'task': opening['task'], 'attempt': opening['attempt'], 'round': action['slot'], 'sha': action['sha'],
                'instance_id': identifier, 'state': status['state'], 'compute': 'retained', 'sql': 'unknown',
                'archive': 'pending', 'cleanup': 'unknown', 'timing': timeline.report(False)}


def follow_pending(config, ecs, oss, opening, actions, action, observed, timeline, guest_factory, now, sleep):
    base = actions.base(action['slot'])
    pending = ('allocation_unconfirmed', 'staging', 'not_started', 'Pending', 'Starting', 'Stopped')
    while observed['state'] in pending and now() < parse_time(opening['deadline']):
        if cloud.optional(oss, actions.root + '/refusal.json') or cloud.optional(oss, base + '/observations/' + action['observer'] + '.json'):
            break
        if (result := actions.result(action)) is not None:
            return {**result, 'timing': saved_timing(oss, base, timeline)}
        sleep(2)
        cloud.refresh_deadlines(oss, actions.root, opening)
        identifier, instance = existing_instance(config, ecs, oss, opening)
        if instance:
            observed = recover_round(config, ecs, oss, opening, actions, action, instance, timeline,
                                     follow=True, cancel=False, guest_factory=guest_factory, now=now, sleep=sleep)
        elif identifier and cloud.optional(oss, actions.root + '/seen.json'):
            observed = missing_result(actions, action, opening, identifier, 'instance_disappeared')
    return observed


def extend_dev(config, ecs, oss, *, task, instance_id, auto_release, evidence_root=None, now=cloud.utcnow):
    opening, closed = cloud.latest(config, oss, task)
    if not opening or closed or opening['purpose'] != 'development' or opening['qualify']:
        raise ValueError('dev-extend requires an open development task')
    actions = Actions(config, oss, opening)
    timeline = Timeline(evidence_parent(task, Path.cwd(), evidence_root))
    put_local(timeline.directory, 'invocation.json', dict(command='dev-extend', task=task, instance_id=instance_id,
                                                         auto_release=auto_release))
    result = cloud.extend(config, ecs, oss, opening, instance_id, auto_release, now, actions.require_open)
    put_local(timeline.directory, 'extend.json', result)
    return result


def resize_dev(config, ecs, oss, *, task, disk_id, size_gib, evidence_root=None, guest_factory=SSHGuest,
               now=cloud.utcnow, sleep=time.sleep):
    positive(size_gib, 'work disk size in GiB')
    opening, closed = cloud.latest(config, oss, task)
    if not opening or closed or 'disk_owner' not in opening or opening['purpose'] != 'development' or opening['qualify']:
        raise ValueError('dev-resize requires an open development task with an independent work disk')
    dev_disk.require_current(config, oss, opening)
    identifier, instance = existing_instance(config, ecs, oss, opening)
    disk = dev_disk.disposition(config, ecs, oss, opening)
    volume = cloud.optional(oss, dev_disk.root(config, opening) + '/volume.json')
    if (not instance or instance['Status'] != 'Running' or disk['state'] != 'attached'
            or disk['instance_id'] != identifier or disk['disk_id'] != disk_id or not volume
            or volume['disk_id'] != disk_id or volume['uuid'] != opening['work_disk']['uuid']):
        raise ValueError('resize requires the original initialized work disk on the running instance')
    if size_gib < disk['size_gib']:
        raise ValueError('cannot shrink a retained work disk')
    timeline = Timeline(evidence_parent(task, Path.cwd(), evidence_root))
    request = dict(task=task, instance_id=identifier, disk_id=disk_id, size_gib=size_gib)
    put_local(timeline.directory, 'invocation.json', dict(command='dev-resize', before=disk, **request))
    Actions(config, oss, opening).require_open()
    if size_gib > disk['size_gib']:
        token = hashlib.sha256(cloud.encode(['resize', disk_id, size_gib])).hexdigest()
        ecs.call('ResizeDisk', DiskId=disk_id, Type='online', NewSize=size_gib, ClientToken=token)
    # An interrupted call can leave only the block device enlarged. A retry at
    # the same size must still verify and complete the filesystem operation.
    context = dict(opening, grow_to_gib=size_gib)
    with guest_connection(guest_factory, config, ecs, context, instance, timeline.directory, timeline,
                          now, sleep, oss=oss) as guest:
        layout = guest.storage['layout']
        if layout['size_gib'] != size_gib or layout.get('filesystem_bytes') != size_gib * 1024**3:
            raise ValueError('filesystem growth not confirmed; check storage_sha and retry dev-resize at the same size')
        result = dict(request, uuid=layout['uuid'], filesystem_bytes=layout['filesystem_bytes'],
                      storage_sha=guest.storage['storage_sha'])
    put_local(timeline.directory, 'resize.json', result)
    return result


def status_dev(config, ecs, oss, *, task, follow=False, evidence_root=None, guest_factory=SSHGuest,
               now=cloud.utcnow, sleep=time.sleep):
    opening, closed = cloud.latest(config, oss, task)
    if not opening:
        return {'task': task, 'state': 'not_found'}
    if opening['purpose'] == 'image-builder':
        if closed:
            return closed
        raise ValueError('the active image builder is managed by dev-image')
    timeline = Timeline(evidence_parent(task, Path.cwd(), evidence_root))
    actions = Actions(config, oss, opening, ecs)
    rows = list(actions.rows())
    if closed:
        # The compact, write-once release receipt is separate from each
        # candidate's full result, which remains recoverable after the machine.
        rounds = []
        for action in rows:
            if action['kind'] == 'round':
                result = actions.result(action)
                if result is None:
                    raise ValueError('closed attempt lacks a round disposition')
                release = next(row for row in closed['rounds'] if row['round'] == action['slot'])
                rounds.append({**result, 'archive_at_close': release['archive'],
                               'timing': saved_timing(oss, actions.base(action['slot']), timeline)})
        value = {**closed, 'rounds': rounds}
        if 'disk_owner' in opening:
            value['disk'] = dev_disk.disposition(config, ecs, oss, opening)
        put_local(timeline.directory, 'status.json', value)
        return value
    rounds = [r for r in rows if r['kind'] == 'round']
    identifier, instance = existing_instance(config, ecs, oss, opening)
    seen = cloud.optional(oss, actions.root + '/seen.json')
    confirmed_absent = identifier and not instance and (seen or now() >= parse_time(opening['auto_release']))
    compute = ('active' if instance else 'released' if confirmed_absent else 'unknown')
    value = {'task': task, 'attempt': opening['attempt'], 'instance_id': identifier, 'compute': compute,
             'state': 'closing' if rows and rows[-1]['kind'] == 'close' else 'open',
             'template': opening['template'], 'deadline': opening['deadline'],
             'auto_release': opening['auto_release'], 'rounds': []}
    if 'work_disk' in opening:
        value.update(storage_layout=opening['storage_layout'], data_disk_size_gib=opening['data_disk_size_gib'])
    for action in rounds:
        result = actions.result(action)
        if result:
            timing = saved_timing(oss, actions.base(action['slot']), timeline)
            value['rounds'].append({**result, 'timing': timing})
        elif instance:
            value['rounds'].append(recover_round(config, ecs, oss, opening, actions, action, instance, timeline,
                                                 follow=follow, cancel=False, guest_factory=guest_factory,
                                                 now=now, sleep=sleep))
        elif confirmed_absent:
            result = missing_result(actions, action, opening, identifier, 'instance_disappeared')
            value['rounds'].append({**result, 'timing': saved_timing(oss, actions.base(action['slot']), timeline)})
        else:
            value['rounds'].append({'round': action['slot'], 'sha': action['sha'], 'state': 'allocation_unconfirmed'})
    if follow and rounds:
        last = follow_pending(config, ecs, oss, opening, actions, rounds[-1], value['rounds'][-1], timeline,
                              guest_factory, now, sleep)
        value['rounds'][-1] = last
        if last.get('instance_id'):
            # The instance may have disappeared while following the detached
            # job, including after an earlier round already archived successfully.
            cloud.refresh_deadlines(oss, actions.root, opening)
            identifier, current = existing_instance(config, ecs, oss, opening)
            value['instance_id'] = identifier
            value['compute'] = 'active' if current else 'released' if cloud.optional(oss, actions.root + '/seen.json') else 'unknown'
        value.update(deadline=opening['deadline'], auto_release=opening['auto_release'])
    if 'disk_owner' in opening:
        disk = dev_disk.disposition(config, ecs, oss, opening)
        value.update(disk=disk, data_disk_size_gib=disk.get('size_gib'),
                     previous_instance_id=opening.get('previous_instance_id'),
                     restored=cloud.optional(oss, actions.root + '/restored.json'))
    put_local(timeline.directory, 'status.json', value)
    return value


def verify_before_release(config, ecs, oss, opening, actions, action, result, instance, timeline, guest_factory, now, sleep):
    base = actions.base(action['slot'])
    reference = result['evidence']
    key = base + '/evidence.tar.gz'
    if reference['key'] != key:
        raise ValueError('round references an archive outside the original evidence key')
    try:
        archived = oss.get(key)
    except cloud.APIError as error:
        if error.code != 'NoSuchKey':
            raise
        if not instance:
            return 'missing'
        request = json.loads(oss.get(base + '/request.json'))
        original = cloud.exact(config, ecs, opening, instance['InstanceId'])
        if not original:
            return 'missing'
        cloud.check_role(ecs, opening, instance['InstanceId'])
        with guest_connection(guest_factory, config, ecs, opening, original, timeline.directory, timeline, now, sleep, oss=oss) as guest:
            archived = guest.collect(request)
        if validate_archive(archived, request, result['end']) != reference['sha256']:
            raise ValueError('guest archive differs from the retained original digest')
        oss.put(key, archived, write_once=True)
        archived = oss.get(key)
    if len(archived) != reference['bytes'] or hashlib.sha256(archived).hexdigest() != reference['sha256']:
        return 'digest_mismatch'
    return 'verified'


def close_dev(config, ecs, oss, *, task, cancel=False, evidence_root=None, guest_factory=SSHGuest,
              now=cloud.utcnow, sleep=time.sleep):
    opening, closed = cloud.latest(config, oss, task)
    if not opening:
        return {'task': task, 'state': 'not_found', 'compute': 'not_run'}
    if closed:
        if 'disk_owner' in opening:
            return dict(closed, disk=dev_disk.disposition(config, ecs, oss, opening))
        return closed
    if opening['purpose'] == 'image-builder':
        raise ValueError('the active image builder can only be released by dev-image')
    timeline = Timeline(evidence_parent(task, Path.cwd(), evidence_root))
    actions = Actions(config, oss, opening, ecs)
    identifier, instance = existing_instance(config, ecs, oss, opening, ownership_only=True)
    reserved = actions.reserve_close()
    if not identifier:
        identifier, instance = existing_instance(config, ecs, oss, opening, ownership_only=True)
    if reserved is None:
        active = list(actions.rows())[-1]
        absent = identifier and not instance and (cloud.optional(oss, actions.root + '/seen.json')
                                                  or now() >= parse_time(opening['auto_release']))
        if active['kind'] == 'round' and instance and not actions.result(active):
            observed = recover_round(config, ecs, oss, opening, actions, active, instance, timeline,
                                     follow=cancel, cancel=cancel, guest_factory=guest_factory, now=now, sleep=sleep)
        else:
            observed = actions.result(active) if active['kind'] == 'round' else None
        reserved = actions.reserve_close(released=bool(absent))
        if reserved is None:
            return {'task': task, 'attempt': opening['attempt'], 'instance_id': identifier,
                    'compute': 'retained' if instance else 'unknown', 'state': 'busy',
                    'round': observed, 'disk': dev_disk.disposition(config, ecs, oss, opening)}
    rounds = reserved[:-1]
    allocation_observed = 'identified' if identifier else 'not_requested'
    if not identifier:
        allocation = cloud.elect(oss, actions.root + '/allocation.json',
                                 {'state': 'cancelled', 'controller': timeline.observer, 'token': opening['token']})
        if allocation['state'] == 'issued':
            if cloud.optional(oss, actions.root + '/refusal.json'):
                allocation_observed = 'refused'
            elif now() >= parse_time(opening['auto_release']):
                # An exhaustive matching-tag read after the fixed, expired release
                # budget establishes absence. It cannot reconstruct an instance ID.
                identifier, instance = existing_instance(config, ecs, oss, opening, ownership_only=True)
                allocation_observed = 'identified' if identifier else 'no_owned_instance_after_expiry'
            else:
                return {'task': task, 'attempt': opening['attempt'], 'compute': 'unknown',
                        'state': 'creation_outcome_unknown', 'token': opening['token']}
    if identifier and not instance and not cloud.optional(oss, actions.root + '/seen.json') and (
            now() < parse_time(opening['auto_release'])):
        return {'task': task, 'attempt': opening['attempt'], 'instance_id': identifier,
                'compute': 'unknown', 'state': 'awaiting_original_instance_visibility'}
    values = []
    for action in rounds:
        if (result := actions.result(action)) is None:
            if instance:
                # Closing an undispatched job fences any still-running transfer.
                # A mismatched image or missing TTL bars dispatch but does not
                # prevent exact reclamation of our own unused billable instance.
                dispatch = cloud.elect(oss, actions.base(action['slot']) + '/dispatch.json',
                                       {'state': 'cancelled', 'observer': timeline.observer})
                if dispatch['state'] == 'cancelled':
                    result = missing_result(actions, action, opening, identifier, 'not_started')
                else:
                    instance = cloud.exact(config, ecs, opening, identifier)
                    if instance:
                        result = recover_round(config, ecs, oss, opening, actions, action, instance, timeline,
                                               follow=True, cancel=cancel, guest_factory=guest_factory, now=now, sleep=sleep)
                    else:
                        result = missing_result(actions, action, opening, identifier, 'instance_disappeared')
            else:
                disposition = 'instance_disappeared' if identifier else 'not_started'
                result = missing_result(actions, action, opening, identifier, disposition)
        if instance and not result.get('writers_exited'):
            return {'task': task, 'attempt': opening['attempt'], 'instance_id': identifier, 'compute': 'retained',
                    'state': 'awaiting_writer_exit', 'round': result}
        facts = {k: result[k] for k in ('round', 'sha', 'sql', 'archive', 'cleanup', 'writers_exited')}
        if 'disk_name' in result:
            facts['disk_name'] = result['disk_name']
        facts['result_key'] = actions.base(action['slot']) + '/result.json'
        if facts['archive'] == 'verified':
            facts['archive'] = verify_before_release(config, ecs, oss, opening, actions, action, result,
                                                     instance, timeline, guest_factory, now, sleep)
            if instance and facts['archive'] != 'verified':
                return {'task': task, 'attempt': opening['attempt'], 'instance_id': identifier, 'compute': 'retained',
                        'state': 'archive_unconfirmed', 'archive': facts['archive'], 'round': facts}
        values.append(facts)
    if 'disk_owner' in opening:
        disk = dev_disk.release_compute(config, ecs, oss, opening, identifier, instance, timeline, now, sleep)
    elif identifier:
        delete_exact(config, ecs, identifier, opening['tags'], now=now, sleep=sleep)
    timeline.mark('release_confirmed')
    archive = 'missing' if any(r['archive'] not in ('verified', 'not_run') for r in values) else (
        'verified' if any(r['archive'] == 'verified' for r in values) else 'not_run')
    evidence = {'schema': 1, 'task': task, 'attempt': opening['attempt'], 'instance_id': identifier,
                'state': 'closed', 'compute': 'released', 'allocation': allocation_observed, 'archive': archive, 'rounds': values,
                'data': {'bucket': opening['data']['bucket'], 'prefix': f"{opening['data']['prefix']}/{task}/{opening['attempt']}/"},
                'released_at': cloud.timestamp(now())}
    if 'disk_owner' in opening:
        evidence.update(disk=disk, previous_instance_id=opening.get('previous_instance_id'),
                        unmount=cloud.optional(oss, actions.root + '/unmounted.json'))
    value = cloud.elect(oss, actions.root + '/closed.json', evidence)
    put_local(timeline.directory, 'close.json', value)
    return value


def resume_dev(config, ecs, oss, *, task, evidence_root=None, guest_factory=SSHGuest, use_template_spot=False,
               now=cloud.utcnow, sleep=time.sleep):
    """Recover the original machine or replace released compute. Never submit a round."""
    opening, closed = cloud.latest(config, oss, task)
    if not opening or opening.get('purpose') != 'development' or 'disk_owner' not in opening:
        raise ValueError('dev-resume requires an existing retained development disk')
    if not dev_disk.original(config, oss, opening):
        raise ValueError('original disk creation unconfirmed; recover the initial request')
    timeline = Timeline(evidence_parent(task, Path.cwd(), evidence_root))
    identifier, instance = existing_instance(config, ecs, oss, opening)
    attempt = cloud.attempt_root(config, opening)
    if instance:
        if closed or instance['Status'] != 'Running':
            raise ValueError('original compute still exists; no replacement is allowed')
        if any(r['kind'] == 'close' for r in Actions(config, oss, opening).rows()):
            raise ValueError('original release is in progress')
    elif identifier and not closed:
        if not cloud.optional(oss, attempt + '/seen.json') and now() < parse_time(opening['auto_release']):
            raise ValueError('original compute visibility is unresolved')
        if dev_disk.disposition(config, ecs, oss, opening)['state'] != 'retained':
            raise ValueError('work disk is missing or still attached; no replacement is allowed')
        closed = close_dev(config, ecs, oss, task=task, evidence_root=evidence_root,
                           guest_factory=guest_factory, now=now, sleep=sleep)
    if closed:
        opening = cloud.replacement(config, ecs, oss, opening, closed, now, use_template_spot=use_template_spot)
        attempt = cloud.attempt_root(config, opening)
    if use_template_spot and 'spot_strategy' in opening['launch_overrides']:
        raise ValueError('original attempt is on-demand; only a new replacement can use template spot')
    if not instance or not cloud.optional(oss, attempt + '/running-disks.json'):
        instance = cloud.allocate(config, ecs, oss, opening, timeline, now, sleep)
    identifier = instance['InstanceId']
    previous_id = opening.get('previous_instance_id')
    if previous_id == identifier:
        raise ValueError('replacement returned the previous instance')
    home = opening['ssh']['home']
    path = home + '/.novarocks-dev/build/checkout'
    with guest_connection(guest_factory, config, ecs, opening, instance, timeline.directory, timeline, now, sleep, oss=oss) as guest:
        volume = guest.storage['layout']
        guest.configure_registry()
        # No user command, credential material or worktree file content is returned.
        script = r'''set -eu
if ! test -e "$1" && ! test -L "$1"; then exit 0; fi
test "$(realpath -- "$1")" = "$1"
test "$(git --no-optional-locks -C "$1" rev-parse --show-toplevel)" = "$1"
git --no-optional-locks -C "$1" rev-parse --verify HEAD
git --no-optional-locks -C "$1" status --porcelain=v1 --untracked-files=all
'''
        lines = guest._run(['sh', '-c', script, 'inspect-checkout', path]).decode().splitlines()
        if lines and not re.fullmatch(r'[0-9a-f]{40}', lines[0]):
            raise ValueError('could not identify the retained checkout')
        disk = dev_disk.disposition(config, ecs, oss, opening)
        if disk['state'] != 'attached' or disk['instance_id'] != identifier:
            raise ValueError('the original disk is not on the recovered instance')
        receipt = dict(task=task, attempt=opening['attempt'], instance_id=identifier, disk_id=disk['disk_id'],
                       uuid=volume['uuid'], previous_instance_id=previous_id, checkout=path)
        if cloud.elect(oss, attempt + '/restored.json', receipt) != receipt:
            raise ValueError('another compute identity owns the restoration receipt')
    interrupted = []
    if previous := opening.get('previous_attempt'):
        prior = cloud.optional(oss, cloud.attempt_root(config, dict(opening, attempt=previous)) + '/closed.json')
        interrupted = [r['round'] for r in prior['rounds'] if r['archive'] == 'missing']
    result = dict(receipt, state='restored', compute='active', disk=disk, head=lines[0] if lines else None,
                  git_status=lines[1:], previous_incomplete_rounds=interrupted, test='not_run',
                  evidence=f"{home}/.novarocks-dev/{task}", auto_release=opening['auto_release'])
    put_local(timeline.directory, 'resume.json', result)
    return result
