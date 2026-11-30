#!/usr/bin/env python3
"""Resume a verified, unpublished finalizer from its original frozen plan."""

import argparse
import datetime as dt
import io
import json
import os
import sys
import time

from azure_cleanup_authorization import ARM_ACTIONS, check_assignment
from azure_cutoff_witness import json_payload, private_bytes, uuid_text
from azure_preflight import Inconclusive, check_empty_group, empty_group_ids, read_json, require, timestamp
from azure_schedule_readback import fetch, finalizer_readback, job_scope, render_finalizer
from azure_trial_bootstrap import API, Arm, auth_token, request_json
from watchdog_schedule import pinned_directory
from worker_allotments import _create, _encoded


def matches_source(observed, source):
    if observed == source or (source.endswith(b'\n') and observed == source[:-1]):
        return True
    if observed.lstrip().startswith(b'"'):
        try:
            value = json_payload(observed)
            if isinstance(value, str):
                data = value.encode('utf-8')
                return data == source or (source.endswith(b'\n') and data == source[:-1])
        except (Inconclusive, ValueError, UnicodeError):
            pass
    return False


def recover(directory, arm, subscription, *, now=None, read=fetch, verify_role=check_assignment,
            verify_finalizer=finalizer_readback, sleep=time.sleep, mark_stage=lambda _: None):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    mark_stage('local_validation')
    fd = pinned_directory(directory)
    try:
        def local(name):
            return read_json(io.BytesIO(private_bytes(fd, name, 65536)))
        config, plan, identity, created = (local(name) for name in
            ('config.json', 'finalizer-plan.json', 'identity.json', 'group-creation.json'))
        sub = config['subscription_id']
        require(sub == subscription, 'subscription differs')
        auto_group, auto_run, auto = job_scope(plan, sub)
        group = empty_group_ids(config)['group']
        require(identity['group'].casefold() == group.casefold() and identity['run_id'] == config['run_id']
                and identity['principal_id'] == plan['principal_id']
                and identity['automation_account_id'].casefold() == auto.casefold()
                and all(identity[k] == plan[k] for k in ('runbook', 'schedule', 'link_id'))
                and created['status'] == 201 and created['id'].casefold() == group.casefold(), 'saved scope differs')
        def time_ok():
            require(now() + dt.timedelta(minutes=5) < timestamp(plan['starts']) < timestamp(plan['expires'])
                    <= timestamp(plan['group_created']) + dt.timedelta(hours=24) - dt.timedelta(minutes=2)
                    and timestamp(plan['expires']) + dt.timedelta(minutes=2)
                    <= timestamp(identity['automation_created_at']) + dt.timedelta(hours=24), 'finalizer window invalid')
        time_ok()
        source = render_finalizer(config, plan)
        require(private_bytes(fd, 'finalizer.py', 65536) == source, 'saved source differs')
        require(not os.path.lexists(os.path.join(directory, 'recovery-attempt.json'))
                and not os.path.lexists(os.path.join(directory, 'finalizer-readback.json')), 'recovery already attempted')
        mark_stage('ownership')
        ag = read(sub, auto_group, '2021-04-01')
        require(ag['id'].casefold() == auto_group.casefold() and ag['tags']['purpose'] == 'rockstream-g02-automation'
                and ag['tags']['run'] == auto_run and ag['properties']['provisioningState'] == 'Succeeded'
                and ag.get('managedBy') is None, 'Automation group differs')
        aa = read(sub, auto, API)
        require(aa['id'].casefold() == auto.casefold() and aa['identity']['type'] == 'SystemAssigned'
                and aa['identity']['principalId'].lower() == plan['principal_id']
                and aa['properties']['state'] == 'Ok', 'Automation account differs')
        observed = verify_role(sub, group, group, plan['principal_id'], ARM_ACTIONS)
        require(observed['role_definition_id'].rsplit('/', 1)[-1] == identity['role_definition_id']
                and observed['assignment_id'].rsplit('/', 1)[-1] == identity['role_assignment_id'], 'role differs')
        captured = now().isoformat().replace('+00:00', 'Z')
        bundles = {name: {'captured_at': captured, 'resource': read(sub, path, '2021-04-01')}
                   for name, path in empty_group_ids(config).items()}
        check_empty_group(config, bundles, now())
        book = auto + '/runbooks/' + plan['runbook']
        suffix = '?api-version=' + API
        mark_stage('draft')
        rb = request_json(arm, 'GET', book + suffix)
        require(rb['id'].casefold() == book.casefold() and rb['properties']['state'] == 'New'
                and rb['properties']['runbookType'] == 'Python'
                and rb['properties']['runtimeEnvironment'] == 'Python-3.10', 'runbook differs')
        status, draft = arm.call('GET', book + '/draft/content' + suffix)
        require(status == 200 and matches_source(draft, source), 'draft differs')

        def unused():
            schedules = request_json(arm, 'GET', auto + '/schedules' + suffix)
            links = request_json(arm, 'GET', auto + '/jobSchedules' + suffix)
            require(schedules.get('nextLink') is None and links.get('nextLink') is None
                    and isinstance(schedules.get('value'), list) and isinstance(links.get('value'), list),
                    'automation inventory incomplete')
            require(not any(x['name'].casefold() == plan['schedule'].casefold() for x in schedules['value']),
                    'schedule already exists')
            for item in links['value']:
                props = item['properties']
                prefix = auto + '/jobSchedules/'
                identifier = item.get('id')
                require(isinstance(identifier, str) and identifier.casefold().startswith(prefix.casefold())
                        and uuid_text(identifier[len(prefix):]) is not None, 'job link scope differs')
                link_id = identifier[len(prefix):]
                require(props.get('jobScheduleId') is None or
                        (isinstance(props['jobScheduleId'], str) and props['jobScheduleId'].casefold() == link_id.casefold()),
                        'job link identity differs')
                require(link_id.casefold() != plan['link_id'].casefold()
                        and props['runbook']['name'].casefold() != plan['runbook'].casefold()
                        and props['schedule']['name'].casefold() != plan['schedule'].casefold(), 'job link exists')
        mark_stage('existing_schedule_check')
        unused()
        time_ok()
        _create(fd, 'recovery-attempt.json', _encoded({'run_id': config['run_id']}))
        mark_stage('publish')
        status, _ = arm.call('POST', book + '/publish' + suffix)
        require(status in (200, 202, 204), 'publish not accepted')
        for _ in range(10):
            rb = request_json(arm, 'GET', book + suffix)
            if rb['properties']['state'] == 'Published':
                break
            require(rb['properties']['state'] in ('New', 'Edit'), 'runbook state differs')
            sleep(3)
        else:
            raise ValueError('publication not yet observed')
        status, published = arm.call('GET', book + '/content' + suffix)
        require(status == 200 and matches_source(published, source), 'published source differs')
        mark_stage('schedule_create')
        unused()
        time_ok()
        request_json(arm, 'PUT', auto + '/schedules/' + plan['schedule'] + suffix,
                     body={'name': plan['schedule'], 'properties': {'frequency': 'OneTime', 'timeZone': 'UTC',
                                                                     'startTime': plan['starts']}},
                     expected=(201,), create=True)
        mark_stage('job_link_create')
        time_ok()
        request_json(arm, 'PUT', auto + '/jobSchedules/' + plan['link_id'] + suffix,
                     body={'properties': {'runbook': {'name': plan['runbook']},
                                          'schedule': {'name': plan['schedule']}}}, expected=(201,), create=True)
        mark_stage('finalizer_readback')
        checked = verify_finalizer(config, plan, now)
        _create(fd, 'finalizer-readback.json', _encoded(checked))
        return {'result': checked['result'], 'valid_until': checked['valid_until']}
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_receipts')
    parser.add_argument('subscription')
    args = parser.parse_args()
    stage = ['authentication']
    def progress(value):
        stage[0] = value
        print(json.dumps({'stage': value}), flush=True)
    try:
        result = recover(args.private_receipts, Arm(auth_token(args.subscription)), args.subscription,
                         mark_stage=progress)
    except Exception:
        print(json.dumps({'result': 'inconclusive', 'stage': stage[0],
                          'reason': 'preserve receipts and inspect before retrying'}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
