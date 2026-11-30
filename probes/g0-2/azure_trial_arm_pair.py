#!/usr/bin/env python3
"""Arm already registered target and control jobs; does not create containers or data."""
import argparse
import datetime as dt
import hashlib
import io
import json
import os
import sys
import time

import azure_blob_cutoff_runbook as blob_source
import azure_sibling_cleanup_readback as sibling_check
import azure_sibling_cleanup_runbook as sibling_source
from azure_cleanup_authorization import check_assignment, observe_cleanup_authorization
from azure_cutoff_witness import private_bytes, uuid_text
from azure_finalizer_recovery import matches_source
from azure_preflight import Inconclusive, field, provider_timestamp, read_json, require, timestamp, validate_config
from azure_schedule_readback import (API, FINALIZER_FIELDS, JOB_FIELDS, fetch, job_scope, provider_minute,
                                    readback, render_finalizer, verify_id, verify_job)
from azure_trial_bootstrap import Arm, auth_token, request_json
from watchdog_schedule import pinned_directory, read_registration, valid_lease
from worker_allotments import _create, _encoded


def arm_pair(directory, run_id, sibling_lease, arm, *, now=None, sleep=time.sleep):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    registration = read_registration(directory, run_id)
    config = registration['config']
    ids = validate_config(config)
    sub = config['subscription_id']
    fd = pinned_directory(directory)
    try:
        plan, sibling, probe, automation_record = (read_json(io.BytesIO(private_bytes(fd, name, 65536))) for name in
                                ('owner-plan.json', 'sibling-plan.json', 'lease-probe.json', 'blob-automation-creation.json'))
        info = os.fstat(fd)
        require((info.st_dev, info.st_ino) == (registration['directory_device'], registration['directory_inode']),
                'registration directory changed')
        require(registration['version'] == 2 and valid_lease(sibling_lease), 'trial scope differs')
        require(isinstance(plan, dict) and set(plan) == {'blob', 'finalizer'}
                and set(plan['blob']) == JOB_FIELDS and set(plan['finalizer']) == FINALIZER_FIELDS
                and isinstance(sibling, dict) and set(sibling) == JOB_FIELDS | {'starts'}, 'plan differs')
        blob, finalizer = plan['blob'], plan['finalizer']
        blob_group, blob_run, account = job_scope(blob, sub)
        require(job_scope(sibling, sub)[2].casefold() == account.casefold()
                and sibling['principal_id'] == blob['principal_id']
                and blob['principal_id'] != finalizer['principal_id']
                and blob['runbook'].casefold() != sibling['runbook'].casefold()
                and blob['schedule'].casefold() != sibling['schedule'].casefold()
                and blob['link_id'] != sibling['link_id'], 'cleanup identities differ')
        final_scope = job_scope(finalizer, sub)
        require(final_scope[2].casefold() != account.casefold(), 'cleanup Automation accounts differ')
        blob_start, sibling_start, final_start = (provider_minute(value) for value in
            (registration['deadline'], sibling['starts'], finalizer['starts']))
        margin = dt.timedelta(minutes=2)
        group_created = timestamp(finalizer['group_created'])
        require(group_created <= timestamp(finalizer['account_not_before']) <= timestamp(registration['created_at'])
                and final_start < timestamp(finalizer['expires']) <= group_created + dt.timedelta(hours=24) - margin,
                'finalizer lifetime differs')
        require(field(automation_record, 'automation_account_id').casefold() == account.casefold()
                and timestamp(field(automation_record, 'group_created_not_before')) <= now()
                and timestamp(sibling['expires']) + margin <=
                timestamp(automation_record['group_created_not_before']) + dt.timedelta(hours=24),
                'Blob Automation lifetime differs')
        require(now() + dt.timedelta(minutes=5) < blob_start
                and timestamp(blob['expires']) + margin <= sibling_start
                and sibling_start + margin <= timestamp(sibling['expires'])
                and timestamp(sibling['expires']) + margin <= final_start,
                'cleanup windows differ')
        sources = (blob_source.render(registration, blob['expires']).encode(),
                   sibling_source.render(registration, finalizer, sibling['starts'], sibling['expires'], sibling_lease).encode())
        jobs = (blob, sibling)
        require(all(hashlib.sha256(source).hexdigest() == job['source_sha256'] for source, job in zip(sources, jobs)),
                'cleanup source differs')
        verify_job(finalizer, final_scope, sub, render_finalizer(config, finalizer), final_start)
        ag = fetch(sub, blob_group, '2021-04-01')
        verify_id(ag, blob_group)
        require(field(ag, 'tags', 'purpose') == 'rockstream-g02-automation' and field(ag, 'tags', 'run') == blob_run
                and field(ag, 'properties', 'provisioningState') == 'Succeeded' and ag.get('managedBy') is None,
                'Automation group differs')
        aa = fetch(sub, account)
        verify_id(aa, account)
        require(field(aa, 'identity', 'type') == 'SystemAssigned'
                and field(aa, 'identity', 'principalId').lower() == blob['principal_id']
                and field(aa, 'properties', 'state') == 'Ok'
                and timestamp(field(automation_record, 'group_created_not_before')) <=
                provider_timestamp(field(aa, 'properties', 'creationTime')) <= now(), 'Automation identity differs')
        observe_cleanup_authorization(config, plan)
        group = ids['account'].split('/providers/', 1)[0]
        control = ids['account'] + '/blobServices/default/containers/rockstream-g02-control-' + run_id.replace('-', '')[:8]
        check_assignment(sub, group, control, sibling['principal_id'], sibling_check.ACTIONS, sibling_check.DATA_ACTIONS)
        sibling_check.verify_live_leases(registration, sibling_lease)
        sibling_check.verify_lease_probe(registration, sibling, sibling_lease, probe, now)
        asset = account + '/variables/rockstream-g02-control-lease-' + run_id
        asset_record = fetch(sub, asset)
        verify_id(asset_record, asset)
        require(field(asset_record, 'properties', 'isEncrypted') is True, 'control lease asset differs')
        for kind in ('runbooks', 'schedules', 'jobSchedules'):
            listing = request_json(arm, 'GET', account + '/' + kind + '?api-version=' + API)
            values = field(listing, 'value')
            require(isinstance(values, list) and listing.get('nextLink') is None, 'Automation listing incomplete')
            for item in values:
                if kind != 'jobSchedules':
                    require(all(field(item, 'name').casefold() != job['runbook' if kind == 'runbooks' else 'schedule'].casefold()
                                for job in jobs), 'cleanup name already exists')
                else:
                    prefix = account + '/jobSchedules/'
                    identifier = field(item, 'id')
                    require(isinstance(identifier, str) and identifier.casefold().startswith(prefix.casefold())
                            and uuid_text(identifier[len(prefix):]), 'job link scope differs')
                    props = field(item, 'properties')
                    require(props.get('jobScheduleId') is None or
                            (isinstance(props['jobScheduleId'], str)
                             and props['jobScheduleId'].casefold() == identifier[len(prefix):].casefold()),
                            'job link identity differs')
                    require(all(identifier[len(prefix):].casefold() != job['link_id'].casefold()
                                and field(props, 'runbook', 'name').casefold() != job['runbook'].casefold()
                                and field(props, 'schedule', 'name').casefold() != job['schedule'].casefold()
                                for job in jobs), 'cleanup link already exists')
        _create(fd, 'arm-pair.intent.json', _encoded({'run_id': run_id, 'jobs': [job['runbook'] for job in jobs]}))
        for index, (job, source, start) in enumerate(zip(jobs, sources, (blob_start, sibling_start))):
            def mutate(label, method, path, **kwargs):
                require(now() + dt.timedelta(minutes=5) < blob_start, 'cleanup schedule too close')
                _create(fd, f'arm-{index}-{label}.intent.json', _encoded({'path': path, 'method': method}))
                status, data, location = arm.call(method, path + '?api-version=' + API, with_location=True, **kwargs)
                _create(fd, f'arm-{index}-{label}.response.json', _encoded({'status': status}))
                return status, data, location
            rb = account + '/runbooks/' + job['runbook']
            status, _, _ = mutate('runbook', 'PUT', rb, body={'location': config['region'],
                'properties': {'runbookType': 'Python', 'runtimeEnvironment': 'Python-3.10',
                               'logVerbose': False, 'logProgress': False}}, create=True)
            require(status == 201, 'runbook create inconclusive')
            status, _, _ = mutate('draft', 'PUT', rb + '/draft/content', body=source, content_type='text/plain')
            require(status in (200, 202, 204), 'draft upload inconclusive')
            for _ in range(10):
                status, observed = arm.call('GET', rb + '/draft/content?api-version=' + API)
                if status != 404:
                    break
                sleep(3)
            require(status == 200 and matches_source(observed, source), 'draft source differs')
            status, _, _ = mutate('publish', 'POST', rb + '/publish')
            require(status in (200, 202, 204), 'publication inconclusive')
            for _ in range(10):
                published_book = request_json(arm, 'GET', rb + '?api-version=' + API)
                state = field(published_book, 'properties', 'state')
                if state == 'Published':
                    break
                require(state in ('New', 'Edit'), 'unexpected runbook state')
                sleep(3)
            else:
                raise Inconclusive('publication not yet observed')
            status, observed = arm.call('GET', rb + '/content?api-version=' + API)
            require(status == 200 and matches_source(observed, source), 'published source differs')
            schedule = account + '/schedules/' + job['schedule']
            status, _, _ = mutate('schedule', 'PUT', schedule, body={'name': job['schedule'], 'properties': {
                'frequency': 'OneTime', 'timeZone': 'UTC', 'startTime': start.isoformat().replace('+00:00', 'Z')}}, create=True)
            require(status == 201, 'schedule create inconclusive')
            link = account + '/jobSchedules/' + job['link_id']
            status, _, _ = mutate('link', 'PUT', link, body={'properties': {'runbook': {'name': job['runbook']},
                'schedule': {'name': job['schedule']}}}, create=True)
            require(status == 201, 'schedule link inconclusive')
        pair = readback(registration, plan, now)
        control_job = verify_job(sibling, job_scope(sibling, sub), sub, sources[1], sibling_start)
        result = {'result': 'cleanup_schedules_observed', 'run_id': run_id, 'pair': pair, 'sibling': control_job}
        _create(fd, 'arm-pair.observed.json', _encoded(result))
        return result
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('registration_directory')
    parser.add_argument('run_id')
    args = parser.parse_args()
    try:
        registration = read_registration(args.registration_directory, args.run_id)
        result = arm_pair(args.registration_directory, args.run_id, os.environ.get('ROCKSTREAM_G02_SIBLING_LEASE_ID'),
                          Arm(auth_token(registration['config']['subscription_id'])))
        print(json.dumps({'result': result['result'], 'run_id': result['run_id']}))
        return 0
    except Exception:
        print(json.dumps({'result': 'inconclusive', 'reason': 'preserve private receipts and inspect partial state'}))
        return 2


if __name__ == '__main__':
    sys.exit(main())
