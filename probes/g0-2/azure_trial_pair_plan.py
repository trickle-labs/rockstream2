#!/usr/bin/env python3
"""Freeze this trial's two cleanup plans without making Azure requests."""
import argparse
import datetime as dt
import hashlib
import json
import os
import sys
import uuid

import azure_blob_cutoff_runbook as blob_runbook
import azure_sibling_cleanup_runbook as sibling_runbook
from azure_preflight import field, require, timestamp, validate_config
from azure_schedule_readback import FINALIZER_FIELDS, job_scope, provider_minute, render_finalizer
from azure_trial_account import private_json
from watchdog_schedule import pinned_directory, read_registration, valid_lease
from worker_allotments import _create, _encoded

SUB = 'f8630753-f67d-4346-85ea-086f6f825ba4'
RUN = 'bd5012ff-0690-41e8-87f9-1f531e50437b'
AUTOMATION = (f'/subscriptions/{SUB}/resourceGroups/rockstream-g02-automation-'
              'e65a4794-bda7-4b96-acb1-9565de654581/providers/Microsoft.Automation/'
              'automationAccounts/rsg02blobe65a4794bda7')
PRINCIPAL = 'c99e4c1c-9b42-4198-a537-34fc5992e5dc'


def stamp(value):
    return value.isoformat(timespec='seconds').replace('+00:00', 'Z')


def prepare(registration_dir, bootstrap_dir, sibling_lease, automation_created, *, now=None):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    registration = read_registration(registration_dir, RUN)
    config = registration['config']
    ids = validate_config(config)
    require(registration['version'] == 2 and config['subscription_id'] == SUB and valid_lease(sibling_lease),
            'trial binding differs')
    reg_fd = pinned_directory(registration_dir)
    owner_fd = None
    try:
        owner_fd = pinned_directory(bootstrap_dir)
        info = os.fstat(reg_fd)
        require((info.st_dev, info.st_ino) == (registration['directory_device'], registration['directory_inode']),
                'registration directory changed')
        automation_receipt = private_json(reg_fd, 'blob-automation-creation.json')
        require(field(automation_receipt, 'automation_account_id').casefold() == AUTOMATION.casefold()
                and field(automation_receipt, 'group_created_not_before') == automation_created,
                'Blob Automation creation receipt differs')
        frozen, identity, finalizer = (private_json(owner_fd, name) for name in
                                       ('config.json', 'identity.json', 'finalizer-plan.json'))
        require(frozen == config and field(identity, 'run_id') == RUN
                and field(identity, 'account') == config['account']
                and field(identity, 'group').casefold() == ids['account'].split('/providers/', 1)[0].casefold()
                and isinstance(finalizer, dict) and set(finalizer) == FINALIZER_FIELDS
                and field(identity, 'automation_account_id').casefold() == field(finalizer, 'automation_account_id').casefold()
                and field(identity, 'principal_id') == field(finalizer, 'principal_id')
                and all(field(identity, key) == field(finalizer, key) for key in ('runbook', 'schedule', 'link_id')),
                'frozen finalizer differs')
        final_scope = job_scope(finalizer, SUB)
        require(final_scope[2].casefold() != AUTOMATION.casefold() and finalizer['principal_id'] != PRINCIPAL,
                'cleanup identities must be separate')
        render_finalizer(config, finalizer)
        blob_start, final_start = provider_minute(registration['deadline']), provider_minute(finalizer['starts'])
        created = timestamp(automation_created)
        blob_end = blob_start + dt.timedelta(minutes=10)
        sibling_start = blob_start + dt.timedelta(minutes=35)
        sibling_end = blob_start + dt.timedelta(minutes=45)
        margin = dt.timedelta(minutes=2)
        require(created <= now() and now() + dt.timedelta(minutes=5) < blob_start
                and sibling_end + margin <= final_start
                and sibling_end + margin <= created + dt.timedelta(hours=24), 'insufficient cleanup window')
        short = RUN.replace('-', '')[:16]
        blob = {'automation_account_id': AUTOMATION, 'principal_id': PRINCIPAL,
                'runbook': 'G02Blob' + short, 'schedule': 'G02BlobOnce' + short,
                'link_id': str(uuid.uuid4()), 'expires': stamp(blob_end)}
        sibling = {'automation_account_id': AUTOMATION, 'principal_id': PRINCIPAL,
                   'runbook': 'G02Control' + short, 'schedule': 'G02ControlOnce' + short,
                   'link_id': str(uuid.uuid4()), 'starts': stamp(sibling_start), 'expires': stamp(sibling_end)}
        blob['source_sha256'] = hashlib.sha256(blob_runbook.render(registration, blob['expires']).encode()).hexdigest()
        sibling['source_sha256'] = hashlib.sha256(sibling_runbook.render(
            registration, finalizer, sibling['starts'], sibling['expires'], sibling_lease).encode()).hexdigest()
        plans = {'owner-plan.json': {'blob': blob, 'finalizer': finalizer}, 'sibling-plan.json': sibling}
        _create(reg_fd, 'pair-plan.intent.json', _encoded({'run_id': RUN, 'account_id': ids['account']}))
        for name, value in plans.items():
            _create(reg_fd, name, _encoded(value))
        return {'result': 'cleanup_plans_prepared', 'run_id': RUN, 'blob_starts': stamp(blob_start),
                'sibling_starts': stamp(sibling_start), 'finalizer_starts': stamp(final_start)}
    finally:
        os.close(reg_fd)
        if owner_fd is not None:
            os.close(owner_fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('registration_directory')
    parser.add_argument('bootstrap_directory')
    parser.add_argument('automation_group_created_not_before')
    args = parser.parse_args()
    try:
        result = prepare(args.registration_directory, args.bootstrap_directory,
                         os.environ.get('ROCKSTREAM_G02_SIBLING_LEASE_ID'), args.automation_group_created_not_before)
        print(json.dumps(result, sort_keys=True))
        return 0
    except Exception:
        print(json.dumps({'result': 'inconclusive', 'reason': 'preserve private receipts'}))
        return 2


if __name__ == '__main__':
    sys.exit(main())
