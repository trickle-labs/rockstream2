#!/usr/bin/env python3
"""Create two empty trial containers and leases; their cleanup jobs remain to be armed."""
import argparse
import datetime as dt
import json
import os
import sys
import uuid

from azure_preflight import Inconclusive, field, require, timestamp, validate_config
from azure_trial_account import private_json
from azure_trial_account_observe import observe
from azure_trial_bootstrap import Arm, auth_token, request_json
from watchdog_schedule import pinned_directory
from worker_allotments import _create, _encoded

API = '2025-08-01'
AUTHORIZED_RUN = 'bd5012ff-0690-41e8-87f9-1f531e50437b'
AUTHORIZED_SUBSCRIPTION = 'f8630753-f67d-4346-85ea-086f6f825ba4'


def setup(directory, subscription, arm, *, now=None, verify=observe):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    fd = pinned_directory(directory)
    try:
        config = private_json(fd, 'config.json')
        require(field(config, 'run_id') == AUTHORIZED_RUN and subscription == AUTHORIZED_SUBSCRIPTION,
                'setup exception is not authorized for this scope')
        plan = private_json(fd, 'finalizer-plan.json')
        previous = private_json(fd, 'account-observed.json')
        ids = validate_config(config)
        require(subscription == config['subscription_id']
                and field(previous, 'id').casefold() == ids['account'].casefold()
                and field(previous, 'state') == 'Succeeded', 'account receipt differs')
        require(now() + dt.timedelta(minutes=30) < timestamp(field(plan, 'starts')), 'finalizer window too short')
        observed = verify(directory, subscription, arm, now=now, persist=False)
        require(field(observed, 'result') == 'empty_account_observed'
                and now() + dt.timedelta(minutes=2) < timestamp(field(observed, 'finalizer_valid_until')),
                'fresh finalizer observation unavailable')
        reopened = pinned_directory(directory)
        try:
            before, after = os.fstat(fd), os.fstat(reopened)
            require((before.st_dev, before.st_ino) == (after.st_dev, after.st_ino), 'receipt directory changed')
        finally:
            os.close(reopened)
        require(now() + dt.timedelta(minutes=30) < timestamp(field(plan, 'starts')), 'finalizer window too short')
        run = config['run_id']
        names = (config['container'], 'rockstream-g02-control-' + run.replace('-', '')[:8])
        leases = (str(uuid.uuid4()), str(uuid.uuid4()))
        _create(fd, 'container-setup-attempt.json', _encoded({'run_id': run, 'containers': names, 'leases': leases}))
        for name, lease in zip(names, leases):
            require(now() + dt.timedelta(minutes=2) < timestamp(field(observed, 'finalizer_valid_until')),
                    'finalizer observation expired')
            path = ids['account'] + '/blobServices/default/containers/' + name
            body = {'properties': {'publicAccess': 'None'}}
            result = request_json(arm, 'PUT', path + '?api-version=' + API, body=body, expected=(201,), create=True)
            require(isinstance(field(result, 'id'), str) and result['id'].casefold() == path.casefold()
                    and field(result, 'name') == name
                    and field(result, 'type').casefold() == 'microsoft.storage/storageaccounts/blobservices/containers',
                    'created container differs')
            _create(fd, name + '.created.json', _encoded({'id': path, 'status': 201}))
            require(now() + dt.timedelta(minutes=2) < timestamp(field(observed, 'finalizer_valid_until')),
                    'finalizer observation expired')
            result = request_json(arm, 'POST', path + '/lease?api-version=' + API,
                                  body={'action': 'Acquire', 'leaseDuration': -1, 'proposedLeaseId': lease},
                                  expected=(200,))
            require(field(result, 'leaseId') == lease, 'acquired lease differs')
            _create(fd, name + '.leased.json', _encoded({'id': path, 'leased': True}))
        return {'result': 'containers_leased', 'run_id': run,
                'next': 'arm and verify both Blob cleanup jobs before any data writes'}
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_receipts')
    parser.add_argument('subscription_id')
    args = parser.parse_args()
    try:
        result = setup(args.private_receipts, args.subscription_id, Arm(auth_token(args.subscription_id)))
    except Exception:
        print(json.dumps({'result': 'inconclusive', 'reason': 'preserve private receipts and inspect partial state'}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
