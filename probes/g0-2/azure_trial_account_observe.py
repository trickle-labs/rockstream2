#!/usr/bin/env python3
"""Observe an accepted disposable account without issuing another creation request."""

import argparse
import datetime as dt
import json
import os
import sys

from azure_cleanup_authorization import ARM_ACTIONS, check_assignment
from azure_preflight import (Inconclusive, check_group_identity, empty_group_ids, field, provider_timestamp,
                             require, timestamp, validate_config)
from azure_schedule_readback import FINALIZER_FIELDS, job_scope, provider_minute, render_finalizer, verify_job
from azure_trial_account import private_json
from azure_trial_bootstrap import Arm, auth_token, request_json
from watchdog_schedule import pinned_directory
from worker_allotments import _create, _encoded

API = '2025-08-01'


def observe(directory, subscription, arm, *, now=None, verify_role=check_assignment, verify_finalizer=verify_job,
            persist=True):
    now = now or (lambda: dt.datetime.now(dt.timezone.utc))
    fd = pinned_directory(directory)
    try:
        names = ('config.json', 'identity.json', 'group-creation.json', 'finalizer-plan.json',
                 'account-attempt.json', 'account-response.json', 'account-accepted.json')
        config, identity, created, plan, attempt, response, accepted = (private_json(fd, name) for name in names)
        ids = validate_config(config)
        sub = config['subscription_id']
        require(sub == subscription, 'subscription differs')
        group = empty_group_ids(config)['group']
        require(isinstance(plan, dict) and set(plan) == FINALIZER_FIELDS
                and field(identity, 'run_id') == config['run_id']
                and field(identity, 'group').casefold() == group.casefold()
                and field(identity, 'account') == config['account']
                and field(created, 'status') == 201 and field(created, 'id').casefold() == group.casefold()
                and field(identity, 'principal_id') == field(plan, 'principal_id')
                and field(identity, 'automation_account_id').casefold() == field(plan, 'automation_account_id').casefold()
                and all(field(identity, key) == field(plan, key) for key in ('runbook', 'schedule', 'link_id')),
                'saved scope or finalizer differs')
        require(field(attempt, 'run_id') == config['run_id'] and field(attempt, 'account_id').casefold() == ids['account'].casefold()
                and all(field(row, 'status') == 202 and field(row, 'id').casefold() == ids['account'].casefold()
                        for row in (response, accepted)), 'account creation receipts differ')
        begun = now()
        starts, expires = provider_minute(field(plan, 'starts')), timestamp(field(plan, 'expires'))
        group_created, not_before = timestamp(field(plan, 'group_created')), timestamp(field(plan, 'account_not_before'))
        require(group_created <= not_before <= begun and begun + dt.timedelta(minutes=2) < starts < expires
                <= group_created + dt.timedelta(hours=24) - dt.timedelta(minutes=2)
                and expires + dt.timedelta(minutes=2) <= timestamp(field(identity, 'automation_created_at')) + dt.timedelta(hours=24)
                and not_before < timestamp(field(attempt, 'finalizer_valid_until')) <= starts - dt.timedelta(minutes=2),
                'finalizer or attempt window differs')
        source = render_finalizer(config, plan)
        scope = job_scope(plan, sub)
        verify_finalizer(plan, scope, sub, source, starts)
        role = verify_role(sub, group, group, plan['principal_id'], ARM_ACTIONS)
        require(field(role, 'role_definition_id').casefold() ==
                (f"/subscriptions/{sub}/providers/Microsoft.Authorization/roleDefinitions/" +
                 field(identity, 'role_definition_id')).casefold()
                and field(role, 'assignment_id').casefold() ==
                (group + '/providers/Microsoft.Authorization/roleAssignments/' +
                 field(identity, 'role_assignment_id')).casefold(),
                'finalizer role differs')
        resource = request_json(arm, 'GET', group + '?api-version=2021-04-01')
        check_group_identity(config, resource)
        inventory = request_json(arm, 'GET', group + '/resources?api-version=2021-04-01')
        rows = field(inventory, 'value')
        require(isinstance(rows, list) and len(rows) == 1 and inventory.get('nextLink') is None
                and field(rows[0], 'id').casefold() == ids['account'].casefold()
                and field(rows[0], 'name') == config['account']
                and field(rows[0], 'type').casefold() == 'microsoft.storage/storageaccounts', 'group inventory differs')
        item = request_json(arm, 'GET', ids['account'] + '?api-version=' + API)
        require(field(item, 'id').casefold() == ids['account'].casefold()
                and field(item, 'type').casefold() == 'microsoft.storage/storageaccounts'
                and field(item, 'tags', 'purpose') == 'rockstream-g02'
                and field(item, 'tags', 'run') == config['run_id']
                and field(item, 'properties', 'provisioningState') == 'Succeeded'
                and field(item, 'name') == config['account'] and field(item, 'location') == config['region']
                and field(item, 'kind') == 'StorageV2' and field(item, 'sku', 'name') == 'Standard_ZRS'
                and field(item, 'properties', 'accessTier') == 'Hot'
                and field(item, 'properties', 'allowSharedKeyAccess') is False
                and field(item, 'properties', 'allowBlobPublicAccess') is False
                and field(item, 'properties', 'supportsHttpsTrafficOnly') is True
                and field(item, 'properties', 'minimumTlsVersion') == 'TLS1_2'
                and field(item, 'properties', 'primaryEndpoints', 'blob') == config['primary_blob_endpoint']
                and not_before <= provider_timestamp(field(item, 'properties', 'creationTime')) <= now(),
                'account configuration differs')
        containers = request_json(arm, 'GET', ids['account'] + '/blobServices/default/containers?api-version=' + API + '&%24include=deleted')
        require(field(containers, 'value') == [] and containers.get('nextLink') is None, 'container inventory is not empty')
        observed = now()
        valid_until = min(starts - dt.timedelta(minutes=2), begun + dt.timedelta(seconds=config['max_snapshot_age_seconds']))
        require(begun <= observed < valid_until, 'account observation expired')
        record = {'id': ids['account'], 'state': 'Succeeded', 'created_at': item['properties']['creationTime'],
                  'observed_at': observed.isoformat().replace('+00:00', 'Z')}
        if persist:
            _create(fd, 'account-observed.json', _encoded(record))
        return {'result': 'empty_account_observed', 'run_id': config['run_id'], 'account_id': ids['account'],
                'finalizer_valid_until': valid_until.isoformat().replace('+00:00', 'Z')}
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('private_receipts')
    parser.add_argument('subscription_id')
    args = parser.parse_args()
    try:
        result = observe(args.private_receipts, args.subscription_id, Arm(auth_token(args.subscription_id)))
    except Inconclusive as error:
        print(json.dumps({'result': 'inconclusive', 'reason': str(error)}))
        return 2
    except Exception:
        print(json.dumps({'result': 'inconclusive', 'reason': 'account observation stopped; preserve private receipts'}))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
