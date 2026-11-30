# Azure trial infrastructure cleanup, 2026-11-30

The owner confirmed that the following task-created resource groups were
deleted and subsequently absent:

- Trial group `rockstream-g02-8b3fbd51-4c63-46dc-8cc9-703b6e7440fe`.
- Trial group `rockstream-g02-bd5012ff-0690-41e8-87f9-1f531e50437b`.
- Automation group `rockstream-g02-automation-757fe07d-1a3f-4a95-9ebe-af21a4e14b65`.
- Automation group `rockstream-g02-automation-e65a4794-bda7-4b96-acb1-9565de654581`.

The owner also confirmed that these four custom role definitions were absent:

- `3054a60f-f903-4756-9bd0-00479e95ac07`
- `26a8d844-db7f-4f26-8468-306618bad248`
- `343df90e-8251-4864-85f7-68d1a28554cc`
- `6bc847f5-5101-41db-a5a5-27d2370a8c60`

This records the owner's observations, not an independent audit. It does not
establish final billed cost. The separate dedicated account used for the
SlateDB smoke test remains in place; its current test objects were removed,
but retained versions or soft-deleted data and their costs were not checked.
