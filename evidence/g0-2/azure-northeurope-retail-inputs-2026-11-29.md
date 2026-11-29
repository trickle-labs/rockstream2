# G0.2 North Europe retail price inputs

Captured 2026-11-29 UTC from the public [Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices). The captured records use USD consumption retail prices. Both queries exhausted their result sets on the first page. The [raw responses](azure-northeurope-retail-inputs-2026-11-29.tar.gz) preserve the API bodies byte for byte.

```sh
curl -fsS --get https://prices.azure.com/api/retail/prices \
  --data-urlencode "\$filter=armRegionName eq 'northeurope' and productName eq 'General Block Blob v2' and priceType eq 'Consumption'"
curl -fsS --get https://prices.azure.com/api/retail/prices \
  --data-urlencode "\$filter=armRegionName eq 'northeurope' and serviceName eq 'Storage' and contains(meterName, 'Geo') and priceType eq 'Consumption'"
```

- `rockstream-g02-azure-blob-v2-rates.json`, 172 records, SHA-256 `9b38ed50c12552ae47615ab11c59ec26a20d219805c2f946d6418f4dfdb2bf45`.
- `rockstream-g02-azure-geo-rates.json`, six records, SHA-256 `5a35472f59df20bcdaf2ecba73a64ea2a7d1bc5cf82daf08694069fa3763f5a0`.

| Meter | Meter ID | Retail price | Unit |
| --- | --- | ---: | --- |
| Hot GZRS Data Stored, first tier | `a305851e-12bf-471e-99c1-898fa2c65f66` | $0.0426 | GB-month |
| Hot GZRS Write Operations | `af301652-6812-495f-8023-1fe980f67170` | $0.1165 | 10,000 operations |
| Hot ZRS Read Operations (Hot GZRS SKU, non-primary candidate) | `c6a03c08-f5f3-4c03-bb76-54e3e7208b3a` | $0.004 | 10,000 operations |
| GZRS List and Create Container Operations | `5c9c82e3-f01c-4c6a-85bc-9e83d5a4c04c` | $0.1165 | 10,000 operations |
| All Other Operations (Hot GZRS SKU, non-primary candidate) | `24c57c5f-5b22-4a2e-8e31-fc67207abecc` | $0.004 | 10,000 operations |
| Geo-Replication Data Transfer | `e6a69a3c-288b-4171-af54-744b271ea65a` | $0.00 | GB |
| Geo-Replication v2 Data Transfer | `743df7ce-2318-440e-879c-fd0215669eaa` | $0.02 | GB |

Azure lists separate geo-replication transfer charges for GZRS writes. Use the paid transfer meter when producing a conservative forecast until the active meter is verified. The read and all-other candidates have `isPrimaryMeterRegion: false`; verify the applicable billed meters. Confirm how list operations are charged, how bytes are charged during synchronous copies, and whether geo priority replication or any additional feature is active. See the [Blob Storage pricing breakdown](https://azure.microsoft.com/en-us/pricing/details/storage/blobs/).

These observations supply inputs to the predeclared cost model. The campaign budget still needs measured or enforced request and byte ceilings for both candidates and cleanup, transfer and retention accounting, compute and watchdog costs, and a mechanism to preserve actual billing evidence. The price capture used public endpoints and made no storage-account mutation.
