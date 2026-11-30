# G0.2 Norway East retail price inputs

Captured on 2026-11-30 UTC for the planned Azure StorageV2 Hot ZRS disposable
trial in Norway East. The USD consumption retail response contains 169 records
and has no continuation link. The [compressed raw response](azure-norwayeast-retail-inputs-2026-11-30.json.gz)
preserves the original JSON bytes. [Azure Retail Prices API](https://learn.microsoft.com/en-us/rest/api/cost-management/retail-prices/azure-retail-prices)

```sh
curl -fsS --max-time 60 --get https://prices.azure.com/api/retail/prices \
  --data-urlencode "\$filter=armRegionName eq 'norwayeast' and productName eq 'General Block Blob v2' and priceType eq 'Consumption'"
gzip -dc azure-norwayeast-retail-inputs-2026-11-30.json.gz | shasum -a 256
```

Uncompressed SHA-256 is
`3845306b88c68dc9362299765303c147eb04acaa6e210712856543d2094603b4`.
Compressed SHA-256 is
`546d2aa80d11aba4ff6275d28bf18e109f42b5cc955430f40db023940c76b031`.

| Hot ZRS meter | Meter ID | USD | Unit |
| --- | --- | ---: | --- |
| Hot ZRS Data Stored, first tier | `6323de1a-12de-4972-8973-92c242d1b2b3` | 0.0264 | GB-month |
| Hot ZRS Write Operations | `020a1002-0b76-498d-bac9-c3ae0329ee44` | 0.0743 | 10,000 operations |
| ZRS List and Create Container Operations | `020a1002-0b76-498d-bac9-c3ae0329ee44` | 0.0743 | 10,000 operations |
| Hot ZRS Read Operations | `3d13a688-d846-43bd-94c2-9b96618d6b92` | 0.00473 | 10,000 operations |
| All Other Operations | `0ec5accb-d211-45e3-a36a-d10743a34891` | 0.00473 | 10,000 operations |

The listed write and list/create rows share a meter ID. The list/create and
all-other rows have `isPrimaryMeterRegion: false`. Preserve the operation
classes separately in the forecast and use the account's posted meter
identities when comparing charges. [Azure Blob Storage pricing](https://azure.microsoft.com/en-us/pricing/details/storage/blobs/)

To estimate the Blob portion before the run, multiply the frozen write and
list/create attempt ceilings by `0.0743 / 10000` USD and the read and
all-other ceilings by `0.00473 / 10000` USD. Apply the applicable rate to
cleanup operations too. For synchronous copy, budget for destination writes
and potential source reads and transfer. Budget retained storage using the
first-tier rate and account separately for compute, network and watchdog
charges. These figures identify forecast inputs. They do not establish the
trial's billing currency, provider meter mapping, posted usage or a storage
layout verdict.
