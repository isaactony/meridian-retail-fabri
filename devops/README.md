# Meridian DevOps add-on

## Pipeline: `pl_meridian_daily`
Bronze ingest → Silver clean → Gold star schema → Semantic model, each chained on success.
Every notebook step: 1 retry, 120 s retry interval, 2 h timeout.

- `create_pipeline.py`: creates the pipeline through the Fabric REST API (run it from a Fabric notebook).
- `pl_meridian_daily.json`: the pipeline definition as it is in Fabric.
- The Semantic model step passes `_inlineInstallationEnabled = true`. Fabric turns off `%pip install`
  for notebooks run from a pipeline, and notebook 04 installs semantic-link-labs with `%pip`.

## Variable library: `vl_meridian`
| Variable | Default (Dev) | Test | Prod |
|---|---|---|---|
| environment | Dev | Test | Prod |
| raw_path | Files/raw | shared landing zone (abfss) | shared landing zone (abfss) |
| max_orphan_pct | 2 | inherits Default | inherits Default |

The silver notebook stops the run (raises an error) when the share of orphan orders is above `max_orphan_pct`.

## Failure alert: Fabric Activator (`act_meridian_alerts`)
- Real-Time hub → Fabric events → Job events → Set alert
- Event type: `Microsoft.Fabric.JobEvents.ItemJobFailed`, item `pl_meridian_daily`
- Condition: on each event. Action: email to the workspace owner.

Why Activator and not the pipeline's Office 365 Email step: the email step sends from the signed-in user's
Exchange Online mailbox. That failed with `MailboxNotEnabledForRESTAPI` on an account with no mailbox.
Activator sends the email from Microsoft, so no mailbox is needed, and it catches every failure without
extra "on fail" wiring inside the pipeline.

### Tests (6 Dec 2026, Dev)
1. A full run succeeded: Bronze 1m35s, Silver 2m5s, Gold 1m49s, Semantic model 1m35s.
2. Failure test: `max_orphan_pct` was set to 0. Silver failed with
   "[Dev] Data-quality gate failed: 0.44% orphan orders exceeds 0.0%", retried once and failed again, and the pipeline failed.
   Activator received the ItemJobFailed event and the rule fired once (History tab). `max_orphan_pct` was then set back to 2.
   The alert email arrived (sent by Microsoft Fabric, activation time 08:01:01 UTC).

## Version control by export
The tenant blocks Fabric's built-in Git integration: GitHub is turned off by the admin, and new Azure DevOps
organisations need an Azure subscription. Instead, `export_fabric_items.py` calls the Fabric REST API
`getDefinition` for each item and writes it to `fabric/<name>.<Type>/`, the same layout Git integration uses.

```bash
pip install azure-identity requests
REDACT_NAMES="Your Name" python devops/export_fabric_items.py <workspace-id> fabric
git add fabric && git commit -m "Export Fabric items"
```
Email addresses (for example the Activator alert recipient) and any names listed in `REDACT_NAMES` are replaced
before the files are written, so the repo can be public.
