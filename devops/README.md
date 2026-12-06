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
| raw_path | Files/raw | Dev `lh_bronze` Files/raw by GUID (abfss) | same as Test |
| max_orphan_pct | 2 | inherits Default | inherits Default |

Each workspace picks its column with the library's **active value set** (Dev workspace: Default, Test workspace: Test,
Prod workspace: Prod). The active set is a workspace setting, so redeploying the library does not reset it.

Test and Prod read the raw files from the Dev lakehouse (one shared landing zone) through an abfss path. The path must
use GUIDs for both the workspace and the lakehouse (`abfss://<workspace-id>@onelake.dfs.fabric.microsoft.com/<lakehouse-id>/Files/raw`).
Mixing a workspace GUID with a lakehouse name (`<workspace-id>/lh_bronze.Lakehouse/...`) fails with HTTP 400. The first Test run hit this.

The silver notebook stops the run (raises an error) when the share of orphan orders is above `max_orphan_pct`.

## Environments: deployment pipeline `dp_meridian`
| Stage | Workspace | vl_meridian active set |
|---|---|---|
| Development | Meridian Retail Medallion | Default (Dev) |
| Test | Meridian Retail Medallion [Test] | Test |
| Production | Meridian Retail Medallion [Production] | Prod |

![Deployment pipeline](../images/11_deployment_pipeline.jpg)

- Promotion is Dev → Test → Prod with Fabric deployment pipelines. Deploying to an empty stage created the
  Test and Production workspaces.
- Deployed items: the 3 lakehouses, 4 notebooks, `pl_meridian_daily`, `vl_meridian`, the semantic model and the report.
  The Activator items are not deployed. Each environment has its own alert rule (see below). The scratch
  `Notebook 1` stays in Dev.
- Auto-binding: in each stage the notebooks' default lakehouse and the pipeline's notebook steps point at that stage's own
  items, with no deployment rules needed. This was checked in Test, for example the `01_bronze_ingest` default lakehouse
  is `lh_bronze` in *Meridian Retail Medallion [Test]*.
- Lakehouses deploy empty (structure only). Data comes from running the pipeline in each stage.
- Configuration fixes go into Dev first and are then promoted. When the Test run failed on `raw_path`, the value was
  corrected in Dev's `vl_meridian` and only that item was redeployed ("Different from source" → Deploy).

## Schedule (Production only)
`pl_meridian_daily` in *Meridian Retail Medallion [Production]* runs **every day at 06:00 (UTC+03:00 Nairobi)**,
so the report has the previous day's data before the working day starts. Dev and Test are run by hand.

![Prod schedule](../images/12_prod_schedule.jpg)

## Failure alert: Fabric Activator (`act_meridian_alerts`, `act_meridian_alerts_prod`)
Two rules are set up the same way, one per environment:

| Rule | Activator item (workspace) | Watches |
|---|---|---|
| Meridian pipeline failed | `act_meridian_alerts` (Dev) | `pl_meridian_daily` in Dev |
| Meridian PROD pipeline failed | `act_meridian_alerts_prod` (Production) | `pl_meridian_daily` in Production |


- Real-Time hub → Fabric events → Job events → Set alert
- Event type: `Microsoft.Fabric.JobEvents.ItemJobFailed`, item `pl_meridian_daily`
- Condition: on each event. Action: email to the workspace owner.

Why Activator and not the pipeline's Office 365 Email step: the email step sends from the signed-in user's
Exchange Online mailbox. That failed with `MailboxNotEnabledForRESTAPI` on an account with no mailbox.
Activator sends the email from Microsoft, so no mailbox is needed, and it catches every failure without
extra "on fail" wiring inside the pipeline.

### Tests (6 Dec 2026)
**Dev**
1. A full run succeeded: Bronze 1m35s, Silver 2m5s, Gold 1m49s, Semantic model 1m35s.
2. Failure test: `max_orphan_pct` was set to 0. Silver failed with
   "[Dev] Data-quality gate failed: 0.44% orphan orders exceeds 0.0%", retried once and failed again, and the pipeline failed.
   Activator received the ItemJobFailed event and the rule fired once (History tab). `max_orphan_pct` was then set back to 2.
   The alert email arrived (sent by Microsoft Fabric, activation time 08:01:01 UTC).

**Test**
3. The first run failed in Bronze with HTTP 400 on `raw_path` (workspace GUID combined with a lakehouse name, see above).
   This was fixed in Dev and redeployed.
4. The second run succeeded: Bronze 2m20s, Silver 4m7s (data-quality check passed), Gold 2m6s, Semantic model 1m36s.

![Test run](../images/13_test_run_succeeded.jpg)

**Production**
5. A first manual run loaded the Production lakehouses before the first scheduled run, and it succeeded:
   Bronze 2m19s, Silver 3m22s, Gold 2m6s, Semantic model 1m35s.
6. Failure test: `max_orphan_pct` was set to 0 in Prod's `vl_meridian`. Silver failed twice (first try and retry,
   2m5s and 2m24s), so the pipeline failed. The ItemJobFailed event reached `act_meridian_alerts_prod`, and the
   rule "Meridian PROD pipeline failed" fired once (activation 09:51:00 UTC) and sent the alert email.
   `max_orphan_pct` was then set back to 2.
7. Re-run after the value was restored: succeeded. Bronze 2m9s, Silver 2m5s (gate passed), Gold 1m52s, Semantic model 1m35s.

![Prod alert fired](../images/14_prod_alert_fired.jpg)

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
