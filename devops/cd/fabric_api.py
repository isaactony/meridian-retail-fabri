"""Thin wrapper around the Fabric REST API, used by the deployer and the exporter.

It takes any client with requests-style get/post methods. Inside Fabric that is
sempy's FabricRestClient, which signs every call as the person or schedule running
the notebook, so no secret or service principal is needed. Tests pass a fake client.
"""
import base64
import time

# Item types the pipeline deploys from Git. Lakehouses, the semantic model, the report
# and Activator are promoted by the deployment pipeline only, because their Git
# definitions carry environment-specific connections and recipients.
DEPLOYABLE_TYPES = {"Notebook", "DataPipeline", "VariableLibrary"}

# Items that never deploy: the scratch notebook and the CD tooling itself.
SKIP_NAMES = {"Notebook 1", "nb_cd_deploy", "nb_git_export", "pl_cd_deploy"}


def encode_parts(parts):
    """{path: bytes} -> Fabric definition parts (without .platform)."""
    return [{"path": p, "payload": base64.b64encode(data).decode(), "payloadType": "InlineBase64"}
            for p, data in sorted(parts.items()) if p != ".platform"]


def decode_parts(definition):
    return {p["path"]: base64.b64decode(p["payload"]) for p in definition["parts"]}


class FabricApi:
    def __init__(self, client, poll_seconds=3):
        self.c = client
        self.poll = poll_seconds

    # -- plumbing -------------------------------------------------------------
    def _check(self, r):
        if r.status_code >= 400:
            raise RuntimeError(f"{r.status_code} {r.text[:800]}")
        return r

    def _wait(self, r, want_result=False):
        """Follow a long-running operation (HTTP 202 + Location) until it finishes."""
        self._check(r)
        if r.status_code != 202:
            return r.json() if r.content else {}
        loc = r.headers["Location"]
        while True:
            time.sleep(int(r.headers.get("Retry-After", self.poll)))
            r = self._check(self.c.get(loc))
            status = r.json().get("status")
            if status in ("Succeeded", "Failed", "Cancelled"):
                break
        if status != "Succeeded":
            raise RuntimeError(f"operation {status}: {r.text[:800]}")
        if want_result:
            return self._check(self.c.get(loc.rstrip("/") + "/result")).json()
        return r.json()

    # -- items ----------------------------------------------------------------
    def list_items(self, ws):
        items, url = [], f"v1/workspaces/{ws}/items"
        while url:
            body = self._check(self.c.get(url)).json()
            items += body["value"]
            token = body.get("continuationToken")
            url = f"v1/workspaces/{ws}/items?continuationToken={token}" if token else None
        return items

    def get_definition(self, ws, item_id):
        r = self.c.post(f"v1/workspaces/{ws}/items/{item_id}/getDefinition")
        return decode_parts(self._wait(r, want_result=True)["definition"])

    @staticmethod
    def _definition(item_type, parts):
        d = {"parts": encode_parts(parts)}
        if item_type == "Notebook" and "notebook-content.py" in parts:
            d["format"] = "fabricGitSource"
        return d

    def update_definition(self, ws, item_id, item_type, parts):
        r = self.c.post(f"v1/workspaces/{ws}/items/{item_id}/updateDefinition",
                        json={"definition": self._definition(item_type, parts)})
        self._wait(r)

    def create_item(self, ws, name, item_type, parts, description=""):
        r = self.c.post(f"v1/workspaces/{ws}/items",
                        json={"displayName": name, "type": item_type, "description": description,
                              "definition": self._definition(item_type, parts)})
        return self._wait(r, want_result=False)

    # -- deployment pipelines ---------------------------------------------------
    def find_deployment_pipeline(self, name):
        pipelines = self._check(self.c.get("v1/deploymentPipelines")).json()["value"]
        return next(p for p in pipelines if p["displayName"] == name)

    def stages(self, pipeline_id):
        stages = self._check(self.c.get(f"v1/deploymentPipelines/{pipeline_id}/stages")).json()["value"]
        return sorted(stages, key=lambda s: s["order"])

    def stage_items(self, pipeline_id, stage_id):
        return self._check(self.c.get(
            f"v1/deploymentPipelines/{pipeline_id}/stages/{stage_id}/items")).json()["value"]

    def deploy_stage(self, pipeline_id, source_stage_id, target_stage_id, items, note):
        body = {"sourceStageId": source_stage_id, "targetStageId": target_stage_id, "note": note[:1024],
                "items": [{"sourceItemId": i["itemId"], "itemType": i["itemType"]} for i in items]}
        r = self.c.post(f"v1/deploymentPipelines/{pipeline_id}/deploy", json=body)
        return self._wait(r)
