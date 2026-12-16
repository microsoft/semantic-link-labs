# PV2Fab preview: install and launch

PV2Fab reads Microsoft Purview and helps you plan, review, and run a migration to Microsoft Fabric. It does not change Purview. Fabric migration changes are applied only after you approve and run them.

## 1. Install in Fabric

Open a **Python (PySpark)** notebook in your Fabric workspace. Run this in the first code cell:

```python
%pip install -q --pre --extra-index-url https://srulyt.github.io/semantic-link-labs/simple semantic-link-labs
```

This command is for the preview. If you have the preview starter notebook, its install cell already uses it.

## 2. Open PV2Fab

Run this in the next cell, replacing `contoso-purview` with your Purview account name:

```python
from sempy_labs.migration import purview_to_fabric

purview_to_fabric(purview_account="contoso-purview")
```

PV2Fab can use the attached lakehouse to store migration state. If none is attached, select an existing lakehouse you can write to or click **Create PV2FabMigration** to prepare one in the notebook workspace. For an existing migration, select its original state lakehouse; anyone with read access to that lakehouse can read the entire migration state.

## 3. Connect and review

Choose a Purview sign-in method and click **Connect**. Use an identity that can read the Purview account. If Microsoft sign-in is blocked by your organization, use a service principal stored in Azure Key Vault. Enter the secret **names**, never their values.

Review the connection checks, then discover your Purview inventory and review the plan. Approve only the changes you want to run.
