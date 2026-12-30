import sempy_labs.deployment_pipeline._items as dp
import sempy_labs.ml_model._functions as ml


def test_deployment_pipeline_role_assignments_principal_type(monkeypatch):
    assignment = {"role": "Admin", "principal": {"id": "1", "type": "User"}}
    monkeypatch.setattr(dp, "resolve_deployment_pipeline_id", lambda **kw: "p")
    monkeypatch.setattr(dp, "_base_api", lambda **kw: [{"value": [assignment]}])

    df = dp.list_deployment_pipeline_role_assignments("My Pipeline")

    assert df.to_dict("records") == [
        {"Role": "Admin", "Principal Id": "1", "Principal Type": "User"}
    ]


def test_ml_model_endpoint_versions_signature_type(monkeypatch):
    version = {
        "versionName": "1",
        "status": "Activated",
        "scaleRule": "AlwaysOn",
        "inputSignature": [{"name": "x", "type": "double", "required": True}],
        "outputSignature": [{"name": "y", "type": "double", "required": True}],
    }
    monkeypatch.setattr(ml, "resolve_workspace_id", lambda w: "w")
    monkeypatch.setattr(ml, "resolve_item_id", lambda **kw: "m")
    monkeypatch.setattr(ml, "_base_api", lambda **kw: [{"value": [version]}])

    df = ml.list_ml_model_endpoint_versions("My Model")

    assert df[["Name", "Signature Type"]].values.tolist() == [
        ["x", "Input"],
        ["y", "Output"],
    ]
