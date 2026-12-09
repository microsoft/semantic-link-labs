"""Tests for the Semantic Explorer backend (metadata payload and saving).

TOM / pythonnet are unavailable offline, so the tests use small stand-ins for
the TOM objects and for the ``System`` / ``Microsoft.AnalysisServices.Tabular``
modules the explorer imports.
"""

import json
import sys
import types

import pytest

from sempy_labs.semantic_model import _explorer as sx


# ---------------------------------------------------------------------------
# Minimal pythonnet / TOM stand-ins
# ---------------------------------------------------------------------------
class _EnumBase:
    @staticmethod
    def GetNames(enum_type):
        return list(enum_type.names)

    @staticmethod
    def Parse(enum_type, value, ignore_case=False):
        for name in enum_type.names:
            if name == value or (ignore_case and name.lower() == str(value).lower()):
                return _Enum(enum_type, name)
        raise ValueError(value)


class _EnumType:
    IsEnum = True

    def __init__(self, name, names):
        self.Name = name
        self.FullName = f"TOM.{name}"
        self.names = names


class _Enum(_EnumBase):
    def __init__(self, enum_type, name):
        self.enum_type = enum_type
        self.name = name

    def GetType(self):
        return self.enum_type

    def __str__(self):
        return self.name


class _ScalarType:
    IsEnum = False

    def __init__(self, full_name):
        self.FullName = full_name


class _PropInfo:
    CanWrite = True

    def __init__(self, prop_type):
        self.PropertyType = prop_type


class _Type:
    def __init__(self, obj):
        self.obj = obj

    def GetProperty(self, name):
        if not hasattr(self.obj, name):
            return None
        current = getattr(self.obj, name)
        if isinstance(current, _Enum):
            return _PropInfo(current.enum_type)
        if isinstance(current, bool):
            return _PropInfo(_ScalarType("System.Boolean"))
        if isinstance(current, int):
            return _PropInfo(_ScalarType("System.Int32"))
        return _PropInfo(_ScalarType("System.String"))


class _Coll(list):
    @property
    def Count(self):
        return len(self)

    def ContainsName(self, name):
        return any(getattr(item, "Name", None) == name for item in self)

    def __getitem__(self, key):
        if isinstance(key, tuple):  # ObjectTranslations[obj, property]
            obj, prop = key
            return next(
                (t for t in self if t.Object is obj and t.Property == prop), None
            )
        if isinstance(key, str):
            for item in self:
                if getattr(item, "Name", None) == key:
                    return item
            raise KeyError(key)
        return super().__getitem__(key)

    def Add(self, item):
        self.append(item)

    def Remove(self, item):
        self.remove(item)

    def Clear(self):
        del self[:]


class _Obj:
    def __init__(self, object_type, **props):
        self.ObjectType = object_type
        self.Annotations = _Coll()
        self.ExtendedProperties = _Coll()
        for key, value in props.items():
            setattr(self, key, value)

    def GetType(self):
        return _Type(self)


class _FakeRelationship(_Obj):
    """SingleColumnRelationship: the tables follow the columns."""

    def __init__(self):
        super().__init__("Relationship", FromColumn=None, ToColumn=None)

    @property
    def FromTable(self):
        return self.FromColumn.Table

    @property
    def ToTable(self):
        return self.ToColumn.Table


class _FakeTablePermission:
    def __init__(self):
        self.Table = None
        self.FilterExpression = None
        self.MetadataPermission = "Default"
        self.ColumnPermissions = _Coll()

    @property
    def Name(self):
        return self.Table.Name


class _PerspectiveMember:
    """PerspectiveColumn / PerspectiveMeasure / PerspectiveHierarchy."""

    def __init__(self, ref_attr):
        self.ref_attr = ref_attr

    @property
    def Name(self):
        return getattr(self, self.ref_attr).Name


class _PerspectiveTable:
    def __init__(self, table=None, include_all=False):
        self.Table = table
        self.IncludeAll = include_all
        self.PerspectiveColumns = _Coll()
        self.PerspectiveMeasures = _Coll()
        self.PerspectiveHierarchies = _Coll()

    @property
    def Name(self):
        return self.Table.Name


class _FakePartition(_Obj):
    """A Partition whose SourceType follows its Source, as in TOM."""

    def __init__(self):
        super().__init__("Partition", Source=None)

    @property
    def SourceType(self):
        return getattr(self.Source, "kind", "M")


DATA_TYPE = _EnumType("DataType", ["String", "Int64", "Double", "DateTime"])
AGGREGATE = _EnumType("AggregateFunction", ["Default", "None", "Sum", "Count"])
COLUMN_TYPE = _EnumType("ColumnType", ["Data", "Calculated", "CalculatedTableColumn"])
MODE = _EnumType("ModeType", ["Import", "DirectQuery", "DirectLake"])
SOURCE_TYPE = _EnumType("PartitionSourceType", ["M", "Calculated", "Entity"])


def _column(table, name, column_type="Data", data_type="String", **props):
    defaults = {
        "IsHidden": False,
        "Description": "",
        "FormatString": "",
        "SortByColumn": None,
        "SummarizeBy": _Enum(AGGREGATE, "Default"),
    }
    column = _Obj(
        "Column",
        Name=name,
        Table=table,
        Type=_Enum(COLUMN_TYPE, column_type),
        DataType=_Enum(DATA_TYPE, data_type),
        **{**defaults, **props},
    )
    table.Columns.Add(column)
    return column


def _measure(table, name, expression, **props):
    defaults = {
        "IsHidden": False,
        "Description": "",
        "FormatStringDefinition": None,
        "DetailRowsDefinition": None,
        "KPI": None,
    }
    measure = _Obj(
        "Measure",
        Name=name,
        Table=table,
        Expression=expression,
        **{**defaults, **props},
    )
    table.Measures.Add(measure)
    return measure


def _table(model, name):
    table = _Obj(
        "Table",
        Name=name,
        IsHidden=False,
        Description="",
        CalculationGroup=None,
        Columns=_Coll(),
        Measures=_Coll(),
        Hierarchies=_Coll(),
        Partitions=_Coll(),
    )
    model.Tables.Add(table)
    return table


def _partition(table, name, source_type, expression):
    partition = _Obj(
        "Partition",
        Name=name,
        Table=table,
        Mode=_Enum(MODE, "Import"),
        SourceType=_Enum(SOURCE_TYPE, source_type),
        Source=types.SimpleNamespace(Expression=expression),
    )
    table.Partitions.Add(partition)
    return partition


def _build_model():
    model = _Obj(
        "Model",
        Name="Model",
        Description="",
        Tables=_Coll(),
        Relationships=_Coll(),
        Expressions=_Coll(),
        Functions=_Coll(),
        Perspectives=_Coll(),
        Roles=_Coll(),
        Cultures=_Coll(),
        Database=_Obj("Database", CompatibilityLevel=1604, Name="Sales Model"),
    )

    sales = _table(model, "Sales")
    _column(sales, "Amount", data_type="Double")
    _column(sales, "Region", IsHidden=True)
    _column(sales, "Double Amount", column_type="Calculated", Expression="[Amount] * 2")
    total = _measure(sales, "Total", "SUM(Sales[Amount])")
    _measure(sales, "Broken", "[Missing]", State="SemanticError", ErrorMessage="bad")
    _partition(sales, "Sales", "M", "let Source = 1 in Source")

    dates = _table(model, "Dates")
    _column(dates, "Date", column_type="CalculatedTableColumn", data_type="DateTime")
    _partition(dates, "Dates", "Calculated", "CALENDARAUTO()")

    perspective = _Obj("Perspective", Name="Exec", PerspectiveTables=_Coll())
    perspective.PerspectiveTables.Add(
        types.SimpleNamespace(
            Table=sales,
            PerspectiveColumns=[],
            PerspectiveMeasures=[types.SimpleNamespace(Measure=total)],
            PerspectiveHierarchies=[],
        )
    )
    model.Perspectives.Add(perspective)

    culture = _Obj(
        "Culture",
        Name="fr-FR",
        ObjectTranslations=_Coll(
            [types.SimpleNamespace(Object=total, Property="Caption", Value="Total FR")]
        ),
    )
    model.Cultures.Add(culture)
    return model


_real_shortcut_details = sx._onelake_shortcut_details


@pytest.fixture(autouse=True)
def _apis_from_the_fake_lake(monkeypatch):
    """The Fabric shortcut and table APIs answer from the fake lakehouse in
    use (no shortcuts, tables unavailable otherwise): no test calls Fabric."""

    def details(ws, item):
        shortcuts = getattr(sx._onelake_request, "shortcuts", [])
        if isinstance(shortcuts, dict):
            return dict(shortcuts)
        empty = {
            "type": "",
            "workspace_id": "",
            "item_id": "",
            "path": "",
            "location": "",
        }
        return {p: dict(empty) for p in shortcuts}

    def tables(ws, lh):
        listed = getattr(sx._onelake_request, "tables", None)
        if listed is None:
            raise RuntimeError("The lakehouse tables can't be listed.")
        return list(listed)

    monkeypatch.setattr(sx, "_onelake_shortcut_details", details)
    monkeypatch.setattr(sx, "_lakehouse_tables", tables)


@pytest.fixture
def fake_clr(monkeypatch):
    """Installs stand-ins for the ``System`` and TOM modules."""

    system = types.ModuleType("System")
    system.Enum = _EnumBase
    system.DateTime = type("DateTime", (), {})
    system.Nullable = types.SimpleNamespace(GetUnderlyingType=lambda t: None)
    tom = types.ModuleType("Microsoft.AnalysisServices.Tabular")
    tom.Annotation = lambda: _Obj("Annotation")
    tom.Function = lambda: _Obj("Function", Expression="")
    tom.SingleColumnRelationship = _FakeRelationship
    tom.RelationshipEndCardinality = _EnumType(
        "RelationshipEndCardinality", ["None", "One", "Many"]
    )
    tom.CrossFilteringBehavior = _EnumType(
        "CrossFilteringBehavior", ["OneDirection", "BothDirections", "Automatic"]
    )
    tom.MetadataPermission = _EnumType(
        "MetadataPermission", ["Default", "None", "Read"]
    )
    tom.TablePermission = _FakeTablePermission
    tom.ColumnPermission = lambda: types.SimpleNamespace(
        Column=None, MetadataPermission=None
    )
    tom.TranslatedProperty = types.SimpleNamespace(
        Caption="Caption", Description="Description", DisplayFolder="DisplayFolder"
    )
    tom.PerspectiveTable = _PerspectiveTable
    tom.Table = lambda: _Obj(
        "Table",
        Columns=_Coll(),
        Measures=_Coll(),
        Hierarchies=_Coll(),
        Partitions=_Coll(),
        CalculationGroup=None,
        Description="",
        IsHidden=False,
    )
    tom.Partition = _FakePartition
    tom.CalculatedPartitionSource = lambda: types.SimpleNamespace(
        Expression="", kind="Calculated"
    )
    tom.CalculatedTableColumn = lambda: _Obj(
        "Column", Type="CalculatedTableColumn", SortByColumn=None, IsHidden=False
    )
    tom.JsonExtendedProperty = lambda: types.SimpleNamespace(Name="", Value="")
    tom.RelatedColumnDetails = lambda: types.SimpleNamespace(GroupByColumns=_Coll())
    tom.GroupByColumn = lambda: types.SimpleNamespace(GroupingColumn=None)
    tom.ModeType = types.SimpleNamespace(Import="Import")
    tom.DataType = types.SimpleNamespace(
        String=_Enum(DATA_TYPE, "String"), Int64=_Enum(DATA_TYPE, "Int64")
    )
    tom.PerspectiveColumn = lambda: _PerspectiveMember("Column")
    tom.PerspectiveMeasure = lambda: _PerspectiveMember("Measure")
    tom.PerspectiveHierarchy = lambda: _PerspectiveMember("Hierarchy")
    microsoft = types.ModuleType("Microsoft")
    analysis_services = types.ModuleType("Microsoft.AnalysisServices")
    microsoft.AnalysisServices = analysis_services
    analysis_services.Tabular = tom
    monkeypatch.setitem(sys.modules, "System", system)
    monkeypatch.setitem(sys.modules, "Microsoft", microsoft)
    monkeypatch.setitem(sys.modules, "Microsoft.AnalysisServices", analysis_services)
    monkeypatch.setitem(sys.modules, "Microsoft.AnalysisServices.Tabular", tom)
    return tom


def _find(nodes, name):
    return next(n for n in nodes if n["name"] == name)


# ---------------------------------------------------------------------------
# Payload
# ---------------------------------------------------------------------------
def test_payload_sends_property_metadata_once_and_only_non_empty_values(fake_clr):
    payload = sx._model_payload(types.SimpleNamespace(model=_build_model()))

    column_specs = {spec[0]: spec for spec in payload["specs"]["column"]}
    assert column_specs["DataType"] == [
        "DataType",
        "Data type",
        "General",
        True,
        "enum",
        "DataType",
    ]
    assert column_specs["IsHidden"][4] == "bool"
    assert payload["enums"]["DataType"] == ["String", "Int64", "Double", "DateTime"]

    sales = _find(payload["tables"], "Sales")
    amount = _find(sales["columns"], "Amount")
    assert amount["v"] == {
        "Name": "Amount",
        "Type": "Data",
        "DataType": "Double",
        "SummarizeBy": "Default",
    }
    assert "hidden" not in amount and "annotations" not in amount
    assert _find(sales["columns"], "Region")["hidden"] is True
    # A regular table has no calculation group, so Precedence is not editable.
    assert "CalculationGroup.Precedence" in sales["x"]


def test_payload_maps_translations_perspectives_errors_and_expressions(fake_clr):
    payload = sx._model_payload(types.SimpleNamespace(model=_build_model()))

    sales = _find(payload["tables"], "Sales")
    total = _find(sales["measures"], "Total")
    assert total["translations"] == {"fr-FR": {"caption": "Total FR"}}
    assert total["perspectives"] == ["Exec"]
    assert "perspectives" not in _find(sales["measures"], "Broken")
    assert [(e["name"], e["state"], e["message"]) for e in payload["errors"]] == [
        ("Broken", "SemanticError", "bad")
    ]
    assert payload["errors"][0]["key"] == sx._explorer_key(
        "measure", "Sales", name="Broken"
    )

    # Only non-empty expressions are sent.
    assert total["e"] == {"Expression": "SUM(Sales[Amount])"}
    calc_column = _find(sales["columns"], "Double Amount")
    assert calc_column["e"] == {"Expression": "[Amount] * 2"}
    assert _find(sales["partitions"], "Sales")["e"] == {
        "Expression": "let Source = 1 in Source"
    }

    # The calculated table's DAX lives on (and is edited through) its partition.
    dates = _find(payload["tables"], "Dates")
    assert dates["calc_partition"] == "Dates"
    assert _find(dates["partitions"], "Dates")["e"] == {"Expression": "CALENDARAUTO()"}


def test_checking_errors_again_reads_the_current_error_states(fake_clr):
    model = _build_model()
    payload = sx._model_payload(types.SimpleNamespace(model=model))
    assert sx._model_errors(model) == payload["errors"]

    sales = model.Tables["Sales"]
    sales.Measures["Broken"].State = "Ready"
    sales.Measures["Broken"].ErrorMessage = ""
    sales.Partitions["Sales"].State = "DataSourceError"

    assert [(e["type"], e["name"], e["state"]) for e in sx._model_errors(model)] == [
        ("partition", "Sales", "DataSourceError")
    ]


# ---------------------------------------------------------------------------
# Saving
# ---------------------------------------------------------------------------
def _tom(model):
    model.UndoLocalChanges = lambda: setattr(model, "undone", True)
    return types.SimpleNamespace(model=model, _readonly=False)


def test_apply_changes_resolves_targets_before_renaming(fake_clr):
    model = _build_model()
    tom = _tom(model)
    edits = [
        {
            "target": {"type": "table", "name": "Sales"},
            "property": "Name",
            "value": "Revenue",
        },
        {
            "target": {"type": "column", "table": "Sales", "name": "Amount"},
            "property": "FormatString",
            "value": "#,0",
        },
        {
            "target": {"type": "column", "table": "Sales", "name": "Amount"},
            "property": "DataType",
            "value": "int64",
        },
        {
            "target": {"type": "measure", "table": "Sales", "name": "Total"},
            "property": "Annotations",
            "value": '{"Owner": "Finance"}',
        },
    ]

    assert sx._apply_changes(tom, [], edits, []) == 4

    revenue = model.Tables["Revenue"]
    amount = revenue.Columns["Amount"]
    assert amount.FormatString == "#,0"
    assert str(amount.DataType) == "Int64"
    annotation = revenue.Measures["Total"].Annotations[0]
    assert (annotation.Name, annotation.Value) == ("Owner", "Finance")


def test_apply_changes_discards_the_batch_when_an_edit_fails(fake_clr):
    model = _build_model()
    tom = _tom(model)
    edits = [
        {
            "target": {"type": "table", "name": "Sales"},
            "property": "Name",
            "value": "Revenue",
        },
        {
            "target": {"type": "measure", "table": "Sales", "name": "Nope"},
            "property": "Name",
            "value": "x",
        },
    ]

    with pytest.raises(ValueError, match="'Sales'\\[Nope\\] was not found"):
        sx._apply_changes(tom, [], edits, [])

    assert model.undone is True
    # Closing a read-write connection would save; it must not.
    assert tom._readonly is True
    assert model.Tables.ContainsName("Sales")


def test_apply_changes_applies_duplicates_before_deletes(fake_clr):
    model = _build_model()
    total = model.Tables["Sales"].Measures["Total"]
    total.Clone = lambda: _Obj("Measure", Name=total.Name, Table=total.Table)
    ops = [
        {
            "op": "delete",
            "target": {"type": "measure", "table": "Sales", "name": "Total"},
        },
        {
            "op": "duplicate",
            "target": {"type": "measure", "table": "Sales", "name": "Total"},
        },
    ]

    sx._apply_changes(_tom(model), [], [], ops)

    names = [m.Name for m in model.Tables["Sales"].Measures]
    assert names == ["Broken", "Total copy"]


def _direct_lake_table(model):
    table = _table(model, "Customers")
    _column(table, "Name", SourceColumn="name")
    _column(table, "Old", SourceColumn="old_col")
    expression = _Obj("Expression", Name="DatabaseQuery", Kind="M", Expression="")
    model.Expressions.Add(expression)
    table.Partitions.Add(
        _Obj(
            "Partition",
            Name="Customers",
            Table=table,
            Mode=_Enum(MODE, "DirectLake"),
            SourceType=_Enum(SOURCE_TYPE, "Entity"),
            Source=types.SimpleNamespace(
                EntityName="customers", SchemaName="sales", ExpressionSource=expression
            ),
        )
    )
    return table


def test_direct_lake_columns_sync_and_table_converts_to_import(fake_clr):
    fake_clr.DataColumn = lambda: _Obj(
        "Column", DataType=_Enum(DATA_TYPE, "String"), SortByColumn=None
    )
    fake_clr.MPartitionSource = lambda: types.SimpleNamespace(Expression="", kind="M")
    model = _build_model()
    table = _direct_lake_table(model)
    payload = sx._model_payload(types.SimpleNamespace(model=model))
    partition = _find(_find(payload["tables"], "Customers")["partitions"], "Customers")
    assert partition["expression_source"] == "DatabaseQuery"

    tom = _tom(model)
    tom.get_direct_lake_sources = lambda: [
        {
            "expressionName": "DatabaseQuery",
            "itemType": "Lakehouse",
            "workspaceId": "ws1",
            "itemId": "lh1",
        }
    ]
    target = {"type": "table", "name": "Customers"}
    add = [{"name": "age", "dataType": "int"}, {"name": "pic", "dataType": "binary"}]
    ops = [
        {"op": "sync_columns", "target": target, "add": add, "remove": ["Old"]},
        {"op": "convert_to_import", "target": target},
    ]

    sx._apply_changes(tom, [], [], ops)

    # Binary columns are skipped: Direct Lake does not support them.
    assert [c.Name for c in table.Columns] == ["Name", "age"]
    age = table.Columns["age"]
    assert (age.SourceColumn, str(age.DataType)) == ("age", "Int64")
    [imported] = table.Partitions
    assert (imported.Name, imported.Mode, str(imported.SourceType)) == (
        "Customers",
        "Import",
        "M",
    )
    assert 'Workspace{[lakehouseId="lh1"]}' in imported.Source.Expression
    assert 'Name="customers", ItemKind="Table", Schema="sales"' in (
        imported.Source.Expression
    )


@pytest.mark.parametrize(
    "source, shared, expected",
    [
        (
            {"itemType": "Lakehouse", "workspaceId": "ws1", "itemId": "lh1"},
            'let\n\tdatabase = Sql.Database("srv.fabric.microsoft.com", "ep1")\nin\n\tdatabase',
            'Sql.Database("srv.fabric.microsoft.com","ep1"),\n'
            '    Data = Source{[Schema="dbo",Item="a""b"]}[Data]',
        ),
        (
            {"itemType": "Warehouse", "workspaceId": "ws1", "itemId": "wh1"},
            "",
            'Warehouse = Workspace{[warehouseId="wh1"]}[Data],\n'
            '    Table = Warehouse{[Schema="dbo", Item="a""b"]}[Data]',
        ),
    ],
)
def test_import_partition_expression_follows_the_direct_lake_source(
    source, shared, expected
):
    assert expected in sx._import_partition_expression(source, shared, "", 'a"b')


def test_new_data_column_hierarchy_and_m_partition(fake_clr):
    fake_clr.DataColumn = lambda: _Obj("Column", DataType=None, SortByColumn=None)
    fake_clr.Hierarchy = lambda: _Obj("Hierarchy", Levels=_Coll())
    fake_clr.Level = lambda: _Obj("Level")
    fake_clr.MPartitionSource = lambda: types.SimpleNamespace(Expression="", kind="M")
    model = _build_model()
    creates = [
        {"type": "column", "kind": "data", "name": "Code", "table": "Sales"},
        {"type": "hierarchy", "name": "Geo", "table": "Sales"},
        {"type": "partition", "name": "Extra", "table": "Sales"},
    ]

    sx._apply_changes(_tom(model), creates, [], [])

    sales = model.Tables["Sales"]
    code = sales.Columns["Code"]
    assert (code.ObjectType, code.SourceColumn) == ("Column", "Code")
    [level] = sales.Hierarchies["Geo"].Levels
    # A hierarchy needs a level: it starts with the table's first column.
    assert (level.Name, level.Ordinal, level.Column) == ("Amount", 0, sales.Columns[0])
    extra = sales.Partitions["Extra"]
    assert extra.Mode == "Import"
    assert "#table({}, {})" in extra.Source.Expression


def test_perspective_membership_is_idempotent_and_expands_include_all(fake_clr):
    model = _build_model()
    sales = model.Tables["Sales"]
    total = sales.Measures["Total"]
    model.Perspectives.Clear()
    exec_ = _Obj("Perspective", Name="Exec", PerspectiveTables=_Coll())
    exec_.PerspectiveTables.Add(_PerspectiveTable(sales, include_all=True))
    ops = _Obj("Perspective", Name="Ops", PerspectiveTables=_Coll())
    model.Perspectives.extend([exec_, ops])
    tom = types.SimpleNamespace(model=model)

    for _ in range(2):
        sx._apply_edit(tom, total, "Perspectives", '["Exec", "Ops"]')
    assert exec_.PerspectiveTables["Sales"].IncludeAll is True
    assert [m.Name for m in ops.PerspectiveTables["Sales"].PerspectiveMeasures] == [
        "Total"
    ]

    sx._apply_edit(tom, total, "Perspectives", '["Ops"]')
    exec_sales = exec_.PerspectiveTables["Sales"]
    assert exec_sales.IncludeAll is False
    assert [m.Name for m in exec_sales.PerspectiveMeasures] == ["Broken"]
    assert [c.Name for c in exec_sales.PerspectiveColumns] == [
        "Amount",
        "Region",
        "Double Amount",
    ]


def test_deleting_a_column_detaches_everything_which_references_it(fake_clr):
    model = _build_model()
    sales = model.Tables["Sales"]
    region, amount = sales.Columns["Region"], sales.Columns["Amount"]
    geography = _table(model, "Geography")
    model.Relationships.Add(
        _Obj(
            "Relationship",
            Name="r",
            FromTable=sales,
            FromColumn=region,
            ToTable=geography,
            ToColumn=_column(geography, "Region"),
        )
    )
    amount.SortByColumn = region
    hierarchy = _Obj("Hierarchy", Name="Geo", Table=sales, Levels=_Coll())
    hierarchy.Levels.Add(
        _Obj("Level", Name="Region", Ordinal=0, Column=region, Hierarchy=hierarchy)
    )
    sales.Hierarchies.Add(hierarchy)
    culture = model.Cultures["fr-FR"]
    culture.ObjectTranslations.Add(
        types.SimpleNamespace(Object=region, Property="Caption", Value="Region FR")
    )
    perspective_table = _PerspectiveTable(sales)
    member = _PerspectiveMember("Column")
    member.Column = region
    perspective_table.PerspectiveColumns.Add(member)
    model.Perspectives.Clear()
    model.Perspectives.Add(
        _Obj("Perspective", Name="Exec", PerspectiveTables=_Coll([perspective_table]))
    )
    permission = types.SimpleNamespace(
        Name="Sales",
        ColumnPermissions=_Coll([types.SimpleNamespace(Name="Region")]),
    )
    model.Roles.Add(_Obj("Role", Name="West", TablePermissions=_Coll([permission])))
    ops = [
        {
            "op": "delete",
            "target": {"type": "column", "table": "Sales", "name": "Region"},
        }
    ]

    sx._apply_changes(_tom(model), [], [], ops)

    assert not sales.Columns.ContainsName("Region")
    assert model.Relationships.Count == 0
    assert amount.SortByColumn is None
    # The hierarchy's only level was built on the column, so it goes too.
    assert not sales.Hierarchies.ContainsName("Geo")
    assert [t.Object for t in culture.ObjectTranslations] == [sales.Measures["Total"]]
    assert perspective_table.PerspectiveColumns.Count == 0
    assert permission.ColumnPermissions.Count == 0


def test_duplicating_a_table_gives_its_measures_unique_names(fake_clr):
    model = _build_model()
    sales = model.Tables["Sales"]

    def _clone():
        copy = _table(_Obj("Model", Tables=_Coll()), sales.Name)
        copy.LineageTag = "original"
        for measure in sales.Measures:
            _measure(copy, measure.Name, measure.Expression, LineageTag="original")
        return copy

    sales.Clone = _clone
    ops = [{"op": "duplicate", "target": {"type": "table", "name": "Sales"}}]

    sx._apply_changes(_tom(model), [], [], ops)

    copy = model.Tables["Sales copy"]
    assert [m.Name for m in copy.Measures] == ["Total copy", "Broken copy"]
    assert "original" not in {copy.LineageTag, *(m.LineageTag for m in copy.Measures)}


def test_field_parameter_create_and_group_column_follow_the_expression(fake_clr):
    model = _build_model()
    tom = _tom(model)
    expression = (
        "{\n"
        '    ( "Total", NAMEOF ( [Total] ), 0, "KPIs" ),\n'
        '    ( "Amount", NAMEOF ( \'Sales\'[Amount] ), 1, "KPIs" )\n'
        "}"
    )
    create = {
        "type": "fieldParameter",
        "name": "Metric",
        "table": "",
        "props": {"Expression": expression, "Description": "Pick a metric"},
    }

    sx._apply_changes(tom, [create], [], [])

    table = model.Tables["Metric"]
    value, fields, order, group = table.Columns
    assert [c.SourceColumn for c in table.Columns] == [
        "[Value1]",
        "[Value2]",
        "[Value3]",
        "[Value4]",
    ]
    assert [c.Name for c in (value, fields, order, group)] == [
        "Metric",
        "Metric Fields",
        "Metric Order",
        "Metric Group",
    ]
    assert table.Partitions[0].Source.Expression == expression
    assert table.Description == "Pick a metric"
    assert value.SortByColumn is order and fields.SortByColumn is order
    assert [g.GroupingColumn for g in value.RelatedColumnDetails.GroupByColumns] == [
        fields
    ]
    assert [(p.Name, p.Value) for p in fields.ExtendedProperties] == [
        ("ParameterMetadata", '{"version":3,"kind":2}')
    ]

    # Dropping the hierarchy values drops the group column again.
    partition = table.Partitions[0]
    partition.Table = table
    sx._apply_edit(tom, partition, "Expression", expression.replace(', "KPIs"', ""))
    assert [c.SourceColumn for c in table.Columns] == [
        "[Value1]",
        "[Value2]",
        "[Value3]",
    ]


# ---------------------------------------------------------------------------
# DAXLib packages
# ---------------------------------------------------------------------------
def _function(model, name, **annotations):
    fn = _Obj("Function", Name=name, Expression="old")
    for key, value in annotations.items():
        fn.Annotations.Add(_Obj("Annotation", Name=key, Value=value))
    model.Functions.Add(fn)
    return fn


def _annotations_of(fn):
    return {a.Name: a.Value for a in fn.Annotations}


def test_daxlib_package_install_replaces_only_that_packages_functions(fake_clr):
    model = _build_model()
    tom = _tom(model)
    _function(model, "Pkg.Old", DAXLIB_PackageId="Pkg", DAXLIB_PackageVersion="1.0")
    # Added by sempy_labs' add_package_to_semantic_model (matched by prefix).
    legacy = _function(model, "Pkg.Keep", Pkg="1.0")
    # Name looks like the package but it belongs to another one.
    _function(model, "Pkg.Foreign", DAXLIB_PackageId="Other")
    create = {
        "type": "daxlibPackage",
        "name": "Pkg",
        "table": "",
        "props": {
            "version": "2.0",
            "upgradeCompatibility": True,
            "functions": [
                {"name": "Pkg.Keep", "definition": "() => 1"},
                {"name": "Pkg.New", "definition": "() => 2"},
            ],
        },
    }

    sx._apply_changes(tom, [create], [], [])

    assert model.Database.CompatibilityLevel == 1702
    assert [f.Name for f in model.Functions] == ["Pkg.Keep", "Pkg.Foreign", "Pkg.New"]
    assert model.Functions["Pkg.Keep"] is legacy
    assert legacy.Expression == "() => 1"
    assert _annotations_of(legacy) == {
        "Pkg": "2.0",
        "DAXLIB_PackageId": "Pkg",
        "DAXLIB_PackageVersion": "2.0",
    }
    new = model.Functions["Pkg.New"]
    assert new.Expression == "() => 2" and new.LineageTag
    assert _annotations_of(new) == {
        "DAXLIB_PackageId": "Pkg",
        "DAXLIB_PackageVersion": "2.0",
    }


def test_daxlib_package_requires_a_confirmed_compatibility_upgrade(fake_clr):
    model = _build_model()
    tom = _tom(model)
    create = {
        "type": "daxlibPackage",
        "name": "Pkg",
        "props": {
            "version": "1.0",
            "functions": [{"name": "Pkg.A", "definition": "1"}],
        },
    }

    with pytest.raises(ValueError, match="compatibility level 1702"):
        sx._apply_changes(tom, [create], [], [])

    assert model.undone is True
    assert model.Database.CompatibilityLevel == 1604


def test_daxlib_versions_sort_releases_above_prereleases():
    versions = ["0.1.0-beta", "1.0.0", "0.10.0", "1.0.0-rc.2", "1.0.0-rc.10", "0.2"]

    ordered = sorted(versions, key=sx._daxlib_version_key, reverse=True)

    assert ordered == [
        "1.0.0",
        "1.0.0-rc.10",
        "1.0.0-rc.2",
        "0.10.0",
        "0.2",
        "0.1.0-beta",
    ]


# ---------------------------------------------------------------------------
# Dependencies
# ---------------------------------------------------------------------------
def _dep(obj_type, table, obj, ref_type, ref_table, ref):
    return {
        "OBJECT_TYPE": obj_type,
        "TABLE": table,
        "OBJECT": obj,
        "REFERENCED_OBJECT_TYPE": ref_type,
        "REFERENCED_TABLE": ref_table,
        "REFERENCED_OBJECT": ref,
    }


def test_dependency_graph_dedupes_nodes_and_normalizes_object_types():
    rows = [
        _dep("MEASURE", "Sales", "A", "MEASURE", "Sales", "B"),
        _dep("MEASURE", "Sales", "B", "MEASURE", "Sales", "A"),
        _dep("MEASURE", "Sales", "B", "CALC_COLUMN", "Sales", "Amount"),
        _dep("CALC_TABLE", "Dates", "Dates", "COLUMN", "Sales", "Amount"),
        _dep("ROWS_ALLOWED", "Sales", "West", "COLUMN", "Sales", "Amount"),
        _dep("MEASURE", "Sales", "A", "MEASURE", "Sales", "A"),
    ]

    graph = sx._dependency_graph(rows)

    nodes = [(n["type"], n["table"], n["name"]) for n in graph["nodes"]]
    assert nodes == [
        ("measure", "Sales", "A"),
        ("measure", "Sales", "B"),
        # A calculated column and a column reference are the same object.
        ("column", "Sales", "Amount"),
        ("table", "", "Dates"),
        ("Rows Allowed", "Sales", "West"),
    ]
    assert graph["nodes"][2]["key"] == sx._explorer_key(
        "column", "Sales", name="Amount"
    )
    assert graph["nodes"][4]["key"] == ""
    # Self-references are dropped; the A <-> B cycle is kept for the frontend.
    assert graph["edges"] == [[0, 1], [1, 0], [1, 2], [3, 2], [4, 2]]


@pytest.mark.parametrize(
    "body",
    [
        "(\n\t\t\tx : INT64\n\t\t) =>\n\t\t\tx * 2\n\n",  # unfenced
        "\n\t\t(\n\t\t\tx : INT64\n\t\t) =>\n\t\t\tx * 2\n\t\t",  # fenced
    ],
)
def test_daxlib_function_definitions_lose_their_tmdl_indentation(body):
    assert sx._daxlib_definition(body) == "(\n\tx : INT64\n) =>\n\tx * 2"


# ---------------------------------------------------------------------------
# Relationship and security managers
# ---------------------------------------------------------------------------
def test_relationship_create_and_column_edits_resolve_saved_names(fake_clr):
    model = _build_model()
    dates = model.Tables["Dates"]
    sales = model.Tables["Sales"]
    order_date = _column(sales, "OrderDate", data_type="DateTime")
    create = {
        "type": "relationship",
        "name": "Sales[Region] -> Dates[Date]",
        "table": "",
        "props": {
            "fromTable": "Sales",
            "fromColumn": "Region",
            "toTable": "Dates",
            "toColumn": "Date",
            "FromCardinality": "Many",
            "ToCardinality": "One",
            "CrossFilteringBehavior": "BothDirections",
            "IsActive": False,
        },
    }

    sx._apply_changes(_tom(model), [create], [], [])

    rel = model.Relationships[0]
    assert rel.FromColumn is sales.Columns["Region"]
    assert rel.ToColumn is dates.Columns["Date"]
    assert [str(rel.FromCardinality), str(rel.ToCardinality)] == ["Many", "One"]
    assert str(rel.CrossFilteringBehavior) == "BothDirections"
    assert rel.IsActive is False

    edit = {
        "target": {"type": "relationship", "name": rel.Name},
        "property": "FromColumn",
        "value": "OrderDate",
    }
    sx._apply_changes(_tom(model), [], [edit], [])
    assert rel.FromColumn is order_date

    bad = dict(edit, value="Nope")
    with pytest.raises(ValueError, match=r"'Sales'\[Nope\] column was not found"):
        sx._apply_changes(_tom(model), [], [bad], [])


def test_object_level_security_sets_and_resets_permissions(fake_clr):
    model = _build_model()
    role = _Obj("Role", Name="Reader", TablePermissions=_Coll())
    model.Roles.Add(role)
    tom = _tom(model)

    sx._apply_edit(
        tom,
        role,
        "Ols",
        json.dumps(
            [
                {"table": "Dates", "column": "", "permission": "None"},
                {"table": "Sales", "column": "Region", "permission": "None"},
                {"table": "Missing", "column": "", "permission": "None"},
            ]
        ),
    )

    dates, sales = role.TablePermissions["Dates"], role.TablePermissions["Sales"]
    assert str(dates.MetadataPermission) == "None"
    assert str(sales.MetadataPermission) == "Default"
    [region] = sales.ColumnPermissions
    assert region.Column is model.Tables["Sales"].Columns["Region"]
    assert str(region.MetadataPermission) == "None"

    # Keeping an RLS filter keeps its table permission; the rest is removed.
    sales.FilterExpression = '[Region] = "West"'
    sx._apply_edit(tom, role, "Ols", "[]")
    assert [tp.Name for tp in role.TablePermissions] == ["Sales"]
    assert sales.ColumnPermissions.Count == 0


@pytest.mark.parametrize(
    "stats, expected",
    [
        ({"a": (10, 4), "b": (4, 4)}, ("Sales", "Dates", "Many", "One", True)),
        ({"a": (4, 4), "b": (10, 4)}, ("Dates", "Sales", "Many", "One", True)),
        ({"a": (4, 4), "b": (4, 4)}, ("Sales", "Dates", "One", "One", True)),
        ({"a": (10, 4), "b": (10, 4)}, ("Sales", "Dates", "Many", "Many", False)),
    ],
)
def test_relationship_inference_puts_the_unique_column_on_the_one_side(stats, expected):
    pair = {
        "from_table": "Sales",
        "from_column": "Key",
        "to_table": "Dates",
        "to_column": "Key",
    }
    measured = {("Sales", "Key"): stats["a"], ("Dates", "Key"): stats["b"]}

    result = sx._relationship_inference(pair, measured)

    assert (
        result["from_table"],
        result["to_table"],
        result["from_cardinality"],
        result["to_cardinality"],
        result["confident"],
    ) == expected


# ---------------------------------------------------------------------------
# Query scale-out, cache warming and .vpax tools
# ---------------------------------------------------------------------------
def test_qso_sync_status_keeps_every_replica(monkeypatch):
    from sempy_labs import _query_scale_out as qso

    body = {
        "scaleOutStatus": "Enabled",
        "commitVersion": 3,
        "targetSyncVersion": 3,
        "minActiveReadVersion": 2,
        "scaleOutReplicas": [
            {"replicaId": "a", "replicaType": "Read", "replicaVersion": 3},
            {"replicaId": "b", "replicaType": "Read", "replicaVersion": 2},
        ],
    }
    monkeypatch.setattr(qso, "resolve_workspace_id", lambda w: "ws")
    monkeypatch.setattr(qso, "resolve_dataset_name_and_id", lambda d, w: ("M", "ds"))
    monkeypatch.setattr(
        qso, "_base_api", lambda **kw: types.SimpleNamespace(json=lambda: body)
    )

    _, replicas = qso.qso_sync_status("M", "ws")

    assert list(replicas["Replica ID"]) == ["a", "b"]


def test_qso_state_reports_disabled_models_without_sync_rows(monkeypatch):
    import pandas as pd
    from sempy_labs import _query_scale_out as qso

    settings = pd.DataFrame(
        [
            {
                "Storage Mode": "Small",
                "QSO Auto Sync Enabled": None,
                "QSO Max Read Only Replicas": 0,
            }
        ]
    )
    monkeypatch.setattr(qso, "list_qso_settings", lambda **kw: settings)
    monkeypatch.setattr(
        qso, "qso_sync_status", lambda **kw: (pd.DataFrame(), pd.DataFrame())
    )

    state = sx._qso_state("ds", "ws")

    assert state["settings"] == {
        "storageMode": "Small",
        "autoSync": True,
        "maxReplicas": 0,
    }
    assert state["status"] == {
        "scaleOutStatus": "StorageModeNotSupported",
        "replicas": [],
    }


def test_warming_columns_is_silent_and_rescans(monkeypatch):
    from sempy_labs.directlake import _warm_cache

    calls = {}

    def fake_put(dataset, workspace, col_df, return_dataframe=True):
        calls["df"] = col_df.to_dict("records")
        calls["progress"] = list(_warm_cache.tqdm(["T"]))
        print("noise")

    monkeypatch.setattr(_warm_cache, "_put_columns_into_memory", fake_put)
    monkeypatch.setattr(sx, "_column_residency", lambda d, w: [{"table": "T"}])
    original_tqdm = _warm_cache.tqdm

    result = sx._warm_cache(
        "ds",
        "ws",
        {"columns": [{"table": "T", "column": "C"}, {"table": "", "column": "X"}]},
    )

    assert calls["df"] == [{"Table Name": "T", "Column Name": "C"}]
    assert calls["progress"] == ["T"]
    assert _warm_cache.tqdm is original_tqdm
    assert result == {"warmed": 1, "columns": [{"table": "T"}]}


def test_create_vpax_surfaces_an_existing_file(monkeypatch):
    from sempy_labs import _vpax

    seen = {}

    def fake_create_vpax(**kwargs):
        seen.update(kwargs)
        print("The Files/Sales.vpax file already exists in the 'LH' lakehouse.")

    monkeypatch.setattr(_vpax, "create_vpax", fake_create_vpax)
    data = {"lakehouseId": "lh", "lakehouseWorkspaceId": "lw", "fileName": "Sales.vpax"}

    with pytest.raises(ValueError, match="Turn on 'Overwrite'"):
        sx._create_vpax_file("ds", "ws", data)

    assert seen["file_path"] == "Sales" and seen["overwrite"] is False


# ---------------------------------------------------------------------------
# New semantic models
# ---------------------------------------------------------------------------
def test_create_blank_model_validates_and_creates_at_level_1706(monkeypatch):
    from sempy_labs import _generate_semantic_model as gen
    from sempy_labs import _ui_components as ui

    created = {}

    def fake_create(**kwargs):
        created.update(kwargs)
        print("noise")
        return "new-id"

    monkeypatch.setattr(gen, "create_blank_semantic_model", fake_create)
    monkeypatch.setattr(
        ui, "list_picker_datasets", lambda ws: [{"id": "1", "name": "Sales"}]
    )

    with pytest.raises(ValueError, match="already exists"):
        sx._create_blank_model("ws", " sales ")
    with pytest.raises(ValueError, match="cannot contain quotes"):
        sx._create_blank_model("ws", "Bob's model")
    with pytest.raises(ValueError, match="Select a workspace"):
        sx._create_blank_model("", "Finance")
    assert not created

    assert sx._create_blank_model("ws", " Finance ") == "new-id"
    assert created == {
        "dataset": "Finance",
        "compatibility_level": 1706,
        "workspace": "ws",
        "overwrite": False,
    }


# ---------------------------------------------------------------------------
# Semantic views (OneLake DFS stand-in)
# ---------------------------------------------------------------------------
class _FakeResponse:
    def __init__(self, status_code=200, body=None, content=b"", headers=None):
        self.status_code = status_code
        self._body = body or {}
        self.content = content
        self.headers = headers or {}

    def json(self):
        return self._body


class _FakeOneLake:
    """An in-memory lakehouse (paths relative to the item root)."""

    def __init__(self, files=None, folders=(), shortcuts=(), tables=None):
        self.files = {k: v.encode("utf-8") for k, v in (files or {}).items()}
        self.folders = set(folders)
        for path in self.files:
            parts = path.split("/")[:-1]
            for i in range(1, len(parts) + 1):
                self.folders.add("/".join(parts[:i]))
        # Shortcut paths (folders or files), or paths to their targets, which
        # the fake Fabric APIs return (see _apis_from_the_fake_lake), as they
        # do the lakehouse tables (None: they can't be listed).
        self.shortcuts = shortcuts if isinstance(shortcuts, dict) else list(shortcuts)
        self.tables = tables
        # Paths whose HEAD has no x-ms-resource-type (as for some shortcuts),
        # or a given one.
        self.untyped = set()
        self.head_types = {}
        # Paths still listed (as empty files) though they don't exist, as a
        # deleted shortcut is for a while: path -> how many more listings
        # show it.
        self.ghosts = {}
        self.calls = []

    def hidden(self, path, directory):
        """Like OneLake at worst, a listing leaves out shortcuts and their
        content, unless it lists the shortcut itself."""

        def under(p, sc):
            return p == sc or p.startswith(sc + "/")

        return any(
            under(path, sc) and not under(directory, sc) for sc in self.shortcuts
        )

    def etag(self, name):
        return '"%s"' % hash(self.files.get(name, b""))

    def __call__(
        self, method, workspace_id, path="", params=None, data=None, headers=None
    ):
        params = params or {}
        self.calls.append((method, path, dict(params), data, dict(headers or {})))
        if method == "GET" and params.get("resource") == "filesystem":
            item, directory = params["directory"].split("/", 1)
            if directory not in self.folders:
                return _FakeResponse(404)
            recursive = params["recursive"] == "true"
            paths = []
            for folder in sorted(self.folders):
                rest = sx._relative_path(folder, directory)
                if rest and (recursive or "/" not in rest):
                    if self.hidden(folder, directory):
                        continue
                    paths.append({"name": f"{item}/{folder}", "isDirectory": "true"})
            for name, content in sorted(self.files.items()):
                rest = sx._relative_path(name, directory)
                if rest and (recursive or "/" not in rest):
                    if self.hidden(name, directory):
                        continue
                    paths.append(
                        {
                            "name": f"{item}/{name}",
                            "contentLength": str(len(content)),
                            "etag": self.etag(name),
                        }
                    )
            for name, left in self.ghosts.items():
                rest = sx._relative_path(name, directory)
                if left > 0 and rest and (recursive or "/" not in rest):
                    self.ghosts[name] = left - 1
                    paths.append({"name": f"{item}/{name}", "contentLength": "0"})
            return _FakeResponse(body={"paths": paths})
        rel = path.split("/", 1)[1]
        if method == "HEAD":
            typed = rel not in self.untyped
            if rel in self.head_types:
                return _FakeResponse(
                    headers={"x-ms-resource-type": self.head_types[rel]}
                )
            if rel in self.folders:
                return _FakeResponse(
                    headers={"x-ms-resource-type": "directory"} if typed else {}
                )
            if rel in self.files:
                headers = {
                    "Content-Length": str(len(self.files[rel])),
                    "ETag": self.etag(rel),
                }
                if typed:
                    headers["x-ms-resource-type"] = "file"
                return _FakeResponse(headers=headers)
            return _FakeResponse(404)
        if method == "PUT" and "x-ms-rename-source" in (headers or {}):
            from urllib.parse import unquote

            # '/<workspace>/<item>/<path>'
            source = unquote(headers["x-ms-rename-source"]).split("/", 3)[3]
            exists = rel in self.files or rel in self.folders
            if exists and headers.get("If-None-Match") == "*":
                return _FakeResponse(409)
            if "If-Match" in headers and headers["If-Match"] != self.etag(rel):
                return _FakeResponse(412)

            def moved(p):
                return p.replace(source, rel, 1)

            def inside(p):
                return p == source or p.startswith(source + "/")

            # A file replaces an existing destination file.
            self.files.pop(rel, None)
            self.files = {
                (moved(k) if inside(k) else k): v for k, v in self.files.items()
            }
            self.folders = {moved(f) if inside(f) else f for f in self.folders}
            return _FakeResponse(201)
        if method == "GET":
            if rel not in self.files:
                return _FakeResponse(404)
            return _FakeResponse(content=self.files[rel])
        if method == "PUT":
            headers = headers or {}
            exists = rel in self.files or rel in self.folders
            if exists and headers.get("If-None-Match") == "*":
                return _FakeResponse(409)
            if "If-Match" in headers and headers["If-Match"] != self.etag(rel):
                return _FakeResponse(412)
            if params.get("resource") == "directory":
                self.folders.add(rel)
            else:
                self.files[rel] = b""
            return _FakeResponse(201)
        if method == "PATCH" and params.get("action") == "append":
            self.files[rel] += data
            return _FakeResponse(202)
        if method == "DELETE" and params.get("recursive") == "false":
            if rel not in self.folders:
                return _FakeResponse(404)
            if any(p.startswith(rel + "/") for p in [*self.files, *self.folders]):
                return _FakeResponse(409)
            self.folders.discard(rel)
            return _FakeResponse(200)
        if method == "DELETE" and rel in self.files:
            del self.files[rel]
            return _FakeResponse(200)
        return _FakeResponse(200)


def test_list_semantic_views_lists_only_view_folders(monkeypatch):
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/sales/schema/schema.yaml": "x",
            "Context/Semantic Views/sales/metrics.yaml": "x",
            "Context/Semantic Views/Finance/finance.yaml": "x",
            "Context/Semantic Views/readme.txt": "x",
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    assert [v["name"] for v in sx._list_semantic_views("ws", "lh")] == [
        "Finance",
        "sales",
    ]

    monkeypatch.setattr(sx, "_onelake_request", _FakeOneLake())
    assert sx._list_semantic_views("ws", "lh") == []


def test_nested_listing_includes_the_views_of_combined_views(monkeypatch):
    root = "Context/Semantic Views"
    lake = _FakeOneLake(
        files={
            f"{root}/combo/sales/sales_semantic_view.yaml": _VIEW_SCHEMA,
            f"{root}/combo/finance/finance_semantic_view.yaml": _VIEW_METRICS,
            f"{root}/combo/finance/budget/budget.yaml": _VIEW_METRICS,
            f"{root}/combo/docs/readme.txt": "x",
            # A view's only YAML file in a subfolder: not a view of its own.
            f"{root}/single/defs/single.yaml": "x",
            # A folder holding all the files: its subfolders are the views.
            f"{root}/wrap/inner/a/a.yaml": "x",
            f"{root}/wrap/inner/b/b.yaml": "x",
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    assert [v["name"] for v in sx._list_semantic_views("ws", "lh")] == [
        "combo",
        "single",
        "wrap",
    ]
    views = sx._list_semantic_views("ws", "lh", nested=True)
    assert [(v["name"], v["depth"], v["parent"]) for v in views] == [
        ("combo", 0, ""),
        ("combo/finance", 1, "combo"),
        ("combo/finance/budget", 2, "combo"),
        ("combo/sales", 1, "combo"),
        ("single", 0, ""),
        ("wrap", 0, ""),
        ("wrap/inner/a", 1, "wrap"),
        ("wrap/inner/b", 1, "wrap"),
    ]

    payload = sx._semantic_view_payload("ws", "lh", "combo/finance")
    assert payload["view"]["parent"] == "combo"
    assert not payload["view"]["published"]
    assert sorted(f["path"] for f in payload["files"]) == [
        "budget/budget.yaml",
        "finance_semantic_view.yaml",
    ]
    assert sx._semantic_view_payload("ws", "lh", "combo")["view"]["parent"] == ""


def test_a_nested_view_cant_be_published_or_restructured(monkeypatch):
    published = []
    monkeypatch.setattr(sx, "_publish_view", lambda *a: published.append(a) or [])
    widget, send = _view_explorer_widget(monkeypatch)
    assert send(
        action="open_view",
        workspace_id="ws-id",
        lakehouse_id="lh-id",
        view="combo/finance",
        request_id=1,
    )["ok"]

    for i, data in enumerate(
        [
            {"action": "save_view", "changes": {}, "publish": True},
            {"action": "add_view_file", "name": "budget"},
            {"action": "remove_view_file", "file": "budget/budget.yaml"},
        ],
        start=2,
    ):
        result = send(request_id=i, **data)
        assert not result["ok"]
        assert "part of the 'combo' combined view" in result["error"]
    assert published == []

    result = send(
        action="open_view",
        workspace_id="ws-id",
        lakehouse_id="lh-id",
        view="combo/../other",
        request_id=9,
    )
    assert not result["ok"] and "isn't a valid semantic view" in result["error"]


def test_views_include_shortcut_folders_and_files(monkeypatch):
    root = "Context/Semantic Views"
    ext = """version: 0.2.0.dev0
name: ext
datasets:
  - name: products
    source: dbo.products
"""
    lake = _FakeOneLake(
        files={
            f"{root}/sales/sales.yaml": _VIEW_SCHEMA,
            # A shortcut folder and a shortcut file inside the view.
            f"{root}/sales/ext/ext.yaml": ext,
            f"{root}/sales/linked.yaml": _VIEW_METRICS,
            # A whole view which is a shortcut.
            f"{root}/shared/shared.yaml": _VIEW_METRICS,
        },
        shortcuts=[f"{root}/sales/ext", f"{root}/sales/linked.yaml", f"{root}/shared"],
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    views = sx._list_semantic_views("ws", "lh")
    assert [(v["name"], v["shortcut"]) for v in views] == [
        ("sales", False),
        ("shared", True),
    ]
    payload = sx._semantic_view_payload("ws", "lh", "sales")
    files = {f["path"]: f["shortcut"] for f in payload["files"]}
    assert files == {"ext/ext.yaml": True, "linked.yaml": True, "sales.yaml": False}
    assert {(d["name"], d["file"]) for d in payload["datasets"]} >= {
        ("products", "ext/ext.yaml"),
        ("sales", "sales.yaml"),
    }
    assert [m["file"] for m in payload["metrics"]] == ["linked.yaml"] * 2
    # A view which is itself a shortcut is read like any other.
    shared = sx._semantic_view_payload("ws", "lh", "shared")
    assert [f["path"] for f in shared["files"]] == ["shared.yaml"]
    # Saving finds files in shortcuts, which are read-only.
    update = {
        "kind": "datasets",
        "file": "ext/ext.yaml",
        "index": 0,
        "name": "products",
        "values": {"description": "From the shortcut"},
    }
    with pytest.raises(ValueError, match="ext/ext.yaml is a shortcut"):
        sx._save_semantic_view("ws", "lh", "sales", {"updates": [update]})
    assert b"From the shortcut" not in lake.files[f"{root}/sales/ext/ext.yaml"]


def test_shortcuts_without_a_resource_type_are_listed_by_their_content(
    monkeypatch,
):
    root = "Context/Semantic Views"
    sv = _VIEW_METRICS.replace("name: sales\nmetrics", "name: semview3\nmetrics")
    lake = _FakeOneLake(
        files={
            f"{root}/mview/semview1/semview1_semantic_view.yaml": _VIEW_SCHEMA,
            # Added from another lakehouse: a shortcut folder whose HEAD has no
            # resource type and which listings leave out.
            f"{root}/mview/semview3/semview3_semantic_view.yaml": sv,
            f"{root}/mview/linked.yaml": sv.replace("semview3", "linked"),
        },
        shortcuts=[
            f"{root}/mview/semview1",
            f"{root}/mview/semview3",
            f"{root}/mview/linked.yaml",
            f"{root}/mview/broken",
        ],
    )
    lake.untyped = {f"{root}/mview/semview3", f"{root}/mview/linked.yaml"}
    # A folder shortcut reported as a file is still listed by its content.
    lake.head_types = {f"{root}/mview/semview1": "file"}
    monkeypatch.setattr(sx, "_onelake_request", lake)

    payload = sx._semantic_view_payload("ws", "lh", "mview")

    assert sorted(f["path"] for f in payload["files"]) == [
        "linked.yaml",
        "semview1/semview1_semantic_view.yaml",
        "semview3/semview3_semantic_view.yaml",
    ]
    assert all(f["shortcut"] and not f["ignored"] for f in payload["files"])
    assert {m["file"] for m in payload["metrics"]} == {
        "semview3/semview3_semantic_view.yaml",
        "linked.yaml",
    }
    # Only YAML files' versions are compared (no false 'removed' warnings).
    etags = {f["path"]: f["etag"] for f in payload["files"]}
    etags["semview3"] = '"folder"'
    result = sx._check_semantic_view("ws", "lh", "mview", {}, etags)
    assert not [
        i for i in result["issues"] if "after the view was loaded" in i["message"]
    ]


def test_keep_alive_resets_the_fabric_session_timeout(monkeypatch):
    import io
    import json as _json
    import urllib.request

    calls = []
    # Livy endpoint (PySpark), the native proxy API (Python notebooks) or none.
    up = {}

    def fake_urlopen(req, timeout=None):
        url, method = req.full_url, req.get_method()
        calls.append((method, url))
        base = url.split("/", 3)[2]
        if base not in up:
            raise OSError("connection refused")
        return io.BytesIO(
            _json.dumps({"sessions": [{"id": up[base]}]}).encode()
            if method == "GET"
            else b""
        )

    monkeypatch.setattr(urllib.request, "urlopen", fake_urlopen)
    widget, send = _view_explorer_widget(monkeypatch)
    busy = []
    widget.observe(lambda c: busy.append(c["new"]), names=["busy"])

    up["127.0.0.1:8998"] = 0
    result = send(action="keep_alive", request_id=1)
    assert result["ok"] and len(result["data"]["at"]) == 8  # HH:MM:SS
    assert result["data"]["reset"] == 1
    assert calls == [
        ("GET", "http://127.0.0.1:8998/sessions"),
        ("PUT", "http://127.0.0.1:8998/sessions/0/reset-timeout"),
    ]
    assert busy == []  # The explorer isn't blocked meanwhile.

    up.clear()
    up["127.0.0.1:8000"] = "0"
    calls.clear()
    assert send(action="keep_alive", request_id=2)["data"]["reset"] == 1
    assert calls[-1] == ("PUT", "http://127.0.0.1:8000/api/sessions/0/reset-timeout")

    # Outside Fabric it still answers.
    up.clear()
    result = send(action="keep_alive", request_id=3)
    assert result["ok"] and result["data"]["reset"] == 0


def test_shortcut_details_list_paths_and_targets(monkeypatch):
    import sempy_labs._helper_functions as hf

    monkeypatch.setattr(
        hf,
        "_base_api",
        lambda request, **kw: [
            {
                "value": [
                    {
                        "name": "shared",
                        "path": "Context/Semantic Views",
                        "target": {
                            "type": "OneLake",
                            "oneLake": {
                                "workspaceId": "ws2",
                                "itemId": "lh2",
                                "path": "Context/Semantic Views/shared",
                            },
                        },
                    },
                    {
                        "name": "sales",
                        "path": "/Tables/dbo",
                        "target": {
                            "type": "AdlsGen2",
                            "adlsGen2": {"location": "https://acct", "subpath": "/c/s"},
                        },
                    },
                ]
            }
        ],
    )
    assert _real_shortcut_details("ws", "lh") == {
        "Context/Semantic Views/shared": {
            "type": "OneLake",
            "workspace_id": "ws2",
            "item_id": "lh2",
            "path": "Context/Semantic Views/shared",
            "location": "",
        },
        "Tables/dbo/sales": {
            "type": "AdlsGen2",
            "workspace_id": "",
            "item_id": "",
            "path": "/c/s",
            "location": "https://acct",
        },
    }

    def _fails(request, **kw):
        raise RuntimeError("forbidden")

    monkeypatch.setattr(hf, "_base_api", _fails)
    assert _real_shortcut_details("ws", "lh") == {}


def test_yaml_files_in_shortcuts_are_read_only(monkeypatch):
    root = "Context/Semantic Views"
    lake = _FakeOneLake(
        files={
            # The shortcut file defines the view description.
            f"{root}/sales/sales.yaml": _VIEW_SCHEMA,
            f"{root}/sales/metrics.yaml": _VIEW_METRICS,
            f"{root}/shared/shared.yaml": _VIEW_METRICS,
        },
        shortcuts=[f"{root}/sales/sales.yaml", f"{root}/shared"],
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    payload = sx._semantic_view_payload("ws", "lh", "sales")
    assert {f["path"]: f["shortcut"] for f in payload["files"]} == {
        "metrics.yaml": False,
        "sales.yaml": True,
    }
    assert payload["view"]["shortcut"] is False
    assert payload["view"]["description_read_only"] is True
    shared = sx._semantic_view_payload("ws", "lh", "shared")
    assert shared["view"]["shortcut"] is True
    assert [f["shortcut"] for f in shared["files"]] == [True]

    before = dict(lake.files)
    update = {
        "kind": "datasets",
        "file": "sales.yaml",
        "index": 0,
        "name": "sales",
        "values": {"description": "x"},
    }
    with pytest.raises(ValueError, match="sales.yaml is a shortcut"):
        sx._save_semantic_view("ws", "lh", "sales", {"updates": [update]})
    with pytest.raises(ValueError, match="shortcut"):
        sx._save_semantic_view("ws", "lh", "sales", {"description": "New"})
    assert lake.files == before  # Nothing was written.
    # New objects go to a writable file, even where that kind lives in a shortcut.
    create = {
        "kind": "datasets",
        "file": "",
        "values": {"name": "d", "source": "dbo.d"},
    }
    sx._save_semantic_view("ws", "lh", "sales", {"creates": [create]})
    assert lake.files[f"{root}/sales/sales.yaml"] == before[f"{root}/sales/sales.yaml"]
    assert b"name: d" in lake.files[f"{root}/sales/metrics.yaml"]
    with pytest.raises(ValueError, match="only one|read-only"):
        sx._save_semantic_view("ws", "lh", "shared", {"creates": [create]})

    widget, send = _view_explorer_widget(monkeypatch)
    send(action="open_view", workspace_id="ws-id", lakehouse_id="lh-id", view="shared")
    result = send(action="add_view_file", name="more", request_id=1)
    assert not result["ok"] and "is a shortcut" in result["error"]
    send(action="open_view", workspace_id="ws-id", lakehouse_id="lh-id", view="sales")
    result = send(action="remove_view_file", file="sales.yaml", name="s2", request_id=2)
    assert not result["ok"] and "is a shortcut" in result["error"]


def test_a_view_folder_holding_shortcuts_is_combined_under_its_own_name(
    monkeypatch,
):
    root = "Context/Semantic Views"
    lake = _FakeOneLake(
        files={f"{root}/sales/sales.yaml": _VIEW_SCHEMA},
        shortcuts=[f"{root}/sales/sales.yaml"],
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    result = send(action="add_view_file", name="fin", combined_name="all", request_id=1)
    assert not result["ok"] and "contains shortcuts" in result["error"]
    result = send(
        action="add_view_file", name="fin", combined_name="sales", request_id=2
    )
    assert result["ok"] and f"{root}/sales/fin/fin_semantic_view.yaml" in lake.files


def test_shortcut_sources_and_missing_dataset_tables(monkeypatch):
    import sempy_labs._helper_functions as hf

    root = "Context/Semantic Views"
    ext = """version: 0.2.0.dev0
name: ext
datasets:
  - name: products
    source: dbo.products
  - name: stores
    source: Stores
"""
    target = {
        "type": "OneLake",
        "workspace_id": "ws2",
        "item_id": "lh2",
        "path": "Context/Semantic Views/ext",
        "location": "",
    }
    lake = _FakeOneLake(
        files={
            f"{root}/sales/sales.yaml": _VIEW_SCHEMA,
            f"{root}/sales/ext/ext.yaml": ext,
            # The tables of the source lakehouse (the fake is one namespace).
            "Tables/dbo/products/part-0.parquet": "x",
        },
        shortcuts={f"{root}/sales/ext": target},
        tables=["dbo.sales", "dbo.customers", "dbo.stores"],
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    monkeypatch.setattr(
        hf, "resolve_workspace_name", lambda ws, throw_error=True: "Shared WS"
    )
    monkeypatch.setattr(hf, "resolve_item_name", lambda item, ws=None: "Source LH")

    payload = sx._semantic_view_payload("ws", "lh", "sales")
    files = {f["path"]: f["shortcut_source"] for f in payload["files"]}
    assert files["sales.yaml"] is None
    assert files["ext/ext.yaml"] == dict(
        target, workspace_name="Shared WS", item_name="Source LH"
    )
    assert payload["view"]["shortcut_source"] is None
    assert [t["name"] for t in payload["lakehouse_tables"]] == [
        "dbo.customers",
        "dbo.sales",
        "dbo.stores",
    ]
    # 'Stores' is dbo.stores (default schema, any case); products is missing.
    missing = [
        i for i in payload["issues"] if "isn't in this lakehouse" in i["message"]
    ]
    assert [(i["level"], i["file"]) for i in missing] == [("warning", "ext/ext.yaml")]
    assert "'dbo.products'" in missing[0]["message"]

    # Tables the lakehouse can't list: no warnings.
    lake.tables = None
    payload = sx._semantic_view_payload("ws", "lh", "sales")
    assert payload["lakehouse_tables"] is None
    assert not [
        i for i in payload["issues"] if "isn't in this lakehouse" in i["message"]
    ]

    # Linking the missing tables from the lakehouse the YAML file comes from.
    import sempy_labs.lakehouse._shortcuts as shortcuts_module

    created = []
    monkeypatch.setattr(
        shortcuts_module, "create_shortcut_onelake", lambda **kw: created.append(kw)
    )
    monkeypatch.setattr(sx, "_lakehouse_has_schemas", lambda ws, lh: True)
    lake.tables = ["dbo.sales"]
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)
    result = send(
        action="create_table_shortcuts",
        file="ext/ext.yaml",
        tables=["dbo.products", "dbo.gone"],
        request_id=1,
    )
    assert result["ok"]
    assert result["data"]["created"] == ["dbo.products"]
    assert result["data"]["errors"] == ["dbo.gone: not found in the source lakehouse"]
    assert created == [
        {
            "table_name": "products",
            "source_workspace": "ws2",
            "source_item": "lh2",
            "destination_lakehouse": "lh-id",
            "destination_workspace": "ws-id",
            "source_path": "Tables/dbo",
            "destination_path": "Tables/dbo",
        }
    ]
    # Only a YAML file from a OneLake shortcut has a lakehouse to link from.
    result = send(
        action="create_table_shortcuts",
        file="sales.yaml",
        tables=["dbo.x"],
        request_id=2,
    )
    assert (
        not result["ok"] and "isn't a shortcut to another lakehouse" in result["error"]
    )


def test_table_shortcuts_without_schemas_link_dbo_tables_only(monkeypatch):
    import sempy_labs.lakehouse._shortcuts as shortcuts_module

    root = "Context/Semantic Views"
    target = {
        "type": "OneLake",
        "workspace_id": "ws2",
        "item_id": "lh2",
        "path": "",
        "location": "",
    }
    # A source lakehouse without schemas: Tables/<table>.
    lake = _FakeOneLake(
        files={
            "Tables/products/part-0.parquet": "x",
            "Tables/ext/orders/p.parquet": "x",
        },
        shortcuts={f"{root}/sales/ext": target},
    )
    created = []
    monkeypatch.setattr(
        shortcuts_module, "create_shortcut_onelake", lambda **kw: created.append(kw)
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    monkeypatch.setattr(sx, "_lakehouse_has_schemas", lambda ws, lh: False)

    done, errors = sx._create_table_shortcuts(
        "ws", "lh", "sales", "ext/ext.yaml", ["products", "ext.orders"]
    )

    assert done == ["products"]
    assert [
        (c["source_path"], c["table_name"], c["destination_path"]) for c in created
    ] == [("Tables", "products", "Tables")]
    assert errors == [
        "ext.orders: this lakehouse has no schemas, so it can only link dbo tables"
    ]


def test_check_view_reports_the_problems_of_the_staged_changes(monkeypatch):
    lake = _saved_view_lake()
    lake.tables = ["dbo.sales", "dbo.customers"]
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)
    before = dict(lake.files)

    clean = send(action="check_view", changes={}, request_id=1)
    assert clean["ok"]
    assert not [i for i in clean["data"]["issues"] if i["level"] == "error"]
    assert [t["name"] for t in clean["data"]["lakehouse_tables"]] == [
        "dbo.customers",
        "dbo.sales",
    ]

    changes = {
        "updates": [
            # Renamed to an existing name, and its relationship broken.
            {
                "kind": "datasets",
                "file": "schema.yaml",
                "index": 0,
                "name": "sales",
                "values": {"name": "Customers"},
            },
            {
                "kind": "relationships",
                "file": "schema.yaml",
                "index": 0,
                "name": "sales_to_customers",
                "values": {"from": ""},
            },
        ],
        "creates": [
            {
                "kind": "datasets",
                "file": "metrics/metrics.yaml",
                "values": {"name": "orders", "source": "dbo.orders"},
            }
        ],
    }
    result = send(action="check_view", changes=changes, request_id=2)

    assert result["ok"] and lake.files == before  # Nothing is written.
    issues = result["data"]["issues"]
    found = {
        (i["level"], (i.get("object") or {}).get("name")): i["message"] for i in issues
    }
    assert "must be unique" in found[("error", "Customers")]
    assert "needs a name, 'from' and 'to'" in found[("error", "sales_to_customers")]
    assert "'dbo.orders' isn't in this lakehouse" in found[("warning", "orders")]
    assert all(
        i["object"]["type"] in ("dataset", "relationship", "metric")
        for i in issues
        if i.get("object")
    )

    # The lakehouse's tables are listed again.
    lake.tables.append("dbo.orders")
    result = send(action="check_view", changes=changes, request_id=3)
    assert not [
        i for i in result["data"]["issues"] if "isn't in this lakehouse" in i["message"]
    ]
    # Files changed since the view was read are reported.
    result = send(
        action="check_view", changes={}, etags={"schema.yaml": '"stale"'}, request_id=4
    )
    stale = [
        i
        for i in result["data"]["issues"]
        if "after the view was loaded" in i["message"]
    ]
    assert result["ok"] and [(i["level"], i["file"]) for i in stale] == [
        ("warning", "schema.yaml")
    ]


def test_adding_an_existing_view_moves_or_links_its_folder(monkeypatch):
    import sempy_labs._helper_functions as hf

    root = "Context/Semantic Views"
    fin = _VIEW_METRICS.replace("name: sales\nmetrics", "name: finance\nmetrics")
    lake = _FakeOneLake(
        files={
            f"{root}/sales/a.yaml": _VIEW_SCHEMA,
            f"{root}/sales/b.yaml": _VIEW_METRICS,
            f"{root}/finance/finance.yaml": fin,
            f"{root}/remote/remote.yaml": fin,
            f"{root}/linked/linked.yaml": fin,
        },
        shortcuts=[f"{root}/linked"],
    )
    posts = []
    monkeypatch.setattr(
        hf, "_base_api", lambda **kw: posts.append(kw) or _FakeResponse(201)
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    def add(view, lakehouse="lh-id", **kw):
        return send(
            action="add_view_folder",
            workspace_id="ws-id" if lakehouse == "lh-id" else "ws2",
            lakehouse_id=lakehouse,
            view=view,
            request_id=1,
            **kw,
        )

    for view, error in (
        ("sales", "can't be added to itself"),
        ("nope", "was not found"),
        ("linked", "can't be moved"),
    ):
        result = add(view)
        assert not result["ok"] and error in result["error"], (view, result["error"])

    # Same lakehouse: the view's folder moves into this (combined) view.
    result = add("finance")
    assert result["ok"] and result["data"] == {
        "view": "sales",
        "folder": "finance",
        "moved": True,
    }
    assert f"{root}/sales/finance/finance.yaml" in lake.files
    assert not any(p.startswith(f"{root}/finance/") for p in lake.files)
    # The added view's folder name must be free in this view.
    lake.files[f"{root}/sales/remote/notes.txt"] = b"x"
    result = add("remote", lakehouse="lh2")
    assert not result["ok"] and "already has a 'remote'" in result["error"]
    del lake.files[f"{root}/sales/remote/notes.txt"]

    # Another lakehouse: a OneLake shortcut to the view's folder.
    posts.clear()
    result = add("remote", lakehouse="lh2")
    assert result["ok"] and result["data"]["moved"] is False
    assert [p["payload"] for p in posts if p.get("method") == "post"] == [
        {
            "path": f"{root}/sales",
            "name": "remote",
            "target": {
                "oneLake": {
                    "workspaceId": "ws2",
                    "itemId": "lh2",
                    "path": f"{root}/remote",
                }
            },
        }
    ]
    assert f"{root}/remote/remote.yaml" in lake.files  # Not moved.


def test_adding_an_existing_view_as_a_shortcut_or_from_a_combined_view(monkeypatch):
    import sempy_labs._helper_functions as hf

    root = "Context/Semantic Views"
    fin = _VIEW_METRICS.replace("name: sales\nmetrics", "name: finance\nmetrics")
    lake = _FakeOneLake(
        files={
            f"{root}/sales/a.yaml": _VIEW_SCHEMA,
            f"{root}/sales/b.yaml": _VIEW_METRICS,
            f"{root}/finance/f.yaml": fin,
            f"{root}/group/x/x.yaml": fin,
            f"{root}/group/y/y.yaml": fin,
        }
    )
    posts = []
    monkeypatch.setattr(
        hf, "_base_api", lambda **kw: posts.append(kw) or _FakeResponse(201)
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    def add(view, **kw):
        return send(
            action="add_view_folder",
            workspace_id="ws-id",
            lakehouse_id="lh-id",
            view=view,
            request_id=1,
            **kw,
        )

    for view, error in (
        ("sales/x", "added to itself"),
        ("group/../x", "isn't a valid"),
    ):
        result = add(view)
        assert not result["ok"] and error in result["error"], (view, result["error"])

    # A view of the same lakehouse can be added as a shortcut: it stays.
    result = add("finance", shortcut=True)
    assert result["ok"] and result["data"]["moved"] is False
    assert [p["payload"] for p in posts if p.get("method") == "post"] == [
        {
            "path": f"{root}/sales",
            "name": "finance",
            "target": {
                "oneLake": {
                    "workspaceId": "ws-id",
                    "itemId": "lh-id",
                    "path": f"{root}/finance",
                }
            },
        }
    ]
    assert f"{root}/finance/f.yaml" in lake.files

    # A view nested in a combined view moves into a folder named after it.
    result = add("group/x")
    assert result["ok"] and result["data"] == {
        "view": "sales",
        "folder": "x",
        "moved": True,
    }
    assert f"{root}/sales/x/x.yaml" in lake.files
    assert not any(p.startswith(f"{root}/group/x/") for p in lake.files)
    assert f"{root}/group/y/y.yaml" in lake.files


def test_removing_a_shortcut_yaml_file_deletes_its_shortcut(monkeypatch):
    import sempy_labs._helper_functions as hf

    root = "Context/Semantic Views"
    fin = _VIEW_METRICS.replace("name: sales\nmetrics", "name: finance\nmetrics")
    shortcut = f"{root}/sales/grp/fin"
    lake = _FakeOneLake(
        files={
            f"{root}/sales/a.yaml": _VIEW_SCHEMA,
            f"{shortcut}/f.yaml": fin,
            f"{shortcut}/more/g.yaml": fin,
        },
        shortcuts={
            shortcut: {
                "type": "OneLake",
                "workspace_id": "ws2",
                "item_id": "lh2",
                "path": f"{root}/finance",
                "location": "",
            }
        },
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    # A deleted shortcut OneLake still lists isn't one of the view's files.
    lake.ghosts[f"{root}/sales/old"] = float("inf")
    # The YAML files say which shortcut in the view they are in.
    files = sx._semantic_view_payload("ws-id", "lh-id", "sales")["files"]
    assert {f["path"]: f["shortcut_root"] for f in files} == {
        "a.yaml": "",
        "grp/fin/f.yaml": "grp/fin",
        "grp/fin/more/g.yaml": "grp/fin",
    }
    lake.ghosts.clear()

    deleted = []

    def api(**kw):
        # Deleting a shortcut removes it and its content (not its target);
        # OneLake still lists it for a while.
        if kw.get("method") == "delete":
            deleted.append(kw["request"])
            del lake.shortcuts[shortcut]
            lake.files = {
                k: v for k, v in lake.files.items() if not k.startswith(shortcut)
            }
            lake.folders = {f for f in lake.folders if not f.startswith(shortcut)}
            lake.ghosts[shortcut] = 2
        return _FakeResponse(200)

    import time

    sleeps = []
    monkeypatch.setattr(time, "sleep", sleeps.append)

    monkeypatch.setattr(hf, "_base_api", api)
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    def remove(file, **kw):
        return send(action="remove_view_file", file=file, request_id=1, **kw)

    result = remove("a.yaml", shortcut=True)
    assert not result["ok"] and "isn't in a shortcut" in result["error"]
    result = remove("grp/fin/f.yaml", name="x")
    assert not result["ok"] and "is a shortcut" in result["error"]
    assert not deleted

    result = remove("grp/fin/f.yaml", shortcut=True)
    assert result["ok"] and result["data"] == {
        "shortcut": "grp/fin",
        "files": ["grp/fin/f.yaml", "grp/fin/more/g.yaml"],
    }
    assert deleted == [
        "/v1/workspaces/ws-id/items/lh-id/shortcuts/Context/Semantic%20Views/sales/grp/fin"
    ]
    # The view is read once the deleted shortcut is no longer listed, and the
    # folder left empty is removed; the view's own file stays.
    assert sleeps == [1, 1] and lake.ghosts[shortcut] == 0
    assert f"{root}/sales/grp" not in lake.folders
    assert sorted(p for p in lake.files if p.startswith(root)) == [
        f"{root}/sales/a.yaml"
    ]

    # A shortcut holding every YAML file of the view isn't removed.
    lake.files = {f"{shortcut}/f.yaml": fin.encode()}
    lake.folders |= {f"{root}/sales/grp", shortcut}
    lake.shortcuts[shortcut] = {"type": "OneLake"}
    result = remove("grp/fin/f.yaml", shortcut=True)
    assert not result["ok"] and "all the view's YAML files" in result["error"]
    assert len(deleted) == 1


def test_a_file_not_yet_readable_through_a_new_shortcut_is_read_from_its_target(
    monkeypatch,
):
    root = "Context/Semantic Views"
    # Right after a shortcut is created, its files are listed through it but
    # reading them returns 404 (here: only the target has the file).
    lake = _FakeOneLake(
        files={f"{root}/comb/sv1/sv1.yaml": "name: sv1\n"},
        shortcuts={
            f"{root}/all/sv1": {
                "type": "OneLake",
                "workspace_id": "ws",
                "item_id": "lh",
                "path": f"{root}/comb/sv1",
                "location": "",
            }
        },
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    assert sx._onelake_read("ws", "lh", f"{root}/all/sv1/sv1.yaml") == "name: sv1\n"
    # Missing files still fail, with the path which was read.
    for path in (f"{root}/all/sv1/gone.yaml", f"{root}/other/x.yaml"):
        with pytest.raises(ValueError, match=f"read '{path}' \\(HTTP 404\\)"):
            sx._onelake_read("ws", "lh", path)


def test_adding_an_existing_view_to_a_single_file_view_combines_it(monkeypatch):
    root = "Context/Semantic Views"
    fin = _VIEW_METRICS.replace("name: sales\nmetrics", "name: finance\nmetrics")
    lake = _FakeOneLake(
        files={f"{root}/sales/a.yaml": _VIEW_SCHEMA, f"{root}/finance/f.yaml": fin}
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)
    args = dict(
        action="add_view_folder",
        workspace_id="ws-id",
        lakehouse_id="lh-id",
        view="finance",
    )

    result = send(request_id=1, **args)
    assert not result["ok"] and "name for the combined view" in result["error"]
    result = send(request_id=2, combined_name="all", **args)

    # Each YAML file of a combined view is in its own folder: the view's own
    # file moves into a folder named after the view.
    assert result["ok"] and result["data"]["view"] == "all"
    assert sorted(p for p in lake.files if p.startswith(root)) == [
        f"{root}/all/finance/f.yaml",
        f"{root}/all/sales/a.yaml",
    ]


def test_a_view_whose_yaml_is_in_a_subfolder_needs_no_combined_name(monkeypatch):
    root = "Context/Semantic Views"
    fin = _VIEW_METRICS.replace("name: sales\nmetrics", "name: finance\nmetrics")
    lake = _FakeOneLake(
        files={
            # The view folder already groups its (one) view in a subfolder.
            f"{root}/sales/core/core.yaml": _VIEW_SCHEMA,
            f"{root}/finance/f.yaml": fin,
        }
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    result = send(action="add_view_file", name="hr", request_id=1)
    assert result["ok"] and result["data"]["view"] == "sales"
    result = send(
        action="add_view_folder",
        workspace_id="ws-id",
        lakehouse_id="lh-id",
        view="finance",
        request_id=2,
    )
    assert result["ok"] and result["data"]["view"] == "sales"
    assert sorted(p for p in lake.files if p.startswith(root)) == [
        f"{root}/sales/core/core.yaml",
        f"{root}/sales/finance/f.yaml",
        f"{root}/sales/hr/hr_semantic_view.yaml",
    ]
    assert sx._needs_combined_name(["sales.yaml"])
    assert not sx._needs_combined_name(["core/core.yaml"])
    assert not sx._needs_combined_name(["a.yaml", "b.yaml"])


def test_create_semantic_view_writes_a_valid_starter_definition(monkeypatch):
    import yaml

    lake = _FakeOneLake(files={"Context/Semantic Views/Sales/s.yaml": "x"})
    monkeypatch.setattr(sx, "_onelake_request", lake)

    assert sx._create_semantic_view("ws", "lh", " orders ") == "orders"
    path = "Context/Semantic Views/orders/orders_semantic_view.yaml"
    starter = yaml.safe_load(lake.files[path].decode("utf-8"))
    assert starter == {"version": "0.2.0.dev0", "name": "orders"}
    puts = [c for c in lake.calls if c[0] == "PUT"]
    assert all(c[4].get("If-None-Match") == "*" for c in puts)
    flush = [c for c in lake.calls if c[2].get("action") == "flush"][-1]
    assert flush[2]["position"] == str(len(lake.files[path]))

    with pytest.raises(ValueError, match="already exists"):
        sx._create_semantic_view("ws", "lh", "SALES")
    with pytest.raises(ValueError, match="cannot contain"):
        sx._create_semantic_view("ws", "lh", "a/b")


_VIEW_SCHEMA = """
version: 0.2.0.dev0
name: sales
description: Sales definitions.
datasets:
  - name: sales
    source: dbo.sales
    description: One row per sales line.
    primary_key: [sale_id]
  - name: customers
    source: dbo.customers
relationships:
  - name: sales_to_customers
    from: sales
    to: customers
    from_columns: [customer_id]
    to_columns: [customer_id]
"""

_VIEW_METRICS = """
version: 0.2.0.dev0
name: sales
metrics:
  - name: Total Net Sales
    description: Sales after discounts.
    expression:
      dialects:
        - dialect: DAX
          expression: "SUM('sales'[net_amount])"
        - dialect: ANSI_SQL
          expression: SUM(net_amount)
  - name: SQL only
    expression:
      dialects:
        - dialect: SNOWFLAKE
          expression: COUNT(*)
"""

_VIEW_TMDL = """model Model
\tculture: en-US

/// One row per sales line.
table sales
\tlineageTag: 1

\t/// Net amount after discounts.
\tcolumn net_amount
\t\tdataType: decimal
\t\tsourceColumn: net_amount

\tcolumn customer_id
\t\tdataType: int64
\t\tisHidden
\t\tsourceColumn: customer_id

\tpartition sales = entity
\t\tmode: directLake
\t\tsource
\t\t\tentityName: sales
\t\t\tschemaName: dbo

table customers

\tcolumn customer_id
\t\tdataType: int64

table date

\tcolumn date
\t\tdataType: dateTime

\tpartition date = entity
\t\tsource
\t\t\tentityName: date
\t\t\tschemaName: dbo

table Metrics

\t/// Sales after discounts.
\tmeasure 'Total Net Sales' =
\t\t\tSUM(
\t\t\t\t'sales'[net_amount]
\t\t\t)
\t\tformatString: #,0.00

relationship 4b1d
\tfromColumn: sales.customer_id
\ttoColumn: customers.customer_id
"""


def test_semantic_view_payload_merges_yaml_with_published_tmdl(monkeypatch):
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/sales/schema.yaml": _VIEW_SCHEMA,
            "Context/Semantic Views/sales/metrics/metrics.yaml": _VIEW_METRICS,
            "Context/Semantic Views/sales/notes.yml": "ignored",
            "SystemContext/Semantic Views/sales/definition/model.tmdl": _VIEW_TMDL,
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    monkeypatch.setattr(
        sx,
        "_lakehouse_table_columns",
        lambda *a: pytest.fail("published views use TMDL"),
    )

    payload = sx._semantic_view_payload("ws", "lh", "sales")

    assert payload["view"]["published"] is True
    assert payload["view"]["description"] == "Sales definitions."
    datasets = {d["name"]: d for d in payload["datasets"]}
    sales = datasets["sales"]
    assert sales["file"] == "schema.yaml" and sales["columns_from"] == "published"
    assert sales["ignored"] == ["primary_key"]
    assert [(c["name"], c["data_type"], c["is_hidden"]) for c in sales["columns"]] == [
        ("net_amount", "decimal", False),
        ("customer_id", "int64", True),
    ]
    assert sales["columns"][0]["description"] == "Net amount after discounts."
    # A table Fabric inferred is shown; the Metrics table isn't a dataset.
    assert datasets["date"]["inferred"] and datasets["date"]["source"] == "dbo.date"
    assert "Metrics" not in datasets
    rel = payload["relationships"][0]
    assert (rel["from_column"], rel["to_column"], rel["published"]) == (
        "customer_id",
        "customer_id",
        True,
    )
    metrics = {m["name"]: m for m in payload["metrics"]}
    total = metrics["Total Net Sales"]
    assert total["file"] == "metrics/metrics.yaml"
    assert total["dax"] == "SUM('sales'[net_amount])"
    assert total["published"] and total["format_string"] == "#,0.00"
    assert [d["dialect"] for d in total["dialects"]] == ["DAX", "ANSI_SQL"]
    assert metrics["SQL only"]["dax"] == "" and not metrics["SQL only"]["published"]
    messages = [i["message"] for i in payload["issues"]]
    assert any("SQL only" in m and "no DAX" in m for m in messages)
    assert any("primary_key" in m for m in messages)
    files = {(f["area"], f["path"]): f for f in payload["files"]}
    assert files[("definition", "notes.yml")]["ignored"]
    assert files[("generated", "definition/model.tmdl")]["language"] == "tmdl"


def test_unpublished_semantic_view_reads_columns_from_the_lakehouse(monkeypatch):
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/v/v.yaml": (
                "version: 0.2.0.dev0\nname: v\ndescription: A\n"
                "datasets:\n  - name: s\n    source: sales.orders\n"
            ),
            "Context/Semantic Views/v/w.yaml": (
                "version: 0.1\nname: v\ndescription: B\n"
                "relationships:\n  - name: r\n    from: s\n    to: c\n"
                "    from_columns: [a, b]\n    to_columns: [a, b]\n"
            ),
            "Context/Semantic Views/v/bad.yaml": "name: [unclosed",
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    monkeypatch.setattr(
        sx,
        "_lakehouse_table_columns",
        lambda ws, lh, source: [{"name": source, "data_type": "string"}],
    )

    payload = sx._semantic_view_payload("ws", "lh", "v")

    assert payload["view"]["published"] is False
    ds = payload["datasets"][0]
    assert (
        ds["columns_from"] == "lakehouse" and ds["columns"][0]["name"] == "sales.orders"
    )
    assert payload["relationships"][0]["published"] is False
    messages = " | ".join(i["message"] for i in payload["issues"])
    assert "Invalid YAML" in messages
    assert "Version '0.1' is not supported" in messages
    assert "exactly one column" in messages
    assert "description differs" in messages
    with pytest.raises(ValueError, match="not found"):
        sx._semantic_view_payload("ws", "lh", "missing")


def _saved_view_lake():
    return _FakeOneLake(
        files={
            "Context/Semantic Views/sales/schema.yaml": "# Shared schema\n"
            + _VIEW_SCHEMA,
            "Context/Semantic Views/sales/metrics/metrics.yaml": _VIEW_METRICS,
        }
    )


def test_save_semantic_view_writes_staged_edits_to_the_yaml_files(monkeypatch):
    import yaml

    lake = _saved_view_lake()
    monkeypatch.setattr(sx, "_onelake_request", lake)
    payload = sx._semantic_view_payload("ws", "lh", "sales")
    etags = {f["path"]: f["etag"] for f in payload["files"]}
    customers = next(d for d in payload["datasets"] if d["name"] == "customers")
    changes = {
        "description": "Sales, refreshed daily.",
        "updates": [
            {
                "kind": "datasets",
                "file": "schema.yaml",
                "index": 0,
                "name": "sales",
                "values": {"name": "orders", "description": ""},
            },
            {
                "kind": "relationships",
                "file": "schema.yaml",
                "index": 0,
                "name": "sales_to_customers",
                "values": {"from": "orders", "to_column": "id"},
            },
            {
                "kind": "metrics",
                "file": "metrics/metrics.yaml",
                "index": 1,
                "name": "SQL only",
                "values": {"dax": "COUNTROWS(\n    'orders'\n)"},
            },
        ],
        "deletes": [
            {
                "kind": "datasets",
                "file": customers["file"],
                "index": customers["index"],
                "name": "customers",
            }
        ],
        "creates": [
            {
                "kind": "metrics",
                "file": "",
                "values": {"name": "Orders", "description": "", "dax": "[SQL only]"},
            }
        ],
    }

    count, comments_kept = sx._save_semantic_view("ws", "lh", "sales", changes, etags)

    assert count == 6
    # Comments ('# Shared schema') are kept only with ruamel.yaml.
    assert comments_kept is sx._ViewYaml().keeps_comments

    def read(path):
        return yaml.safe_load(lake.files[f"Context/Semantic Views/sales/{path}"])

    schema, metrics = read("schema.yaml"), read("metrics/metrics.yaml")
    assert schema["description"] == "Sales, refreshed daily."
    assert schema["datasets"] == [
        {"name": "orders", "source": "dbo.sales", "primary_key": ["sale_id"]}
    ]
    rel = schema["relationships"][0]
    assert (rel["from"], rel["to"], rel["from_columns"], rel["to_columns"]) == (
        "orders",
        "customers",
        ["customer_id"],
        ["id"],
    )
    dialects = metrics["metrics"][1]["expression"]["dialects"]
    assert dialects[0] == {
        "dialect": "DAX",
        "expression": "COUNTROWS(\n    'orders'\n)",
    }
    assert dialects[1]["dialect"] == "SNOWFLAKE"
    assert metrics["metrics"][2] == {
        "name": "Orders",
        "expression": {"dialects": [{"dialect": "DAX", "expression": "[SQL only]"}]},
    }
    assert "description" not in metrics  # Only files defining it are changed.
    written = lake.files["Context/Semantic Views/sales/metrics/metrics.yaml"].decode()
    assert "expression: |" in written  # Multi-line DAX is a literal block.


def test_save_semantic_view_moves_objects_between_yaml_files(monkeypatch):
    import yaml

    lake = _saved_view_lake()
    monkeypatch.setattr(sx, "_onelake_request", lake)

    def at(kind, file, index, name):
        return {"kind": kind, "file": file, "index": index, "name": name}

    rel = at("relationships", "schema.yaml", 0, "sales_to_customers")
    changes = {
        # Renamed and moved: the move still finds it by its saved name.
        "updates": [dict(rel, values={"name": "orders_to_customers"})],
        "moves": [
            dict(rel, to="metrics/metrics.yaml"),
            dict(
                at("datasets", "schema.yaml", 1, "customers"), to="metrics/metrics.yaml"
            ),
            dict(
                at("metrics", "metrics/metrics.yaml", 1, "SQL only"), to="schema.yaml"
            ),
        ],
    }

    count, _ = sx._save_semantic_view("ws", "lh", "sales", changes)

    assert count == 4

    def read(path):
        return yaml.safe_load(lake.files[f"Context/Semantic Views/sales/{path}"])

    schema, metrics = read("schema.yaml"), read("metrics/metrics.yaml")
    assert [d["name"] for d in schema["datasets"]] == ["sales"]
    # A list emptied by a move is removed ('relationships: []' is invalid).
    assert "relationships" not in schema
    assert schema["metrics"] == [
        {
            "name": "SQL only",
            "expression": {
                "dialects": [{"dialect": "SNOWFLAKE", "expression": "COUNT(*)"}]
            },
        }
    ]
    assert [m["name"] for m in metrics["metrics"]] == ["Total Net Sales"]
    assert metrics["datasets"] == [{"name": "customers", "source": "dbo.customers"}]
    assert metrics["relationships"][0]["name"] == "orders_to_customers"
    assert metrics["relationships"][0]["from_columns"] == ["customer_id"]

    with pytest.raises(ValueError, match="no longer in the semantic view"):
        sx._save_semantic_view(
            "ws", "lh", "sales", {"moves": [dict(rel, to="gone.yaml")]}
        )


def test_adding_a_yaml_file_makes_a_single_file_view_a_combined_view(monkeypatch):
    import yaml

    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/sales/sales_semantic_view.yaml": _VIEW_SCHEMA,
            "Context/Semantic Views/other/other.yaml": _VIEW_METRICS,
        }
    )
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    result = send(action="add_view_file", name="finance", request_id=1)
    assert not result["ok"] and "name for the combined view" in result["error"]
    result = send(
        action="add_view_file", name="finance", combined_name="Other", request_id=2
    )
    assert not result["ok"] and "already exists" in result["error"]

    result = send(
        action="add_view_file", name="finance", combined_name="all", request_id=3
    )

    assert result["ok"] and result["data"] == {
        "view": "all",
        "file": "finance/finance_semantic_view.yaml",
    }
    # Each YAML file of a combined view is in its own folder: the view's own
    # file moves into a folder named after the view.
    folder = "Context/Semantic Views/all"
    assert sorted(p for p in lake.files if p.startswith("Context/Semantic Views/")) == [
        f"{folder}/finance/finance_semantic_view.yaml",
        f"{folder}/sales/sales_semantic_view.yaml",
        "Context/Semantic Views/other/other.yaml",
    ]
    new = yaml.safe_load(lake.files[f"{folder}/finance/finance_semantic_view.yaml"])
    assert (new["name"], new["version"]) == ("finance", sx._VIEW_YAML_VERSION)
    # The renamed view is the one edited from now on.
    result = send(action="add_view_file", name="hr", request_id=4)
    assert result["ok"] and result["data"]["view"] == "all"
    assert f"{folder}/hr/hr_semantic_view.yaml" in lake.files


def test_a_new_view_cant_take_the_folder_of_the_views_own_yaml_file(monkeypatch):
    root = "Context/Semantic Views"
    core = _VIEW_SCHEMA.replace("name: sales\n", "name: core\n", 1)
    lake = _FakeOneLake(files={f"{root}/sales/s.yaml": core})
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)
    before = dict(lake.files)

    result = send(
        action="add_view_file", name="Sales", combined_name="all", request_id=1
    )

    assert not result["ok"] and "moves into a 'sales' folder" in result["error"]
    assert lake.files == before  # Nothing was moved or renamed.


def test_adding_a_yaml_file_to_a_combined_view_keeps_its_name(monkeypatch):
    lake = _saved_view_lake()
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)

    # Both files already define a semantic view named 'sales'.
    result = send(action="add_view_file", name="Sales", request_id=1)
    assert not result["ok"] and "already defines" in result["error"]

    result = send(
        action="add_view_file", name="finance", combined_name="ignored", request_id=2
    )

    path = "Context/Semantic Views/sales/finance/finance_semantic_view.yaml"
    assert result["ok"] and result["data"]["view"] == "sales"
    assert path in lake.files
    assert not any("ignored" in p for p in lake.files)
    result = send(action="add_view_file", name="finance", request_id=3)
    assert not result["ok"] and "already has" in result["error"]
    # Once the file is deleted (its folder is left behind), it can be added again.
    del lake.files[path]
    result = send(action="add_view_file", name="finance", request_id=4)
    assert result["ok"] and path in lake.files


def test_view_object_names_must_be_unique_across_files():
    second = """
version: 0.2.0.dev0
name: finance
datasets:
  - name: Sales
    source: dbo.sales2
metrics:
  - name: total net sales
    expression:
      dialects:
        - dialect: DAX
          expression: "1"
"""
    import yaml

    merged = sx._merge_view_documents(
        [
            ("schema.yaml", yaml.safe_load(_VIEW_SCHEMA)),
            ("metrics.yaml", yaml.safe_load(_VIEW_METRICS)),
            ("finance/finance.yaml", yaml.safe_load(second)),
        ]
    )

    dupes = [i for i in merged["issues"] if "must be unique" in i["message"]]
    assert [(i["level"], i["message"], i["file"]) for i in dupes] == [
        (
            "error",
            "The dataset name 'sales' is used 2 times (finance/finance.yaml, "
            "schema.yaml); dataset names must be unique.",
            "finance/finance.yaml",
        ),
        (
            "error",
            "The metric name 'Total Net Sales' is used 2 times "
            "(finance/finance.yaml, metrics.yaml); metric names must be unique.",
            "finance/finance.yaml",
        ),
    ]


def test_relationships_on_the_same_columns_are_duplicates():
    second = """
version: 0.2.0.dev0
name: finance
relationships:
  - name: customers_to_sales
    from: Customers
    to: Sales
    from_columns: [Customer_ID]
    to_columns: [customer_id]
  - name: sales_to_customers_by_name
    from: sales
    to: customers
    from_columns: [customer_name]
    to_columns: [customer_id]
"""
    import yaml

    merged = sx._merge_view_documents(
        [
            ("schema.yaml", yaml.safe_load(_VIEW_SCHEMA)),
            ("finance/finance.yaml", yaml.safe_load(second)),
        ]
    )

    dupes = [i for i in merged["issues"] if "same columns" in i["message"]]
    assert dupes == [
        {
            "level": "error",
            "message": "Relationships 'sales_to_customers', 'customers_to_sales' "
            "all relate 'sales'[customer_id] and 'customers'[customer_id] "
            "(finance/finance.yaml, schema.yaml); only one relationship can use "
            "the same columns.",
            "file": "finance/finance.yaml",
            "object": {"type": "relationship", "name": "customers_to_sales"},
        }
    ]


def test_removing_a_yaml_file_makes_it_a_view_of_its_own(monkeypatch):
    read_payload = sx._semantic_view_payload
    root = "Context/Semantic Views"
    lake = _FakeOneLake(
        files={
            f"{root}/all/sales_semantic_view.yaml": _VIEW_SCHEMA,
            f"{root}/all/finance/finance_semantic_view.yaml": _VIEW_METRICS.replace(
                "name: sales\nmetrics", "name: finance\nmetrics"
            ),
            f"{root}/other/other.yaml": _VIEW_METRICS,
            f"{root}/notes": "x",
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    files = read_payload("ws", "lh", "all")["files"]
    assert {f["path"]: f.get("view_name") for f in files} == {
        "finance/finance_semantic_view.yaml": "finance",
        "sales_semantic_view.yaml": "sales",
    }
    widget, send = _view_explorer_widget(monkeypatch)
    send(action="open_view", workspace_id="ws-id", lakehouse_id="lh-id", view="all")
    finance = "finance/finance_semantic_view.yaml"
    before = dict(lake.files)

    # Neither a view folder nor a file is overwritten.
    for taken, what in (("Other", "semantic view"), ("notes", "file")):
        result = send(action="remove_view_file", file=finance, name=taken, request_id=1)
        assert not result["ok"] and f"A {what} named" in result["error"]
    assert lake.files == before

    result = send(action="remove_view_file", file=finance, name="finance", request_id=2)

    assert result["ok"] and result["data"] == {"view": "finance"}
    assert sorted(lake.files) == [
        f"{root}/all/sales_semantic_view.yaml",
        f"{root}/finance/finance_semantic_view.yaml",
        f"{root}/notes",
        f"{root}/other/other.yaml",
    ]
    # The emptied subfolder is removed with it.
    assert f"{root}/all/finance" not in lake.folders
    # A view with one YAML file isn't a combined view.
    result = send(
        action="remove_view_file",
        file="sales_semantic_view.yaml",
        name="sales",
        request_id=3,
    )
    assert not result["ok"] and "combined view" in result["error"]


def test_view_tables_marks_shortcuts(monkeypatch):
    lake = _FakeOneLake(
        shortcuts=["Tables/dbo/sales", "Tables/ext", "Tables/dbo/fresh", "Files/docs"],
        tables=["dbo.customers", "dbo.sales", "ext.orders"],
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    # 'Tables/ext' is a whole schema, or a dbo table without schemas.
    assert sx._lakehouse_shortcut_tables("ws", "lh") == {
        "dbo.sales",
        "dbo.fresh",
        "dbo.ext",
        "ext.*",
    }

    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(sx, "_onelake_request", lake)
    result = send(action="view_tables", request_id=1)
    # dbo.fresh is a shortcut not registered as a table yet.
    assert result["ok"] and result["data"]["items"] == [
        {"name": "dbo.customers", "shortcut": False},
        {"name": "dbo.fresh", "shortcut": True},
        {"name": "dbo.sales", "shortcut": True},
        {"name": "ext.orders", "shortcut": True},
    ]


def test_save_semantic_view_refuses_to_overwrite_changed_files(monkeypatch):
    lake = _saved_view_lake()
    monkeypatch.setattr(sx, "_onelake_request", lake)
    update = {
        "kind": "datasets",
        "file": "schema.yaml",
        "index": 0,
        "name": "sales",
        "values": {"description": "x"},
    }

    with pytest.raises(ValueError, match="changed after the view was loaded"):
        sx._save_semantic_view(
            "ws", "lh", "sales", {"updates": [update]}, {"schema.yaml": '"stale"'}
        )
    with pytest.raises(ValueError, match="has changed"):
        sx._save_semantic_view(
            "ws", "lh", "sales", {"updates": [dict(update, name="other")]}
        )
    assert (
        b"description: x" not in lake.files["Context/Semantic Views/sales/schema.yaml"]
    )


def test_failed_writes_keep_the_original_file(monkeypatch):
    path = "Context/Semantic Views/sales/schema.yaml"
    lake = _FakeOneLake(files={path: "version: 0.2.0.dev0\nname: sales\n"})
    original = lake.files[path]
    etag = lake.etag(path)

    def failing_append(method, workspace_id, path="", params=None, **kwargs):
        if (params or {}).get("action") == "append":
            return _FakeResponse(503)
        return lake(method, workspace_id, path, params, **kwargs)

    monkeypatch.setattr(sx, "_onelake_request", failing_append)
    with pytest.raises(ValueError, match="HTTP 503"):
        sx._onelake_write_file("ws", "lh", path, b"name: new\n", etag)
    assert lake.files == {path: original}

    monkeypatch.setattr(sx, "_onelake_request", lake)
    with pytest.raises(ValueError, match="changed by someone else"):
        sx._onelake_write_file("ws", "lh", path, b"name: new\n", '"stale"')
    assert lake.files == {path: original}

    sx._onelake_write_file("ws", "lh", path, b"name: new\n", etag)
    assert lake.files == {path: b"name: new\n"}


def test_crlf_view_files_are_read_with_lf_line_endings(monkeypatch):
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/v/v.yaml": "version: 0.2.0.dev0\r\nname: v\r\n",
            "SystemContext/Semantic Views/v/v.tmdl": _VIEW_TMDL.replace("\n", "\r\n"),
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    payload = sx._semantic_view_payload("ws", "lh", "v")

    tmdl = next(f for f in payload["files"] if f["language"] == "tmdl")
    assert "\r" not in tmdl["content"] and tmdl["content"].startswith("model Model\n")
    assert {d["name"] for d in payload["datasets"]} == {"sales", "customers", "date"}


def test_single_file_tmdl_marks_published_objects(monkeypatch):
    # A single .tmdl file nests everything in the model (as Fabric writes it).
    body = _VIEW_TMDL.split("\n", 2)[2]  # drop 'model Model' and its culture
    nested = "createOrReplace\n\tdatabase sales\n\t\tmodel Model\n" + "\n".join(
        "\t\t\t" + line if line else "" for line in body.split("\n")
    )
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/sales/schema.yaml": _VIEW_SCHEMA
            + "  - name: renamed_rel\n    from: customers\n    to: sales\n"
            "    from_columns: [customer_id]\n    to_columns: [net_amount]\n",
            "Context/Semantic Views/sales/metrics.yaml": _VIEW_METRICS,
            "SystemContext/Semantic Views/sales/sales.tmdl": nested,
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)
    monkeypatch.setattr(sx, "_lakehouse_table_columns", lambda *a: [])

    payload = sx._semantic_view_payload("ws", "lh", "sales")

    datasets = {d["name"]: d for d in payload["datasets"]}
    assert (
        datasets["sales"]["published"]
        and datasets["sales"]["columns_from"] == "published"
    )
    rels = {r["name"]: r["published"] for r in payload["relationships"]}
    assert rels == {"sales_to_customers": True, "renamed_rel": False}
    metrics = {m["name"]: m["published"] for m in payload["metrics"]}
    assert metrics == {"Total Net Sales": True, "SQL only": False}


def test_publish_semantic_view_calls_the_publish_api(monkeypatch):
    from sempy_labs.semantic_model import _semantic_view as sv

    calls = []
    result = {
        "semanticModel": {"referenceType": "ById", "itemId": "sm-id"},
        "warnings": [
            {
                "code": "W1",
                "message": "Omitted",
                "sourcePath": "m.yaml",
                "line": 3,
            }
        ],
    }

    monkeypatch.setattr(sv, "resolve_workspace_name_and_id", lambda w: ("WS", "ws-id"))
    monkeypatch.setattr(
        sv,
        "resolve_lakehouse_name_and_id",
        lambda lakehouse, workspace: ("LH", "lh-id"),
    )
    monkeypatch.setattr(sv, "_base_api", lambda **kw: calls.append(kw) or result)

    assert sx._publish_view("ws-id", "lh-id", "sales/view") == ["Omitted (m.yaml:3)"]
    assert calls[0]["request"] == (
        "/v1/workspaces/ws-id/lakehouses/lh-id/semanticViews/sales%2Fview/publish?beta=True"
    )
    assert (calls[0]["method"], calls[0]["client"]) == ("post", "fabric_sp")
    assert calls[0]["lro_return_json"] and 202 in calls[0]["status_codes"]


def _explorer_without_a_model(monkeypatch, workspaces, error=""):
    import IPython.display
    import sempy_labs._helper_functions as hf
    import sempy_labs._ui_components as ui

    shown = []
    # What the browser receives as initial state, before any comm round trip.
    monkeypatch.setattr(
        IPython.display,
        "display",
        lambda w: shown.append((w, dict(w.get_state()))),
    )
    monkeypatch.setattr(
        hf, "resolve_workspace_name_and_id", lambda w: ("Current", "ws-cur")
    )
    monkeypatch.setattr(
        ui, "_list_picker_workspaces_checked", lambda *a: (workspaces, error)
    )
    monkeypatch.setattr(
        ui, "list_picker_datasets", lambda ws, *a: [{"id": "d1", "name": f"{ws} m"}]
    )
    sx.semantic_explorer()
    return shown[0]


def test_explorer_seeds_all_workspaces_before_display(monkeypatch):
    workspaces = [
        {"id": "ws-a", "name": "Alpha"},
        {"id": "ws-cur", "name": "Current"},
    ]
    _, state = _explorer_without_a_model(monkeypatch, workspaces)

    assert state["available_workspaces"] == workspaces
    assert state["workspaces_loaded"] is True
    assert state["available_datasets"] == [{"id": "d1", "name": "ws-cur m"}]
    assert state["status"] == {}


def test_explorer_reports_why_the_workspaces_could_not_be_listed(monkeypatch):
    current = [{"id": "ws-cur", "name": "Current"}]
    _, state = _explorer_without_a_model(monkeypatch, current, "Fabric REST API: 401")

    assert state["available_workspaces"] == current
    # Not loaded, so the picker asks again when it is opened.
    assert state["workspaces_loaded"] is False
    assert state["status"]["kind"] == "error"
    assert "Fabric REST API: 401" in state["status"]["message"]


def _view_explorer_widget(monkeypatch):
    import IPython.display
    import sempy_labs._helper_functions as hf
    import sempy_labs._ui_components as ui

    shown = []
    monkeypatch.setattr(IPython.display, "display", shown.append)
    monkeypatch.setattr(hf, "resolve_workspace_name_and_id", lambda w: ("WS", "ws-id"))
    monkeypatch.setattr(
        hf, "resolve_lakehouse_name_and_id", lambda *a, **k: ("LH", "lh-id")
    )
    monkeypatch.setattr(ui, "run_widget_task", lambda fn, args: fn(*args))
    monkeypatch.setattr(ui, "_list_picker_workspaces_checked", lambda *a: ([], ""))
    monkeypatch.setattr(ui, "list_picker_datasets", lambda *a: [])
    monkeypatch.setattr(sx, "_semantic_view_payload", lambda *a: {"view": {}})
    sx.semantic_explorer()
    widget = shown[0]

    def send(**data):
        widget.pending_action = data
        widget.run += 1
        return widget.result

    send(action="open_view", workspace_id="ws-id", lakehouse_id="lh-id", view="sales")
    return widget, send


def test_batched_actions_run_once_each_in_order(monkeypatch):
    calls = []
    widget, send = _view_explorer_widget(monkeypatch)
    monkeypatch.setattr(
        sx, "_list_semantic_views", lambda ws, lh, **kw: calls.append(lh) or []
    )

    def batch(client, *seqs):
        widget.pending_action = {
            "action": "batch",
            "client": client,
            "actions": [
                {
                    "seq": s,
                    "action": "list_views",
                    "workspace_id": "ws",
                    "lakehouse_id": f"lh{s}",
                    "request_id": s,
                }
                for s in seqs
            ],
        }
        widget.run += 1

    # Jupyter merged the update carrying 1 into the one carrying 1-3.
    batch("a", 3, 1, 2)
    assert calls == ["lh1", "lh2", "lh3"]
    assert widget.action_ack == {"a": 3}
    # Unacknowledged actions are resent: only the new one runs.
    batch("a", 2, 3, 4)
    assert calls == ["lh1", "lh2", "lh3", "lh4"]
    # Another view of the widget numbers its actions on its own.
    batch("b", 1)
    assert calls[-1] == "lh1" and widget.action_ack == {"a": 4, "b": 1}
    # Single (unbatched) actions still work.
    assert send(action="list_views", workspace_id="ws", lakehouse_id="x", request_id=9)[
        "ok"
    ]
    assert calls[-1] == "x"


def test_view_eligibility_scan_finds_direct_lake_on_lakehouse_models(monkeypatch):
    import sempy_labs._helper_functions as hf

    widget, send = _view_explorer_widget(monkeypatch)

    def base_api(request, **kwargs):
        if "ws-b" in request:
            raise RuntimeError("403 Forbidden")
        return [
            {"value": [{"id": "m2", "displayName": "sales"}]},
            {"value": [{"id": "m1", "displayName": "Finance"}]},
        ]

    monkeypatch.setattr(hf, "_base_api", base_api)
    # Expanding a workspace in the tree lists its semantic models (by name).
    browsed = send(action="sve_browse", workspace_id="ws-b", request_id=1)
    assert browsed["data"] == {
        "models": [],
        "errors": [{"workspace_id": "ws-b", "error": "403 Forbidden"}],
    }
    # Chosen semantic models (from any workspaces) are deduplicated and
    # limited to 20.
    chosen = [{"id": "m1", "name": "A", "workspace_id": "ws-a"}] * 2
    assert send(action="sve_models", models=chosen, request_id=10)["data"] == {
        "models": [{"id": "m1", "name": "A", "workspace_id": "ws-a"}],
        "errors": [],
    }
    twenty_one = [{"id": f"m{i}", "workspace_id": f"ws{i % 3}"} for i in range(21)]
    too_many = send(action="sve_models", models=twenty_one, request_id=11)
    assert not too_many["ok"] and "up to 20" in too_many["error"]
    assert not send(action="sve_models", models=[], request_id=13)["ok"]
    browsed = send(action="sve_browse", workspace_id="ws-a", request_id=12)
    assert [m["id"] for m in browsed["data"]["models"]] == ["m1", "m2"]

    requests = []

    import pandas as pd
    import sempy.fabric

    nan = float("nan")
    # EVALUATE INFO.VIEW.TABLES() rows: name, storage mode, calculation group
    # precedence, expression (calculated tables).
    tables = {
        "Finance": [("Sales", "Direct Lake", nan, ""), ("Budget", "Import", nan, ""),
                    ("Calc", "Import", nan, "ROW(\"x\", 1)"), ("Time intel", "Import", 1.0, "")],
        "sales": [("Sales", "Direct Lake", nan, "")],
        "Imported": [("Sales", "Import", nan, "")],
    }  # fmt: skip
    queries = []

    def evaluate_dax(dataset, dax_string, workspace=None, **kwargs):
        queries.append((dataset, dax_string, workspace))
        columns = [
            "[Name]",
            "[StorageMode]",
            "[CalculationGroupPrecedence]",
            "[Expression]",
        ]
        return pd.DataFrame(tables[dataset], columns=columns)

    monkeypatch.setattr(sempy.fabric, "evaluate_dax", evaluate_dax)
    monkeypatch.setattr(
        sempy.fabric, "create_tom_server", lambda **kw: pytest.fail("TOM was used")
    )

    def item(i, t, n):
        return {"id": i, "type": t, "displayName": n, "workspaceId": "ws-a"}

    relations = {
        # Through its SQL analytics endpoint, which belongs to the lakehouse.
        "m1": {"items": [item("EP", "SQLEndpoint", "Lake"), item("LH", "Lakehouse", "Lake"),
                         item("NB", "Notebook", "Load")],
               "relations": [{"itemId": "m1", "dependentOnItemId": "EP", "relationType": "Association"},
                             {"itemId": "LH", "dependentOnItemId": "EP", "relationType": "CascadeDelete"},
                             {"itemId": "NB", "dependentOnItemId": "LH", "relationType": "Association"}],
               "workspaces": [{"id": "ws-a", "displayName": "A"}]},
        "m2": {"items": [item("LH", "Lakehouse", "Lake")],
               "relations": [{"itemId": "m2", "dependentOnItemId": "LH", "relationType": "Association"}],
               "workspaces": [{"id": "ws-a", "displayName": "A"}]},
    }  # fmt: skip

    def relations_api(request, **kwargs):
        requests.append(request)
        model_id = request.split("/items/")[1].split("/")[0]
        return types.SimpleNamespace(json=lambda: relations[model_id])

    monkeypatch.setattr(hf, "_base_api", relations_api)
    views = []
    monkeypatch.setattr(
        sx,
        "_list_semantic_views",
        lambda ws, lh: views.append(lh) or [{"name": "Sales"}],
    )

    def analyze(model_id, name):
        return send(
            action="sve_model",
            workspace_id="ws-a",
            workspace_name="A",
            dataset_id=model_id,
            name=name,
            request_id=20,
        )["data"]

    eligible = analyze("m1", "Finance")
    assert eligible["status"] == "eligible"
    assert (eligible["direct_lake_tables"], eligible["other_tables"]) == (1, 1)
    assert [(s["id"], s["type"], s["workspace_name"]) for s in eligible["sources"]] == [
        ("LH", "Lakehouse", "A")
    ]
    assert eligible["notes"] == [
        "1 table in Import mode isn't Direct Lake.",
        "It reads the lakehouse through its SQL analytics endpoint.",
    ]
    # The model a semantic view publishes (its name, in the lakehouse's
    # workspace) isn't eligible; the lakehouse's views are read once a scan.
    assert analyze("m2", "sales")["status"] == "view_model"
    assert views == ["LH"]
    # An import model's upstream relations aren't read.
    assert analyze("m3", "Imported")["status"] == "ineligible"
    # Storage modes come from one DAX query per model, by workspace and model
    # name (nothing to resolve); each Direct Lake model then costs one REST
    # call, with no item, workspace or internal metadata lookups.
    assert queries == [
        ("Finance", "EVALUATE INFO.VIEW.TABLES()", "A"),
        ("sales", "EVALUATE INFO.VIEW.TABLES()", "A"),
        ("Imported", "EVALUATE INFO.VIEW.TABLES()", "A"),
    ]
    assert requests == [
        "/v1/workspaces/ws-a/items/m1/relations/upstream?beta=True",
        "/v1/workspaces/ws-a/items/m2/relations/upstream?beta=True",
    ]


def _src(name, kind):
    return {"id": name, "name": name, "type": kind, "workspace_id": "", "workspace_name": "", "sql_endpoint": False}  # fmt: skip


@pytest.mark.parametrize(
    "storage, sources, error, status, expected",
    [
        ({"other_tables": ["T"], "other_modes": ["Import"]}, [], "", "ineligible", "doesn't use Direct Lake (Import mode)"),
        ({"direct_lake_tables": ["T"]}, [_src("WH", "Warehouse")], "", "ineligible", "uses the WH warehouse, not a lakehouse"),
        ({"direct_lake_tables": ["T"]}, [_src("DB", "MirroredDatabase")], "", "ineligible", "the DB mirrored database"),
        ({"direct_lake_tables": ["T"]}, [], "403 Forbidden", "unverified", "couldn't be read: 403 Forbidden"),
        ({"direct_lake_tables": ["T"]}, [], "", "unverified", "No upstream item"),
        ({"direct_lake_tables": ["T"]}, [_src("EP", "SQLEndpoint")], "", "unverified", "SQL analytics endpoint"),
    ],
)  # fmt: skip
def test_view_eligibility_explains_why_a_model_isnt_eligible(
    storage, sources, error, status, expected
):
    result = sx._classify_view_eligibility(storage, sources, error)
    assert result["status"] == status
    assert expected in result["reason"]


def _step_states(status):
    return {s["id"]: s["state"] for s in status.get("steps") or []}


def test_format_dax_formats_all_expressions_in_one_call(monkeypatch):
    import sempy_labs._daxformatter as daxformatter

    calls = []

    def _format(expressions, metadata=None):
        calls.append((list(expressions), metadata))
        return [e.upper() for e in expressions][: 1 if len(calls) > 1 else None]

    monkeypatch.setattr(daxformatter, "_format_dax", _format)
    widget, send = _view_explorer_widget(monkeypatch)

    result = send(
        action="format_dax",
        expressions=["sum(a)", "max(b)"],
        names=["A", "B"],
        request_id=1,
    )

    assert result["ok"] and result["data"]["formatted"] == ["SUM(A)", "MAX(B)"]
    assert calls == [
        (
            ["sum(a)", "max(b)"],
            [{"name": "A", "type": "measures"}, {"name": "B", "type": "measures"}],
        )
    ]
    # A partial result is an error rather than misaligned expressions.
    result = send(action="format_dax", expressions=["x", "y"], names=[], request_id=2)
    assert not result["ok"] and "incomplete" in result["error"]


def test_publishing_a_view_refreshes_its_semantic_model(monkeypatch):
    from sempy_labs import _refresh_semantic_model as rsm

    calls, seen = [], []
    monkeypatch.setattr(
        sx, "_publish_view", lambda *a: calls.append(("publish", a)) or []
    )

    def _refresh(**kw):
        calls.append(("refresh", kw))
        seen.append(_step_states(widget.status))

    monkeypatch.setattr(rsm, "refresh_semantic_model", _refresh)
    widget, send = _view_explorer_widget(monkeypatch)

    result = send(action="save_view", changes={}, publish=True, request_id=1)

    assert result["ok"] and result["data"]["published"]
    assert calls == [
        ("publish", ("ws-id", "lh-id", "sales")),
        ("refresh", {"dataset": "sales", "workspace": "ws-id"}),
    ]
    # The status bar shows the progress from one step to the next.
    assert seen == [{"publish": "done", "refresh": "active"}]
    assert widget.status["kind"] == "success"
    assert _step_states(widget.status) == {"publish": "done", "refresh": "done"}


def test_view_model_refresh_failure_is_reported_and_skipped_if_not_published(
    monkeypatch,
):
    refreshes = []

    def _fail(*a):
        refreshes.append(a)
        raise RuntimeError("boom")

    monkeypatch.setattr(sx, "_refresh_view_model", _fail)
    monkeypatch.setattr(sx, "_publish_view", lambda *a: [])
    widget, send = _view_explorer_widget(monkeypatch)
    send(action="save_view", changes={}, publish=True, request_id=1)
    assert widget.status["kind"] == "error"
    assert (
        "Refreshing the 'sales' semantic model failed: boom" in widget.status["message"]
    )

    def _publish_fails(*a):
        raise RuntimeError("bad yaml")

    monkeypatch.setattr(sx, "_publish_view", _publish_fails)
    refreshes.clear()
    send(action="save_view", changes={}, publish=True, request_id=2)
    assert refreshes == []
    assert "Publishing failed: bad yaml" in widget.status["message"]
    assert _step_states(widget.status) == {"publish": "error", "refresh": "skipped"}

    def _save_fails(*a):
        raise RuntimeError("etag mismatch")

    monkeypatch.setattr(sx, "_save_semantic_view", _save_fails)
    result = send(
        action="save_view", changes={"description": "x"}, publish=True, request_id=3
    )
    assert not result["ok"]
    assert _step_states(widget.status) == {
        "save": "error",
        "publish": "skipped",
        "refresh": "skipped",
    }
    assert "Saving failed: etag mismatch" in widget.status["message"]


def test_saved_changes_which_are_not_published_are_reported(monkeypatch):
    metrics = _VIEW_METRICS.replace(
        "\"SUM('sales'[net_amount])\"", "\"SUM('sales'[net_amount]) * 2\""
    )
    schema = _VIEW_SCHEMA.replace("One row per sales line.", "One row per line.")
    # The relationship now goes the other way round.
    schema = schema.replace(
        "    from: sales\n    to: customers", "    from: customers\n    to: sales"
    )
    lake = _FakeOneLake(
        files={
            "Context/Semantic Views/sales/schema.yaml": schema,
            "Context/Semantic Views/sales/metrics.yaml": metrics,
            "SystemContext/Semantic Views/sales/sales.tmdl": _VIEW_TMDL.replace(
                "\t\tformatString: #,0.00\n",
                "\t\tformatString: #,0.00\n\n\tmeasure Removed = 1\n",
            ),
        }
    )
    monkeypatch.setattr(sx, "_onelake_request", lake)

    payload = sx._semantic_view_payload("ws", "lh", "sales")

    def status(items, name):
        o = next(i for i in items if i["name"] == name)
        return o["published"], o["publish_state"], o["publish_diff"]

    assert status(payload["metrics"], "Total Net Sales") == (
        True,
        "changed",
        ["expression"],
    )
    assert status(payload["metrics"], "SQL only") == (False, "missing", [])
    assert status(payload["datasets"], "sales") == (True, "changed", ["description"])
    assert status(payload["datasets"], "customers") == (True, "published", [])
    assert status(payload["relationships"], "sales_to_customers") == (
        True,
        "changed",
        ["from / to"],
    )
    # The view description isn't in the published model either.
    assert payload["view"]["publish_diff"] == ["description"]
    assert payload["view"]["unpublished_count"] == 5
    assert any("Metric 'Removed'" in i["message"] for i in payload["issues"])


def test_dax_layout_differences_are_not_unpublished_changes():
    assert sx._same_dax("SUM('sales'[net_amount])", "SUM(\n\t'sales'[net_amount]\n)")
    assert sx._same_dax("[A] + [B]", "[A]+[B]")
    assert not sx._same_dax("SUM('sales'[net_amount])", "SUM('sales'[amount])")
    # Whitespace inside string literals and quoted or bracketed names counts.
    assert not sx._same_dax('"a - b"', '"a-b"')
    assert not sx._same_dax('"A  B"', '"A B"')
    assert not sx._same_dax("SUM('my  sales'[x])", "SUM('my sales'[x])")
    assert not sx._same_dax("[Net  Amount]", "[Net Amount]")
    assert sx._same_dax('IF( [A] > 0 , "a - b" )', 'IF([A]>0,\n  "a - b")')
    assert sx._same_dax('"say ""hi  there"""', '"say ""hi  there"""')
    assert not sx._same_dax('"say ""hi  there"""', '"say ""hi there"""')
    # A line comment ends at the line break.
    assert sx._same_dax("[A] -- don't\n+ [B]", "[A]  --  don't\n  + [B]")
    assert not sx._same_dax("[A] -- note\n+ [B]", "[A] -- note + [B]")


def test_refresh_manager_sidebar_runs_on_the_explorers_prefixed_traits(monkeypatch):
    import traitlets
    from sempy_labs.semantic_model import _refresh_manager as rm

    traits = {
        f"rm_{name}": trait
        for name, trait in rm._refresh_manager_traits(traitlets).items()
        if name != "dark_mode"
    }
    host = type(
        "Host", (traitlets.HasTraits,), {"dark_mode": traitlets.Bool(True), **traits}
    )()
    view = sx._PrefixedTraits(host, "rm_", ("dark_mode",))
    ids = dict.fromkeys(
        ("workspace_id", "workspace_name", "dataset_id", "dataset_name"), ""
    )
    handle, connect = rm._refresh_manager_controller(view, ids)
    loaded = []
    monkeypatch.setattr(
        rm,
        "_get_refresh_objects",
        lambda ds, ws: loaded.append((ds, ws)) or [{"name": "Sales"}],
    )
    model = {
        "workspace_id": "ws1",
        "dataset_id": "ds1",
        "workspace_name": "WS",
        "dataset_name": "Sales",
    }

    # Following the explorer's model before the sidebar is opened loads nothing.
    connect(model, load=False)
    assert (host.rm_connected, host.rm_dataset_name, host.rm_workspace_id) == (
        True,
        "Sales",
        "ws1",
    )
    assert loaded == []

    handle({"action": "load_objects"})
    assert loaded == [("ds1", "ws1")]
    assert (host.rm_objects, host.rm_objects_version) == ([{"name": "Sales"}], 1)
    # The sidebar follows the explorer's theme.
    assert view.dark_mode is True


def _prefixed_host(prefix, traits):
    import traitlets

    host = type(
        "Host",
        (traitlets.HasTraits,),
        {
            "dark_mode": traitlets.Bool(True),
            **{prefix + n: t for n, t in traits.items()},
        },
    )()
    return host, sx._PrefixedTraits(host, prefix, ("dark_mode",))


def test_lineage_view_loads_only_once_opened_and_follows_the_model(monkeypatch):
    import traitlets
    import sempy.fabric as fabric
    import sempy_labs._helper_functions as hf
    from sempy_labs.semantic_model import _lineage_view as lv

    calls = []

    def relations(item, workspace):
        calls.append(item)
        return {
            "items": [{"id": "r1", "type": "Report", "displayName": "Sales report"}],
            "relations": [{"itemId": "r1", "dependentOnItemId": item}],
        }

    monkeypatch.setattr(hf, "get_downstream_relations", relations)
    monkeypatch.setattr(fabric, "list_reports", lambda workspace: 1 / 0)
    host, view = _prefixed_host("lv_", lv._lineage_view_traits(traitlets))
    on_run, follow_model = lv._lineage_view_attach(
        view, "WS", "ws1", "Sales", "ds1", load=False
    )
    host.observe(on_run, names=["lv_run"])

    # Embedded, nothing is fetched until the view asks for its reports.
    assert calls == [] and host.lv_connected and not host.lv_loaded
    follow_model("WS", "ws1", "Finance", "ds2")
    assert calls == [] and host.lv_dataset_id == "ds2"

    host.lv_pending_action = {"action": "load"}
    host.lv_run += 1
    assert calls == ["ds2"] and host.lv_loaded
    assert [r["name"] for r in host.lv_reports] == ["Sales report"]

    # Once used, it reloads when the explorer opens another model.
    follow_model("WS", "ws1", "Sales", "ds1")
    assert calls == ["ds2", "ds1"] and host.lv_loaded
    assert (host.lv_dataset_name, host.lv_analyzed) == ("Sales", False)


def test_find_unused_objects_follows_the_explorers_model(monkeypatch):
    import traitlets
    from sempy_labs.semantic_model import _find_unused_objects as fuo

    detected = []
    monkeypatch.setattr(
        fuo,
        "_list_downstream_reports",
        lambda ds, ws: detected.append(ds)
        or [{"id": "r1", "name": "R", "workspace": "WS"}],
    )
    host, view = _prefixed_host("fuo_", fuo._fuo_traits(traitlets))
    on_run, follow_model = fuo._fuo_attach(view, "Sales", "ds1", "WS", "ws1")
    host.observe(on_run, names=["fuo_run"])
    assert (host.fuo_screen, host.fuo_connected) == ("config", True)

    host.fuo_pending_action = {"action": "detect_reports"}
    host.fuo_run += 1
    assert detected == ["ds1"] and host.fuo_reports_checked
    host.fuo_has_results = True
    host.fuo_screen = "results"

    # The same model (e.g. after a save) keeps the results on screen.
    follow_model("WS", "ws1", "Sales", "ds1")
    assert host.fuo_screen == "results" and host.fuo_has_results

    # Another model starts over, with its own downstream reports.
    follow_model("WS", "ws1", "Finance", "ds2")
    assert (host.fuo_screen, host.fuo_has_results, host.fuo_dataset_name) == (
        "config",
        False,
        "Finance",
    )
    assert detected == ["ds1", "ds2"] and host.fuo_reports_checked


def test_direct_lake_migration_starts_afresh_on_the_explorers_model(monkeypatch):
    import traitlets
    import sempy_labs.tom
    from sempy_labs.semantic_model import _direct_lake_migration as dlm

    listed = []
    monkeypatch.setattr(
        dlm,
        "_list_picker_workspaces",
        lambda ws_id, ws_name: listed.append(ws_id) or [{"id": "ws1", "name": "WS"}],
    )

    def offline(**kwargs):
        raise RuntimeError("offline")

    monkeypatch.setattr(sempy_labs.tom, "connect_semantic_model", offline)
    host, view = _prefixed_host("dlm_", dlm._dl_migration_traits(traitlets))
    on_run, follow_model = dlm._dl_migration_attach(
        view, "WS", "ws1", "Sales", "ds1", load=False
    )
    host.observe(on_run, names=["dlm_run"])

    # Embedded, nothing is fetched until the wizard is shown.
    assert listed == [] and host.dlm_connected
    assert host.dlm_new_model_name == "Sales (Direct Lake)"

    host.dlm_new_model_name = "Edited"
    host.dlm_screen = "preview"
    for _ in range(2):
        host.dlm_pending_action = {
            "action": "analyze",
            "reset": True,
            "include_workspaces": True,
        }
        host.dlm_run += 1
    # The workspaces are loaded once; each showing starts the wizard over.
    assert listed == ["ws1"]
    assert (host.dlm_screen, host.dlm_new_model_name) == (
        "analyze",
        "Sales (Direct Lake)",
    )
    assert "offline" in host.dlm_status["message"]

    follow_model("WS 2", "ws2", "Finance", "ds2")
    assert (host.dlm_dataset_id, host.dlm_target_workspace_id) == ("ds2", "ws2")
    assert host.dlm_new_model_name == "Finance (Direct Lake)"
    assert host.dlm_connect_done == 1


def test_new_cultures_are_validated_and_functions_need_level_1702(
    fake_clr, monkeypatch
):
    known = {"de-de": "de-DE", "fr-fr": "fr-FR"}

    def culture_info(name):
        if name.lower() not in known:
            raise ValueError(name)
        return types.SimpleNamespace(Name=known[name.lower()])

    monkeypatch.setattr(
        sys.modules["System"],
        "Globalization",
        types.SimpleNamespace(
            CultureInfo=types.SimpleNamespace(GetCultureInfo=culture_info)
        ),
        raising=False,
    )
    fake_clr.Culture = lambda: _Obj("Culture", ObjectTranslations=_Coll())
    model = _build_model()

    sx._apply_changes(_tom(model), [{"type": "culture", "name": "de-de"}], [], [])
    assert [c.Name for c in model.Cultures] == ["fr-FR", "de-DE"]
    for name, error in (("xx_YY", "not a valid culture"), ("FR-fr", "already has")):
        with pytest.raises(ValueError, match=error):
            sx._apply_changes(_tom(model), [{"type": "culture", "name": name}], [], [])

    function = {"type": "function", "name": "AddOne"}
    with pytest.raises(ValueError, match="compatibility level 1702"):
        sx._apply_changes(_tom(model), [function], [], [])
    upgrade = dict(function, props={"upgradeCompatibility": True})
    sx._apply_changes(_tom(model), [upgrade], [], [])
    assert model.Database.CompatibilityLevel == 1702
    assert model.Functions["AddOne"].Expression == "() => BLANK()"


class _NoQuiet:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_vertipaq_state_is_json_safe_and_lists_delta_tables(monkeypatch):
    import pandas as pd
    from sempy_labs.semantic_model import _vertipaq_analyzer as va

    def fake_vertipaq(dataset, workspace, read_stats_from_data, visualize):
        assert (dataset, workspace, visualize) == ("ds", "ws", False)
        partitions = pd.DataFrame(
            [
                {
                    "Table Name": "Sales",
                    "Partition Name": "Sales",
                    "Mode": "DirectLake",
                    "Source Type": "Lakehouse",
                    "Source Name": "LH",
                    "Source Workspace": "WS",
                    "Source Schema Name": "dbo",
                    "Source Table Name": "sales",
                },
                {
                    "Table Name": "Dates",
                    "Partition Name": "Dates",
                    "Mode": "Import",
                    "Source Type": None,
                    "Source Name": None,
                    "Source Workspace": None,
                    "Source Schema Name": None,
                    "Source Table Name": None,
                },
            ]
        )
        columns = pd.DataFrame(
            [
                {
                    "Table Name": "Sales",
                    "Column Name": "Amount",
                    "Temperature": float("nan"),
                    "Last Accessed": pd.Timestamp("2026-11-26 10:00"),
                    "Is Resident": True,
                }
            ]
        )
        model = pd.DataFrame([{"Dataset Name": "M", "Total Size": 10}])
        return {"Model Summary": model, "Partitions": partitions, "Columns": columns}

    monkeypatch.setattr(va, "vertipaq_analyzer", fake_vertipaq)
    monkeypatch.setattr(sx, "_QuietTool", _NoQuiet)

    state = sx._vertipaq_state("ds", "ws")

    json.dumps(state, allow_nan=False)
    assert state["model"] == {"Dataset Name": "M", "Total Size": 10}
    assert state["columns"][0]["Temperature"] is None
    assert state["columns"][0]["Last Accessed"].startswith("2026-11-26T10:00")
    assert state["tables"] == []
    assert [t["deltaTableName"] for t in state["delta_tables"]] == ["dbo.sales"]


def test_backup_files_and_restore_across_workspaces(monkeypatch):
    from sempy_labs import _clear_cache, _helper_functions

    class _Path:
        def __init__(self, name, is_directory=False):
            self.name, self.is_directory = name, is_directory
            self.content_length, self.last_modified = 42, None

    class _FileSystem:
        def get_paths(self, path, recursive):
            if path == "Empty WS":
                raise type(
                    "ResourceNotFoundError", (Exception,), {"status_code": 404}
                )()
            return [
                _Path(f"{path}/Sales.abf"),
                _Path(f"{path}/Old", True),
                _Path(f"{path}/Old/HR.ABF"),
                _Path(f"{path}/notes.txt"),
            ]

    client = types.SimpleNamespace(get_file_system_client=lambda name: _FileSystem())
    monkeypatch.setattr(_helper_functions, "_get_adls_client", lambda account: client)
    names = {"ws1": "Sales WS", "ws2": "Empty WS"}
    monkeypatch.setattr(
        _helper_functions, "resolve_workspace_name_and_id", lambda ws: (names[ws], ws)
    )
    monkeypatch.setattr(sx, "_QuietTool", _NoQuiet)

    files = sx._backup_files("https://MyStore.dfs.core.windows.net", "ws1")
    assert [f["name"] for f in files] == ["Old/HR.ABF", "Sales.abf"]
    assert sx._backup_files("mystore", "ws2") == []
    assert sx._backup_file_name(" Old/HR.ABF ") == "Old/HR.ABF"
    assert sx._backup_file_name("My Model") == "My Model.abf"
    with pytest.raises(ValueError, match="storage account"):
        sx._backup_files("not a name!", "ws1")

    calls = []
    monkeypatch.setattr(
        _clear_cache,
        "copy_semantic_model_backup_file",
        lambda **kw: calls.append(("copy", kw)),
    )
    monkeypatch.setattr(
        _clear_cache,
        "restore_semantic_model",
        lambda **kw: calls.append(("restore", kw)),
    )
    result = sx._restore_model(
        {
            "storage_account": "mystore",
            "source_workspace_id": "ws1",
            "target_workspace_id": "ws2",
            "file": "Sales",
            "dataset": " Sales Copy ",
        }
    )

    assert [c[0] for c in calls] == ["copy", "restore"]
    assert calls[0][1]["source_workspace"] == "Sales WS"
    assert calls[0][1]["target_workspace"] == "Empty WS"
    assert calls[1][1]["dataset"] == "Sales Copy"
    assert calls[1][1]["file_path"] == "Sales.abf"
    assert calls[1][1]["workspace"] == "ws2"
    assert result["message"].endswith("Restored 'Sales Copy' from 'Sales.abf'.")


def _report_part(path, node):
    import base64

    return {
        "path": path,
        "payload": base64.b64encode(json.dumps(node).encode("utf-8")).decode("utf-8"),
    }


def _visual_query():
    src = {"SourceRef": {"Source": "s"}}
    return {
        "From": [{"Name": "s", "Entity": "Sales"}, {"Name": "d", "Entity": "Date"}],
        "Select": [
            {"Column": {"Expression": src, "Property": "Amount"}},
            {"Measure": {"Expression": src, "Property": "Total"}},
            {"Measure": {"Expression": src, "Property": "Report only"}},
            {
                "HierarchyLevel": {
                    "Expression": {
                        "Hierarchy": {
                            "Expression": {"SourceRef": {"Source": "d"}},
                            "Hierarchy": "Calendar",
                        }
                    },
                    "Level": "Year",
                }
            },
        ],
    }


def _report_parts():
    return [
        _report_part("definition/pages/p/visuals/v/visual.json", _visual_query()),
        _report_part(
            "definition/reportExtensions.json",
            {"entities": [{"name": "Sales", "measures": [{"name": "Report only"}]}]},
        ),
    ]


@pytest.mark.parametrize(
    "objects, expected",
    [
        # A table matches every reference to an object in it.
        (
            [{"objectType": "Table", "name": "sales"}],
            {"Amount", "Total", "Report only"},
        ),
        ([{"objectType": "Column", "table": "Sales", "name": "Amount"}], {"Amount"}),
        # Measures are model-wide; the report's own measures never match.
        ([{"objectType": "Measure", "table": "Other", "name": "Total"}], {"Total"}),
        ([{"objectType": "Measure", "name": "Report only"}], set()),
        # A hierarchy matches references to its levels.
        ([{"objectType": "Hierarchy", "table": "Date", "name": "Calendar"}], {"Year"}),
        ([{"objectType": "Column", "table": "Sales", "name": "Qty"}], set()),
    ],
)
def test_report_impact_matches_the_references_to_changed_objects(objects, expected):
    from sempy_labs.semantic_model._lineage_view import _report_impact_matches

    matches = _report_impact_matches(_report_parts(), objects)

    assert {m["name"] for m in matches} == expected


def test_report_fixes_rewrite_the_references_to_a_renamed_object(monkeypatch):
    import base64
    import sempy_labs._helper_functions as hf
    from sempy_labs.semantic_model import _lineage_view as lv

    calls = []

    def _api(request, **kw):
        calls.append((request, kw))
        if request.endswith("/getDefinition"):
            return {"definition": {"parts": _report_parts()}}
        return 200

    monkeypatch.setattr(hf, "_base_api", _api)
    lv._apply_fixes_to_report(
        "r1",
        "ws1",
        [
            {
                "objectType": "Column",
                "oldTable": "Sales",
                "oldName": "Amount",
                "oldHierarchy": "",
                "newTable": "Sales",
                "newName": "Net amount",
                "newHierarchy": "",
            }
        ],
    )

    request, kw = calls[-1]
    assert request == "/v1/workspaces/ws1/reports/r1/updateDefinition"
    parts = kw["payload"]["definition"]["parts"]
    visual = json.loads(base64.b64decode(parts[0]["payload"]))
    assert visual["Select"][0]["Column"]["Property"] == "Net amount"
    assert (
        lv._report_impact_matches(
            parts, [{"objectType": "Column", "table": "Sales", "name": "Amount"}]
        )
        == []
    )


def _table_creation_tom(fake_clr):
    refreshed = []

    def table():
        t = _Obj(
            "Table",
            Columns=_Coll(),
            Measures=_Coll(),
            Hierarchies=_Coll(),
            Partitions=_Coll(),
            CalculationGroup=None,
            Description="",
            IsHidden=False,
        )
        t.RequestRefresh = lambda kind: refreshed.append((t.Name, kind))
        return t

    class _CalculatedColumn(_Obj):
        ExpressionContext = None

        def __init__(self):
            super().__init__("Column", Type="Calculated", SortByColumn=None)

    fake_clr.Table = table
    fake_clr.CalculatedColumn = _CalculatedColumn
    fake_clr.DataColumn = lambda: _Obj("Column", DataType=None, SortByColumn=None)
    fake_clr.ExpressionContext = _EnumType(
        "ExpressionContext", ["Standard", "UserContext"]
    )
    fake_clr.RefreshType = types.SimpleNamespace(Calculate="Calculate")
    fake_clr.ModeType = types.SimpleNamespace(
        Import="Import", DirectQuery="DirectQuery", DirectLake="DirectLake"
    )
    fake_clr.MPartitionSource = lambda: types.SimpleNamespace(Expression="", kind="M")
    fake_clr.EntityPartitionSource = lambda: types.SimpleNamespace(
        EntityName="", SchemaName="", ExpressionSource=None, kind="Entity"
    )
    fake_clr.NamedExpression = lambda: _Obj("Expression", Name="", Expression="")
    fake_clr.ExpressionKind = types.SimpleNamespace(M="M")
    return refreshed


def test_new_calculated_table_is_calculated_on_save(fake_clr):
    refreshed = _table_creation_tom(fake_clr)
    model = _build_model()
    creates = [
        {
            "type": "table",
            "kind": "calculated_table",
            "name": "Years",
            "props": {"Expression": "VALUES(Dates[Date])", "IsHidden": True},
        }
    ]

    sx._apply_changes(_tom(model), creates, [], [])

    years = model.Tables["Years"]
    [partition] = years.Partitions
    assert (str(partition.SourceType), partition.Source.Expression) == (
        "Calculated",
        "VALUES(Dates[Date])",
    )
    assert years.IsHidden is True
    assert refreshed == [("Years", "Calculate")]
    creates[0]["props"] = {"Expression": " "}
    creates[0]["name"] = "Empty"
    with pytest.raises(ValueError, match="needs a DAX expression"):
        sx._apply_changes(_tom(model), creates, [], [])


def test_new_table_partitions_are_planned_from_the_source(fake_clr, monkeypatch):
    import sempy_labs.directlake._generate_shared_expression as gse

    monkeypatch.setattr(
        gse,
        "generate_shared_expression",
        lambda item, item_type, workspace, use_sql_endpoint: f"onelake {item}",
    )
    model = _build_model()
    _direct_lake_table(model)
    model.Expressions["DatabaseQuery"].Expression = (
        'let\n\tdatabase = Sql.Database("srv.fabric.microsoft.com", "ep1")\nin\n\tdatabase'
    )
    model.Expressions.Add(_Obj("Expression", Name="Lake", Expression="onelake lh9"))
    tom = _tom(model)
    tom.get_direct_lake_sources = lambda: [
        {"expressionName": "DatabaseQuery", "itemType": "Lakehouse"}
    ]
    existing = {"kind": "existing", "expressionName": "DatabaseQuery"}
    lake = {"kind": "new", "sourceType": "Lakehouse", "workspaceId": "ws2"}
    tables = [{"schema": "sales", "entity": "orders"}, {"schema": "", "entity": "a"}]

    assert sx._source_table_plan(tom, existing, "DirectLake", tables) == {
        "expression_name": "DatabaseQuery"
    }
    assert sx._source_table_plan(
        tom, dict(lake, itemId="lh2", itemName="My Lake!"), "DirectLake", tables
    ) == {
        "expression_name": "",
        "new_expression_name": "DL_My Lake",
        "shared_expression": "onelake lh2",
    }
    # An identical shared expression is reused.
    assert sx._source_table_plan(
        tom, dict(lake, itemId="lh9"), "DirectLake", tables
    ) == {"expression_name": "Lake"}
    # Import reads a SQL endpoint source through its server and database...
    sql = sx._source_table_plan(tom, existing, "Import", tables)["expressions"]
    assert 'Source{[Schema="sales",Item="orders"]}[Data]' in sql[0]
    assert 'Source{[Schema="dbo",Item="a"]}[Data]' in sql[1]
    # ... and a new lakehouse through the Lakehouse connector.
    [m] = sx._source_table_plan(
        tom, dict(lake, itemId="lh3"), "DirectQuery", tables[:1]
    )["expressions"]
    assert 'Workspace{[lakehouseId="lh3"]}' in m
    assert 'Name="orders", ItemKind="Table", Schema="sales"' in m


def test_new_tables_get_their_staged_m_or_entity_partitions(fake_clr):
    _table_creation_tom(fake_clr)
    model = _build_model()
    tom = _tom(model)
    creates = [
        {"type": "expression", "name": "DL_Lake", "props": {"Expression": "onelake"}},
        {
            "type": "table",
            "kind": "data",
            "name": "Orders",
            "source": {"mode": "DirectLake", "schema": "sales", "entity": "orders"},
        },
        {
            "type": "partition",
            "kind": "entity",
            "name": "Orders",
            "table": "Orders",
            "props": {
                "Source.EntityName": "orders",
                "Source.SchemaName": "sales",
                "ExpressionSource": "DL_Lake",
            },
        },
        {
            "type": "column",
            "kind": "data",
            "name": "Id",
            "table": "Orders",
            "props": {"SourceColumn": "id", "DataType": "Int64"},
        },
        {
            "type": "table",
            "kind": "data",
            "name": "Rates",
            "source": {"mode": "DirectQuery", "entity": "rates"},
        },
        {
            "type": "partition",
            "kind": "m",
            "name": "Rates",
            "table": "Rates",
            "props": {"Mode": "DirectQuery", "Expression": "let x = 1 in x"},
        },
    ]

    sx._apply_changes(tom, creates, [], [])

    orders = model.Tables["Orders"]
    assert orders.SourceLineageTag == "[sales].[orders]"
    [entity] = orders.Partitions
    assert (entity.Name, entity.Mode, str(entity.SourceType)) == (
        "Orders",
        "DirectLake",
        "Entity",
    )
    assert (entity.Source.EntityName, entity.Source.SchemaName) == ("orders", "sales")
    assert entity.Source.ExpressionSource is model.Expressions["DL_Lake"]
    assert model.Expressions["DL_Lake"].Expression == "onelake"
    id_column = orders.Columns["Id"]
    assert (id_column.SourceColumn, str(id_column.DataType)) == ("id", "Int64")
    [rates] = model.Tables["Rates"].Partitions
    assert (rates.Mode, str(rates.SourceType), rates.Source.Expression) == (
        "DirectQuery",
        "M",
        "let x = 1 in x",
    )
    creates[2]["props"]["ExpressionSource"] = "Missing"
    creates[1]["name"] = creates[2]["table"] = "Orders 2"
    with pytest.raises(ValueError, match="'Missing' source expression"):
        sx._apply_changes(tom, creates[1:3], [], [])


def test_calculated_columns_on_direct_lake_tables_use_the_user_context(fake_clr):
    _table_creation_tom(fake_clr)
    model = _build_model()
    _direct_lake_table(model)
    creates = [
        {"type": "column", "name": "Label", "table": "Customers"},
        {"type": "column", "name": "Double", "table": "Sales"},
    ]

    sx._apply_changes(_tom(model), creates, [], [])

    label = model.Tables["Customers"].Columns["Label"]
    assert str(label.ExpressionContext) == "UserContext"
    # The property needs compatibility level 1705.
    assert model.Database.CompatibilityLevel == 1705
    assert model.Tables["Sales"].Columns["Double"].ExpressionContext is None


def test_new_levels_build_and_reorder_hierarchies(fake_clr):
    fake_clr.Hierarchy = lambda: _Obj("Hierarchy", Levels=_Coll())
    fake_clr.Level = lambda: _Obj("Level", Ordinal=0)
    model = _build_model()
    sales = model.Tables["Sales"]
    geo = _Obj("Hierarchy", Name="Geo", Levels=_Coll())
    sales.Hierarchies.Add(geo)
    for i, name in enumerate(["Region", "Amount"]):
        geo.Levels.Add(_Obj("Level", Name=name, Ordinal=i, Column=sales.Columns[name]))
    level = {"type": "level", "table": "Sales"}
    creates = [
        # A new hierarchy with its staged levels (no seeded level).
        {"type": "hierarchy", "name": "Calc", "table": "Sales"},
        dict(
            level,
            name="Calc",
            hierarchy="Calc",
            props={"Column": "Double Amount", "Ordinal": 0},
        ),
        dict(
            level,
            name="Region",
            hierarchy="Calc",
            props={"Column": "Region", "Ordinal": 1},
        ),
        # A new first level of a saved hierarchy, which moves the others down.
        dict(
            level,
            name="Double",
            hierarchy="Geo",
            props={"Column": "Double Amount", "Ordinal": 0},
        ),
    ]
    target = {"type": "level", "table": "Sales", "hierarchy": "Geo"}
    edits = [
        {"target": dict(target, name="Region"), "property": "Ordinal", "value": 2},
        {"target": dict(target, name="Amount"), "property": "Ordinal", "value": 1},
    ]

    sx._apply_changes(_tom(model), creates, edits, [])

    def order(hierarchy):
        levels = sorted(hierarchy.Levels, key=lambda lv: lv.Ordinal)
        return [(lv.Ordinal, lv.Name, lv.Column.Name) for lv in levels]

    assert order(sales.Hierarchies["Calc"]) == [
        (0, "Calc", "Double Amount"),
        (1, "Region", "Region"),
    ]
    assert order(geo) == [
        (0, "Double", "Double Amount"),
        (1, "Amount", "Amount"),
        (2, "Region", "Region"),
    ]
    with pytest.raises(ValueError, match="column was not found"):
        sx._apply_changes(
            _tom(model),
            [dict(level, name="X", hierarchy="Geo", props={"Column": "Nope"})],
            [],
            [],
        )


def test_calculated_table_column_maps_to_the_expression_result(fake_clr):
    model = _build_model()
    creates = [
        {
            "type": "column",
            "kind": "calculatedTable",
            "name": "Year",
            "table": "Dates",
            "props": {"IsHidden": True},
        }
    ]

    sx._apply_changes(_tom(model), creates, [], [])

    year = model.Tables["Dates"].Columns["Year"]
    assert (year.Type, year.SourceColumn, year.IsNameInferred) == (
        "CalculatedTableColumn",
        "[Year]",
        False,
    )
    assert year.IsDataTypeInferred is True and year.IsHidden is True
    with pytest.raises(ValueError, match="not a calculated table"):
        sx._apply_changes(_tom(model), [dict(creates[0], table="Sales")], [], [])


def test_tmdl_of_a_new_object_applies_the_pending_changes(fake_clr, monkeypatch):
    import contextlib
    import IPython.display
    import sempy_labs.tom
    import sempy_labs._ui_components as ui

    fake_clr.Measure = lambda: _Obj("Measure", Expression="")
    fake_clr.JsonSerializer = types.SimpleNamespace(
        SerializeObject=lambda o: f"{o.ObjectType} {o.Name} = {o.Expression}"
    )
    model = _build_model()

    @contextlib.contextmanager
    def connect(**kwargs):
        assert kwargs["readonly"] is True
        yield _tom(model)

    shown = []
    monkeypatch.setattr(IPython.display, "display", shown.append)
    monkeypatch.setattr(ui, "run_widget_task", lambda fn, args: fn(*args))
    monkeypatch.setattr(sempy_labs.tom, "connect_semantic_model", connect)
    monkeypatch.setattr(
        sx,
        "_collect_explorer_state",
        lambda ds, ws: {
            "dataset_name": "Sales Model",
            "dataset_id": "ds",
            "workspace_name": "WS",
            "workspace_id": "ws",
            "payload": {},
        },
    )
    sx.semantic_explorer(dataset="ds", workspace="ws")
    widget = shown[0]
    pending = {
        "creates": [{"type": "measure", "name": "Margin", "table": "Sales"}],
        "edits": [
            {
                "target": {"type": "measure", "table": "Sales", "name": "Margin"},
                "property": "Expression",
                "value": "[Total] * 0.1",
            }
        ],
        "ops": [],
    }

    widget.pending_action = {
        "action": "tmdl",
        "request_id": 1,
        "target": {"type": "measure", "table": "Sales", "name": "Margin"},
        "pending": pending,
    }
    widget.run += 1

    assert widget.result["ok"], widget.result
    assert widget.result["data"]["text"] == "Measure Margin = [Total] * 0.1"
    # The read-only connection's in-memory changes are discarded.
    assert model.undone is True


def test_new_object_templates_list_the_properties_each_kind_lacks(fake_clr):
    def column(column_type, **props):
        return lambda: _Obj(
            "Column", Name="", Type=column_type, IsHidden=False, DataType=None, **props
        )

    fake_clr.DataColumn = column("Data", SourceColumn="")
    fake_clr.CalculatedColumn = column("Calculated")
    ctx = {"specs": {}, "enums": {}}

    templates = sx._new_object_templates(ctx)

    assert "SourceColumn" in templates["column:calculated"]["x"]
    assert "SourceColumn" not in templates["column:data"]["x"]
    assert templates["column:data"]["v"]["Type"] == "Data"
    # Kinds the TOM library can't create are left out.
    assert "measure" not in templates


def _fake_model():
    ns = types.SimpleNamespace

    def col(name, source="", kind="Data", dtype="Int64"):
        return ns(
            Name=name,
            SourceColumn=source,
            Type=kind,
            DataType=dtype,
            Description="",
            IsHidden=False,
        )

    def table(
        name,
        mode,
        source_type="Entity",
        entity="",
        schema="",
        expr=None,
        columns=(),
        measures=(),
    ):
        src = ns(EntityName=entity, SchemaName=schema, ExpressionSource=expr)
        return ns(
            Name=name,
            Description="",
            Partitions=[ns(Mode=mode, SourceType=source_type, Source=src)],
            Columns=list(columns),
            Measures=list(measures),
        )

    lake = ns(
        Name="DL",
        Expression='let S = AzureStorage.DataLake("https://onelake.dfs.fabric.microsoft.com/'
        '11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222") in S',
    )
    sales = table(
        "Sales",
        "Default",
        entity="fact_sales",
        schema="dbo",
        expr=lake,
        columns=[
            col("Amount", "amount", dtype="Double"),
            col("Customer Key", "customer_key"),
            col("Margin", kind="Calculated"),
        ],
        measures=[ns(Name="Total", Expression="SUM('Sales'[Amount])", Description="d")],
    )
    customers = table(
        "Customers",
        "DirectLake",
        entity="dim_customer",
        schema="dbo",
        expr=lake,
        columns=[
            col("Customer Key", "customer_key"),
            col("RowNumber-x", kind="RowNumber"),
        ],
    )
    budget = table("Budget", "Import", source_type="M")
    rel = ns(
        Type="SingleColumn",
        FromTable=ns(Name="Customers"),
        FromColumn=ns(Name="Customer Key"),
        FromCardinality="One",
        ToTable=ns(Name="Sales"),
        ToColumn=ns(Name="Customer Key"),
        ToCardinality="Many",
        IsActive=True,
    )
    return ns(
        DefaultMode="DirectLake",
        Expressions=[lake],
        Tables=[sales, customers, budget],
        Relationships=[rel],
    )
    # fmt: skip


def test_model_objects_reads_direct_lake_sources_and_orients_relationships():
    objects = sx._model_objects(_fake_model())
    sales, customers, budget = objects["tables"]
    assert (sales["direct_lake"], sales["entity"], sales["schema"]) == (
        True,
        "fact_sales",
        "dbo",
    )
    assert sales["expression_ids"] == ["22222222-2222-2222-2222-222222222222"]
    assert [
        (c["name"], c["source_column"], c["type"], c["data_type"])
        for c in sales["columns"]
    ] == [
        ("Amount", "amount", "Data", "double"),
        ("Customer Key", "customer_key", "Data", "bigint"),
        ("Margin", "", "Calculated", "bigint"),
    ]
    # Row-number columns are left out; import tables aren't Direct Lake.
    assert [c["name"] for c in customers["columns"]] == ["Customer Key"]
    assert (budget["direct_lake"], budget["modes"]) == (False, ["Import"])
    assert objects["measures"] == [
        {
            "name": "Total",
            "table": "Sales",
            "expression": "SUM('Sales'[Amount])",
            "description": "d",
        }
    ]
    # The view's relationships go from the many side to the one side.
    assert objects["relationships"] == [
        {"from": "Sales", "from_column": "Customer Key", "to": "Customers", "to_column": "Customer Key",
         "active": True, "many_to_many": False}
    ]  # fmt: skip


def test_add_from_model_plans_shortcuts_without_replacing_anything(monkeypatch):
    import sempy.fabric
    import sempy_labs._helper_functions as hf

    model = _fake_model()
    database = types.SimpleNamespace(Model=model)
    server = types.SimpleNamespace(
        Databases=types.SimpleNamespace(
            Find=lambda i: database, FindByName=lambda n: None
        ),
        Dispose=lambda: None,
    )
    monkeypatch.setattr(sempy.fabric, "create_tom_server", lambda **kw: server)
    lh = "22222222-2222-2222-2222-222222222222"
    relations = {
        "items": [
            {
                "id": lh,
                "type": "Lakehouse",
                "displayName": "Source LH",
                "workspaceId": "ws-src",
            }
        ],
        "relations": [
            {"itemId": "m1", "dependentOnItemId": lh, "relationType": "Association"}
        ],
        "workspaces": [{"id": "ws-src", "displayName": "Src"}],
    }
    monkeypatch.setattr(hf, "_get_upstream_relations", lambda ws, item: relations)
    monkeypatch.setattr(sx, "_list_semantic_views", lambda ws, lh: [])
    monkeypatch.setattr(sx, "_lakehouse_has_schemas", lambda ws, lh: True)
    # The view's lakehouse has a table named fact_sales, and a shortcut to the
    # very dim_customer table.
    monkeypatch.setattr(
        sx,
        "_onelake_shortcut_details",
        lambda ws, item: {
            "Tables/dbo/Customers": {"type": "OneLake", "workspace_id": "ws-src", "item_id": lh,
                                     "path": "/Tables/dbo/dim_customer", "location": ""},
        },
    )  # fmt: skip
    monkeypatch.setattr(
        sx,
        "_lakehouse_table_items",
        lambda *a, **k: [{"name": "dbo.fact_sales", "shortcut": False}, {"name": "dbo.Customers", "shortcut": True}],
    )  # fmt: skip

    result = sx._add_from_model_objects(
        ("ws-view", "lh-view", "v"), "ws-src", "m1", "Model", {}
    )
    assert result["eligibility"]["status"] == "eligible"
    sales, customers, budget = result["tables"]
    # fact_sales is taken by a table of the view's lakehouse: a free name.
    assert sales["source"] == "dbo.fact_sales_2"
    assert sales["shortcut"]["exists"] is False
    assert (sales["shortcut"]["source_path"], sales["shortcut"]["folder"]) == (
        "Tables/dbo",
        "Tables/dbo",
    )
    # The existing shortcut to the same table is reused.
    assert customers["source"] == "dbo.Customers"
    assert customers["shortcut"]["exists"] is True
    assert budget["lakehouse"] is None and "expression_ids" not in budget


def test_add_from_model_objects_are_read_for_the_open_views_lakehouse(monkeypatch):
    widget, send = _view_explorer_widget(monkeypatch)
    calls = []
    monkeypatch.setattr(
        sx, "_add_from_model_objects", lambda view, *a: calls.append(view) or {}
    )

    request = dict(action="sva_objects", workspace_id="ws-src", dataset_id="m1")
    result = send(**request, view_workspace_id="WS-ID", view_lakehouse_id="lh-id")
    assert result["ok"] and calls == [("ws-id", "lh-id", "sales")]

    # Requested for another view's lakehouse: stale, so nothing is read.
    result = send(**request, view_workspace_id="ws-id", view_lakehouse_id="lh-other")
    assert not result["ok"] and "semantic view changed" in result["error"]
    assert len(calls) == 1


def test_view_shortcuts_are_created_only_where_nothing_exists(monkeypatch):
    from sempy_labs.lakehouse import _shortcuts

    created = []
    monkeypatch.setattr(
        _shortcuts,
        "create_shortcut_onelake",
        lambda **kw: created.append(kw["shortcut_name"]),
    )
    monkeypatch.setattr(
        sx,
        "_onelake_shortcut_details",
        lambda ws, lh: {
            "Tables/dbo/same": {
                "workspace_id": "ws-src",
                "item_id": "lh-src",
                "path": "Tables/dbo/t1",
            },
            "Tables/dbo/other": {
                "workspace_id": "ws-src",
                "item_id": "lh-src",
                "path": "Tables/dbo/zzz",
            },
        },
    )
    monkeypatch.setattr(
        sx,
        "_onelake_request",
        lambda method, ws, path: types.SimpleNamespace(status_code=200 if path.endswith("/table") else 404),
    )  # fmt: skip

    def shortcut(name, table):
        return {"name": name, "folder": "Tables/dbo", "source_workspace_id": "ws-src", "source_lakehouse_id": "lh-src",
                "source_path": "Tables/dbo", "source_table": table}  # fmt: skip

    done, errors = sx._create_view_shortcuts(
        "ws", "lh",
        [shortcut("same", "t1"), shortcut("other", "t2"), shortcut("table", "t3"), shortcut("new", "t4")],
    )  # fmt: skip
    assert done == ["same", "new"]
    assert created == ["new"]
    assert [e.split(":")[0] for e in errors] == ["other", "table"]
