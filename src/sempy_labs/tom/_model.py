import sempy
import sempy.fabric as fabric
import pandas as pd
import re
import os
import json
import base64
from datetime import datetime
from decimal import Decimal
from sempy.fabric.exceptions import FabricHTTPException
from sempy_labs._helper_functions import (
    _base_api,
    create_abfss_path,
    format_dax_object_name,
    generate_guid,
    _make_list_unique,
    resolve_dataset_name_and_id,
    resolve_workspace_name_and_id,
    resolve_workspace_id,
    resolve_item_id,
    resolve_lakehouse_id,
    _is_valid_uuid,
    _validate_weight,
    _create_dataframe,
    normalize_filter,
    _table_ref,
    resolve_workspace_name,
    to_delta_table_name,
    _update_dataframe_datatypes,
    resolve_workspace_name,
    list_columns_from_path,
)
from sempy_labs.semantic_model._helper import (
    convert_column_data_type,
)
from sempy_labs._list_functions import list_relationships
from sempy_labs._refresh_semantic_model import refresh_semantic_model
from sempy_labs.directlake._dl_helper import check_fallback_reason
from contextlib import contextmanager
from typing import List, Iterator, Optional, Tuple, Union, TYPE_CHECKING, Literal
from sempy._utils._log import log
import sempy_labs._icons as icons
import ast
from uuid import UUID
import sempy_labs._authentication as auth
from sempy_labs.lakehouse._lakehouse import lakehouse_attached
from sempy_labs.directlake._generate_shared_expression import generate_shared_expression

if TYPE_CHECKING:
    import Microsoft.AnalysisServices.Tabular
    import Microsoft.AnalysisServices.Tabular as TOM

# Minimum compatibility level for the CalculatedColumn.ExpressionContext property
# (https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculatedcolumn.expressioncontext).
_EXPRESSION_CONTEXT_MIN_COMPAT = 1705


def _supports_expression_context() -> bool:
    """
    Whether the loaded TOM library exposes the CalculatedColumn.ExpressionContext
    property (Microsoft.AnalysisServices v19.117.0 or later).
    """
    import Microsoft.AnalysisServices.Tabular as TOM

    return hasattr(TOM, "ExpressionContext") and hasattr(
        TOM.CalculatedColumn, "ExpressionContext"
    )


def _is_direct_lake_table(table) -> bool:
    """Whether a TOM table has a partition in Direct Lake mode."""
    import Microsoft.AnalysisServices.Tabular as TOM

    return any(p.Mode == TOM.ModeType.DirectLake for p in table.Partitions)


def _set_expression_context(model, column, expression_context: str):
    """
    Sets the ExpressionContext of a calculated column, raising the model's
    compatibility level to the required minimum if necessary.
    """
    import Microsoft.AnalysisServices.Tabular as TOM
    import System

    valid = {"standard": "Standard", "usercontext": "UserContext"}
    value = valid.get(str(expression_context).replace(" ", "").lower())
    if value is None:
        raise ValueError(
            f"{icons.red_dot} Invalid expression_context '{expression_context}'. Valid options: {list(valid.values())}."
        )
    if not _supports_expression_context():
        raise ValueError(
            f"{icons.red_dot} The installed version of the Tabular Object Model (TOM) does not support the ExpressionContext property of calculated columns. "
            "Please upgrade to a version of semantic-link-sempy which includes Microsoft.AnalysisServices v19.117.0 or later."
        )
    if model.Database.CompatibilityLevel < _EXPRESSION_CONTEXT_MIN_COMPAT:
        model.Database.CompatibilityLevel = _EXPRESSION_CONTEXT_MIN_COMPAT

    column.ExpressionContext = System.Enum.Parse(TOM.ExpressionContext, value)


def _m_identifier(name: str) -> str:
    """An M identifier: as is when it is a plain name, else quoted (#"...")."""

    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        return name
    return '#"' + name.replace('"', '""') + '"'


def _polling_expression(table_name: str, column_name: str) -> str:
    """
    The M polling expression of an incremental refresh policy which detects
    data changes by the latest value of a column.
    """

    column = (
        column_name
        if re.fullmatch(r"[^\[\]\"]+", column_name)
        else '#"' + column_name.replace('"', '""') + '"'
    )
    latest = "Max" + re.sub(r"[^A-Za-z0-9_]", "", column_name)
    return (
        f"let\n    {latest} = List.Max({_m_identifier(table_name)}[{column}]),\n"
        f"    accountForNull = if {latest} = null then #datetime(1901, 01, 01, 00, 00, 00) else {latest}\n"
        "in\n    accountForNull"
    )


def _m_tokens(text: str) -> List[Tuple[str, int, int]]:
    """The significant tokens of an M expression as (text, start, end):
    names and keywords, numbers, punctuation, and strings or quoted
    identifiers (#"...") as a whole ('"' / '#"'). Comments are skipped, so a
    keyword inside a string, a quoted identifier or a comment isn't one."""

    tokens = []
    i, n = 0, len(text)
    while i < n:
        ch = text[i]
        if ch.isspace():
            i += 1
        elif text.startswith("//", i):
            end = text.find("\n", i)
            i = n if end < 0 else end + 1
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
        elif ch == '"' or text.startswith('#"', i):
            start = i
            i += 2 if ch == "#" else 1
            # A doubled quote is an escaped quote.
            while i < n:
                if text[i] == '"':
                    if text.startswith('""', i):
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            tokens.append(('#"' if ch == "#" else '"', start, i))
        elif ch.isalnum() or ch == "_":
            # Names may contain dots (e.g. Table.SelectRows).
            m = re.compile(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*").match(text, i)
            end = m.end() if m else i + 1
            tokens.append((text[i:end], i, end))
            i = end
        else:
            tokens.append((ch, i, i + 1))
            i += 1
    return tokens


def _add_range_filter(expression: str, column_name: str) -> str:
    """
    Adds a step to an M query which keeps the rows whose ``column_name`` falls
    between the RangeStart (inclusive) and RangeEnd (exclusive) parameters, as
    incremental refresh requires.
    """

    text = (expression or "").strip()
    tokens = _m_tokens(text)
    if not tokens:
        raise ValueError(f"{icons.red_dot} Invalid M-partition expression.")
    if tokens[0][0] == "let":
        # The 'in' which closes the outer 'let' ends the steps; nested
        # let ... in expressions are balanced on the way.
        depth, close = 0, None
        for i, (word, _, _) in enumerate(tokens):
            if word == "let":
                depth += 1
            elif word == "in":
                depth -= 1
                if depth == 0:
                    close = i
                    break
        if close is None or close < 2 or close == len(tokens) - 1:
            raise ValueError(f"{icons.red_dot} Invalid M-partition expression.")
        last = close - 1
        in_start = tokens[close][1]
        # A trailing comma before 'in' is dropped.
        if tokens[last][0] == ",":
            comma_start, comma_end = tokens[last][1], tokens[last][2]
            last -= 1
        else:
            comma_start = comma_end = tokens[last][2]
        # The new step's comma follows the last step's last token, so a
        # comment after that token stays a comment.
        cut = tokens[last][2]
        tail = text[cut:comma_start] + text[comma_end:in_start]
        steps = text[:cut] + "," + tail.rstrip()
        result_start, result_end = tokens[close + 1][1], tokens[-1][2]
        result = text[result_start:result_end]
    else:
        end = tokens[-1][2]
        steps = f"let\n    Source = {text[:end]}," + text[end:].rstrip()
        result = "Source"

    step = '#"Filtered Rows IR"'
    i = 1
    while step in steps:
        step = f'#"Filtered Rows IR {i}"'
        i += 1
    column = (
        column_name
        if re.fullmatch(r"[^\[\]\"]+", column_name)
        else '#"' + column_name.replace('"', '""') + '"'
    )
    return (
        f"{steps}\n"
        f"    {step} = Table.SelectRows({result}, each [{column}] >= RangeStart and [{column}] < RangeEnd)\n"
        f"in\n    {step}"
    )


class TOMWrapper:
    """
    Convenience wrapper around the TOM object model for a semantic model. Always use the connect_semantic_model function to make sure the TOM object is initialized correctly.

    `XMLA read/write endpoints <https://learn.microsoft.com/power-bi/enterprise/service-premium-connect-tools#to-enable-read-write-for-a-premium-capacity>`_ must be enabled if setting the readonly parameter to False.
    """

    _dataset_id: UUID
    _dataset_name: str
    _workspace_id: UUID
    _workspace_name: str
    _readonly: bool
    _tables_added: List[str]
    _table_map = dict
    _column_map = dict
    _dax_formatting = dict

    def __init__(self, dataset, workspace, readonly):

        self._is_azure_as = False
        prefix = "asazure"
        prefix_full = f"{prefix}://"
        read_write = ":rw"
        self._token_provider = auth.token_provider.get()
        self._dax_formatting = {
            "measures": [],
            "calculated_columns": [],
            "calculated_tables": [],
            "calculation_items": [],
            "rls": [],
        }

        # Azure AS workspace logic
        if workspace is not None and workspace.startswith(prefix_full):
            # Set read or read/write accordingly
            if readonly is False and not workspace.endswith(read_write):
                workspace += read_write
            elif readonly is True and workspace.endswith(read_write):
                workspace = workspace[: -len(read_write)]
            self._workspace_name = workspace
            self._workspace_id = workspace
            self._dataset_id = dataset
            self._dataset_name = dataset
            self._is_azure_as = True
            if self._token_provider is None:
                raise ValueError(
                    f"{icons.red_dot} A token provider must be provided when connecting to an Azure AS workspace."
                )
        else:
            workspace_name, workspace_id = resolve_workspace_name_and_id(workspace)
            dataset_name, dataset_id = resolve_dataset_name_and_id(
                dataset, workspace_id
            )
            self._dataset_id = dataset_id
            self._dataset_name = dataset_name
            self._workspace_name = workspace_name
            self._workspace_id = workspace_id
        self._readonly = readonly
        self._tables_added = []

        # No token provider (standard authentication)
        if self._token_provider is None:
            self._tom_server = fabric.create_tom_server(
                dataset=dataset, readonly=readonly, workspace=workspace_id
            )
        # Service Principal Authentication for Azure AS via token provider
        elif self._is_azure_as:
            import Microsoft.AnalysisServices.Tabular as TOM

            # Extract region from the workspace
            match = re.search(rf"{prefix_full}(.*?).{prefix}", self._workspace_name)
            if match:
                region = match.group(1)
            if self._token_provider is None:
                raise ValueError(
                    f"{icons.red_dot} A token provider must be provided when connecting to Azure Analysis Services."
                )
            token = self._token_provider(audience="asazure", region=region)
            connection_str = f'Provider=MSOLAP;Data Source={self._workspace_name};Password="{token}";Persist Security Info=True;Impersonation Level=Impersonate'
            self._tom_server = TOM.Server()
            self._tom_server.Connect(connection_str)
        # Service Principal Authentication for Power BI via token provider
        else:
            from functools import partial
            from sempy.fabric._client._utils import _build_adomd_connection_string
            import Microsoft.AnalysisServices.Tabular as TOM
            from Microsoft.AnalysisServices import AccessToken
            from sempy.fabric._client._utils import refresh_tom_access_token
            from sempy.fabric._credentials import ConstantTokenCredential
            from System import Func

            token = self._token_provider(audience="pbi")

            self._tom_server = TOM.Server()
            get_access_token = partial(
                refresh_tom_access_token, credential=ConstantTokenCredential(token)
            )
            self._tom_server.AccessToken = get_access_token(None)
            self._tom_server.OnAccessTokenExpired = Func[AccessToken, AccessToken](
                get_access_token
            )
            # The XMLA endpoint only accepts the workspace name, not the workspace id.
            workspace_url = (
                f"powerbi://api.powerbi.com/v1.0/myorg/{self._workspace_name}"
            )
            connection_str = _build_adomd_connection_string(
                workspace_url, readonly=readonly
            )
            self._tom_server.Connect(connection_str)

        if self._is_azure_as:
            self.model = self._tom_server.Databases.GetByName(self._dataset_name).Model
        else:
            self.model = self._tom_server.Databases[dataset_id].Model

        self._table_map = {}
        self._column_map = {}
        self._compat_level = self.model.Database.CompatibilityLevel

        # Max compat level
        s = self.model.Server.SupportedCompatibilityLevels
        nums = [int(x) for x in s.split(",") if x.strip() != "1000000"]
        self._max_compat_level = max(nums)

        # Minimum campat level for lineage tags is 1540 (https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.table.lineagetag?view=analysisservices-dotnet#microsoft-analysisservices-tabular-table-lineagetag)
        if self._compat_level >= 1540:
            for t in self.model.Tables:
                if len(t.LineageTag) == 0:
                    t.LineageTag = generate_guid()
                self._table_map[t.LineageTag] = t.Name

            for c in self.all_columns():
                if len(c.LineageTag) == 0:
                    c.LineageTag = generate_guid()
                self._column_map[c.LineageTag] = [c.Name, c.DataType]

    def all_columns(self):
        """
        Outputs a list of all columns within all tables in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Column]
            All columns within the semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            for c in t.Columns:
                if c.Type != TOM.ColumnType.RowNumber:
                    yield c

    def all_calculated_columns(self):
        """
        Outputs a list of all calculated columns within all tables in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Column]
            All calculated columns within the semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            for c in t.Columns:
                if c.Type == TOM.ColumnType.Calculated:
                    yield c

    def all_calculated_tables(self):
        """
        Outputs a list of all calculated tables in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Table]
            All calculated tables within the semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            if any(
                p.SourceType == TOM.PartitionSourceType.Calculated for p in t.Partitions
            ):
                yield t

    def all_calculation_groups(self):
        """
        Outputs a list of all calculation groups in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Table]
            All calculation groups within the semantic model.
        """

        for t in self.model.Tables:
            if t.CalculationGroup is not None:
                yield t

    def all_functions(self):
        """
        Outputs a list of all user-defined functions in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Function]
            All user-defined functions within the semantic model.
        """

        for f in self.model.Functions:
            yield f

    def all_measures(self):
        """
        Outputs a list of all measures in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Measure]
            All measures within the semantic model.
        """

        for t in self.model.Tables:
            for m in t.Measures:
                yield m

    def all_partitions(self):
        """
        Outputs a list of all partitions in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Partition]
            All partitions within the semantic model.
        """

        for t in self.model.Tables:
            for p in t.Partitions:
                yield p

    def all_hierarchies(self):
        """
        Outputs a list of all hierarchies in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Hierarchy]
            All hierarchies within the semantic model.
        """

        for t in self.model.Tables:
            for h in t.Hierarchies:
                yield h

    def all_levels(self):
        """
        Outputs a list of all levels in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.Level]
            All levels within the semantic model.
        """

        for table in self.model.Tables:
            for hierarchy in table.Hierarchies:
                for level in hierarchy.Levels:
                    yield level

    def all_calculation_items(self):
        """
        Outputs a list of all calculation items in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.CalculationItem]
            All calculation items within the semantic model.
        """

        for t in self.model.Tables:
            if t.CalculationGroup is not None:
                for ci in t.CalculationGroup.CalculationItems:
                    yield ci

    def all_rls(self):
        """
        Outputs a list of all row level security expressions in the semantic model.

        Parameters
        ----------

        Returns
        -------
        Iterator[Microsoft.AnalysisServices.Tabular.TablePermission]
            All row level security expressions within the semantic model.
        """

        for r in self.model.Roles:
            for tp in r.TablePermissions:
                yield tp

    def add_measure(
        self,
        table_name: str,
        measure_name: str,
        expression: str,
        format_string: Optional[str] = None,
        hidden: bool = False,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        format_string_expression: Optional[str] = None,
        data_category: Optional[str] = None,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
        detail_rows_expression: Optional[str] = None,
    ):
        """
        Adds a measure to the semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table in which the measure will be created.
        measure_name : str
            Name of the measure.
        expression : str
            DAX expression of the measure.
        format_string : str, default=None
            Format string of the measure.
        hidden : bool, default=False
            Whether the measure will be hidden or visible.
        description : str, default=None
            A description of the measure.
        display_folder : str, default=None
            The display folder in which the measure will reside.
        format_string_expression : str, default=None
            The format string expression.
        data_category : str, default=None
            Specifies the type of data contained in the measure so that you can add custom behaviors based on measure type.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.
        detail_rows_expression : str, default=None
            The detail rows expression.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        obj = TOM.Measure()
        obj.Name = measure_name
        obj.Expression = expression
        obj.IsHidden = hidden
        if format_string is not None:
            obj.FormatString = format_string
        if description is not None:
            obj.Description = description
        if display_folder is not None:
            obj.DisplayFolder = display_folder
        if format_string_expression is not None:
            fsd = TOM.FormatStringDefinition()
            fsd.Expression = format_string_expression
            obj.FormatStringDefinition = fsd
        if lineage_tag is not None:
            obj.LineageTag = lineage_tag
        else:
            obj.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            obj.SourceLineageTag = source_lineage_tag
        if detail_rows_expression is not None:
            drd = TOM.DetailRowsDefinition()
            drd.Expression = detail_rows_expression
            obj.DetailRowsDefinition = drd
        if data_category is not None:
            obj.DataCategory = data_category

        self.model.Tables[table_name].Measures.Add(obj)

    def add_calculated_table_column(
        self,
        table_name: str,
        column_name: str,
        source_column: str,
        data_type: str,
        format_string: Optional[str] = None,
        hidden: bool = False,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        data_category: Optional[str] = None,
        key: bool = False,
        summarize_by: Optional[str] = None,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds a calculated table column to a calculated table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table in which the column will be created.
        column_name : str
            Name of the column.
        source_column : str
            The source column for the column.
        data_type : str
            The data type of the column.
        format_string : str, default=None
            Format string of the column.
        hidden : bool, default=False
            Whether the column will be hidden or visible.
        description : str, default=None
            A description of the column.
        display_folder : str, default=None
            The display folder in which the column will reside.
        data_category : str, default=None
            The data category of the column.
        key : bool, default=False
            Marks the column as the primary key of the table.
        summarize_by : str, default=None
            Sets the value for the Summarize By property of the column.
            Defaults to None resolves to 'Default'.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        data_type = (
            data_type.capitalize()
            .replace("Integer", "Int64")
            .replace("Datetime", "DateTime")
        )
        if summarize_by is None:
            summarize_by = "Default"
        summarize_by = (
            summarize_by.capitalize()
            .replace("Distinctcount", "DistinctCount")
            .replace("Avg", "Average")
        )

        obj = TOM.CalculatedTableColumn()
        obj.Name = column_name
        obj.SourceColumn = source_column
        obj.DataType = System.Enum.Parse(TOM.DataType, data_type)
        obj.IsHidden = hidden
        obj.IsKey = key
        obj.SummarizeBy = System.Enum.Parse(TOM.AggregateFunction, summarize_by)
        if format_string is not None:
            obj.FormatString = format_string
        if description is not None:
            obj.Description = description
        if display_folder is not None:
            obj.DisplayFolder = display_folder
        if data_category is not None:
            obj.DataCategory = data_category
        if lineage_tag is not None:
            obj.LineageTag = lineage_tag
        else:
            obj.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            obj.SourceLineageTag = source_lineage_tag
        self.model.Tables[table_name].Columns.Add(obj)

    def add_data_column(
        self,
        table_name: str,
        column_name: str,
        source_column: str,
        data_type: str,
        format_string: Optional[str] = None,
        hidden: bool = False,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        data_category: Optional[str] = None,
        key: bool = False,
        summarize_by: Optional[
            Literal[
                "Default",
                "None",
                "Sum",
                "Min",
                "Max",
                "Count",
                "Average",
                "DistinctCount",
            ]
        ] = None,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds a data column to a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table in which the column will be created.
        column_name : str
            Name of the column.
        source_column : str
            The source column for the column.
        data_type : str
            The data type of the column.
        format_string : str, default=None
            Format string of the column.
        hidden : bool, default=False
            Whether the column will be hidden or visible.
        description : str, default=None
            A description of the column.
        display_folder : str, default=None
            The display folder in which the column will reside.
        data_category : str, default=None
            The data category of the column.
        key : bool, default=False
            Marks the column as the primary key of the table.
        summarize_by : typing.Literal["Default", "None", "Sum", "Min", "Max", "Count", "Average", "DistinctCount"], default=None
            Sets the value for the Summarize By property of the column.
            Defaults to None resolves to 'Default'.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.

        Returns
        -------
        TOM.Object
            The column object which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        data_type = (
            data_type.capitalize()
            .replace("Integer", "Int64")
            .replace("Datetime", "DateTime")
        )
        if summarize_by is None:
            summarize_by = "Default"
        summarize_by = (
            summarize_by.capitalize()
            .replace("Distinctcount", "DistinctCount")
            .replace("Avg", "Average")
        )
        if summarize_by is None:
            if data_type in ["Int64", "Decimal", "Double"]:
                summarize_by = "Default"
            else:
                summarize_by = "None"

        obj = TOM.DataColumn()
        obj.Name = column_name
        obj.SourceColumn = source_column
        obj.DataType = System.Enum.Parse(TOM.DataType, data_type)
        obj.IsHidden = hidden
        obj.IsKey = key
        obj.SummarizeBy = System.Enum.Parse(TOM.AggregateFunction, summarize_by)
        if format_string is not None:
            obj.FormatString = format_string
        if description is not None:
            obj.Description = description
        if display_folder is not None:
            obj.DisplayFolder = display_folder
        if data_category is not None:
            obj.DataCategory = data_category
        if lineage_tag is not None:
            obj.LineageTag = lineage_tag
        else:
            obj.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            obj.SourceLineageTag = source_lineage_tag
        self.model.Tables[table_name].Columns.Add(obj)

        return obj

    def add_calculated_column(
        self,
        table_name: str,
        column_name: str,
        expression: str,
        data_type: str,
        format_string: Optional[str] = None,
        hidden: bool = False,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        data_category: Optional[str] = None,
        key: bool = False,
        summarize_by: Optional[str] = None,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
        expression_context: Optional[Literal["Standard", "UserContext"]] = None,
    ):
        """
        Adds a calculated column to a table within a semantic model.

        Calculated columns in `Direct Lake on OneLake <https://learn.microsoft.com/power-bi/transform-model/desktop-calculated-columns#materialization-and-performance>`_ tables (preview)
        only support the 'UserContext' `expression context <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculatedcolumn.expressioncontext>`_.
        They are evaluated at query time (not materialized) and therefore cannot be used in relationships.

        Parameters
        ----------
        table_name : str
            Name of the table in which the column will be created.
        column_name : str
            Name of the column.
        expression : str
            The DAX expression for the column.
        data_type : str
            The data type of the column.
        format_string : str, default=None
            Format string of the column.
        hidden : bool, default=False
            Whether the column will be hidden or visible.
        description : str, default=None
            A description of the column.
        display_folder : str, default=None
            The display folder in which the column will reside.
        data_category : str, default=None
            The data category of the column.
        key : bool, default=False
            Marks the column as the primary key of the table.
        summarize_by : str, default=None
            Sets the value for the Summarize By property of the column.
            Defaults to None which resolves to 'Default'.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.
        expression_context : typing.Literal["Standard", "UserContext"], default=None
            The `expression context <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculatedcolumn.expressioncontext>`_ of the calculated column.
            'UserContext' evaluates the column at query time in the context of the querying user (it is not materialized).
            Defaults to None which resolves to 'UserContext' if the table is in Direct Lake mode (the only expression context supported in Direct Lake)
            or otherwise leaves the property unset (the server default, 'Standard').
            Setting this property requires a compatibility level of 1705 or higher (the compatibility level is raised automatically if needed).

        Returns
        -------
        TOM.Object
            The column object which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if expression_context is None and _is_direct_lake_table(
            self.model.Tables[table_name]
        ):
            expression_context = "UserContext"

        data_type = (
            data_type.capitalize()
            .replace("Integer", "Int64")
            .replace("Datetime", "DateTime")
        )
        if summarize_by is None:
            summarize_by = "Default"
        summarize_by = (
            summarize_by.capitalize()
            .replace("Distinctcount", "DistinctCount")
            .replace("Avg", "Average")
        )

        obj = TOM.CalculatedColumn()
        obj.Name = column_name
        obj.Expression = expression
        obj.IsHidden = hidden
        obj.DataType = System.Enum.Parse(TOM.DataType, data_type)
        obj.IsKey = key
        obj.SummarizeBy = System.Enum.Parse(TOM.AggregateFunction, summarize_by)
        if format_string is not None:
            obj.FormatString = format_string
        if description is not None:
            obj.Description = description
        if display_folder is not None:
            obj.DisplayFolder = display_folder
        if data_category is not None:
            obj.DataCategory = data_category
        if lineage_tag is not None:
            obj.LineageTag = lineage_tag
        else:
            obj.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            obj.SourceLineageTag = source_lineage_tag
        if expression_context is not None:
            _set_expression_context(self.model, obj, expression_context)
        self.model.Tables[table_name].Columns.Add(obj)
        return obj

    def add_calculation_item(
        self,
        table_name: str,
        calculation_item_name: str,
        expression: str,
        ordinal: Optional[int] = None,
        description: Optional[str] = None,
        format_string_expression: Optional[str] = None,
    ):
        """
        Adds a `calculation item <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculationitem?view=analysisservices-dotnet>`_ to
          a `calculation group <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculationgroup?view=analysisservices-dotnet>`_ within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table in which the calculation item will be created.
        calculation_item_name : str
            Name of the calculation item.
        expression : str
            The DAX expression for the calculation item.
        ordinal : int, default=None
            The ordinal of the calculation item.
        format_string_expression : str, default=None
            The format string expression for the calculation item.
        description : str, default=None
            A description of the calculation item.

        Returns
        -------
        TOM.Object
            The calculation item which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        obj = TOM.CalculationItem()
        obj.Name = calculation_item_name
        obj.Expression = expression
        if ordinal is not None:
            obj.Ordinal = ordinal
        if description is not None:
            obj.Description = description
        if format_string_expression is not None:
            fsd = TOM.FormatStringDefinition()
            fsd.Expression = format_string_expression
            obj.FormatStringDefinition = fsd
        self.model.Tables[table_name].CalculationGroup.CalculationItems.Add(obj)
        return obj

    def add_role(
        self,
        role_name: str,
        model_permission: Optional[str] = None,
        description: Optional[str] = None,
    ):
        """
        Adds a role to a semantic model.

        Parameters
        ----------
        role_name : str
            Name of the role.
        model_permission : str, default=None
            The model permission for the role.
            Defaults to None which resolves to 'Read'.
        description : str, default=None
            A description of the role.

        Returns
        -------
        TOM.Object
            The role which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if model_permission is None:
            model_permission = "Read"

        obj = TOM.ModelRole()
        obj.Name = role_name
        obj.ModelPermission = System.Enum.Parse(TOM.ModelPermission, model_permission)
        if description is not None:
            obj.Description = description
        self.model.Roles.Add(obj)

        return obj

    def set_compatibility_level(self, compatibility_level: int):
        """
        Sets compatibility level of the semantic model

        Parameters
        ----------
        compatibility_level : int
            The compatibility level to set the for the semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if compatibility_level < 1500 or compatibility_level > self._max_compat_level:
            raise ValueError(
                f"{icons.red_dot} Compatibility level must be between 1500 and {self._max_compat_level}."
            )
        if self._compat_level > compatibility_level:
            print(
                f"{icons.warning} Compatibility level can only be increased, not decreased."
            )
            return

        self.model.Database.CompatibilityLevel = compatibility_level
        bim = TOM.JsonScripter.ScriptCreateOrReplace(self.model.Database)
        fabric.execute_tmsl(script=bim, workspace=self._workspace_id)

    def delete_user_defined_function(self, name: str):

        try:
            object = self.model.Functions[name]
            object.Parent.Functions.Remove(object.Name)
        except Exception:
            pass
        #    print(f"{icons.info} The user-defined function '{name}' does not exist within the semantic model.")

    def set_user_defined_function(self, name: str, expression: str):
        """
        Sets the definition of a `user-defined <https://learn.microsoft.com/en-us/dax/best-practices/dax-user-defined-functions#using-model-explorer>`_ function within the semantic model. This function requires that the compatibility level is at least 1702.

        Parameters
        ----------
        name : str
            Name of the user-defined function.
        expression : str
            The DAX expression for the user-defined function.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if self._compat_level < 1702:
            raise ValueError(
                f"{icons.warning} User-defined functions require a compatibility level of at least 1702. The current compatibility level is {self._compat_level}. Use the 'tom.set_compatibility_level' function to change the compatibility level. See the example below:\n"
                f"with connect_semantic_model(dataset='{self._dataset_name}', workspace='{self._workspace_name}', readonly=False):"
                f"    tom.set_compatibility_level(compatibility_level=1702)"
            )

        existing = [f.Name for f in self.model.Functions]

        if name in existing:
            self.model.Functions[name].Expression = expression
        else:
            obj = TOM.Function()
            obj.Name = name
            obj.Expression = expression
            obj.LineageTag = generate_guid()
            self.model.Functions.Add(obj)

    def set_rls(self, role_name: str, table_name: str, filter_expression: str):
        """
        Sets the row level security permissions for a table within a role.

        Parameters
        ----------
        role_name : str
            Name of the role.
        table_name : str
            Name of the table.
        filter_expression : str
            The DAX expression containing the row level security filter expression logic.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        tp = TOM.TablePermission()
        tp.Table = self.model.Tables[table_name]
        tp.FilterExpression = filter_expression

        if any(
            t.Name == table_name and r.Name == role_name
            for r in self.model.Roles
            for t in r.TablePermissions
        ):
            self.model.Roles[role_name].TablePermissions[
                table_name
            ].FilterExpression = filter_expression
        else:
            self.model.Roles[role_name].TablePermissions.Add(tp)

    def set_ols(
        self,
        role_name: str,
        table_name: str,
        column_name: Optional[str] = None,
        permission: Literal["Default", "None", "Read"] = "Default",
    ):
        """
        Sets the object level security permissions for a column within a role.

        Parameters
        ----------
        role_name : str
            Name of the role.
        table_name : str
            Name of the table.
        column_name : str, default=None
            Name of the column. Defaults to None which sets object level security for the entire table.
        permission : typing.Literal["Default", "None", "Read"], default="Default"
            The object level security permission for the column.
            `Permission valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.metadatapermission?view=analysisservices-dotnet>`_
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        permission = permission.capitalize()

        if permission not in ["Read", "None", "Default"]:
            raise ValueError(f"{icons.red_dot} Invalid 'permission' value.")

        r = self.model.Roles[role_name]
        tables = [t.Name for t in r.TablePermissions]
        # Add table permission if it does not exist
        if table_name not in tables:
            tp = TOM.TablePermission()
            tp.Table = self.model.Tables[table_name]
            r.TablePermissions.Add(tp)
        columns = [c.Name for c in r.TablePermissions[table_name].ColumnPermissions]

        # Set column level security if column is specified
        if column_name:
            # Add column permission if it does not exist
            if column_name not in columns:
                cp = TOM.ColumnPermission()
                cp.Column = self.model.Tables[table_name].Columns[column_name]
                cp.MetadataPermission = System.Enum.Parse(
                    TOM.MetadataPermission, permission
                )
                r.TablePermissions[table_name].ColumnPermissions.Add(cp)
            # Set column permission if it already exists
            else:
                r.TablePermissions[table_name].ColumnPermissions[
                    column_name
                ].MetadataPermission = System.Enum.Parse(
                    TOM.MetadataPermission, permission
                )
        # Set table level security if column is not specified
        else:
            r.TablePermissions[table_name].MetadataPermission = System.Enum.Parse(
                TOM.MetadataPermission, permission
            )

    def add_hierarchy(
        self,
        table_name: str,
        hierarchy_name: str,
        columns: List[str],
        levels: Optional[List[str]] = None,
        hierarchy_description: Optional[str] = None,
        hierarchy_hidden: bool = False,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds a `hierarchy <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.hierarchy?view=analysisservices-dotnet>`_ to a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        hierarchy_name : str
            Name of the hierarchy.
        columns : typing.List[str]
            Names of the columns to use within the hierarchy.
        levels : typing.List[str], default=None
            Names of the levels to use within the hierarhcy (instead of the column names).
        hierarchy_description : str, default=None
            A description of the hierarchy.
        hierarchy_hidden : bool, default=False
            Whether the hierarchy is visible or hidden.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.

        Returns
        -------
        TOM.Object
            The hierarchy which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if isinstance(columns, str):
            raise ValueError(
                f"{icons.red_dot} The 'levels' parameter must be a list. For example: ['Continent', 'Country', 'City']"
            )

        if len(columns) == 1:
            raise ValueError(
                f"{icons.red_dot} There must be at least 2 levels in order to create a hierarchy."
            )

        if levels is None:
            levels = columns

        if len(columns) != len(levels):
            raise ValueError(
                f"{icons.red_dot} If specifying level names, you must specify a level for each column."
            )

        obj = TOM.Hierarchy()
        obj.Name = hierarchy_name
        obj.IsHidden = hierarchy_hidden
        if hierarchy_description is not None:
            obj.Description = hierarchy_description
        if lineage_tag is not None:
            obj.LineageTag = lineage_tag
        else:
            obj.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            obj.SourceLineageTag = source_lineage_tag
        self.model.Tables[table_name].Hierarchies.Add(obj)

        for col in columns:
            lvl = TOM.Level()
            lvl.Column = self.model.Tables[table_name].Columns[col]
            lvl.Name = levels[columns.index(col)]
            lvl.Ordinal = columns.index(col)
            lvl.LineageTag = generate_guid()
            self.model.Tables[table_name].Hierarchies[hierarchy_name].Levels.Add(lvl)

        return obj

    def add_relationship(
        self,
        from_table: str,
        from_column: str,
        to_table: str,
        to_column: str,
        from_cardinality: Literal["Many", "One", "None"],
        to_cardinality: Literal["Many", "One", "None"],
        cross_filtering_behavior: Optional[
            Literal["Automatic", "OneDirection", "BothDirections"]
        ] = None,
        is_active: bool = True,
        security_filtering_behavior: Optional[
            Literal["None", "OneDirection", "BothDirections"]
        ] = None,
        rely_on_referential_integrity: bool = False,
    ):
        """
        Adds a `relationship <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.singlecolumnrelationship?view=analysisservices-dotnet>`_ to a semantic model.

        Parameters
        ----------
        from_table : str
            Name of the table on the 'from' side of the relationship.
        from_column : str
            Name of the column on the 'from' side of the relationship.
        to_table : str
            Name of the table on the 'to' side of the relationship.
        to_column : str
            Name of the column on the 'to' side of the relationship.
        from_cardinality : typing.Literal['Many', 'One', 'None']
            The cardinality of the 'from' side of the relationship. Options: ['Many', 'One', 'None'].
        to_cardinality : typing.Literal['Many', 'One', 'None']
                The cardinality of the 'to' side of the relationship. Options: ['Many', 'One', 'None'].
        cross_filtering_behavior : typing.Literal['Automatic', 'OneDirection', 'BothDirections'], default=None
            Setting for the cross filtering behavior of the relationship. Options: ('Automatic', 'OneDirection', 'BothDirections').
            Defaults to None which resolves to 'Automatic'.
        is_active : bool, default=True
            Setting for whether the relationship is active or not.
        security_filtering_behavior : typing.Literal['None', 'OneDirection', 'BothDirections'], default=None
            Setting for the security filtering behavior of the relationship. Options: ('None', 'OneDirection', 'BothDirections').
            Defaults to None which resolves to 'OneDirection'.
        rely_on_referential_integrity : bool, default=False
            Setting for the rely on referential integrity of the relationship.

        Returns
        -------
        TOM.Object
            The relationship which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if not cross_filtering_behavior:
            cross_filtering_behavior = "Automatic"
        if not security_filtering_behavior:
            security_filtering_behavior = "OneDirection"

        for var_name in [
            "from_cardinality",
            "to_cardinality",
            "cross_filtering_behavior",
            "security_filtering_behavior",
        ]:
            locals()[var_name] = locals()[var_name].capitalize()

        cross_filtering_behavior = cross_filtering_behavior.replace("direct", "Direct")
        security_filtering_behavior = security_filtering_behavior.replace(
            "direct", "Direct"
        )

        rel = TOM.SingleColumnRelationship()
        rel.FromColumn = self.model.Tables[from_table].Columns[from_column]
        rel.FromCardinality = System.Enum.Parse(
            TOM.RelationshipEndCardinality, from_cardinality
        )
        rel.ToColumn = self.model.Tables[to_table].Columns[to_column]
        rel.ToCardinality = System.Enum.Parse(
            TOM.RelationshipEndCardinality, to_cardinality
        )
        rel.IsActive = is_active
        if cross_filtering_behavior != "Automatic":
            rel.CrossFilteringBehavior = System.Enum.Parse(
                TOM.CrossFilteringBehavior, cross_filtering_behavior
            )
        if security_filtering_behavior != "OneDirection":
            rel.SecurityFilteringBehavior = System.Enum.Parse(
                TOM.SecurityFilteringBehavior, security_filtering_behavior
            )
        if rely_on_referential_integrity:
            rel.RelyOnReferentialIntegrity = True

        self.model.Relationships.Add(rel)

        return rel

    def add_calculation_group(
        self,
        name: str,
        precedence: int,
        description: Optional[str] = None,
        hidden: bool = False,
        column_name: str = "Name",
    ):
        """
        Adds a `calculation group <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.calculationgroup?view=analysisservices-dotnet>`_ to a semantic model.

        Parameters
        ----------
        name : str
            Name of the calculation group.
        precedence : int
            The precedence of the calculation group.
        description : str, default=None
            A description of the calculation group.
        hidden : bool, default=False
            Whether the calculation group is hidden/visible.
        column_name : str, default="Name"
            The name of the calculation group column.

        Returns
        -------
        TOM.Object
            The calculation group which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        tbl = TOM.Table()
        tbl.Name = name
        tbl.CalculationGroup = TOM.CalculationGroup()
        tbl.CalculationGroup.Precedence = precedence
        tbl.IsHidden = hidden
        if description is not None:
            tbl.Description = description

        part = TOM.Partition()
        part.Name = name
        part.Source = TOM.CalculationGroupSource()
        part.Mode = TOM.ModeType.Import
        tbl.Partitions.Add(part)

        sortCol = "Ordinal"

        col1 = TOM.DataColumn()
        col1.Name = sortCol
        col1.SourceColumn = sortCol
        col1.IsHidden = True
        col1.DataType = TOM.DataType.Int64

        tbl.Columns.Add(col1)

        col2 = TOM.DataColumn()
        col2.Name = column_name
        col2.SourceColumn = column_name
        col2.DataType = TOM.DataType.String
        # col.SortByColumn = m.Tables[name].Columns[sortCol]
        tbl.Columns.Add(col2)

        self.model.DiscourageImplicitMeasures = True
        self.model.Tables.Add(tbl)

        return tbl

    def add_expression(
        self,
        name: str,
        expression: str,
        description: Optional[str] = None,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds an `expression <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.namedexpression?view=analysisservices-dotnet>`_ to a semantic model.

        Parameters
        ----------
        name : str
            Name of the expression.
        expression: str
            The M expression of the expression.
        description : str, default=None
            A description of the expression.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.

        Returns
        -------
        TOM.Object
            The expression which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        exp = TOM.NamedExpression()
        exp.Name = name
        if description is not None:
            exp.Description = description
        if lineage_tag is not None:
            exp.LineageTag = lineage_tag
        else:
            exp.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            exp.SourceLineageTag = source_lineage_tag
        exp.Kind = TOM.ExpressionKind.M
        exp.Expression = expression

        self.model.Expressions.Add(exp)

        return exp

    def add_translation(self, language: str):
        """
        Adds a `translation language <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.culture?view=analysisservices-dotnet>`_ (culture) to a semantic model.

        Parameters
        ----------
        language : str
            The language code (i.e. 'it-IT' for Italian).

        Returns
        -------
        TOM.Object
            The translation which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if not self.model.Cultures.Contains(language):
            cul = TOM.Culture()
            cul.Name = language
            lm = TOM.LinguisticMetadata()
            lm.ContentType = TOM.ContentType.Json
            lm.Content = f'{{"Version": "1.0.0", "Language": "{language}"}}'
            cul.LinguisticMetadata = lm
            self.model.Cultures.Add(cul)
            return cul
        else:
            return self.model.Cultures[language]

    def add_perspective(self, perspective_name: str):
        """
        Adds a `perspective <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.perspective?view=analysisservices-dotnet>`_ to a semantic model.

        Parameters
        ----------
        perspective_name : str
            Name of the perspective.

        Returns
        -------
        TOM.Object
            The perspective which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        persp = TOM.Perspective()
        persp.Name = perspective_name
        if not self.model.Perspectives.Contains(perspective_name):
            self.model.Perspectives.Add(persp)
            return persp
        else:
            return self.model.Perspectives[perspective_name]

    def add_m_partition(
        self,
        table_name: str,
        partition_name: str,
        expression: str,
        mode: Optional[str] = None,
        description: Optional[str] = None,
    ):
        """
        Adds an M-partition to a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        partition_name : str
            Name of the partition.
        expression : str
            The M expression encapsulating the logic for the partition.
        mode : str, default=None
            The query mode for the partition.
            Defaults to None which resolves to 'Import'.
            `Valid mode values <https://learn.microsoft.com/en-us/dotnet/api/microsoft.analysisservices.tabular.modetype?view=analysisservices-dotnet>`_
        description : str, default=None
            A description for the partition.

        Returns
        -------
        TOM.Object
            The partition which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if mode is None:
            mode = "Default"
        else:
            mode = (
                mode.title()
                .replace("query", "Query")
                .replace(" ", "")
                .replace("lake", "Lake")
            )

        mp = TOM.MPartitionSource()
        mp.Expression = expression
        p = TOM.Partition()
        p.Name = partition_name
        p.Source = mp
        if description is not None:
            p.Description = description
        p.Mode = System.Enum.Parse(TOM.ModeType, mode)

        self.model.Tables[table_name].Partitions.Add(p)

        return p

    def add_entity_partition(
        self,
        table_name: str,
        entity_name: str,
        expression: Optional[str] = None,
        description: Optional[str] = None,
        schema_name: str = None,
    ):
        """
        Adds an entity partition to a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        entity_name : str
            Name of the lakehouse/warehouse table.
        expression : str, default=None
            The name of the expression used by the partition.
            Defaults to None which resolves to the 'DatabaseQuery' expression.
        description : str, default=None
            A description for the partition.
        schema_name : str, default=None
            The schema name.

        Returns
        -------
        TOM.Object
            The partition which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        ep = TOM.EntityPartitionSource()
        ep.Name = table_name
        ep.EntityName = entity_name
        if expression is None:
            ep.ExpressionSource = self.model.Expressions["DatabaseQuery"]
        else:
            ep.ExpressionSource = self.model.Expressions[expression]
        if schema_name:
            ep.SchemaName = schema_name
        p = TOM.Partition()
        p.Name = table_name
        p.Source = ep
        p.Mode = TOM.ModeType.DirectLake
        if description is not None:
            p.Description = description

        # For the source lineage tag
        if schema_name is None:
            schema_name = "dbo"

        self.model.Tables[table_name].Partitions.Add(p)
        self.model.Tables[table_name].SourceLineageTag = (
            f"[{schema_name}].[{entity_name}]"
        )

        return p

    def set_alternate_of(
        self,
        table_name: str,
        column_name: str,
        summarization_type: str,
        base_table: str,
        base_column: Optional[str] = None,
    ):
        """
        Sets the `alternate of <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.alternateof?view=analysisservices-dotnet>`_ property on a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        summarization_type : str
            The summarization type for the column.
            `Summarization valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.alternateof.summarization?view=analysisservices-dotnet#microsoft-analysisservices-tabular-alternateof-summarization>`_
        base_table : str
            Name of the base table for aggregation.
        base_column : str
            Name of the base column for aggregation
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if base_column is not None and base_table is None:
            raise ValueError(
                f"{icons.red_dot} If you specify the base table you must also specify the base column"
            )

        summarization_type = (
            summarization_type.replace(" ", "")
            .capitalize()
            .replace("Groupby", "GroupBy")
        )

        summarizationTypes = ["Sum", "GroupBy", "Count", "Min", "Max"]
        if summarization_type not in summarizationTypes:
            raise ValueError(
                f"{icons.red_dot} The 'summarization_type' parameter must be one of the following valuse: {summarizationTypes}."
            )

        ao = TOM.AlternateOf()
        ao.Summarization = System.Enum.Parse(TOM.SummarizationType, summarization_type)
        if base_column is not None:
            ao.BaseColumn = self.model.Tables[base_table].Columns[base_column]
        else:
            ao.BaseTable = self.model.Tables[base_table]

        self.model.Tables[table_name].Columns[column_name].AlternateOf = ao

        # Hide agg table and columns
        t = self.model.Tables[table_name]
        t.IsHidden = True
        for c in t.Columns:
            c.IsHidden = True

    def remove_alternate_of(self, table_name: str, column_name: str):
        """
        Removes the `alternate of <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.alternateof?view=analysisservices-dotnet>`_ property on a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.

        Returns
        -------
        None
        """

        self.model.Tables[table_name].Columns[column_name].AlternateOf = None

    def get_annotations(
        self, object
    ) -> "Microsoft.AnalysisServices.Tabular.Annotation":
        """
        Shows all `annotations <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.annotation?view=analysisservices-dotnet>`_ for a given object within a semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.Annotation
            TOM objects of all the annotations on a particular object within the semantic model.
        """

        # df = pd.DataFrame(columns=['Name', 'Value'])

        for a in object.Annotations:
            # new_data = {'Name': a.Name, 'Value': a.Value}
            yield a
            # df = pd.concat([df, pd.DataFrame(new_data, index=[0])], ignore_index=True)

    def set_annotation(self, object, name: str, value: str):
        """
        Sets an `annotation <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.annotation?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        name : str
            Name of the annotation.
        value : str
            Value of the annotation.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        ann = TOM.Annotation()
        ann.Name = name
        ann.Value = value

        if object.Annotations.Contains(name):
            object.Annotations[name].Value = value
        else:
            object.Annotations.Add(ann)

    def get_annotation_value(self, object, name: str):
        """
        Obtains the `annotation <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.annotation?view=analysisservices-dotnet>`_ value for a given annotation on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        name : str
            Name of the annotation.

        Returns
        -------
        str
            The annotation value.
        """

        if object.Annotations.Contains(name):
            return object.Annotations[name].Value
        else:
            return None

    def remove_annotation(self, object, name: str):
        """
        Removes an `annotation <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.annotation?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        name : str
            Name of the annotation.
        """
        if object.Annotations.Contains(name):
            object.Annotations.Remove(name)

    def clear_annotations(self, object):
        """
        Removes all `annotations <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.annotation?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        """

        object.Annotations.Clear()

    def get_extended_properties(
        self, object
    ) -> "Microsoft.AnalysisServices.Tabular.ExtendedProperty":
        """
        Retrieves all `extended properties <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedproperty?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.ExtendedPropertiesCollection
            TOM Objects of all the extended properties.
        """

        for a in object.ExtendedProperties:
            yield a

    def set_extended_property(
        self,
        object,
        extended_property_type: Literal["Json", "String"],
        name: str,
        value: str,
    ):
        """
        Sets an `extended property <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedproperty?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        extended_property_type : typing.Literal["Json", "String"]
            The extended property type.
            `Extended property valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedpropertytype?view=analysisservices-dotnet>`_
        name : str
            Name of the extended property.
        value : str
            Value of the extended property.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        extended_property_type = extended_property_type.title()

        if extended_property_type == "Json":
            ep = TOM.JsonExtendedProperty()
        else:
            ep = TOM.StringExtendedProperty()

        ep.Name = name
        ep.Value = value

        if object.ExtendedProperties.Contains(name):
            object.ExtendedProperties[name].Value = value
        else:
            object.ExtendedProperties.Add(ep)

    def get_extended_property_value(self, object, name: str):
        """
        Retrieves the value of an `extended property <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedproperty?view=analysisservices-dotnet>`_ for an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        name : str
            Name of the annotation.

        Returns
        -------
        str
            The extended property value.
        """

        if object.ExtendedProperties.Contains(name):
            return object.ExtendedProperties[name].Value
        else:
            return None

    def remove_extended_property(self, object, name: str):
        """
        Removes an `extended property <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedproperty?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        name : str
            Name of the annotation.
        """

        if object.ExtendedProperties.Contains(name):
            object.ExtendedProperties.Remove(name)

    def clear_extended_properties(self, object):
        """
        Removes all `extended properties <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.extendedproperty?view=analysisservices-dotnet>`_ on an object within the semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        """

        object.ExtendedProperties.Clear()

    def _valid_perspective_objects(self):

        import Microsoft.AnalysisServices.Tabular as TOM

        return [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
        ]

    def in_perspective(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        perspective_name: str,
    ):
        """
        Indicates whether an object is contained within a given `perspective <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.perspective?view=analysisservices-dotnet>`_.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        perspecitve_name : str
            Name of the perspective.

        Returns
        -------
        bool
            An indication as to whether the object is contained within the given perspective.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        valid_objects = self._valid_perspective_objects()
        objectType = object.ObjectType

        if objectType not in valid_objects:
            raise ValueError(
                f"{icons.red_dot} Only the following object types are valid for perspectives: {valid_objects}."
            )

        object.Model.Perspectives[perspective_name]

        try:
            if objectType == TOM.ObjectType.Table:
                object.Model.Perspectives[perspective_name].PerspectiveTables[
                    object.Name
                ]
            elif objectType == TOM.ObjectType.Column:
                object.Model.Perspectives[perspective_name].PerspectiveTables[
                    object.Parent.Name
                ].PerspectiveColumns[object.Name]
            elif objectType == TOM.ObjectType.Measure:
                object.Model.Perspectives[perspective_name].PerspectiveTables[
                    object.Parent.Name
                ].PerspectiveMeasures[object.Name]
            elif objectType == TOM.ObjectType.Hierarchy:
                object.Model.Perspectives[perspective_name].PerspectiveTables[
                    object.Parent.Name
                ].PerspectiveHierarchies[object.Name]
            return True
        except Exception:
            return False

    def add_to_perspective(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        perspective_name: str,
        include_all: bool = True,
    ):
        """
        Adds an object to a `perspective <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.perspective?view=analysisservices-dotnet>`_.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        perspective_name : str
            Name of the perspective.
        include_all : bool, default=True
            Relevant to tables only, if set to True, includes all columns, measures, and hierarchies within that table in the perspective.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        valid_objects = self._valid_perspective_objects()
        objectType = object.ObjectType

        if objectType not in valid_objects:
            raise ValueError(
                f"{icons.red_dot} Only the following object types are valid for perspectives: {valid_objects}."
            )

        if any(p.Name == perspective_name for p in self.model.Perspectives):
            object.Model.Perspectives[perspective_name]
        else:
            raise ValueError(
                f"{icons.red_dot} The '{perspective_name}' perspective does not exist."
            )

        def add_table_if_not_in_perspective(object):

            if not any(
                pt.Name
                for pt in self.model.Perspectives[perspective_name].PerspectiveTables
                if pt.Name == object.Parent.Name
            ):
                pt = TOM.PerspectiveTable()
                pt.Table = object.Parent
                self.model.Perspectives[perspective_name].PerspectiveTables.Add(pt)

        if objectType == TOM.ObjectType.Table:
            pt = TOM.PerspectiveTable()
            if include_all:
                pt.IncludeAll = True
            pt.Table = object
            self.model.Perspectives[perspective_name].PerspectiveTables.Add(pt)
        elif objectType == TOM.ObjectType.Column:
            pc = TOM.PerspectiveColumn()
            pc.Column = object
            add_table_if_not_in_perspective(object)
            self.model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveColumns.Add(pc)
        elif objectType == TOM.ObjectType.Measure:
            pm = TOM.PerspectiveMeasure()
            pm.Measure = object
            add_table_if_not_in_perspective(object)
            self.model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveMeasures.Add(pm)
        elif objectType == TOM.ObjectType.Hierarchy:
            ph = TOM.PerspectiveHierarchy()
            ph.Hierarchy = object
            add_table_if_not_in_perspective(object)
            self.model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveHierarchies.Add(ph)

    def remove_from_perspective(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        perspective_name: str,
    ):
        """
        Removes an object from a `perspective <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.perspective?view=analysisservices-dotnet>`_.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        perspective_name : str
            Name of the perspective.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        valid_objects = self._valid_perspective_objects()
        objectType = object.ObjectType

        if objectType not in valid_objects:
            raise ValueError(
                f"{icons.red_dot} Only the following object types are valid for perspectives: {valid_objects}."
            )

        if not any(p.Name == perspective_name for p in self.model.Perspectives):
            raise ValueError(
                f"{icons.red_dot} The '{perspective_name}' perspective does not exist."
            )

        # Ignore if the object is already not in the perspective
        if not self.in_perspective(object=object, perspective_name=perspective_name):
            return

        if objectType == TOM.ObjectType.Table:
            pt = object.Model.Perspectives[perspective_name].PerspectiveTables[
                object.Name
            ]
            object.Model.Perspectives[perspective_name].PerspectiveTables.Remove(pt)
        elif objectType == TOM.ObjectType.Column:
            pc = (
                object.Model.Perspectives[perspective_name]
                .PerspectiveTables[object.Parent.Name]
                .PerspectiveColumns[object.Name]
            )
            object.Model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveColumns.Remove(pc)
        elif objectType == TOM.ObjectType.Measure:
            pm = (
                object.Model.Perspectives[perspective_name]
                .PerspectiveTables[object.Parent.Name]
                .PerspectiveMeasures[object.Name]
            )
            object.Model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveMeasures.Remove(pm)
        elif objectType == TOM.ObjectType.Hierarchy:
            ph = (
                object.Model.Perspectives[perspective_name]
                .PerspectiveTables[object.Parent.Name]
                .PerspectiveHierarchies[object.Name]
            )
            object.Model.Perspectives[perspective_name].PerspectiveTables[
                object.Parent.Name
            ].PerspectiveHierarchies.Remove(ph)

    def _valid_translation_objects(self):

        import Microsoft.AnalysisServices.Tabular as TOM

        return [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
            TOM.ObjectType.Level,
        ]

    def set_translation(
        self,
        object: Union[
            "TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy", "TOM.Level"
        ],
        language: str,
        property: str,
        value: str,
    ):
        """
        Sets a `translation <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.culture?view=analysisservices-dotnet>`_ value for an object's property.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        language : str
            The language code.
        property : str
            The property to set. Options: 'Name', 'Description', 'Display Folder'.
        value : str
            The transation value.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        self.add_translation(language=language)

        property = property.title()

        valid_objects = self._valid_translation_objects()

        if object.ObjectType not in valid_objects:
            raise ValueError(
                f"{icons.red_dot} Translations can only be set to {valid_objects}."
            )

        mapping = {
            "Name": TOM.TranslatedProperty.Caption,
            "Description": TOM.TranslatedProperty.Description,
            "Display Folder": TOM.TranslatedProperty.DisplayFolder,
        }

        prop = mapping.get(property)
        if prop is None:
            raise ValueError(
                f"{icons.red_dot} Invalid property value. Please choose from the following: {list(mapping.keys())}."
            )

        if not any(c.Name == language for c in self.model.Cultures):
            raise ValueError(
                f"{icons.red_dot} The '{language}' translation language does not exist in the semantic model."
            )

        object.Model.Cultures[language].ObjectTranslations.SetTranslation(
            object, prop, value
        )

        if object.ObjectType in [TOM.ObjectType.Table, TOM.ObjectType.Measure]:
            print(
                f"{icons.green_dot} The {property} property for the '{object.Name}' {str(object.ObjectType).lower()} has been translated into '{language}' as '{value}'."
            )
        elif object.ObjectType in [
            TOM.ObjectType.Column,
            TOM.ObjectType.Hierarchy,
            TOM.ObjectType.Level,
        ]:
            print(
                f"{icons.green_dot} The {property} property for the '{object.Parent.Name}'[{object.Name}] {str(object.ObjectType).lower()} has been translated into '{language}' as '{value}'."
            )

    def remove_translation(
        self,
        object: Union[
            "TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy", "TOM.Level"
        ],
        language: str,
        property: str = "Name",
    ):
        """
        Removes an object's `translation <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.culture?view=analysisservices-dotnet>`_ value.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        language : str
            The language code.
        property : str, default="Name"
            The property to set. Options: 'Name', 'Description', 'Display Folder'.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if property in ["Caption", "Name"]:
            prop = TOM.TranslatedProperty.Caption
        elif property == "Description":
            prop = TOM.TranslatedProperty.Description
        else:
            prop = TOM.TranslatedProperty.DisplayFolder

        if property == "DisplayFolder" and object.ObjectType not in [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
        ]:
            pass
        else:
            o = object.Model.Cultures[language].ObjectTranslations[object, prop]
            object.Model.Cultures[language].ObjectTranslations.Remove(o)

    def remove_object(self, object):
        """
        Removes an object from a semantic model.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column/measure) within a semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        properties = ["Name", "Description", "DisplayFolder"]

        # Have to remove translations and perspectives on the object before removing it.
        if objType in [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
            TOM.ObjectType.Level,
        ]:
            for lang in object.Model.Cultures:
                try:
                    for property in properties:
                        self.remove_translation(
                            object=object, language=lang.Name, property=property
                        )
                except Exception:
                    pass
        if objType in [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
            TOM.ObjectType.Level,
        ]:
            for persp in object.Model.Perspectives:
                try:
                    self.remove_from_perspective(
                        object=object, perspective_name=persp.Name
                    )
                except Exception:
                    pass

        if objType == TOM.ObjectType.Table:
            object.Parent.Tables.Remove(object.Name)
        elif objType == TOM.ObjectType.Column:
            object.Parent.Columns.Remove(object.Name)
        elif objType == TOM.ObjectType.Measure:
            object.Parent.Measures.Remove(object.Name)
        elif objType == TOM.ObjectType.Hierarchy:
            object.Parent.Hierarchies.Remove(object.Name)
        elif objType == TOM.ObjectType.Level:
            object.Parent.Levels.Remove(object.Name)
        elif objType == TOM.ObjectType.Partition:
            object.Parent.Partitions.Remove(object.Name)
        elif objType == TOM.ObjectType.Expression:
            object.Parent.Expressions.Remove(object.Name)
        elif objType == TOM.ObjectType.DataSource:
            object.Parent.DataSources.Remove(object.Name)
        elif objType == TOM.ObjectType.Role:
            object.Parent.Roles.Remove(object.Name)
        elif objType == TOM.ObjectType.Relationship:
            object.Parent.Relationships.Remove(object.Name)
        elif objType == TOM.ObjectType.Culture:
            object.Parent.Cultures.Remove(object.Name)
        elif objType == TOM.ObjectType.Perspective:
            object.Parent.Perspectives.Remove(object.Name)
        elif objType == TOM.ObjectType.CalculationItem:
            object.Parent.CalculationItems.Remove(object.Name)
        elif objType == TOM.ObjectType.TablePermission:
            object.Parent.TablePermissions.Remove(object.Name)
        elif objType == TOM.ObjectType.Function:
            object.Parent.Functions.Remove(object.Name)

    def used_in_relationships(self, object: Union["TOM.Table", "TOM.Column"]):
        """
        Shows all `relationships <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.singlecolumnrelationship?view=analysisservices-dotnet>`_ in which a table/column is used.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column) within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.RelationshipCollection
            All relationships in which the table/column is used.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        if objType == TOM.ObjectType.Table:
            for r in self.model.Relationships:
                if r.FromTable.Name == object.Name or r.ToTable.Name == object.Name:
                    yield r  # , 'Table'
        elif objType == TOM.ObjectType.Column:
            for r in self.model.Relationships:
                if (
                    r.FromTable.Name == object.Parent.Name
                    and r.FromColumn.Name == object.Name
                ) or (
                    r.ToTable.Name == object.Parent.Name
                    and r.ToColumn.Name == object.Name
                ):
                    yield r  # , 'Column'

    def used_in_levels(self, column: "TOM.Column"):
        """
        Shows all `levels <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.level?view=analysisservices-dotnet>`_ in which a column is used.

        Parameters
        ----------
        object : TOM Object
            An column object within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.LevelCollection
            All levels in which the column is used.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            for level in self.all_levels():
                if (
                    level.Parent.Table.Name == column.Parent.Name
                    and level.Column.Name == column.Name
                ):
                    yield level

    def used_in_hierarchies(self, column: "TOM.Column"):
        """
        Shows all `hierarchies <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.hierarchy?view=analysisservices-dotnet>`_ in which a column is used.

        Parameters
        ----------
        object : TOM Object
            An column object within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.HierarchyCollection
            All hierarchies in which the column is used.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            for lev in self.all_levels():
                if (
                    lev.Parent.Table.Name == column.Parent.Name
                    and lev.Column.Name == column.Name
                ):
                    yield lev.Parent

    def used_in_sort_by(self, column: "TOM.Column"):
        """
        Shows all columns in which a column is used for sorting.

        Parameters
        ----------
        object : TOM Object
            An column object within a semantic model.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.ColumnCollection
            All columns in which the column is used for sorting.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            for c in self.model.Tables[column.Parent.Name].Columns:
                if c.SortByColumn == column:
                    yield c

    def used_in_rls(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure"],
        dependencies: pd.DataFrame,
    ):
        """
        Identifies the row level security `filter expressions <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.tablepermission.filterexpression?view=analysisservices-dotnet#microsoft-analysisservices-tabular-tablepermission-filterexpression>`_ which reference a given object.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column) within a semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection, Microsoft.AnalysisServices.Tabular.ColumnCollection, Microsoft.AnalysisServices.Tabular.MeasureCollection

        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        df_filt = dependencies[dependencies["Object Type"] == "Rows Allowed"]

        if objType == TOM.ObjectType.Table:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Table")
                & (df_filt["Referenced Table"] == object.Name)
            ]
            tbls = fil["Table Name"].unique().tolist()
            for t in self.model.Tables:
                if t.Name in tbls:
                    yield t
        elif objType == TOM.ObjectType.Column:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Column")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            cols = fil["Full Object Name"].unique().tolist()
            for c in self.all_columns():
                if format_dax_object_name(c.Parent.Name, c.Name) in cols:
                    yield c
        elif objType == TOM.ObjectType.Measure:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Measure")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            meas = fil["Object Name"].unique().tolist()
            for m in self.all_measures():
                if m.Name in meas:
                    yield m

    def used_in_data_coverage_definition(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure"],
        dependencies: pd.DataFrame,
    ):
        """
        Identifies the ... which reference a given object.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column) within a semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection, Microsoft.AnalysisServices.Tabular.ColumnCollection, Microsoft.AnalysisServices.Tabular.MeasureCollection
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        df_filt = dependencies[
            dependencies["Object Type"] == "Data Coverage Definition"
        ]

        if objType == TOM.ObjectType.Table:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Table")
                & (df_filt["Referenced Table"] == object.Name)
            ]
            tbls = fil["Table Name"].unique().tolist()
            for t in self.model.Tables:
                if t.Name in tbls:
                    yield t
        elif objType == TOM.ObjectType.Column:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Column")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            cols = fil["Full Object Name"].unique().tolist()
            for c in self.all_columns():
                if format_dax_object_name(c.Parent.Name, c.Name) in cols:
                    yield c
        elif objType == TOM.ObjectType.Measure:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Measure")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            meas = fil["Object Name"].unique().tolist()
            for m in self.all_measures():
                if m.Name in meas:
                    yield m

    def used_in_calc_item(
        self,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure"],
        dependencies: pd.DataFrame,
    ):
        """
        Identifies the ... which reference a given object.

        Parameters
        ----------
        object : TOM Object
            An object (i.e. table/column) within a semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection, Microsoft.AnalysisServices.Tabular.ColumnCollection, Microsoft.AnalysisServices.Tabular.MeasureCollection
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        df_filt = dependencies[dependencies["Object Type"] == "Calculation Item"]

        if objType == TOM.ObjectType.Table:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Table")
                & (df_filt["Referenced Table"] == object.Name)
            ]
            tbls = fil["Table Name"].unique().tolist()
            for t in self.model.Tables:
                if t.Name in tbls:
                    yield t
        elif objType == TOM.ObjectType.Column:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Column")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            cols = fil["Full Object Name"].unique().tolist()
            for c in self.all_columns():
                if format_dax_object_name(c.Parent.Name, c.Name) in cols:
                    yield c
        elif objType == TOM.ObjectType.Measure:
            fil = df_filt[
                (df_filt["Referenced Object Type"] == "Measure")
                & (df_filt["Referenced Table"] == object.Parent.Name)
                & (df_filt["Referenced Object"] == object.Name)
            ]
            meas = fil["Object Name"].unique().tolist()
            for m in self.all_measures():
                if m.Name in meas:
                    yield m

    def all_hybrid_tables(self):
        """
        Outputs the `hybrid tables <https://learn.microsoft.com/power-bi/connect-data/service-dataset-modes-understand#hybrid-tables>`_ within a semantic model.

        Parameters
        ----------

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection
            All hybrid tables within a semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            if any(p.Mode == TOM.ModeType.Import for p in t.Partitions):
                if any(p.Mode == TOM.ModeType.DirectQuery for p in t.Partitions):
                    yield t

    def all_date_tables(self):
        """
        Outputs the tables which are marked as `date tables <https://learn.microsoft.com/power-bi/transform-model/desktop-date-tables>`_ within a semantic model.

        Parameters
        ----------

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection
            All tables marked as date tables within a semantic model.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            if t.DataCategory == "Time":
                if any(
                    c.IsKey and c.DataType == TOM.DataType.DateTime for c in t.Columns
                ):
                    yield t

    def is_hybrid_table(self, table_name: str):
        """
        Identifies if a table is a `hybrid table <https://learn.microsoft.com/power-bi/connect-data/service-dataset-modes-understand#hybrid-tables>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            Indicates if the table is a hybrid table.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        isHybridTable = False

        if any(
            p.Mode == TOM.ModeType.Import
            for p in self.model.Tables[table_name].Partitions
        ):
            if any(
                p.Mode == TOM.ModeType.DirectQuery
                for p in self.model.Tables[table_name].Partitions
            ):
                isHybridTable = True

        return isHybridTable

    def is_date_table(self, table_name: str):
        """
        Identifies if a table is marked as a `date tables <https://learn.microsoft.com/power-bi/transform-model/desktop-date-tables>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            Indicates if the table is marked as a date table.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        return any(
            c.IsKey and c.DataType == TOM.DataType.DateTime
            for c in self.all_columns()
            if c.Parent.Name == table_name and c.Parent.DataCategory == "Time"
        )

    def mark_as_date_table(
        self, table_name: str, column_name: str, validate: bool = False
    ):
        """
        Marks a table as a `date table <https://learn.microsoft.com/power-bi/transform-model/desktop-date-tables>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the date column in the table.
        validate : bool, default=False
            If True, performs a validation on if the the date table is viable.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        t = self.model.Tables[table_name]
        c = t.Columns[column_name]
        if c.DataType != TOM.DataType.DateTime:
            raise ValueError(
                f"{icons.red_dot} The column specified in the 'column_name' parameter in this function must be of DateTime data type."
            )

        if validate:
            dax_query = f"""
            define measure '{table_name}'[test] =
            var mn = MIN('{table_name}'[{column_name}])
            var ma = MAX('{table_name}'[{column_name}])
            var x = COUNTROWS(DISTINCT('{table_name}'[{column_name}]))
            var y = DATEDIFF(mn, ma, DAY) + 1
            return if(y = x, 1,0)

            EVALUATE
            SUMMARIZECOLUMNS(
            "1",[test]
            )
            """
            df = fabric.evaluate_dax(
                dataset=self._dataset_id,
                workspace=self._workspace_id,
                dax_string=dax_query,
            )
            value = df["[1]"].iloc[0]
            if value != "1":
                raise ValueError(
                    f"{icons.red_dot} The '{column_name}' within the '{table_name}' table does not contain contiguous date values."
                )

        # Mark as a date table
        t.DataCategory = "Time"
        c.IsKey = True
        print(
            f"{icons.green_dot} The '{table_name}' table has been marked as a date table using the '{column_name}' column as its primary date key."
        )

    def mark_primary_keys(self):
        """
        Identifies all primary key columns in the semantic model (columns used on the "one" side of a relationship)
        and sets the `IsKey <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.column.iskey>`_
        property to True for those columns.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        primary_keys = set()
        for r in self.model.Relationships:
            if r.FromCardinality == TOM.RelationshipEndCardinality.One:
                primary_keys.add((r.FromTable.Name, r.FromColumn.Name))
            if r.ToCardinality == TOM.RelationshipEndCardinality.One:
                primary_keys.add((r.ToTable.Name, r.ToColumn.Name))

        for table_name, column_name in sorted(primary_keys):
            c = self.model.Tables[table_name].Columns[column_name]
            if not c.IsKey:
                c.IsKey = True

    def hide_key_columns(self):
        """
        Hides all columns in the semantic model that are used in a relationship and have an
        `Int64 <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.datatype?view=analysisservices-dotnet>`_
        data type. This reduces clutter in the field list while preserving relationship functionality.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        key_columns = set()
        for r in self.model.Relationships:
            key_columns.add((r.FromTable.Name, r.FromColumn.Name))
            key_columns.add((r.ToTable.Name, r.ToColumn.Name))

        for table_name, column_name in key_columns:
            c = self.model.Tables[table_name].Columns[column_name]
            if c.DataType == TOM.DataType.Int64 and not c.IsHidden:
                c.IsHidden = True

    def has_aggs(self):
        """
        Identifies if a semantic model has any `aggregations <https://learn.microsoft.com/power-bi/transform-model/aggregations-advanced>`_.

        Parameters
        ----------

        Returns
        -------
        bool
            Indicates if the semantic model has any aggregations.
        """

        return any(c.AlternateOf is not None for c in self.all_columns())

    def is_agg_table(self, table_name: str):
        """
        Identifies if a table has `aggregations <https://learn.microsoft.com/power-bi/transform-model/aggregations-advanced>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            Indicates if the table has any aggregations.
        """

        t = self.model.Tables[table_name]

        return any(c.AlternateOf is not None for c in t.Columns)

    def has_hybrid_table(self):
        """
        Identifies if a semantic model has a `hybrid table <https://learn.microsoft.com/power-bi/connect-data/service-dataset-modes-understand#hybrid-tables>`_.

        Parameters
        ----------

        Returns
        -------
        bool
            Indicates if the semantic model has a hybrid table.
        """

        return any(self.is_hybrid_table(table_name=t.Name) for t in self.model.Tables)

    def has_date_table(self):
        """
        Identifies if a semantic model has a table marked as a `date table <https://learn.microsoft.com/power-bi/transform-model/desktop-date-tables>`_.

        Parameters
        ----------

        Returns
        -------
        bool
            Indicates if the semantic model has a table marked as a date table.
        """

        return any(self.is_date_table(table_name=t.Name) for t in self.model.Tables)

    def is_direct_lake(self):
        """
        Identifies if a semantic model is in `Direct Lake <https://learn.microsoft.com/fabric/get-started/direct-lake-overview>`_ mode.

        Parameters
        ----------

        Returns
        -------
        bool
            Indicates if the semantic model is in Direct Lake mode.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        return any(
            p.Mode == TOM.ModeType.DirectLake
            for t in self.model.Tables
            for p in t.Partitions
        )

    def is_field_parameter(self, table_name: str):
        """
        Identifies if a table is a `field parameter <https://learn.microsoft.com/power-bi/create-reports/power-bi-field-parameters>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            Indicates if the table is a field parameter.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        t = self.model.Tables[table_name]

        return (
            self.is_calculated_table(table_name=table_name)
            and t.Columns.Count in [4, 5]
            and any(
                "NAMEOF(" in p.Source.Expression.replace(" ", "") for p in t.Partitions
            )
            and all(
                "[Value" in c.SourceColumn
                for c in t.Columns
                if c.Type == TOM.ColumnType.Data
            )
            and any(
                ep.Name == "ParameterMetadata"
                for c in t.Columns
                for ep in c.ExtendedProperties
            )
        )

    def is_auto_date_table(self, table_name: str):
        """
        Identifies if a table is an `auto date/time table <https://learn.microsoft.com/power-bi/transform-model/desktop-auto-date-time>`_.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            Indicates if the table is an auto-date table.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        isAutoDate = False

        t = self.model.Tables[table_name]

        if t.Name.startswith("LocalDateTable_") or t.Name.startswith(
            "DateTableTemplate_"
        ):
            if any(
                p.SourceType == TOM.PartitionSourceType.Calculated for p in t.Partitions
            ):
                isAutoDate = True

        return isAutoDate

    def set_kpi(
        self,
        measure_name: str,
        target: Union[int, float, str],
        lower_bound: float,
        upper_bound: float,
        lower_mid_bound: Optional[float] = None,
        upper_mid_bound: Optional[float] = None,
        status_type: Optional[str] = None,
        status_graphic: Optional[str] = None,
    ):
        """
        Sets the properties to add/update a `KPI <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.kpi?view=analysisservices-dotnet>`_ for a measure.

        Parameters
        ----------
        measure_name : str
            Name of the measure.
        target : str, int, float
            The target for the KPI. This can either be a number or the name of a different measure in the semantic model.
        lower_bound: float
            The lower bound for the KPI.
        upper_bound : float
            The upper bound for the KPI.
        lower_mid_bound : float, default=None
            The lower-mid bound for the KPI. Set this if status_type is 'Centered' or 'CenteredReversed'.
        upper_mid_bound : float, default=None
            The upper-mid bound for the KPI. Set this if status_type is 'Centered' or 'CenteredReversed'.
        status_type : str, default=None
            The status type of the KPI. Options: 'Linear', 'LinearReversed', 'Centered', 'CenteredReversed'.
            Defaults to None which resolvs to 'Linear'.
        status_graphic : str, default=None
            The status graphic for the KPI.
            Defaults to 'Three Circles Colored'.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        # https://github.com/m-kovalsky/Tabular/blob/master/KPI%20Graphics.md

        if measure_name == target:
            raise ValueError(
                f"{icons.red_dot} The 'target' parameter cannot be the same measure as the 'measure_name' parameter."
            )

        if status_graphic is None:
            status_graphic = "Three Circles Colored"

        valid_status_types = [
            "Linear",
            "LinearReversed",
            "Centered",
            "CenteredReversed",
        ]
        status_type = status_type
        if status_type is None:
            status_type = "Linear"
        else:
            status_type = status_type.title().replace(" ", "")

        if status_type not in valid_status_types:
            raise ValueError(
                f"{icons.red_dot} '{status_type}' is an invalid status_type. Please choose from these options: {valid_status_types}."
            )

        if status_type in ["Linear", "LinearReversed"]:
            if upper_bound is not None or lower_mid_bound is not None:
                raise ValueError(
                    f"{icons.red_dot} The 'upper_mid_bound' and 'lower_mid_bound' parameters are not used in the 'Linear' and 'LinearReversed' status types. Make sure these parameters are set to None."
                )

            elif upper_bound <= lower_bound:
                raise ValueError(
                    f"{icons.red_dot} The upper_bound must be greater than the lower_bound."
                )

        if status_type in ["Centered", "CenteredReversed"]:
            if upper_mid_bound is None or lower_mid_bound is None:
                raise ValueError(
                    f"{icons.red_dot} The 'upper_mid_bound' and 'lower_mid_bound' parameters are necessary in the 'Centered' and 'CenteredReversed' status types."
                )
            elif upper_bound <= upper_mid_bound:
                raise ValueError(
                    f"{icons.red_dot} The upper_bound must be greater than the upper_mid_bound."
                )
            elif upper_mid_bound <= lower_mid_bound:
                raise ValueError(
                    f"{icons.red_dot} The upper_mid_bound must be greater than the lower_mid_bound."
                )
            elif lower_mid_bound <= lower_bound:
                raise ValueError(
                    f"{icons.red_dot} The lower_mid_bound must be greater than the lower_bound."
                )

        try:
            table_name = next(
                m.Parent.Name for m in self.all_measures() if m.Name == measure_name
            )
        except Exception:
            raise ValueError(
                f"{icons.red_dot} The '{measure_name}' measure does not exist in the '{self._dataset_name}' semantic model within the '{self._workspace_name}'."
            )

        graphics = [
            "Cylinder",
            "Five Bars Colored",
            "Five Boxes Colored",
            "Gauge - Ascending",
            "Gauge - Descending",
            "Road Signs",
            "Shapes",
            "Standard Arrow",
            "Three Circles Colored",
            "Three Flags Colored",
            "Three Stars Colored",
            "Three Symbols Uncircled Colored",
            "Traffic Light",
            "Traffic Light - Single",
            "Variance Arrow",
            "Status Arrow - Ascending",
            "Status Arrow - Descending",
        ]

        if status_graphic not in graphics:
            raise ValueError(
                f"{icons.red_dot} The '{status_graphic}' status graphic is not valid. Please choose from these options: {graphics}."
            )

        measure_target = True

        try:
            float(target)
            tgt = str(target)
            measure_target = False
        except Exception:
            try:
                tgt = next(
                    format_dax_object_name(m.Parent.Name, m.Name)
                    for m in self.all_measures()
                    if m.Name == target
                )
            except Exception:
                raise ValueError(
                    f"{icons.red_dot} The '{target}' measure does not exist in the '{self._dataset_name}' semantic model within the '{self._workspace_name}'."
                )

        if measure_target:
            expr = f"var x = [{measure_name}]/[{target}]\nreturn"
        else:
            expr = f"var x = [{measure_name}\nreturn"

        if status_type == "Linear":
            expr = f"{expr}\nif(isblank(x),blank(),\n\tif(x<{lower_bound},-1,\n\t\tif(x<{upper_bound},0,1)))"
        elif status_type == "LinearReversed":
            expr = f"{expr}\nif(isblank(x),blank(),\nif(x<{lower_bound},1,\n\t\tif(x<{upper_bound},0,-1)))"
        elif status_type == "Centered":
            expr = f"{expr}\nif(isblank(x),blank(),\n\tif(x<{lower_mid_bound},\n\t\tif(x<{lower_bound},-1,0),\n\t\t\tif(x<{upper_mid_bound},1,\n\t\t\t\tif(x<{upper_bound}0,-1))))"
        elif status_type == "CenteredReversed":
            expr = f"{expr}\nif(isblank(x),blank(),\n\tif(x<{lower_mid_bound},\n\t\tif(x<{lower_bound},1,0),\n\t\t\tif(x<{upper_mid_bound},-1,\n\t\t\t\tif(x<{upper_bound}0,1))))"

        kpi = TOM.KPI()
        kpi.TargetExpression = tgt
        kpi.StatusGraphic = status_graphic
        kpi.StatusExpression = expr

        ms = self.model.Tables[table_name].Measures[measure_name]
        if ms.KPI is not None:
            ms.KPI.TargetExpression = tgt
            ms.KPI.StatusGraphic = status_graphic
            ms.KPI.StatusExpression = expr
        else:
            ms.KPI = kpi

    def set_aggregations(self, table_name: str, agg_table_name: str):
        """
        Sets the `aggregations <https://learn.microsoft.com/power-bi/transform-model/aggregations-advanced>`_ (alternate of) for all the columns in an aggregation table based on a base table.

        Parameters
        ----------
        table_name : str
            Name of the base table.
        agg_table_name : str
            Name of the aggregation table.

        Returns
        -------

        """

        import Microsoft.AnalysisServices.Tabular as TOM

        for c in self.model.Tables[agg_table_name].Columns:

            dataType = c.DataType

            if dataType in [
                TOM.DataType.String,
                TOM.DataType.Boolean,
                TOM.DataType.DateTime,
            ]:
                sumType = "GroupBy"
            else:
                sumType = "Sum"

            self.set_alternate_of(
                table_name=agg_table_name,
                column_name=c.Name,
                base_table=table_name,
                base_column=c.Name,
                summarization_type=sumType,
            )

    def set_is_available_in_mdx(
        self, table_name: str, column_name: str, value: bool = False
    ):
        """
        Sets the `IsAvailableInMDX <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.column.isavailableinmdx?view=analysisservices-dotnet#microsoft-analysisservices-tabular-column-isavailableinmdx>`_ property on a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        value : bool, default=False
            The IsAvailableInMdx property value.
        """

        self.model.Tables[table_name].Columns[column_name].IsAvailableInMDX = value

    def set_summarize_by(
        self, table_name: str, column_name: str, value: Optional[str] = None
    ):
        """
        Sets the `SummarizeBy <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.column.summarizeby?view=analysisservices-dotnet#microsoft-analysisservices-tabular-column-summarizeby>`_ property on a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        value : bool, default=None
            The SummarizeBy property value.
            Defaults to none which resolves to 'Default'.
            `Aggregate valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.aggregatefunction?view=analysisservices-dotnet>`_
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        values = [
            "Default",
            "None",
            "Sum",
            "Min",
            "Max",
            "Count",
            "Average",
            "DistinctCount",
        ]
        # https://learn.microsoft.com/en-us/dotnet/api/microsoft.analysisservices.tabular.column.summarizeby?view=analysisservices-dotnet#microsoft-analysisservices-tabular-column-summarizeby

        if value is None:
            value = "Default"
        value = (
            value.capitalize()
            .replace("Distinctcount", "DistinctCount")
            .replace("Avg", "Average")
        )

        if value not in values:
            raise ValueError(
                f"{icons.red_dot} '{value}' is not a valid value for the SummarizeBy property. These are the valid values: {values}."
            )

        self.model.Tables[table_name].Columns[column_name].SummarizeBy = (
            System.Enum.Parse(TOM.AggregateFunction, value)
        )

    def set_direct_lake_behavior(self, direct_lake_behavior: str):
        """
        Sets the `Direct Lake Behavior <https://learn.microsoft.com/fabric/get-started/direct-lake-overview#fallback-behavior>`_ property for a semantic model.

        Parameters
        ----------
        direct_lake_behavior : str
            The DirectLakeBehavior property value.
            `DirectLakeBehavior valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.directlakebehavior?view=analysisservices-dotnet>`_
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        direct_lake_behavior = direct_lake_behavior.capitalize()
        if direct_lake_behavior.startswith("Auto"):
            direct_lake_behavior = "Automatic"
        elif direct_lake_behavior.startswith("Directl") or direct_lake_behavior == "Dl":
            direct_lake_behavior = "DirectLakeOnly"
        elif direct_lake_behavior.startswith("Directq") or direct_lake_behavior == "Dq":
            direct_lake_behavior = "DirectQueryOnly"

        dlValues = ["Automatic", "DirectLakeOnly", "DirectQueryOnly"]

        if direct_lake_behavior not in dlValues:
            raise ValueError(
                f"{icons.red_dot} The 'direct_lake_behavior' parameter must be one of these values: {dlValues}."
            )

        self.model.DirectLakeBehavior = System.Enum.Parse(
            TOM.DirectLakeBehavior, direct_lake_behavior
        )

    def add_table(
        self,
        name: str,
        description: Optional[str] = None,
        data_category: Optional[str] = None,
        hidden: bool = False,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds a table to the semantic model.

        Parameters
        ----------
        name : str
            Name of the table.
        description : str, default=None
            A description of the table.
        data_catgegory : str, default=None
            The data category for the table.
        hidden : bool, default=False
            Whether the table is hidden or visible.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.

        Returns
        -------
        TOM.Object
            The table which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        t = TOM.Table()
        t.Name = name
        if description is not None:
            t.Description = description
        if data_category is not None:
            t.DataCategory = data_category
        if lineage_tag is not None:
            t.LineageTag = lineage_tag
        else:
            t.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            t.SourceLineageTag = source_lineage_tag
        t.Hidden = hidden
        self.model.Tables.Add(t)
        return t

    def add_calculated_table(
        self,
        name: str,
        expression: str,
        description: Optional[str] = None,
        data_category: Optional[str] = None,
        hidden: bool = False,
        lineage_tag: Optional[str] = None,
        source_lineage_tag: Optional[str] = None,
    ):
        """
        Adds a calculated table to the semantic model.

        Parameters
        ----------
        name : str
            Name of the table.
        expression : str
            The DAX expression for the calculated table.
        description : str, default=None
            A description of the table.
        data_catgegory : str, default=None
            The data category for the table.
        hidden : bool, default=False
            Whether the table is hidden or visible.
        lineage_tag : str, default=None
            A tag that represents the lineage of the object.
        source_lineage_tag : str, default=None
            A tag that represents the lineage of the source for the object.

        Returns
        -------
        TOM.Object
            The table which was created.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        par = TOM.Partition()
        par.Name = name
        par.Mode = TOM.ModeType.Import

        parSource = TOM.CalculatedPartitionSource()
        parSource.Expression = expression
        par.Source = parSource

        t = TOM.Table()
        t.Name = name
        if description is not None:
            t.Description = description
        if data_category is not None:
            t.DataCategory = data_category
        if lineage_tag is not None:
            t.LineageTag = lineage_tag
        else:
            t.LineageTag = generate_guid()
        if source_lineage_tag is not None:
            t.SourceLineageTag = source_lineage_tag
        t.Hidden = hidden
        t.Partitions.Add(par)
        self.model.Tables.Add(t)

        return t

    def add_field_parameter(
        self,
        table_name: str,
        objects: List[str],
        object_names: List[str] = None,
        hierarchy_names: List[str] = None,
    ):
        """
        Adds a `field parameter <https://learn.microsoft.com/power-bi/create-reports/power-bi-field-parameters>`_ to the semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        objects : typing.List[str]
            The columns/measures to be included in the field parameter.
            Columns must be specified as such : 'Table Name'[Column Name].
            Measures may be formatted as '[Measure Name]' or 'Measure Name'.
        object_names : typing.List[str], default=None
            The corresponding visible name for the measures/columns in the objects list.
            Defaults to None which shows the measure/column name.
        hierarchy_names : typing.List[str], default=None
            The corresponding hierarchy name for the measures/columns in the objects list if they are to be added to a hierarchy.
             Defaults to None which adds all fields to the same level (i.e. no hierarchy).

            For details see `here <https://www.youtube.com/watch?v=5G_xSJy5muo>`_.

        Returns
        -------
        TOM.Object
            The table which was created.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        if isinstance(objects, str):
            raise ValueError(
                f"{icons.red_dot} The 'objects' parameter must be a list of columns/measures."
            )

        if len(objects) == 1:
            raise ValueError(
                f"{icons.red_dot} There must be more than one object (column/measure) within the objects parameter."
            )

        if object_names is not None and len(objects) != len(object_names):
            raise ValueError(
                f"{icons.red_dot} If the 'object_names' parameter is specified, it must correspond exactly to the 'objects' parameter."
            )

        if hierarchy_names is not None and len(objects) != len(hierarchy_names):
            raise ValueError(
                f"{icons.red_dot} If the 'hierarchy_names' parameter is specified, it must correspond exactly to the 'objects' parameter."
            )

        # Measures lookup
        measure_lookup = {}
        for m in self.all_measures():
            measure_lookup[m.Name] = m
            measure_lookup[f"[{m.Name}]"] = m

        # Columns lookup
        column_lookup = {}
        for c in self.all_columns():
            key1 = f"{c.Parent.Name}[{c.Name}]"
            key2 = format_dax_object_name(c.Parent.Name, c.Name)
            column_lookup[key1] = c
            column_lookup[key2] = c

        def resolve_object(o):
            """
            Resolves an object string to a Measure or Column.
            Returns a dict or None.
            """
            if o in measure_lookup:
                m = measure_lookup[o]
                return {"type": "Measure", "name": m.Name, "table": m.Parent.Name}

            if o in column_lookup:
                c = column_lookup[o]
                return {
                    "type": "Column",
                    "name": c.Name,
                    "table": c.Parent.Name,
                    "full_name": format_dax_object_name(c.Parent.Name, c.Name),
                }

            return None

        rows = []

        for index, o in enumerate(objects):
            resolved = resolve_object(o)

            if not resolved:
                raise ValueError(
                    f"{icons.red_dot} The '{o} object does not exist in the semantic model."
                )

            obj_type = resolved["type"]
            name = resolved["name"]

            display_name = (
                object_names[index] if index < len(object_names or []) else None
            )
            h_name = (
                hierarchy_names[index] if index < len(hierarchy_names or []) else None
            )

            obj_name = display_name or name

            if obj_type == "Measure":
                expr = f'("{obj_name}", NAMEOF([{name}]), {index}'
            else:
                full_object_name = resolved["full_name"]
                expr = f'("{obj_name}", NAMEOF({full_object_name}), {index}'

            if h_name:
                expr += f', "{h_name}"'

            expr += ")"

            rows.append(f"\t{expr}")

        calc_table_expr = "{\n" + ",\n".join(rows) + "\n}"

        # Build calc table and columns
        t = self.add_calculated_table(name=table_name, expression=calc_table_expr)

        col2 = f"{table_name} Fields"
        col3 = f"{table_name} Order"

        self.add_calculated_table_column(
            table_name=table_name,
            column_name=table_name,
            source_column="[Value1]",
            data_type="String",
            hidden=False,
        )
        self.add_calculated_table_column(
            table_name=table_name,
            column_name=col2,
            source_column="[Value2]",
            data_type="String",
            hidden=True,
        )
        self.add_calculated_table_column(
            table_name=table_name,
            column_name=col3,
            source_column="[Value3]",
            data_type="Int64",
            hidden=True,
        )
        if hierarchy_names:
            self.add_calculated_table_column(
                table_name=table_name,
                column_name="Grouping",
                source_column="[Value4]",
                data_type="String",
                hidden=False,
            )

        self.set_extended_property(
            object=self.model.Tables[table_name].Columns[col2],
            extended_property_type="Json",
            name="ParameterMetadata",
            value='{"version":3,"kind":2}',
        )

        rcd = TOM.RelatedColumnDetails()
        gpc = TOM.GroupByColumn()
        gpc.GroupingColumn = self.model.Tables[table_name].Columns[col2]
        rcd.GroupByColumns.Add(gpc)

        # Update column properties
        self.model.Tables[table_name].Columns[col2].SortByColumn = self.model.Tables[
            table_name
        ].Columns[col3]
        self.model.Tables[table_name].Columns[table_name].RelatedColumnDetails = rcd

        self._tables_added.append(table_name)

        return t

    def remove_vertipaq_annotations(self):
        """
        Removes the annotations set using the set_vertipaq_annotations function.
        """

        for a in self.model.Model.Annotations:
            if a.Name.startswith("Vertipaq_"):
                self.remove_annotation(object=self.model.Model, name=a.Name)
        for t in self.model.Tables:
            for a in t.Annotations:
                if a.Name.startswith("Vertipaq_"):
                    self.remove_annotation(object=t, name=a.Name)
            for c in t.Columns:
                for a in c.Annotations:
                    if a.Name.startswith("Vertipaq_"):
                        self.remove_annotation(object=c, name=a.Name)
            for h in t.Hierarchies:
                for a in h.Annotations:
                    if a.Name.startswith("Vertipaq_"):
                        self.remove_annotation(object=h, name=a.Name)
            for p in t.Partitions:
                for a in p.Annotations:
                    if a.Name.startswith("Vertipaq_"):
                        self.remove_annotation(object=p, name=a.Name)
        for r in self.model.Relationships:
            for a in r.Annotations:
                if a.Name.startswith("Vertipaq_"):
                    self.remove_annotation(object=r, name=a.Name)

    def set_vertipaq_annotations(self):
        """
        Saves Vertipaq Analyzer statistics as annotations on objects in the semantic model.
        """

        from sempy_labs._list_functions import list_tables

        fabric.refresh_tom_cache(workspace=self._workspace_id)

        dfT = list_tables(
            dataset=self._dataset_id, workspace=self._workspace_id, extended=True
        )
        dfC = fabric.list_columns(
            dataset=self._dataset_id, workspace=self._workspace_id, extended=True
        )
        dfP = fabric.list_partitions(
            dataset=self._dataset_id, workspace=self._workspace_id, extended=True
        )
        dfH = fabric.list_hierarchies(
            dataset=self._dataset_id, workspace=self._workspace_id, extended=True
        )
        dfR = list_relationships(
            dataset=self._dataset_id, workspace=self._workspace_id, extended=True
        )

        # Build dict-indexed lookups so each object below resolves in O(1)
        # instead of doing an O(N) pandas filter per object (which adds up
        # to O(N^2) overall on large models).
        dfT_idx = {row["Name"]: row for _, row in dfT.iterrows()}
        dfC_idx = {
            (row["Table Name"], row["Column Name"]): row for _, row in dfC.iterrows()
        }
        dfP_idx = {
            (row["Table Name"], row["Partition Name"]): row for _, row in dfP.iterrows()
        }
        dfH_idx = {
            (row["Table Name"], row["Hierarchy Name"]): row for _, row in dfH.iterrows()
        }
        dfR_idx = {row["Relationship Name"]: row for _, row in dfR.iterrows()}

        for t in self.model.Tables:
            row = dfT_idx.get(t.Name)
            if row is not None:
                rowCount = str(row["Row Count"])
                totalSize = str(row["Total Size"])
                dict_size = str(row["Dictionary Size"])
                data_size = str(row["Data Size"])
                hierarchy_size = str(row["Hierarchy Size"])
                user_hierarchy_size = str(row["User Hierarchy Size"])
                relationship_size = str(row["Relationship Size"])
                pct_db = str(row["% DB"])

                self.set_annotation(object=t, name="Vertipaq_RowCount", value=rowCount)
                self.set_annotation(
                    object=t, name="Vertipaq_TotalSize", value=totalSize
                )
                self.set_annotation(object=t, name="Vertipaq_DataSize", value=data_size)
                self.set_annotation(
                    object=t, name="Vertipaq_DictionarySize", value=dict_size
                )
                self.set_annotation(
                    object=t, name="Vertipaq_HierarchySize", value=hierarchy_size
                )
                self.set_annotation(
                    object=t,
                    name="Vertipaq_UserHierarchySize",
                    value=user_hierarchy_size,
                )
                self.set_annotation(
                    object=t, name="Vertipaq_RelationshipSize", value=relationship_size
                )
                self.set_annotation(object=t, name="Vertipaq_%DB", value=pct_db)
            for c in t.Columns:
                row = dfC_idx.get((t.Name, c.Name))
                if row is not None:
                    totalSize = str(row["Total Size"])
                    dataSize = str(row["Data Size"])
                    dictSize = str(row["Dictionary Size"])
                    hierSize = str(row["Hierarchy Size"])
                    is_resident = str(row["Is Resident"])
                    temp = str(row["Temperature"])
                    card = str(row["Column Cardinality"])
                    last_accessed = str(row["Last Accessed"])
                    self.set_annotation(
                        object=c, name="Vertipaq_TotalSize", value=totalSize
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_DataSize", value=dataSize
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_DictionarySize", value=dictSize
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_HierarchySize", value=hierSize
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_Cardinality", value=card
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_IsResident", value=is_resident
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_Temperature", value=temp
                    )
                    self.set_annotation(
                        object=c, name="Vertipaq_LastAccessed", value=last_accessed
                    )
            for p in t.Partitions:
                row = dfP_idx.get((t.Name, p.Name))
                if row is not None:
                    recordCount = str(row["Record Count"])
                    segmentCount = str(row["Segment Count"])
                    rpS = str(row["Records per Segment"])
                    self.set_annotation(
                        object=p, name="Vertipaq_RecordCount", value=recordCount
                    )
                    self.set_annotation(
                        object=p, name="Vertipaq_SegmentCount", value=segmentCount
                    )
                    self.set_annotation(
                        object=p, name="Vertipaq_RecordsPerSegment", value=rpS
                    )
            for h in t.Hierarchies:
                row = dfH_idx.get((t.Name, h.Name))
                if row is not None:
                    usedSize = str(row["Used Size"])
                    self.set_annotation(
                        object=h, name="Vertipaq_UsedSize", value=usedSize
                    )
        for r in self.model.Relationships:
            row = dfR_idx.get(r.Name)
            if row is not None:
                relSize = str(row["Used Size"])
                mult = str(row["Multiplicity"])
                self.set_annotation(object=r, name="Vertipaq_UsedSize", value=relSize)
                self.set_annotation(object=r, name="Vertipaq_Multiplicity", value=mult)
        try:
            runId = self.get_annotation_value(object=self.model, name="Vertipaq_Run")
            runId = str(int(runId) + 1)
        except Exception:
            runId = "1"
        self.set_annotation(object=self.model, name="Vertipaq_Run", value=runId)

        icons.sll_tags.append("VertipaqAnnotations")

    def row_count(self, object: Union["TOM.Partition", "TOM.Table"]):
        """
        Obtains the row count of a table or partition within a semantic model.

        Parameters
        ----------
        object : TOM Object
            The table/partition object within the semantic model.

        Returns
        -------
        int
            Number of rows within the TOM object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        if objType == TOM.ObjectType.Table:
            result = self.get_annotation_value(object=object, name="Vertipaq_RowCount")
        elif objType == TOM.ObjectType.Partition:
            result = self.get_annotation_value(
                object=object, name="Vertipaq_RecordCount"
            )

        return int(result) if result is not None else 0

    def records_per_segment(self, object: "TOM.Partition"):
        """
        Obtains the records per segment of a partition within a semantic model.

        Parameters
        ----------
        object : TOM Object
            The partition object within the semantic model.

        Returns
        -------
        float
            Number of records per segment within the partition.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        if objType == TOM.ObjectType.Partition:
            result = self.get_annotation_value(
                object=object, name="Vertipaq_RecordsPerSegment"
            )

        return float(result) if result is not None else 0

    def used_size(self, object: Union["TOM.Hierarchy", "TOM.Relationship"]):
        """
        Obtains the used size of a hierarchy or relationship within a semantic model.

        Parameters
        ----------
        object : TOM Object
            The hierarhcy/relationship object within the semantic model.

        Returns
        -------
        int
            Used size of the TOM object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType

        if objType == TOM.ObjectType.Hierarchy:
            result = self.get_annotation_value(object=object, name="Vertipaq_UsedSize")
        elif objType == TOM.ObjectType.Relationship:
            result = self.get_annotation_value(object=object, name="Vertipaq_UsedSize")

        return int(result) if result is not None else 0

    def data_size(self, column: "TOM.Column"):
        """
        Obtains the data size of a column within a semantic model.

        Parameters
        ----------
        column : TOM Object
            The column object within the semantic model.

        Returns
        -------
        int
            Data size of the TOM column.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            result = self.get_annotation_value(object=column, name="Vertipaq_DataSize")

        return int(result) if result is not None else 0

    def dictionary_size(self, column: "TOM.Column"):
        """
        Obtains the dictionary size of a column within a semantic model.

        Parameters
        ----------
        column : TOM Object
            The column object within the semantic model.

        Returns
        -------
        int
            Dictionary size of the TOM column.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            result = self.get_annotation_value(
                object=column, name="Vertipaq_DictionarySize"
            )

        return int(result) if result is not None else 0

    def total_size(self, object: Union["TOM.Table", "TOM.Column"]):
        """
        Obtains the data size of a table/column within a semantic model.

        Parameters
        ----------
        object : TOM Object
            The table/column object within the semantic model.

        Returns
        -------
        int
            Total size of the TOM table/column.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        if object.ObjectType not in [TOM.ObjectType.Table, TOM.ObjectType.Column]:
            raise ValueError(
                f"{icons.red_dot} The 'object' parameter must be a Table or Column object."
            )

        result = self.get_annotation_value(object=object, name="Vertipaq_TotalSize")

        return int(result) if result is not None else 0

    def cardinality(self, column: "TOM.Column"):
        """
        Obtains the cardinality of a column within a semantic model.

        Parameters
        ----------
        column : TOM Object
            The column object within the semantic model.

        Returns
        -------
        int
            Cardinality of the TOM column.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = column.ObjectType

        if objType == TOM.ObjectType.Column:
            result = self.get_annotation_value(
                object=column, name="Vertipaq_Cardinality"
            )

        return int(result) if result is not None else 0

    def depends_on(self, object, dependencies: pd.DataFrame):
        """
        Obtains the objects on which the specified object depends.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection, Microsoft.AnalysisServices.Tabular.ColumnCollection, Microsoft.AnalysisServices.Tabular.MeasureCollection
            Objects on which the specified object depends.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        obj_type = object.ObjectType
        obj_name = object.Name

        if object.ObjectType == TOM.ObjectType.CalculationItem:
            obj_parent_name = object.Parent.Table.Name
        else:
            obj_parent_name = object.Parent.Name

        if obj_type == TOM.ObjectType.Table:
            obj_parent_name = obj_name
            object_types = ["Table", "Calc Table"]
        elif obj_type == TOM.ObjectType.Column:
            object_types = ["Column", "Calc Column"]
        elif obj_type == TOM.ObjectType.CalculationItem:
            object_types = ["Calculation Item"]
        else:
            object_types = [str(obj_type)]

        fil = dependencies[
            (dependencies["Object Type"].isin(object_types))
            & (dependencies["Table Name"] == obj_parent_name)
            & (dependencies["Object Name"] == obj_name)
        ]
        meas = (
            fil[fil["Referenced Object Type"] == "Measure"]["Referenced Object"]
            .unique()
            .tolist()
        )
        cols = (
            fil[fil["Referenced Object Type"].isin(["Column", "Calc Column"])][
                "Referenced Full Object Name"
            ]
            .unique()
            .tolist()
        )
        tbls = (
            fil[fil["Referenced Object Type"].isin(["Table", "Calc Table"])][
                "Referenced Table"
            ]
            .unique()
            .tolist()
        )
        for m in self.all_measures():
            if m.Name in meas:
                yield m
        for c in self.all_columns():
            if format_dax_object_name(c.Parent.Name, c.Name) in cols:
                yield c
        for t in self.model.Tables:
            if t.Name in tbls:
                yield t

    def referenced_by(self, object, dependencies: pd.DataFrame):
        """
        Obtains the objects which reference the specified object.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.TableCollection, Microsoft.AnalysisServices.Tabular.ColumnCollection, Microsoft.AnalysisServices.Tabular.MeasureCollection
            Objects which reference the specified object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        objType = object.ObjectType
        objName = object.Name
        objParentName = object.Parent.Name

        if objType == TOM.ObjectType.Table:
            objParentName = objName

        fil = dependencies[
            (dependencies["Referenced Object Type"] == str(objType))
            & (dependencies["Referenced Table"] == objParentName)
            & (dependencies["Referenced Object"] == objName)
        ]
        meas = fil[fil["Object Type"] == "Measure"]["Object Name"].unique().tolist()
        cols = (
            fil[fil["Object Type"].isin(["Column", "Calc Column"])]["Full Object Name"]
            .unique()
            .tolist()
        )
        tbls = (
            fil[fil["Object Type"].isin(["Table", "Calc Table"])]["Table Name"]
            .unique()
            .tolist()
        )
        for m in self.all_measures():
            if m.Name in meas:
                yield m
        for c in self.all_columns():
            if format_dax_object_name(c.Parent.Name, c.Name) in cols:
                yield c
        for t in self.model.Tables:
            if t.Name in tbls:
                yield t

    def _get_expression(self, object):
        """
        Helper function to get the expression for any given TOM object.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        valid_objects = [
            TOM.ObjectType.Measure,
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.CalculationItem,
        ]

        if object.ObjectType not in valid_objects:
            raise ValueError(
                f"{icons.red_dot} The 'object' parameter must be one of these types: {valid_objects}."
            )

        if object.ObjectType == TOM.ObjectType.Measure:
            expr = object.Expression
        elif object.ObjectType == TOM.ObjectType.Table:
            part = next(p for p in object.Partitions)
            if part.SourceType == TOM.PartitionSourceType.Calculated:
                expr = part.Source.Expression
        elif object.ObjectType == TOM.ObjectType.Column:
            if object.Type == TOM.ColumnType.Calculated:
                expr = object.Expression
        elif object.ObjectType == TOM.ObjectType.CalculationItem:
            expr = object.Expression
        else:
            return

        return expr

    def fully_qualified_measures(
        self, object: "TOM.Measure", dependencies: pd.DataFrame
    ):
        """
        Obtains all fully qualified measure references for a given object.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.MeasureCollection
            All fully qualified measure references for a given object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        dependencies = dependencies[
            dependencies["Object Name"] == dependencies["Parent Node"]
        ]

        expr = self._get_expression(object=object)

        for obj in self.depends_on(object=object, dependencies=dependencies):
            if obj.ObjectType == TOM.ObjectType.Measure:
                if (f"{obj.Parent.Name}[{obj.Name}]" in expr) or (
                    format_dax_object_name(obj.Parent.Name, obj.Name) in expr
                ):
                    yield obj

    def unqualified_columns(self, object, dependencies: pd.DataFrame):
        """
        Obtains all unqualified column references for a given object.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        dependencies : pandas.DataFrame
            A pandas dataframe with the output of the 'get_model_calc_dependencies' function.

        Returns
        -------
        Microsoft.AnalysisServices.Tabular.ColumnCollection
            All unqualified column references for a given object.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        dependencies = dependencies[
            dependencies["Object Name"] == dependencies["Parent Node"]
        ]

        expr = self._get_expression(object=object)

        def create_pattern(tableList, b):
            patterns = [
                r"(?<!" + re.escape(table) + r")(?<!'" + re.escape(table) + r"')"
                for table in tableList
            ]
            combined_pattern = "".join(patterns) + re.escape(f"[{b}]")
            return combined_pattern

        for obj in self.depends_on(object=object, dependencies=dependencies):
            if obj.ObjectType == TOM.ObjectType.Column:
                tableList = []
                for c in self.all_columns():
                    if c.Name == obj.Name:
                        tableList.append(c.Parent.Name)
                if (
                    re.search(
                        create_pattern(tableList, obj.Name),
                        expr,
                    )
                    is not None
                ):
                    yield obj

    def is_direct_lake_using_view(self):
        """
        Identifies whether a semantic model is in Direct lake mode and uses views from the lakehouse.

        Parameters
        ----------

        Returns
        -------
        bool
            An indicator whether a semantic model is in Direct lake mode and uses views from the lakehouse.
        """

        usingView = False

        if self.is_direct_lake():
            df = check_fallback_reason(
                dataset=self._dataset_id, workspace=self._workspace_id
            )
            df_filt = df[df["FallbackReasonID"] == 2]

            if len(df_filt) > 0:
                usingView = True

        return usingView

    def has_incremental_refresh_policy(self, object):
        """
        Identifies whether a table has an `incremental refresh <https://learn.microsoft.com/power-bi/connect-data/incremental-refresh-overview>`_ policy.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model. Accepts either a table or the model object.

        Returns
        -------
        bool
            An indicator whether a table has an incremental refresh policy.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        if object.ObjectType == TOM.ObjectType.Table:
            if object.RefreshPolicy is not None:
                return True
            else:
                return False
        elif object.ObjectType == TOM.ObjectType.Model:
            rp = False
            for t in self.model.Tables:
                if t.RefreshPolicy is not None:
                    rp = True
            return rp
        else:
            raise NotImplementedError

    def show_incremental_refresh_policy(self, table_name: str):
        """
        Prints the `incremental refresh <https://learn.microsoft.com/power-bi/connect-data/incremental-refresh-overview>`_ policy for a table.

        Parameters
        ----------
        table_name : str
            Name of the table.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        rp = self.model.Tables[table_name].RefreshPolicy

        if rp is None:
            print(
                f"{icons.yellow_dot} The '{table_name}' table in the '{self._dataset_name}' semantic model within the '{self._workspace_name}' workspace does not have an incremental refresh policy."
            )
        else:
            print(f"Table Name: {table_name}")
            rwGran = str(rp.RollingWindowGranularity).lower()
            icGran = str(rp.IncrementalGranularity).lower()
            if rp.RollingWindowPeriods > 1:
                print(
                    f"Archive data starting {icons.start_bold}{rp.RollingWindowPeriods} {rwGran}s{icons.end_bold} before refresh date."
                )
            else:
                print(
                    f"Archive data starting {icons.start_bold}{rp.RollingWindowPeriods} {rwGran}{icons.end_bold} before refresh date."
                )
            if rp.IncrementalPeriods > 1:
                print(
                    f"Incrementally refresh data {icons.start_bold}{rp.IncrementalPeriods} {icGran}s{icons.end_bold} before refresh date."
                )
            else:
                print(
                    f"Incrementally refresh data {icons.start_bold}{rp.IncrementalPeriods} {icGran}{icons.end_bold} before refresh date."
                )

            if rp.Mode == TOM.RefreshPolicyMode.Hybrid:
                print(
                    f"{icons.checked} Get the latest data in real time with DirectQuery (Premium only)"
                )
            else:
                print(
                    f"{icons.unchecked} Get the latest data in real time with DirectQuery (Premium only)"
                )
            if rp.IncrementalPeriodsOffset == -1:
                print(f"{icons.checked} Only refresh complete days")
            else:
                print(f"{icons.unchecked} Only refresh complete days")
            if len(rp.PollingExpression) > 0:
                pattern = r"\[([^\]]+)\]"
                match = re.search(pattern, rp.PollingExpression)
                if match:
                    col = match[0][1:-1]
                    fullCol = format_dax_object_name(table_name, col)
                    print(
                        f"{icons.checked} Detect data changes: {icons.start_bold}{fullCol}{icons.end_bold}"
                    )
            else:
                print(f"{icons.unchecked} Detect data changes")

    def update_incremental_refresh_policy(
        self,
        table_name: str,
        incremental_granularity: str,
        incremental_periods: int,
        rolling_window_granularity: str,
        rolling_window_periods: int,
        only_refresh_complete_days: bool = False,
        detect_data_changes_column: Optional[str] = None,
    ):
        """
        Updates the `incremental refresh <https://learn.microsoft.com/power-bi/connect-data/incremental-refresh-overview>`_ policy for a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        incremental_granularity : str
            Granularity of the (most recent) incremental refresh range.
        incremental_periods : int
            Number of periods for the incremental refresh range.
        rolling_window_granularity : str
            Target granularity of the rolling window for the whole semantic model.
        rolling_window_periods : int
            Number of periods for the rolling window for the whole semantic model.
        only_refresh_complete_days : bool, default=False
            Lag or leading periods from Now() to the rolling window head.
        detect_data_changes_column : str, default=None
            The column to use for detecting data changes.
            Defaults to None which resolves to not detecting data changes.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if not self.has_incremental_refresh_policy(
            object=self.model.Tables[table_name]
        ):
            print(
                f"The '{table_name}' table does not have an incremental refresh policy."
            )
            return

        granularities = ["Day", "Month", "Quarter", "Year"]

        incremental_granularity = incremental_granularity.capitalize()
        rolling_window_granularity = rolling_window_granularity.capitalize()

        if incremental_granularity not in granularities:
            raise ValueError(
                f"{icons.red_dot} Invalid 'incremental_granularity' value. Please choose from the following options: {granularities}."
            )

        if rolling_window_granularity not in granularities:
            raise ValueError(
                f"{icons.red_dot} Invalid 'rolling_window_granularity' value. Please choose from the following options: {granularities}."
            )

        if rolling_window_periods < 1:
            raise ValueError(
                f"{icons.red_dot} Invalid 'rolling_window_periods' value. Must be a value greater than 0."
            )

        if incremental_periods < 1:
            raise ValueError(
                f"{icons.red_dot} Invalid 'incremental_periods' value. Must be a value greater than 0."
            )

        t = self.model.Tables[table_name]

        if detect_data_changes_column is not None:
            dc = t.Columns[detect_data_changes_column]

            if dc.DataType != TOM.DataType.DateTime:
                raise ValueError(
                    f"{icons.red_dot} Invalid 'detect_data_changes_column' parameter. This column must be of DateTime data type."
                )

        rp = TOM.BasicRefreshPolicy()
        rp.IncrementalPeriods = incremental_periods
        rp.IncrementalGranularity = System.Enum.Parse(
            TOM.RefreshGranularityType, incremental_granularity
        )
        rp.RollingWindowPeriods = rolling_window_periods
        rp.RollingWindowGranularity = System.Enum.Parse(
            TOM.RefreshGranularityType, rolling_window_granularity
        )
        rp.SourceExpression = t.RefreshPolicy.SourceExpression
        # A hybrid policy (real-time DirectQuery partition) stays hybrid.
        rp.Mode = t.RefreshPolicy.Mode

        if only_refresh_complete_days:
            rp.IncrementalPeriodsOffset = -1
        else:
            rp.IncrementalPeriodsOffset = 0

        if detect_data_changes_column is not None:
            rp.PollingExpression = _polling_expression(
                table_name, detect_data_changes_column
            )
        else:
            rp.PollingExpression = None

        t.RefreshPolicy = rp

        self.show_incremental_refresh_policy(table_name=table_name)

    def add_incremental_refresh_policy(
        self,
        table_name: str,
        column_name: str,
        start_date: str,
        end_date: str,
        incremental_granularity: str,
        incremental_periods: int,
        rolling_window_granularity: str,
        rolling_window_periods: int,
        only_refresh_complete_days: bool = False,
        detect_data_changes_column: Optional[str] = None,
    ):
        """
        Adds an `incremental refresh <https://learn.microsoft.com/power-bi/connect-data/incremental-refresh-overview>`_ policy for a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            The DateTime column to be used for the RangeStart and RangeEnd parameters.
        start_date : str
            The date to be used for the RangeStart parameter.
        end_date : str
            The date to be used for the RangeEnd parameter.
        incremental_granularity : str
            Granularity of the (most recent) incremental refresh range.
        incremental_periods : int
            Number of periods for the incremental refresh range.
        rolling_window_granularity : str
            Target granularity of the rolling window for the whole semantic model.
        rolling_window_periods : int
            Number of periods for the rolling window for the whole semantic model.
        only_refresh_complete_days : bool, default=False
            Lag or leading periods from Now() to the rolling window head.
        detect_data_changes_column : str, default=None
            The column to use for detecting data changes.
            Defaults to None which resolves to not detecting data changes.
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        # https://learn.microsoft.com/en-us/power-bi/connect-data/incremental-refresh-configure

        incGran = ["Day", "Month", "Quarter", "Year"]

        incremental_granularity = incremental_granularity.capitalize()
        rolling_window_granularity = rolling_window_granularity.capitalize()

        if incremental_granularity not in incGran:
            raise ValueError(
                f"{icons.red_dot} Invalid 'incremental_granularity' value. Please choose from the following options: {incGran}."
            )

        if rolling_window_granularity not in incGran:
            raise ValueError(
                f"{icons.red_dot} Invalid 'rolling_window_granularity' value. Please choose from the following options: {incGran}."
            )

        if rolling_window_periods < 1:
            raise ValueError(
                f"{icons.red_dot} Invalid 'rolling_window_periods' value. Must be a value greater than 0."
            )

        if incremental_periods < 1:
            raise ValueError(
                f"{icons.red_dot} Invalid 'incremental_periods' value. Must be a value greater than 0."
            )

        date_format = "%m/%d/%Y"

        date_obj_start = datetime.strptime(start_date, date_format)
        date_obj_end = datetime.strptime(end_date, date_format)

        if date_obj_end <= date_obj_start:
            raise ValueError(
                f"{icons.red_dot} Invalid 'start_date' or 'end_date'. The 'end_date' must be after the 'start_date'."
            )

        t = self.model.Tables[table_name]

        c = t.Columns[column_name]
        fcName = format_dax_object_name(table_name, column_name)
        dType = c.DataType

        if dType != TOM.DataType.DateTime:
            raise ValueError(
                f"{icons.red_dot} The {fcName} column is of '{dType}' data type. The column chosen must be of DateTime data type."
            )

        if detect_data_changes_column is not None:
            dc = t.Columns[detect_data_changes_column]
            dcType = dc.DataType

            if dcType != TOM.DataType.DateTime:
                raise ValueError(
                    f"{icons.red_dot} Invalid 'detect_data_changes_column' parameter. This column must be of DateTime data type."
                )

        # Start changes:

        # Update partition expression
        partitions = list(t.Partitions)
        if not partitions or any(
            p.SourceType != TOM.PartitionSourceType.M for p in partitions
        ):
            raise ValueError(
                f"{icons.red_dot} Invalid partition source type. Incremental refresh can only be set up if the table's partition is an M-partition."
            )
        # The M query knows the column by its source column name.
        source_expression = _add_range_filter(
            str(partitions[0].Source.Expression or ""),
            str(getattr(c, "SourceColumn", "") or column_name),
        )
        partitions[0].Source.Expression = source_expression

        # Add (or update) the RangeStart and RangeEnd parameters, which are
        # shared by every table with an incremental refresh policy.
        for parameter, date_obj in (
            ("RangeStart", date_obj_start),
            ("RangeEnd", date_obj_end),
        ):
            parameter_expression = (
                f"#datetime({date_obj.year}, {date_obj.month}, {date_obj.day}, 0, 0, 0) "
                'meta [IsParameterQuery=true, Type="DateTime", IsParameterQueryRequired=true]'
            )
            if self.model.Expressions.ContainsName(parameter):
                self.model.Expressions[parameter].Expression = parameter_expression
            else:
                self.add_expression(name=parameter, expression=parameter_expression)

        # Update properties
        rp = TOM.BasicRefreshPolicy()
        rp.IncrementalPeriods = incremental_periods
        rp.IncrementalGranularity = System.Enum.Parse(
            TOM.RefreshGranularityType, incremental_granularity
        )
        rp.RollingWindowPeriods = rolling_window_periods
        rp.RollingWindowGranularity = System.Enum.Parse(
            TOM.RefreshGranularityType, rolling_window_granularity
        )
        rp.SourceExpression = source_expression

        if only_refresh_complete_days:
            rp.IncrementalPeriodsOffset = -1
        else:
            rp.IncrementalPeriodsOffset = 0

        if detect_data_changes_column is not None:
            rp.PollingExpression = _polling_expression(
                table_name, detect_data_changes_column
            )

        t.RefreshPolicy = rp

        self.show_incremental_refresh_policy(table_name=table_name)

    def remove_incremental_refresh_policy(self, table_name: str):
        """
        Removes the `incremental refresh <https://learn.microsoft.com/power-bi/connect-data/incremental-refresh-overview>`_ policy of a table within a semantic model.

        The partitions created by the policy (policy range partitions) are replaced by a single
        M partition which uses the policy's source expression. That expression still filters the
        data by the RangeStart and RangeEnd parameters, so adjust it as needed.

        Parameters
        ----------
        table_name : str
            Name of the table.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        t = self.model.Tables[table_name]
        rp = t.RefreshPolicy
        if rp is None:
            print(
                f"{icons.yellow_dot} The '{table_name}' table does not have an incremental refresh policy."
            )
            return

        source_expression = str(rp.SourceExpression or "")
        policy_partitions = [
            p
            for p in t.Partitions
            if p.SourceType == TOM.PartitionSourceType.PolicyRange
        ]
        if policy_partitions:
            if not source_expression:
                raise ValueError(
                    f"{icons.red_dot} The incremental refresh policy of the '{table_name}' table has no source expression, so its partitions cannot be replaced."
                )
            for p in policy_partitions:
                t.Partitions.Remove(p)
            partition = TOM.Partition()
            name = table_name
            i = 1
            while t.Partitions.ContainsName(name):
                name = f"{table_name} {i}"
                i += 1
            partition.Name = name
            partition.Mode = TOM.ModeType.Import
            source = TOM.MPartitionSource()
            source.Expression = source_expression
            partition.Source = source
            t.Partitions.Add(partition)

        t.RefreshPolicy = None
        print(
            f"{icons.green_dot} The incremental refresh policy of the '{table_name}' table has been removed."
        )

    def apply_refresh_policy(
        self,
        table_name: str,
        effective_date: Optional[datetime] = None,
        refresh: bool = True,
        max_parallelism: Optional[int] = 0,
    ):
        """
        `Applies the incremental refresh <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.table.applyrefreshpolicy?view=analysisservices-dotnet#microsoft-analysisservices-tabular-table-applyrefreshpolicy(system-boolean-system-int32)>`_ policy for a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        effective_date : DateTime, default=None
            The effective date that is used when calculating the partitioning scheme.
        refresh : bool, default=True
            An indication if partitions of the table should be refreshed or not; the default behavior is to do the refresh.
        max_parallelism : int, default=0
            The degree of parallelism during the refresh execution.
        """

        self.model.Tables[table_name].ApplyRefreshPolicy(
            effectiveDate=effective_date,
            refresh=refresh,
            maxParallelism=max_parallelism,
        )

    def set_data_coverage_definition(
        self, table_name: str, partition_name: str, expression: str
    ):
        """
        Sets the `data coverage definition <https://learn.microsoft.com/analysis-services/tom/table-partitions?view=asallproducts-allversions>`_ for a partition.

        Parameters
        ----------
        table_name : str
            Name of the table.
        partition_name : str
            Name of the partition.
        expression : str
            DAX expression containing the logic for the data coverage definition.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        doc = "https://learn.microsoft.com/analysis-services/tom/table-partitions?view=asallproducts-allversions"

        t = self.model.Tables[table_name]
        p = t.Partitions[partition_name]

        ht = self.is_hybrid_table(table_name=table_name)

        if not ht:
            raise ValueError(
                f"{icons.red_dot} The `data coverage definition <https://learn.microsoft.com/analysis-services/tom/table-partitions?view=asallproducts-allversions>`_ property is only applicable to `hybrid tables <https://learn.microsoft.com/power-bi/connect-data/service-dataset-modes-understand#hybrid-tables>`_. See the documentation: {doc}."
            )
        if p.Mode != TOM.ModeType.DirectQuery:
            raise ValueError(
                f"{icons.red_dot} The `data coverage definition <https://learn.microsoft.com/analysis-services/tom/table-partitions?view=asallproducts-allversions>`_ property is only applicable to the DirectQuery partition of a `hybrid table <https://learn.microsoft.com/power-bi/connect-data/service-dataset-modes-understand#hybrid-tables>`_. See the documentation: {doc}."
            )

        dcd = TOM.DataCoverageDefinition()
        dcd.Expression = expression
        p.DataCoverageDefinition = dcd

    def set_encoding_hint(
        self,
        table_name: str,
        column_name: str,
        value: Literal["Default", "Hash", "Value"],
    ):
        """
        Sets the `encoding hint <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.encodinghinttype?view=analysisservices-dotnet>`_ for a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        value : typing.Literal["Default", "Hash", "Value"]
            Encoding hint value.
            `Encoding hint valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.encodinghinttype?view=analysisservices-dotnet>`_
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        values = ["Default", "Hash", "Value"]
        value = value.capitalize()

        if value not in values:
            raise ValueError(
                f"{icons.red_dot} Invalid encoding hint value. Please choose from these options: {values}."
            )

        self.model.Tables[table_name].Columns[column_name].EncodingHint = (
            System.Enum.Parse(TOM.EncodingHintType, value)
        )

    def set_data_type(
        self,
        table_name: str,
        column_name: str,
        value: Literal[
            "String", "Int64", "Decimal", "Double", "DateTime", "Boolean", "Binary"
        ],
    ):
        """
        Sets the `data type <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.datatype?view=analysisservices-dotnet>`_ for a column.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        value : typing.Literal["String", "Int64", "Decimal", "Double", "DateTime", "Boolean", "Binary"]
            The data type.
            `Data type valid values <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.datatype?view=analysisservices-dotnet>`_
        """
        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        values = [
            "Binary",
            "Boolean",
            "DateTime",
            "Decimal",
            "Double",
            "Int64",
            "String",
        ]

        value = value.replace(" ", "").capitalize()
        if value == "Datetime":
            value = "DateTime"
        elif value.startswith("Int"):
            value = "Int64"
        elif value.startswith("Bool"):
            value = "Boolean"

        if value not in values:
            raise ValueError(
                f"{icons.red_dot} Invalid data type. Please choose from these options: {values}."
            )

        self.model.Tables[table_name].Columns[column_name].DataType = System.Enum.Parse(
            TOM.DataType, value
        )

    def add_time_intelligence(
        self, measure_name: str, date_table: str, time_intel: Union[str, List[str]]
    ):
        """
        Adds time intelligence measures

        Parameters
        ----------
        measure_name : str
            Name of the measure
        date_table : str
            Name of the date table.
        time_intel : str, List[str]
            Time intelligence measures to create (i.e. MTD, YTD, QTD).
        """

        table_name = None
        time_intel_options = ["MTD", "QTD", "YTD"]

        if isinstance(time_intel, str):
            time_intel = [time_intel]

        # Validate time intelligence variations
        for t in time_intel:
            t = t.capitalize()
            if t not in [time_intel_options]:
                raise ValueError(
                    f"{icons.red_dot} The '{t}' time intelligence variation is not supported. Valid options: {time_intel_options}."
                )

        # Validate measure and extract table name
        matching_measures = [
            m.Parent.Name for m in self.all_measures() if m.Name == measure_name
        ]

        if table_name is None:
            raise ValueError(
                f"{icons.red_dot} The '{measure_name}' is not a valid measure in the '{self._dataset_name}' semantic model within the '{self._workspace_name}' workspace."
            )

        table_name = matching_measures[0]
        # Validate date table
        if not self.is_date_table(date_table):
            raise ValueError(
                f"{icons.red_dot} The '{date_table}' table is not a valid date table in the '{self._dataset_name}' wemantic model within the '{self._workspace_name}' workspace."
            )

        # Extract date key from date table
        matching_columns = [
            c.Name
            for c in self.all_columns()
            if c.Parent.Name == date_table and c.IsKey
        ]

        if not matching_columns:
            raise ValueError(
                f"{icons.red_dot} The '{date_table}' table does not have a date key column in the '{self._dataset_name}' semantic model within the '{self._workspace_name}' workspace."
            )

        date_key = matching_columns[0]

        # Create the new time intelligence measures
        for t in time_intel:
            expr = f"CALCULATE([{measure_name}],DATES{t}('{date_table}'[{date_key}]))"
            new_meas_name = f"{measure_name} {t}"
            self.add_measure(
                table_name=table_name,
                measure_name=new_meas_name,
                expression=expr,
            )

    def update_m_partition(
        self,
        table_name: str,
        partition_name: str,
        expression: Optional[str] = None,
        mode: Optional[str] = None,
        description: Optional[str] = None,
    ):
        """
        Updates an M partition for a table within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        partition_name : str
            Name of the partition.
        expression : str, default=None
            The `M expression <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.mpartitionsource.expression?view=analysisservices-dotnet>`_ containing the logic for the partition.
            Defaults to None which keeps the existing setting.
        mode : str, default=None
            The query `mode <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.modetype?view=analysisservices-dotnet>`_ of the partition.
            Defaults to None which keeps the existing setting.
        description : str, default=None
            The description of the partition.
            Defaults to None which keeps the existing setting.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        p = self.model.Tables[table_name].Partitions[partition_name]
        if p.SourceType != TOM.PartitionSourceType.M:
            raise ValueError(
                f"{icons.red_dot} Invalid partition source type. This function is only for M partitions."
            )
        if expression is not None:
            p.Source.Expression = expression
        if mode is not None:
            p.Mode = System.Enum.Parse(TOM.ModeType, mode)
        if description is not None:
            p.Description = description

    def update_measure(
        self,
        measure_name: str,
        expression: Optional[str] = None,
        format_string: Optional[str] = None,
        hidden: Optional[bool] = None,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        format_string_expression: Optional[str] = None,
    ):
        """
        Updates a measure within a semantic model.

        Parameters
        ----------
        measure_name : str
            Name of the measure.
        expression : str, default=None
            DAX expression of the measure.
            Defaults to None which keeps the existing setting.
        format_string : str, default=None
            Format string of the measure.
            Defaults to None which keeps the existing setting.
        hidden : bool, default=None
            Whether the measure will be hidden or visible.
            Defaults to None which keeps the existing setting.
        description : str, default=None
            A description of the measure.
            Defaults to None which keeps the existing setting.
        display_folder : str, default=None
            The display folder in which the measure will reside.
            Defaults to None which keeps the existing setting.
        format_string_expression : str, default=None
            The format string expression for the calculation item.
            Defaults to None which keeps the existing setting.
        """

        table_name = next(
            m.Parent.Name for m in self.all_measures() if m.Name == measure_name
        )
        m = self.model.Tables[table_name].Measures[measure_name]
        if expression is not None:
            m.Expression = expression
        if format_string is not None:
            m.FormatString = format_string
        if hidden is not None:
            m.IsHidden = hidden
        if description is not None:
            m.Description = description
        if display_folder is not None:
            m.DisplayFolder = display_folder
        if format_string_expression is not None:
            fsd = TOM.FormatStringDefinition()
            fsd.Expression = format_string_expression
            m.FormatStringDefinition = fsd

    def update_column(
        self,
        table_name: str,
        column_name: str,
        source_column: Optional[str] = None,
        data_type: Optional[str] = None,
        expression: Optional[str] = None,
        format_string: Optional[str] = None,
        hidden: Optional[bool] = None,
        description: Optional[str] = None,
        display_folder: Optional[str] = None,
        data_category: Optional[str] = None,
        key: Optional[bool] = None,
        summarize_by: Optional[str] = None,
        is_nullable: Optional[bool] = None,
        is_available_in_mdx: Optional[bool] = None,
    ):
        """
        Updates a column within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table in which the column exists.
        column_name : str
            Name of the column.
        source_column : str, default=None
            The source column for the column (for data columns only).
            Defaults to None which keeps the existing setting.
        data_type : str, default=None
            The data type of the column.
            Defaults to None which keeps the existing setting.
        expression : str, default=None
            The DAX expression of the column (for calculated columns only).
            Defaults to None which keeps the existing setting.
        format_string : str, default=None
            Format string of the column.
            Defaults to None which keeps the existing setting.
        hidden : bool, default=None
            Whether the column will be hidden or visible.
            Defaults to None which keeps the existing setting.
        description : str, default=None
            A description of the column.
            Defaults to None which keeps the existing setting.
        display_folder : str, default=None
            The display folder in which the column will reside.
            Defaults to None which keeps the existing setting.
        data_category : str, default=None
            The data category of the column.
            Defaults to None which keeps the existing setting.
        key : bool, default=False
            Marks the column as the primary key of the table.
            Defaults to None which keeps the existing setting.
        summarize_by : str, default=None
            Sets the value for the Summarize By property of the column.
            Defaults to None which keeps the existing setting.
        is_nullable : bool, default=None
            If False, the column cannot contain nulls. Even if True, it may still not allow nulls if it's a key column.
        is_available_in_mdx : bool, default=None
            A boolean value that indicates whether the column can be excluded from usage in MDX query tools. False if the column can be excluded from usage in MDX query tools; otherwise true.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        c = self.model.Tables[table_name].Columns[column_name]
        if c.Type == TOM.ColumnType.Data:
            if source_column is not None:
                c.SourceColumn = source_column
        if c.Type == TOM.ColumnType.Calculated:
            if expression is not None:
                c.Expression = expression
        if data_type is not None:
            c.DataType = System.Enum.Parse(TOM.DataType, data_type)
        if format_string is not None:
            c.FormatString = format_string
        if hidden is not None:
            c.IsHidden = hidden
        if description is not None:
            c.Description = description
        if display_folder is not None:
            c.DisplayFolder = display_folder
        if key is not None:
            c.IsKey = key
        if data_category is not None:
            c.DataCategory = data_category
        if summarize_by is not None:
            c.SummarizeBy = System.Enum.Parse(TOM.AggregateFunction, summarize_by)
        if is_nullable is not None:
            c.IsNullable = is_nullable
        if is_available_in_mdx is not None:
            c.IsAvailableInMDX = is_available_in_mdx

    def update_role(
        self,
        role_name: str,
        model_permission: Optional[str] = None,
        description: Optional[str] = None,
    ):
        """
        Updates a role within a semantic model.

        Parameters
        ----------
        role_name : str
            Name of the role.
        model_permission : str, default=None
            The model permission for the role.
            Defaults to None which keeps the existing setting.
        description : str, default=None
            The description of the role.
            Defaults to None which keeps the existing setting.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        obj = self.model.Roles[role_name]

        if model_permission is not None:
            obj.ModelPermission = System.Enum.Parse(
                TOM.ModelPermission, model_permission
            )
        if description is not None:
            obj.Description = description

    def update_calculation_item(
        self,
        table_name: str,
        calculation_item_name: str,
        expression: Optional[str] = None,
        ordinal: Optional[int] = None,
        description: Optional[str] = None,
        format_string_expression: Optional[str] = None,
    ):
        """
        Updates a calculation item within a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the calculation group (table).
        calculation_item_name : str
            Name of the calculation item.
        expression : str, default=None
            The DAX expression of the calculation item.
            Defaults to None which keeps the existing setting.
        ordinal : int, default=None
            The ordinal of the calculation item.
            Defaults to None which keeps the existing setting.
        description : str, default=None
            The description of the role.
            Defaults to None which keeps the existing setting.
        format_string_expression : str, default=None
            The format string expression for the calculation item.
            Defaults to None which keeps the existing setting.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        obj = self.model.Tables[table_name].CalculationGroup.CalculationItems[
            calculation_item_name
        ]

        if expression is not None:
            obj.Expression = expression
        if format_string_expression is not None:
            fsd = TOM.FormatStringDefinition()
            fsd.Expression = format_string_expression
            obj.FormatStringDefinition.Expression = fsd
        if ordinal is not None:
            obj.Ordinal = ordinal
        if description is not None:
            obj.Description = description

    def set_sort_by_column(
        self, table_name: str, column_name: str, sort_by_column: str
    ):
        """
        Sets the sort by column for a column in a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        sort_by_column : str
            Name of the column to use for sorting. Must be of integer (Int64) data type.
        """

        sbc = self.model.Tables[table_name].Columns[sort_by_column]
        self.model.Tables[table_name].Columns[column_name].SortByColumn = sbc

    def remove_sort_by_column(self, table_name: str, column_name: str):
        """
        Removes the sort by column for a column in a semantic model.

        Parameters
        ----------
        table_name : str
            Name of the table.
        column_name : str
            Name of the column.
        """

        self.model.Tables[table_name].Columns[column_name].SortByColumn = None

    def is_calculated_column(self, table_name: str, column_name: str):
        """
        Identifies if a column is a calculated column.

        Parameters
        ----------
        table_name : str
            Name of the table in which the column resides.
        column_name : str
            Name of the column.

        Returns
        -------
        bool
            A boolean value indicating whether the column is a calculated column.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        c = self.model.Tables[table_name].Columns[column_name]
        return c.Type == TOM.ColumnType.Calculated

    def is_calculated_table(self, table_name: str):
        """
        Identifies if a table is a calculated table.

        Parameters
        ----------
        table_name : str
            Name of the table.

        Returns
        -------
        bool
            A boolean value indicating whether the table is a calculated table.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        isCalcTable = False
        t = self.model.Tables[table_name]
        if t.ObjectType == TOM.ObjectType.Table:
            if any(
                p.SourceType == TOM.PartitionSourceType.Calculated for p in t.Partitions
            ):
                isCalcTable = True
        return isCalcTable

    def update_lineage_tags(self):
        """
        Adds lineage and source lineage tags for relevant semantic model objects if they do not exist. Also updates schema name for Direct Lake (entity) partitions.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        for t in self.model.Tables:
            if len(t.LineageTag) == 0:
                t.LineageTag = generate_guid()
            if len(t.SourceLineageTag) == 0:
                if next(p.Mode for p in t.Partitions) == TOM.ModeType.DirectLake:
                    partition_name = next(p.Name for p in t.Partitions)
                    entity_name = t.Partitions[partition_name].Source.EntityName
                    schema_name = t.Partitions[partition_name].Source.SchemaName

                    # Update schema name and source lineage tag for DL (entity) partitions
                    if len(schema_name) == 0:
                        schema_name = icons.default_schema
                        t.Partitions[partition_name].Source.SchemaName = (
                            icons.default_schema
                        )
                    t.SourceLineageTag = f"[{schema_name}].[{entity_name}]"
        for c in self.all_columns():
            if len(c.LineageTag) == 0:
                c.LineageTag = generate_guid()
        for m in self.all_measures():
            if len(m.LineageTag) == 0:
                m.LineageTag = generate_guid()
        for h in self.all_hierarchies():
            if len(h.LineageTag) == 0:
                h.LineageTag = generate_guid()
        for lvl in self.all_levels():
            if len(lvl.LineageTag) == 0:
                lvl.LineageTag = generate_guid()
        for e in self.model.Expressions:
            if len(e.LineageTag) == 0:
                e.LineageTag = generate_guid()

    def add_changed_property(self, object, property: str):
        """
        Adds a `ChangedProperty <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.changedproperty.property?view=analysisservices-dotnet#microsoft-analysisservices-tabular-changedproperty-property>`_ property to a semantic model object. Only adds the property if it does not already exist for the object.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        property : str
            The property to set (i.e. 'Name', 'DataType').
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        # Only add the property if it does not already exist for that object
        if not any(c.Property == property for c in object.ChangedProperties):
            cp = TOM.ChangedProperty()
            cp.Property = property
            object.ChangedProperties.Add(cp)

    def remove_changed_property(self, object, property: str):
        """
        Removes a `ChangedProperty <https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.changedproperty.property?view=analysisservices-dotnet#microsoft-analysisservices-tabular-changedproperty-property>`_ property to a semantic model object. Only adds the property if it does not already exist for the object.

        Parameters
        ----------
        object : TOM Object
            The TOM object within the semantic model.
        property : str
            The property to set (i.e. 'Name', 'DataType').
        """

        for cp in object.ChangedProperties:
            if cp.Property == property:
                object.ChangedProperties.Remove(cp)

    def generate_measure_descriptions(
        self,
        measure_name: Optional[str | List[str]] = None,
        max_batch_size: Optional[int] = 1,
    ) -> pd.DataFrame:
        """
        Auto-generates descriptions for measures using an LLM. This function requires a paid F-sku (Fabric) of F64 or higher.
        Setting the 'readonly' parameter in connect_semantic_model to True will allow you to see the auto-generated descriptions in a dataframe. Setting the 'readonly' parameter
        to False will update the descriptions for the measures within the 'measure_name' parameter.

        Parameters
        ----------
        measure_name : str | List[str], default=None
            The measure name (or a list of measure names).
            Defaults to None which generates descriptions for all measures in the semantic model.
        max_batch_size : int, default=1
            Sets the max batch size for each API call. This parameter has been decomissioned.

        Returns
        -------
        pandas.DataFrame
            A pandas dataframe showing the updated measure(s) and their new description(s).
        """

        icons.sll_tags.append("GenerateMeasureDescriptions")

        columns = {
            "Table Name": "string",
            "Measure Name": "string",
            "Expression": "string",
            "Description": "string",
        }

        df = _create_dataframe(columns=columns)

        rows = []
        measures = []
        # import concurrent.futures
        if measure_name is None:
            measures = [m.Name for m in self.all_measures()]

        if isinstance(measure_name, str):
            measures = [measure_name]
        elif isinstance(measure_name, list):
            measures = measure_name

        payload = {
            "scenarioDefinition": {
                "generateModelItemDescriptions": {
                    "modelItems": [],
                },
            },
            "workspaceId": self._workspace_id,
            "artifactInfo": {"artifactType": "SemanticModel"},
        }

        measure_mapping = {}
        for m in self.all_measures():
            measure_mapping[m.Name] = (m.Parent.Name, m.Expression)

        for m in measures:
            table_name, expr = measure_mapping.get(m, (None, None))

            payload["scenarioDefinition"]["generateModelItemDescriptions"][
                "modelItems"
            ].append(
                {
                    "urn": m,
                    "type": 1,
                    "name": m,
                    "expression": expr,
                }
            )

            response = _base_api(
                request="explore/v202304/nl2nl/completions",
                client="internal",
                method="post",
                payload=payload,
            )

            for item in response.json().get("modelItems", []):
                desc = item.get("description")
                self.model.Tables[table_name].Measures[m].Description = desc

                # Collect new descriptions in a dataframe
                new_data = {
                    "Table Name": table_name,
                    "Measure Name": m,
                    "Expression": expr,
                    "Description": desc,
                }

                rows.append(new_data)

        if rows:
            df = pd.DataFrame(rows, columns=list(columns.keys()))

        return df

    def set_value_filter_behavior(
        self,
        value_filter_behavior: Literal[
            "Automatic", "Independent", "Coalesced"
        ] = "Automatic",
    ):
        """
        Sets the `Value Filter Behavior <https://learn.microsoft.com/power-bi/transform-model/value-filter-behavior>`_ property for the semantic model.

        Parameters
        ----------
        value_filter_behavior : typing.Literal["Automatic", "Independent", "Coalesced"] , default="Automatic"
            Determines value filter behavior for SummarizeColumns.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        value_filter_behavior = value_filter_behavior.capitalize()
        min_compat = 1606

        if self.model.Database.CompatibilityLevel < min_compat:
            self.model.Database.CompatibilityLevel = min_compat

        self.model.ValueFilterBehavior = System.Enum.Parse(
            TOM.ValueFilterBehaviorType, value_filter_behavior
        )

    def add_role_member(
        self,
        role_name: str,
        member: str | List[str],
        role_member_type: Optional[str] = "User",
    ):
        """
        Adds an external model role member (AzureAD) to a role.

        Parameters
        ----------
        role_name : str
            The role name.
        member : str | List[str]
            The email address(es) of the member(s) to add.
        role_member_type : str, default="User"
            The type of the role member. Default is "User". Other options include "Group" for Azure AD groups.
            All members must be of the same role_member_type.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        import System

        if isinstance(member, str):
            member = [member]

        role_member_type = role_member_type.capitalize()
        if role_member_type not in ["User", "Group"]:
            raise ValueError(
                f"{icons.red_dot} The '{role_member_type}' is not a valid role member type. Valid options: 'User', 'Group'."
            )

        role = self.model.Roles[role_name]
        current_members = [m.MemberName for m in role.Members]

        for m in member:
            if m not in current_members:
                rm = TOM.ExternalModelRoleMember()
                rm.IdentityProvider = "AzureAD"
                rm.MemberName = m
                rm.MemberType = System.Enum.Parse(TOM.RoleMemberType, role_member_type)
                role.Members.Add(rm)
                print(
                    f"{icons.green_dot} '{m}' has been added as a member of the '{role_name}' role."
                )
            else:
                print(
                    f"{icons.yellow_dot} '{m}' is already a member in the '{role_name}' role."
                )

    def remove_role_member(self, role_name: str, member: str | List[str]):
        """
        Removes an external model role member (AzureAD) from a role.

        Parameters
        ----------
        role_name : str
            The role name.
        member : str | List[str]
            The email address(es) of the member(s) to remove.
        """

        if isinstance(member, str):
            member = [member]

        role = self.model.Roles[role_name]
        current_members = {m.MemberName: m.Name for m in role.Members}
        for m in member:
            name = current_members.get(m)
            if name is not None:
                role.Members.Remove(role.Members[name])
                print(
                    f"{icons.green_dot} The '{m}' member has been removed from the '{role_name}' role."
                )
            else:
                print(
                    f"{icons.yellow_dot} '{m}' is not a member of the '{role_name}' role."
                )

    def get_bim(self) -> dict:
        """
        Retrieves the .bim file for the semantic model.

        Returns
        -------
        dict
            The .bim file.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        bim = (
            json.loads(TOM.JsonScripter.ScriptCreate(self.model.Database))
            .get("create")
            .get("database")
        )

        return bim

    def clear_linguistic_schema(self, culture: str):
        """
        Clears the linguistic schema for a given culture.

        Parameters
        ----------
        culture : str
            The culture name.
        """

        empty_schema = f'{{"Version":"1.0.0","Language":"{culture}"}}'

        self.model.Cultures[culture].LinguisticMetadata.Content = json.dumps(
            empty_schema, indent=4
        )

    def _reduce_model(self, perspective_name: str):
        """
        Reduces a model's objects based on a perspective. Adds the dependent objects within a perspective to that perspective.
        """

        import Microsoft.AnalysisServices.Tabular as TOM
        from sempy_labs._model_dependencies import get_model_calc_dependencies

        if not any(p.Name == perspective_name for p in self.model.Perspectives):
            raise ValueError(
                f"{icons.red_dot} The '{perspective_name}' is not a valid perspective in the '{self._dataset_name}' semantic model within the '{self._workspace_name}' workspace."
            )

        dep = get_model_calc_dependencies(
            dataset=self._dataset_id, workspace=self._workspace_id
        )
        dep_filt = dep[
            dep["Object Type"].isin(
                [
                    "Rows Allowed",
                    "Measure",
                    "Calc Item",
                    "Calc Column",
                    "Calc Table",
                    "Hierarchy",
                ]
            )
        ]

        for p in self.model.Perspectives:
            if p.Name == perspective_name:
                tables = [pt.Name for pt in p.PerspectiveTables]
                columns = [
                    f"'{pt.Name}'[{pc.Name}]"
                    for pt in p.PerspectiveTables
                    for pc in pt.PerspectiveColumns
                ]
                measures = [
                    pm.Name
                    for pt in p.PerspectiveTables
                    for pm in pt.PerspectiveMeasures
                ]
                hierarchies = [
                    f"'{pt.Name}'[{ph.Name}]"
                    for pt in p.PerspectiveTables
                    for ph in pt.PerspectiveHierarchies
                ]

        filt = dep_filt[
            (dep_filt["Object Type"].isin(["Rows Allowed", "Calc Item"]))
            | (dep_filt["Object Type"] == "Measure")
            & (dep_filt["Object Name"].isin(measures))
            | (dep_filt["Object Type"] == "Calc Table")
            & (dep_filt["Object Name"].isin(tables))
            | (
                (dep_filt["Object Type"].isin(["Calc Column"]))
                & (
                    dep_filt.apply(
                        lambda row: f"'{row['Table Name']}'[{row['Object Name']}]",
                        axis=1,
                    ).isin(columns)
                )
            )
            | (
                (dep_filt["Object Type"].isin(["Hierarchy"]))
                & (
                    dep_filt.apply(
                        lambda row: f"'{row['Table Name']}'[{row['Object Name']}]",
                        axis=1,
                    ).isin(hierarchies)
                )
            )
        ]

        result_df = pd.DataFrame(columns=["Table Name", "Object Name", "Object Type"])

        def add_to_result(table_name, object_name, object_type, rows):

            rows.append(
                {
                    "Table Name": table_name,
                    "Object Name": object_name,
                    "Object Type": object_type,
                }
            )
            return rows

        rows = []
        for _, r in filt.iterrows():
            added = False
            obj_type = r["Referenced Object Type"]
            table_name = r["Referenced Table"]
            object_name = r["Referenced Object"]
            if obj_type in ["Column", "Attribute Hierarchy"]:
                obj = self.model.Tables[table_name].Columns[object_name]
                if not self.in_perspective(
                    object=obj, perspective_name=perspective_name
                ):
                    self.add_to_perspective(
                        object=obj, perspective_name=perspective_name, include_all=False
                    )
                    added = True
            elif obj_type == "Measure":
                obj = self.model.Tables[table_name].Measures[object_name]
                if not self.in_perspective(
                    object=obj, perspective_name=perspective_name
                ):
                    self.add_to_perspective(
                        object=obj, perspective_name=perspective_name, include_all=False
                    )
                    added = True
            elif obj_type == "Table":
                obj = self.model.Tables[table_name]
                if not self.in_perspective(
                    object=obj, perspective_name=perspective_name
                ):
                    self.add_to_perspective(
                        object=obj, perspective_name=perspective_name, include_all=False
                    )
                    added = True
            if added:
                rows = add_to_result(table_name, object_name, obj_type, rows)

        # Reduce model...

        # Remove unnecessary relationships
        for r in self.model.Relationships:
            if (
                not self.in_perspective(
                    object=r.FromTable, perspective_name=perspective_name
                )
            ) or (
                not self.in_perspective(
                    object=r.ToTable, perspective_name=perspective_name
                )
            ):
                self.remove_object(object=r)

        # Ensure relationships in reduced model have base columns
        for r in self.model.Relationships:
            if not self.in_perspective(r.FromColumn, perspective_name=perspective_name):
                self.add_to_perspective(
                    object=r.FromColumn, perspective_name=perspective_name
                )

                rows = add_to_result(
                    r.FromTable.Name, r.FromColumn.Name, "Column", rows
                )
            if not self.in_perspective(r.ToColumn, perspective_name=perspective_name):
                table_name = r.ToTable.Name
                object_name = r.ToColumn.Name
                self.add_to_perspective(
                    object=r.ToColumn, perspective_name=perspective_name
                )

                rows = add_to_result(r.ToTable.Name, r.ToColumn.Name, "Column", rows)

        # Remove objects not in the perspective
        for t in self.model.Tables:
            if not self.in_perspective(object=t, perspective_name=perspective_name):
                self.remove_object(object=t)
            else:
                for attr in ["Columns", "Measures", "Hierarchies"]:
                    for obj in getattr(t, attr):
                        if attr == "Columns" and obj.Type == TOM.ColumnType.RowNumber:
                            pass
                        elif not self.in_perspective(
                            object=obj, perspective_name=perspective_name
                        ):
                            self.remove_object(object=obj)

        # Return the objects added to the perspective based on dependencies
        if rows:
            result_df = pd.DataFrame(rows)
            result_df.drop_duplicates(inplace=True)

        return result_df

    def convert_direct_lake_to_import(
        self,
        table_name: str,
        entity_name: Optional[str] = None,
        schema: Optional[str] = None,
        source: Optional[str | UUID] = None,
        source_type: Literal["Lakehouse", "Warehouse"] = "Lakehouse",
        source_workspace: Optional[str | UUID] = None,
    ):
        """
        Converts a Direct Lake table's partition to an import-mode partition.

        Only specify the table_name parameter. The rest of the parameters are no longer required as the function will automatically retrieve the necessary information from the existing Direct Lake partition.
        Note that after running this function, you will need to go to the semantic model settings in the Power BI service and update the gateway/connection of the import-mode source.

        Parameters
        ----------
        table_name : str
            The table name.
        entity_name : typing.Optional[str] = None
            The entity name of the Direct Lake partition (the table name in the source).
        schema : typing.Optional[str], default=None
            The schema of the source table. Defaults to None which resolves to the existing schema.
        source : typing.Optional[str | uuid.UUID] = None
            The source name or ID. This is the name or ID of the Lakehouse or Warehouse.
        source_type : typing.Literal["Lakehouse", "Warehouse"] = "Lakehouse"
            The source type (i.e. "Lakehouse" or "Warehouse").
        source_workspace: typing.Optional[str | uuid.UUID] = None
            The workspace name or ID of the source. This is the workspace in which the Lakehouse or Warehouse exists.
            Defaults to None which resolves to the workspace of the attached lakehouse
            or if no lakehouse attached, resolves to the workspace of the notebook.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        t = self.model.Tables[table_name]

        p = next(p for p in t.Partitions)
        if p.Mode != TOM.ModeType.DirectLake:
            print(f"{icons.info} The '{table_name}' table is not in Direct Lake mode.")
            return

        p.Name = p.Name + "_Remove"

        source_table = p.Source.EntityName
        source_schema = p.Source.SchemaName or "dbo"
        expr_name = p.Source.ExpressionSource.Name
        sources = self.get_direct_lake_sources()
        s = next(s for s in sources if s.get("expressionName") == expr_name)
        if s.get("itemType") == "Lakehouse":
            expr = f"""
                let
                    Source = Lakehouse.Contents(null),
                    Workspace = Source{{[workspaceId="{s.get('workspaceId')}"]}}[Data],
                    Artifact = Workspace{{[lakehouseId="{s.get('itemId')}"]}}[Data],
                    Table = Artifact{{[Name="{source_schema}.{source_table}", ItemKind="Table"]}}[Data]
                in
                    Table"""
        elif s.get("itemType") == "Warehouse":
            expr = f"""
                let
                    Source = Fabric.Warehouse(),
                    Workspace = Source{{[workspaceId="{s.get('workspaceId')}"]}}[Data],
                    Warehouse = Workspace{{[warehouseId="{s.get('itemId')}"]}}[Data],
                    Table = Warehouse{{[Schema="{source_schema}", Item="{source_table}"]}}[Data]
                in
                    Table
                """
        else:
            print(
                f"{icons.warning} The source type '{s.get('itemType')}' is not supported for converting to Import mode."
            )
            return

        # Add the import partition
        self.add_m_partition(
            table_name=table_name,
            partition_name=table_name,
            expression=expr,
            mode="Import",
        )
        # Remove the Direct Lake partition
        self.remove_object(object=p)

        print(
            f"{icons.green_dot} The '{table_name}' table has been converted to Import mode."
        )

    def copy_object(
        self,
        object,
        target_dataset: str | UUID,
        target_workspace: Optional[str | UUID] = None,
        readonly: bool = False,
    ):
        """
        Copies a semantic model object from the current semantic model to the target semantic model.

        Parameters
        ----------
        object : TOM Object
            The TOM object to be copied to the target semantic model. For example: tom.model.Tables['Sales'].
        target_dataset : str | uuid.UUID
            Name or ID of the target semantic model.
        target_workspace : str | uuid.UUID, default=None
            The Fabric workspace name or ID.
            Defaults to None which resolves to the workspace of the attached lakehouse
            or if no lakehouse attached, resolves to the workspace of the notebook.
        readonly : bool, default=False
            Whether the connection is read-only or read/write. Setting this to False enables read/write which saves the changes made back to the server.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        clone = object.Clone()
        with connect_semantic_model(
            dataset=target_dataset,
            workspace=target_workspace,
            readonly=readonly,
        ) as target_tom:
            if isinstance(object, TOM.Table):
                target_tom.model.Tables.Add(clone)
            elif isinstance(object, TOM.Column):
                target_tom.model.Tables[object.Parent.Name].Columns.Add(clone)
            elif isinstance(object, TOM.Measure):
                target_tom.model.Tables[object.Parent.Name].Measures.Add(clone)
            elif isinstance(object, TOM.Hierarchy):
                target_tom.model.Tables[object.Parent.Name].Hierarchies.Add(clone)
            elif isinstance(object, TOM.Level):
                target_tom.model.Tables[object.Parent.Parent.Name].Hierarchies[
                    object.Parent.Name
                ].Levels.Add(clone)
            elif isinstance(object, TOM.Role):
                target_tom.model.Roles.Add(clone)
            elif isinstance(object, TOM.Relationship):
                target_tom.model.Relationships.Add(clone)
            else:
                raise NotImplementedError(
                    f"{icons.red_dot} The '{object.ObjectType}' object type is not supported."
                )
            print(
                f"{icons.green_dot} The '{object.Name}' {str(object.ObjectType).lower()} has been copied to the '{target_dataset}' semantic model within the '{target_workspace}' workspace."
            )

    def format_dax(
        self,
        object: Optional[
            Union[
                "TOM.Measure",
                "TOM.CalcultedColumn",
                "TOM.CalculationItem",
                "TOM.CalculatedTable",
                "TOM.TablePermission",
            ]
        ] = None,
    ):
        """
        Formats the DAX expressions of measures, calculated columns, calculation items, calculated tables and row level security expressions in the semantic model.

        This function uses the `DAX Formatter API <https://www.daxformatter.com/>`_.

        Parameters
        ----------
        object : TOM Object, default=None
            The TOM object to format. If None, formats all measures, calculated columns, calculation items, calculated tables and row level security expressions in the semantic model.
            If a specific object is provided, only that object will be formatted.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        if object is None:
            object_map = {
                "measures": self.all_measures,
                "calculated_columns": self.all_calculated_columns,
                "calculation_items": self.all_calculation_items,
                "calculated_tables": self.all_calculated_tables,
                "rls": self.all_rls,
            }

            for key, func in object_map.items():
                for obj in func():
                    if key == "calculated_tables":
                        p = next(p for p in obj.Partitions)
                        name = obj.Name
                        expr = p.Source.Expression
                        table = obj.Name
                    elif key == "calculation_items":
                        name = obj.Name
                        expr = obj.Expression
                        table = obj.Parent.Table.Name
                    elif key == "rls":
                        name = obj.Role.Name
                        expr = obj.FilterExpression
                        table = obj.Table.Name
                    else:
                        name = obj.Name
                        expr = obj.Expression
                        table = obj.Table.Name
                    self._dax_formatting[key].append(
                        {
                            "name": name,
                            "expression": expr,
                            "table": table,
                        }
                    )
            return

        if object.ObjectType == TOM.ObjectType.Measure:
            self._dax_formatting["measures"].append(
                {
                    "name": object.Name,
                    "expression": object.Expression,
                    "table": object.Parent.Name,
                }
            )
        elif object.ObjectType == TOM.ObjectType.CalculatedColumn:
            self._dax_formatting["measures"].append(
                {
                    "name": object.Name,
                    "expression": object.Expression,
                    "table": object.Parent.Name,
                }
            )
        elif object.ObjectType == TOM.ObjectType.CalculationItem:
            self._dax_formatting["measures"].append(
                {
                    "name": object.Name,
                    "expression": object.Expression,
                    "table": object.Parent.Name,
                }
            )
        elif object.ObjectType == TOM.ObjectType.CalculatedTable:
            self._dax_formatting["measures"].append(
                {
                    "name": object.Name,
                    "expression": object.Expression,
                    "table": object.Name,
                }
            )
        else:
            raise ValueError(
                f"{icons.red_dot} The '{str(object.ObjectType)}' object type is not supported for DAX formatting."
            )

    def get_linguistic_schema(self, culture: str) -> dict:
        """
        Obtains the linguistic schema for a given culture.
        Parameters
        ----------
        culture : str
            The culture name.
        Returns
        -------
        dict
            The linguistic schema for the given culture.
        """

        c = self.model.Cultures[culture]
        if c.LinguisticMetadata is not None:
            return json.loads(c.LinguisticMetadata.Content)
        else:
            print(
                f"{icons.info} The '{culture}' culture does not have a linguistic schema."
            )
            return None

    def _add_linguistic_schema(self, culture: str):

        import Microsoft.AnalysisServices.Tabular as TOM

        # TODO: check if lower() is good enough
        # TODO: 'in' vs 'has' in relationships
        # TODO: 'SemanticSlots' in relationships

        if not any(c for c in self.model.Cultures if c.Name == culture):
            raise ValueError(
                f"{icons.red_dot} The '{culture}' culture does not exist within the semantic model. Add a new culture using the add_translation function."
            )

        c = self.model.Cultures[culture]

        # Add linguistic metadata if it does not exist for the culture
        if c.LinguisticMetadata is None:
            lm = TOM.LinguisticMetadata()
            lm.ContentType = TOM.ContentType.Json
            lm.Content = f'{{"Version": "1.0.0", "Language": "{culture}"}}'
            c.LinguisticMetadata = lm

        lm = json.loads(c.LinguisticMetadata.Content)

        def add_entity(entity, conecptual_entity, conceptual_property):
            lm["Entities"][entity] = {
                "Definition": {
                    "Binding": {
                        "ConceptualEntity": conecptual_entity,
                        "ConceptualProperty": conceptual_property,
                    }
                },
                "State": "Generated",
                "Terms": [],
            }

        def add_relationship(rel_key, table_name, t_name, o_name):
            lm["Relationships"][rel_key] = {
                "Binding": {"ConceptualEntity": table_name},
                "State": "Generated",
                "Roles": {
                    t_name: {"Target": {"Entity": t_name}},
                    f"{t_name}.{o_name}": {"Target": {"Entity": f"{t_name}.{o_name}"}},
                },
                "Phrasings": [
                    {
                        "Attribute": {
                            "Subject": {"Role": t_name},
                            "Object": {"Role": f"{t_name}.{o_name}"},
                        },
                        "State": "Generated",
                        "Weight": 0.99,
                        "ID": f"{t_name}_have_{o_name}",
                    }
                ],
            }

        if "Entities" not in lm:
            lm["Entities"] = {}
            for t in self.model.Tables:
                t_lower = t.Name.lower()
                lm["Entities"][t_lower] = {
                    "Definition": {"Binding": {"ConceptualEntity": t.Name}},
                    "State": "Generated",
                    "Terms": [],
                }
                for c in t.Columns:
                    if c.Type != TOM.ColumnType.RowNumber:
                        c_lower = f"{t_lower}.{c.Name.lower()}"
                        add_entity(c_lower, t.Name, c.Name)
                for m in t.Measures:
                    m_lower = f"{t_lower}.{m.Name.lower()}"
                    add_entity(m_lower, t.Name, m.Name)
                for h in t.Hierarchies:
                    h_lower = f"{t_lower}.{h.Name.lower()}"
                    add_entity(h_lower, t.Name, h.Name)
            # if "Relationships" not in lm:
            #    lm["Relationships"] = {}
            #    for c in self.all_columns():
            #        table_name = c.Parent.Name
            #        t_name = table_name.lower()
            #        object_name = c.Name
            #        o_name = object_name.lower()
            #        rel_key = f"{t_name}_has_{o_name}"
            #        add_relationship(rel_key, table_name, t_name, o_name)
            #    for m in self.all_measures():
            #        table_name = c.Parent.Name
            #        t_name = table_name.lower()
            #        object_name = m.Name
            #        o_name = object_name.lower()
            #        rel_key = f"{t_name}_has_{o_name}"
            #        add_relationship(rel_key, table_name, t_name, o_name)

            self.model.Cultures[culture].LinguisticMetadata.Content = json.dumps(lm)

    @staticmethod
    def _get_synonym_info(
        lm: dict,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        synonym_name: str,
    ):

        import Microsoft.AnalysisServices.Tabular as TOM

        object_type = object.ObjectType
        obj = None
        syn_exists = False

        for key, v in lm.get("Entities", []).items():
            binding = v.get("Definition", {}).get("Binding", {})
            t_name = binding.get("ConceptualEntity")
            o_name = binding.get("ConceptualProperty")

            if (
                object_type == TOM.ObjectType.Table
                and t_name == object.Name
                and o_name is None
            ) or (
                object_type
                in [
                    TOM.ObjectType.Column,
                    TOM.ObjectType.Measure,
                    TOM.ObjectType.Hierarchy,
                ]
                and t_name == object.Parent.Name
                and o_name == object.Name
            ):
                obj = key
                terms = v.get("Terms", [])
                syn_exists = any(synonym_name in term for term in terms)
                # optionally break early if match is found
                break

        return obj, syn_exists

    def set_synonym(
        self,
        culture: str,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        synonym_name: str,
        weight: Optional[Decimal] = None,
    ):
        """
        Sets a synonym for a table/column/measure/hierarchy in the linguistic schema of the semantic model. This function is currently in preview.

        Parameters
        ----------
        culture : str
            The culture name for which the synonym is being set. Example: 'en-US'.
        object : TOM Object
            The TOM object for which the synonym is being set. This can be a table, column, measure, or hierarchy.
        synonym_name : str
            The name of the synonym to be set.
        weight : Decimal, default=None
            The weight of the synonym. If None, the default weight is used. The weight must be a Decimal value between 0 and 1.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        object_type = object.ObjectType

        if object_type not in [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
        ]:
            raise ValueError(
                f"{icons.red_dot} This function only supports adding synonyms for tables/columns/measures/hierarchies."
            )

        # Add base linguistic schema in case it does not yet exist
        self._add_linguistic_schema(culture=culture)

        # Extract linguistic metadata content
        lm = json.loads(self.model.Cultures[culture].LinguisticMetadata.Content)

        # Generate synonym dictionary
        _validate_weight(weight)
        now = datetime.now().isoformat(timespec="milliseconds") + "Z"
        syn_dict = {"Type": "Noun", "State": "Authored", "LastModified": now}
        if weight is not None:
            syn_dict["Weight"] = weight

        updated = False

        obj, syn_exists = self._get_synonym_info(
            lm=lm, object=object, synonym_name=synonym_name
        )

        entities = lm.get("Entities", {})

        def get_unique_entity_key(object, object_type, entities):

            if object_type == TOM.ObjectType.Table:
                base_obj = object.Name.lower().replace(" ", "_")
            else:
                base_obj = f"{object.Parent.Name}.{object.Name}".lower().replace(
                    " ", "_"
                )

            obj = base_obj
            counter = 1
            existing_keys = set(entities.keys())

            # Make sure the object name is unique
            while obj in existing_keys:
                obj = f"{base_obj}_{counter}"
                counter += 1

            return obj

        # Update linguistic metadata content
        if obj is None:
            obj = get_unique_entity_key(object, object_type, entities)
            lm["Entities"][obj] = {
                "Definition": {"Binding": {}},
                "State": "Authored",
                "Terms": [
                    {synonym_name: syn_dict},
                ],
            }
            if object_type == TOM.ObjectType.Table:
                lm["Entities"][obj]["Definition"]["Binding"][
                    "ConceptualEntity"
                ] = object.Name
            else:
                lm["Entities"][obj]["Definition"]["Binding"][
                    "ConceptualEntity"
                ] = object.Parent.Name
                lm["Entities"][obj]["Definition"]["Binding"][
                    "ConceptualProperty"
                ] = object.Name
            updated = True
        elif not syn_exists:
            lm["Entities"][obj]["Terms"].append({synonym_name: syn_dict})
            updated = True
        else:
            for term in lm["Entities"][obj]["Terms"]:
                if term == synonym_name:
                    lm["Entities"][obj]["Terms"][term] = syn_dict
            updated = True

        if "State" in lm["Entities"][obj]:
            del lm["Entities"][obj]["State"]

        if updated:
            self.model.Cultures[culture].LinguisticMetadata.Content = json.dumps(
                lm, indent=4
            )
            if not self._readonly:
                if object_type == TOM.ObjectType.Table:
                    print(
                        f"{icons.green_dot} The '{synonym_name}' synonym was set for the '{object.Name}' table."
                    )
                elif object_type == TOM.ObjectType.Column:
                    print(
                        f"{icons.green_dot} The '{synonym_name}' synonym was set for the '{object.Parent.Name}'[{object.Name}] column."
                    )
                elif object_type == TOM.ObjectType.Measure:
                    print(
                        f"{icons.green_dot} The '{synonym_name}' synonym was set for the '{object.Name}' measure."
                    )
                elif object_type == TOM.ObjectType.Hierarchy:
                    print(
                        f"{icons.green_dot} The '{synonym_name}' synonym was set for the '{object.Parent.Name}'[{object.Name}] hierarchy."
                    )

    def delete_synonym(
        self,
        culture: str,
        object: Union["TOM.Table", "TOM.Column", "TOM.Measure", "TOM.Hierarchy"],
        synonym_name: str,
    ):
        """
        Deletes a synonym for a table/column/measure/hierarchy in the linguistic schema of the semantic model. This function is currently in preview.

        Parameters
        ----------
        culture : str
            The culture name for which the synonym is being deleted. Example: 'en-US'.
        object : TOM Object
            The TOM object for which the synonym is being deleted. This can be a table, column, measure, or hierarchy.
        synonym_name : str
            The name of the synonym to be deleted.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        if not any(c.Name == culture for c in self.model.Cultures):
            raise ValueError(
                f"{icons.red_dot} The '{culture}' culture does not exist within the semantic model."
            )

        if object.ObjectType not in [
            TOM.ObjectType.Table,
            TOM.ObjectType.Column,
            TOM.ObjectType.Measure,
            TOM.ObjectType.Hierarchy,
        ]:
            raise ValueError(
                f"{icons.red_dot} This function only supports tables/columns/measures/hierarchies."
            )

        lm = json.loads(self.model.Cultures[culture].LinguisticMetadata.Content)

        if "Entities" not in lm:
            print(
                f"{icons.warning} There is no linguistic schema for the '{culture}' culture."
            )
            return

        obj, syn_exists = self._get_synonym_info(
            lm=lm, object=object, synonym_name=synonym_name
        )

        # Mark the synonym as deleted if it exists
        if obj is not None and syn_exists:
            data = lm["Entities"][obj]["Terms"]
            next(
                (
                    item[synonym_name].update({"State": "Deleted"})
                    for item in data
                    if synonym_name in item
                ),
                None,
            )

            self.model.Cultures[culture].LinguisticMetadata.Content = json.dumps(
                lm, indent=4
            )
            print(
                f"{icons.green_dot} The '{synonym_name}' synonym was marked as status 'Deleted' for the '{object.Name}' object."
            )
        else:
            print(
                f"{icons.info} The '{synonym_name}' synonym does not exist for the '{object.Name}' object."
            )

    def _lock_linguistic_schema(self, culture: str):

        c = self.model.Cultures[culture]
        if c.LinguisticMetadata is not None:
            lm = json.loads(c.LinguisticMetadata.Content)
            if "DynamicImprovement" not in lm:
                lm["DynamicImprovement"] = {}
            lm["DynamicImprovement"]["Schema"] = None

            c.LinguisticMetadata.Content = json.dumps(lm, indent=4)

    def _unlock_linguistic_schema(self, culture: str):

        c = self.model.Cultures[culture]
        if c.LinguisticMetadata is not None:
            lm = json.loads(c.LinguisticMetadata.Content)
            if "DynamicImprovement" in lm:
                del lm["DynamicImprovement"]["Schema"]

            c.LinguisticMetadata.Content = json.dumps(lm, indent=4)

    def _export_linguistic_schema(self, culture: str, file_path: str):

        if not lakehouse_attached():
            raise ValueError(
                f"{icons.red_dot} A lakehouse must be attached to the notebook in order to export a linguistic schema."
            )

        if not any(c.Name == culture for c in self.model.Cultures):
            raise ValueError(
                f"{icons.red_dot} The '{culture}' culture does not exist within the semantic model."
            )

        folderPath = "/lakehouse/default/Files"
        fileExt = ".json"
        if not file_path.endswith(fileExt):
            file_path = f"{file_path}{fileExt}"

        for c in self.model.Cultures:
            if c.Name == culture:
                lm = json.loads(c.LinguisticMetadata.Content)
                filePath = os.path.join(folderPath, file_path)
                with open(filePath, "w") as json_file:
                    json.dump(lm, json_file, indent=4)

                print(
                    f"{icons.green_dot} The linguistic schema for the '{culture}' culture was saved as the '{file_path}' file within the lakehouse attached to this notebook."
                )

    def _import_linguistic_schema(self, file_path: str):

        if not file_path.endswith(".json"):
            raise ValueError(f"{icons.red_dot} The 'file_path' must be a .json file.")

        with open(file_path, "r") as json_file:
            schema_file = json.load(json_file)

            # Validate structure
            required_keys = ["Version", "Language", "Entities", "Relationships"]
            if not all(key in schema_file for key in required_keys):
                raise ValueError(
                    f"{icons.red_dot} The 'schema_file' is not in the proper format."
                )

            culture_name = schema_file["Language"]

            # Validate culture
            if not any(c.Name == culture_name for c in self.model.Cultures):
                raise ValueError(
                    f"{icons.red_dot} The culture of the schema_file is not a valid culture within the semantic model."
                )

            self.model.Cultures[culture_name].LinguisticMetadata.Content = json.dumps(
                schema_file, indent=4
            )

    # Direct Lake sources
    def _extract_expression_list(self, expression) -> List:
        """
        Finds the pattern for DL/SQL & DL/OL expressions in the semantic model.
        """

        pattern_sql = r'Sql\.Database\s*\(\s*"([^"]+)"\s*,\s*"([^"]+)"\s*\)'
        pattern_no_sql = (
            r'AzureStorage\.DataLake\(".*?/([0-9a-fA-F\-]{36})/([0-9a-fA-F\-]{36})"'
        )

        match_sql = re.search(pattern_sql, expression)
        match_no_sql = re.search(pattern_no_sql, expression)

        result = []
        if match_sql:
            value_1, value_2 = match_sql.groups()
            result = [value_1, value_2, True]
        elif match_no_sql:
            value_1, value_2 = match_no_sql.groups()
            result = [value_1, value_2, False]

        return result

    def _get_direct_lake_expressions(self) -> dict:
        result = {}

        for e in self.model.Expressions:
            expr_name = e.Name
            expr = e.Expression

            list_values = self._extract_expression_list(expr)
            if list_values:
                result[expr_name] = list_values

        return result

    @staticmethod
    def _workspace_ids_from_sql_server(server: str) -> List[str]:
        """
        Best-effort decoding of the workspace ID embedded (base32) in the first
        segment of a Fabric SQL endpoint host name. Returns candidate IDs which
        must be verified against the API before being used.
        """

        segments = re.findall(r"[A-Za-z2-7]{26}", server)
        if len(segments) < 2:
            return []
        prefix = segments[1].upper()
        try:
            raw = base64.b32decode(prefix[:26] + "======")[:16]
        except (ValueError, TypeError):
            return []
        return list(dict.fromkeys([str(UUID(bytes=raw)), str(UUID(bytes_le=raw))]))

    def _resolve_item_id_by_name(
        self, display_name: str, workspace_ids: List[str], items_cache: dict
    ) -> str:
        """
        Resolves a Lakehouse/Warehouse item's ID from its display name, searching
        each of the given candidate workspace IDs in turn. Each workspace's items
        are fetched once and cached so repeated lookups across multiple Direct
        Lake expressions avoid redundant API calls. Raises a ValueError if no
        candidate workspace yields exactly one match.
        """

        matching_items = []
        for workspace_id in workspace_ids:
            if workspace_id not in items_cache:
                try:
                    responses = _base_api(
                        request=f"/v1/workspaces/{workspace_id}/items",
                        client="fabric_sp",
                        uses_pagination=True,
                    )
                except FabricHTTPException:
                    items_cache[workspace_id] = None
                else:
                    items_cache[workspace_id] = [
                        v
                        for r in responses
                        for v in r.get("value", [])
                        if v.get("type") in ("Lakehouse", "Warehouse")
                    ]

            candidate_items = items_cache[workspace_id]
            if candidate_items is None:
                # The candidate didn't decode to a real, accessible workspace.
                continue

            matching_items.extend(
                v for v in candidate_items if v.get("displayName") == display_name
            )

        if len(matching_items) != 1:
            reason = (
                "could not be resolved to a Lakehouse or Warehouse"
                if not matching_items
                else "matched multiple Lakehouses/Warehouses and is ambiguous"
            )
            raise ValueError(
                f"{icons.red_dot} The '{display_name}' item referenced by a Direct "
                f"Lake expression {reason}."
            )

        return matching_items[0].get("id")

    def _resolve_direct_lake_source(
        self,
        source: str,
        artifact_id: str,
        uses_sql_endpoint: bool,
        items_cache: Optional[dict] = None,
    ) -> tuple:
        """
        Resolves a Direct Lake source to its (item ID, item name, item type, workspace ID).

        Uses public Fabric APIs (which support Service Principal authentication)
        and only falls back to the internal metadata API (which does not) when
        the source's workspace cannot be determined otherwise.
        """

        def _get_item(workspace_id):
            try:
                return _base_api(
                    request=f"/v1/workspaces/{workspace_id}/items/{artifact_id}",
                    client="fabric_sp",
                ).json()
            except FabricHTTPException:
                return None

        if uses_sql_endpoint:
            # Sql.Database("<server>", "<id>") does not carry the workspace ID.
            candidates = [self._workspace_id] + self._workspace_ids_from_sql_server(
                source
            )
        else:
            # AzureStorage.DataLake(".../<workspace id>/<item id>")
            candidates = [source]

        candidate_workspace_ids = list(dict.fromkeys(str(c) for c in candidates if c))

        if uses_sql_endpoint and not _is_valid_uuid(artifact_id):
            # The M expression may reference the item by its friendly display name
            # (e.g. a Lakehouse/Warehouse connected via a manually-created SQL
            # Analytics Endpoint connection) rather than by its GUID.
            artifact_id = self._resolve_item_id_by_name(
                artifact_id,
                candidate_workspace_ids,
                items_cache if items_cache is not None else {},
            )

        item = None
        for ws in candidate_workspace_ids:
            item = _get_item(ws)
            if item:
                break

        def _search_accessible_workspaces():
            # The internal metadata API is not accessible to service principals
            # ("API is not accessible for application"), so look for the item in
            # every workspace the caller can access using the public API.
            try:
                responses = _base_api(
                    request="/v1/workspaces",
                    client="fabric_sp",
                    uses_pagination=True,
                )
            except FabricHTTPException:
                return None
            already_checked = {ws.lower() for ws in candidate_workspace_ids}
            for r in responses:
                for w in r.get("value", []):
                    ws_id = str(w.get("id", ""))
                    if not ws_id or ws_id.lower() in already_checked:
                        continue
                    found = _get_item(ws_id)
                    if found:
                        return found
            return None

        if item is None:
            try:
                result = _base_api(
                    request=f"metadata/artifacts/{artifact_id}", client="internal"
                ).json()
            except FabricHTTPException as e:
                item = _search_accessible_workspaces()
                if item is None:
                    raise ValueError(
                        f"{icons.red_dot} Unable to resolve the '{artifact_id}' Direct Lake source. "
                        "If running as a service principal, ensure it has access to the source's workspace."
                    ) from e
            else:
                item_type = result.get("artifactType")
                if item_type == "SqlAnalyticsEndpoint":
                    return (
                        result.get("parentArtifactObjectId"),
                        result.get("displayName"),
                        "Lakehouse",
                        result.get("folderObjectId"),
                    )
                return (
                    artifact_id,
                    result.get("displayName"),
                    item_type,
                    result.get("folderObjectId"),
                )

        item_type = item.get("type")
        item_name = item.get("displayName")
        item_workspace_id = item.get("workspaceId")

        if item_type == "SQLEndpoint":
            # Report the lakehouse which owns the SQL analytics endpoint.
            responses = _base_api(
                request=f"/v1/workspaces/{item_workspace_id}/lakehouses",
                uses_pagination=True,
                client="fabric_sp",
            )
            for r in responses:
                for lh in r.get("value", []):
                    sql_props = (lh.get("properties") or {}).get(
                        "sqlEndpointProperties"
                    ) or {}
                    if str(sql_props.get("id", "")).lower() == artifact_id.lower():
                        return (
                            lh.get("id"),
                            lh.get("displayName"),
                            "Lakehouse",
                            item_workspace_id,
                        )

        return artifact_id, item_name, item_type, item_workspace_id

    def get_direct_lake_sources(self) -> List[dict]:
        """
        Retrieves a list of the Direct Lake sources used in a semantic model, including their type, workspace, and whether they use a SQL endpoint.

        Returns
        -------

        typing.List[dict]
            A list of dictionaries, each containing details about a Direct Lake source used in the semantic model.
            Example:
            [
                {
                    "itemId": "123e4567-e89b-12d3-a456-426614174000",
                    "itemName": "My Lakehouse",
                    "itemType": "Lakehouse",
                    "workspaceId": "123e4567-e89b-12d3-a456-426614174001",
                    "workspaceName": "Workspace A",
                    "usesSqlEndpoint": False,
                    "expressionName": "DL Lake 1",
                },
                {
                    "itemId": "123e4567-e89b-12d3-a456-426614174002",
                    "itemName": "My Data Source",
                    "itemType": "Warehouse",
                    "workspaceId": "123e4567-e89b-12d3-a456-426614174001",
                    "workspaceName": "Workspace A",
                    "usesSqlEndpoint": False,
                    "expressionName": "DL Warehouse 1",
                }
            ]

        """

        sources = []
        expr = self._get_direct_lake_expressions()
        workspace_items_cache = {}
        for name, items in expr.items():
            artifact_id = items[1]
            uses_sql_endpoint = items[2]
            item_id, item_name, type, item_workspace_id = (
                self._resolve_direct_lake_source(
                    source=items[0],
                    artifact_id=artifact_id,
                    uses_sql_endpoint=uses_sql_endpoint,
                    items_cache=workspace_items_cache,
                )
            )

            sources.append(
                {
                    "itemId": item_id,
                    "itemName": item_name,
                    "itemType": type,
                    "workspaceId": item_workspace_id,
                    "workspaceName": resolve_workspace_name(item_workspace_id),
                    "usesSqlEndpoint": uses_sql_endpoint,
                    "expressionName": name,
                }
            )

        return sources

    def _generate_mlv_queries(
        self,
        filters: dict,
        schema: str,
    ):
        """Generates the SQL used by the materialized lake views which back a filtered subset of a Direct Lake semantic model.

        For each table listed in ``filters`` a query is generated with the
        supplied filter applied. In addition, filters are propagated through
        the model's many-to-one single-direction relationships: any table on
        the "many" side of such a relationship will have the filters of its
        related "one" side tables applied via the appropriate joins. This
        propagation follows relationship chains transitively.

        Parameters
        ----------
        filters : dict
            A mapping of table name to filter expression.
        schema : str
            The name of the schema in which the materialized lake views are to be created.

        Returns
        -------
        tuple
            A tuple of the generated queries (a mapping of table name to a dictionary containing the
            'sql', 'entityName' and 'schema' values), the lakehouse Id and the lakehouse's workspace Id.
            Returns (None, None, None) if the semantic model is not supported.
        """
        import Microsoft.AnalysisServices.Tabular as TOM

        queries = {}

        # Validation
        data_partitions = [
            p
            for p in self.all_partitions()
            if p.Parent.CalculationGroup is None
            and p.SourceType != TOM.PartitionSourceType.Calculated
        ]
        if any(p.Mode != TOM.ModeType.DirectLake for p in data_partitions):
            print(
                f"{icons.red_dot} This function only supports semantic models where all data tables are in Direct Lake mode."
            )
            return None, None, None

        all_tables = {t.Name for t in self.model.Tables}
        for table_name in filters:
            if table_name not in all_tables:
                raise ValueError(
                    f"{icons.red_dot} The '{table_name}' table does not exist in the '{self._dataset_name}' semantic model within the '{self._workspace_name}' workspace."
                )

        sources = self.get_direct_lake_sources()

        if len(sources) > 1:
            print(
                f"{icons.warning} This function only supports single-sourced Direct Lake semantic models."
            )
            return None, None, None
        item_id, item_name, item_type, item_workspace_id, item_workspace_name = next(
            (
                s.get("itemId"),
                s.get("itemName"),
                s.get("itemType"),
                s.get("workspaceId"),
                s.get("workspaceName"),
            )
            for s in sources
        )
        if item_type != "Lakehouse":
            print(f"{icons.warning} This function only supports lakehouse sources.")
            return None, None, None

        from_location = f"`{item_workspace_name}`.`{item_name}`"

        # Map of table_name -> (schema_name, entity_name)
        table_sources = {}
        for p in data_partitions:
            if p.SourceType != TOM.PartitionSourceType.Entity:
                continue
            tn = p.Parent.Name
            if tn not in table_sources:
                table_sources[tn] = (p.Source.SchemaName, p.Source.EntityName)

        # Build directed edges representing filter propagation via
        # many-to-one OneDirection relationships. A filter on the "one"
        # side flows to the "many" side, so we store edges as
        # many_table -> [(one_table, many_column, one_column), ...].
        m2o_edges: dict[str, list[tuple[str, str, str]]] = {}
        for r in self.model.Relationships:
            if str(r.CrossFilteringBehavior) != "OneDirection":
                continue
            from_card = str(r.FromCardinality)
            to_card = str(r.ToCardinality)
            if from_card == "Many" and to_card == "One":
                many_t, many_c = r.FromTable.Name, r.FromColumn.Name
                one_t, one_c = r.ToTable.Name, r.ToColumn.Name
            elif from_card == "One" and to_card == "Many":
                many_t, many_c = r.ToTable.Name, r.ToColumn.Name
                one_t, one_c = r.FromTable.Name, r.FromColumn.Name
            else:
                continue
            m2o_edges.setdefault(many_t, []).append((one_t, many_c, one_c))

        # Determine, for every table in the model, which filtered tables
        # are reachable via m2o edges (and the join tree leading there).
        filtered_tables = set(filters.keys())

        for base_table in all_tables:
            # BFS from base_table through m2o edges, recording a single
            # parent per discovered table so we can reconstruct a tree.
            parents: dict[str, Optional[tuple[str, str, str]]] = {base_table: None}
            queue = [base_table]
            while queue:
                node = queue.pop(0)
                for one_t, many_c, one_c in m2o_edges.get(node, []):
                    if one_t not in parents:
                        parents[one_t] = (node, many_c, one_c)
                        queue.append(one_t)

            reachable_filtered = [
                t for t in parents if t in filtered_tables and t != base_table
            ]
            has_own_filter = base_table in filtered_tables

            if not has_own_filter and not reachable_filtered:
                continue

            if base_table not in table_sources:
                # Table not backed by a Direct Lake partition; skip.
                continue

            # Walk back from each reachable filtered table to collect the
            # joins we need. Keyed by the joined (child) table so each
            # intermediate is joined at most once.
            joins: dict[str, tuple[str, str, str]] = {}
            for ft in reachable_filtered:
                node = ft
                while node != base_table and node not in joins:
                    parent_info = parents[node]
                    if parent_info is None:
                        break
                    joins[node] = parent_info
                    node = parent_info[0]

            # Assemble the SQL.
            base_schema, base_entity = table_sources[base_table]
            sql = f"SELECT `{base_table}`.* FROM {from_location}.{_table_ref(base_schema, base_entity)} AS `{base_table}`"

            # Emit joins in topological order (parents before children)
            # so every alias is in scope when referenced.
            emitted: set[str] = set()
            remaining = dict(joins)
            while remaining:
                progress = False
                for child, (parent, many_c, one_c) in list(remaining.items()):
                    if parent == base_table or parent in emitted:
                        if child not in table_sources:
                            # Should not happen for direct-lake models,
                            # but guard regardless.
                            remaining.pop(child)
                            continue
                        child_schema, child_entity = table_sources[child]
                        sql += (
                            f" INNER JOIN {from_location}.{_table_ref(child_schema, child_entity)} "
                            f"AS `{child}` ON `{parent}`.`{many_c}` = "
                            f"`{child}`.`{one_c}`"
                        )
                        emitted.add(child)
                        remaining.pop(child)
                        progress = True
                if not progress:
                    # Defensive: shouldn't happen with a valid tree.
                    break

            where_parts = []
            if has_own_filter:
                where_parts.append(
                    f"({normalize_filter(filters[base_table], alias=base_table)})"
                )
            for ft in reachable_filtered:
                where_parts.append(f"({normalize_filter(filters[ft], alias=ft)})")

            sql += " WHERE " + " AND ".join(where_parts)
            queries[base_table] = {
                "sql": sql,
                "entityName": to_delta_table_name(base_table),
                "schema": schema,
            }

        return queries, item_id, item_workspace_id

    def _create_mlvs_based_on_filters(
        self,
        filters: dict,
        schema: str,
    ):
        """Create materialized lake views for a filtered subset of a Direct Lake semantic model.

        For each table listed in ``filters`` a materialized lake view is
        created (or replaced) in the ``schema`` schema with the
        supplied filter applied. In addition, filters are propagated through
        the model's many-to-one single-direction relationships: any table on
        the "many" side of such a relationship will have the filters of its
        related "one" side tables applied via the appropriate joins. This
        propagation follows relationship chains transitively.

        Parameters
        ----------
        filters : dict
            A mapping of table name to filter expression.

            Example
            -------
                filters = {
                    "Customer": "City = 'San Isidro'",
                    "Sales":    "SaleKey > 100",
                }

            If ``Sales`` has a many-to-one OneDirection relationship to
            ``Customer``, the resulting ``Sales`` materialized view will include
            both the ``SaleKey > 100`` predicate and a join to ``Customer``
            constrained to ``City = 'San Isidro'``.
        schema : str
            The name of the schema in which to create the materialized lake views.
        """
        from sempy_labs.lakehouse._schemas import create_schema
        from sempy_labs.lakehouse._materialized_lake_views import (
            create_materialized_lake_view,
        )

        queries, item_id, item_workspace_id = self._generate_mlv_queries(
            filters=filters, schema=schema
        )

        if queries is None:
            return

        # Build materialized views for the filtered (and propagated) tables
        create_schema(name=schema, lakehouse=item_id, workspace=item_workspace_id)

        prepared = []
        for table_name, items in queries.items():
            query = items.get("sql")
            entity_name = items.get("entityName")
            name = f"{schema}.{entity_name}"

            is_valid = create_materialized_lake_view(
                name=name,
                query=query,
                lakehouse=item_id,
                workspace=item_workspace_id,
                replace=True,
                test_run=True,
            )
            if not is_valid:
                raise ValueError(
                    f"{icons.red_dot} The generated SQL for the '{table_name}' table is not valid. Query: {query}"
                )

            prepared.append((name, query))

        for name, query in prepared:
            create_materialized_lake_view(
                name=name,
                query=query,
                lakehouse=item_id,
                workspace=item_workspace_id,
                replace=True,
            )

        return queries

    def get_mini_model_properties(self) -> dict:
        """
        Retrieves the properties of the mini model (if the semantic model is a mini model).

        Returns
        -------
        dict
            A dictionary containing the properties of the mini model.
        """

        for a in self.model.Annotations:
            if a.Name.startswith(icons.prefix_master):

                try:
                    ann = ast.literal_eval(a.Value) if a.Value else {}
                except Exception:
                    return {}

                return {
                    "masterSemanticModelName": ann.get("sourceDatasetName"),
                    "masterSemanticModelId": ann.get("sourceDatasetId"),
                    "masterSemanticModelWorkspaceName": ann.get("sourceWorkspaceName"),
                    "masterSemanticModelWorkspaceId": ann.get("sourceWorkspaceId"),
                    "miniModelPerspective": ann.get("perspective"),
                    "miniModelFilters": ann.get("filters") or {},
                    "miniModelLastUpdatedDate": ann.get("lastUpdatedDate"),
                }

        return None

    def is_mini_model(self) -> bool:
        """
        Identifies whether the semantic model is a mini model (and is derived from a master model).

        Returns
        -------
        bool
            An indication whether the semantic model is a mini model.
        """
        if self.get_mini_model_properties():
            return True
        else:
            return False

    def __list_mini_models(self, show_filters: bool = False) -> pd.DataFrame:
        """
        Shows a list of the semantic model's downstream mini models.

        Parameters
        ----------
        show_filters : bool, default=False
            If True, shows the filters used in creating the downstream mini model.

        Returns
        -------
        pandas.DataFrame
            A dataframe showing a list of the semantic model's downstream mini model(s).
        """

        columns = {
            "Mini Model Name": "str",
            "Semantic Model Name": "str",
            "Semantic Model Id": "str",
            "Workspace Name": "str",
            "Workspace Id": "str",
            "Last Updated Date": "datetime",
        }

        if show_filters:
            columns.update(
                {
                    "Table Name": "str",
                    "Filter Value": "str",
                }
            )

        df = _create_dataframe(columns=columns)

        rows = []
        for a in self.model.Annotations:
            if not a.Name.startswith(icons.prefix_mini):
                continue

            mini_model_name = a.Name.split("_")[2]
            try:
                ann_list = ast.literal_eval(a.Value) if a.Value else []
            except Exception:
                continue

            for ann in ann_list:
                dataset_id = ann.get("datasetId")
                if not self._dataset_id == dataset_id:
                    base = {
                        "Mini Model Name": mini_model_name,
                        "Semantic Model Name": ann.get("datasetName"),
                        "Semantic Model Id": ann.get("datasetId"),
                        "Workspace Name": ann.get("workspaceName"),
                        "Workspace Id": ann.get("workspaceId"),
                        "Last Updated Date": ann.get("lastUpdatedDate"),
                    }

                    if not show_filters:
                        rows.append(base)
                    else:
                        filters = ann.get("filters") or {}

                        if not filters:
                            rows.append(
                                {**base, "Table Name": None, "Filter Value": None}
                            )
                        else:
                            for table, value in filters.items():
                                rows.append(
                                    {
                                        **base,
                                        "Table Name": table,
                                        "Filter Value": value,
                                    }
                                )

        if rows:
            df = pd.DataFrame(rows)
            _update_dataframe_datatypes(dataframe=df, column_map=columns)

        return df

    def _can_add_direct_lake_tables(
        self, source, source_type, source_workspace
    ) -> bool:
        """
        Only supporting adding Direct Lake tables to a model if all current tables are in Direct Lake mode and none of the Direct Lake sources use a SQL endpoint.
        """

        import Microsoft.AnalysisServices.Tabular as TOM

        if any(p.Mode != TOM.ModeType.DirectLake for p in self.all_partitions()):
            return False
        sources = self.get_direct_lake_sources()
        if any(s.get("usesSqlEndpoint") for s in sources) and any(
            x is not None for x in (source, source_type, source_workspace)
        ):
            return False

        return True

    def add_direct_lake_tables(
        self,
        tables: dict,
        source: Optional[str | UUID] = None,
        source_type: Optional[str] = None,
        source_workspace: Optional[str | UUID] = None,
        use_sql_endpoint: bool = False,
    ):
        """
        Adds table(s) (in Direct Lake mode) to the semantic model. The semantic model must only use Direct Lake mode and the sources must be viable for Direct Lake.

        If the tables source from the same single source which already exists in the model, set source, source_type and source_workspace to None (or do not specify them at all).

        Parameters
        ----------
        tables : dict
            The table or tables to be added to the model. Can be a single table name, a dictionary with table details, or a list of table names or dictionaries.

            Example 1 (single table):
                tables = {
                    "Geography": "dbo.DimGeography"
                }
            Example 2 (single table, no schema):
                tables = {
                    "Geography": "DimGeography"
                }
            Example 3 (multiple tables):
                tables = {
                    "Geography": "dbo.DimGeography",
                    "Sales": "dbo.FactSales",
                    "Customer": "dbo.DimCustomer",
                }
        source : str | uuid.UUID, default=None
            The source name or ID. This is the name or ID of the Lakehouse or Warehouse.
        source_type : str, default=None
            The source type (i.e. "Lakehouse" or "Warehouse").
        source_workspace : str | uuid.UUID, default=None
            The workspace name or ID of the source. This is the workspace in which the Lakehouse or Warehouse exists.
        use_sql_endpoint : bool, default=False
            If True, uses the SQL endpoint of the artifact. If not, uses Direct Lake over OneLake.
        """

        if not self._can_add_direct_lake_tables(
            source=source, source_type=source_type, source_workspace=source_workspace
        ):
            raise ValueError(
                "Cannot add Direct Lake tables. Ensure all current tables are in Direct Lake mode and none of the Direct Lake sources use a SQL endpoint."
            )

        model_map = {}
        for table_name, source_table_name in tables.items():
            if any(t.Name == table_name for t in self.model.Tables):
                print(
                    f"A table with the name '{table_name}' already exists in the model."
                )
                return
            if "." in source_table_name:
                schema_name, source_table = source_table_name.split(".")
            else:
                schema_name = None
                source_table = source_table_name
            if table_name in model_map:
                raise ValueError(f"Duplicate table name detected: {table_name}")
            model_map[table_name] = {
                "schemaName": schema_name,
                "sourceTableName": source_table,
                "columns": [],
            }

        # Identify the shared expression
        sources = self.get_direct_lake_sources()
        sources_count = len(sources)
        supported_items = [
            "Lakehouse",
            "Warehouse",
            "MirroredAzureDatabricksCatalog",
            "SQLDatabase",
            "MirroredDatabase",
        ]
        add_expression = False
        expression_name = None
        source_id = None
        source_workspace_id = None

        def create_expression_name(base_name: str, use_sql_endpoint: bool) -> str:

            if use_sql_endpoint:
                return "DatabaseQuery"

            base_expression_name = f"DL_{base_name}"
            expression_names = (e.Name for e in self.model.Expressions)

            if not expression_names:
                return base_expression_name
            i = 1
            new_expression_name = f"{base_expression_name}_{i}"
            while new_expression_name in expression_names:
                i += 1
                new_expression_name = f"{base_expression_name}_{i}"
            return new_expression_name

        if sources_count == 0:  # Create initial expression
            expr = generate_shared_expression(
                item=source,
                item_type=source_type,
                workspace=source_workspace,
                use_sql_endpoint=use_sql_endpoint,
            )
            expression_name = create_expression_name(
                base_name=source_type, use_sql_endpoint=use_sql_endpoint
            )
            add_expression = True
        elif source is None and source_type is None and source_workspace is None:
            if sources_count == 1:  # Use existing source if only one exists
                expression_name = next(s.get("expressionName") for s in sources)
                source_id = next(s.get("itemId") for s in sources)
                source_workspace_id = next(s.get("workspaceId") for s in sources)
            else:
                raise ValueError(
                    "Multiple Direct Lake sources found. Please specify the source, source type, and source workspace to add the Direct Lake table."
                )
        else:  # Match or create expression
            if source_type not in supported_items:
                raise ValueError(
                    f"{icons.red_dot} The following Fabric items are supported as sources: {supported_items}. You entered: {source_type}. Please ensure the source_type is one of the supported Fabric items."
                )
            source_workspace_id = resolve_workspace_id(source_workspace)
            item_id = resolve_item_id(
                item=source, type=source_type, workspace=source_workspace_id
            )

            expr = generate_shared_expression(
                item=item_id,
                item_type=source_type,
                workspace=source_workspace_id,
                use_sql_endpoint=use_sql_endpoint,
            )

            if expr in (e.Expression for e in self.model.Expressions):
                expression_name = next(
                    e.Name for e in self.model.Expressions if e.Expression == expr
                )
            elif use_sql_endpoint:
                raise ValueError(
                    "Cannot add a Direct Lake source based on a SQL endpoint to this semantic model as it already contains another Direct Lake source."
                )
            else:
                expression_name = create_expression_name(
                    base_name=source_type, use_sql_endpoint=use_sql_endpoint
                )
                add_expression = True

        if not source_workspace_id:
            source_workspace_id = resolve_workspace_id(source_workspace)
        if not source_id:
            source_id = resolve_item_id(
                item=source, type=source_type, workspace=source_workspace_id
            )

        # Finish model_map
        for table_name, items in model_map.items():
            source_table_name = items["sourceTableName"]
            schema_name = items["schemaName"]
            path = create_abfss_path(
                lakehouse_id=source_id,
                lakehouse_workspace_id=source_workspace_id,
                delta_table_name=source_table_name,
                schema=schema_name,
            )

            df_columns = list_columns_from_path(path)
            if df_columns.empty:
                raise ValueError(
                    f"{icons.red_dot} No columns found at the specified source table. Please ensure the 'source_table_name' is correct and that the table contains columns."
                )
            for _, r in df_columns.iterrows():
                column_name = r["Column Name"]
                data_type = r["Data Type"]
                converted_data_type = convert_column_data_type(data_type)
                model_map[table_name]["columns"].append(
                    {
                        "columnName": column_name,
                        "dataType": converted_data_type,
                    }
                )

        # Create expression if necessary
        if add_expression:
            self.add_expression(name=expression_name, expression=expr)

        # Add elements to the model
        for table_name, items in model_map.items():
            source_table_name = items["sourceTableName"]
            schema_name = items["schemaName"]
            self.add_table(name=table_name)
            self.add_entity_partition(
                table_name=table_name,
                entity_name=source_table_name,
                expression=expression_name,
                schema_name=schema_name,
            )
            for column in items["columns"]:
                column_name = column["columnName"]
                data_type = column["dataType"]
                self.add_data_column(
                    table_name=table_name,
                    column_name=column_name,
                    source_column=column_name,
                    data_type=data_type,
                )

    def sync_descriptions(self, overwrite: bool = False):
        """
        Sets table/column descriptions in the semantic model based on the descriptions set on the tables/columns in the source Lakehouse tables. This function is only supported for Direct Lake models using lakehouse source(s).

        It is recommended to run this function in a pure Python notebook.

        Parameters
        ----------
        overwrite : bool, default=False
            If True, overwrites the existing descriptions in the semantic model. If False, skips the tables/columns which already have descriptions.
        """
        from sempy_labs._helper_functions import (
            extract_descriptions_from_table_path,
            create_abfss_path,
        )
        import Microsoft.AnalysisServices.Tabular as TOM

        sources = self.get_direct_lake_sources()
        if sources is None:
            print(f"{icons.info} No Direct Lake sources found.")
            return
        if not any(s for s in sources if s.get("itemType") == "Lakehouse"):
            print(f"{icons.info} No Direct Lake sources found which use a Lakehouse.")
            return

        for t in self.model.Tables:
            p = next(p for p in t.Partitions)
            if p.Mode == TOM.ModeType.DirectLake:
                expr = p.Source.ExpressionSource.Name
                source = next(s for s in sources if s.get("expressionName") == expr)
                source_workspace_id = source.get("workspaceId")
                source_item_id = source.get("itemId")
                source_type = source.get("itemType")
                if source_type != "Lakehouse":
                    continue
                path = create_abfss_path(
                    lakehouse_id=source_item_id,
                    lakehouse_workspace_id=source_workspace_id,
                    delta_table_name=p.Source.EntityName,
                    schema=p.Source.SchemaName,
                )
                descriptions = extract_descriptions_from_table_path(path)
                table_description = descriptions.get("tableDescription")
                if len(t.Description) == 0 or overwrite:
                    t.Description = table_description
                for c in t.Columns:
                    if c.Type != TOM.ColumnType.RowNumber:
                        if len(c.Description) == 0 or overwrite:
                            desc = next(
                                (
                                    col.get("description")
                                    for col in descriptions.get("columns", [])
                                    if col.get("columnName") == c.SourceColumn
                                ),
                                None,
                            )
                            c.Description = desc

    def close(self):

        # DAX Formatting
        from sempy_labs._daxformatter import _format_dax

        def _process_dax_objects(object_type, model_accessor=None):
            items = self._dax_formatting.get(object_type, [])
            if not items:
                return False

            # Extract and format expressions
            expressions = [item["expression"] for item in items]
            metadata = [
                {"name": item["name"], "table": item["table"], "type": object_type}
                for item in items
            ]

            formatted_expressions = _format_dax(expressions, metadata=metadata)

            # Update the expressions in the original structure
            for item, formatted in zip(items, formatted_expressions):
                item["expression"] = formatted

            # Apply updated expressions to the model
            for item in items:
                table_name = (
                    item["table"]
                    if object_type != "calculated_tables"
                    else item["name"]
                )
                name = item["name"]
                expression = item["expression"]

                if object_type == "calculated_tables":
                    t = self.model.Tables[table_name]
                    p = next(p for p in t.Partitions)
                    p.Source.Expression = expression
                elif object_type == "rls":
                    self.model.Roles[name].TablePermissions[
                        table_name
                    ].FilterExpression = expression
                elif object_type == "calculation_items":
                    self.model.Tables[table_name].CalculationGroup.CalculationItems[
                        name
                    ].Expression = expression
                else:
                    getattr(self.model.Tables[table_name], model_accessor)[
                        name
                    ].Expression = expression
            return True

        # Use the helper for each object type
        a = _process_dax_objects("measures", "Measures")
        b = _process_dax_objects("calculated_columns", "Columns")
        c = _process_dax_objects("calculation_items")
        d = _process_dax_objects("calculated_tables")
        e = _process_dax_objects("rls")
        if any([a, b, c, d, e]) and not self._readonly:
            from IPython.display import display, HTML

            html = """
            <span style="font-family: Segoe UI, Arial, sans-serif; color: #cccccc;">
                CODE BEAUTIFIED WITH
            </span>
            <a href="https://www.daxformatter.com" target="_blank" style="font-family: Segoe UI, Arial, sans-serif; color: #ff5a5a; font-weight: bold; text-decoration: none;">
                DAX FORMATTER
            </a>
            """

            display(HTML(html))

        if not self._readonly and self.model is not None:

            import Microsoft.AnalysisServices.Tabular as TOM

            # ChangedProperty logic (min compat level is 1567) https://learn.microsoft.com/dotnet/api/microsoft.analysisservices.tabular.changedproperty?view=analysisservices-dotnet
            if self.model.Database.CompatibilityLevel >= 1567:
                for t in self.model.Tables:
                    if any(
                        p.SourceType == TOM.PartitionSourceType.Entity
                        for p in t.Partitions
                    ):
                        entity_name = next(p.Source.EntityName for p in t.Partitions)
                        if t.Name != entity_name:
                            self.add_changed_property(object=t, property="Name")
                        # if t.LineageTag in list(self._table_map.keys()):
                        #    if self._table_map.get(t.LineageTag) != t.Name:
                        #        self.add_changed_property(object=t, property="Name")

                for c in self.all_columns():
                    # if c.LineageTag in list(self._column_map.keys()):
                    if (
                        any(
                            p.Mode == TOM.ModeType.DirectLake
                            for p in c.Parent.Partitions
                        )
                        and c.Type == TOM.ColumnType.Data
                    ):
                        if c.Name != c.SourceColumn:
                            self.add_changed_property(object=c, property="Name")
                        # c.SourceLineageTag = c.SourceColumn
                        # if self._column_map.get(c.LineageTag)[0] != c.Name:
                        #    self.add_changed_property(object=c, property="Name")
                    if c.LineageTag in list(self._column_map.keys()):
                        if self._column_map.get(c.LineageTag)[1] != c.DataType:
                            self.add_changed_property(object=c, property="DataType")

            # SLL Tags
            tags = [f"{icons.sll_prefix}{a}" for a in icons.sll_tags]
            tags.append("SLL")

            if not any(a.Name == icons.sll_ann_name for a in self.model.Annotations):
                ann_list = _make_list_unique(tags)
                new_ann_value = str(ann_list).replace("'", '"')
                self.set_annotation(
                    object=self.model, name=icons.sll_ann_name, value=new_ann_value
                )
            else:
                try:
                    ann_value = self.get_annotation_value(
                        object=self.model, name=icons.sll_ann_name
                    )
                    ann_list = ast.literal_eval(ann_value)
                    ann_list += tags
                    ann_list = _make_list_unique(ann_list)
                    new_ann_value = str(ann_list).replace("'", '"')
                    self.set_annotation(
                        object=self.model, name=icons.sll_ann_name, value=new_ann_value
                    )
                except Exception:
                    pass

            self.model.SaveChanges()

            if len(self._tables_added) > 0:
                refresh_semantic_model(
                    dataset=self._dataset_id,
                    tables=self._tables_added,
                    workspace=self._workspace_id,
                )
            self.model = None

        self._tom_server.Dispose()


@log
@contextmanager
def connect_semantic_model(
    dataset: str | UUID,
    readonly: bool = True,
    workspace: Optional[str | UUID] = None,
) -> Iterator[TOMWrapper]:
    """
    Connects to the Tabular Object Model (TOM) within a semantic model.

    Service Principal Authentication is supported (see `here <https://github.com/microsoft/semantic-link-labs/blob/main/notebooks/Service%20Principal.ipynb>`_ for examples).

    Parameters
    ----------
    dataset : str | uuid.UUID
        Name or ID of the semantic model.
    readonly: bool, default=True
        Whether the connection is read-only or read/write. Setting this to False enables read/write which saves the changes made back to the server.
    workspace : str | uuid.UUID, default=None
        The Fabric workspace name or ID. Also supports Azure Analysis Services (Service Principal Authentication required).
        If connecting to Azure Analysis Services, enter the workspace parameter in the following format: 'asazure://<region>.asazure.windows.net/<server_name>'.
        Defaults to None which resolves to the workspace of the attached lakehouse
        or if no lakehouse attached, resolves to the workspace of the notebook.

    Returns
    -------
    typing.Iterator[TOMWrapper]
        A connection to the semantic model's Tabular Object Model.
    """

    # initialize .NET to make sure System and Microsoft.AnalysisServices.Tabular is defined
    sempy.fabric._client._utils._init_analysis_services()

    tw = TOMWrapper(
        dataset=dataset,
        workspace=workspace,
        readonly=readonly,
    )
    try:
        yield tw
    finally:
        tw.close()
