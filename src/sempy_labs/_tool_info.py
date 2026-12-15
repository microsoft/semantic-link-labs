"""The info popup content of interactive tools and subtools.

Every interactive tool and subtool has an info button which opens a popup
describing its purpose ("description"), what it does ("does") and when to use
it ("when"); see :func:`sempy_labs._ui_components.tool_info`. Tools in the app
launcher take that content from their ``sempy_labs._app._TOOLS`` entry. This
module holds it for everything else:

- tools which are not in the launcher, keyed by their function name;
- subtools, keyed by ``"<tool key>.<context>.<window title>"``; e.g. the
  Semantic Explorer's Tools menu entries are ``"semantic_explorer.model.<label>"``
  (semantic model editor) and ``"semantic_explorer.view.<label>"`` (semantic
  view editor), and the explorer shows each one's info in the window it opens;
- the Semantic Explorer's editors, ``"semantic_explorer.model"`` and
  ``"semantic_explorer.view"``, whose info its header shows while one is open.

Keep the content accurate: whenever a tool's or subtool's features are added
or changed, update its entry in the same change.
"""

TOOL_INFO: dict = {
    # ------------------------------------------------------------------
    # Semantic Explorer - the editors (the header's info button, shown
    # while the semantic model editor or the semantic view editor is open)
    # ------------------------------------------------------------------
    "semantic_explorer.model": {
        "name": "Semantic model editor",
        "description": "Explore, document and edit a semantic model in one place.",
        "does": (
            "Browse the whole model in one tree - tables, columns, measures, hierarchies, "
            "partitions, relationships, roles, perspectives, expressions, functions and cultures.",
            "Inspect any object's properties, DAX and Power Query (M), annotations, translations "
            "and perspective membership.",
            "Edit in read-write mode: rename, hide, change data types, formatting and "
            "expressions, with Format DAX and undo / redo.",
            "Add, duplicate and delete objects; renames automatically update the DAX expressions "
            "which reference them.",
            "Stage changes, review them in the change history and apply them to the model on Save.",
            "View an object's TMDL, its dependencies and the model's errors.",
            "Open analysis and management tools from the Tools menu - best practice analyzer, "
            "Vertipaq analyzer, refresh, security, translations, lineage, backup and more.",
        ),
        "when": (
            "Get oriented in an unfamiliar model and see how objects depend on each other.",
            "Document and clean up measures, folders and metadata.",
            "Fix objects which are in an error state.",
        ),
    },
    "semantic_explorer.view": {
        "name": "Semantic view editor",
        "description": "Explore and edit a lakehouse semantic view: the YAML definitions in its "
        "Context/Semantic Views folder.",
        "does": (
            "Browse the view's datasets, columns, relationships and metrics in one tree, "
            "optionally filtered by YAML file.",
            "View the YAML files behind the view and, once it is published, the generated TMDL.",
            "Edit in edit mode: add, edit, rename, delete and move datasets, relationships and "
            "metrics between YAML files, with undo / redo; renames update the references to them.",
            "Format the DAX of every metric at once with DAX Formatter.",
            "Save the changes to the YAML files, or save and publish the view as a semantic model.",
            "Check the view and its pending changes for problems from the Problems window - "
            "missing source tables, duplicate names, missing properties and invalid YAML.",
            "Combine semantic views: add a blank YAML file or an existing semantic view (moved in "
            "or added as a OneLake shortcut), and remove YAML files from a combined view (one in "
            "a OneLake shortcut by deleting the shortcut).",
            "Link source tables missing from the lakehouse with OneLake shortcuts.",
            "Open the relationship diagram, semantic view eligibility, add from semantic model "
            "and lakehouse manager from the Tools menu.",
        ),
        "when": (
            "Build or extend a semantic view from lakehouse tables.",
            "Combine several semantic views into one published semantic model.",
            "Review and fix a semantic view's problems before publishing it.",
        ),
    },
    # ------------------------------------------------------------------
    # Semantic Explorer - Tools menu (semantic model)
    # ------------------------------------------------------------------
    "semantic_explorer.model.Best practice analyzer": {
        "name": "Best practice analyzer",
        "description": "Check the open model against best practice rules without leaving the "
        "explorer.",
        "does": (
            "Run the Best Practice Analyzer rules against the open model in a sidebar beside the "
            "model tree.",
            "Summarize the violations by category and severity, with filters to narrow the list.",
            "Click a violation to reveal its object in the model tree.",
            "Stage a rule's automatic fix as pending explorer edits, which are written to the "
            "model only on Save.",
            "Edit, disable or add rules, import or export a .json ruleset and change the rule "
            "language.",
            "Re-run the analysis after saving, as it reads the saved model.",
        ),
        "when": (
            "Review a model for DAX, formatting and performance issues while you edit it.",
            "Fix several violations at once and review them as pending changes before saving.",
        ),
    },
    "semantic_explorer.model.Vertipaq analyzer": {
        "name": "Vertipaq analyzer",
        "description": "See how much memory each part of the open model uses.",
        "does": (
            "Show the model's total size, table and column counts, compatibility level and "
            "default mode.",
            "List tables, partitions, columns, relationships and hierarchies in sortable, "
            "filterable tabs with data bars.",
            "Show each column's cardinality, encoding, dictionary size, residency, temperature "
            "and last access time.",
            "Read statistics from data to get exact cardinality and the missing rows of each "
            "relationship.",
            "Show the source of each Direct Lake partition.",
            "Merge in Delta Analyzer statistics (run on Spark) for Direct Lake tables sourced "
            "from a lakehouse.",
        ),
        "when": (
            "Find the tables and columns which drive the model's size.",
            "Check which Direct Lake columns are in memory and how often they are queried.",
            "Compare the model's memory use with the file layout of its delta tables.",
        ),
    },
    "semantic_explorer.model.Create .vpax file": {
        "name": "Create .vpax file",
        "description": "Save a VertiPaq Analyzer .vpax file of the open model to a lakehouse.",
        "does": (
            "Run VertiPaq Analyzer over the open model and save the result as a .vpax file.",
            "Save the file to the Files section of a lakehouse in any workspace.",
            "Choose the file name and whether to overwrite an existing file.",
            "Optionally read statistics from data, for resident Direct Lake columns only or for "
            "all columns.",
        ),
        "when": (
            "Share a model's storage statistics with someone using DAX Studio or VertiPaq "
            "Analyzer.",
            "Keep a snapshot of the model's size to compare against later.",
        ),
    },
    "semantic_explorer.model.Relationship diagram": {
        "name": "Relationship diagram",
        "description": "See the model's tables and relationships as an interactive diagram.",
        "does": (
            "Lay out the tables with their relationship columns, keeping related tables together "
            "and unrelated ones to the side.",
            "Focus on selected tables and their related tables, with search, zoom and a "
            "reversible arrow direction.",
            "Highlight many-to-many, bi-directional, limited and non-integer key relationships.",
            "Identify snowflake-schema chains and tables which plausibly lack a relationship.",
            "Infer each relationship's direction and cardinality from real column uniqueness "
            "with DAX.",
            "Drag a column onto another table to create a relationship, or right-click a line to "
            "activate or deactivate it; changes are staged until Save.",
        ),
        "when": (
            "Understand how the tables of an unfamiliar model connect.",
            "Spot risky patterns such as bi-directional or many-to-many relationships.",
            "Find and add relationships which are missing from the model.",
        ),
    },
    "semantic_explorer.model.Relationship manager": {
        "name": "Relationship manager",
        "description": "Add, edit and delete the model's relationships in one list.",
        "does": (
            "List every relationship with search, flagging inactive, changed and deleted ones.",
            "Add a relationship by choosing its columns, cardinality, cross filtering and whether "
            "it is active.",
            "Warn when the data types of the two columns don't match.",
            "Edit columns, cardinality, cross filtering, security filtering, referential "
            "integrity and join on date behavior.",
            "Stage additions, edits and deletes in edit mode; they are written to the model on "
            "Save.",
        ),
        "when": (
            "Change the properties of several relationships without finding each in the tree.",
            "Set up the relationships of newly added tables.",
        ),
    },
    "semantic_explorer.model.Refresh manager": {
        "name": "Refresh manager",
        "description": "Refresh the open model, or parts of it, without leaving the explorer.",
        "does": (
            "Open the refresh manager in a sidebar which can be collapsed, resized and closed.",
            "Refresh the whole model, selected tables or selected partitions with a chosen "
            "refresh type.",
            "Follow the refresh live and review per-object results and errors.",
            "Show the recent refresh history, execution details and the model's scheduled "
            "refresh settings.",
            "Keep its selections and a running refresh when the sidebar is collapsed or closed.",
        ),
        "when": (
            "Refresh a table after changing its source or partitions.",
            "Recalculate the model after saving new calculated columns or tables.",
            "Check why the last refresh failed.",
        ),
    },
    "semantic_explorer.model.Incremental refresh manager": {
        "name": "Incremental refresh manager",
        "description": "Add, change or remove the incremental refresh policies of the model's "
        "tables.",
        "does": (
            "List the tables which import data and show which have an incremental refresh "
            "policy.",
            "Set how many periods to archive and how many to refresh incrementally.",
            "Choose the DateTime column to filter by and the RangeStart and RangeEnd dates; the "
            "parameters are added when missing.",
            "Optionally refresh only complete days and detect data changes with a DateTime "
            "column.",
            "Stage new, changed and removed policies, applied on Save with the sempy_labs.tom "
            "incremental refresh functions.",
        ),
        "when": (
            "Set up incremental refresh on a large fact table without Power BI Desktop.",
            "Adjust the archive or refresh window of an existing policy.",
            "Remove a policy and return the table to a single M partition.",
        ),
    },
    "semantic_explorer.model.Security manager": {
        "name": "Security manager",
        "description": "Manage the model's roles, members, row-level and object-level security.",
        "does": (
            "Create and delete roles and set each role's model permission.",
            "Add and remove role members by user principal name.",
            "Write a DAX row-level security filter for each table.",
            "Set object-level security on tables and columns to hide them from role members.",
            "Open a table in the relationship diagram to see how its row-level security flows to "
            "related tables.",
            "Stage every change; nothing is written to the model until Save.",
        ),
        "when": (
            "Set up row-level security for a new audience.",
            "Review which tables and columns each role can see.",
            "Add or remove users from roles.",
        ),
    },
    "semantic_explorer.model.Lineage view": {
        "name": "Lineage view",
        "description": "See the reports built on the open model and fix their broken references.",
        "does": (
            "Show the open model's downstream reports, from any workspace, as a node graph.",
            "Analyze reports for references to columns, measures or hierarchies which no longer "
            "exist in the model.",
            "Pick a replacement object for each broken reference and save the fixes back to the "
            "reports.",
            "Rebind selected reports to a different semantic model.",
            "Scan local Excel workbooks connected to the model and add them to the diagram.",
        ),
        "when": (
            "Check which reports a rename or delete has broken.",
            "Point reports at a new version of the model.",
        ),
    },
    "semantic_explorer.model.Find unused objects": {
        "name": "Find unused objects",
        "description": "Find the tables, columns and measures of the open model which are never "
        "used.",
        "does": (
            "Choose the usage source: Workspace Monitoring queries over a time frame, or the "
            "model's downstream reports.",
            "Expand each direct reference through the model's calculation dependencies before "
            "counting usage.",
            "List the used and unused objects by table in a sidebar.",
            "Click an object to reveal it in the model tree, or highlight all the listed objects "
            "there.",
        ),
        "when": (
            "Find objects you can remove to shrink the model.",
            "Check that an object is unused before deleting it in the explorer.",
        ),
    },
    "semantic_explorer.model.Field parameter manager": {
        "name": "Field parameter manager",
        "description": "Create and edit the field parameters of the open model.",
        "does": (
            "List the model's field parameters with the number of objects in each.",
            "Create or edit a field parameter by picking columns and measures from a searchable "
            "list.",
            "Set each object's label, and reorder or remove objects.",
            "Group objects into a hierarchy by giving them the same hierarchy name.",
            "Flag objects which no longer exist in the model.",
            "Stage the field parameter as a pending change which is written on Save.",
        ),
        "when": (
            "Let report users switch the measure or column a visual shows.",
            "Fix a field parameter which references a renamed or deleted object.",
        ),
    },
    "semantic_explorer.model.Description manager": {
        "name": "Description manager",
        "description": "Review and write descriptions for the model's objects in one place.",
        "does": (
            "List tables, columns, measures, hierarchies, levels and calculation items with their "
            "descriptions in a tree.",
            "Filter by object type and search names or descriptions, optionally hiding hidden "
            "objects.",
            "Edit descriptions inline as pending changes which are written on Save.",
            "Generate descriptions for selected measures with AI (requires an F64 or higher "
            "capacity).",
        ),
        "when": (
            "Document a model before sharing it with report authors.",
            "Draft descriptions for many measures at once and review them before saving.",
        ),
    },
    "semantic_explorer.model.Direct lake migration": {
        "name": "Direct lake migration",
        "description": "Migrate the open import or DirectQuery model to Direct Lake.",
        "does": (
            "Analyze the saved model and show which tables migrate and which are dropped.",
            "Set the new model's name, target workspace and lakehouse or warehouse source.",
            "Convert the model in place instead, after backing up its definition, when nothing "
            "would be dropped.",
            "Preview the plan before creating the Direct Lake model.",
            "Rebind downstream reports to the new model, then open it in the explorer.",
            "Reload the open model after an in-place conversion.",
        ),
        "when": (
            "Move an existing import model to Direct Lake without rebuilding it.",
            "Prototype a Direct Lake version of the model you are exploring.",
        ),
    },
    "semantic_explorer.model.Warm direct lake cache": {
        "name": "Warm direct lake cache",
        "description": "Page the open model's Direct Lake columns into memory before they are "
        "queried.",
        "does": (
            "Show each column's residency, temperature and last access time, from the same "
            "statistics as Vertipaq Analyzer.",
            "Select columns or whole tables and warm them by running simple DAX queries.",
            "Warm every column in a perspective, optionally with the columns it depends on.",
            "Filter and rescan the column list to check the result.",
        ),
        "when": (
            "Avoid slow first queries after a refresh or reframe.",
            "Keep the columns behind key reports in memory.",
        ),
    },
    "semantic_explorer.model.DAXLib package manager": {
        "name": "DAXLib package manager",
        "description": "Install and update DAX function packages from daxlib.org.",
        "does": (
            "Browse and search the daxlib.org package catalog, filtered by tag.",
            "View a package's functions and choose the version to install.",
            "Stage a package's functions, written to the model on Save and replacing any earlier "
            "version of the package.",
            "List the installed packages and flag those with a newer version.",
            "Upgrade the model to compatibility level 1702, once confirmed, when DAX functions "
            "need it.",
        ),
        "when": (
            "Reuse community DAX user-defined functions instead of writing your own.",
            "Keep the installed DAXLib packages up to date.",
        ),
    },
    "semantic_explorer.model.Data dictionary": {
        "name": "Data dictionary",
        "description": "Browse a read-only dictionary of the model's objects and their "
        "properties.",
        "does": (
            "List tables, measures, calculation items, columns, relationships, hierarchies and "
            "roles in tabs.",
            "Show properties such as data type, format string, display folder, description and "
            "DAX expression.",
            "Expand a role to see its row-level filters and object-level security.",
            "Sort, filter and resize the columns of each grid.",
            "Include pending changes which have not been saved yet.",
        ),
        "when": (
            "Document a model or review its metadata at a glance.",
            "Compare a property across many objects of the same type.",
        ),
    },
    "semantic_explorer.model.Perspective editor": {
        "name": "Perspective editor",
        "description": "Create perspectives and choose what each one shows.",
        "does": (
            "Create, rename and delete perspectives.",
            "Choose the tables, columns, measures and hierarchies in each perspective from a "
            "searchable tree.",
            "Stage the changes as pending edits which are written on Save.",
        ),
        "when": (
            "Tailor the field list a given audience sees.",
            "Fix perspectives which drifted as the model changed.",
        ),
    },
    "semantic_explorer.model.Translation manager": {
        "name": "Translation manager",
        "description": "Review and edit the model's translations for each culture.",
        "does": (
            "Pick a culture and see how many objects are translated.",
            "Edit each object's translated name, description and display folder next to the "
            "original.",
            "Filter by object type, show only translated or missing translations, and search.",
            "Hide objects which are hidden in the model.",
            "Stage translation edits as pending changes which are written on Save.",
        ),
        "when": (
            "Fill in the missing translations of a culture.",
            "Check translations after renaming or adding objects.",
        ),
    },
    "semantic_explorer.model.Query scale-out manager": {
        "name": "Query scale-out manager",
        "description": "Configure query scale-out for the open model.",
        "does": (
            "Enable or disable query scale-out and set the maximum number of read-only replicas.",
            "Turn automatic replica sync on or off.",
            "Switch the model to the Large storage format, which scale-out requires.",
            "Trigger a sync and show the sync status and the read-only replicas.",
            "Apply changes immediately rather than on Save.",
        ),
        "when": (
            "Spread a heavy read query load across replicas.",
            "Check whether the replicas are in sync after a refresh.",
        ),
    },
    "semantic_explorer.model.Backup, copy, restore": {
        "name": "Backup, copy, restore",
        "description": "Back up, restore and copy semantic model .abf backups.",
        "does": (
            "Back up a model to the ADLS Gen2 storage account connected to its workspace, "
            "optionally compressed and encrypted with a password.",
            "Restore a .abf backup into any workspace, copying the file across first when needed.",
            "Choose whether to overwrite an existing model, ignore incompatibilities or force the "
            "restore.",
            "Browse a workspace's backup files and delete those you no longer need.",
            "Copy backup files between workspaces by dragging them from one panel to the other.",
        ),
        "when": (
            "Take a backup before a risky change.",
            "Copy a model to another workspace.",
            "Restore a model to an earlier state.",
        ),
    },
    # ------------------------------------------------------------------
    # Semantic Explorer - Tools menu (semantic view)
    # ------------------------------------------------------------------
    "semantic_explorer.view.Relationship diagram": {
        "name": "Relationship diagram",
        "description": "See the semantic view's datasets and relationships as an interactive "
        "diagram.",
        "does": (
            "Lay out the view's datasets with their relationship columns.",
            "Colour datasets and relationships by the YAML file which defines them.",
            "Focus on selected datasets and their related datasets, with search and zoom.",
            "Drag a column onto another dataset to create a relationship, staged until Save.",
            "Suggest relationships for new datasets as dashed lines, which can be added or "
            "dismissed.",
            "Flag relationships which use a dataset that isn't in the view.",
            "Right-click a dataset or relationship to go to it or delete it.",
        ),
        "when": (
            "Understand how the datasets of a semantic view connect.",
            "Add the relationships of datasets you just added.",
        ),
    },
    "semantic_explorer.view.Semantic view eligibility": {
        "name": "Semantic view eligibility",
        "description": "Find semantic models which can be integrated into the semantic view.",
        "does": (
            "Scan up to 20 semantic models chosen from a tree of the workspaces you can access.",
            "Analyze one model at a time, showing progress, and stop and continue the scan.",
            "Mark models which use Direct Lake on a lakehouse as eligible, and show why others "
            "aren't.",
            "Read storage modes with a DAX query which needs only read permission.",
            "Add an eligible model's tables and measures to the view from the scan results.",
        ),
        "when": (
            "Find Direct Lake models whose content could move into a semantic view.",
            "Check across workspaces which models are built on lakehouses.",
        ),
    },
    "semantic_explorer.view.Add from semantic model": {
        "name": "Add from semantic model",
        "description": "Add an eligible semantic model's tables, measures and relationships to "
        "the view.",
        "does": (
            "Pick a semantic model and check that it uses Direct Lake on a lakehouse.",
            "Choose its Direct Lake tables and measures to add as datasets and metrics to a "
            "chosen YAML file.",
            "Also add the tables and measures which selected measures use, and the relationships "
            "between the added tables.",
            "Flag objects which are already in the view and don't add them again.",
            "Create OneLake shortcuts in the view's lakehouse, once confirmed, for tables in "
            "another lakehouse.",
            "Stage everything as pending changes which are written on Save.",
        ),
        "when": (
            "Build a semantic view from an existing Direct Lake model rather than from scratch.",
            "Bring a few measures and their tables into an existing view.",
        ),
    },
    "semantic_explorer.view.Lakehouse manager": {
        "name": "Lakehouse manager",
        "description": "Manage the files, folders and tables of the semantic view's lakehouse.",
        "does": (
            "Show the lakehouse's tables, folders and files, including Context and SystemContext, "
            "with their sizes.",
            "Flag OneLake shortcuts and soft-deleted objects, and recover deleted tables, folders "
            "and files - one, several selected, or by right-clicking.",
            "Move files and folders (including within Context, and folders holding OneLake "
            "shortcuts), or tables between schemas, by drag and drop or right-click > Move to.",
            "Right-click to move or rename an object, add a folder or file, recover it or delete it.",
            "Stage changes with orange dots, undo, redo and a change history, and apply them on "
            "Save.",
            "Switch to another lakehouse from within the tool.",
        ),
        "when": (
            "Organize the semantic view YAML files in the Context folder.",
            "Restore a view file or table which was deleted by accident.",
            "Check the tables the view's datasets read from.",
        ),
    },
    # ------------------------------------------------------------------
    # Standalone tools not in the app launcher
    # ------------------------------------------------------------------
    "direct_lake_manager": {
        "name": "Direct Lake Manager",
        "description": "Create Direct Lake semantic models and manage their sources and tables.",
        "does": (
            "Open a Direct Lake model, or create one from a lakehouse, warehouse, SQL database or "
            "mirrored database.",
            "Choose tables and columns, mark primary keys and auto-detect many-to-one "
            "relationships when creating a model.",
            "Add or edit the model's Direct Lake sources and reassign tables to another source.",
            "Add tables, rename tables and columns, and sync a table's columns with its source.",
            "Sync table descriptions from lakehouse source tables.",
            "Stage changes for review, save them to the model and refresh it.",
        ),
        "when": (
            "Build a new Direct Lake model on lakehouse or warehouse tables.",
            "Point tables at a different lakehouse or warehouse.",
            "Pick up columns which were added to or removed from the source tables.",
        ),
    },
    "semantic_model_converter": {
        "name": "Semantic Model Converter",
        "description": "Convert another vendor's semantic model into a Power BI semantic model in "
        "Direct Lake mode.",
        "does": (
            "Convert a Snowflake semantic view, pasted as YAML or uploaded as a .yaml file.",
            "Read each base table's columns from Snowflake with an account URL and an access "
            "token used only for the conversion.",
            "Use tables in a Fabric lakehouse or warehouse as the new model's Direct Lake source.",
            "Preview the tables, columns, relationships and measures, with each measure's source "
            "SQL and converted DAX.",
            "List the elements which could not be converted, such as named filters or verified "
            "queries.",
            "Check that the model name is available, then create the model in the destination "
            "workspace.",
        ),
        "when": (
            "Bring a Snowflake semantic view into Power BI without rebuilding it by hand.",
            "See what a conversion would leave out before creating the model.",
        ),
    },
    "app": {
        "name": "Semantic Link Labs",
        "description": "Launch the interactive tools in Semantic Link Labs from one place.",
        "does": (
            "Show each tool as a card with its description and the Fabric item types it works "
            "with.",
            "Filter the tools by item type, such as Semantic Model, Direct Lake or Lakehouse.",
            "Open a tool in place, on its own workspace and item picker.",
            "Keep every opened tool loaded, so switching tools or going Home resumes where you "
            "left off.",
            "Explain what each tool does and when to use it in a Getting started guide.",
            "Switch between light and dark mode, and full screen, which the tools follow.",
            "Mark the tools which need a PySpark notebook when they can't run in this one.",
        ),
        "when": (
            "Find the right tool for a task without remembering function names.",
            "Work across several tools in one notebook cell.",
        ),
    },
}
