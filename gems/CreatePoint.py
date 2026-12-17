import dataclasses
import re
from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
import json

class MatchField(ABC):
    pass


class CreatePoint(MacroSpec):
    name: str = "CreatePoint"
    projectName: str = "prophecy_spatial"
    category: str = "Spatial"
    minNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]

    @dataclass(frozen=True)
    class AddMatchField(MatchField):
        longitudeColumnName: str = ""
        latitudeColumnName: str = ""
        targetColumnName: str = ""

    @dataclass(frozen=True)
    class CreatePointProperties(MacroProperties):
        addFields: List[MatchField] = field(default_factory=list)
        relation_name: List[str] = field(default_factory=list)
        schema: str = ""

    def get_relation_names(self, component: Component, context: SqlContext):
        relation_name = []
        for input_port in component.ports.inputs:
            if input_port.slug and not re.match(r'^in\d+$', input_port.slug):
                relation_name.append(input_port.slug)
            else:
                upstream_label = ""
                for connection in context.graph.connections:
                    if connection.targetPort == input_port.id:
                        upstream_node = context.graph.nodes.get(connection.source)
                        if upstream_node is not None and upstream_node.label is not None:
                            upstream_label = upstream_node.label
                relation_name.append(upstream_label)
        return relation_name

    def _input_schema(self, component: Component) -> dict:
        if not component.ports.inputs:
            return {}
        schema = component.ports.inputs[0].schema
        if isinstance(schema, str):
            return json.loads(schema) if schema.strip() else {}
        return schema or {}

    def _input_fields(self, component: Component) -> list:
        return self._input_schema(component).get("fields", [])

    def onButtonClick(self, state: Component[CreatePointProperties]):
        _addFields = [*state.properties.addFields, self.AddMatchField()]
        return state.bindProperties(dataclasses.replace(state.properties, addFields=_addFields))

    def dialog(self) -> Dialog:
        addFields = StackLayout(gap=("1rem"), height=("100bh")) \
            .addElement(TitleElement("Create Spatial Points")) \
            .addElement(
            AlertBox(
                variant="success",
                _children=[
                    Markdown(
                        "Please add Latitude,Longitude and Target Column Name as Pair"
                        "\n"
                        "* **Longitude Column Name** - Column containing Longitude values \n"
                        "* **Latitude Column Name** - Column containing Latitude values \n"
                        "* **Target Column Name** - Target column name to keep transformed Geo Spatial Data \n"
                    )
                ]
            )
        ) \
            .addElement(
            StepContainer()
                .addElement(
                Step()
                    .addElement(
                    OrderedList("Add Fields")
                        .bindProperty("addFields")
                        .setEmptyContainerText("Add a Point")
                        .addElement(
                        ColumnsLayout(("1rem"), alignY=("end"))
                            .addColumn(
                            ColumnsLayout("1rem")
                                .addColumn(
                                SchemaColumnsDropdown("Longitude Column Name")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("record.AddMatchField.longitudeColumnName")
                                , "0.5fr")
                                .addColumn(
                                SchemaColumnsDropdown("Latitude Column Name")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("record.AddMatchField.latitudeColumnName")
                                , "0.5fr")
                                .addColumn(
                                TextBox("Target Column Name").bindPlaceholder("")
                                    .bindProperty("record.AddMatchField.targetColumnName")
                                , "0.5fr")
                        )
                            .addColumn(ListItemDelete("delete"), width="content")
                    )
                )
            )
        ) \
            .addElement(SimpleButtonLayout("Click to Add a Point", self.onButtonClick))

        return Dialog("CreatePoint") \
            .addElement(
            ColumnsLayout(gap=("1rem"), height=("100%"))
                .addColumn(
                Ports(), "content"
            )
                .addColumn(addFields)
        )

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(CreatePoint, self).validate(context, component)

        if len(component.properties.addFields) == 0:
            diagnostics.append(
                Diagnostic("component.properties.addFields", "Please add at least one point", SeverityLevelEnum.Error))

        if "fields" not in self._input_schema(component):
            diagnostics.append(
                Diagnostic("component.properties.addFields", "Connect an input to choose the longitude and latitude columns.", SeverityLevelEnum.Error))
            return diagnostics

        numeric_types = {"int", "integer", "float", "double", "long", "decimal", "bigint", "smallint", "tinyint", "short", "byte"}
        type_lookup = {field["name"]: field["dataType"]["type"].lower().split("(")[0].strip() for field in self._input_fields(component)}

        input_names = {name.lower() for name in type_lookup}
        used_targets = {}

        for row, field in enumerate(component.properties.addFields, start=1):
            for label, column in (("longitude", field.longitudeColumnName), ("latitude", field.latitudeColumnName)):
                if column == "":
                    message = f"Row {row}: Please select the {label} column name"
                elif column not in type_lookup:
                    message = f"Row {row}: {label} column '{column}' is not in the input. Choose another column."
                elif type_lookup[column] not in numeric_types:
                    message = f"Row {row}: {label} column '{column}' is {type_lookup[column]}; choose a numeric column."
                else:
                    continue
                diagnostics.append(Diagnostic("component.properties.addFields", message, SeverityLevelEnum.Error))
            target = field.targetColumnName
            key = target.lower()
            if target.strip() == "":
                message = f"Row {row}: Please provide a target column name"
            elif target != target.strip():
                message = f"Row {row}: target column name '{target}' starts or ends with a space. Remove the spaces."
            elif key in input_names:
                message = f"Row {row}: target column name '{target}' already exists in the input. Choose a new name."
            elif key in used_targets:
                message = f"Row {row}: target column name '{target}' is already used by row {used_targets[key]}. Choose a new name."
            else:
                message = None
            used_targets.setdefault(key, row)
            if message:
                diagnostics.append(Diagnostic("component.properties.addFields", message, SeverityLevelEnum.Error))

        return diagnostics

    def _with_input_schema(self, component: Component, context: SqlContext) -> Component:
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in self._input_fields(component)]
        relation_name = self.get_relation_names(component, context)
        return replace(component, properties=replace(component.properties, relation_name=relation_name, schema=json.dumps(fields_array)))

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        return self._with_input_schema(newState, context)

    def apply(self, props: CreatePointProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        # Get the Single Table Name
        table_name: str = ",".join(str(rel) for rel in props.relation_name)

        # Group fields
        grouped_fields = []
        for field in props.addFields:
            grouped_fields.append([field.longitudeColumnName,field.latitudeColumnName,field.targetColumnName])

        # Macro: CreatePoint(relation, matchFields, schema) — matchFields is a list of triples
        match_fields_json = json.dumps(grouped_fields)
        arguments = ["'" + table_name + "'", match_fields_json, props.schema or "[]"]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        # Macro: CreatePoint(relation, matchFields)
        raw_rel = parametersMap.get("relation") or parametersMap.get("relation_name")
        if raw_rel is None or str(raw_rel).strip() == "":
            relation_name = []
        else:
            s = str(raw_rel).strip()
            try:
                relation_name = json.loads(s.replace("'", '"'))
                if not isinstance(relation_name, list):
                    relation_name = [str(relation_name)]
            except json.JSONDecodeError:
                relation_name = [p for p in s.split(",") if p.strip()] or [s]

        raw_mf = parametersMap.get("matchFields") or parametersMap.get("addFields") or "[]"
        parsed_mf = json.loads(str(raw_mf).replace("'", '"'))
        if not isinstance(parsed_mf, list):
            parsed_mf = []

        add_fields = []
        for row in parsed_mf:
            if isinstance(row, list) and len(row) >= 3:
                add_fields.append(
                    CreatePoint.AddMatchField(
                        longitudeColumnName=row[0] or "",
                        latitudeColumnName=row[1] or "",
                        targetColumnName=row[2] or "",
                    )
                )
            elif isinstance(row, dict):
                add_fields.append(
                    CreatePoint.AddMatchField(
                        longitudeColumnName=row.get("longitudeColumnName") or "",
                        latitudeColumnName=row.get("latitudeColumnName") or "",
                        targetColumnName=row.get("targetColumnName") or "",
                    )
                )

        return CreatePoint.CreatePointProperties(
            relation_name=relation_name,
            addFields=add_fields,
            schema=parametersMap.get("schema") or "",
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        table_name = ",".join(str(rel) for rel in properties.relation_name)
        match_fields = [
            [f.longitudeColumnName, f.latitudeColumnName, f.targetColumnName]
            for f in properties.addFields
        ]
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation", table_name),
                MacroParameter("matchFields", json.dumps(match_fields)),
                MacroParameter("schema", str(properties.schema)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        return self._with_input_schema(component, context)
