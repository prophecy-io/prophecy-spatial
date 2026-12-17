import ast
import dataclasses
import re
from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *
import json

class MatchField(ABC):
    pass


def parse_literal(text, default):
    text = str(text).strip()
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    try:
        return ast.literal_eval(text)
    except (ValueError, SyntaxError):
        return default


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

    def onButtonClick(self, state: Component[CreatePointProperties]):
        _addFields = state.properties.addFields
        _addFields.append(self.AddMatchField())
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

        # Check 2: If fields are having only numeric fields
        numeric_types = {"int", "integer", "float", "double", "long", "decimal", "bigint", "smallint", "tinyint"}

        # Step 1: Load and parse the schema
        schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        type_lookup = {field["name"]: field["dataType"]["type"].lower() for field in schema["fields"]}

        # Step 2: Iterate through fields and check if the longitude column is numeric
        for field in component.properties.addFields:
            if field.longitudeColumnName and type_lookup.get(field.longitudeColumnName, "").lower().split("(")[0].strip() not in numeric_types:
                diagnostics.append(
                    Diagnostic("component.properties.addFields", "Please give a longitude field with numeric data type", SeverityLevelEnum.Error))

            if field.latitudeColumnName and type_lookup.get(field.latitudeColumnName, "").lower().split("(")[0].strip() not in numeric_types:
                diagnostics.append(
                    Diagnostic("component.properties.addFields", "Please give a latitude field with numeric data type", SeverityLevelEnum.Error))

        # Check 2: Null checks for fields
        for field in component.properties.addFields:
            if field.longitudeColumnName == "":
                diagnostics.append(
                    Diagnostic("component.properties.addFields", "Please select the longitude column name", SeverityLevelEnum.Error))
            if field.latitudeColumnName == "":
                diagnostics.append(
                    Diagnostic("component.properties.addFields", "Please select the latitude column name", SeverityLevelEnum.Error))
            if field.targetColumnName == "":
                diagnostics.append(
                    Diagnostic("component.properties.addFields", "Please provide a target column name", SeverityLevelEnum.Error))

        # Check 3: If schema is updated but not selected fields
        # Extract all column names from the schema (same parsed structure as above)
        field_names = [field["name"] for field in schema["fields"]]

        # Extract longitude column names from addFields
        match_longitude_field = [field.longitudeColumnName for field in component.properties.addFields if field.longitudeColumnName]
        # Identify missing columns
        missing_match_longitude_columns = [col for col in match_longitude_field if col not in field_names]

        # Append diagnostic if any are missing
        if missing_match_longitude_columns:
            diagnostics.append(
                Diagnostic(
                    "component.properties.addFields",
                    f"Selected matchField columns {missing_match_longitude_columns} is not present in input schema.",
                    SeverityLevelEnum.Error
                )
            )

        # Extract latitude column names from addFields
        match_latitude_field = [field.latitudeColumnName for field in component.properties.addFields if field.latitudeColumnName]
        # Identify missing columns
        missing_match_latitude_columns = [col for col in match_latitude_field if col not in field_names]

        # Append diagnostic if any are missing
        if missing_match_latitude_columns:
            diagnostics.append(
                Diagnostic(
                    "component.properties.addFields",
                    f"Selected matchField columns {missing_match_latitude_columns} is not present in input schema.",
                    SeverityLevelEnum.Error
                )
            )

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        schema = (json.loads(newState.ports.inputs[0].schema) if isinstance(newState.ports.inputs[0].schema, str) else (newState.ports.inputs[0].schema or {}))
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in schema["fields"]]
        relation_name = self.get_relation_names(newState, context)
        return (replace(newState, properties=replace(newState.properties, relation_name=relation_name, schema=json.dumps(fields_array))))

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
        match_fields_json = json.dumps(grouped_fields, ensure_ascii=False)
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
            parsed_rel = parse_literal(s, None)
            if isinstance(parsed_rel, list):
                relation_name = parsed_rel
            elif parsed_rel is not None:
                relation_name = [str(parsed_rel)]
            else:
                relation_name = [p for p in s.split(",") if p.strip()] or [s]

        raw_mf = parametersMap.get("matchFields") or parametersMap.get("addFields") or "[]"
        parsed_mf = parse_literal(raw_mf, [])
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
        table_name = "'" + ",".join(str(rel) for rel in properties.relation_name) + "'"
        match_fields = [
            [f.longitudeColumnName, f.latitudeColumnName, f.targetColumnName]
            for f in properties.addFields
        ]
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation", table_name),
                MacroParameter("matchFields", json.dumps(match_fields, ensure_ascii=False)),
                MacroParameter("schema", str(properties.schema)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in schema["fields"]]
        relation_name = self.get_relation_names(component, context)
        return (replace(component, properties=replace(component.properties, relation_name=relation_name, schema=json.dumps(fields_array))))