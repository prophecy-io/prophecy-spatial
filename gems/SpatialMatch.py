import dataclasses
import json
import os

import re
from dataclasses import dataclass, field
from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


MATCH_TYPE_OPTIONS = (
    ("Source Intersects Target", "intersects"),
    ("Source Contains Target", "contains"),
    ("Source Within Target", "within"),
    ("Source Touches Target", "touches"),
    ("Source Touches or Intersects Target", "touches_or_intersects"),
    ("Source Envelope Intersects Target Envelope", "envelope"),
)
BIGQUERY_UNSUPPORTED_MATCH_TYPES = ("envelope",)


def port_column_names(port):
    raw_schema = json.loads(port.schema) if isinstance(port.schema, str) else (port.schema or {})
    return [str(f["name"]) for f in raw_schema.get("fields", [])]


def match_type_select_box(provider_unsupported=()):
    select_box = SelectBox("Select Match Type")
    for label, value in MATCH_TYPE_OPTIONS:
        if value not in provider_unsupported:
            select_box = select_box.addOption(label, value)
    return select_box.bindProperty("match_type")


class SpatialMatch(MacroSpec):
    name: str = "SpatialMatch"
    projectName: str = "prophecy_spatial"
    category: str = "Spatial"
    minNumOfInputPorts: int = 2
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]

    @dataclass(frozen=True)
    class SpatialMatchProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        schemas: List[List[str]] = field(default_factory=list)   
        source_column:str = ""
        target_column:str = ""
        match_type: str = ""


        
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

    def extract_schemas(self, component: Component):
        """Return list[str] one compact JSON blob per input port."""
        schemas = []
        for inputPort in component.ports.inputs:
            schemas.append(port_column_names(inputPort))
        return schemas


    def dialog(self) -> Dialog:
        dialog = Dialog("SpatialMatch") \
            .addElement(
                ColumnsLayout(gap="1rem", height="auto")
                    .addColumn(Ports(), "content")
                    .addColumn(
                    StackLayout(height="100%")
                        .addElement(
                            Condition()
                            .ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("databricks"))
                            .then(
                                AlertBox(
                                    variant="warning",
                                    _children=[
                                        Markdown(
                                            "**This Gem uses Databricks Spatial SQL features currently in Private Preview.**\n\n"
                                            "To enable these capabilities, please contact your Databricks representative. For more information, see the [Databricks Preview Feature Documentation](https://docs.databricks.com/en/admin/workspace-settings/manage-previews.html)."
                                        )
                                    ]
                                )       
                            )
                        )
                        .addElement(
                        StepContainer()
                            .addElement(
                            Step()
                                .addElement(
                                    StackLayout(height="100%")
                                    .addElement(
                                        TitleElement("Spatial Object Fields")
                                    )
                                    .addElement(
                                    ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SchemaColumnsDropdown("Source (smaller geometry - e.g. points or lines)")
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("source_column")
                                    )
                                        .addColumn(
                                            SchemaColumnsDropdown("Target (larger shapes - e.g. polygons)")
                                        .bindSchema("component.ports.inputs[1].schema")
                                        .bindProperty("target_column")
                                    )
                                )
                            )
                        )
                    )
                    .addElement(
                        StackLayout(height="100%")
                            .addElement(
                                StepContainer()
                                .addElement(
                                    Step()
                                    .addElement(
                                        StackLayout(height="auto")
                                        .addElement(
                                            Condition()
                                            .ifEqual(PropExpr("$.sql.metainfo.providerType"), StringExpr("bigquery"))
                                            .then(match_type_select_box(BIGQUERY_UNSUPPORTED_MATCH_TYPES))
                                            .otherwise(match_type_select_box())
                                        )
                                    )
                                )
                            )
                        )
                        .addElement(
                            TitleElement("Match Types")
                        )
                        .addElement(
                            AlertBox(
                                variant="info",
                                _children=[
                                    Markdown(
                                        "![alt text](https://docs.prophecy.ai/data-analysis/gems/spatial/img/match-types.jpg)"
                                    )
                                ]
                            )
                        )
                        .addElement(
                            AlertBox(
                                variant="success",
                                _children=[
                                    Markdown(
                                        "This gem requires that the Source column and Destination column contain geometric values in Well-Known Text (WKT) format. To convert longitude and latitude coordinates into WKT format, use the [CreatePoint gem](https://docs.prophecy.io/analysts/create-point/) for points and the [PolyBuild gem](https://docs.prophecy.io/analysts/polybuild/) for polygons and lines.\n\n"
                                        "Example: If your table has columns like `source_longitude`, `source_latitude`, `target_longitude`, and `target_latitude`, first use the CreatePoint Gem to generate `source_geopoint` and `target_geopoint` columns in WKT format."
                                    )
                                ]
                            )
                        )

                    )
            )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(SpatialMatch, self).validate(context, component)
        relation_names = self.get_relation_names(component, context)
        inputs = component.ports.inputs
        sides = (
            ("source", 0, "Connect the source input to choose the source column."),
            ("target", 1, "Connect the target input to choose the target column."),
        )
        for side, index, connect_message in sides:
            path = f"component.properties.{side}_column"
            column = getattr(component.properties, f"{side}_column")
            field_names = port_column_names(inputs[index]) if index < len(inputs) else []
            connected = index < len(relation_names) and relation_names[index] != ""
            if not connected or len(field_names) == 0:
                diagnostics.append(Diagnostic(path, connect_message, SeverityLevelEnum.Error))
            elif len(column) == 0:
                diagnostics.append(Diagnostic(path, f"Please select a {side} column", SeverityLevelEnum.Error))
            elif column not in field_names:
                diagnostics.append(
                    Diagnostic(path, f"{side.capitalize()} column '{column}' is not in the {side} input. Choose another column.",
                               SeverityLevelEnum.Error))

        source_names = port_column_names(inputs[0]) if len(inputs) > 0 else []
        target_names = port_column_names(inputs[1]) if len(inputs) > 1 else []
        renamed_targets = {f"target_{name}".lower() for name in target_names}
        clashes = [name for name in source_names if name.lower() in renamed_targets]
        if clashes and len(relation_names) > 1 and all(relation_names[:2]):
            clash_list = ", ".join(f"'{name}'" for name in clashes)
            diagnostics.append(
                Diagnostic(
                    "component.properties.target_column",
                    f"Target columns are renamed to target_<name>, so these output columns would appear twice: "
                    f"{clash_list}. Rename them in the source input before this gem.",
                    SeverityLevelEnum.Error,
                )
            )

        match_type = component.properties.match_type
        if len(match_type) == 0:
            diagnostics.append(
                Diagnostic("component.properties.match_type", "Please select a match type", SeverityLevelEnum.Error)
            )
        elif match_type not in [value for _, value in MATCH_TYPE_OPTIONS]:
            diagnostics.append(
                Diagnostic("component.properties.match_type", "Choose a match type from the list.", SeverityLevelEnum.Error)
            )

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        relation_name = self.get_relation_names(newState, context)

        newProperties = dataclasses.replace(
            newState.properties,
            relation_name=relation_name,
            schemas=self.extract_schemas(newState)
        )
        return newState.bindProperties(newProperties)

    def apply(self, props: SpatialMatchProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"
        arguments = [
            str(props.relation_name),
            str(props.schemas),
            "'" + props.source_column + "'",
            "'" + props.target_column + "'",
            "'" + props.match_type + "'"
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        return SpatialMatch.SpatialMatchProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            schemas=json.loads(parametersMap.get("schemas").replace("'", '"')),
            match_type=parametersMap.get('match_type').lstrip("'").rstrip("'"),
            source_column=parametersMap.get('source_column').lstrip("'").rstrip("'"),
            target_column=parametersMap.get('target_column').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        schemas_json = json.dumps(properties.schemas)
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schemas", schemas_json),
                MacroParameter("match_type", str(properties.match_type)),
                MacroParameter("source_column", str(properties.source_column)),
                MacroParameter("target_column", str(properties.target_column)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        # Handle changes in the component's state and return the new state
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name,
            schemas=self.extract_schemas(component),
        )
        return component.bindProperties(newProperties)
