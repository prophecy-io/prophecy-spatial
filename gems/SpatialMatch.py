import ast
import dataclasses
import json
import os

import re
from dataclasses import dataclass, field
from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


def jinja_string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def read_string_argument(text: str) -> str:
    if len(text) >= 2 and text[0] == text[-1] and text[0] in "'\"":
        return ast.literal_eval(text)
    return text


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
            raw_schema = (json.loads(inputPort.schema) if isinstance(inputPort.schema, str) else (inputPort.schema or {}))
            fields_arr = [str(f["name"]) for f in raw_schema["fields"]]
            schemas.append(fields_arr)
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
                                            SelectBox("Select Match Type")
                                            .addOption("Source Intersects Target", "intersects")
                                            .addOption("Source Contains Target", "contains")
                                            .addOption("Source Within Target", "within")
                                            .addOption("Source Touches Target", "touches")
                                            .addOption("Source Touches or Intersects Target", "touches_or_intersects")
                                            .addOption("Source Envelope Intersects Target Envelope", "envelope")
                                            .bindProperty("match_type")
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
        if len(component.properties.source_column) == 0:
            diagnostics.append(
                Diagnostic("component.properties.source_column", f"Please select a source column",
                           SeverityLevelEnum.Error)
            )

        if len(component.properties.target_column) == 0:
            diagnostics.append(
                Diagnostic("component.properties.target_column", f"Please select a target column",
                           SeverityLevelEnum.Error)
            )

        if len(component.properties.match_type) == 0:
            diagnostics.append(
                Diagnostic("component.properties.match_type", f"Please select a match type",
                           SeverityLevelEnum.Error)
            )

        source_schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        target_schema = (json.loads(component.ports.inputs[1].schema) if isinstance(component.ports.inputs[1].schema, str) else (component.ports.inputs[1].schema or {}))
        source_field_names = [field["name"] for field in source_schema["fields"]]
        target_field_names = [field["name"] for field in target_schema["fields"]]

        if len(component.properties.source_column) > 0:
            if component.properties.source_column not in source_field_names:
                diagnostics.append(
                    Diagnostic("component.properties.source_column",
                               f"Selected column {component.properties.source_column} is not present in input schema.",
                               SeverityLevelEnum.Error))

        if len(component.properties.target_column) > 0:
            if component.properties.target_column not in target_field_names:
                diagnostics.append(
                    Diagnostic("component.properties.target_column",
                               f"Selected column {component.properties.target_column} is not present in input schema.",
                               SeverityLevelEnum.Error))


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
            jinja_string(props.source_column),
            jinja_string(props.target_column),
            jinja_string(props.match_type),
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        defaults = SpatialMatch.SpatialMatchProperties()

        def list_argument(name, default):
            text = parametersMap.get(name)
            return default if text is None else ast.literal_eval(text)

        def string_argument(name, default):
            text = parametersMap.get(name)
            return default if text is None else read_string_argument(text)

        return SpatialMatch.SpatialMatchProperties(
            relation_name=list_argument("relation_name", defaults.relation_name),
            schemas=list_argument("schemas", defaults.schemas),
            match_type=string_argument("match_type", defaults.match_type),
            source_column=string_argument("source_column", defaults.source_column),
            target_column=string_argument("target_column", defaults.target_column),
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
