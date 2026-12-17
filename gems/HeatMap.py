import ast
import dataclasses
import json
import re
from dataclasses import dataclass, field

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


def jinja_string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def string_argument(raw: str) -> str:
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in "'\"":
        return ast.literal_eval(raw)
    return raw


def relation_names_argument(raw) -> list:
    for decode in (ast.literal_eval, json.loads):
        try:
            names = decode(raw or "")
        except (ValueError, SyntaxError):
            continue
        if isinstance(names, str):
            return [names]
        if isinstance(names, list) and all(isinstance(name, str) for name in names):
            return names
        return []
    return []


class HeatMap(MacroSpec):
    name: str = "HeatMap"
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
    class HeatMapProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        longitudeColumnName: str = ""
        latitudeColumnName: str = ""
        heatColumnName: str = ""
        decayType: str = "constant"
        resolution: int = 8
        gridDistance: int = 1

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

    def dialog(self) -> Dialog:
        dialog = Dialog("HeatMap") \
            .addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(Ports(), "content")
            .addColumn(
                StackLayout(height="100%")
                .addElement(
                    StepContainer()
                    .addElement(
                        Step()
                        .addElement(
                            StackLayout(height="100%")
                            .addElement(
                                TitleElement("Choose Geo Points")
                            )
                            .addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                .addColumn(
                                    SchemaColumnsDropdown("Longitude Column Name")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("longitudeColumnName")
                                )
                                .addColumn(
                                    SchemaColumnsDropdown("Latitude Column Name")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("latitudeColumnName")
                                )
                                .addColumn()
                                .addColumn()
                            )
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
                                TitleElement("Advanced Settings")
                            )
                            .addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                .addColumn(
                                    SchemaColumnsDropdown("Heat Column Name")
                                    .bindSchema("component.ports.inputs[0].schema")
                                    .bindProperty("heatColumnName")
                                )
                                .addColumn(
                                    SelectBox("Decay Function")
                                    .addOption("Constant", "constant")
                                    .addOption("Linear", "linear")
                                    .addOption("Exponential", "exp")
                                    .bindProperty("decayType")
                                )
                                .addColumn()
                                .addColumn()
                            )
                            .addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                .addColumn(
                                    NumberBox("Resolution", placeholder="0", minValueVar=0, maxValueVar=15)
                                    .bindProperty("resolution")
                                )
                                .addColumn(
                                    NumberBox("Grid Distance", placeholder="0", minValueVar=0)
                                    .bindProperty("gridDistance")
                                )
                                .addColumn()
                                .addColumn()
                            )
                        )
                    )
                )
                .addElement(
                    AlertBox(
                        variant="success",
                        _children=[
                            Markdown(
                                "**Advanced Settings**"
                                "\n"
                                "- **Resolution**: H3 resolution controls how big each hexagon is — lower resolutions mean bigger hexes (like countries), higher resolutions mean smaller hexes (like street, buildings etc)"
                                "\n"
                                "- **Grid Distance**: Defines the number of hexagon steps away from the center to generate surronding hexagons"
                                "\n"
                                "- **Decay Function**: Determines how heat fades with distance: constant applies equal weight to all neighbors, linear reduces weight linearly with distance, and exponential halves the weight with each step away"
                            )
                        ]
                    )
                )
            )
        )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(HeatMap, self).validate(context, component)

        if component.properties.longitudeColumnName is None or component.properties.longitudeColumnName == '':
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName", "Please select the longitude column",
                           SeverityLevelEnum.Error))

        if component.properties.latitudeColumnName is None or component.properties.latitudeColumnName == '':
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName", "Please select the latitude column",
                           SeverityLevelEnum.Error))

        schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        field_names = [field["name"] for field in schema["fields"]]
        if component.properties.longitudeColumnName != '' and component.properties.longitudeColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName",
                           f"Selected longitude column {component.properties.longitudeColumnName} is not present in input schema.",
                           SeverityLevelEnum.Error)
            )

        if component.properties.latitudeColumnName != '' and component.properties.latitudeColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName",
                           f"Selected latitude column {component.properties.latitudeColumnName} is not present in input schema.",
                           SeverityLevelEnum.Error)
            )

        if component.properties.heatColumnName != '' and component.properties.heatColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.heatColumnName",
                           f"Selected latitude column {component.properties.heatColumnName} is not present in input schema.",
                           SeverityLevelEnum.Error)
            )

        # ── Numeric‐type check for heatColumnName ────────────────────────────
        if component.properties.heatColumnName != '':
            fields_dict = {field["name"]: field["dataType"]["type"] for field in schema["fields"]}
            dtype = fields_dict.get(component.properties.heatColumnName).lower()
            numeric_types = {
                "tinyint", "smallint", "int", "integer",
                "bigint", "float", "double", "decimal", "numeric"
            }

            if dtype not in numeric_types:
                diagnostics.append(
                    Diagnostic(
                        "component.properties.heatColumnName",
                        f"Selected heat column is of type '{dtype}', which is not numeric.",
                        SeverityLevelEnum.Error
                    )
                )

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        relation_name = self.get_relation_names(newState, context)

        newProperties = dataclasses.replace(
            newState.properties,
            relation_name=relation_name
        )
        return newState.bindProperties(newProperties)

    def apply(self, props: HeatMapProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),
            jinja_string(props.longitudeColumnName),
            jinja_string(props.latitudeColumnName),
            str(props.resolution),
            str(props.gridDistance),
            jinja_string(props.heatColumnName),
            jinja_string(props.decayType)
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        return HeatMap.HeatMapProperties(
            relation_name=relation_names_argument(parametersMap.get('relation_name')),
            longitudeColumnName=string_argument(parametersMap.get('longitudeColumnName')),
            latitudeColumnName=string_argument(parametersMap.get('latitudeColumnName')),
            heatColumnName=string_argument(parametersMap.get('heatColumnName') or ""),
            decayType=string_argument(parametersMap.get('decayType') or "constant"),
            resolution=int(parametersMap.get("resolution")),
            gridDistance=int(parametersMap.get("gridDistance")),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("longitudeColumnName", str(properties.longitudeColumnName)),
                MacroParameter("latitudeColumnName", str(properties.latitudeColumnName)),
                MacroParameter("resolution", str(properties.resolution)),
                MacroParameter("gridDistance", str(properties.gridDistance)),
                MacroParameter("heatColumnName", str(properties.heatColumnName)),
                MacroParameter("decayType", str(properties.decayType)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name
        )
        return component.bindProperties(newProperties)
