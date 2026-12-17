import dataclasses
import json
import re
from dataclasses import dataclass, field

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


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
                                "- **Grid Distance**: Defines the number of hexagon steps away from the center to generate surrounding hexagons"
                                "\n"
                                "- **Decay Function**: Determines how heat fades with distance: constant applies equal weight to all neighbors, linear reduces weight linearly with distance, and exponential halves the weight with each step away"
                            )
                        ]
                    )
                )
            )
        )
        return dialog

    @staticmethod
    def _is_whole_number(value) -> bool:
        return isinstance(value, (int, float)) and not isinstance(value, bool) and value == int(value)

    @staticmethod
    def _input_fields(component: Component):
        if not component.ports.inputs:
            return None
        schema = component.ports.inputs[0].schema
        if isinstance(schema, str):
            schema = json.loads(schema)
        if not schema or "fields" not in schema:
            return None
        return schema["fields"]

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(HeatMap, self).validate(context, component)

        properties = component.properties
        longitude = properties.longitudeColumnName or ''
        latitude = properties.latitudeColumnName or ''
        heat = properties.heatColumnName or ''

        if longitude.strip() == '':
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName", "Please select the longitude column",
                           SeverityLevelEnum.Error))

        if latitude.strip() == '':
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName", "Please select the latitude column",
                           SeverityLevelEnum.Error))

        if not self._is_whole_number(properties.resolution) or not 0 <= properties.resolution <= 15:
            diagnostics.append(
                Diagnostic("component.properties.resolution", "Resolution must be a whole number from 0 to 15.",
                           SeverityLevelEnum.Error))

        if not self._is_whole_number(properties.gridDistance) or properties.gridDistance < 0:
            diagnostics.append(
                Diagnostic("component.properties.gridDistance", "Grid distance must be a whole number, 0 or more.",
                           SeverityLevelEnum.Error))

        fields = self._input_fields(component)
        relation_names = properties.relation_name or []
        if fields is None or not relation_names or any(not (name or '').strip() for name in relation_names):
            diagnostics.append(
                Diagnostic("component.ports.inputs", "Please connect an input to this gem.",
                           SeverityLevelEnum.Error))
            return diagnostics

        field_names = [field["name"] for field in fields]
        if longitude.strip() != '' and longitude not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName",
                           f"Selected longitude column {longitude} is not present in input schema.",
                           SeverityLevelEnum.Error)
            )

        if latitude.strip() != '' and latitude not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName",
                           f"Selected latitude column {latitude} is not present in input schema.",
                           SeverityLevelEnum.Error)
            )

        if heat.strip() != '':
            if heat not in field_names:
                diagnostics.append(
                    Diagnostic("component.properties.heatColumnName",
                               f"Selected heat column {heat} is not present in input schema.",
                               SeverityLevelEnum.Error)
                )
            else:
                dtype = next(field for field in fields if field["name"] == heat)["dataType"]["type"].lower()
                numeric_types = {
                    "tinyint", "smallint", "int", "integer", "bigint", "long", "short", "byte",
                    "float", "real", "double", "decimal", "numeric"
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
            "'" + props.longitudeColumnName + "'",
            "'" + props.latitudeColumnName + "'",
            str(props.resolution),
            str(props.gridDistance),
            "'" + props.heatColumnName + "'",
            "'" + props.decayType + "'"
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
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            longitudeColumnName=parametersMap.get('longitudeColumnName').lstrip("'").rstrip("'"),
            latitudeColumnName=parametersMap.get('latitudeColumnName').lstrip("'").rstrip("'"),
            heatColumnName=parametersMap.get('heatColumnName').lstrip("'").rstrip("'"),
            decayType=parametersMap.get('decayType').lstrip("'").rstrip("'"),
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
