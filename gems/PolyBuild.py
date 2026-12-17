import re
from dataclasses import dataclass, field
import dataclasses
import json

from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class PolyBuild(MacroSpec):
    name: str = "PolyBuild"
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
    class PolyBuildProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        buildMethod: str = "SequencePolygon"
        longitudeColumnName: str = ""
        latitudeColumnName: str = ""
        groupColumnName: str = ""
        sequenceColumnName: str = ""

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
        dialog = Dialog("PolyBuild") \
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
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SelectBox("Build Method")
                                            .addOption("Sequence Polygon", "SequencePolygon")
                                            .addOption("Sequence Polyline", "SequencePolyline")
                                            .bindProperty("buildMethod")
                                        )
                                        .addColumn()
                                        .addColumn()
                                        .addColumn()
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
                                    .addElement(
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SchemaColumnsDropdown("Group Field")
                                                .bindSchema("component.ports.inputs[0].schema")
                                                .bindProperty("groupColumnName")
                                        )
                                        .addColumn()
                                        .addColumn()
                                        .addColumn()
                                    )
                                    .addElement(
                                        ColumnsLayout(gap="1rem", height="100%")
                                        .addColumn(
                                            SchemaColumnsDropdown("Sequence Field")
                                                .bindSchema("component.ports.inputs[0].schema")
                                                .bindProperty("sequenceColumnName")
                                        )
                                        .addColumn()
                                        .addColumn()
                                        .addColumn()
                                    )
                        )
                    )

                )
            )
        )
        return dialog

    @staticmethod
    def input_column_names(component: Component):
        if not component.ports.inputs:
            return None
        schema = component.ports.inputs[0].schema
        if isinstance(schema, str):
            try:
                schema = json.loads(schema)
            except ValueError:
                return None
        if not isinstance(schema, dict) or "fields" not in schema:
            return None
        return [field["name"] for field in schema["fields"]]

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(PolyBuild, self).validate(context, component)
        properties = component.properties

        longitude = (properties.longitudeColumnName or "").strip()
        latitude = (properties.latitudeColumnName or "").strip()
        group = (properties.groupColumnName or "").strip()
        sequence = (properties.sequenceColumnName or "").strip()

        if longitude == '':
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName", "Please select the longitude column",
                           SeverityLevelEnum.Error))

        if latitude == '':
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName", "Please select the latitude column",
                           SeverityLevelEnum.Error))

        if sequence == '':
            diagnostics.append(
                Diagnostic("component.properties.sequenceColumnName",
                           "No Sequence Field selected: the points in each group will not be joined in your row order, so shapes may cross themselves. Select a column that numbers the points in order.",
                           SeverityLevelEnum.Warning))

        field_names = self.input_column_names(component)
        if field_names is None:
            return diagnostics

        if longitude != '' and properties.longitudeColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.longitudeColumnName", f"Selected longitude column {properties.longitudeColumnName} is not present in input schema.", SeverityLevelEnum.Error)
            )

        if latitude != '' and properties.latitudeColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.latitudeColumnName", f"Selected latitude column {properties.latitudeColumnName} is not present in input schema.", SeverityLevelEnum.Error)
            )

        if group != '' and properties.groupColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.groupColumnName", f"Selected group column {properties.groupColumnName} is not present in input schema.", SeverityLevelEnum.Error)
            )

        if sequence != '' and properties.sequenceColumnName not in field_names:
            diagnostics.append(
                Diagnostic("component.properties.sequenceColumnName", f"Selected sequence column {properties.sequenceColumnName} is not present in input schema.", SeverityLevelEnum.Error)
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

    def apply(self, props: PolyBuildProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),
            "'" + props.buildMethod + "'",
            "'" + props.longitudeColumnName + "'",
            "'" + props.latitudeColumnName + "'",
            "'" + props.groupColumnName + "'",
            "'" + props.sequenceColumnName + "'"
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        return PolyBuild.PolyBuildProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            buildMethod=parametersMap.get('buildMethod').lstrip("'").rstrip("'"),
            longitudeColumnName=parametersMap.get('longitudeColumnName').lstrip("'").rstrip("'"),
            latitudeColumnName=parametersMap.get('latitudeColumnName').lstrip("'").rstrip("'"),
            groupColumnName=parametersMap.get('groupColumnName').lstrip("'").rstrip("'"),
            sequenceColumnName=parametersMap.get('sequenceColumnName').lstrip("'").rstrip("'"),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("buildMethod", str(properties.buildMethod)),
                MacroParameter("longitudeColumnName", str(properties.longitudeColumnName)),
                MacroParameter("latitudeColumnName", str(properties.latitudeColumnName)),
                MacroParameter("groupColumnName", str(properties.groupColumnName)),
                MacroParameter("sequenceColumnName", str(properties.sequenceColumnName)),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            relation_name=relation_name
        )
        return component.bindProperties(newProperties)
