import ast
import re
from dataclasses import dataclass, field
import dataclasses
import json

from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


def _encode(value) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _decode(text, default=""):
    text = (text or "").strip()
    if not text:
        return default
    if text[0] in "'\"" and text[-1] == text[0] and len(text) > 1:
        return ast.literal_eval(text)
    return text


def _decode_list(text):
    text = text or "[]"
    try:
        return json.loads(text)
    except ValueError:
        return ast.literal_eval(text)


def _number(value) -> str:
    return str(int(value)) if float(value) == int(value) else str(value)


class FindNearest(MacroSpec):
    name: str = "FindNearest"
    projectName: str = "prophecy_spatial"
    category: str = "Spatial"
    minNumOfInputPorts: int = 2
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]

    @dataclass(frozen=True)
    class FindNearestProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        source_schema: str = ''
        target_schema: str = ''
        sourceColumnName: str = ""
        destinationColumnName: str = ""
        sourceType: str = "point"
        targetType: str = "point"
        nearestPoints: int = 1
        maxDistance: float = 20
        units: str = "kms"
        ignoreZeroDistance: bool = False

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
        horizontalDivider = HorizontalDivider()
        renameMethod = SelectBox("") \
            .addOption("Edit prefix/suffix", "editPrefixSuffix") \
            .addOption("Advanced rename", "advancedRename") \
            .bindProperty("renameMethod")

        dialog = Dialog("FindNearest") \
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
                                TitleElement("Spatial Object Fields")
                            )
                                .addElement(
                                ColumnsLayout(gap="1rem", height="100%")
                                    .addColumn(
                                    SelectBox("Source Centroid Type").addOption("Point", "point").bindProperty("sourceType")
                                )
                                    .addColumn(
                                    SchemaColumnsDropdown("Source Centroid Column")
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("sourceColumnName")
                                )
                                    .addColumn(
                                    SelectBox("Target Centroid Type").addOption("Point", "point").bindProperty("targetType")
                                )
                                    .addColumn(
                                    SchemaColumnsDropdown("Target Centroid Column")
                                        .bindSchema("component.ports.inputs[1].schema")
                                        .bindProperty("destinationColumnName")
                                )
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
                                .addElement(TitleElement("Select Output Options"))
                                .addElement(
                                    ColumnsLayout(gap="1rem", height="100%")
                                    .addColumn(
                                        NumberBox("How many nearest points to find?",
                                                placeholder="1",
                                                minValueVar=1
                                                )
                                        .bindProperty("nearestPoints")
                                    )
                                    .addColumn()
                                    .addColumn()
                                    .addColumn()
                                    .addColumn()
                                )
                                .addElement(NativeText("Maximum Distance"))
                                .addElement(
                                    ColumnsLayout(gap="1rem", height="100%")
                                    .addColumn(
                                                NumberBox("",
                                                        placeholder="20",
                                                        minValueVar=0
                                                        )
                                                .bindProperty("maxDistance")
                                    )
                                    .addColumn(
                                                SelectBox("").addOption("Kilometers", "kms").addOption("Miles","mls").addOption("Feet", "feet").addOption("Meters", "mtr").bindProperty("units")
                                    )
                                    .addColumn()
                                    .addColumn()
                                    .addColumn()
                            )
                            .addElement(Checkbox("Ignore 0 Distance Matches").bindProperty("ignoreZeroDistance"))
                        )
                    )
                )
                    .addElement(
                    AlertBox(
                        variant="success",
                        _children=[
                            Markdown(
                                "This gem requires that the Source Column and Destination Column contain geometric values in Well-Known Text (WKT) format. To convert longitude and latitude coordinates into WKT format, use the [CreatePoint gem](https://docs.prophecy.io/analysts/create-point/).\n\n"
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
        diagnostics = super(FindNearest, self).validate(context, component)

        if len(component.properties.sourceColumnName) == 0:
            diagnostics.append(
                Diagnostic("component.properties.sourceColumnName", f"Please select a source column",
                           SeverityLevelEnum.Error)
            )

        if len(component.properties.destinationColumnName) == 0:
            diagnostics.append(
                Diagnostic("component.properties.destinationColumnName", f"Please select a destination column",
                           SeverityLevelEnum.Error)
            )

        source_schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        target_schema = (json.loads(component.ports.inputs[1].schema) if isinstance(component.ports.inputs[1].schema, str) else (component.ports.inputs[1].schema or {}))
        source_field_names = [field["name"] for field in source_schema["fields"]]
        target_field_names = [field["name"] for field in target_schema["fields"]]

        if len(component.properties.sourceColumnName) > 0:
            if component.properties.sourceColumnName not in source_field_names:
                diagnostics.append(
                    Diagnostic("component.properties.sourceColumnName",
                               f"Selected column {component.properties.sourceColumnName} is not present in input schema.",
                               SeverityLevelEnum.Error))

        if len(component.properties.destinationColumnName) > 0:
            if component.properties.destinationColumnName not in target_field_names:
                diagnostics.append(
                    Diagnostic("component.properties.destinationColumnName",
                               f"Selected column {component.properties.destinationColumnName} is not present in input schema.",
                               SeverityLevelEnum.Error))

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        source_schema = (json.loads(newState.ports.inputs[0].schema) if isinstance(newState.ports.inputs[0].schema, str) else (newState.ports.inputs[0].schema or {}))
        target_schema = (json.loads(newState.ports.inputs[1].schema) if isinstance(newState.ports.inputs[1].schema, str) else (newState.ports.inputs[1].schema or {}))

        source_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in source_schema["fields"]]
        target_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in target_schema["fields"]]

        relation_name = self.get_relation_names(newState, context)

        newProperties = dataclasses.replace(
            newState.properties,
            source_schema=json.dumps(source_fields_array),
            target_schema=json.dumps(target_fields_array),
            relation_name=relation_name
        )
        return newState.bindProperties(newProperties)

    def apply(self, props: FindNearestProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"
        arguments = [
            "[" + ", ".join(_encode(name) for name in props.relation_name) + "]",
            props.source_schema,
            props.target_schema,
            _encode(props.sourceColumnName),
            _encode(props.destinationColumnName),
            _encode(props.sourceType),
            _encode(props.targetType),
            str(props.nearestPoints),
            _number(props.maxDistance),
            _encode(props.units),
            str(props.ignoreZeroDistance).lower()
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        defaults = FindNearest.FindNearestProperties()
        return FindNearest.FindNearestProperties(
            relation_name=_decode_list(parametersMap.get('relation_name')),
            source_schema=parametersMap.get('source_schema') or defaults.source_schema,
            target_schema=parametersMap.get('target_schema') or defaults.target_schema,
            sourceColumnName=_decode(parametersMap.get('sourceColumnName'), defaults.sourceColumnName),
            destinationColumnName=_decode(parametersMap.get('destinationColumnName'), defaults.destinationColumnName),
            sourceType=_decode(parametersMap.get('sourceType'), defaults.sourceType),
            targetType=_decode(parametersMap.get('targetType'), defaults.targetType),
            nearestPoints=int(_decode(parametersMap.get("nearestPoints"), defaults.nearestPoints)),
            maxDistance=float(_decode(parametersMap.get("maxDistance"), defaults.maxDistance)),
            units=_decode(parametersMap.get('units'), defaults.units),
            ignoreZeroDistance=_decode(parametersMap.get("ignoreZeroDistance"), "false").lower() == "true",
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("source_schema", str(properties.source_schema)),
                MacroParameter("target_schema", str(properties.target_schema)),
                MacroParameter("sourceColumnName", str(properties.sourceColumnName)),
                MacroParameter("destinationColumnName", str(properties.destinationColumnName)),
                MacroParameter("sourceType", str(properties.sourceType)),
                MacroParameter("targetType", str(properties.targetType)),
                MacroParameter("nearestPoints", str(properties.nearestPoints)),
                MacroParameter("maxDistance", _number(properties.maxDistance)),
                MacroParameter("units", str(properties.units)),
                MacroParameter("ignoreZeroDistance", str(properties.ignoreZeroDistance).lower()),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        # Handle changes in the component's state and return the new state
        source_schema = (json.loads(component.ports.inputs[0].schema) if isinstance(component.ports.inputs[0].schema, str) else (component.ports.inputs[0].schema or {}))
        target_schema = (json.loads(component.ports.inputs[1].schema) if isinstance(component.ports.inputs[1].schema, str) else (component.ports.inputs[1].schema or {}))

        source_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in source_schema["fields"]]
        target_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in target_schema["fields"]]

        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            source_schema=json.dumps(source_fields_array),
            target_schema=json.dumps(target_fields_array),
            relation_name=relation_name
        )
        return component.bindProperties(newProperties)
