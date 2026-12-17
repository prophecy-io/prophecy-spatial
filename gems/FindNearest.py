import re
from dataclasses import dataclass, field
import dataclasses
import json

from collections import defaultdict
from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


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
        maxDistance: int = 20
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
                                .addElement(NativeText("Maximum Distance (0 = no limit)"))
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

    @staticmethod
    def get_schema_fields(port) -> list:
        schema = port.schema if port is not None else None
        if isinstance(schema, str):
            try:
                schema = json.loads(schema)
            except ValueError:
                return []
        if not isinstance(schema, dict):
            return []
        return schema.get("fields") or []

    @staticmethod
    def output_name_clashes(own_names, other_names, prefix):
        shared = {name.lower() for name in own_names} & {name.lower() for name in other_names}
        output_names = [f"{prefix}_{name}" if name.lower() in shared else name for name in own_names]
        seen = set()
        clashes = []
        for name in output_names:
            if name.lower() in seen and name not in clashes:
                clashes.append(name)
            seen.add(name.lower())
        return clashes

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        diagnostics = super(FindNearest, self).validate(context, component)
        props = component.properties
        inputs = component.ports.inputs

        if len(props.sourceColumnName) == 0:
            diagnostics.append(
                Diagnostic("component.properties.sourceColumnName", "Choose a source centroid column.",
                           SeverityLevelEnum.Error)
            )
        if len(props.destinationColumnName) == 0:
            diagnostics.append(
                Diagnostic("component.properties.destinationColumnName", "Choose a target centroid column.",
                           SeverityLevelEnum.Error)
            )

        source_fields = self.get_schema_fields(inputs[0]) if len(inputs) > 0 else []
        target_fields = self.get_schema_fields(inputs[1]) if len(inputs) > 1 else []
        if not source_fields or not target_fields:
            diagnostics.append(
                Diagnostic("component.ports.inputs", "Connect both the source and the target input.",
                           SeverityLevelEnum.Error)
            )
        else:
            source_names = [field["name"] for field in source_fields]
            target_names = [field["name"] for field in target_fields]

            if props.sourceColumnName and props.sourceColumnName.lower() not in {n.lower() for n in source_names}:
                diagnostics.append(
                    Diagnostic("component.properties.sourceColumnName",
                               f"Source centroid column '{props.sourceColumnName}' is not in the source input.",
                               SeverityLevelEnum.Error))
            if props.destinationColumnName and props.destinationColumnName.lower() not in {n.lower() for n in target_names}:
                diagnostics.append(
                    Diagnostic("component.properties.destinationColumnName",
                               f"Target centroid column '{props.destinationColumnName}' is not in the target input.",
                               SeverityLevelEnum.Error))

            for side, own, other in (("source", source_names, target_names), ("target", target_names, source_names)):
                for name in self.output_name_clashes(own, other, side):
                    diagnostics.append(
                        Diagnostic("component.ports.inputs",
                                   f"The output would contain the column '{name}' twice. "
                                   f"Rename the column in the {side} input.",
                                   SeverityLevelEnum.Error))

        if any(not name for name in self.get_relation_names(component, context)):
            diagnostics.append(
                Diagnostic("component.ports.inputs",
                           "Each input needs a name. Give the upstream gem a label.",
                           SeverityLevelEnum.Error))

        if props.nearestPoints < 1:
            diagnostics.append(
                Diagnostic("component.properties.nearestPoints",
                           "Number of nearest points is below 1, so the result will be empty.",
                           SeverityLevelEnum.Warning))
        if props.maxDistance < 0:
            diagnostics.append(
                Diagnostic("component.properties.maxDistance",
                           "Maximum distance is negative, so the result will be empty.",
                           SeverityLevelEnum.Warning))
        if props.units not in ("kms", "mls", "feet", "mtr"):
            diagnostics.append(
                Diagnostic("component.properties.units",
                           f"Unknown distance unit '{props.units}'. Choose kilometers, miles, feet or meters.",
                           SeverityLevelEnum.Warning))

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        inputs = newState.ports.inputs
        source_fields = self.get_schema_fields(inputs[0]) if len(inputs) > 0 else []
        target_fields = self.get_schema_fields(inputs[1]) if len(inputs) > 1 else []

        source_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in source_fields]
        target_fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in target_fields]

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
            str(props.relation_name),
            props.source_schema,
            props.target_schema,
            "'" + props.sourceColumnName + "'",
            "'" + props.destinationColumnName + "'",
            "'" + str(props.sourceType) + "'",
            "'" + str(props.targetType) + "'",
            str(props.nearestPoints),
            str(props.maxDistance),
            "'" + str(props.units) + "'",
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
        return FindNearest.FindNearestProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            source_schema=parametersMap.get('source_schema').lstrip("'").rstrip("'"),
            target_schema=parametersMap.get('target_schema').lstrip("'").rstrip("'"),
            sourceColumnName=parametersMap.get('sourceColumnName').lstrip("'").rstrip("'"),
            destinationColumnName=parametersMap.get('destinationColumnName').lstrip("'").rstrip("'"),
            sourceType=parametersMap.get('sourceType').lstrip("'").rstrip("'"),
            targetType=parametersMap.get('targetType').lstrip("'").rstrip("'"),
            nearestPoints=int(parametersMap.get("nearestPoints")),
            maxDistance=int(parametersMap.get("maxDistance")),
            units=parametersMap.get('units').lstrip("'").rstrip("'"),
            ignoreZeroDistance=parametersMap.get("ignoreZeroDistance").lower() == "true",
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
                MacroParameter("maxDistance", str(properties.maxDistance)),
                MacroParameter("units", str(properties.units)),
                MacroParameter("ignoreZeroDistance", str(properties.ignoreZeroDistance).lower()),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        return self.onChange(context, component, component)
