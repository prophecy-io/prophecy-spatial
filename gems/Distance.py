import ast
import re
from dataclasses import dataclass, field
import dataclasses
import json

from prophecy.cb.sql.Component import *
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *


class Distance(MacroSpec):
    name: str = "Distance"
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
    class DistanceProperties(MacroProperties):
        # properties for the component with default values
        schema: str = ''
        sourceColumnNames: str = ""
        destinationColumnNames: str = ""
        sourceType: str = "point"
        destinationType: str = "point"
        outputDistance: bool = False
        units: str = "kms"
        outputCardDirection: bool = False
        outputDirectionDegrees: bool = False
        relation_name: List[str] = field(default_factory=list)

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

    def _input_fields(self, component: Component) -> list:
        if not component.ports.inputs:
            return []
        schema = component.ports.inputs[0].schema
        if isinstance(schema, str):
            schema = json.loads(schema) if schema else {}
        return (schema or {}).get("fields") or []

    def dialog(self) -> Dialog:
        dialog = Dialog("Distance") \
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
                                    SelectBox("Source Type").addOption("Point", "point").bindProperty("sourceType")
                                )
                                    .addColumn(
                                    SchemaColumnsDropdown("Source Column")
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("sourceColumnNames")
                                )
                                    .addColumn(
                                    SelectBox("Destination Type").addOption("Point", "point").bindProperty(
                                        "destinationType")
                                )
                                    .addColumn(
                                    SchemaColumnsDropdown("Destination Column")
                                        .bindSchema("component.ports.inputs[0].schema")
                                        .bindProperty("destinationColumnNames")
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
                                .addElement(Checkbox("Output Distance").bindProperty("outputDistance"))
                                .addElement(
                                Condition()
                                    .ifEqual(
                                    PropExpr("component.properties.outputDistance"),
                                    BooleanExpr(True),
                                )
                                    .then(
                                    StackLayout(gap=("1rem"), width="20%")
                                        .addElement(
                                        SelectBox("Units").addOption("Kilometers", "kms").addOption("Miles",
                                                                                                    "mls").addOption(
                                            "Feet", "feet").addOption("Meters", "mtr").bindProperty("units")
                                    )
                                )
                            )
                                .addElement(Checkbox("Output Cardinal Direction").bindProperty("outputCardDirection"))
                                .addElement(Checkbox("Output Direction in Degrees").bindProperty("outputDirectionDegrees"))
                        )
                    )
                )
                    .addElement(
                    AlertBox(
                        variant="success",
                        _children=[
                            Markdown(
                                "This gem requires that the Source Column and Destination Column contain geometric values in Well-Known Text (WKT) format. To convert longitude and latitude coordinates into WKT format, use the [CreatePoint gem](https://docs.prophecy.io/analysts/create-point/).\n\n"
                                "Example: If your table has columns like `source_longitude`, `source_latitude`, `target_longitude`, and `target_latitude`, first use the CreatePoint Gem to generate `source_geopoint` and `target_geopoint` columns in WKT format. Then, you can use the Distance gem to calculate the distance between the source and target points."
                            )
                        ]
                    )
                )
            )
        )
        return dialog

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super(Distance, self).validate(context, component)

        field_names = [field["name"].lower() for field in self._input_fields(component)]

        if not field_names:
            diagnostics.append(
                Diagnostic("component.properties.sourceColumnNames",
                           "Connect an input to choose the source and destination columns.",
                           SeverityLevelEnum.Error)
            )

        selected_columns = [
            ("source", "sourceColumnNames", component.properties.sourceColumnNames),
            ("destination", "destinationColumnNames", component.properties.destinationColumnNames),
        ]
        for label, property_name, value in (selected_columns if field_names else []):
            column = value.strip()
            path = f"component.properties.{property_name}"
            if column == "":
                diagnostics.append(
                    Diagnostic(path, f"Please select a {label} column.", SeverityLevelEnum.Error))
            elif column.lower() not in field_names:
                diagnostics.append(
                    Diagnostic(path,
                               f"{label.capitalize()} column '{column}' is not in the input. Choose another column.",
                               SeverityLevelEnum.Error))

        if not (component.properties.outputDistance or component.properties.outputCardDirection
                or component.properties.outputDirectionDegrees):
            diagnostics.append(
                Diagnostic("component.properties.outputDistance", "Please select at least one output column option",
                           SeverityLevelEnum.Error)
            )

        distance_names = {"kms": "distanceKilometers", "mls": "distanceMiles", "mtr": "distanceMeters",
                          "feet": "distanceFeet"}
        selected_outputs = [
            (component.properties.outputDistance, "outputDistance",
             distance_names.get(component.properties.units, "distance")),
            (component.properties.outputCardDirection, "outputCardDirection", "cardinal_direction"),
            (component.properties.outputDirectionDegrees, "outputDirectionDegrees", "direction_degrees"),
        ]
        for is_selected, property_name, output_name in selected_outputs:
            if is_selected and output_name.lower() in field_names:
                diagnostics.append(
                    Diagnostic(f"component.properties.{property_name}",
                               f"The input already has a column named '{output_name}'. Rename it or the output will clash.",
                               SeverityLevelEnum.Warning))

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        return self._refresh_schema_and_relations(newState, context)

    def _quote(self, value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

    def _unquote(self, value) -> str:
        if value is None:
            return ""
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            try:
                decoded = ast.literal_eval(value)
                if isinstance(decoded, str):
                    return decoded
            except (ValueError, SyntaxError):
                pass
        return value

    def apply(self, props: DistanceProperties) -> str:
        # generate the actual macro call given the component's state
        resolved_macro_name = f"{self.projectName}.{self.name}"
        arguments = [
            str(props.relation_name),
            props.schema,
            self._quote(props.sourceColumnNames),
            self._quote(props.destinationColumnNames),
            self._quote(props.sourceType),
            self._quote(props.destinationType),
            str(props.outputDistance).lower(),
            self._quote(props.units),
            str(props.outputCardDirection).lower(),
            str(props.outputDirectionDegrees).lower()
        ]
        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'

    # -------------------------------------------------------------------------
    # Property loading/unloading
    # -------------------------------------------------------------------------
    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        defaults = Distance.DistanceProperties()

        def text(name, default):
            value = parametersMap.get(name)
            return default if value is None else self._unquote(value)

        def flag(name, default):
            value = parametersMap.get(name)
            return default if value is None else value.lower() == "true"

        try:
            relation_name = ast.literal_eval(parametersMap.get('relation_name'))
        except (ValueError, SyntaxError, TypeError):
            relation_name = defaults.relation_name
        if not isinstance(relation_name, (list, tuple)):
            relation_name = defaults.relation_name

        return Distance.DistanceProperties(
            relation_name=list(relation_name),
            schema=parametersMap.get("schema", defaults.schema),
            sourceColumnNames=text('sourceColumnNames', defaults.sourceColumnNames),
            destinationColumnNames=text('destinationColumnNames', defaults.destinationColumnNames),
            sourceType=text('sourceType', defaults.sourceType),
            destinationType=text('destinationType', defaults.destinationType),
            outputDistance=flag("outputDistance", defaults.outputDistance),
            units=text('units', defaults.units),
            outputCardDirection=flag("outputCardDirection", defaults.outputCardDirection),
            outputDirectionDegrees=flag("outputDirectionDegrees", defaults.outputDirectionDegrees),
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("sourceColumnNames", properties.sourceColumnNames),
                MacroParameter("destinationColumnNames", properties.destinationColumnNames),
                MacroParameter("sourceType", properties.sourceType),
                MacroParameter("destinationType", properties.destinationType),
                MacroParameter("outputDistance", str(properties.outputDistance).lower()),
                MacroParameter("units", properties.units),
                MacroParameter("outputCardDirection", str(properties.outputCardDirection).lower()),
                MacroParameter("outputDirectionDegrees", str(properties.outputDirectionDegrees).lower()),
            ],
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        # Handle changes in the component's state and return the new state
        return self._refresh_schema_and_relations(component, context)

    def _refresh_schema_and_relations(self, component: Component, context: SqlContext) -> Component:
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]}
                        for field in self._input_fields(component)]
        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array),
            relation_name=self.get_relation_names(component, context)
        )
        return component.bindProperties(newProperties)
