import dataclasses
import json

import re
from prophecy.cb.sql.MacroBuilderBase import *
from prophecy.cb.ui.uispec import *

class Buffer(MacroSpec):
    name: str = "Buffer"
    projectName: str = "prophecy_spatial"
    category: str = "Spatial"
    minNumOfInputPorts: int = 1
    maxNumOfInputPorts: int = 1
    supportedProviderTypes: list[ProviderTypeEnum] = [
        ProviderTypeEnum.Databricks,
        # ProviderTypeEnum.Snowflake,
        # ProviderTypeEnum.BigQuery,
        # ProviderTypeEnum.ProphecyManaged
    ]
    
    @dataclass(frozen=True)
    class BufferProperties(MacroProperties):
        # properties for the component with default values
        relation_name: List[str] = field(default_factory=list)
        schema: str = ''
        distance: int = 1
        unit: str = "miles"
        geometryColumnName: str = ""
        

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
        return json.loads(schema) if isinstance(schema, str) else (schema or {})

    def _input_fields(self, component: Component) -> list:
        return self._input_schema(component).get("fields", [])

    def restrict_input_ports(self, component: Component) -> Component:
        if len(component.ports.inputs) <= self.maxNumOfInputPorts:
            return component
        newPorts = dataclasses.replace(
            component.ports,
            inputs=component.ports.inputs[:self.maxNumOfInputPorts]
        )
        return component.bindPorts(newPorts)

    def dialog(self) -> Dialog:
        help = "Add the input geometry to the result along with the output geometry"
        return Dialog("Buffer").addElement(
            ColumnsLayout(gap="1rem", height="100%")
            .addColumn(
                Ports(allowInputAddOrDelete=False),
                "content"
            )
            .addColumn(
                StackLayout()
                .addElement(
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
                .addElement(
                    SchemaColumnsDropdown("Geometry column")
                        .bindSchema("component.ports.inputs[0].schema")
                        .bindProperty("geometryColumnName")
                )                               
                .addElement(
                    NumberBox("Distance",placeholder="10").bindProperty("distance")
                )                
                .addElement(
                    SelectBox("Units").addOption("Miles", "miles").addOption("Kilometers", "kms").bindProperty("unit")
                )  
       ))

    def validate(self, context: SqlContext, component: Component) -> List[Diagnostic]:
        # Validate the component's state
        diagnostics = super().validate(context,component)

        if "fields" not in self._input_schema(component):
            diagnostics.append(
                Diagnostic("component.properties.geometryColumnName", "Connect an input to choose the geometry column.",
                           SeverityLevelEnum.Error))
        elif len(component.properties.geometryColumnName) == 0:
            diagnostics.append(
                Diagnostic("component.properties.geometryColumnName", "Please select the geometry column",
                           SeverityLevelEnum.Error))
        else:
            field_names = [field["name"] for field in self._input_fields(component)]
            if component.properties.geometryColumnName not in field_names:
                diagnostics.append(
                    Diagnostic("component.properties.geometryColumnName",
                               f"Selected geometry column {component.properties.geometryColumnName} is not present in input schema.",
                               SeverityLevelEnum.Error))

        return diagnostics

    def onChange(self, context: SqlContext, oldState: Component, newState: Component) -> Component:
        # Handle changes in the component's state and return the new state
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in self._input_fields(newState)]
        newState = self.restrict_input_ports(newState)
        relation_name = self.get_relation_names(newState, context)

        newProperties = dataclasses.replace(
            newState.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name
        )
        return newState.bindProperties(newProperties)

    def apply(self, props: BufferProperties) -> str:

        # generate the actual macro call given the component's
        resolved_macro_name = f"{self.projectName}.{self.name}"

        arguments = [
            str(props.relation_name),   
            props.schema,
            f"'{props.geometryColumnName}'",            
            str(props.distance),
            f"'{props.unit}'"
        ]

        params = ",".join([param for param in arguments])
        return f'{{{{ {resolved_macro_name}({params}) }}}}'


    def loadProperties(self, properties: MacroProperties) -> PropertiesType:
        # load the component's state given default macro property representation
        parametersMap = self.convertToParameterMap(properties.parameters)
        return Buffer.BufferProperties(
            relation_name=json.loads(parametersMap.get('relation_name').replace("'", '"')),
            schema=parametersMap.get('schema'),
            geometryColumnName=parametersMap.get('geometryColumnName').lstrip("'").rstrip("'"),
            distance=int(parametersMap.get('distance')),
            unit=str(parametersMap.get('unit')).lstrip("'").rstrip("'")
        )

    def unloadProperties(self, properties: PropertiesType) -> MacroProperties:
        # convert component's state to default macro property representation
        return BasicMacroProperties(
            macroName=self.name,
            projectName=self.projectName,
            parameters=[
                MacroParameter("relation_name", json.dumps(properties.relation_name)),
                MacroParameter("schema", str(properties.schema)),
                MacroParameter("destinationColumnNames", properties.geometryColumnName),
                MacroParameter("distance", str(properties.distance)),
                MacroParameter("unit", properties.unit)
            ]
        )

    def updateInputPortSlug(self, component: Component, context: SqlContext):
        fields_array = [{"name": field["name"], "dataType": field["dataType"]["type"]} for field in self._input_fields(component)]
        relation_name = self.get_relation_names(component, context)

        newProperties = dataclasses.replace(
            component.properties,
            schema=json.dumps(fields_array),
            relation_name=relation_name
        )
        return component.bindProperties(newProperties)