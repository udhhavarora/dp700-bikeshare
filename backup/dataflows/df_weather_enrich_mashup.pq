[StagingDefinition = [Kind = "FastCopy"]]
section Section1;
[DataDestinations = {[Definition = [Kind = "Reference", QueryName = "bronze_weather_DataDestination", IsNewTarget = true], Settings = [Kind = "Automatic", TypeSettings = [Kind = "Table"]]]}]
shared bronze_weather = let
  Source = Lakehouse.Contents(null),
  Navigation = Source{[workspaceId = "<GUID>"]}[Data],
  #"Navigation 1" = Navigation{[lakehouseId = "<GUID>"]}[Data],
  #"Navigation 2" = #"Navigation 1"{[Id = "bronze_weather", ItemKind = "Table"]}[Data],
  #"Added custom" = Table.AddColumn(#"Navigation 2", "temp_f", each [temperature_2m] * 9 / 5 + 32),
  #"Changed column type" = Table.TransformColumnTypes(#"Added custom", {{"temp_f", type number}})
in
  #"Changed column type";
shared bronze_weather_DataDestination = let
  Pattern = Lakehouse.Contents([HierarchicalNavigation = true, EnableVorder = true, OutputMetadataRefresh = true, CreateNavigationProperties = false, EnableFolding = false]),
  Navigation_1 = Pattern{[workspaceId = "<GUID>"]}[Data],
  Navigation_2 = Navigation_1{[lakehouseId = "<GUID>"]}[Data],
  Navigation_3 = Navigation_2{[Id = "dbo", ItemKind = "Schema"]}[Data],
  TableNavigation = Navigation_3{[Id = "weather_enriched", ItemKind = "Table"]}?[Data]?
in
  TableNavigation;
