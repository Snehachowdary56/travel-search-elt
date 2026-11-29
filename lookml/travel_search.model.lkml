connection: "warehouse"
include: "*.view.lkml"

explore: search_funnel_daily {
  label: "Search funnel"
}
explore: city_demand {
  label: "Demand by city"
}
