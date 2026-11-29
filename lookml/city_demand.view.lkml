view: city_demand {
  sql_table_name: analytics.city_demand ;;

  dimension: city {
    primary_key: yes
    type: string
    sql: ${TABLE}.city ;;
  }
  measure: searches {
    type: sum
    sql: ${TABLE}.searches ;;
  }
  measure: bookings {
    type: sum
    sql: ${TABLE}.bookings ;;
  }
  measure: revenue {
    type: sum
    value_format_name: usd
    sql: ${TABLE}.revenue_cents / 100.0 ;;
  }
  measure: avg_nights {
    type: average
    sql: ${TABLE}.avg_nights ;;
  }
}
