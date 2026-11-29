view: search_funnel_daily {
  sql_table_name: analytics.search_funnel_daily ;;

  dimension_group: event {
    type: time
    timeframes: [date, week, month]
    datatype: date
    sql: ${TABLE}.event_date ;;
  }
  dimension: platform {
    type: string
    sql: ${TABLE}.platform ;;
  }
  measure: searches {
    type: sum
    sql: ${TABLE}.searches ;;
  }
  measure: searches_with_click {
    type: sum
    sql: ${TABLE}.searches_with_click ;;
  }
  measure: searches_with_booking {
    type: sum
    sql: ${TABLE}.searches_with_booking ;;
  }
  measure: revenue {
    type: sum
    value_format_name: usd
    sql: ${TABLE}.revenue_cents / 100.0 ;;
  }
  measure: click_rate {
    type: number
    value_format_name: percent_1
    sql: ${searches_with_click} / NULLIF(${searches}, 0) ;;
  }
  measure: booking_rate {
    type: number
    value_format_name: percent_2
    sql: ${searches_with_booking} / NULLIF(${searches}, 0) ;;
  }
}
