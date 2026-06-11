create schema if not exists DTP_STAGING.WEATHER_TAF;

create or replace dynamic table DTP_STAGING.WEATHER_TAF.WEATHER_TAF copy grants (
	SOURCE_FILENAME,
	TAF_XML_RAW_STRING,
	BULLETIN_GML_ID,
	BULLETIN_IDENTIFIER_TEXT,
	TAF_GML_ID,
	TAF_REPORT_STATUS,
	TAF_PERMISSIBLE_USAGE,
	TAF_TRANSLATED_BULLETIN_ID,
	TAF_TRANSLATION_CENTRE_DESIGNATOR,
	TAF_TRANSLATION_CENTRE_NAME,
	TAF_TRANSLATION_TIME,
	TAF_TRANSLATED_BULLETIN_RECEPTION_TIME,
	TAF_IS_CANCEL_REPORT,
	TAF_ISSUE_TIME,
	TAF_VALID_PERIOD_BEGIN,
	TAF_VALID_PERIOD_END,
	CANCELLED_REPORT_VALID_PERIOD_BEGIN,
	CANCELLED_REPORT_VALID_PERIOD_END,
	AERO_LOCATION_INDICATOR_ICAO,
	DESIGNATOR,
	AERO_NAME,
	INTERPRETATION,
	AERO_ARP_SRS_DIMENSION,
	AERO_ARP_AXIS_LABELS,
	AERO_ARP_UOM_LABELS,
	AERO_ARP_SRS_NAME,
	AERO_ARP_POS,
	AERO_ARP_ELEVATION_VAL,
	AERO_ARP_ELEVATION_UOM,
	AERO_ARP_VERTICAL_DATUM,
	FORECAST_TYPE,
	FORECAST_INDEX,
	PHENOMENON_BEGIN,
	PHENOMENON_END,
	PROBABILITY_VAL,
	CLOUD_AND_VISIBILITY_OK,
	VISIBILITY_VAL,
	VISIBILITY_UOM,
	PREVAILING_VISIBILITY_OPERATOR,
	WIND_IS_VARIABLE,
	WIND_MEAN_DIR_VAL,
	WIND_MEAN_DIR_UOM,
	WIND_MEAN_SPEED_VAL,
	WIND_SPEED_UOM,
	WIND_GUST_SPEED_VAL,
	WIND_GUST_SPEED_UOM,
	WEATHER_ARRAY,
	WEATHER_XLINK_HREF,
	CLOUD_LAYER_ARRAY,
	CLOUD_NIL_REASON
) target_lag = '5 minutes' refresh_mode = AUTO initialize = ON_CREATE warehouse = VW_DTP_DATAOPS
 as
WITH TAF_XML_Source AS (
    SELECT
        f.o_filename,
        f.xml_string
    FROM
        DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.WEATHER_DATA.RAW_TAF r,
        TABLE(DTP_STAGING.WEATHER_DATA.EXTRACT_XML_UDTF_METAR_SPECI(r.source_filename, r.line_content)
              OVER (PARTITION BY r.source_filename ORDER BY r.file_line_number)) f
    WHERE f.xml_string IS NOT NULL
),
Parsed_TAF AS (
    -- Parse and extract all common parent information for each TAF report
    SELECT
        s.o_filename AS source_filename,
        s.xml_string AS taf_xml_raw_string,
        -- Bulletin Attributes
        TRY_CAST(p_xml.bulletin_xml:"@gml:id"::VARCHAR AS VARCHAR) AS bulletin_gml_id,
        TRY_CAST(XMLGET(p_xml.bulletin_xml, 'collect:bulletinIdentifier'):"$"::VARCHAR AS VARCHAR) AS bulletin_identifier_text,
        -- TAF Level Attributes
        TRY_CAST(taf.taf_data:"@gml:id"::VARCHAR AS VARCHAR) AS taf_gml_id,
        TRY_CAST(taf.taf_data:"@reportStatus"::VARCHAR AS VARCHAR) AS taf_report_status,
        TRY_CAST(taf.taf_data:"@permissibleUsage"::VARCHAR AS VARCHAR) AS taf_permissible_usage,
        TRY_CAST(taf.taf_data:"@translatedBulletinID"::VARCHAR AS VARCHAR) AS taf_translated_bulletin_id,
        TRY_CAST(taf.taf_data:"@translationCentreDesignator"::VARCHAR AS VARCHAR) AS taf_translation_centre_designator,
        TRY_CAST(taf.taf_data:"@translationCentreName"::VARCHAR AS VARCHAR) AS taf_translation_centre_name,
        TRY_CAST(taf.taf_data:"@translationTime"::VARCHAR AS TIMESTAMP_NTZ) AS taf_translation_time,
        TRY_CAST(taf.taf_data:"@translatedBulletinReceptionTime"::VARCHAR AS TIMESTAMP_NTZ) AS taf_translated_bulletin_reception_time,
        TRY_CAST(taf.taf_data:"@isCancelReport"::BOOLEAN AS BOOLEAN) AS TAF_IS_CANCEL_REPORT,
        -- TAF issue and valid times
        TRY_CAST(XMLGET(XMLGET(XMLGET(taf.taf_data, 'iwxxm:issueTime'), 'gml:TimeInstant'), 'gml:timePosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS taf_issue_time,
        TRY_CAST(XMLGET(XMLGET(XMLGET(taf.taf_data, 'iwxxm:validPeriod'), 'gml:TimePeriod'), 'gml:beginPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS taf_valid_period_begin,
        TRY_CAST(XMLGET(XMLGET(XMLGET(taf.taf_data, 'iwxxm:validPeriod'), 'gml:TimePeriod'), 'gml:endPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS taf_valid_period_end,
        -- Cancelled Report Valid Period (for cancel reports)
        TRY_CAST(XMLGET(XMLGET(XMLGET(taf.taf_data, 'iwxxm:cancelledReportValidPeriod'), 'gml:TimePeriod'), 'gml:beginPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS CANCELLED_REPORT_VALID_PERIOD_BEGIN,
        TRY_CAST(XMLGET(XMLGET(XMLGET(taf.taf_data, 'iwxxm:cancelledReportValidPeriod'), 'gml:TimePeriod'), 'gml:endPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS CANCELLED_REPORT_VALID_PERIOD_END,
        -- Aerodrome Info
        TRY_CAST(XMLGET(aero.aero_timeslice_data, 'aixm:locationIndicatorICAO'):"$"::VARCHAR AS VARCHAR) AS aero_location_indicator_icao,
        TRY_CAST(XMLGET(aero.aero_timeslice_data, 'aixm:name'):"$"::VARCHAR AS VARCHAR) AS aero_name,
        TRY_CAST(XMLGET(aero.aero_timeslice_data, 'aixm:designator'):"$"::VARCHAR AS VARCHAR) AS DESIGNATOR,
        TRY_CAST(XMLGET(aero.aero_timeslice_data, 'aixm:interpretation'):"$"::VARCHAR AS VARCHAR) AS INTERPRETATION,
        -- Aerodrome ARP (Airport Reference Point) Attributes
        TRY_CAST(arp.arp_point_data:"@srsDimension"::VARCHAR AS VARCHAR) AS aero_arp_srs_dimension,
        TRY_CAST(arp.arp_point_data:"@axisLabels"::VARCHAR AS VARCHAR) AS aero_arp_axis_labels,
        TRY_CAST(arp.arp_point_data:"@uomLabels"::VARCHAR AS VARCHAR) AS aero_arp_uom_labels,
        TRY_CAST(arp.arp_point_data:"@srsName"::VARCHAR AS VARCHAR) AS aero_arp_srs_name,
        TRY_CAST(XMLGET(arp.arp_point_data, 'gml:pos'):"$"::VARCHAR AS VARCHAR) AS aero_arp_pos,
        TRY_CAST(XMLGET(arp.arp_point_data, 'aixm:elevation'):"$"::VARCHAR AS NUMBER(10,4)) AS aero_arp_elevation_val,
        TRY_CAST(XMLGET(arp.arp_point_data, 'aixm:elevation'):"@uom"::VARCHAR AS VARCHAR) AS aero_arp_elevation_uom,
        TRY_CAST(XMLGET(arp.arp_point_data, 'aixm:verticalDatum'):"$"::VARCHAR AS VARCHAR) AS aero_arp_vertical_datum,
        -- XML fragments for forecasts
        XMLGET(taf.taf_data, 'iwxxm:baseForecast') AS base_forecast_container,
        XMLGET(taf.taf_data, 'iwxxm:changeForecast') AS change_forecast_array
    FROM
        TAF_XML_Source s
        , LATERAL (SELECT PARSE_XML(s.xml_string) AS bulletin_xml) p_xml
        , LATERAL (SELECT XMLGET(p_xml.bulletin_xml, 'collect:meteorologicalInformation') AS met_info_xml) mi
        , LATERAL (SELECT XMLGET(mi.met_info_xml, 'iwxxm:TAF') AS taf_data) taf
        , LATERAL (SELECT XMLGET(taf.taf_data, 'iwxxm:aerodrome') AS aero_xml) ad_xml
        , LATERAL (SELECT XMLGET(ad_xml.aero_xml, 'aixm:AirportHeliport') AS aero_heliport_data) ah_xml
        , LATERAL (SELECT XMLGET(ah_xml.aero_heliport_data, 'aixm:timeSlice') AS aero_ts_xml) ats_xml
        , LATERAL (SELECT XMLGET(ats_xml.aero_ts_xml, 'aixm:AirportHeliportTimeSlice') AS aero_timeslice_data) aero
        , LATERAL (SELECT XMLGET(aero.aero_timeslice_data, 'aixm:ARP') AS aero_arp_xml) arp_container
        , LATERAL (SELECT XMLGET(arp_container.aero_arp_xml, 'aixm:ElevatedPoint') AS arp_point_data) arp
    WHERE p_xml.bulletin_xml IS NOT NULL AND taf.taf_data IS NOT NULL
)
-- Part 1: Select and flatten the Base Forecast
SELECT
    -- Bulletin & TAF Level Info
    pt.source_filename,
    pt.taf_xml_raw_string,
    pt.bulletin_gml_id,
    pt.bulletin_identifier_text,
    pt.taf_gml_id,
    pt.taf_report_status,
    pt.taf_permissible_usage,
    pt.taf_translated_bulletin_id,
    pt.taf_translation_centre_designator,
    pt.taf_translation_centre_name,
    pt.taf_translation_time,
    pt.taf_translated_bulletin_reception_time,
    pt.TAF_IS_CANCEL_REPORT,

    -- TAF Times
    pt.taf_issue_time,
    pt.taf_valid_period_begin,
    pt.taf_valid_period_end,
    pt.CANCELLED_REPORT_VALID_PERIOD_BEGIN,
    pt.CANCELLED_REPORT_VALID_PERIOD_END,

    -- Aerodrome Info
    pt.aero_location_indicator_icao,
    pt.DESIGNATOR,
    pt.aero_name,
    pt.INTERPRETATION,

    -- Aerodrome ARP
    pt.aero_arp_srs_dimension,
    pt.aero_arp_axis_labels,
    pt.aero_arp_uom_labels,
    pt.aero_arp_srs_name,
    pt.aero_arp_pos,
    pt.aero_arp_elevation_val,
    pt.aero_arp_elevation_uom,
    pt.aero_arp_vertical_datum,

    -- Forecast Specific Details
    'BASE' AS forecast_type,
    0 AS forecast_index,
    TRY_CAST(XMLGET(tpd.time_period_data, 'gml:beginPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS phenomenon_begin,
    TRY_CAST(XMLGET(tpd.time_period_data, 'gml:endPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS phenomenon_end,
    NULL AS probability_val, -- NULL for base forecast
    (fc.forecast_data:"@cloudAndVisibilityOK"::VARCHAR = 'true') AS cloud_and_visibility_ok,

    -- Visibility
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibility'):"$"::VARCHAR AS NUMBER(10,1)) AS visibility_val,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibility'):"@uom"::VARCHAR AS VARCHAR) AS visibility_uom,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibilityOperator'):"$"::VARCHAR AS VARCHAR) AS PREVAILING_VISIBILITY_OPERATOR,

    -- Wind
    (wd.wind_data:"@variableWindDirection"::VARCHAR = 'true') AS wind_is_variable,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindDirection'):"$"::VARCHAR AS INTEGER) AS wind_mean_dir_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindDirection'):"@uom"::VARCHAR AS VARCHAR) AS wind_mean_dir_uom,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindSpeed'):"$"::VARCHAR AS INTEGER) AS wind_mean_speed_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindSpeed'):"@uom"::VARCHAR AS VARCHAR) AS wind_speed_uom,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:windGustSpeed'):"$"::VARCHAR AS INTEGER) AS wind_gust_speed_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:windGustSpeed'):"@uom"::VARCHAR AS VARCHAR) AS wind_gust_speed_uom,

    -- Weather
    XMLGET(fc.forecast_data, 'iwxxm:weather') AS weather_array,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:weather'):"@xlink:href"::VARCHAR AS VARCHAR) AS WEATHER_XLINK_HREF,

    -- Clouds
    XMLGET(XMLGET(fc.forecast_data, 'iwxxm:cloud'), 'iwxxm:AerodromeCloudForecast'):"iwxxm:layer" AS cloud_layer_array,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:cloud'):"@nilReason"::VARCHAR AS VARCHAR) AS CLOUD_NIL_REASON
FROM Parsed_TAF pt
    , LATERAL (SELECT XMLGET(pt.base_forecast_container, 'iwxxm:MeteorologicalAerodromeForecast') AS forecast_data) fc
    , LATERAL (SELECT XMLGET(fc.forecast_data, 'iwxxm:phenomenonTime') AS phenomenon_time_container) ptc
    , LATERAL (SELECT XMLGET(ptc.phenomenon_time_container, 'gml:TimePeriod') AS time_period_data) tpd
    , LATERAL (SELECT XMLGET(fc.forecast_data, 'iwxxm:surfaceWind') AS wind_container) wc
    , LATERAL (SELECT XMLGET(wc.wind_container, 'iwxxm:AerodromeSurfaceWindForecast') AS wind_data) wd
WHERE fc.forecast_data IS NOT NULL

UNION ALL

-- Part 2: Flatten the Change Forecasts
SELECT
    -- Bulletin & TAF Level Info
    pt.source_filename,
    pt.taf_xml_raw_string,
    pt.bulletin_gml_id,
    pt.bulletin_identifier_text,
    pt.taf_gml_id,
    pt.taf_report_status,
    pt.taf_permissible_usage,
    pt.taf_translated_bulletin_id,
    pt.taf_translation_centre_designator,
    pt.taf_translation_centre_name,
    pt.taf_translation_time,
    pt.taf_translated_bulletin_reception_time,
    pt.TAF_IS_CANCEL_REPORT,

    -- TAF Times
    pt.taf_issue_time,
    pt.taf_valid_period_begin,
    pt.taf_valid_period_end,
    pt.CANCELLED_REPORT_VALID_PERIOD_BEGIN,
    pt.CANCELLED_REPORT_VALID_PERIOD_END,

    -- Aerodrome Info
    pt.aero_location_indicator_icao,
    pt.DESIGNATOR,
    pt.aero_name,
    pt.INTERPRETATION,

    -- Aerodrome ARP
    pt.aero_arp_srs_dimension,
    pt.aero_arp_axis_labels,
    pt.aero_arp_uom_labels,
    pt.aero_arp_srs_name,
    pt.aero_arp_pos,
    pt.aero_arp_elevation_val,
    pt.aero_arp_elevation_uom,
    pt.aero_arp_vertical_datum,

    -- Forecast Specific Details
    TRY_CAST(fc.forecast_data:"@changeIndicator"::VARCHAR AS VARCHAR) AS forecast_type,
    cf.INDEX + 1 AS forecast_index,
    TRY_CAST(XMLGET(tpd.time_period_data, 'gml:beginPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS phenomenon_begin,
    TRY_CAST(XMLGET(tpd.time_period_data, 'gml:endPosition'):"$"::VARCHAR AS TIMESTAMP_NTZ) AS phenomenon_end,
    CASE
        WHEN TRY_CAST(fc.forecast_data:"@changeIndicator"::VARCHAR AS VARCHAR) LIKE 'PROBABILITY_%' THEN
            TRY_CAST(REGEXP_SUBSTR(TRY_CAST(fc.forecast_data:"@changeIndicator"::VARCHAR AS VARCHAR), 'PROBABILITY_([0-9]+)', 1, 1, 'e', 1) AS INTEGER)
        ELSE NULL
    END AS probability_val,
    (fc.forecast_data:"@cloudAndVisibilityOK"::VARCHAR = 'true') AS cloud_and_visibility_ok,

    -- Visibility
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibility'):"$"::VARCHAR AS NUMBER(10,1)) AS visibility_val,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibility'):"@uom"::VARCHAR AS VARCHAR) AS visibility_uom,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:prevailingVisibilityOperator'):"$"::VARCHAR AS VARCHAR) AS PREVAILING_VISIBILITY_OPERATOR,

    -- Wind
    (wd.wind_data:"@variableWindDirection"::VARCHAR = 'true') AS wind_is_variable,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindDirection'):"$"::VARCHAR AS INTEGER) AS wind_mean_dir_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindDirection'):"@uom"::VARCHAR AS VARCHAR) AS wind_mean_dir_uom,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindSpeed'):"$"::VARCHAR AS INTEGER) AS wind_mean_speed_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:meanWindSpeed'):"@uom"::VARCHAR AS VARCHAR) AS wind_speed_uom,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:windGustSpeed'):"$"::VARCHAR AS INTEGER) AS wind_gust_speed_val,
    TRY_CAST(XMLGET(wd.wind_data, 'iwxxm:windGustSpeed'):"@uom"::VARCHAR AS VARCHAR) AS wind_gust_speed_uom,

    -- Weather
    XMLGET(fc.forecast_data, 'iwxxm:weather') AS weather_array,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:weather'):"@xlink:href"::VARCHAR AS VARCHAR) AS WEATHER_XLINK_HREF,

    -- Clouds
    XMLGET(XMLGET(fc.forecast_data, 'iwxxm:cloud'), 'iwxxm:AerodromeCloudForecast'):"iwxxm:layer" AS cloud_layer_array,
    TRY_CAST(XMLGET(fc.forecast_data, 'iwxxm:cloud'):"@nilReason"::VARCHAR AS VARCHAR) AS CLOUD_NIL_REASON
FROM
    Parsed_TAF pt,
    LATERAL FLATTEN(input => pt.change_forecast_array) cf
    , LATERAL (SELECT cf.VALUE AS forecast_data) fc
    , LATERAL (SELECT XMLGET(fc.forecast_data, 'iwxxm:phenomenonTime') AS phenomenon_time_container) ptc
    , LATERAL (SELECT XMLGET(ptc.phenomenon_time_container, 'gml:TimePeriod') AS time_period_data) tpd
    , LATERAL (SELECT XMLGET(fc.forecast_data, 'iwxxm:surfaceWind') AS wind_container) wc
    , LATERAL (SELECT XMLGET(wc.wind_container, 'iwxxm:AerodromeSurfaceWindForecast') AS wind_data) wd
WHERE fc.forecast_data IS NOT NULL

UNION ALL

-- Part 3: Handle TAFs that are Cancellation Reports (no forecasts)
SELECT
    -- Bulletin & TAF Level Info
    pt.source_filename,
    pt.taf_xml_raw_string,
    pt.bulletin_gml_id,
    pt.bulletin_identifier_text,
    pt.taf_gml_id,
    pt.taf_report_status,
    pt.taf_permissible_usage,
    pt.taf_translated_bulletin_id,
    pt.taf_translation_centre_designator,
    pt.taf_translation_centre_name,
    pt.taf_translation_time,
    pt.taf_translated_bulletin_reception_time,
    pt.TAF_IS_CANCEL_REPORT,

    -- TAF Times
    pt.taf_issue_time,
    pt.taf_valid_period_begin,
    pt.taf_valid_period_end,
    pt.CANCELLED_REPORT_VALID_PERIOD_BEGIN,
    pt.CANCELLED_REPORT_VALID_PERIOD_END,

    -- Aerodrome Info
    pt.aero_location_indicator_icao,
    pt.DESIGNATOR,
    pt.aero_name,
    pt.INTERPRETATION,

    -- Aerodrome ARP
    pt.aero_arp_srs_dimension,
    pt.aero_arp_axis_labels,
    pt.aero_arp_uom_labels,
    pt.aero_arp_srs_name,
    pt.aero_arp_pos,
    pt.aero_arp_elevation_val,
    pt.aero_arp_elevation_uom,
    pt.aero_arp_vertical_datum,

    -- Forecast Specific Details (NULL for cancel reports)
    NULL AS forecast_type,
    NULL AS forecast_index,
    NULL AS phenomenon_begin,
    NULL AS phenomenon_end,
    NULL AS probability_val,
    NULL AS cloud_and_visibility_ok,

    NULL AS visibility_val,
    NULL AS visibility_uom,
    NULL AS PREVAILING_VISIBILITY_OPERATOR,

    NULL AS wind_is_variable,
    NULL AS wind_mean_dir_val,
    NULL AS wind_mean_dir_uom,
    NULL AS wind_mean_speed_val,
    NULL AS wind_speed_uom,
    NULL AS wind_gust_speed_val,
    NULL AS wind_gust_speed_uom,

    NULL AS weather_array,
    NULL AS WEATHER_XLINK_HREF,

    NULL AS cloud_layer_array,
    NULL AS CLOUD_NIL_REASON
FROM Parsed_TAF pt
WHERE pt.TAF_IS_CANCEL_REPORT = TRUE;