create schema if not exists DTP_STAGING.WEATHER_HISTORIC;

create or replace dynamic table DTP_STAGING.WEATHER_HISTORIC.WEATHER_METAR_INCREMENTAL copy grants (
	SOURCE_FILENAME,
	METAR_XML_RAW_STRING,
	INPUT_PARSE_SOURCE,
	REPORT_TYPE,
	STATION,
	OBS_DAY,
	OBS_HOUR_UTC,
	OBS_MINUTE_UTC,
	AUTO,
	CORRECTED,
	ISSUE_TIME_UTC,
	OBSERVATION_TIME_UTC,
	WIND_DIR,
	WIND_SPEED,
	WIND_GUST,
	WIND_UNIT,
	WIND_VAR_FROM,
	WIND_VAR_TO,
	WINDSHEAR_PRESENT,
	WINDSHEAR_ALL_RUNWAYS,
	WINDSHEAR_RUNWAY,
	WINDSHEAR_RAW,
	VISIBILITY_M,
	VISIBILITY_MIN_M,
	VISIBILITY_MIN_DIR,
	CAVOK,
	CLOUD1_AMOUNT,
	CLOUD1_BASE_FT,
	CLOUD1_TYPE,
	CLOUD2_AMOUNT,
	CLOUD2_BASE_FT,
	CLOUD2_TYPE,
	CLOUD3_AMOUNT,
	CLOUD3_BASE_FT,
	CLOUD3_TYPE,
	CLOUD4_AMOUNT,
	CLOUD4_BASE_FT,
	CLOUD4_TYPE,
	CEILING_FT,
	CLOUD_SUMMARY,
	RVR1_RUNWAY,
	RVR1_MIN_M,
	RVR1_MIN_QUAL,
	RVR1_MAX_M,
	RVR1_MAX_QUAL,
	RVR1_TREND,
	RVR2_RUNWAY,
	RVR2_MIN_M,
	RVR2_MIN_QUAL,
	RVR2_MAX_M,
	RVR2_MAX_QUAL,
	RVR2_TREND,
	RVR3_RUNWAY,
	RVR3_MIN_M,
	RVR3_MIN_QUAL,
	RVR3_MAX_M,
	RVR3_MAX_QUAL,
	RVR3_TREND,
	RVR4_RUNWAY,
	RVR4_MIN_M,
	RVR4_MIN_QUAL,
	RVR4_MAX_M,
	RVR4_MAX_QUAL,
	RVR4_TREND,
	RVR_LOWEST_M,
	RVR_LOWEST_RUNWAY,
	RVR_LOWEST_TREND,
	PRESENT_WEATHER,
	WEATHER_LIGHT,
	WEATHER_MODERATE,
	WEATHER_HEAVY,
	WEATHER_VICINITY,
	WEATHER_SHALLOW,
	WEATHER_PARTIAL,
	WEATHER_PATCHES,
	WEATHER_DRIFTING,
	WEATHER_BLOWING,
	WEATHER_SHOWERS,
	WEATHER_DRIZZLE,
	WEATHER_RAIN,
	WEATHER_SMALLHAIL,
	WEATHER_HAIL,
	WEATHER_MIST,
	WEATHER_FOG,
	WEATHER_DUST,
	WEATHER_SAND,
	WEATHER_HAZE,
	WEATHER_THUNDERSTORM,
	WEATHER_SQUALL,
	WEATHER_SANDSTORM,
	WEATHER_DUSTSTORM,
	WEATHER_VOLCANICASH,
	TEMP_C,
	DEWPOINT_C,
	QNH_HPA,
	RELATIVE_HUMIDITY_PERC,
	TREND_TYPE,
	TREND,
	REMARKS,
	RAW_METAR_TEXT,
	UNPARSED_TOKENS
) target_lag = '5 minutes' refresh_mode = AUTO initialize = ON_CREATE warehouse = VW_DTP_DATAOPS
 as
WITH MetarXMLSource AS (
    -- Extract complete XML blocks from raw lines
    SELECT
        f.o_filename AS source_filename,
        f.xml_string
    FROM
        DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.WEATHER_DATA.RAW_METAR_SPECI_DA_OBSERVATIONS r,
        TABLE(DTP_STAGING.WEATHER_DATA.EXTRACT_XML_UDTF_METAR_SPECI(r.source_filename, r.line_content)
              OVER (PARTITION BY r.source_filename ORDER BY r.file_line_number)) f
    WHERE f.xml_string IS NOT NULL
),
ParsedData AS (
    -- Parse XML using hybrid approach (checks translationFailedTAC internally)
    SELECT
        s.source_filename,
        s.xml_string AS metar_xml_raw_string,
        DTP_STAGING.WEATHER_DATA.PARSE_METAR_FROM_XML(s.xml_string) AS parsed_data
    FROM MetarXMLSource s
    WHERE s.xml_string IS NOT NULL
)
-- Flatten parsed data into columns
SELECT
    -- ======== Source Information ========
    pd.source_filename,
    pd.metar_xml_raw_string,
    
    -- ======== Parse Source Indicator ========
    pd.parsed_data:"input_parse_source"::VARCHAR AS input_parse_source,
    
    -- ======== Report Header ========
    pd.parsed_data:"report_type"::VARCHAR AS report_type,
    pd.parsed_data:"station"::VARCHAR AS station,
    pd.parsed_data:"obs_day"::INTEGER AS obs_day,
    pd.parsed_data:"obs_hour_utc"::INTEGER AS obs_hour_utc,
    pd.parsed_data:"obs_minute_utc"::INTEGER AS obs_minute_utc,
    pd.parsed_data:"auto"::BOOLEAN AS auto,
    pd.parsed_data:"corrected"::BOOLEAN AS corrected,
    
    -- ======== Timestamps ========
    TRY_CAST(pd.parsed_data:"issue_time_utc"::VARCHAR AS TIMESTAMP_NTZ) AS issue_time_utc,
    TRY_CAST(pd.parsed_data:"observation_time_utc"::VARCHAR AS TIMESTAMP_NTZ) AS observation_time_utc,
    
    -- ======== Wind ========
    pd.parsed_data:"wind_dir"::VARCHAR AS wind_dir,
    pd.parsed_data:"wind_speed"::INTEGER AS wind_speed,
    pd.parsed_data:"wind_gust"::INTEGER AS wind_gust,
    pd.parsed_data:"wind_unit"::VARCHAR AS wind_unit,
    pd.parsed_data:"wind_var_from"::INTEGER AS wind_var_from,
    pd.parsed_data:"wind_var_to"::INTEGER AS wind_var_to,
    
    -- ======== Windshear ========
    pd.parsed_data:"windshear_present"::BOOLEAN AS windshear_present,
    pd.parsed_data:"windshear_all_runways"::BOOLEAN AS windshear_all_runways,
    pd.parsed_data:"windshear_runway"::VARCHAR AS windshear_runway,
    pd.parsed_data:"windshear_raw"::VARCHAR AS windshear_raw,
    
    -- ======== Visibility ========
    pd.parsed_data:"visibility_m"::INTEGER AS visibility_m,
    pd.parsed_data:"visibility_min_m"::INTEGER AS visibility_min_m,
    pd.parsed_data:"visibility_min_dir"::VARCHAR AS visibility_min_dir,
    pd.parsed_data:"cavok"::BOOLEAN AS cavok,
    
    -- ======== Clouds ========
    pd.parsed_data:"cloud1_amount"::VARCHAR AS cloud1_amount,
    pd.parsed_data:"cloud1_base_ft"::INTEGER AS cloud1_base_ft,
    pd.parsed_data:"cloud1_type"::VARCHAR AS cloud1_type,
    pd.parsed_data:"cloud2_amount"::VARCHAR AS cloud2_amount,
    pd.parsed_data:"cloud2_base_ft"::INTEGER AS cloud2_base_ft,
    pd.parsed_data:"cloud2_type"::VARCHAR AS cloud2_type,
    pd.parsed_data:"cloud3_amount"::VARCHAR AS cloud3_amount,
    pd.parsed_data:"cloud3_base_ft"::INTEGER AS cloud3_base_ft,
    pd.parsed_data:"cloud3_type"::VARCHAR AS cloud3_type,
    pd.parsed_data:"cloud4_amount"::VARCHAR AS cloud4_amount,
    pd.parsed_data:"cloud4_base_ft"::INTEGER AS cloud4_base_ft,
    pd.parsed_data:"cloud4_type"::VARCHAR AS cloud4_type,
    pd.parsed_data:"ceiling_ft"::INTEGER AS ceiling_ft,
    pd.parsed_data:"cloud_summary"::VARCHAR AS cloud_summary,
    
    -- ======== RVR ========
    pd.parsed_data:"rvr1_runway"::VARCHAR AS rvr1_runway,
    pd.parsed_data:"rvr1_min_m"::INTEGER AS rvr1_min_m,
    pd.parsed_data:"rvr1_min_qual"::VARCHAR AS rvr1_min_qual,
    pd.parsed_data:"rvr1_max_m"::INTEGER AS rvr1_max_m,
    pd.parsed_data:"rvr1_max_qual"::VARCHAR AS rvr1_max_qual,
    pd.parsed_data:"rvr1_trend"::VARCHAR AS rvr1_trend,
    pd.parsed_data:"rvr2_runway"::VARCHAR AS rvr2_runway,
    pd.parsed_data:"rvr2_min_m"::INTEGER AS rvr2_min_m,
    pd.parsed_data:"rvr2_min_qual"::VARCHAR AS rvr2_min_qual,
    pd.parsed_data:"rvr2_max_m"::INTEGER AS rvr2_max_m,
    pd.parsed_data:"rvr2_max_qual"::VARCHAR AS rvr2_max_qual,
    pd.parsed_data:"rvr2_trend"::VARCHAR AS rvr2_trend,
    pd.parsed_data:"rvr3_runway"::VARCHAR AS rvr3_runway,
    pd.parsed_data:"rvr3_min_m"::INTEGER AS rvr3_min_m,
    pd.parsed_data:"rvr3_min_qual"::VARCHAR AS rvr3_min_qual,
    pd.parsed_data:"rvr3_max_m"::INTEGER AS rvr3_max_m,
    pd.parsed_data:"rvr3_max_qual"::VARCHAR AS rvr3_max_qual,
    pd.parsed_data:"rvr3_trend"::VARCHAR AS rvr3_trend,
    pd.parsed_data:"rvr4_runway"::VARCHAR AS rvr4_runway,
    pd.parsed_data:"rvr4_min_m"::INTEGER AS rvr4_min_m,
    pd.parsed_data:"rvr4_min_qual"::VARCHAR AS rvr4_min_qual,
    pd.parsed_data:"rvr4_max_m"::INTEGER AS rvr4_max_m,
    pd.parsed_data:"rvr4_max_qual"::VARCHAR AS rvr4_max_qual,
    pd.parsed_data:"rvr4_trend"::VARCHAR AS rvr4_trend,
    pd.parsed_data:"rvr_lowest_m"::INTEGER AS rvr_lowest_m,
    pd.parsed_data:"rvr_lowest_runway"::VARCHAR AS rvr_lowest_runway,
    pd.parsed_data:"rvr_lowest_trend"::VARCHAR AS rvr_lowest_trend,
    
    -- ======== Present Weather ========
    pd.parsed_data:"present_weather"::ARRAY AS present_weather,
    
    -- ======== Weather Flags (Intensity) ========
    pd.parsed_data:"weather_light"::BOOLEAN AS weather_light,
    pd.parsed_data:"weather_moderate"::BOOLEAN AS weather_moderate,
    pd.parsed_data:"weather_heavy"::BOOLEAN AS weather_heavy,
    pd.parsed_data:"weather_vicinity"::BOOLEAN AS weather_vicinity,
    
    -- ======== Weather Flags (Modifiers) ========
    pd.parsed_data:"weather_shallow"::BOOLEAN AS weather_shallow,
    pd.parsed_data:"weather_partial"::BOOLEAN AS weather_partial,
    pd.parsed_data:"weather_patches"::BOOLEAN AS weather_patches,
    pd.parsed_data:"weather_drifting"::BOOLEAN AS weather_drifting,
    pd.parsed_data:"weather_blowing"::BOOLEAN AS weather_blowing,
    pd.parsed_data:"weather_showers"::BOOLEAN AS weather_showers,
    
    -- ======== Weather Flags (Phenomena) ========
    pd.parsed_data:"weather_drizzle"::BOOLEAN AS weather_drizzle,
    pd.parsed_data:"weather_rain"::BOOLEAN AS weather_rain,
    pd.parsed_data:"weather_smallhail"::BOOLEAN AS weather_smallhail,
    pd.parsed_data:"weather_hail"::BOOLEAN AS weather_hail,
    pd.parsed_data:"weather_mist"::BOOLEAN AS weather_mist,
    pd.parsed_data:"weather_fog"::BOOLEAN AS weather_fog,
    pd.parsed_data:"weather_dust"::BOOLEAN AS weather_dust,
    pd.parsed_data:"weather_sand"::BOOLEAN AS weather_sand,
    pd.parsed_data:"weather_haze"::BOOLEAN AS weather_haze,
    pd.parsed_data:"weather_thunderstorm"::BOOLEAN AS weather_thunderstorm,
    pd.parsed_data:"weather_squall"::BOOLEAN AS weather_squall,
    pd.parsed_data:"weather_sandstorm"::BOOLEAN AS weather_sandstorm,
    pd.parsed_data:"weather_duststorm"::BOOLEAN AS weather_duststorm,
    pd.parsed_data:"weather_volcanicash"::BOOLEAN AS weather_volcanicash,
    
    -- ======== Temperature / Pressure ========
    pd.parsed_data:"temp_c"::NUMBER(5,1) AS temp_c,
    pd.parsed_data:"dewpoint_c"::NUMBER(5,1) AS dewpoint_c,
    pd.parsed_data:"qnh_hpa"::INTEGER AS qnh_hpa,
    pd.parsed_data:"relative_humidity_perc"::NUMBER(5,2) AS relative_humidity_perc,
    
    -- ======== Trend & Remarks ========
    pd.parsed_data:"trend_type"::VARCHAR AS trend_type,
    pd.parsed_data:"trend"::VARCHAR AS trend,
    pd.parsed_data:"remarks"::VARCHAR AS remarks,
    
    -- ======== Debug ========
    pd.parsed_data:"raw"::VARCHAR AS raw_metar_text,
    pd.parsed_data:"unparsed_tokens"::ARRAY AS unparsed_tokens
    
FROM ParsedData pd
WHERE pd.parsed_data IS NOT NULL
  AND pd.parsed_data:"error" IS NULL;