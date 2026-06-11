-- source table details (natural key)
ALTER TABLE DTP_DATAMART.FLIGHT.aircraft_d
  set TAG source_table_1_details = 'source_table: mdm_aircrafts, natural_key: REGN & MAX(CDAT)';

ALTER TABLE DTP_DATAMART.FLIGHT.airline_d
  set TAG source_table_1_details = 'source_table: mdm_airlines, natural_key: ALC2 & ALC3 & MAX(LSTU)';

ALTER TABLE DTP_DATAMART.FLIGHT.l2_airport_d
  set TAG source_table_1_details = 'source_table: mdm_airports, natural_key: APC3 & APC4 & MAX(LSTU)';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_belt_d
  set TAG source_table_1_details = 'source_table: mdm_belts, natural_key: BNAM';

ALTER TABLE DTP_DATAMART.FLIGHT.l1_city_d
  set TAG source_table_1_details = 'source_table: mdm_airports, natural_key: CCDE';

ALTER TABLE DTP_DATAMART.FLIGHT.flight_nature_d
  set TAG source_table_1_details = 'source_table: mdm_flight_natures, natural_key: TTYP & TNAM & STYP & MAX(LSTU)';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_gate_d
  set TAG source_table_1_details = 'source_table: mdm_gates, natural_key: GNAM';

ALTER TABLE DTP_DATAMART.FLIGHT.l3_runway_d
  set TAG source_table_1_details = 'source_table: mdm_runways, natural_key: RNAM';

ALTER TABLE DTP_DATAMART.FLIGHT.service_type_d
  set TAG source_table_1_details = 'source_table: mdm_service_types, natural_key: STYP';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_stand_d
  set TAG source_table_1_details = 'source_table: mdm_parking_stands, natural_key: PNAM';

ALTER TABLE DTP_DATAMART.FLIGHT.l3_terminal_d
  set TAG source_table_1_details = 'source_table: mdm_terminals, natural_key: ENAM';


-- Data Products Assignment
ALTER TABLE DTP_DATAMART.FLIGHT.aircraft_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.airline_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l2_airport_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_belt_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l1_city_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.flight_nature_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_gate_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l3_runway_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.service_type_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l4_stand_d
  set TAG data_products = 'flight_load, flight_events';

ALTER TABLE DTP_DATAMART.FLIGHT.l3_terminal_d
  set TAG data_products = 'flight_load, flight_events';

