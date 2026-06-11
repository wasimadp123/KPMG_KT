{{
  config(
    materialized='incremental',
    unique_key= 'hash(concat(airport,urno))',
    incremental_strategy='delete+insert',
    on_schema_change='append_new_columns',
    database='DTP_SEMANTIC',
    schema='FLIGHT_LOAD',
    alias='FLIGHT_LOAD_T',
    pre_hook = 'TRUNCATE TABLE IF EXISTS DTP_SEMANTIC.FLIGHT_LOAD.FLIGHT_LOAD_T'
  )
}}

-- Full load strategy using delete+insert plus prehook to truncate and reload all flight load t data
with calc_cte
As
(
    select distinct FM."Airport"
        , AL.IATA_CODE as "Airline IATA"
        , AL.ICAO_CODE as "Airline ICAO"
        , AL.AIRLINE_NAME as "Airline Name"
        , FM.airline_group as "Airline group"
        , FM."Flight_Number" as "Flight number"
        , FM."Callsign" as "Flight Callsign"
        , FM.urno as "URNO"
        , FM."Rotation_ID" as "Rotation ID"
        , FR.TTYP as "Flight Nature Code"
        , FR.TNAM as "Flight Nature"
        , ST.service_type as "Service Type"
        , FM.pln as planned_vs_unplanned_flight
        , CASE
            WHEN FM.airline_group = 'OAL' Then
            CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then 
              CASE
                WHEN passengers_total_ldm       IS NOT NULL
                 AND passengers_total_ldm       <> 0
                 AND (Passengers_Transfer_ptm      IS NULL
                      OR passengers_total_ldm    >  Passengers_Transfer_ptm)
                  THEN 'Yes'
                ELSE 'No'
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then 
              case  
                  WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                    OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                then 'Yes' 
                else 'No'
              end
            end
        
            WHEN FM.airline_group = 'EK' Then
              CASE
                WHEN ek_total_passengers IS NOT NULL THEN 'Yes'
                ELSE 'No'
              END
        
            WHEN FM.airline_group = 'FZ' Then
              CASE
                WHEN fz_total_passengers IS NOT NULL THEN 'Yes'
                ELSE 'No'
              END
        
            ELSE 'No'
          END as reconciliation_flag
        , FM."Movement_Type" as "Flight Direction - Arrival/Departure"
        , air2.iata_code as "Flights Origin - IATA"
        , air2.icao_code as "Flights Origin - ICAO"
        , air.iata_code as "Flight Destination - IATA"
        , air.icao_code as "Flight Destination - ICAO"
        , air3.iata_code as "Via IATA"
        , air3.icao_code as "Via ICAO"
        , case when FM."Movement_Type" = 'A' then air2.IATA_CODE when FM."Movement_Type" = 'D' then air.iata_code else null end as "O/D"
        , F.operational_status as "Operational Status"
        , FM."Flight_Scheduled_Time" as "Scheduled time"
        , FM."Flight_Actual_Time" as "Actual time"
        , las_act3 as "Aircraft type - IATA"
        , las_act5 as "Aircraft type - ICAO"
        , las_regn As "Aircraft registration"
        , f.seat_capacity_mdm as aircraft_seats
        , f.capa_seats
        , f.ek_seats
        , f.fz_seats
        , AR.MTOW as "Aircraft config - MTOW"
        , F.Seat_capacity as seats_count
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case  
                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN passengers_total_ldm
            
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN COALESCE(passengers_direct_psc,0)
                          + COALESCE(passengers_transfer_psc,0)
            
                    ELSE passengers_total_user
                  end

                when year(FM."Flight_Scheduled_Time") >= 2025 then
                  case  
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN COALESCE(passengers_direct_psc,0)
                          + COALESCE(passengers_transfer_psc,0)

                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN passengers_total_ldm
           
                    ELSE passengers_total_user
                  end
              END
        
            WHEN FM.airline_group = 'EK' Then
              CASE
                WHEN ek_total_passengers IS NOT NULL THEN ek_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            WHEN FM.airline_group = 'FZ' Then
              CASE
                WHEN fz_total_passengers IS NOT NULL THEN fz_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            ELSE NULL
          END as "Total Passengers"
        
        ,CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case  
                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN 'LDM'
            
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN 'PSC'
            
                    ELSE 'USR'
                  end

                when year(FM."Flight_Scheduled_Time") >= 2025 then
                  case  
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN 'PSC'

                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN 'LDM'
           
                    ELSE 'USR'
                  end
              END
        
            WHEN FM.airline_group = 'EK' Then
              CASE
                WHEN ek_total_passengers IS NOT NULL THEN 'EK Monthly'
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN 'LDM'
                ELSE 'USR'
              END
        
            WHEN FM.airline_group = 'FZ' Then
              CASE
                WHEN fz_total_passengers IS NOT NULL THEN 'FZ Monthly'
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN 'LDM'
                ELSE 'USR'
              END
        
            ELSE NULL
          END as "Total Pax Data Source"
          
        , CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN Passengers_Transfer_PTM
            
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN Passengers_Transfer_psc
            
                    ELSE passengers_transfer_user
                  end

                when year(FM."Flight_Scheduled_Time") >= 2025 then 
                  case
                  
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN Passengers_Transfer_psc

                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN Passengers_Transfer_PTM
      
                    ELSE passengers_transfer_user
                  end

              END
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_transfer_passengers IS NOT NULL
                THEN ek_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_transfer_passengers IS NOT NULL
                THEN fz_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            ELSE NULL
          END as "Transfer Passengers"
        , F.Passengers_Transit_AFTAAB as "Transit Passengers"
        , (
            CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case  
                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN passengers_total_ldm
            
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN COALESCE(passengers_direct_psc,0)
                          + COALESCE(passengers_transfer_psc,0)
            
                    ELSE passengers_total_user
                  end

                when year(FM."Flight_Scheduled_Time") >= 2025 then
                  case  
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                      THEN COALESCE(passengers_direct_psc,0)
                          + COALESCE(passengers_transfer_psc,0)

                    WHEN passengers_total_ldm IS NOT NULL 
                    AND passengers_total_ldm <> 0
                    AND (Passengers_Transfer_ptm IS NULL 
                          OR passengers_total_ldm >  Passengers_Transfer_ptm)
                      THEN passengers_total_ldm
           
                    ELSE passengers_total_user
                  end
              END
        
            WHEN FM.airline_group = 'EK' Then
              CASE
                WHEN ek_total_passengers IS NOT NULL THEN ek_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            WHEN FM.airline_group = 'FZ' Then
              CASE
                WHEN fz_total_passengers IS NOT NULL THEN fz_total_passengers
                WHEN passengers_total_ldm       IS NOT NULL 
                 AND passengers_total_ldm       <> 0     THEN passengers_total_ldm
                ELSE passengers_total_user
              END
        
            ELSE NULL
              END
            ) -
            (
            CASE
            WHEN FM.airline_group = 'OAL' THEN
              CASE
                when year(FM."Flight_Scheduled_Time") <= 2024 then 
                  case
                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN Passengers_Transfer_PTM
            
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN Passengers_Transfer_psc
            
                    ELSE passengers_transfer_user
                  end

                when year(FM."Flight_Scheduled_Time") >= 2025 then 
                  case
                  
                    WHEN (passengers_direct_psc   IS NOT NULL and passengers_direct_psc <> 0)
                      OR (passengers_transfer_psc IS NOT NULL and passengers_transfer_psc <> 0)
                    THEN Passengers_Transfer_psc

                    WHEN Passengers_Transfer_PTM IS NOT NULL
                      AND Passengers_Transfer_PTM <> 0
                      AND passengers_total_ldm   > 0
                      AND passengers_total_ldm   >  Passengers_Transfer_PTM
                    THEN Passengers_Transfer_PTM
      
                    ELSE passengers_transfer_user
                  end

              END
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_transfer_passengers IS NOT NULL
                THEN ek_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_transfer_passengers IS NOT NULL
                THEN fz_transfer_passengers
        
                WHEN Passengers_Transfer_PTM > passengers_total_ldm
                  AND passengers_total_ldm > 0
                THEN passengers_total_ldm
        
                WHEN Passengers_Transfer_PTM IS NOT NULL
                  AND Passengers_Transfer_PTM <> 0
                  AND passengers_total_ldm > 0
                THEN Passengers_Transfer_PTM
        
                ELSE passengers_transfer_user
              END
        
            ELSE NULL
              END
            )as "Direct Passengers"
        , f.adult_passengers_total_ldm as "Number of passengers - Adults"
        , f.infants_passengers_total_ldm as "Number of passengers - Infants"
        , f.children_passengers_total_ldm as "Number of passengers children"
        , case when fm.airline_group = 'EK' and ek_first_seats is not null then ek_first_seats
            else f.Seat_capacity_first_class_MDM end as "Number of seats in first class"
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then 
                case 
                WHEN Passengers_First_Class_LDM IS NOT NULL
                AND Passengers_First_Class_LDM <> 0
                THEN Passengers_First_Class_LDM
        
                WHEN (passengers_direct_first_class_psc IS NOT NULL and passengers_direct_first_class_psc <> 0)
                  OR (passengers_first_class_transfer_psc IS NOT NULL and passengers_first_class_transfer_psc <> 0)
                THEN passengers_direct_first_class_psc
                     + passengers_first_class_transfer_psc
        
                ELSE passengers_first_class_total_user
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then
                case
                WHEN (passengers_direct_first_class_psc IS NOT NULL and passengers_direct_first_class_psc <> 0)
                  OR (passengers_first_class_transfer_psc IS NOT NULL and passengers_first_class_transfer_psc <> 0)
                THEN passengers_direct_first_class_psc
                     + passengers_first_class_transfer_psc
                
                WHEN Passengers_First_Class_LDM IS NOT NULL
                AND Passengers_First_Class_LDM <> 0
                THEN Passengers_First_Class_LDM

                ELSE passengers_first_class_total_user
              END
            END

            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_first_total_passengers IS NOT NULL
                THEN ek_first_total_passengers
        
                WHEN Passengers_First_Class_LDM IS NOT NULL
                  AND Passengers_First_Class_LDM <> 0
                THEN Passengers_First_Class_LDM
        
                ELSE passengers_first_class_total_user
            END

            ELSE NULL
          END as "Number of Total Passengers in first class"
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then 
                Case WHEN coalesce(PTM_First_Transfer_Pax,0) <> 0 
                    AND Passengers_First_Class_LDM > 0
                    AND Passengers_First_Class_LDM > PTM_First_Transfer_Pax 
                THEN PTM_First_Transfer_Pax
         
                ELSE coalesce(passengers_first_class_transfer_psc,0)
              END
              
              when year(FM."Flight_Scheduled_Time") >= 2025 then
              case when passengers_first_class_transfer_psc is not null and passengers_first_class_transfer_psc <> 0 
              then passengers_first_class_transfer_psc

              when coalesce(PTM_First_Transfer_Pax,0) <> 0 
                    AND Passengers_First_Class_LDM > 0
                    AND Passengers_First_Class_LDM > PTM_First_Transfer_Pax 
                THEN PTM_First_Transfer_Pax

              else 0
              end 
            end
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_first_transfer_passengers IS NOT NULL
                THEN ek_first_transfer_passengers
         
                WHEN PTM_First_Transfer_Pax  > Passengers_First_Class_LDM
                  AND Passengers_First_Class_LDM > 0
                THEN Passengers_First_Class_LDM
         
                WHEN coalesce(PTM_First_Transfer_Pax,0) <> 0
                  AND Passengers_First_Class_LDM > 0
                THEN PTM_First_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of Transfer Passengers in first class"
        , CASE
            -- 1. If EK and EK_First_Direct_Pax exists
            WHEN FM.airline_group = 'EK'
              AND ek_first_direct_pax IS NOT NULL
            THEN ek_first_direct_pax
        
            -- 3. If OAL and pax_first_direct_psc exists
            WHEN FM.airline_group = 'OAL'
              AND passengers_direct_first_class_psc IS NOT NULL
            THEN passengers_direct_first_class_psc
        
            -- 4. Otherwise null
            ELSE NULL
          END as "Number of direct Passengers in first class"
        , case when FM.airline_group = 'EK' and coalesce(ek_business_seats,0) > 0 then ek_business_seats
            when FM.airline_group = 'FZ' and fz_business_seats is not null then fz_business_seats
            else f.Seat_capacity_business_class_MDM end as "Number of seats in business class"
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then 
              CASE
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                WHEN (passengers_direct_business_psc IS NOT NULL and passengers_direct_business_psc <> 0 )
                  OR (passengers_business_transfer_psc IS NOT NULL and passengers_business_transfer_psc <> 0)
                THEN passengers_direct_business_psc
                     + passengers_business_transfer_psc
        
                ELSE passengers_business_total_user
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then
              case
              WHEN (passengers_direct_business_psc IS NOT NULL and passengers_direct_business_psc <> 0 )
                OR (passengers_business_transfer_psc IS NOT NULL and passengers_business_transfer_psc <> 0)
              THEN passengers_direct_business_psc
                     + passengers_business_transfer_psc
              
              WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm

              ELSE passengers_business_total_user
              END
            end
        
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_business_total_passengers IS NOT NULL
                THEN ek_business_total_passengers
        
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                ELSE passengers_business_total_user
              END
        
            WHEN FM.airline_group  = 'FZ' THEN --
              CASE
                WHEN fz_business_total_passengers IS NOT NULL
                THEN fz_business_total_passengers
        
                WHEN passengers_business_class_ldm IS NOT NULL
                  AND passengers_business_class_ldm <> 0
                THEN passengers_business_class_ldm
        
                ELSE passengers_business_total_user
              END
        
            ELSE NULL
          END as "Number of total Passengers in business class"
        ,  CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then

                Case WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0 
                    AND Passengers_business_Class_LDM > 0
                    AND Passengers_business_Class_LDM > PTM_business_Transfer_Pax 
                THEN PTM_business_Transfer_Pax
         
                ELSE coalesce(passengers_business_transfer_psc,0)
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then
              case 
              when passengers_business_transfer_psc is not null and passengers_business_transfer_psc <> 0 
              then passengers_business_transfer_psc

              when coalesce(PTM_business_Transfer_Pax,0) <> 0 
                    AND Passengers_business_Class_LDM > 0
                    AND Passengers_business_Class_LDM > PTM_business_Transfer_Pax 
              THEN PTM_business_Transfer_Pax

              else 0
              end 
            end
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_business_transfer_passengers IS NOT NULL
                THEN ek_business_transfer_passengers
         
                WHEN PTM_business_Transfer_Pax  > Passengers_business_Class_LDM
                  AND Passengers_business_Class_LDM > 0
                THEN Passengers_business_Class_LDM
         
                WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0
                  AND Passengers_business_Class_LDM > 0
                THEN PTM_business_Transfer_Pax
         
              END
         
              WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_business_transfer_passengers IS NOT NULL
                THEN fz_business_transfer_passengers
         
                WHEN PTM_business_Transfer_Pax  > Passengers_business_Class_LDM
                  AND Passengers_business_Class_LDM > 0
                THEN Passengers_business_Class_LDM
         
                WHEN coalesce(PTM_business_Transfer_Pax,0) <> 0
                  AND Passengers_business_Class_LDM > 0
                THEN PTM_business_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of transfer Passengers in business class"
        , CASE
            -- 1. If EK and EK_First_Direct_Pax exists
            WHEN FM.airline_group = 'EK'
              AND ek_busines_direct_pax IS NOT NULL
            THEN ek_busines_direct_pax

            WHEN FM.airline_group = 'FZ'
              AND fz_busines_direct_pax IS NOT NULL
            THEN fz_busines_direct_pax
        
            -- 3. If OAL and pax_first_direct_psc exists
            WHEN FM.airline_group = 'OAL'
              AND passengers_direct_business_psc IS NOT NULL
            THEN passengers_direct_business_psc
        
            -- 4. Otherwise null
            ELSE NULL
          END as "Number of direct Passengers in business class"
        , case when FM.airline_group = 'EK' and ek_economy_seats is not null then ek_economy_seats
            when FM.airline_group = 'FZ' and coalesce(fz_economy_seats, 0) > 0 then fz_economy_seats
            else f.Seat_capacity_economy_class_MDM end as "Number of seats in economy class"
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then
              CASE
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                WHEN (passengers_direct_economy_psc IS NOT NULL and passengers_direct_economy_psc <> 0)
                  OR (passengers_economy_transfer_psc IS NOT NULL and passengers_economy_transfer_psc <> 0)
                THEN passengers_direct_economy_psc
                     + passengers_economy_transfer_psc
        
                ELSE passengers_economy_total_user
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then
              case 
              WHEN (passengers_direct_economy_psc IS NOT NULL and passengers_direct_economy_psc <> 0)
                  OR (passengers_economy_transfer_psc IS NOT NULL and passengers_economy_transfer_psc <> 0)
                THEN passengers_direct_economy_psc
                     + passengers_economy_transfer_psc
              
              WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm

              ELSE passengers_economy_total_user
              end
            end

            WHEN Airline_Group = 'EK' THEN
              CASE
                WHEN ek_economy_total_passengers IS NOT NULL
                THEN ek_economy_total_passengers
        
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                ELSE passengers_economy_total_user
              END
        
            WHEN Airline_Group = 'FZ' THEN
              CASE
                WHEN fz_economy_total_passengers IS NOT NULL
                THEN fz_economy_total_passengers
        
                WHEN passengers_economy_class_ldm IS NOT NULL
                  AND passengers_economy_class_ldm <> 0
                THEN passengers_economy_class_ldm
        
                ELSE passengers_economy_total_user
              END
        
            ELSE NULL
          END as "Total Number of Passengers in economy class"
        , CASE
                -- 1. If EK and EK_First_Direct_Pax exists
                WHEN FM.airline_group = 'EK'
                  AND ek_economy_direct_pax IS NOT NULL
                THEN ek_economy_direct_pax
    
                WHEN FM.airline_group = 'FZ'
                  AND fz_economy_direct_pax IS NOT NULL
                THEN fz_economy_direct_pax
            
                -- 3. If OAL and pax_first_direct_psc exists
                WHEN FM.airline_group = 'OAL'
                  AND passengers_direct_economy_psc IS NOT NULL
                THEN passengers_direct_economy_psc
            
                -- 4. Otherwise null
                ELSE NULL
              END as "Number of direct Passengers in economy class"
        , CASE
            WHEN FM.airline_group = 'OAL' Then
              CASE
              when year(FM."Flight_Scheduled_Time") <= 2024 then
         
                Case WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0 
                    AND Passengers_economy_Class_LDM > 0
                    AND Passengers_economy_Class_LDM > PTM_economy_Transfer_Pax 
                THEN PTM_economy_Transfer_Pax
         
                ELSE coalesce(passengers_economy_transfer_psc,0)
              END

              when year(FM."Flight_Scheduled_Time") >= 2025 then
              case 
              when passengers_economy_transfer_psc is not null and passengers_economy_transfer_psc <> 0 
              then passengers_economy_transfer_psc

              WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0 
                    AND Passengers_economy_Class_LDM > 0
                    AND Passengers_economy_Class_LDM > PTM_economy_Transfer_Pax 
                THEN PTM_economy_Transfer_Pax
              
              else 0
              end
            end
         
            WHEN FM.airline_group = 'EK' THEN
              CASE
                WHEN ek_economy_transfer_passengers IS NOT NULL
                THEN ek_economy_transfer_passengers
         
                WHEN PTM_economy_Transfer_Pax  > Passengers_economy_Class_LDM
                  AND Passengers_economy_Class_LDM > 0
                THEN Passengers_economy_Class_LDM
         
                WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0
                  AND Passengers_economy_Class_LDM > 0
                THEN PTM_economy_Transfer_Pax
         
              END
         
              WHEN FM.airline_group = 'FZ' THEN
              CASE
                WHEN fz_economy_transfer_passengers IS NOT NULL
                THEN fz_economy_transfer_passengers
         
                WHEN PTM_economy_Transfer_Pax  > Passengers_economy_Class_LDM
                  AND Passengers_economy_Class_LDM > 0
                THEN Passengers_economy_Class_LDM
         
                WHEN coalesce(PTM_economy_Transfer_Pax,0) <> 0
                  AND Passengers_economy_Class_LDM > 0
                THEN PTM_economy_Transfer_Pax
         
              END
         
            ELSE NULL
          END as "Number of transfer passengers in economy class"
        , f.Cargo_Weight as "Load - Cargo (actuals) - weight"
        , f.Baggage_Weight_LDM as "Load - Bags (actuals) - weight"
        , case when coalesce(f.Baggage_Pieces_ldm,0) > 0 then f.Baggage_Pieces_ldm else f.baggage_pieces_aftaab end as "Load - Bags (actuals) - number"
        , f.Mail_Weight as "Load - Mail weight"
        , case when FM."Movement_Type" = 'D' then gd.gate_code else null end as "Departure Gate"
        , trm.terminal_code as "Terminal"
        , trm.terminal_name
        , stn.stand_code as "Stand"
        , con.concourse
        , coalesce(ek_premium_direct, 0) as ek_premium_direct
        , coalesce(ek_premium_seats, 0) as ek_premium_seats
        , coalesce(ek_premium_total, 0) as ek_premium_total
        , coalesce(ek_premium_transfer, 0) as ek_premium_transfer
        , blt.belt_name as "Baggage Belt"
        , FM."Delay_Code" as "Delay code"
        , FM."Load_Date"
        , FM.Flight_Number_ident
        , stn.STAND_TYPE
    from DTP_DATAMART.FLIGHT.Flight_Movement_F FM Join DTP_DATAMART.FLIGHT.Flight_Load_F F on FM."Flight_Movement_SK" = F.Flight_Movement_SK
    left join DTP_DATAMART.FLIGHT.AIRLINE_D AL on AL.DBT_SCD_ID = FM."Airline_SK"
    left join DTP_DATAMART.FLIGHT.SERVICE_TYPE_D ST on FM."Service_Type_SK" = ST.service_type_code
    left join DTP_DATAMART.FLIGHT.aircraft_d AR on FM."Aircraft_SK" = AR.DBT_SCD_ID
    left join DTP_DATAMART.FLIGHT.aircraft_type_d ad on FM.aircaft_type_sk = ad.DBT_SCD_ID
    left join dtp_datamart.flight.L2_AIRPORT_D air on fm."Destination_SK" = air.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air2 on fm."Origin_SK" = air2.dbt_scd_id
    left join dtp_datamart.flight.L2_AIRPORT_D air3 on fm."VIA_SK" = air3.dbt_scd_id
    left join dtp_datamart.flight.flight_natures_new_d fr on FM."Flight_Nature_SK" = fr.TTYP
    left join dtp_datamart.flight.l3_terminal_d trm on FM."Terminal_SK" = trm.dbt_scd_id
    left join dtp_datamart.flight.l4_stand_d stn on FM."Stand_SK" = stn.dbt_scd_id
    left join dtp_datamart.flight.l4_belt_d blt on FM."Belt_SK" = blt.dbt_scd_id
    left join dtp_datamart.flight.l4_gate_d gd on FM."Gate_SK" = gd.dbt_scd_id
    left join dtp_datamart.flight.concourse_to_gate_mapping con on stn.stand_code = con.stand and gd.gate_code = con.gate and con.DBT_VALID_TO is null and stn.airport = con.airport
)
select "Airport" as airport 
        , "Airline IATA" as airline_IATA
        , "Airline ICAO" as airline_ICAO
        , "Airline Name" as airline_Name
        , "Airline group" as airline_group
        , "Flight number" as flight_number
        , case when Flight_Number_ident is null then "Flight number"
          else REGEXP_REPLACE("Flight number", '\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\\s*' || Flight_Number_ident || '$', '') end As flight_number_business
        , "Flight Callsign" as flight_callsign
        , "URNO" as URNO
        , "Rotation ID" as rotation_id
        , "Flight Nature Code" as flight_nature_code
        , "Flight Nature" as flight_nature
        , "Service Type" as service_type
        , planned_vs_unplanned_flight
        , reconciliation_flag
        , "Flight Direction - Arrival/Departure" as flight_direction
        , "Flights Origin - IATA" as flight_origin_IATA
        , "Flights Origin - ICAO" as flight_origin_ICAO
        , "Flight Destination - IATA" as flight_destination_IATA
        , "Flight Destination - ICAO" as flight_destination_ICAO
        , "Via IATA" as via_IATA
        , "Via ICAO" as via_ICAO
        , "O/D" as o_d
        , "Operational Status" as operational_status 
        , CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as scheduled_time_utc
        , "Scheduled time" as scheduled_time_dubai
        , CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Actual time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as actual_time_utc
        , "Actual time" as actual_time_dubai
        , "Aircraft type - IATA" as aircraft_type_IATA
        , "Aircraft type - ICAO" as aircraft_type_ICAO
        , "Aircraft registration" as aircraft_registration
        , "Aircraft config - MTOW" as aircraft_MTOW
        , cast(CASE WHEN "Airline group" = 'OAL' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'OAL' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          WHEN "Airline group" = 'EK' 
            AND ek_seats    >= coalesce("Total Passengers", 0) THEN ek_seats
          WHEN "Airline group" = 'EK' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'EK' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          WHEN "Airline group" = 'FZ' 
            AND fz_seats    >= coalesce("Total Passengers", 0) THEN fz_seats
          WHEN "Airline group" = 'FZ' 
            AND seats_count >= coalesce("Total Passengers", 0) THEN seats_count
          WHEN "Airline group" = 'FZ' 
            AND capa_seats  >= coalesce("Total Passengers", 0) THEN capa_seats
          ELSE 0
        END as int) AS seat_count
        , cast("Total Passengers" as int) as total_passengers
        , "Total Pax Data Source" as Total_Passengers_Source
        , cast("Transfer Passengers" as int) as transfer_passengers
        , cast("Transit Passengers" as int) as transit_passengers
        , cast("Direct Passengers" as int) as direct_passengers
        , cast("Number of passengers - Adults" as int) as adult_passengers
        , cast("Number of passengers children" as int) as children_passengers
        , cast("Number of passengers - Infants" as int) as infant_passengers
        , cast("Number of seats in first class" as int) as first_class_seat_count
        , cast("Number of Total Passengers in first class" as int) as first_class_total_passengers
        , cast("Number of Transfer Passengers in first class" as int) as first_class_transfer_passengers
        , cast("Number of direct Passengers in first class" as int) as first_class_direct_passengers
        , cast("Number of seats in business class" as int) as business_class_seat_count
        , cast("Number of total Passengers in business class" as int) as business_class_total_passengers
        , cast("Number of transfer Passengers in business class" as int) as business_class_transfer_passengers
        , cast("Number of direct Passengers in business class" as int) as business_class_direct_passengers
        , cast(ek_premium_seats as int) as premium_economy_class_seat_count
        , cast(ek_premium_total as int) as premium_economy_class_total_passengers
        , cast(ek_premium_direct as int) as premium_economy_class_direct_passengers
        , cast(ek_premium_transfer as int) as premium_economy_class_transfer_passengers
        , cast("Number of seats in economy class" as int) as economy_class_seat_count
        , cast("Total Number of Passengers in economy class" as int) as economy_class_total_passengers
        , cast("Number of direct Passengers in economy class" as int) as economy_class_direct_passengers
        , cast("Number of transfer passengers in economy class" as int) as economy_class_transfer_passengers
        , "Load - Cargo (actuals) - weight" as cargo_weight
        , "Load - Bags (actuals) - weight" as bags_weight
        , cast("Load - Bags (actuals) - number" as int) as bags_number
        , "Load - Mail weight" as mail_weight
        , "Departure Gate" as departure_gate
        , case when airport = 'DXB' then right("Terminal", 1) else terminal_name end as terminal 
        , "Stand" as stand
        , concourse
        , "Baggage Belt" as baggage_belt
        , "Delay code" as delay_code
        , "Load_Date" as Load_Date
        , STAND_TYPE
from calc_cte
WHERE NOT(
cast(CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as date) > cast(current_date as date) - 1
AND cast(CAST(TO_TIMESTAMP_TZ(LEFT(dateadd(hour,-4,"Scheduled time"), 23) || ' +00:00') AS TIMESTAMP_TZ) as date) < cast(current_date as date) + 4
AND "Actual time" is null
)