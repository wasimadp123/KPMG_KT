with afftab_data as (
    select 'DXB' as airport, urno ,_fivetran_synced , ADID , STOA, STOD, lstu
    from DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DXB_CDC_DBO.AFTTAB
    where _fivetran_deleted = 'FALSE' and rdel is null
union all 
    SELECT 'DWC' as airport, urno, _fivetran_synced, ADID, STOA, STOD, lstu
    FROM
        (
            SELECT
            afttab.*,
            ROW_NUMBER() OVER (PARTITION BY URNO ORDER BY lstu DESC) as rn
            FROM DUBAIAIRPORTS_DLHPROD_DTP_STAGING_SHARE.ODMP_DWC_DBO.AFTTAB
            where _fivetran_deleted = 'FALSE' and rdel is null 
             
        ) AS afttab
    WHERE rn = 1  
)
select a.* from afftab_data a
left join  DTP_DATAMART.FLIGHT.FLIGHT_MOVEMENT_F m on a.airport = m."Airport" and a.urno = m.urno
where  cast(case when  ADID = 'A' then  STOA else  STOD end as date) >= '2022-06-30' and a.lstu < current_date and  m.urno is null;